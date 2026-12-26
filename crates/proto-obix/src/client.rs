use std::cmp::Reverse;
use std::collections::HashSet;
use std::fmt;
use std::time::Duration;

use jiff::Timestamp;
use reqwest::redirect::Policy;
use reqwest::{Method, Proxy, Url};

use crate::error::{err_to_error, ObixError, Result};
use crate::model::{
    alarm_elements, alarm_of, history_samples, is_device, is_point, is_writable, parse_point,
    point_kind, range_of, serialize_value, status_value_of, value_of,
};
use crate::types::{
    About, DataType, DiscoveredNode, ExportFormat, HistorySample, Lobby, NodeKind, ObixValue,
    Point, PointKind, RemoteAlarm, RemoteHistory, WatchOps,
};
use crate::xml::{format_abstime, format_reltime, parse_with_limits, El, XmlLimits};

/// Default maximum HTTP response body size accepted by [`ObixClient`] (16 MiB).
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// Default HTTP request timeout (30 seconds).
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Default oBIX watch lease duration (60 seconds).
pub const DEFAULT_LEASE: Duration = Duration::from_secs(60);

/// Connection and protocol settings for [`ObixClient`].
#[derive(Clone, PartialEq, Eq)]
pub struct ObixConfig {
    /// Base lobby URL (for example `https://station.example/obix/`).
    pub url: Url,
    pub username: Option<String>,
    pub password: Option<String>,
    pub timeout: Duration,
    /// Accept self-signed or invalid TLS certificates (common on field stations).
    pub insecure_tls: bool,
    /// Optional HTTP/HTTPS proxy URL.
    pub proxy: Option<String>,
    /// Whether HTTP redirects should be followed (`false` by default to prevent credential leakage).
    pub follow_redirects: bool,
    /// Maximum response body size in bytes.
    pub max_response_bytes: usize,
    /// Default lease requested when creating watches.
    pub lease: Duration,
}

impl fmt::Debug for ObixConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObixConfig")
            .field("url", &redact_url(&self.url))
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("timeout", &self.timeout)
            .field("insecure_tls", &self.insecure_tls)
            .field("proxy", &self.proxy.as_deref().map(redact_proxy_str))
            .field("follow_redirects", &self.follow_redirects)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("lease", &self.lease)
            .finish()
    }
}

pub(crate) fn redact_url(u: &Url) -> String {
    if u.password().is_none() && u.username().is_empty() {
        return u.to_string();
    }
    let mut sanitized = u.clone();
    if sanitized.password().is_some() {
        let _ = sanitized.set_password(Some("[REDACTED]"));
    }
    sanitized.to_string()
}

pub(crate) fn redact_raw_url(raw: &str) -> String {
    let (prefix, rest) = match raw.split_once("://") {
        Some((scheme, after)) => (format!("{scheme}://"), after),
        None => (String::new(), raw),
    };
    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = rest.get(..auth_end).unwrap_or(rest);
    let suffix = rest.get(auth_end..).unwrap_or("");
    match authority.rsplit_once('@') {
        Some((_, host)) => format!("{prefix}[REDACTED]@{host}{suffix}"),
        None => raw.to_string(),
    }
}

fn redact_proxy_str(raw: &str) -> String {
    match Url::parse(raw) {
        Ok(u) => redact_url(&u),
        Err(_) => "[REDACTED_PROXY]".to_string(),
    }
}

impl ObixConfig {
    /// Create a configuration targeting an oBIX lobby URL with safe defaults.
    pub fn new(url: Url) -> Self {
        Self {
            url,
            username: None,
            password: None,
            timeout: DEFAULT_TIMEOUT,
            insecure_tls: false,
            proxy: None,
            follow_redirects: false,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            lease: DEFAULT_LEASE,
        }
    }

    /// Build a configuration from host/port/TLS parameters (targeting `/obix/`).
    pub fn from_host(
        host: &str,
        port: u16,
        https: bool,
        username: Option<String>,
        password: Option<String>,
    ) -> Result<Self> {
        let host = host.trim();
        if host.is_empty() || host.chars().any(char::is_whitespace) {
            return Err(ObixError::InvalidUrl(
                "host must be non-empty without whitespace".into(),
            ));
        }
        if host
            .chars()
            .any(|c| matches!(c, '/' | '?' | '#' | '@' | '\\'))
        {
            return Err(ObixError::InvalidUrl(
                "host must not contain '/', '?', '#', '@', or '\\'".into(),
            ));
        }
        if host.contains(':') {
            let unbracketed = host
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(host);
            if unbracketed.parse::<std::net::Ipv6Addr>().is_err() {
                return Err(ObixError::InvalidUrl(format!(
                    "invalid host '{host}': only bare or bracketed IPv6 literals may contain ':'"
                )));
            }
        }
        if port == 0 {
            return Err(ObixError::InvalidUrl("port must be non-zero".into()));
        }

        let scheme = if https { "https" } else { "http" };
        let formatted_host = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]")
        } else {
            host.to_string()
        };
        let raw = format!("{scheme}://{formatted_host}:{port}/obix/");
        let url = Url::parse(&raw)
            .map_err(|e| ObixError::InvalidUrl(format!("invalid host '{host}': {e}")))?;
        if url.username() != ""
            || url.password().is_some()
            || url.path() != "/obix/"
            || url.query().is_some()
            || url.fragment().is_some()
            || url.port_or_known_default() != Some(port)
        {
            return Err(ObixError::InvalidUrl(format!(
                "invalid host '{host}': unexpected URL structure"
            )));
        }

        let mut cfg = Self::new(url);
        cfg.username = username.map(|u| u.trim().to_string());
        cfg.password = password;
        Ok(cfg)
    }
}

/// Resolve `href` against `base` while pinning the scheme, host, and port to `base`'s origin.
pub fn rel(base: &Url, href: &str) -> Result<Url> {
    let mut u = base.join(href.trim()).map_err(|e| {
        ObixError::InvalidUrl(format!("invalid oBIX href '{}': {e}", redact_raw_url(href)))
    })?;

    // Strip any embedded userinfo so untrusted hrefs cannot inject credentials.
    let _ = u.set_username("");
    let _ = u.set_password(None);

    if u.origin() != base.origin() {
        u.set_scheme(base.scheme()).map_err(|()| {
            ObixError::InvalidUrl(format!("cannot pin scheme to {}", base.scheme()))
        })?;
        u.set_host(base.host_str())
            .map_err(|e| ObixError::InvalidUrl(format!("cannot pin host: {e}")))?;
        u.set_port(base.port())
            .map_err(|()| ObixError::InvalidUrl("cannot pin port".into()))?;
    }
    Ok(u)
}

/// Ensure a URL path ends with a trailing slash.
pub fn with_slash(mut u: Url) -> Url {
    if !u.path().ends_with('/') {
        let p = format!("{}/", u.path());
        u.set_path(&p);
    }
    u
}

/// Canonical deduplication key for an oBIX object URL (path without trailing slash).
pub fn href_key(u: &Url) -> String {
    let p = u.path().trim_end_matches('/');
    if p.is_empty() {
        "/".to_string()
    } else {
        p.to_string()
    }
}

/// Return the path and optional query string of `u`.
pub fn path_of(u: &Url) -> String {
    match u.query() {
        Some(q) => format!("{}?{q}", u.path()),
        None => u.path().to_string(),
    }
}

/// Build an `obix:WatchIn` request element for `hrefs`.
pub fn watch_in(hrefs: &[String]) -> El {
    let mut list = El::new("list").attr("name", "hrefs").attr("of", "obix:uri");
    for h in hrefs {
        list.push(El::new("uri").attr("val", h.as_str()));
    }
    El::new("obj").attr("is", "obix:WatchIn").child(list)
}

/// Extract the child value objects from an `obix:WatchOut` (or bare `<list>`) response.
pub fn watch_out_values(el: &El) -> Vec<El> {
    if el.tag == "list" {
        return el.children.clone();
    }
    el.named("values")
        .or_else(|| el.children.iter().find(|c| c.tag == "list"))
        .map(|l| l.children.clone())
        .unwrap_or_default()
}

/// Build an `obix:BatchIn` read request element for `hrefs`.
pub fn batch_read_el(hrefs: &[String]) -> El {
    let mut list = El::new("list")
        .attr("is", "obix:BatchIn")
        .attr("of", "obix:uri");
    for h in hrefs {
        list.push(
            El::new("uri")
                .attr("is", "obix:Read")
                .attr("val", h.as_str()),
        );
    }
    list
}

/// Build an `obix:HistoryFilter` request element.
pub fn history_filter(
    start: Option<Timestamp>,
    end: Option<Timestamp>,
    limit: Option<usize>,
) -> El {
    let mut filter = El::new("obj").attr("is", "obix:HistoryFilter");
    if let Some(l) = limit {
        filter.push(
            El::new("int")
                .attr("name", "limit")
                .attr("val", l.to_string()),
        );
    }
    if let Some(s) = start {
        filter.push(
            El::new("abstime")
                .attr("name", "start")
                .attr("val", format_abstime(s)),
        );
    }
    if let Some(e) = end {
        filter.push(
            El::new("abstime")
                .attr("name", "end")
                .attr("val", format_abstime(e)),
        );
    }
    filter
}

/// Build an `obix:AlarmFilter` request element.
pub fn alarm_filter(start: Option<Timestamp>, end: Option<Timestamp>, limit: Option<usize>) -> El {
    let mut filter = El::new("obj").attr("is", "obix:AlarmFilter");
    if let Some(l) = limit {
        filter.push(
            El::new("int")
                .attr("name", "limit")
                .attr("val", l.to_string()),
        );
    }
    if let Some(s) = start {
        filter.push(
            El::new("abstime")
                .attr("name", "start")
                .attr("val", format_abstime(s)),
        );
    }
    if let Some(e) = end {
        filter.push(
            El::new("abstime")
                .attr("name", "end")
                .attr("val", format_abstime(e)),
        );
    }
    filter
}

/// Async HTTP client for oBIX 1.1 and Niagara stations.
#[derive(Clone)]
pub struct ObixClient {
    http: reqwest::Client,
    cfg: ObixConfig,
}

impl fmt::Debug for ObixClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObixClient")
            .field("cfg", &self.cfg)
            .finish()
    }
}

impl ObixClient {
    /// Construct a new [`ObixClient`] from `cfg`.
    pub fn new(cfg: ObixConfig) -> Result<Self> {
        let scheme = cfg.url.scheme();
        if scheme != "http" && scheme != "https" {
            return Err(ObixError::InvalidUrl(format!(
                "unsupported URL scheme '{scheme}'"
            )));
        }
        if cfg.url.host_str().is_none() {
            return Err(ObixError::InvalidUrl(
                "lobby URL must include a host".into(),
            ));
        }
        if !cfg.url.username().is_empty() || cfg.url.password().is_some() {
            return Err(ObixError::InvalidUrl(
                "credentials must be configured via ObixConfig fields, not embedded in the URL"
                    .into(),
            ));
        }
        if cfg.max_response_bytes == 0 {
            return Err(ObixError::InvalidInput(
                "max_response_bytes must be greater than zero".into(),
            ));
        }

        let redirect_policy = if cfg.follow_redirects {
            Policy::limited(10)
        } else {
            Policy::none()
        };

        let mut builder = reqwest::Client::builder()
            .timeout(cfg.timeout)
            .connect_timeout(cfg.timeout)
            .danger_accept_invalid_certs(cfg.insecure_tls)
            .redirect(redirect_policy);

        if let Some(proxy_url) = &cfg.proxy {
            let proxy = Proxy::all(proxy_url).map_err(|_| {
                ObixError::InvalidUrl(format!("invalid proxy url '{}'", redact_raw_url(proxy_url)))
            })?;
            builder = builder.proxy(proxy);
        }

        // `reqwest` with `rustls-tls-webpki-roots-no-provider` panics if no process-level
        // `CryptoProvider` is installed yet.
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            #[cfg(feature = "aws-lc-rs")]
            {
                let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            }
            #[cfg(not(feature = "aws-lc-rs"))]
            {
                return Err(ObixError::InvalidInput(
                    "no rustls CryptoProvider installed; enable the default `aws-lc-rs` feature or call rustls::crypto::CryptoProvider::install_default()".into(),
                ));
            }
        }

        let http = builder.build()?;
        Ok(Self { http, cfg })
    }

    /// Return the client configuration.
    pub fn config(&self) -> &ObixConfig {
        &self.cfg
    }

    /// Return the configured lobby URL.
    pub fn lobby_url(&self) -> &Url {
        &self.cfg.url
    }

    /// Resolve a path or href against the configured lobby URL, keeping the origin pinned.
    ///
    /// Handles full URLs, `/obix/...` paths, `/config/...` legacy paths, and lobby-relative paths.
    pub fn resolve(&self, path: &str) -> Result<Url> {
        let trimmed = path.trim();
        if trimmed.is_empty() {
            return Err(ObixError::InvalidUrl("path must not be empty".into()));
        }

        let after_scheme = trimmed
            .strip_prefix("https://")
            .or_else(|| trimmed.strip_prefix("http://"))
            .unwrap_or(trimmed);
        if after_scheme.contains("//") {
            return Err(ObixError::InvalidUrl(format!(
                "path '{}' must not contain double slashes",
                redact_raw_url(trimmed)
            )));
        }

        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            return rel(&self.cfg.url, trimmed);
        }

        let lobby_prefix = self.cfg.url.path().trim_end_matches('/');
        if !lobby_prefix.is_empty()
            && (trimmed == lobby_prefix
                || trimmed
                    .strip_prefix(lobby_prefix)
                    .is_some_and(|rest| rest.starts_with('/') || rest.starts_with('?')))
        {
            return rel(&self.cfg.url, trimmed);
        }

        let base = with_slash(self.cfg.url.clone());
        rel(&base, trimmed.trim_start_matches('/'))
    }

    /// Resolve an object path (ensuring a trailing slash) and optionally append an operation name.
    pub fn resolve_op(&self, path: &str, op: &str) -> Result<Url> {
        let base = with_slash(self.resolve(path)?);
        let op = op.trim().trim_start_matches('/');
        if op.is_empty() {
            Ok(base)
        } else {
            rel(&base, op)
        }
    }

    async fn send(&self, method: Method, url: &Url, body: Option<&El>) -> Result<El> {
        let mut req = self
            .http
            .request(method.clone(), url.clone())
            .header("accept", "text/xml, application/xml");

        if let Some(user) = &self.cfg.username {
            req = req.basic_auth(user, self.cfg.password.as_deref());
        }
        if let Some(el) = body {
            req = req
                .header("content-type", "text/xml; charset=utf-8")
                .body(el.to_xml());
        }

        let mut resp = req.send().await?;
        let status = resp.status();

        if let Some(len) = resp.content_length() {
            if len > self.cfg.max_response_bytes as u64 {
                return Err(ObixError::ResponseTooLarge(format!(
                    "content-length {len} exceeds limit of {} bytes",
                    self.cfg.max_response_bytes
                )));
            }
        }

        let mut buf = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            if buf.len().saturating_add(chunk.len()) > self.cfg.max_response_bytes {
                return Err(ObixError::ResponseTooLarge(format!(
                    "response body exceeded limit of {} bytes",
                    self.cfg.max_response_bytes
                )));
            }
            buf.extend_from_slice(&chunk);
        }

        let text = String::from_utf8(buf)
            .map_err(|e| ObixError::Xml(format!("response body is not valid UTF-8: {e}")))?;

        let limits = XmlLimits {
            max_bytes: self.cfg.max_response_bytes,
            ..XmlLimits::default()
        };
        let parsed = parse_with_limits(&text, &limits);

        if let Ok(Some(ref el)) = parsed {
            if el.tag == "err" {
                return Err(err_to_error(el, &format!("{method} {}", url.path())));
            }
        }

        if !status.is_success() {
            return Err(ObixError::HttpStatus {
                status: status.as_u16(),
                body: text,
            });
        }

        match parsed? {
            Some(el) => Ok(el),
            None => Err(ObixError::Xml("empty XML response body".into())),
        }
    }

    /// Perform an HTTP `GET` and parse the oBIX XML response.
    pub async fn get(&self, url: &Url) -> Result<El> {
        self.send(Method::GET, url, None).await
    }

    /// Perform an HTTP `POST` with an optional XML payload and parse the oBIX XML response.
    pub async fn post(&self, url: &Url, body: Option<&El>) -> Result<El> {
        self.send(Method::POST, url, body).await
    }

    /// Perform an HTTP `PUT` with an XML payload and parse the oBIX XML response.
    pub async fn put(&self, url: &Url, body: &El) -> Result<El> {
        self.send(Method::PUT, url, Some(body)).await
    }

    /// Fetch the oBIX lobby and extract its service endpoints.
    pub async fn lobby(&self) -> Result<Lobby> {
        let url = with_slash(self.cfg.url.clone());
        let el = self.get(&url).await?;
        if !(el.is("Lobby") || el.named("about").is_some()) {
            return Err(ObixError::Protocol(format!(
                "{} is not an oBIX lobby",
                url.path()
            )));
        }
        Ok(Lobby::from_el(&url, &el))
    }

    /// Fetch station identity metadata from `obix:About`.
    pub async fn about(&self, lobby: &Lobby) -> Result<About> {
        let url = match &lobby.about {
            Some(u) => u.clone(),
            None => self.resolve_op("about", "")?,
        };
        Ok(About::from_el(&self.get(&url).await?))
    }

    /// Fetch the raw XML element for a point path.
    pub async fn read_point_el(&self, path: &str) -> Result<El> {
        let url = self.resolve_op(path, "")?;
        self.get(&url).await
    }

    /// Fetch and parse a [`Point`] from `path`.
    pub async fn read_point(&self, path: &str) -> Result<Point> {
        let el = self.read_point_el(path).await?;
        parse_point(&el).ok_or_else(|| {
            ObixError::Protocol(format!("object at '{path}' is not a valid oBIX point"))
        })
    }

    /// Read a named child slot (for example `"out"`, `"fallback"`, `"in8"`) from a point.
    ///
    /// Returns `Ok(None)` if the slot does not exist or has a null value (`{null}` / `null="true"`).
    pub async fn read_point_slot(&self, path: &str, slot: &str) -> Result<Option<ObixValue>> {
        let el = self.read_point_el(path).await?;
        if !is_point(&el) && !el.is("Point") {
            return Err(ObixError::Protocol(format!(
                "object at '{path}' is not a valid oBIX point"
            )));
        }

        let Some(slot_el) = el.named(slot) else {
            return Ok(None);
        };
        if slot_el.get("null") == Some("true")
            || slot_el.get("display").is_some_and(|d| d.contains("{null}"))
        {
            return Ok(None);
        }

        let inline_range = el
            .named("range")
            .or_else(|| el.children.iter().find(|c| c.is("obix:Range")))
            .map(range_of);
        let val = value_of(slot_el, inline_range.as_ref());
        if val.is_null() {
            Ok(None)
        } else {
            Ok(Some(val))
        }
    }

    /// Read the effective output value of a point (prefers the `out` slot, falling back to root `val`).
    pub async fn read_point_value(&self, path: &str) -> Result<ObixValue> {
        let el = self.read_point_el(path).await?;
        if !is_point(&el) && !el.is("Point") {
            return Err(ObixError::Protocol(format!(
                "object at '{path}' is not a valid oBIX point"
            )));
        }

        let inline_range = el
            .named("range")
            .or_else(|| el.children.iter().find(|c| c.is("obix:Range")))
            .map(range_of);

        if let Some(out_el) = el.named("out") {
            if out_el.get("null") == Some("true")
                || out_el.get("display").is_some_and(|d| d.contains("{null}"))
            {
                return Ok(ObixValue::Null);
            }
            return Ok(value_of(out_el, inline_range.as_ref()));
        }

        let (val, _) = status_value_of(&el, inline_range.as_ref());
        Ok(val)
    }

    /// Read multiple hrefs in a single `obix:BatchIn` request.
    pub async fn batch_read(&self, lobby: &Lobby, hrefs: &[String]) -> Result<Vec<El>> {
        let batch_url = match &lobby.batch {
            Some(u) => u.clone(),
            None => self.resolve_op("batch", "")?,
        };
        let resolved_hrefs: Vec<String> = hrefs
            .iter()
            .map(|h| self.resolve(h).map(|u| path_of(&u)))
            .collect::<Result<_>>()?;

        let out = self
            .post(&batch_url, Some(&batch_read_el(&resolved_hrefs)))
            .await?;
        let items: Vec<El> = if out.tag == "list" {
            out.children
        } else {
            out.children
                .into_iter()
                .find(|c| c.tag == "list")
                .map(|l| l.children)
                .unwrap_or_default()
        };
        if items.len() != hrefs.len() {
            return Err(ObixError::Protocol(format!(
                "oBIX batch returned {} items for {} hrefs",
                items.len(),
                hrefs.len()
            )));
        }
        Ok(items)
    }

    /// Write a point value using its `set` operation.
    pub async fn write_point(
        &self,
        path: &str,
        value: &ObixValue,
        data_type: DataType,
        parameter: Option<&str>,
    ) -> Result<El> {
        self.set_point_value(path, value, data_type, parameter)
            .await
    }

    /// Write a point value using its `set` operation.
    pub async fn set_point_value(
        &self,
        path: &str,
        value: &ObixValue,
        data_type: DataType,
        parameter: Option<&str>,
    ) -> Result<El> {
        self.set_point_custom(path, "set", value, data_type, parameter)
            .await
    }

    /// Release a point to automatic control using its `auto` operation.
    pub async fn set_point_auto(
        &self,
        path: &str,
        data_type: DataType,
        parameter: Option<&str>,
    ) -> Result<El> {
        let default_val = default_value_for(data_type);
        let payload = if matches!(data_type, DataType::List | DataType::Href) {
            El::new("obj")
        } else {
            serialize_value(&default_val, data_type, parameter)?
        };
        let url = self.resolve_op(path, "auto")?;
        self.post(&url, Some(&payload)).await
    }

    /// Invoke an arbitrary point operation or slot with a serialized value.
    pub async fn set_point_custom(
        &self,
        path: &str,
        slot: &str,
        value: &ObixValue,
        data_type: DataType,
        parameter: Option<&str>,
    ) -> Result<El> {
        let payload = serialize_value(value, data_type, parameter)?;
        let url = self.resolve_op(path, slot)?;
        self.post(&url, Some(&payload)).await
    }

    /// Override a point with an optional value and optional duration (`PT0S` when omitted).
    pub async fn override_point(
        &self,
        path: &str,
        value: Option<&ObixValue>,
        data_type: Option<DataType>,
        duration: Option<Duration>,
    ) -> Result<El> {
        let mut body = El::new("obj").child(
            El::new("reltime")
                .attr("name", "duration")
                .attr("val", format_reltime(duration.unwrap_or(Duration::ZERO))),
        );

        match (value, data_type) {
            (Some(v), Some(dt)) => {
                let mut val_el = serialize_value(v, dt, None)?;
                val_el.set("name", "value");
                body.push(val_el);
            }
            (None, None) => {}
            _ => {
                return Err(ObixError::InvalidInput(
                    "override_point requires value and data_type to both be Some or both be None"
                        .into(),
                ));
            }
        }

        let url = self.resolve_op(path, "override")?;
        self.post(&url, Some(&body)).await
    }

    /// Issue a command-only override (duration payload only) to a named slot or operation.
    pub async fn override_point_command(
        &self,
        path: &str,
        slot: &str,
        duration: Option<Duration>,
    ) -> Result<El> {
        let body = El::new("obj").child(
            El::new("reltime")
                .attr("name", "duration")
                .attr("val", format_reltime(duration.unwrap_or(Duration::ZERO))),
        );
        let url = self.resolve_op(path, slot)?;
        self.post(&url, Some(&body)).await
    }

    /// Issue an `emergencyOverride` operation on a point.
    pub async fn emergency_override_point(
        &self,
        path: &str,
        value: &ObixValue,
        data_type: DataType,
        parameter: Option<&str>,
    ) -> Result<El> {
        self.set_point_custom(path, "emergencyOverride", value, data_type, parameter)
            .await
    }

    /// Issue an `emergencyAuto` operation on a point.
    pub async fn set_point_emergency_auto(
        &self,
        path: &str,
        data_type: DataType,
        parameter: Option<&str>,
    ) -> Result<El> {
        let default_val = default_value_for(data_type);
        let payload = if matches!(data_type, DataType::List | DataType::Href) {
            El::new("obj")
        } else {
            serialize_value(&default_val, data_type, parameter)?
        };
        let url = self.resolve_op(path, "emergencyAuto")?;
        self.post(&url, Some(&payload)).await
    }

    /// Write a priority array input slot `in{level}` (`1..=16`) via HTTP `PUT`.
    pub async fn write_priority_slot(
        &self,
        path: &str,
        level: u8,
        value: &ObixValue,
        data_type: DataType,
    ) -> Result<El> {
        validate_priority_level(level)?;
        let payload = serialize_value(value, data_type, None)?;
        let url = self.resolve_op(path, &format!("in{level}"))?;
        self.put(&url, &payload).await
    }

    /// Relinquish a priority array input slot `in{level}` (`1..=16`) by writing `null="true"`.
    pub async fn relinquish_priority_slot(
        &self,
        path: &str,
        level: u8,
        data_type: DataType,
    ) -> Result<El> {
        validate_priority_level(level)?;
        let payload = El::new(data_type.as_xml_tag()).attr("null", "true");
        let url = self.resolve_op(path, &format!("in{level}"))?;
        self.put(&url, &payload).await
    }

    /// Create a new oBIX watch via `watchService.make`.
    pub async fn watch_make(&self, lobby: &Lobby) -> Result<WatchOps> {
        let watch_service = match &lobby.watch_service {
            Some(u) => u.clone(),
            None => self.resolve_op("watchService", "")?,
        };
        let svc = self.get(&watch_service).await.ok();
        let make_rel = svc
            .as_ref()
            .and_then(|s| s.named("make"))
            .and_then(|m| m.get("href"))
            .unwrap_or("make");
        let make_url = rel(&with_slash(watch_service), make_rel)?;
        let el = self.post(&make_url, None).await?;
        let ops = WatchOps::from_el(&make_url, &el)?;
        // Best-effort: stations that disallow lease writes keep their server default.
        let _ = self.watch_set_lease(&ops, self.cfg.lease).await;
        Ok(ops)
    }

    /// Update the lease duration of an active watch.
    pub async fn watch_set_lease(&self, ops: &WatchOps, lease: Duration) -> Result<El> {
        let body = El::new("reltime").attr("val", format_reltime(lease));
        self.put(&ops.lease, &body).await
    }

    /// Subscribe `hrefs` to an active watch and return their initial values.
    pub async fn watch_add(&self, ops: &WatchOps, hrefs: &[String]) -> Result<Vec<El>> {
        let resolved: Vec<String> = hrefs
            .iter()
            .map(|h| self.resolve_op(h, "").map(|u| path_of(&u)))
            .collect::<Result<_>>()?;
        let res = self.post(&ops.add, Some(&watch_in(&resolved))).await?;
        let values = watch_out_values(&res);
        if let Some(err_el) = values.iter().find(|e| e.tag == "err") {
            return Err(err_to_error(err_el, "watch add"));
        }
        Ok(values)
    }

    /// Unsubscribe `hrefs` from an active watch.
    pub async fn watch_remove(&self, ops: &WatchOps, hrefs: &[String]) -> Result<()> {
        let resolved: Vec<String> = hrefs
            .iter()
            .map(|h| self.resolve_op(h, "").map(|u| path_of(&u)))
            .collect::<Result<_>>()?;
        let res = self.post(&ops.remove, Some(&watch_in(&resolved))).await?;
        let values = watch_out_values(&res);
        if let Some(err_el) = values.iter().find(|e| e.tag == "err") {
            return Err(err_to_error(err_el, "watch remove"));
        }
        Ok(())
    }

    /// Poll changed objects since the last poll on `ops`.
    pub async fn watch_poll_changes(&self, ops: &WatchOps) -> Result<Vec<El>> {
        let res = self.post(&ops.poll_changes, None).await?;
        Ok(watch_out_values(&res))
    }

    /// Poll the current state of all objects registered in `ops`.
    pub async fn watch_poll_refresh(&self, ops: &WatchOps) -> Result<Vec<El>> {
        let res = self.post(&ops.poll_refresh, None).await?;
        Ok(watch_out_values(&res))
    }

    /// Delete an active watch on the station.
    pub async fn watch_delete(&self, ops: &WatchOps) -> Result<()> {
        let _ = self.post(&ops.delete, None).await?;
        Ok(())
    }

    /// List available histories under the station's history service (walking one folder level).
    pub async fn list_histories(&self, lobby: &Lobby) -> Result<Vec<RemoteHistory>> {
        let root = match &lobby.histories {
            Some(u) => with_slash(u.clone()),
            None => self.resolve_op("histories", "")?,
        };
        let el = self.get(&root).await?;
        let mut out = Vec::new();
        for child in el.children.iter().filter(|c| c.get("href").is_some()) {
            let Some(raw_href) = child.get("href") else {
                continue;
            };
            let Ok(href) = rel(&root, raw_href) else {
                continue;
            };
            if child.is("History") {
                out.push(history_ref(child, &href, None));
                continue;
            }
            let Ok(folder) = self.get(&with_slash(href.clone())).await else {
                continue;
            };
            let folder_name = child.get("name").map(str::to_string);
            for item in folder.children.iter().filter(|h| h.get("href").is_some()) {
                let Some(item_href) = item.get("href") else {
                    continue;
                };
                let Ok(hh) = rel(&with_slash(href.clone()), item_href) else {
                    continue;
                };
                if item.is("History") || item.tag == "ref" {
                    out.push(history_ref(item, &hh, folder_name.clone()));
                }
            }
        }
        Ok(out)
    }

    /// Query history samples from a history path (tries `POST` with `HistoryFilter`, falling back to `GET ~historyQuery`).
    pub async fn read_history_at(
        &self,
        path: &str,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        limit: Option<usize>,
    ) -> Result<Vec<HistorySample>> {
        let history = self.resolve_op(path, "")?;
        let obj = self.get(&history).await?;
        let query_rel = obj
            .children
            .iter()
            .find(|c| {
                c.tag == "op"
                    && (c.get("name") == Some("query")
                        || c.get("out").is_some_and(|o| o.contains("HistoryQueryOut")))
            })
            .and_then(|c| c.get("href"))
            .unwrap_or("~historyQuery");
        let op = rel(&history, query_rel)?;

        let out = match self
            .post(&op, Some(&history_filter(start, end, limit)))
            .await
        {
            Ok(out) => out,
            Err(post_err) => {
                if !should_fallback_to_get(&post_err) {
                    return Err(post_err);
                }
                let mut url = op;
                {
                    let mut q = url.query_pairs_mut();
                    if let Some(s) = start {
                        q.append_pair("start", &format_abstime(s));
                    }
                    if let Some(e) = end {
                        q.append_pair("end", &format_abstime(e));
                    }
                    if let Some(l) = limit {
                        q.append_pair("limit", &l.to_string());
                    }
                }
                self.get(&url).await?
            }
        };

        let mut samples = history_samples(&out);
        samples.sort_by_key(|s| s.ts);
        if let Some(l) = limit {
            samples.truncate(l);
        }
        Ok(samples)
    }

    /// Query history samples for `(station, point)` under `/obix/histories/{station}/{point}/`.
    pub async fn read_history(
        &self,
        station: &str,
        point: &str,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        limit: Option<usize>,
    ) -> Result<Vec<HistorySample>> {
        let station = validate_segment(station)?;
        let point = validate_segment(point)?;
        let path = format!("histories/{station}/{point}/");
        self.read_history_at(&path, start, end, limit).await
    }

    /// Read alarms from the lobby's alarm subject or Niagara's default `AlarmService/~alarmQuery/`.
    pub async fn read_alarms(
        &self,
        lobby: Option<&Lobby>,
        start: Option<Timestamp>,
        end: Option<Timestamp>,
        limit: Option<usize>,
    ) -> Result<Vec<RemoteAlarm>> {
        let (base_url, source) = match lobby.and_then(|l| l.alarms.as_ref()) {
            Some(subject) => {
                let subject = with_slash(subject.clone());
                let el = self.get(&subject).await?;
                let query = el
                    .children
                    .iter()
                    .find(|c| c.tag == "op" && c.get("name") == Some("query"));
                match query.and_then(|q| q.get("href")) {
                    Some(q) if start.is_some() || end.is_some() || limit.is_some() => {
                        let url = rel(&subject, q)?;
                        match self
                            .post(&url, Some(&alarm_filter(start, end, limit)))
                            .await
                        {
                            Ok(res) => (url, res),
                            Err(
                                err @ (ObixError::Unsupported(_)
                                | ObixError::HttpStatus {
                                    status: 405 | 501, ..
                                }),
                            ) => {
                                if !alarm_elements(&el).is_empty() {
                                    (subject, el)
                                } else {
                                    return Err(err);
                                }
                            }
                            Err(err) => return Err(err),
                        }
                    }
                    _ => (subject, el),
                }
            }
            None => {
                let url = self.resolve_op("config/Services/AlarmService", "~alarmQuery/")?;
                let out = self
                    .post(&url, Some(&alarm_filter(start, end, limit)))
                    .await?;
                (url, out)
            }
        };

        let mut alarms: Vec<RemoteAlarm> = alarm_elements(&source)
            .into_iter()
            .map(|a| {
                let href = a
                    .get("href")
                    .and_then(|h| rel(&base_url, h).ok())
                    .map(|u| path_of(&u))
                    .unwrap_or_default();
                alarm_of(a, &href)
            })
            .filter(|a| start.is_none_or(|s| a.timestamp.is_none_or(|t| t >= s)))
            .filter(|a| end.is_none_or(|e| a.timestamp.is_none_or(|t| t <= e)))
            .collect();

        alarms.sort_by_key(|a| Reverse(a.timestamp));
        if let Some(l) = limit {
            alarms.truncate(l);
        }
        Ok(alarms)
    }

    /// Browse one oBIX folder/station/device URL and classify its child references.
    pub async fn browse_folder(&self, url: &Url) -> Result<Vec<DiscoveredNode>> {
        let base = with_slash(url.clone());
        let el = self.get(&base).await?;
        let mut nodes = Vec::new();

        for child in &el.children {
            let Some(raw_href) = child.get("href") else {
                continue;
            };
            let is_attr = child.get("is").unwrap_or_default();
            if is_attr.is_empty() && child.tag != "ref" {
                continue;
            }
            let Ok(resolved) = rel(&base, raw_href) else {
                continue;
            };

            let kind = if child.is("Point") || is_point(child) {
                NodeKind::Point
            } else if is_device(child) {
                NodeKind::Device
            } else if child.is("baja:Station") || child.is("Station") {
                NodeKind::Station
            } else if child.is("baja:Folder") || child.is("Folder") {
                NodeKind::Folder
            } else {
                continue;
            };

            let (data_type, writable, enabled) = if kind == NodeKind::Point {
                let pk = point_kind(child);
                let dt = pk.map(|k| match k {
                    PointKind::Numeric => DataType::Real,
                    PointKind::Boolean => DataType::Bool,
                    PointKind::Enum => DataType::Enum,
                    PointKind::Str => DataType::Str,
                });
                (dt, is_writable(child), pk.is_some())
            } else {
                (None, false, true)
            };

            let name = child.get("name").map(str::to_string).unwrap_or_else(|| {
                resolved
                    .path()
                    .trim_end_matches('/')
                    .rsplit('/')
                    .next()
                    .unwrap_or_default()
                    .to_string()
            });

            nodes.push(DiscoveredNode {
                name,
                href: path_of(&resolved),
                kind,
                data_type,
                writable,
                enabled,
                sub_nodes: Vec::new(),
            });
        }

        Ok(nodes)
    }

    /// Recursively discover folders, stations, devices, and points bounded by `max_depth` and `max_requests`.
    pub async fn discover_tree(
        &self,
        root: &Url,
        max_depth: usize,
        max_requests: usize,
    ) -> Result<Vec<DiscoveredNode>> {
        if max_requests == 0 {
            return Ok(Vec::new());
        }
        let mut remaining = max_requests.saturating_sub(1);
        let mut visited = HashSet::new();
        let root_url = with_slash(root.clone());
        visited.insert(href_key(&root_url));
        let mut nodes = self.browse_folder(&root_url).await?;
        self.discover_children(
            &root_url,
            &mut nodes,
            max_depth,
            &mut remaining,
            &mut visited,
        )
        .await?;
        Ok(nodes)
    }

    fn discover_children<'a>(
        &'a self,
        parent_url: &'a Url,
        nodes: &'a mut [DiscoveredNode],
        depth_remaining: usize,
        requests_remaining: &'a mut usize,
        visited: &'a mut HashSet<String>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            if depth_remaining == 0 || *requests_remaining == 0 {
                return Ok(());
            }
            for node in nodes.iter_mut() {
                if !matches!(
                    node.kind,
                    NodeKind::Folder | NodeKind::Station | NodeKind::Device
                ) {
                    continue;
                }
                if *requests_remaining == 0 {
                    break;
                }
                let Ok(child_url) = rel(parent_url, &node.href).map(with_slash) else {
                    continue;
                };
                if !visited.insert(href_key(&child_url)) {
                    continue;
                }
                *requests_remaining = requests_remaining.saturating_sub(1);
                if let Ok(mut children) = self.browse_folder(&child_url).await {
                    self.discover_children(
                        &child_url,
                        &mut children,
                        depth_remaining.saturating_sub(1),
                        requests_remaining,
                        visited,
                    )
                    .await?;
                    node.sub_nodes = children;
                }
            }
            Ok(())
        })
    }

    /// Discover points under `folder_path` (or the lobby root if `None`) and export them in `format`.
    pub async fn export_points(
        &self,
        folder_path: Option<&str>,
        max_depth: usize,
        max_requests: usize,
        format: ExportFormat,
    ) -> Result<String> {
        let root = match folder_path.map(str::trim).filter(|s| !s.is_empty()) {
            Some(path) => self.resolve_op(path, "")?,
            None => with_slash(self.cfg.url.clone()),
        };

        let tree = self.discover_tree(&root, max_depth, max_requests).await?;
        match format {
            ExportFormat::NestedJson => serde_json::to_string_pretty(&tree)
                .map_err(|e| ObixError::Serialization(e.to_string())),
            ExportFormat::FlatJson => {
                let mut flat = Vec::new();
                collect_flat_points(&tree, &mut flat);
                flat.sort_by(|a, b| a.href.cmp(&b.href));
                serde_json::to_string_pretty(&flat)
                    .map_err(|e| ObixError::Serialization(e.to_string()))
            }
            ExportFormat::UrlList => {
                let mut flat = Vec::new();
                collect_flat_points(&tree, &mut flat);
                let mut urls: Vec<String> = flat
                    .into_iter()
                    .filter_map(|p| rel(&root, &p.href).ok().map(|u| u.to_string()))
                    .collect();
                urls.sort();
                Ok(urls.join("\n"))
            }
        }
    }
}

fn collect_flat_points(nodes: &[DiscoveredNode], out: &mut Vec<DiscoveredNode>) {
    for node in nodes {
        match node.kind {
            NodeKind::Point => {
                let mut leaf = node.clone();
                leaf.sub_nodes.clear();
                out.push(leaf);
            }
            NodeKind::Folder | NodeKind::Station | NodeKind::Device => {
                collect_flat_points(&node.sub_nodes, out);
            }
        }
    }
}

fn validate_segment(raw: &str) -> Result<&str> {
    let seg = raw.trim();
    if seg.is_empty()
        || seg == "."
        || seg == ".."
        || seg.chars().any(|c| {
            matches!(c, '/' | '\\' | '?' | '#' | '%') || c.is_whitespace() || c.is_control()
        })
    {
        return Err(ObixError::InvalidInput(
            "station and point must be single non-empty path segments".into(),
        ));
    }
    Ok(seg)
}

fn validate_priority_level(level: u8) -> Result<()> {
    if !(1..=16).contains(&level) {
        return Err(ObixError::InvalidInput(format!(
            "priority slot level must be between 1 and 16, got {level}"
        )));
    }
    Ok(())
}

fn default_value_for(data_type: DataType) -> ObixValue {
    match data_type {
        DataType::Bool => ObixValue::Bool(false),
        DataType::Int => ObixValue::Int(0),
        DataType::Real => ObixValue::Real(0.0),
        DataType::Str | DataType::Date | DataType::Time => ObixValue::Str(String::new()),
        DataType::Enum => ObixValue::Enum {
            ordinal: Some(0),
            tag: "0".to_string(),
        },
        DataType::AbsTime => ObixValue::AbsTime(Timestamp::UNIX_EPOCH),
        DataType::RelTime => ObixValue::RelTime(Duration::ZERO),
        DataType::List | DataType::Href => ObixValue::Null,
    }
}

fn should_fallback_to_get(err: &ObixError) -> bool {
    matches!(
        err,
        ObixError::HttpStatus {
            status: 400 | 404 | 405 | 501,
            ..
        } | ObixError::Unsupported(_)
    )
}

fn history_ref(el: &El, href: &Url, folder: Option<String>) -> RemoteHistory {
    let path = path_of(href);
    let name = el.get("name").map(str::to_string).unwrap_or_else(|| {
        path.trim_end_matches('/')
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .to_string()
    });
    RemoteHistory {
        name,
        href: path,
        display: el.get("display").map(str::to_string),
        folder,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::xml::parse;

    #[cfg(feature = "aws-lc-rs")]
    #[test]
    fn config_debug_redacts_password() {
        let mut cfg = ObixConfig::from_host(
            "127.0.0.1",
            8443,
            true,
            Some("admin".into()),
            Some("super-secret".into()),
        )
        .unwrap();
        cfg.proxy = Some("http://proxyuser:proxypass@127.0.0.1:8888".into());

        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("super-secret"), "{dbg}");
        assert!(!dbg.contains("proxypass"), "{dbg}");
        assert!(dbg.contains("[REDACTED]"), "{dbg}");

        let client = ObixClient::new(cfg).unwrap();
        let client_dbg = format!("{client:?}");
        assert!(!client_dbg.contains("super-secret"), "{client_dbg}");
        assert!(client_dbg.contains("[REDACTED]"), "{client_dbg}");
    }

    #[cfg(not(feature = "aws-lc-rs"))]
    #[test]
    fn client_new_requires_crypto_provider_without_default_feature() {
        let cfg = ObixConfig::from_host("127.0.0.1", 8080, false, None, None).unwrap();
        assert!(matches!(
            ObixClient::new(cfg),
            Err(ObixError::InvalidInput(_))
        ));
    }

    #[test]
    fn from_host_rejects_delimiters_and_accepts_valid_hosts() {
        for bad in [
            "example.com/evil",
            "example.com?a=1",
            "example.com#frag",
            "user@example.com",
            "example.com\\evil",
            "example.com:8080",
            "[::1]:8080",
            "[::1",
        ] {
            assert!(
                matches!(
                    ObixConfig::from_host(bad, 8080, false, None, None),
                    Err(ObixError::InvalidUrl(_))
                ),
                "host {bad:?} should be rejected"
            );
        }

        let local = ObixConfig::from_host("station.local", 443, true, None, None).unwrap();
        assert_eq!(local.url.as_str(), "https://station.local/obix/");

        let ipv4 = ObixConfig::from_host("192.168.1.10", 8080, false, None, None).unwrap();
        assert_eq!(ipv4.url.as_str(), "http://192.168.1.10:8080/obix/");

        let ipv6_bare = ObixConfig::from_host("::1", 8443, true, None, None).unwrap();
        assert_eq!(ipv6_bare.url.as_str(), "https://[::1]:8443/obix/");

        let ipv6_bracketed = ObixConfig::from_host("[::1]", 80, false, None, None).unwrap();
        assert_eq!(ipv6_bracketed.url.as_str(), "http://[::1]/obix/");
    }

    #[cfg(feature = "aws-lc-rs")]
    #[test]
    fn url_resolution_and_origin_pinning() {
        let cfg = ObixConfig::from_host("station.local", 443, true, None, None).unwrap();
        let client = ObixClient::new(cfg).unwrap();

        assert_eq!(
            client.resolve_op("/config/AHU/temp1", "").unwrap().as_str(),
            "https://station.local/obix/config/AHU/temp1/"
        );
        assert_eq!(
            client
                .resolve_op("/obix/config/AHU/temp1/", "set")
                .unwrap()
                .as_str(),
            "https://station.local/obix/config/AHU/temp1/set"
        );
        assert_eq!(
            client.resolve("about/").unwrap().as_str(),
            "https://station.local/obix/about/"
        );
        assert!(client.resolve("/config//bad/").is_err());

        let pinned = rel(
            client.lobby_url(),
            "http://user:pass@evil.example:9999/obix/watchService/watch1/",
        )
        .unwrap();
        assert_eq!(
            pinned.as_str(),
            "https://station.local/obix/watchService/watch1/"
        );
    }

    #[test]
    fn lobby_and_watch_ops_resolve() {
        let base = Url::parse("http://h:8080/obix/").unwrap();
        let lobby_el = parse(
            r#"<obj href="/obix/" is="obix:Lobby"><ref name="about" href="about/"/><op name="batch" href="batch/" in="obix:BatchIn"/><ref name="watchService" href="watchService/" is="obix:WatchService"/><ref name="config" href="config/"/></obj>"#,
        )
        .unwrap()
        .unwrap();
        let lobby = Lobby::from_el(&base, &lobby_el);
        assert_eq!(lobby.batch.unwrap().as_str(), "http://h:8080/obix/batch/");
        assert_eq!(lobby.config.unwrap().path(), "/obix/config/");
        assert!(lobby.histories.is_none());

        let make = Url::parse("http://h:8080/obix/watchService/make").unwrap();
        let watch_el = parse(
            r#"<obj href="/obix/watchService/watch3/" is="obix:Watch"><reltime name="lease" href="lease/" val="PT1M"/><op name="add" href="add/"/></obj>"#,
        )
        .unwrap()
        .unwrap();
        let ops = WatchOps::from_el(&make, &watch_el).unwrap();
        assert_eq!(
            ops.add.as_str(),
            "http://h:8080/obix/watchService/watch3/add/"
        );
        assert_eq!(
            ops.poll_changes.as_str(),
            "http://h:8080/obix/watchService/watch3/pollChanges"
        );
        assert_eq!(
            ops.lease.as_str(),
            "http://h:8080/obix/watchService/watch3/lease/"
        );
        assert_eq!(
            href_key(&Url::parse("https://x/obix/config/a/").unwrap()),
            "/obix/config/a"
        );
    }

    #[test]
    fn lobby_without_trailing_slash_resolves_under_obix() {
        let base = Url::parse("https://station/obix").unwrap();
        let lobby_el = parse(
            r#"<obj href="/obix/" is="obix:Lobby">
                <ref name="about" href="about/" is="obix:About"/>
                <op name="batch" href="batch/" in="obix:BatchIn"/>
                <ref name="config" href="config/" is="baja:Station"/>
                <ref name="watchService" href="watchService/" is="obix:WatchService"/>
                <ref name="histories" href="histories/" is="obix:HistoryService"/>
                <ref name="alarms" href="alarms/" is="obix:AlarmSubject"/>
            </obj>"#,
        )
        .unwrap()
        .unwrap();
        let lobby = Lobby::from_el(&base, &lobby_el);
        assert_eq!(lobby.about.unwrap().as_str(), "https://station/obix/about/");
        assert_eq!(lobby.batch.unwrap().as_str(), "https://station/obix/batch/");
        assert_eq!(
            lobby.config.unwrap().as_str(),
            "https://station/obix/config/"
        );
        assert_eq!(
            lobby.watch_service.unwrap().as_str(),
            "https://station/obix/watchService/"
        );
        assert_eq!(
            lobby.histories.unwrap().as_str(),
            "https://station/obix/histories/"
        );
        assert_eq!(
            lobby.alarms.unwrap().as_str(),
            "https://station/obix/alarms/"
        );
    }

    #[test]
    fn redact_raw_url_strips_userinfo_in_error_paths() {
        assert_eq!(
            redact_raw_url("https://user:s3cr3t@host:bad/obix/"),
            "https://[REDACTED]@host:bad/obix/"
        );
        assert_eq!(
            redact_raw_url("user:p@ss@host:bad/obix?q=a@b"),
            "[REDACTED]@host:bad/obix?q=a@b"
        );
        assert_eq!(
            redact_raw_url("https://host:bad/obix/?q=a@b"),
            "https://host:bad/obix/?q=a@b"
        );

        let base = Url::parse("https://station/obix/").unwrap();
        let rel_err = rel(&base, "https://user:s3cr3t@host:bad/obix/")
            .unwrap_err()
            .to_string();
        assert!(!rel_err.contains("s3cr3t"), "{rel_err}");
        assert!(!rel_err.contains("user"), "{rel_err}");
        assert!(rel_err.contains("[REDACTED]"), "{rel_err}");

        #[cfg(feature = "aws-lc-rs")]
        {
            let client = ObixClient::new(ObixConfig::new(base)).unwrap();
            let resolve_err = client
                .resolve("https://user:s3cr3t@host/obix//bad")
                .unwrap_err()
                .to_string();
            assert!(!resolve_err.contains("s3cr3t"), "{resolve_err}");
            assert!(!resolve_err.contains("user"), "{resolve_err}");
            assert!(resolve_err.contains("[REDACTED]"), "{resolve_err}");
        }
    }

    #[cfg(feature = "aws-lc-rs")]
    #[tokio::test]
    async fn read_history_rejects_invalid_path_segments() {
        let cfg = ObixConfig::from_host("127.0.0.1", 8080, false, None, None).unwrap();
        let client = ObixClient::new(cfg).unwrap();

        for bad in [
            "", "   ", ".", "..", "a?b", "a#b", "a%2Fb", "a\\b", "a/b", "a b", "a\nb",
        ] {
            assert!(
                matches!(
                    client.read_history(bad, "pt", None, None, None).await,
                    Err(ObixError::InvalidInput(_))
                ),
                "station {bad:?} should be rejected"
            );
            assert!(
                matches!(
                    client.read_history("st", bad, None, None, None).await,
                    Err(ObixError::InvalidInput(_))
                ),
                "point {bad:?} should be rejected"
            );
        }
    }
}
