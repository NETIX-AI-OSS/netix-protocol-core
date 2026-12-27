use std::fmt::Write as _;
use std::time::Duration;

use jiff::civil::{Date, DateTime};
use jiff::tz::Offset;
use jiff::Timestamp;
use quick_xml::events::{BytesStart, Event};
use quick_xml::{Reader, XmlVersion};

use crate::error::{ObixError, Result};

/// The oBIX 1.x XML namespace URI.
pub const OBIX_NS: &str = "http://obix.org/ns/schema/1.0";

/// Default upper bounds applied by [`parse`].
pub const DEFAULT_MAX_XML_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_MAX_XML_DEPTH: usize = 64;
pub const DEFAULT_MAX_XML_ATTRS: usize = 256;
pub const DEFAULT_MAX_XML_ELEMENTS: usize = 50_000;

/// Resource bounds enforced by [`parse_with_limits`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct XmlLimits {
    pub max_bytes: usize,
    pub max_depth: usize,
    pub max_attrs: usize,
    pub max_elements: usize,
}

impl Default for XmlLimits {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_MAX_XML_BYTES,
            max_depth: DEFAULT_MAX_XML_DEPTH,
            max_attrs: DEFAULT_MAX_XML_ATTRS,
            max_elements: DEFAULT_MAX_XML_ELEMENTS,
        }
    }
}

/// An oBIX XML element tree.
///
/// oBIX carries object values in attributes rather than element text.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct El {
    pub tag: String,
    pub attrs: Vec<(String, String)>,
    pub children: Vec<El>,
}

impl El {
    /// Create an empty element with the given local tag name.
    pub fn new(tag: impl Into<String>) -> Self {
        Self {
            tag: tag.into(),
            attrs: Vec::new(),
            children: Vec::new(),
        }
    }

    /// Builder-style attribute setter (replaces an existing attribute with the same name).
    pub fn attr(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.set(name, value);
        self
    }

    /// Set or replace an attribute in place.
    pub fn set(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        let value = value.into();
        match self.attrs.iter_mut().find(|(k, _)| *k == name) {
            Some((_, existing)) => *existing = value,
            None => self.attrs.push((name, value)),
        }
    }

    /// Builder-style optional attribute setter.
    pub fn opt(self, name: impl Into<String>, value: Option<impl Into<String>>) -> Self {
        match value {
            Some(v) => self.attr(name, v),
            None => self,
        }
    }

    /// Builder-style child element appender.
    pub fn child(mut self, child: El) -> Self {
        self.children.push(child);
        self
    }

    /// Append a child element in place.
    pub fn push(&mut self, child: El) {
        self.children.push(child);
    }

    /// Look up an attribute value by name.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.attrs
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// Return the first child element whose `name` attribute equals `name`.
    pub fn named(&self, name: &str) -> Option<&El> {
        self.children.iter().find(|c| c.get("name") == Some(name))
    }

    /// Iterate over direct children with the given tag name.
    pub fn tagged<'a>(&'a self, tag: &'a str) -> impl Iterator<Item = &'a El> + 'a {
        self.children.iter().filter(move |c| c.tag == tag)
    }

    /// Return `true` when the whitespace-delimited `is` attribute contains `contract`.
    pub fn is(&self, contract: &str) -> bool {
        if contract.is_empty() {
            return false;
        }
        let is_unqualified = !contract.contains([':', '/']);
        let has_colon = contract.contains(':');
        self.get("is").is_some_and(|is| {
            is.split_whitespace().any(|c| {
                c == contract
                    || (is_unqualified
                        && c.rsplit_once([':', '/'])
                            .is_some_and(|(_, local)| local == contract))
                    || (has_colon && c.rsplit_once('/').is_some_and(|(_, tail)| tail == contract))
            })
        })
    }

    /// Serialize as an oBIX XML document root (includes `xmlns="http://obix.org/ns/schema/1.0"`).
    pub fn to_xml(&self) -> String {
        let mut out = String::new();
        write_el(&mut out, self, true);
        out
    }

    /// Serialize as an XML fragment without adding an `xmlns` attribute on the root.
    pub fn to_xml_fragment(&self) -> String {
        let mut out = String::new();
        write_el(&mut out, self, false);
        out
    }
}

fn escape_into(out: &mut String, s: &str) {
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\n' => out.push_str("&#10;"),
            '\r' => out.push_str("&#13;"),
            '\t' => out.push_str("&#9;"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "&#{};", c as u32);
            }
            c => out.push(c),
        }
    }
}

fn write_el(out: &mut String, el: &El, root: bool) {
    out.push('<');
    out.push_str(&el.tag);
    if root && el.get("xmlns").is_none() {
        out.push_str(" xmlns=\"");
        out.push_str(OBIX_NS);
        out.push('"');
    }
    for (k, v) in &el.attrs {
        out.push(' ');
        out.push_str(k);
        out.push_str("=\"");
        escape_into(out, v);
        out.push('"');
    }
    if el.children.is_empty() {
        out.push_str("/>");
        return;
    }
    out.push('>');
    for child in &el.children {
        write_el(out, child, false);
    }
    out.push_str("</");
    out.push_str(&el.tag);
    out.push('>');
}

fn local_name(raw: &str) -> String {
    raw.rsplit(':').next().unwrap_or(raw).to_string()
}

fn open_element(e: &BytesStart<'_>, limits: &XmlLimits) -> Result<El> {
    let tag = local_name(e.name().into_inner());
    let mut el = El::new(tag);

    for (index, attr_res) in e.attributes().enumerate() {
        if index >= limits.max_attrs {
            return Err(ObixError::Xml(format!(
                "XML attribute limit ({}) exceeded",
                limits.max_attrs
            )));
        }
        let attr =
            attr_res.map_err(|err| ObixError::Xml(format!("malformed XML attribute: {err}")))?;
        let raw_key = attr.key.into_inner();
        if raw_key == "xmlns" || raw_key.starts_with("xmlns:") {
            continue;
        }
        let key = local_name(raw_key);
        let value = attr
            .normalized_value(XmlVersion::Implicit1_0)
            .map_err(|err| ObixError::Xml(format!("malformed XML attribute value: {err}")))?;
        el.attrs.push((key, value.into_owned()));
    }

    Ok(el)
}

/// Parse an oBIX XML document using [`XmlLimits::default()`].
///
/// An empty or whitespace-only document returns `Ok(None)`.
pub fn parse(text: &str) -> Result<Option<El>> {
    parse_with_limits(text, &XmlLimits::default())
}

/// Parse an oBIX XML document while enforcing `limits`.
///
/// Namespace prefixes on tags and attributes are stripped cleanly.
pub fn parse_with_limits(text: &str, limits: &XmlLimits) -> Result<Option<El>> {
    if text.len() > limits.max_bytes {
        return Err(ObixError::Xml(format!(
            "XML document ({} bytes) exceeds limit ({} bytes)",
            text.len(),
            limits.max_bytes
        )));
    }
    if text.trim().is_empty() {
        return Ok(None);
    }

    let mut reader = Reader::from_str(text);
    let mut stack: Vec<El> = Vec::new();
    let mut elements = 0usize;
    let mut root: Option<El> = None;

    loop {
        let ev = reader
            .read_event()
            .map_err(|err| ObixError::Xml(format!("XML parse error: {err}")))?;

        match ev {
            Event::Start(e) => {
                if root.is_some() {
                    return Err(ObixError::Xml(
                        "unexpected second root element in XML document".into(),
                    ));
                }
                elements += 1;
                if elements > limits.max_elements {
                    return Err(ObixError::Xml(format!(
                        "XML element limit ({}) exceeded",
                        limits.max_elements
                    )));
                }
                if stack.len() >= limits.max_depth {
                    return Err(ObixError::Xml(format!(
                        "XML nesting depth limit ({}) exceeded",
                        limits.max_depth
                    )));
                }
                stack.push(open_element(&e, limits)?);
            }
            Event::Empty(e) => {
                if root.is_some() {
                    return Err(ObixError::Xml(
                        "unexpected second root element in XML document".into(),
                    ));
                }
                elements += 1;
                if elements > limits.max_elements {
                    return Err(ObixError::Xml(format!(
                        "XML element limit ({}) exceeded",
                        limits.max_elements
                    )));
                }
                if stack.len() >= limits.max_depth {
                    return Err(ObixError::Xml(format!(
                        "XML nesting depth limit ({}) exceeded",
                        limits.max_depth
                    )));
                }
                let el = open_element(&e, limits)?;
                match stack.last_mut() {
                    Some(parent) => parent.children.push(el),
                    None => root = Some(el),
                }
            }
            Event::End(e) => {
                let end_tag = local_name(e.name().into_inner());
                let el = stack
                    .pop()
                    .ok_or_else(|| ObixError::Xml("unbalanced XML end tag".into()))?;
                if el.tag != end_tag {
                    return Err(ObixError::Xml(format!(
                        "mismatched XML end tag: expected </{}>, found </{end_tag}>",
                        el.tag
                    )));
                }
                match stack.last_mut() {
                    Some(parent) => parent.children.push(el),
                    None => root = Some(el),
                }
            }
            Event::Text(t) => {
                if stack.is_empty() && !t.as_ref().trim().is_empty() {
                    let msg = if root.is_some() {
                        "unexpected trailing text after XML root element"
                    } else {
                        "unexpected text before XML root element"
                    };
                    return Err(ObixError::Xml(msg.into()));
                }
            }
            Event::Eof => {
                if !stack.is_empty() {
                    return Err(ObixError::Xml("unexpected end of XML document".into()));
                }
                return Ok(root);
            }
            Event::Comment(_) | Event::Decl(_) | Event::PI(_) => {}
            Event::DocType(_) => {
                if root.is_some() {
                    return Err(ObixError::Xml(
                        "unexpected trailing DOCTYPE after XML root element".into(),
                    ));
                }
            }
            Event::CData(_) | Event::GeneralRef(_) => {
                if stack.is_empty() {
                    return Err(ObixError::Xml(
                        "unexpected character data or entity reference outside XML root element"
                            .into(),
                    ));
                }
            }
        }
    }
}

/// Format a [`Duration`] as an ISO 8601 `reltime` string (`PT0S`, `PT1.5S`, `P1DT2H3M4S`).
pub fn format_reltime(d: Duration) -> String {
    if d.is_zero() {
        return "PT0S".to_string();
    }

    let total_secs = d.as_secs();
    let nanos = d.subsec_nanos();
    let days = total_secs / 86_400;
    let rem = total_secs % 86_400;
    let hours = rem / 3_600;
    let rem = rem % 3_600;
    let minutes = rem / 60;
    let seconds = rem % 60;

    let mut out = String::from("P");
    if days > 0 {
        let _ = write!(out, "{days}D");
    }

    let has_time = hours > 0 || minutes > 0 || seconds > 0 || nanos > 0;
    if has_time {
        out.push('T');
        if hours > 0 {
            let _ = write!(out, "{hours}H");
        }
        if minutes > 0 {
            let _ = write!(out, "{minutes}M");
        }
        if seconds > 0 || nanos > 0 {
            if nanos == 0 {
                let _ = write!(out, "{seconds}S");
            } else {
                let frac_full = format!("{nanos:09}");
                let frac = frac_full.trim_end_matches('0');
                let _ = write!(out, "{seconds}.{frac}S");
            }
        }
    }

    out
}

/// Parse an ISO 8601 `reltime` duration (`PT0S`, `PT5M`, `P1DT2H`, `PT0.5S`).
///
/// Negative durations and malformed inputs return `None`.
pub fn parse_reltime(s: &str) -> Option<Duration> {
    let t = s.trim();
    let rest = t.strip_prefix('P')?;
    if rest.is_empty() {
        return None;
    }

    let mut secs = 0f64;
    let mut in_time = false;
    let mut num = String::new();
    let mut saw_unit = false;
    let mut saw_time_unit = false;
    let mut saw_fraction = false;
    let mut last_rank: Option<u8> = None;

    for c in rest.chars() {
        match c {
            'T' if !in_time && num.is_empty() && !saw_fraction => {
                in_time = true;
            }
            '0'..='9' | '.' => {
                if saw_fraction {
                    return None;
                }
                num.push(c);
            }
            unit => {
                if num.is_empty() || num.starts_with('.') || num.ends_with('.') || saw_fraction {
                    return None;
                }
                let n: f64 = num.parse().ok()?;
                if !n.is_finite() || n < 0.0 {
                    return None;
                }
                if num.contains('.') {
                    saw_fraction = true;
                }
                num.clear();
                let (rank, multiplier) = match (in_time, unit) {
                    (false, 'Y') => (0, 365.0 * 86_400.0),
                    (false, 'M') => (1, 30.0 * 86_400.0),
                    (false, 'W') => (2, 604_800.0),
                    (false, 'D') => (3, 86_400.0),
                    (true, 'H') => (4, 3_600.0),
                    (true, 'M') => (5, 60.0),
                    (true, 'S') => (6, 1.0),
                    _ => return None,
                };
                if last_rank.is_some_and(|prev| rank <= prev) {
                    return None;
                }
                last_rank = Some(rank);
                secs += n * multiplier;
                saw_unit = true;
                if in_time {
                    saw_time_unit = true;
                }
            }
        }
    }

    if !saw_unit || (in_time && !saw_time_unit) || !num.is_empty() || !secs.is_finite() {
        return None;
    }

    Duration::try_from_secs_f64(secs).ok()
}

/// Format a [`Timestamp`] as an RFC 3339 UTC `abstime` string.
pub fn format_abstime(ts: Timestamp) -> String {
    ts.to_string()
}

/// Parse an oBIX `abstime` value.
///
/// Supports RFC 3339 (`Z` or `±HH:MM` with optional fractional seconds), compact numeric offsets
/// (`±HHMM`), legacy `UTC` suffix, naive ISO datetimes (interpreted as UTC), and `YYYY-MM-DD`.
pub fn parse_abstime(s: &str) -> Option<Timestamp> {
    let t = s.trim();
    if t.is_empty() {
        return None;
    }

    if let Ok(ts) = t.parse::<Timestamp>() {
        return Some(ts);
    }

    // Legacy Python strftime("%Y-%m-%dT%H:%M:%SUTC")
    if let Some(prefix) = t.strip_suffix("UTC") {
        let with_z = format!("{prefix}Z");
        if let Ok(ts) = with_z.parse::<Timestamp>() {
            return Some(ts);
        }
    }

    // Numeric offset without colon (e.g. 2019-06-26T08:50:01.059+0800)
    if t.len() >= 5 {
        let split_at = t.len().saturating_sub(5);
        if let (Some(dt_part), Some(off_part)) = (t.get(..split_at), t.get(split_at..)) {
            let bytes = off_part.as_bytes();
            if (bytes.first() == Some(&b'+') || bytes.first() == Some(&b'-'))
                && bytes
                    .get(1..)
                    .is_some_and(|rest| rest.len() == 4 && rest.iter().all(u8::is_ascii_digit))
            {
                if let (Some(sign), Some(hh), Some(mm)) =
                    (off_part.get(..1), off_part.get(1..3), off_part.get(3..5))
                {
                    let normalized = format!("{dt_part}{sign}{hh}:{mm}");
                    if let Ok(ts) = normalized.parse::<Timestamp>() {
                        return Some(ts);
                    }
                }
            }
        }
    }

    // Naive datetime (interpreted as UTC)
    if let Ok(dt) = t.parse::<DateTime>() {
        return Offset::UTC.to_timestamp(dt).ok();
    }

    // Date-only (00:00:00 UTC)
    if let Ok(d) = t.parse::<Date>() {
        return Offset::UTC.to_timestamp(d.at(0, 0, 0, 0)).ok();
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_elements_and_strips_namespaces() {
        let el = El::new("obj")
            .attr("href", "/obix/a b/")
            .attr("display", "21 °C <ok> & \"x\" 'y'\n\t")
            .child(El::new("real").attr("name", "out").attr("val", "1.5"));
        let xml = el.to_xml();
        assert!(
            xml.starts_with("<obj xmlns=\"http://obix.org/ns/schema/1.0\" href="),
            "{xml}"
        );
        assert!(xml.contains("&lt;ok&gt; &amp; &quot;x&quot; &apos;y&apos;&#10;&#9;"));

        let frag = El::new("real").attr("val", "42").to_xml_fragment();
        assert_eq!(frag, "<real val=\"42\"/>");

        let back = parse(&xml).unwrap().unwrap();
        assert_eq!(back.get("display"), Some("21 °C <ok> & \"x\" 'y'\n\t"));
        assert_eq!(back.named("out").unwrap().get("val"), Some("1.5"));

        let ns = parse(
            "<ns0:obj xmlns:ns0=\"x\"><ns0:reltime name=\"duration\" val=\"PT0S\"></ns0:reltime></ns0:obj>",
        )
        .unwrap()
        .unwrap();
        assert_eq!(ns.tag, "obj");
        assert_eq!(ns.children[0].tag, "reltime");
        assert!(parse("").unwrap().is_none());
        assert!(parse("   \n\t ").unwrap().is_none());
        assert!(parse("<obj><real></obj>").is_err());
        assert!(parse("<obj>").is_err());
        assert!(parse("<obj/><extra/>").is_err());
        assert!(parse("<obj/>trailing").is_err());
        assert!(parse("garbage<obj/>").is_err());
        assert!(parse("   <!-- ok -->\n<?xml version=\"1.0\"?><obj/>").is_ok());
        assert!(parse("<![CDATA[bad]]><obj/>").is_err());
        assert!(parse("<obj/><![CDATA[bad]]>").is_err());
        assert!(parse("&amp;<obj/>").is_err());
        assert!(parse("<obj/>&amp;").is_err());
        assert!(El::new("obj")
            .attr("is", "obix:Point control:NumericPoint")
            .is("NumericPoint"));

        let doc = parse(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!-- c --><obj><real name=\"a\" val=\"1\"/><real name=\"b\" val=\"2\"/><str name=\"c\"/></obj>",
        )
        .unwrap()
        .unwrap();
        assert_eq!(doc.tagged("real").count(), 2);
    }

    #[test]
    fn is_matches_exact_or_qualified_contracts_without_suffix_false_positives() {
        let pt = El::new("real").attr("is", "obix:Point /obix/def/control:NumericWritable");
        assert!(pt.is("Point"));
        assert!(pt.is("obix:Point"));
        assert!(pt.is("NumericWritable"));
        assert!(pt.is("control:NumericWritable"));
        assert!(pt.is("/obix/def/control:NumericWritable"));
        assert!(!pt.is("Writable"));
        assert!(!pt.is("NumericPoint"));

        let path_pt = El::new("obj").attr("is", "/obix/def/control:Point");
        assert!(path_pt.is("Point"));
        assert!(path_pt.is("control:Point"));
        assert!(!path_pt.is("obix:Point"));

        let plain_pt = El::new("obj").attr("is", "Point");
        assert!(plain_pt.is("Point"));
        assert!(!plain_pt.is("obix:Point"));

        assert!(!El::new("obj").attr("is", "NotPoint").is("Point"));
        assert!(!El::new("obj").attr("is", "obix:NotPoint").is("Point"));
        assert!(!El::new("obj").attr("is", "NumericPoint").is("Point"));
        assert!(!El::new("obj").attr("is", "FooAlarm").is("Alarm"));
        assert!(!El::new("obj").attr("is", "FakeLobby").is("Lobby"));
        assert!(!El::new("obj").attr("is", "obix:Point").is(""));

        let err = El::new("err").attr("is", "obix:BadUriErr");
        assert!(err.is("obix:BadUriErr"));
        assert!(err.is("BadUriErr"));
        assert!(!err.is("Err"));

        let dev = El::new("ref").attr("is", "/obix/def/driver:Device");
        assert!(dev.is("driver:Device"));
        assert!(dev.is("Device"));
        assert!(!dev.is("other:Device"));
    }

    #[test]
    fn enforces_xml_limits() {
        let small = XmlLimits {
            max_bytes: 32,
            max_depth: 3,
            max_attrs: 2,
            max_elements: 4,
        };
        assert!(parse_with_limits(&"<obj/>".repeat(10), &small).is_err());
        assert!(parse_with_limits("<a><b><c><d/></c></b></a>", &small).is_err());
        assert!(parse_with_limits("<a x=\"1\" y=\"2\" z=\"3\"/>", &small).is_err());
        assert!(parse_with_limits("<a><b/><b/><b/><b/></a>", &small).is_err());
        assert!(parse_with_limits("<a><b/><c/></a>", &small).is_ok());
    }

    #[test]
    fn formats_and_parses_reltime_and_abstime() {
        assert_eq!(format_reltime(Duration::ZERO), "PT0S");
        assert_eq!(format_reltime(Duration::from_millis(1500)), "PT1.5S");
        assert_eq!(format_reltime(Duration::from_secs(90_061)), "P1DT1H1M1S");
        assert_eq!(format_reltime(Duration::from_secs(86_400)), "P1D");
        assert_eq!(
            parse_reltime(&format_reltime(Duration::from_secs(90_061))),
            Some(Duration::from_secs(90_061))
        );
        assert_eq!(parse_reltime("PT5M"), Some(Duration::from_secs(300)));
        assert_eq!(parse_reltime("P1DT1H"), Some(Duration::from_secs(90_000)));
        assert_eq!(parse_reltime("PT0S"), Some(Duration::ZERO));
        assert_eq!(parse_reltime("P1D"), Some(Duration::from_secs(86_400)));
        assert_eq!(
            parse_reltime("P1DT2H3M4.5S"),
            Some(Duration::from_secs_f64(86_400.0 + 7_200.0 + 180.0 + 4.5))
        );
        assert_eq!(parse_reltime("PT1.5H"), Some(Duration::from_secs(5_400)));
        assert_eq!(parse_reltime("PT1.5S"), Some(Duration::from_millis(1_500)));
        assert!(parse_reltime("PT5").is_none());
        assert!(parse_reltime("-PT5S").is_none());
        assert!(parse_reltime("P").is_none());
        assert!(parse_reltime("PT").is_none());
        assert!(parse_reltime("P1DT").is_none());
        assert!(parse_reltime("PT1H2H").is_none());
        assert!(parse_reltime("PT1M2M").is_none());
        assert!(parse_reltime("PT1S2S").is_none());
        assert!(parse_reltime("P1D1D").is_none());
        assert!(parse_reltime("PT1M2H").is_none());
        assert!(parse_reltime("PT1S2M").is_none());
        assert!(parse_reltime("PT1.5H1M").is_none());
        assert!(parse_reltime("P1.5DT2H").is_none());
        assert!(parse_reltime("PT.5S").is_none());
        assert!(parse_reltime("PT1.S").is_none());

        let t = parse_abstime("2026-10-29T10:00:00.000").unwrap();
        assert_eq!(parse_abstime("2026-10-29T14:00:00+04:00"), Some(t));
        assert_eq!(parse_abstime("2026-10-29T18:00:00.000+0800"), Some(t));
        assert_eq!(parse_abstime("2026-10-29T10:00:00UTC"), Some(t));
        assert_eq!(
            format_abstime(parse_abstime("2026-10-29").unwrap()),
            "2026-10-29T00:00:00Z"
        );
        assert!(parse_abstime("yesterday").is_none());
    }
}
