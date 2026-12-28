#![allow(clippy::unwrap_used)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post, put};
use axum::Router;
use jiff::Timestamp;
use proto_obix::{
    parse, DataType, ExportFormat, NodeKind, ObixClient, ObixConfig, ObixError, ObixValue,
    PointStatus,
};
use tokio::net::TcpListener;

#[derive(Clone)]
struct RecordedRequest {
    method: String,
    path_and_query: String,
    auth: Option<String>,
    body: String,
}

#[derive(Default)]
struct MockState {
    requests: Mutex<Vec<RecordedRequest>>,
    point_val: Mutex<f64>,
    slots: Mutex<HashMap<String, Option<String>>>,
    watch_changed: Mutex<bool>,
    alarm_query_status: Mutex<Option<StatusCode>>,
    alarm_subject_empty: Mutex<bool>,
    alarm_relative_href: Mutex<bool>,
}

type SharedState = Arc<MockState>;

fn xml_resp(status: StatusCode, body: impl Into<String>) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        HeaderValue::from_static("text/xml; charset=utf-8"),
    );
    (status, headers, body.into()).into_response()
}

fn check_auth(headers: &HeaderMap) -> bool {
    // base64("admin:password") == "YWRtaW46cGFzc3dvcmQ="
    headers.get("authorization").and_then(|v| v.to_str().ok()) == Some("Basic YWRtaW46cGFzc3dvcmQ=")
}

fn record(state: &SharedState, method: &str, path: &str, headers: &HeaderMap, body: &[u8]) {
    let mut reqs = state.requests.lock().unwrap();
    reqs.push(RecordedRequest {
        method: method.to_string(),
        path_and_query: path.to_string(),
        auth: headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
        body: String::from_utf8_lossy(body).to_string(),
    });
}

async fn handle_lobby(State(state): State<SharedState>, headers: HeaderMap) -> Response {
    record(&state, "GET", "/obix/", &headers, &[]);
    if !check_auth(&headers) {
        return xml_resp(StatusCode::UNAUTHORIZED, "");
    }
    xml_resp(
        StatusCode::OK,
        r#"<obj href="/obix/" is="obix:Lobby">
            <ref name="about" href="about/" is="obix:About"/>
            <op name="batch" href="batch/" in="obix:BatchIn" out="obix:BatchOut"/>
            <ref name="watchService" href="watchService/" is="obix:WatchService"/>
            <ref name="config" href="config/" is="baja:Station"/>
            <ref name="histories" href="histories/" is="obix:HistoryService"/>
            <ref name="alarms" href="alarms/" is="obix:AlarmSubject"/>
        </obj>"#,
    )
}

async fn handle_about(State(state): State<SharedState>, headers: HeaderMap) -> Response {
    record(&state, "GET", "/obix/about/", &headers, &[]);
    if !check_auth(&headers) {
        return xml_resp(StatusCode::UNAUTHORIZED, "");
    }
    xml_resp(
        StatusCode::OK,
        r#"<obj href="/obix/about/" is="obix:About">
            <str name="serverName" val="Station01"/>
            <str name="vendorName" val="Tridium"/>
            <str name="productName" val="Niagara"/>
            <str name="productVersion" val="4.13.1"/>
            <str name="tz" val="UTC"/>
        </obj>"#,
    )
}

async fn handle_point(State(state): State<SharedState>, headers: HeaderMap) -> Response {
    record(&state, "GET", "/obix/config/station/p/", &headers, &[]);
    if !check_auth(&headers) {
        return xml_resp(StatusCode::UNAUTHORIZED, "");
    }
    let val = *state.point_val.lock().unwrap();
    let slots = state.slots.lock().unwrap();
    let in8_xml = match slots.get("in8").and_then(|v| v.as_deref()) {
        Some(v) => format!(r#"<real name="in8" val="{v}" display="{v}"/>"#),
        None => r#"<real name="in8" val="null" display="{null}"/>"#.to_string(),
    };
    xml_resp(
        StatusCode::OK,
        format!(
            r#"<real name="NumericWritable" href="/obix/config/station/p/" is="obix:NumericWritable obix:NumericPoint obix:Point" writable="true" val="{val}" display="{val} °C {{ok}}" unit="obix:units/celsius">
                <real name="out" val="{val}" display="{val}" status="ok"/>
                <real name="fallback" val="20.0" display="20.0"/>
                <real name="in1" val="null" display="{{null}}"/>
                {in8_xml}
            </real>"#
        ),
    )
}

async fn handle_point_op(
    State(state): State<SharedState>,
    headers: HeaderMap,
    axum::extract::Path(op): axum::extract::Path<String>,
    body: Bytes,
) -> Response {
    let path = format!("/obix/config/station/p/{op}");
    record(&state, "POST", &path, &headers, &body);
    if !check_auth(&headers) {
        return xml_resp(StatusCode::UNAUTHORIZED, "");
    }
    if let Ok(Some(el)) = parse(&String::from_utf8_lossy(&body)) {
        if op == "set" {
            if let Some(v) = el.get("val").and_then(|s| s.parse::<f64>().ok()) {
                *state.point_val.lock().unwrap() = v;
                *state.watch_changed.lock().unwrap() = true;
            }
        }
    }
    xml_resp(
        StatusCode::OK,
        r#"<obj href="/obix/config/station/p/" is="obix:Nil"/>"#,
    )
}

async fn handle_priority_slot(
    State(state): State<SharedState>,
    headers: HeaderMap,
    axum::extract::Path(level): axum::extract::Path<String>,
    body: Bytes,
) -> Response {
    let path = format!("/obix/config/station/p/{level}");
    record(&state, "PUT", &path, &headers, &body);
    if !check_auth(&headers) {
        return xml_resp(StatusCode::UNAUTHORIZED, "");
    }
    let el = parse(&String::from_utf8_lossy(&body)).unwrap().unwrap();
    let new_val = if el.get("null") == Some("true") {
        None
    } else {
        el.get("val").map(str::to_string)
    };
    state.slots.lock().unwrap().insert(level, new_val);
    xml_resp(StatusCode::OK, r#"<real val="23.5"/>"#)
}

async fn handle_batch(
    State(state): State<SharedState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    record(&state, "POST", "/obix/batch/", &headers, &body);
    xml_resp(
        StatusCode::OK,
        r#"<list is="obix:BatchOut">
            <real href="/obix/config/station/p/" is="obix:NumericPoint obix:Point" val="42.0"/>
            <err is="obix:BadUriErr" display="Missing point"/>
        </list>"#,
    )
}

async fn handle_watch_service(State(state): State<SharedState>, headers: HeaderMap) -> Response {
    record(&state, "GET", "/obix/watchService/", &headers, &[]);
    xml_resp(
        StatusCode::OK,
        r#"<obj href="/obix/watchService/" is="obix:WatchService">
            <op name="make" href="make/"/>
        </obj>"#,
    )
}

async fn handle_watch_make(
    State(state): State<SharedState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    record(&state, "POST", "/obix/watchService/make/", &headers, &body);
    xml_resp(
        StatusCode::OK,
        r#"<obj href="http://evil-host.example:9999/obix/watchService/watch1/" is="obix:Watch">
            <reltime name="lease" href="lease/" val="PT1M"/>
            <op name="add" href="add/"/>
            <op name="remove" href="remove/"/>
            <op name="pollChanges" href="pollChanges/"/>
            <op name="pollRefresh" href="pollRefresh/"/>
            <op name="delete" href="delete/"/>
        </obj>"#,
    )
}

async fn handle_watch_lease(
    State(state): State<SharedState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    record(
        &state,
        "PUT",
        "/obix/watchService/watch1/lease/",
        &headers,
        &body,
    );
    xml_resp(StatusCode::OK, r#"<reltime val="PT2M"/>"#)
}

async fn handle_watch_op(
    State(state): State<SharedState>,
    headers: HeaderMap,
    axum::extract::Path(op): axum::extract::Path<String>,
    body: Bytes,
) -> Response {
    let path = format!("/obix/watchService/watch1/{op}/");
    record(&state, "POST", &path, &headers, &body);
    let body_str = String::from_utf8_lossy(&body);
    if op == "add" && body_str.contains("/bad/") {
        return xml_resp(
            StatusCode::OK,
            r#"<obj is="obix:WatchOut"><list name="values"><err is="obix:BadUriErr" display="No such watch target"/></list></obj>"#,
        );
    }
    let val = *state.point_val.lock().unwrap();
    match op.as_str() {
        "add" | "pollRefresh" => xml_resp(
            StatusCode::OK,
            format!(
                r#"<obj is="obix:WatchOut"><list name="values"><real href="/obix/config/station/p/" is="obix:NumericPoint obix:Point" val="{val}"/></list></obj>"#
            ),
        ),
        "pollChanges" => {
            let mut changed = state.watch_changed.lock().unwrap();
            if *changed {
                *changed = false;
                xml_resp(
                    StatusCode::OK,
                    format!(
                        r#"<obj is="obix:WatchOut"><list name="values"><real href="/obix/config/station/p/" is="obix:NumericPoint obix:Point" val="{val}"/></list></obj>"#
                    ),
                )
            } else {
                xml_resp(
                    StatusCode::OK,
                    r#"<obj is="obix:WatchOut"><list name="values"/></obj>"#,
                )
            }
        }
        "remove" | "delete" => xml_resp(
            StatusCode::OK,
            r#"<obj is="obix:WatchOut"><list name="values"/></obj>"#,
        ),
        _ => xml_resp(StatusCode::NOT_FOUND, ""),
    }
}

async fn handle_histories_root(State(state): State<SharedState>, headers: HeaderMap) -> Response {
    record(&state, "GET", "/obix/histories/", &headers, &[]);
    xml_resp(
        StatusCode::OK,
        r#"<obj href="/obix/histories/" is="obix:HistoryService">
            <ref name="Station01" href="Station01/"/>
        </obj>"#,
    )
}

async fn handle_histories_station(
    State(state): State<SharedState>,
    headers: HeaderMap,
) -> Response {
    record(&state, "GET", "/obix/histories/Station01/", &headers, &[]);
    xml_resp(
        StatusCode::OK,
        r#"<obj href="/obix/histories/Station01/">
            <ref name="OutDoorTemp" href="OutDoorTemp/" is="obix:History"/>
            <ref name="GetOnlyTemp" href="GetOnlyTemp/" is="obix:History"/>
        </obj>"#,
    )
}

async fn handle_history_obj(
    State(state): State<SharedState>,
    headers: HeaderMap,
    axum::extract::Path(point): axum::extract::Path<String>,
) -> Response {
    let path = format!("/obix/histories/Station01/{point}/");
    record(&state, "GET", &path, &headers, &[]);
    xml_resp(
        StatusCode::OK,
        format!(
            r#"<obj href="{path}" is="obix:History">
                <op name="query" href="~historyQuery" in="obix:HistoryFilter" out="obix:HistoryQueryOut"/>
            </obj>"#
        ),
    )
}

async fn handle_history_query_post(
    State(state): State<SharedState>,
    headers: HeaderMap,
    axum::extract::Path(point): axum::extract::Path<String>,
    body: Bytes,
) -> Response {
    let path = format!("/obix/histories/Station01/{point}/~historyQuery");
    record(&state, "POST", &path, &headers, &body);
    if matches!(point.as_str(), "GetOnlyTemp" | "GetFail401" | "GetFail500") {
        return xml_resp(StatusCode::METHOD_NOT_ALLOWED, "POST not supported");
    }
    xml_resp(
        StatusCode::OK,
        r#"<obj is="obix:HistoryQueryOut">
            <list name="data">
                <obj><abstime name="timestamp" val="2026-01-02T03:05:00Z"/><real name="value" val="22.5" status="ok"/></obj>
                <obj><abstime name="timestamp" val="2026-01-02T03:04:00Z"/><real name="value" val="21.0" display="21.0 {alarm}"/></obj>
            </list>
        </obj>"#,
    )
}

async fn handle_history_query_get(
    State(state): State<SharedState>,
    headers: HeaderMap,
    axum::extract::Path(point): axum::extract::Path<String>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> Response {
    let q = query.unwrap_or_default();
    let path = format!("/obix/histories/Station01/{point}/~historyQuery?{q}");
    record(&state, "GET", &path, &headers, &[]);
    match point.as_str() {
        "GetFail401" => return xml_resp(StatusCode::UNAUTHORIZED, "unauthorized"),
        "GetFail500" => return xml_resp(StatusCode::INTERNAL_SERVER_ERROR, "internal error"),
        _ => {}
    }
    xml_resp(
        StatusCode::OK,
        r#"<obj is="obix:HistoryQueryOut">
            <list name="data">
                <obj><abstime name="timestamp" val="2026-01-02T04:00:00+00:00"/><bool name="value" val="true"/></obj>
            </list>
        </obj>"#,
    )
}

async fn handle_alarms_subject(State(state): State<SharedState>, headers: HeaderMap) -> Response {
    record(&state, "GET", "/obix/alarms/", &headers, &[]);
    if *state.alarm_subject_empty.lock().unwrap() {
        return xml_resp(
            StatusCode::OK,
            r#"<obj href="/obix/alarms/" is="obix:AlarmSubject">
                <op name="query" href="~alarmQuery/"/>
            </obj>"#,
        );
    }
    xml_resp(
        StatusCode::OK,
        r#"<obj href="/obix/alarms/" is="obix:AlarmSubject">
            <op name="query" href="~alarmQuery/"/>
            <obj href="/obix/alarms/a1/" is="obix:StatefulAlarm obix:AckAlarm obix:Alarm" display="High Temp">
                <ref name="source" href="/obix/config/station/p/"/>
                <abstime name="timestamp" val="2026-01-02T03:04:05.000+00:00"/>
                <str name="alarmClass" val="critical"/>
                <str name="message" val="Overheat"/>
                <real name="alarmValue" val="99.5"/>
            </obj>
        </obj>"#,
    )
}

async fn handle_alarms_query_post(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    body: Bytes,
) -> Response {
    record(&state, "POST", uri.path(), &headers, &body);
    if let Some(status) = *state.alarm_query_status.lock().unwrap() {
        return xml_resp(status, "alarm query failed");
    }
    let alarm_href = if *state.alarm_relative_href.lock().unwrap() {
        "a2/"
    } else {
        "/obix/alarms/a2/"
    };
    xml_resp(
        StatusCode::OK,
        format!(
            r#"<obj is="obix:AlarmQueryOut">
            <list name="data">
                <obj href="{alarm_href}" is="obix:Alarm" display="Fan Fault">
                    <ref name="source" href="/obix/config/station/fan/"/>
                    <abstime name="timestamp" val="2026-01-02T05:00:00Z"/>
                    <str name="alarmClass" val="fault"/>
                    <str name="message" val="VFD Trip"/>
                    <str name="zone" val="A1"/>
                </obj>
            </list>
        </obj>"#
        ),
    )
}

async fn handle_config_tree(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> Response {
    record(&state, "GET", uri.path(), &headers, &[]);
    match uri.path() {
        "/obix/config/" => xml_resp(
            StatusCode::OK,
            r#"<obj href="/obix/config/" is="baja:Station">
                <ref name="StationA" href="/obix/config/StationA/" is="baja:Station"/>
                <ref name="FolderB" href="FolderB/" is="baja:Folder"/>
            </obj>"#,
        ),
        "/obix/config/StationA/" => xml_resp(
            StatusCode::OK,
            r#"<obj href="/obix/config/StationA/">
                <ref name="NumPt" href="NumPt/" is="obix:Point NumericWritable" writable="true"/>
                <ref name="BoolPt" href="/obix/config/StationA/BoolPt/" is="obix:Point BooleanPoint"/>
            </obj>"#,
        ),
        "/obix/config/FolderB/" => xml_resp(
            StatusCode::OK,
            r#"<obj href="/obix/config/FolderB/">
                <ref name="StrPt" href="StrPt/" is="obix:Point StringPoint"/>
                <ref name="OtherPt" href="OtherPt/" is="obix:Point CustomPoint"/>
                <ref name="BackRef" href="/obix/config/" is="baja:Station"/>
            </obj>"#,
        ),
        _ => xml_resp(
            StatusCode::NOT_FOUND,
            r#"<err is="obix:BadUriErr" display="Not found"/>"#,
        ),
    }
}

async fn handle_errors(
    State(state): State<SharedState>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> Response {
    record(&state, "GET", uri.path(), &headers, &[]);
    match uri.path() {
        "/obix/err/baduri/" => xml_resp(
            StatusCode::OK,
            r#"<err is="obix:BadUriErr" display="No such object"/>"#,
        ),
        "/obix/err/perm/" => xml_resp(
            StatusCode::OK,
            r#"<err is="obix:PermissionErr" display="Access denied"/>"#,
        ),
        "/obix/err/unsup/" => xml_resp(
            StatusCode::OK,
            r#"<err is="obix:UnsupportedErr" display="Not supported"/>"#,
        ),
        "/obix/err/generic/" => xml_resp(StatusCode::OK, r#"<err display="Station busy"/>"#),
        "/obix/err/malformed/" => xml_resp(StatusCode::OK, "<broken"),
        "/obix/err/huge/" => xml_resp(
            StatusCode::OK,
            format!("<str val=\"{}\"/>", "x".repeat(2048)),
        ),
        "/obix/err/redirect/" => {
            let mut h = HeaderMap::new();
            h.insert("location", HeaderValue::from_static("/obix/err/leak/"));
            (StatusCode::FOUND, h, "").into_response()
        }
        "/obix/err/leak/" => xml_resp(StatusCode::OK, "<obj/>"),
        _ => xml_resp(StatusCode::INTERNAL_SERVER_ERROR, "server failure"),
    }
}

async fn spawn_mock_server() -> (SocketAddr, SharedState) {
    let state = Arc::new(MockState {
        point_val: Mutex::new(42.0),
        ..Default::default()
    });
    let app = Router::new()
        .route("/obix/", get(handle_lobby))
        .route("/obix/about/", get(handle_about))
        .route("/obix/config/station/p/", get(handle_point))
        .route("/obix/config/station/p/{op}", post(handle_point_op))
        .route(
            "/obix/config/station/p/in/{unused}",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route("/obix/batch/", post(handle_batch))
        .route("/obix/watchService/", get(handle_watch_service))
        .route("/obix/watchService/make/", post(handle_watch_make))
        .route("/obix/watchService/watch1/lease/", put(handle_watch_lease))
        .route("/obix/watchService/watch1/{op}/", post(handle_watch_op))
        .route("/obix/histories/", get(handle_histories_root))
        .route("/obix/histories/Station01/", get(handle_histories_station))
        .route(
            "/obix/histories/Station01/{point}/",
            get(handle_history_obj),
        )
        .route(
            "/obix/histories/Station01/{point}/~historyQuery",
            post(handle_history_query_post).get(handle_history_query_get),
        )
        .route("/obix/alarms/", get(handle_alarms_subject))
        .route("/obix/alarms/~alarmQuery/", post(handle_alarms_query_post))
        .route(
            "/obix/config/Services/AlarmService/~alarmQuery/",
            post(handle_alarms_query_post),
        )
        .route("/obix/config/", get(handle_config_tree))
        .route("/obix/config/StationA/", get(handle_config_tree))
        .route("/obix/config/FolderB/", get(handle_config_tree))
        .route("/obix/err/{kind}/", any(handle_errors))
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, state)
}

async fn spawn_priority_server() -> (SocketAddr, SharedState) {
    // Separate handler for `/obix/config/station/p/in8` PUT because Axum path params
    // require `:level` or matching literal paths vs `{op}` on POST.
    let state = Arc::new(MockState {
        point_val: Mutex::new(42.0),
        ..Default::default()
    });
    let app = Router::new()
        .route("/obix/config/station/p/", get(handle_point))
        .route("/obix/config/station/p/{slot}", put(handle_priority_slot))
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, state)
}

fn make_client(addr: SocketAddr, password: &str) -> ObixClient {
    let cfg = ObixConfig::from_host(
        &addr.ip().to_string(),
        addr.port(),
        false,
        Some("admin".into()),
        Some(password.into()),
    )
    .unwrap();
    ObixClient::new(cfg).unwrap()
}

#[tokio::test]
async fn e2e_lobby_about_reads_writes_and_overrides() {
    let (addr, state) = spawn_mock_server().await;
    let client = make_client(addr, "password");

    let lobby = client.lobby().await.unwrap();
    assert!(lobby.about.is_some());
    assert!(lobby.batch.is_some());
    assert!(lobby.watch_service.is_some());

    let about = client.about(&lobby).await.unwrap();
    assert_eq!(about.server_name, "Station01");
    assert_eq!(about.describe(), "Niagara 4.13.1 (Tridium)");

    let pt = client.read_point("/config/station/p/").await.unwrap();
    assert_eq!(pt.name, "p");
    assert_eq!(pt.data_type, DataType::Real);
    assert!(pt.writable);
    assert_eq!(pt.unit.as_deref(), Some("°C"));
    assert_eq!(pt.out(), Some("42"));
    assert_eq!(pt.fallback(), Some("20.0"));
    assert_eq!(pt.in_slot(1), None);

    assert_eq!(
        client.read_point_value("/config/station/p/").await.unwrap(),
        ObixValue::Real(42.0)
    );
    assert_eq!(
        client
            .read_point_slot("/config/station/p/", "fallback")
            .await
            .unwrap(),
        Some(ObixValue::Real(20.0))
    );
    assert_eq!(
        client
            .read_point_slot("/config/station/p/", "in1")
            .await
            .unwrap(),
        None
    );

    let batch = client
        .batch_read(
            &lobby,
            &[
                "/config/station/p/".into(),
                "/config/station/missing/".into(),
            ],
        )
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].tag, "real");
    assert_eq!(batch[1].tag, "err");

    client
        .write_point(
            "/config/station/p/",
            &ObixValue::Real(25.5),
            DataType::Real,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        client.read_point_value("/config/station/p/").await.unwrap(),
        ObixValue::Real(25.5)
    );

    client
        .set_point_auto("/config/station/p/", DataType::Real, None)
        .await
        .unwrap();
    client
        .set_point_custom(
            "/config/station/p/",
            "customOp",
            &ObixValue::Bool(true),
            DataType::Bool,
            None,
        )
        .await
        .unwrap();

    // Timed override with days + hours + seconds (> 24h)
    let dur = Duration::from_secs(86_400 + 7_200 + 30);
    client
        .override_point(
            "/config/station/p/",
            Some(&ObixValue::Real(19.0)),
            Some(DataType::Real),
            Some(dur),
        )
        .await
        .unwrap();

    // Command-only override
    client
        .override_point("/config/station/p/", None, None, None)
        .await
        .unwrap();
    client
        .override_point_command("/config/station/p/", "auto", Some(Duration::from_secs(30)))
        .await
        .unwrap();

    client
        .emergency_override_point(
            "/config/station/p/",
            &ObixValue::Real(10.0),
            DataType::Real,
            None,
        )
        .await
        .unwrap();
    client
        .set_point_emergency_auto("/config/station/p/", DataType::Real, None)
        .await
        .unwrap();

    let reqs = state.requests.lock().unwrap();
    assert!(reqs
        .iter()
        .all(|r| r.auth.as_deref() == Some("Basic YWRtaW46cGFzc3dvcmQ=")));
    let timed_req = reqs
        .iter()
        .find(|r| {
            r.method == "POST"
                && r.path_and_query == "/obix/config/station/p/override"
                && r.body.contains("P1DT2H30S")
        })
        .unwrap();
    assert!(timed_req.body.contains("val=\"19\""));

    let cmd_req = reqs
        .iter()
        .find(|r| {
            r.method == "POST"
                && r.path_and_query == "/obix/config/station/p/override"
                && r.body.contains("PT0S")
        })
        .unwrap();
    assert!(!cmd_req.body.contains("name=\"value\""));
}

#[tokio::test]
async fn e2e_priority_slots() {
    let (addr, state) = spawn_priority_server().await;
    let client = make_client(addr, "password");

    assert!(matches!(
        client
            .write_priority_slot(
                "/config/station/p/",
                0,
                &ObixValue::Real(1.0),
                DataType::Real
            )
            .await,
        Err(ObixError::InvalidInput(_))
    ));
    assert!(matches!(
        client
            .relinquish_priority_slot("/config/station/p/", 17, DataType::Real)
            .await,
        Err(ObixError::InvalidInput(_))
    ));

    client
        .write_priority_slot(
            "/config/station/p/",
            8,
            &ObixValue::Real(23.5),
            DataType::Real,
        )
        .await
        .unwrap();
    let pt = client.read_point("/config/station/p/").await.unwrap();
    assert_eq!(pt.in_slot(8), Some("23.5"));

    client
        .relinquish_priority_slot("/config/station/p/", 8, DataType::Real)
        .await
        .unwrap();
    let pt_after = client.read_point("/config/station/p/").await.unwrap();
    assert_eq!(pt_after.in_slot(8), None);

    let reqs = state.requests.lock().unwrap();
    assert!(reqs
        .iter()
        .any(|r| r.method == "PUT" && r.path_and_query == "/obix/config/station/p/in8"));
}

#[tokio::test]
async fn e2e_watches_histories_alarms_and_export() {
    let (addr, state) = spawn_mock_server().await;
    let mut cfg = ObixConfig::from_host(
        &addr.ip().to_string(),
        addr.port(),
        false,
        Some("admin".into()),
        Some("password".into()),
    )
    .unwrap();
    cfg.lease = Duration::from_secs(90);
    let client = ObixClient::new(cfg).unwrap();
    let lobby = client.lobby().await.unwrap();

    // Watches (verifies origin pinning away from evil-host.example:9999 and lease application)
    let ops = client.watch_make(&lobby).await.unwrap();
    assert_eq!(ops.href.host_str(), Some("127.0.0.1"));
    assert_eq!(ops.href.port(), Some(addr.port()));

    {
        let reqs = state.requests.lock().unwrap();
        assert!(
            reqs.iter().any(|r| {
                r.method == "PUT"
                    && r.path_and_query == "/obix/watchService/watch1/lease/"
                    && r.body.contains("PT1M30S")
            }),
            "watch_make should apply ObixConfig::lease to the watch lease endpoint"
        );
    }

    client
        .watch_set_lease(&ops, Duration::from_secs(120))
        .await
        .unwrap();

    let init = client
        .watch_add(&ops, &["/config/station/p/".into()])
        .await
        .unwrap();
    assert_eq!(init.len(), 1);

    assert!(matches!(
        client.watch_add(&ops, &["/config/bad/".into()]).await,
        Err(ObixError::BadUri(_))
    ));

    assert!(client.watch_poll_changes(&ops).await.unwrap().is_empty());
    client
        .set_point_value(
            "/config/station/p/",
            &ObixValue::Real(55.0),
            DataType::Real,
            None,
        )
        .await
        .unwrap();
    let changes = client.watch_poll_changes(&ops).await.unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].get("val"), Some("55"));

    let refreshed = client.watch_poll_refresh(&ops).await.unwrap();
    assert_eq!(refreshed.len(), 1);

    client
        .watch_remove(&ops, &["/config/station/p/".into()])
        .await
        .unwrap();
    client.watch_delete(&ops).await.unwrap();

    // Histories (list + POST query + GET fallback)
    let histories = client.list_histories(&lobby).await.unwrap();
    assert_eq!(histories.len(), 2);
    assert_eq!(histories[0].folder.as_deref(), Some("Station01"));

    let start: Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();
    let samples = client
        .read_history("Station01", "OutDoorTemp", Some(start), None, Some(10))
        .await
        .unwrap();
    assert_eq!(samples.len(), 2);
    assert_eq!(samples[0].value, ObixValue::Real(21.0));
    assert!(samples[0].status.contains(PointStatus::ALARM));
    assert_eq!(samples[1].value, ObixValue::Real(22.5));

    let fallback_samples = client
        .read_history("Station01", "GetOnlyTemp", Some(start), None, Some(5))
        .await
        .unwrap();
    assert_eq!(fallback_samples.len(), 1);
    assert_eq!(fallback_samples[0].value, ObixValue::Bool(true));

    // Alarms via lobby subject (uses ~alarmQuery) and via Niagara fallback (None)
    let subject_alarms = client
        .read_alarms(Some(&lobby), None, None, None)
        .await
        .unwrap();
    assert_eq!(subject_alarms.len(), 1);
    assert_eq!(subject_alarms[0].source, "/obix/config/station/p/");
    assert_eq!(subject_alarms[0].alarm_class.as_deref(), Some("critical"));

    let query_alarms = client
        .read_alarms(None, Some(start), None, Some(5))
        .await
        .unwrap();
    assert_eq!(query_alarms.len(), 1);
    assert_eq!(query_alarms[0].message.as_deref(), Some("VFD Trip"));
    assert_eq!(
        query_alarms[0].extra.get("zone").and_then(|v| v.as_str()),
        Some("A1")
    );

    // Tree discovery and export (with cycle detection via BackRef -> /obix/config/)
    let config_url = client.resolve_op("/config/", "").unwrap();
    let tree = client.discover_tree(&config_url, 4, 20).await.unwrap();
    assert_eq!(tree.len(), 2);
    assert_eq!(tree[0].kind, NodeKind::Station);
    assert_eq!(tree[0].sub_nodes.len(), 2);
    assert!(tree[0].sub_nodes[0].writable);

    let nested_json = client
        .export_points(Some("/config/"), 4, 20, ExportFormat::NestedJson)
        .await
        .unwrap();
    let nested_vals: Vec<proto_obix::DiscoveredNode> = serde_json::from_str(&nested_json).unwrap();
    assert_eq!(nested_vals.len(), 2);

    let flat_json = client
        .export_points(Some("/config/"), 4, 20, ExportFormat::FlatJson)
        .await
        .unwrap();
    let flat_vals: Vec<proto_obix::DiscoveredNode> = serde_json::from_str(&flat_json).unwrap();
    assert_eq!(flat_vals.len(), 4);
    let other = flat_vals.iter().find(|n| n.name == "OtherPt").unwrap();
    assert!(!other.enabled);

    let url_list = client
        .export_points(Some("/config/"), 4, 20, ExportFormat::UrlList)
        .await
        .unwrap();
    let lines: Vec<&str> = url_list.lines().collect();
    assert_eq!(lines.len(), 4);
    assert!(lines
        .iter()
        .all(|l| l.starts_with(&format!("http://127.0.0.1:{}/obix/config/", addr.port()))));
}

#[tokio::test]
async fn e2e_errors_redirect_blocking_and_bounds() {
    let (addr, state) = spawn_mock_server().await;
    let client = make_client(addr, "password");

    assert!(matches!(
        client.read_point("/err/baduri/").await,
        Err(ObixError::BadUri(_))
    ));
    assert!(matches!(
        client.read_point("/err/perm/").await,
        Err(ObixError::Permission(_))
    ));
    assert!(matches!(
        client.read_point("/err/unsup/").await,
        Err(ObixError::Unsupported(_))
    ));
    assert!(matches!(
        client.read_point("/err/generic/").await,
        Err(ObixError::Protocol(_))
    ));
    assert!(matches!(
        client.read_point("/err/malformed/").await,
        Err(ObixError::Xml(_))
    ));
    assert!(matches!(
        client.read_point("/err/500/").await,
        Err(ObixError::HttpStatus { status: 500, .. })
    ));

    // Redirects blocked by default (target /obix/err/leak/ must never be requested)
    assert!(matches!(
        client.read_point("/err/redirect/").await,
        Err(ObixError::HttpStatus { status: 302, .. })
    ));
    assert!(!state
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|r| r.path_and_query == "/obix/err/leak/"));

    // Bad credentials fail with 401 HttpStatus
    let bad_client = make_client(addr, "wrong");
    assert!(matches!(
        bad_client.read_point("/config/station/p/").await,
        Err(ObixError::HttpStatus { status: 401, .. })
    ));

    // Response size bound enforced
    let mut small_cfg = ObixConfig::from_host(
        &addr.ip().to_string(),
        addr.port(),
        false,
        Some("admin".into()),
        Some("password".into()),
    )
    .unwrap();
    small_cfg.max_response_bytes = 256;
    let bounded_client = ObixClient::new(small_cfg).unwrap();
    assert!(matches!(
        bounded_client.read_point("/err/huge/").await,
        Err(ObixError::ResponseTooLarge(_))
    ));
}

#[tokio::test]
async fn e2e_lobby_without_trailing_slash_resolves_under_obix() {
    let (addr, _) = spawn_mock_server().await;
    let url = reqwest::Url::parse(&format!("http://{}/obix", addr)).unwrap();
    let mut cfg = ObixConfig::new(url);
    cfg.username = Some("admin".into());
    cfg.password = Some("password".into());
    let client = ObixClient::new(cfg).unwrap();

    let lobby = client.lobby().await.unwrap();
    let prefix = format!("http://{}/obix/", addr);
    assert_eq!(lobby.about.unwrap().as_str(), format!("{prefix}about/"));
    assert_eq!(lobby.batch.unwrap().as_str(), format!("{prefix}batch/"));
    assert_eq!(
        lobby.watch_service.unwrap().as_str(),
        format!("{prefix}watchService/")
    );
    assert_eq!(lobby.config.unwrap().as_str(), format!("{prefix}config/"));
    assert_eq!(
        lobby.histories.unwrap().as_str(),
        format!("{prefix}histories/")
    );
    assert_eq!(lobby.alarms.unwrap().as_str(), format!("{prefix}alarms/"));
}

#[tokio::test]
async fn e2e_alarm_query_errors_propagate_and_only_405_501_fallback_with_inline() {
    let (addr, state) = spawn_mock_server().await;
    let client = make_client(addr, "password");
    let lobby = client.lobby().await.unwrap();

    // 500 and 403 must propagate even when inline alarms exist on the subject.
    *state.alarm_query_status.lock().unwrap() = Some(StatusCode::INTERNAL_SERVER_ERROR);
    assert!(matches!(
        client.read_alarms(Some(&lobby), None, None, Some(5)).await,
        Err(ObixError::HttpStatus { status: 500, .. })
    ));

    *state.alarm_query_status.lock().unwrap() = Some(StatusCode::FORBIDDEN);
    assert!(matches!(
        client.read_alarms(Some(&lobby), None, None, Some(5)).await,
        Err(ObixError::HttpStatus { status: 403, .. })
    ));

    // 405 falls back to inline alarms when non-empty.
    *state.alarm_query_status.lock().unwrap() = Some(StatusCode::METHOD_NOT_ALLOWED);
    let fallback = client
        .read_alarms(Some(&lobby), None, None, Some(5))
        .await
        .unwrap();
    assert_eq!(fallback.len(), 1);
    assert_eq!(fallback[0].message.as_deref(), Some("Overheat"));

    // 405 with no inline alarms propagates the 405 error.
    *state.alarm_subject_empty.lock().unwrap() = true;
    assert!(matches!(
        client.read_alarms(Some(&lobby), None, None, Some(5)).await,
        Err(ObixError::HttpStatus { status: 405, .. })
    ));
}

#[tokio::test]
async fn e2e_history_get_fallback_failure_returns_get_error() {
    let (addr, _) = spawn_mock_server().await;
    let client = make_client(addr, "password");
    let start: Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();

    // POST returns 405, GET returns 401 -> must return 401 (not 405).
    assert!(matches!(
        client
            .read_history("Station01", "GetFail401", Some(start), None, Some(5))
            .await,
        Err(ObixError::HttpStatus { status: 401, .. })
    ));

    // POST returns 405, GET returns 500 -> must return 500 (not 405).
    assert!(matches!(
        client
            .read_history("Station01", "GetFail500", Some(start), None, Some(5))
            .await,
        Err(ObixError::HttpStatus { status: 500, .. })
    ));
}

#[tokio::test]
async fn e2e_alarm_query_resolves_relative_href_against_query_url() {
    let (addr, state) = spawn_mock_server().await;
    let client = make_client(addr, "password");
    let lobby = client.lobby().await.unwrap();

    *state.alarm_relative_href.lock().unwrap() = true;
    let alarms = client
        .read_alarms(Some(&lobby), None, None, Some(5))
        .await
        .unwrap();
    assert_eq!(alarms.len(), 1);
    assert_eq!(alarms[0].href, "/obix/alarms/~alarmQuery/a2/");
}
