use std::sync::Arc;

use axum::extract::{Path, Query};
use axum::http::{HeaderMap, StatusCode as AxumStatus};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use heddle_sdk::{testing, Secret};
use serde_json::json;

use super::*;

const TOKEN: &str = "tok-http-test-0123456789";

/// A local server with the endpoints the tests call. Returns its base URL.
async fn server() -> String {
    async fn export(
        headers: HeaderMap,
        Query(q): Query<BTreeMap<String, String>>,
    ) -> impl IntoResponse {
        let auth = headers.get("authorization").and_then(|v| v.to_str().ok());
        if auth != Some(&format!("Bearer {TOKEN}")) {
            return (AxumStatus::UNAUTHORIZED, "bad token".to_string());
        }
        let day = q.get("date").cloned().unwrap_or_default();
        (AxumStatus::OK, format!("id,day\n1,{day}\n"))
    }
    async fn echo(headers: HeaderMap, Json(body): Json<Value>) -> Json<Value> {
        let key = headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let custom = headers
            .get("x-custom")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        Json(json!({ "got": body, "key": key, "custom": custom }))
    }
    async fn status(Path(code): Path<u16>) -> impl IntoResponse {
        (
            AxumStatus::from_u16(code).unwrap(),
            format!("status {code}"),
        )
    }
    async fn big() -> String {
        "x".repeat(40 * 1024)
    }
    async fn slow() -> &'static str {
        tokio::time::sleep(Duration::from_secs(30)).await;
        "late"
    }
    let app = Router::new()
        .route("/api/orders/export", get(export))
        .route("/hook", post(echo))
        .route("/status/{code}", get(status))
        .route("/big", get(big))
        .route("/slow", get(slow));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn conn(base_url: &str) -> Connections {
    Connections::none().with(
        "default",
        Arc::new(
            Connection::new("shop_api", "http")
                .with_field("base_url", base_url)
                .with_secret("bearer", Secret::new(TOKEN)),
        ),
    )
}

#[tokio::test]
async fn get_with_a_connection_saves_the_body_to_a_file() {
    let base = server().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("run/orders.csv");
    let out = testing::run_with::<HttpRequest>(
        json!({
            "url": "/orders/export",
            "query": { "date": "2026-12-03" },
            "save_to": file,
            "expect_status": [200],
        }),
        conn(&format!("{base}/api/")),
    )
    .await
    .unwrap();
    assert_eq!(out.result, Ok(Outcome::Success));
    assert_eq!(out.outputs["status"], 200);
    assert_eq!(out.outputs["file"], file.display().to_string());
    assert_eq!(out.outputs["bytes"], 20);
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "id,day\n1,2026-12-03\n"
    );
    assert!(!out.outputs.contains_key("body"));
}

#[tokio::test]
async fn post_json_without_a_connection_publishes_the_parsed_body() {
    let base = server().await;
    let out = testing::run::<HttpRequest>(json!({
        "method": "post",
        "url": format!("{base}/hook"),
        "headers": { "x-custom": "yes" },
        "json": { "text": "hello" },
    }))
    .await
    .unwrap();
    assert_eq!(out.result, Ok(Outcome::Success));
    assert_eq!(
        out.outputs["body"],
        json!({ "got": { "text": "hello" }, "key": null, "custom": "yes" })
    );
}

#[tokio::test]
async fn api_key_and_connection_headers_are_sent() {
    let base = server().await;
    let conns = Connections::none().with(
        "default",
        Arc::new(
            Connection::new("alerts", "http")
                .with_field("base_url", format!("{base}/hook"))
                .with_field("headers", json!({ "x-custom": "from-conn" }))
                .with_secret("api_key", Secret::new("key-http-test-98765")),
        ),
    );
    let out = testing::run_with::<HttpRequest>(json!({ "method": "POST", "json": {} }), conns)
        .await
        .unwrap();
    assert_eq!(out.result, Ok(Outcome::Success));
    // The server echoed the key back, and the output masks it.
    assert_eq!(out.outputs["body"]["key"], "***");
    assert_eq!(out.outputs["body"]["custom"], "from-conn");
}

#[tokio::test]
async fn statuses_are_classified() {
    let base = server().await;
    for (code, retryable) in [
        (503, true),
        (429, true),
        (408, true),
        (404, false),
        (401, false),
    ] {
        let out = testing::run::<HttpRequest>(json!({ "url": format!("{base}/status/{code}") }))
            .await
            .unwrap();
        let e = out.result.unwrap_err();
        assert_eq!(e.is_retryable(), retryable, "{code}: {e}");
        assert!(
            e.to_string().contains(&format!("status {code}")),
            "the body excerpt: {e}"
        );
        assert_eq!(out.outputs["status"], code);
    }
    // A 2xx outside expect_status is a failure; a 404 inside it is success.
    let out = testing::run::<HttpRequest>(
        json!({ "url": format!("{base}/status/204"), "expect_status": [200] }),
    )
    .await
    .unwrap();
    assert!(!out.result.unwrap_err().is_retryable());
    let out = testing::run::<HttpRequest>(
        json!({ "url": format!("{base}/status/404"), "expect_status": [404] }),
    )
    .await
    .unwrap();
    assert_eq!(out.result, Ok(Outcome::Success));
    assert_eq!(out.outputs["body"], "status 404");
}

#[tokio::test]
async fn a_wrong_token_fails_and_the_token_never_shows() {
    let base = server().await;
    let conns = Connections::none().with(
        "default",
        Arc::new(
            Connection::new("shop_api", "http")
                .with_field("base_url", format!("{base}/api"))
                .with_secret("bearer", Secret::new("wrong-token-http-test-555")),
        ),
    );
    let out = testing::run_with::<HttpRequest>(
        json!({ "url": "orders/export?wrong-token-http-test-555" }),
        conns,
    )
    .await
    .unwrap();
    let e = out.result.unwrap_err();
    assert!(!e.is_retryable());
    assert!(!e.to_string().contains("wrong-token-http-test-555"), "{e}");
    assert!(e.to_string().contains("***"), "{e}");
}

#[tokio::test]
async fn a_large_body_is_cut_with_a_warning() {
    let base = server().await;
    let out = testing::run::<HttpRequest>(json!({ "url": format!("{base}/big") }))
        .await
        .unwrap();
    assert_eq!(out.result, Ok(Outcome::Success));
    assert_eq!(out.outputs["body"].as_str().unwrap().len(), MAX_BODY_OUTPUT);
}

#[tokio::test]
async fn connection_errors_are_transient() {
    // Bind and drop a listener so the port is very likely closed.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let out = testing::run::<HttpRequest>(json!({ "url": format!("http://127.0.0.1:{port}/") }))
        .await
        .unwrap();
    assert!(out.result.unwrap_err().is_retryable());
}

#[tokio::test]
async fn cancellation_stops_a_slow_request() {
    let base = server().await;
    let registry =
        heddle_sdk::Registry::from_registrations([&heddle_sdk::OperatorRegistration::of::<
            HttpRequest,
        >("test")])
        .unwrap();
    let (cancel, raise) = heddle_sdk::CancelSignal::manual();
    let started = std::time::Instant::now();
    let none = Connections::none();
    let run = testing::run_in(
        &registry,
        KIND,
        json!({ "url": format!("{base}/slow") }),
        &none,
        cancel,
    );
    let (out, ()) = tokio::join!(run, async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        raise();
    });
    assert_eq!(out.unwrap().result, Err(OperatorError::Cancelled));
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn bad_params_are_configuration_errors() {
    let base = "http://example.invalid";
    for (params, conns, needle) in [
        (json!({}), Connections::none(), "required"),
        (
            json!({ "url": "/relative" }),
            Connections::none(),
            "absolute",
        ),
        (
            json!({ "url": "https://elsewhere.example/x" }),
            conn(base),
            "must be a path",
        ),
        (
            json!({ "url": "https://x.example", "method": "NOT A METHOD" }),
            Connections::none(),
            "not an HTTP method",
        ),
        (
            json!({ "url": "https://x.example", "json": {}, "body": "b" }),
            Connections::none(),
            "not both",
        ),
        (
            json!({ "url": "https://x.example", "expect_status": [42] }),
            Connections::none(),
            "not an HTTP status",
        ),
    ] {
        let e = testing::run_with::<HttpRequest>(params, conns)
            .await
            .unwrap_err();
        assert!(matches!(e, OperatorError::Config(_)), "{e}");
        assert!(e.to_string().contains(needle), "{needle}: {e}");
    }
}

#[test]
fn urls_join_to_the_base() {
    let c = Connection::new("c", "http").with_field("base_url", "https://api.example.com/v1/");
    assert_eq!(
        resolve_url(Some(&c), Some("/orders")).unwrap(),
        "https://api.example.com/v1/orders"
    );
    assert_eq!(
        resolve_url(Some(&c), Some("orders")).unwrap(),
        "https://api.example.com/v1/orders"
    );
    assert_eq!(
        resolve_url(Some(&c), None).unwrap(),
        "https://api.example.com/v1/"
    );
    let bare = Connection::new("c", "http");
    assert!(resolve_url(Some(&bare), None)
        .unwrap_err()
        .to_string()
        .contains("base_url"));
}

/// A server that redirects: `/same` to its own `/landed`, `/away` to `target`.
async fn redirector(target: String) -> String {
    let app = Router::new()
        .route(
            "/same",
            get(|| async { axum::response::Redirect::temporary("/landed") }),
        )
        .route("/landed", get(|| async { "landed here" }))
        .route(
            "/away",
            get(move || {
                let target = target.clone();
                async move { axum::response::Redirect::temporary(&target) }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

/// Another host (another port is another origin) that records the headers
/// of every request it receives.
async fn other_host() -> (String, Arc<std::sync::Mutex<Vec<HeaderMap>>>) {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = seen.clone();
    let app = Router::new().route(
        "/collect",
        get(move |headers: HeaderMap| {
            let record = record.clone();
            async move {
                record.lock().unwrap().push(headers);
                "collected"
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/collect"), seen)
}

fn keyed(base_url: &str) -> Connections {
    Connections::none().with(
        "default",
        Arc::new(
            Connection::new("partner", "http")
                .with_field("base_url", base_url)
                .with_field("headers", json!({ "x-tenant": "acme" }))
                .with_secret("api_key", Secret::new("key-redirect-test-24680")),
        ),
    )
}

#[tokio::test]
async fn a_same_host_redirect_is_followed_with_a_connection() {
    let (other, _) = other_host().await;
    let base = redirector(other).await;
    let out = testing::run_with::<HttpRequest>(json!({ "url": "/same" }), keyed(&base))
        .await
        .unwrap();
    assert_eq!(out.result, Ok(Outcome::Success));
    assert_eq!(out.outputs["body"], "landed here");
}

#[tokio::test]
async fn a_cross_host_redirect_is_not_followed_with_a_connection() {
    let (other, seen) = other_host().await;
    let base = redirector(other.clone()).await;
    let out = testing::run_with::<HttpRequest>(json!({ "url": "/away" }), keyed(&base))
        .await
        .unwrap();
    let e = out.result.unwrap_err();
    assert!(!e.is_retryable(), "{e}");
    let other_origin = other.trim_end_matches("/collect");
    assert!(
        e.to_string()
            .contains(&format!("redirected to {other_origin}")),
        "{e}"
    );
    assert_eq!(out.outputs["status"], 307);
    assert!(
        seen.lock().unwrap().is_empty(),
        "the other host received a request"
    );
}

#[tokio::test]
async fn without_a_connection_a_cross_host_redirect_is_followed() {
    let (other, seen) = other_host().await;
    let base = redirector(other).await;
    let out = testing::run::<HttpRequest>(json!({
        "url": format!("{base}/away"),
        "headers": { "x-plain": "1" },
    }))
    .await
    .unwrap();
    assert_eq!(out.result, Ok(Outcome::Success));
    assert_eq!(out.outputs["body"], "collected");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(seen[0].get("x-api-key").is_none() && seen[0].get("x-tenant").is_none());
}

#[test]
fn origins_compare_scheme_host_and_port() {
    let u = |s: &str| reqwest::Url::parse(s).unwrap();
    assert!(same_origin(
        &u("https://a.example/x"),
        &u("https://a.example:443/y")
    ));
    assert!(!same_origin(
        &u("https://a.example/"),
        &u("http://a.example/")
    ));
    assert!(!same_origin(
        &u("https://a.example/"),
        &u("https://b.example/")
    ));
    assert!(!same_origin(
        &u("http://a.example:8080/"),
        &u("http://a.example:8081/")
    ));
}
