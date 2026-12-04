//! `/api/definitions`: loaded workflow files and their errors.

mod common;

use axum::http::StatusCode;
use common::{call, Harness};
use heddle_core::server_config::ServerConfig;
use heddle_sdk::Registry;

const GOOD: &str = "id: hello\nschedule: manual\nnodes:\n  - id: say\n    operator: shell\n    params:\n      command: echo hi\n";
const BROKEN: &str = "id: broken\nschedule: manual\nnodes:\n  - id: a\n    operator: shell\n  - id: b\n    needs: [nope]\n    operator: shell\n    params:\n      command: echo\n";

#[tokio::test]
async fn load_errors_are_served_next_to_the_loaded_workflows() {
    let h = Harness::lenient(&[("hello.yaml", GOOD), ("broken.yaml", BROKEN)], Vec::new()).await;
    let app = h.app();

    let (status, body) = call(&app, "GET", "/api/definitions").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["generation"], 1);
    assert!(body["workflows"]["hello"].is_object());
    assert!(body["workflows"].get("broken").is_none());
    assert_eq!(
        body["workflows"]["hello"]["definition"]["nodes"][0]["id"],
        "say"
    );

    let diags = body["diagnostics"].as_array().unwrap();
    let rules: Vec<_> = diags.iter().map(|d| d["rule"].as_str().unwrap()).collect();
    assert!(rules.contains(&"params-schema"), "{rules:?}");
    assert!(rules.contains(&"unknown-node"), "{rules:?}");
    let unknown = diags.iter().find(|d| d["rule"] == "unknown-node").unwrap();
    assert_eq!(unknown["file"], "broken.yaml");
    assert_eq!(unknown["line"], 7);
    assert_eq!(unknown["node"], "b");
    assert_eq!(unknown["severity"], "error");

    let files = body["files"].as_array().unwrap();
    assert_eq!(files.len(), 2);
    assert_eq!(files[0]["file"], "broken.yaml");
    assert_eq!(files[0]["ok"], false);

    // Fix the file and reload through the API.
    std::fs::write(
        h.path().join("workflows/broken.yaml"),
        GOOD.replace("hello", "fixed"),
    )
    .unwrap();
    let (status, body) = call(&app, "POST", "/api/definitions/reload").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["generation"], 2);
    assert!(body["diagnostics"].as_array().unwrap().is_empty());
    assert!(body["workflows"]["fixed"].is_object());

    h.stop().await;
}

/// A code-first workflow with one `shell` node, built without the macros.
fn code_hello() -> heddle_core::code::Dag {
    use heddle_core::code::{Dag, Node, WorkflowAttrs};
    Dag::new()
        .node(Node::op(
            "say",
            "shell",
            serde_json::json!({ "command": "echo hi" }),
        ))
        .with_attrs(WorkflowAttrs {
            id: "hello",
            manual: true,
            crate_name: "app",
            ..WorkflowAttrs::DEFAULT
        })
}

fn compiled(registry: &Registry) -> Vec<heddle_core::code::CodeWorkflow> {
    let server = ServerConfig::default();
    let ctx = heddle_core::definitions::LoadContext {
        registry,
        server: &server,
        now: chrono::Utc::now(),
    };
    let (wfs, diags) = heddle_core::code::compile_all(&[code_hello], &ctx, None);
    assert!(diags.is_empty(), "{diags:#?}");
    wfs
}

#[tokio::test]
async fn code_workflows_are_listed_and_keep_their_id_on_reload() {
    let h = Harness::lenient(&[], compiled(&common::registry())).await;
    let app = h.app();

    let (_, body) = call(&app, "GET", "/api/definitions").await;
    let hello = &body["workflows"]["hello"];
    assert_eq!(hello["origin"], "code");
    assert_eq!(hello["file"], "code:app");
    assert_eq!(hello["definition"]["nodes"][0]["operator"], "shell");

    // A file that takes the id is rejected on reload; the code workflow stays.
    std::fs::write(h.path().join("workflows/hello.yaml"), GOOD).unwrap();
    let (_, body) = call(&app, "POST", "/api/definitions/reload").await;
    assert_eq!(body["workflows"]["hello"]["origin"], "code");
    let clash = &body["diagnostics"][0];
    assert_eq!(clash["rule"], "code-workflow-clash");
    assert_eq!(
        clash["message"],
        "workflow id `hello` is declared in code:app and in hello.yaml; rename one"
    );
    h.stop().await;
}

#[tokio::test]
async fn a_clash_at_start_up_stops_the_server() {
    let dir = tempfile::tempdir().unwrap();
    let workflows = dir.path().join("workflows");
    std::fs::create_dir(&workflows).unwrap();
    std::fs::write(workflows.join("hello.yaml"), GOOD).unwrap();
    let cfg = dir.path().join("heddle.toml");
    std::fs::write(
        &cfg,
        format!(
            "[database]\nurl = \"sqlite://{}?mode=rwc\"\n[definitions]\ndir = \"{}\"\nwatch = false\n",
            dir.path().join("h.db").display(),
            workflows.display()
        ),
    )
    .unwrap();
    let options = heddle_server::ServerOptions {
        server_config_path: cfg,
        addr: "127.0.0.1:0".parse().unwrap(),
        code: vec![code_hello],
        resources: Default::default(),
    };
    let err = heddle_server::serve(options, common::registry(), std::future::pending())
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("workflow id `hello` is declared in code:app and in hello.yaml"),
        "{msg}"
    );
    assert!(
        !dir.path().join("h.db").exists(),
        "the store is not opened when start-up fails on the workflows"
    );
}
