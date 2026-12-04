//! Loading a directory, keeping the last good version of a broken file, and
//! reloading on file changes.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use heddle_core::definitions::{load_dir, DefinitionSet, Definitions, LoadContext, LoadSettings};
use tokio::sync::watch;

const GOOD: &str = "id: hello\nschedule: manual\nnodes:\n  - id: say\n    operator: shell\n    params:\n      command: echo hi\n";
const GOOD_V2: &str = "id: hello\nschedule: manual\nnodes:\n  - id: say\n    operator: shell\n    params:\n      command: echo hi again\n";
const BROKEN: &str =
    "id: hello\nschedule: manual\nnodes:\n  - id: say\n    operator: no.such.operator\n";
const OTHER: &str = "id = \"other\"\nschedule = \"manual\"\n\n[[nodes]]\nid = \"a\"\noperator = \"shell\"\n  [nodes.params]\n  command = \"true\"\n";

fn write(dir: &Path, name: &str, text: &str) {
    let path = dir.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn definitions(dir: &Path) -> Arc<Definitions> {
    Definitions::new(LoadSettings {
        dir: dir.to_path_buf(),
        registry: common::registry(),
        server: common::server(),
        code: Vec::new(),
    })
}

fn command(set: &DefinitionSet, id: &str) -> String {
    set.workflows[id].definition.nodes[0].params().unwrap()["command"]
        .as_str()
        .unwrap()
        .to_string()
}

#[test]
fn loads_yaml_and_toml_recursively_and_ignores_other_files() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "hello.yaml", GOOD);
    write(dir.path(), "nested/other.toml", OTHER);
    write(dir.path(), "notes.md", "not a workflow");
    write(dir.path(), ".hello.yaml.swp", "editor junk");

    let set = definitions(dir.path()).current();
    assert!(set.diagnostics.is_empty(), "{:#?}", set.diagnostics);
    assert_eq!(set.workflows.keys().collect::<Vec<_>>(), ["hello", "other"]);
    assert_eq!(set.workflows["other"].file, "nested/other.toml");
    assert_eq!(set.files.len(), 2);
}

#[test]
fn a_missing_directory_is_an_empty_set() {
    let set = definitions(Path::new("/nonexistent/heddle-workflows")).current();
    assert!(set.workflows.is_empty() && set.diagnostics.is_empty());
}

#[test]
fn duplicate_workflow_ids_across_files_keep_the_first() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "a.yaml", GOOD);
    write(dir.path(), "b.yaml", GOOD_V2);
    let registry = common::registry();
    let server = common::server();
    let ctx = LoadContext {
        registry: &registry,
        server: &server,
        now: common::now(),
    };
    let (results, cross) = load_dir(dir.path(), &ctx);
    assert!(results[0].workflow.is_some());
    assert!(results[1].workflow.is_none());
    assert_eq!(cross.len(), 1);
    assert_eq!(cross[0].rule, "duplicate-workflow");
    assert_eq!(cross[0].file, "b.yaml");
    assert!(cross[0].message.contains("a.yaml"));
}

#[test]
fn a_broken_file_keeps_its_last_good_version() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "hello.yaml", GOOD);
    let defs = definitions(dir.path());
    assert!(!defs.current().has_errors());

    write(dir.path(), "hello.yaml", BROKEN);
    let set = defs.reload();
    assert!(set.has_errors());
    let kept = &set.workflows["hello"];
    assert!(kept.stale, "the old version is kept and marked stale");
    assert_eq!(command(&set, "hello"), "echo hi");
    assert!(!set.files[0].ok);

    write(dir.path(), "hello.yaml", GOOD_V2);
    let set = defs.reload();
    assert!(!set.has_errors());
    assert!(!set.workflows["hello"].stale);
    assert_eq!(command(&set, "hello"), "echo hi again");

    std::fs::remove_file(dir.path().join("hello.yaml")).unwrap();
    let set = defs.reload();
    assert!(
        set.workflows.is_empty(),
        "a deleted file takes its workflow with it"
    );

    write(dir.path(), "hello.yaml", BROKEN);
    let set = defs.reload();
    assert!(
        set.workflows.is_empty(),
        "no stale version survives a delete"
    );
}

#[test]
fn a_file_broken_from_the_start_is_not_loaded() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "hello.yaml", BROKEN);
    let set = definitions(dir.path()).current();
    assert!(set.workflows.is_empty());
    assert_eq!(set.diagnostics[0].rule, "unknown-operator");
    assert_eq!(set.files[0].workflow.as_deref(), Some("hello"));
}

/// Wait until the set satisfies `pred`, or fail after 15 s.
async fn until(
    rx: &mut watch::Receiver<Arc<DefinitionSet>>,
    what: &str,
    pred: impl Fn(&DefinitionSet) -> bool,
) -> Arc<DefinitionSet> {
    let wait = async {
        loop {
            {
                let set = rx.borrow_and_update().clone();
                if pred(&set) {
                    return set;
                }
            }
            rx.changed().await.expect("definitions dropped");
        }
    };
    tokio::time::timeout(Duration::from_secs(15), wait)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for: {what}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn the_watcher_reloads_and_keeps_the_previous_set_on_errors() {
    let dir = tempfile::tempdir().unwrap();
    // Canonicalise: on macOS the temp dir is behind a /var -> /private/var link,
    // and file events carry the real path.
    let root = dir.path().canonicalize().unwrap();
    write(&root, "hello.yaml", GOOD);
    let defs = definitions(&root);
    let mut rx = defs.subscribe();
    let _watch = defs.watch(Duration::from_millis(100)).unwrap();

    write(&root, "hello.yaml", BROKEN);
    let set = until(&mut rx, "the broken edit", |s| s.has_errors()).await;
    assert!(set.workflows["hello"].stale);
    assert_eq!(command(&set, "hello"), "echo hi");

    write(&root, "hello.yaml", GOOD_V2);
    let set = until(&mut rx, "the fix", |s| !s.has_errors()).await;
    assert_eq!(command(&set, "hello"), "echo hi again");

    write(&root, "other.toml", OTHER);
    until(&mut rx, "a new file", |s| s.workflows.contains_key("other")).await;
}
