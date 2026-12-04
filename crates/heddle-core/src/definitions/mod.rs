//! The file front end: loading, validating and watching workflow files
//! (`WORKFLOW_SPEC.md`). The result is the canonical [`model`], which the
//! [`coordinator`](crate::coordinator) runs.
//!
//! - [`load_dir`] loads a directory once: what `heddle validate` uses.
//! - [`Definitions`] holds the live set, reloads it, keeps the last good
//!   version of a file that breaks, and swaps the whole set atomically.
//! - [`Definitions::watch`] reloads on file changes, debounced.

pub(crate) mod compile;
pub(crate) mod diag;
pub mod eval;
mod expr;
pub mod model;
mod source;
pub(crate) mod values;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;
use tokio::sync::watch;

pub use compile::{valid_node_id, valid_workflow_id, LoadContext};
pub use diag::{Diagnostic, Severity};
pub use model::WorkflowDef;
pub use source::Format;
pub use values::{format_duration, parse_duration, parse_size};

use diag::Sink;

/// Debounce applied to file-change events before a reload.
pub const DEFAULT_DEBOUNCE: Duration = Duration::from_millis(500);

/// The result of loading one file.
#[derive(Debug, Clone)]
pub struct FileResult {
    /// The file, relative to the workflow directory, with `/` separators.
    pub file: String,
    /// The compiled workflow, when the file has no errors.
    pub workflow: Option<WorkflowDef>,
    /// Everything found, errors and warnings.
    pub diagnostics: Vec<Diagnostic>,
}

/// Load and compile one file's text.
pub fn load_source(file: &str, text: &str, format: Format, ctx: &LoadContext<'_>) -> FileResult {
    let mut sink = Sink::new(file);
    let workflow = match source::parse(text, format) {
        Err(e) => {
            sink.error("syntax", e.line, None, e.message);
            None
        }
        Ok(tree) => compile::compile(tree, text, ctx, &mut sink),
    };
    let mut diagnostics = sink.out;
    // Report in reading order; findings without a line go last.
    diagnostics.sort_by_key(|d| d.line.unwrap_or(usize::MAX));
    FileResult {
        file: file.to_string(),
        workflow,
        diagnostics,
    }
}

/// Which front end a workflow came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    /// A workflow file.
    File,
    /// A `#[heddle::workflow]` function linked into the binary.
    Code,
}

/// A loaded workflow and where it came from.
#[derive(Debug, Clone, Serialize)]
pub struct LoadedWorkflow {
    /// The workflow.
    pub definition: WorkflowDef,
    /// Which front end it came from.
    pub origin: Origin,
    /// Its file, relative to the workflow directory; for a code workflow,
    /// `code:<crate>`.
    pub file: String,
    /// `true` when the file currently has errors and this is the last version
    /// that loaded.
    pub stale: bool,
}

/// A complete, consistent set of loaded workflows and the diagnostics of the
/// load that produced it.
#[derive(Debug, Clone, Serialize)]
pub struct DefinitionSet {
    /// Increases by one on every reload.
    pub generation: u64,
    /// When the set was loaded.
    pub loaded_at: DateTime<Utc>,
    /// The directory it was loaded from.
    pub dir: PathBuf,
    /// Loaded workflows by id.
    pub workflows: BTreeMap<String, LoadedWorkflow>,
    /// Every file that was read, with its outcome.
    pub files: Vec<FileSummary>,
    /// Every finding, in file order.
    pub diagnostics: Vec<Diagnostic>,
}

impl DefinitionSet {
    /// Whether any finding is an error.
    pub fn has_errors(&self) -> bool {
        self.diagnostics.iter().any(Diagnostic::is_error)
    }

    fn empty(dir: &Path) -> Self {
        DefinitionSet {
            generation: 0,
            loaded_at: Utc::now(),
            dir: dir.to_path_buf(),
            workflows: BTreeMap::new(),
            files: Vec::new(),
            diagnostics: Vec::new(),
        }
    }
}

/// One file's outcome in a [`DefinitionSet`].
#[derive(Debug, Clone, Serialize)]
pub struct FileSummary {
    /// The file, relative to the workflow directory.
    pub file: String,
    /// The workflow id it declares, if it got that far.
    pub workflow: Option<String>,
    /// `true` when the file loaded without errors.
    pub ok: bool,
}

/// Load every `*.yaml`, `*.yml` and `*.toml` under `dir`, recursively, in
/// path order, and check ids across files. A missing directory is an empty set.
pub fn load_dir(dir: &Path, ctx: &LoadContext<'_>) -> (Vec<FileResult>, Vec<Diagnostic>) {
    load_dir_beside(dir, ctx, &[])
}

/// [`load_dir`] next to code-first workflows: a file that declares the id of
/// one of `code` (id and source) is rejected with `code-workflow-clash`, and
/// the code workflow keeps the id.
pub fn load_dir_beside(
    dir: &Path,
    ctx: &LoadContext<'_>,
    code: &[(String, String)],
) -> (Vec<FileResult>, Vec<Diagnostic>) {
    let mut files = Vec::new();
    collect_files(dir, dir, &mut files);
    files.sort();
    let mut results: Vec<FileResult> = files
        .iter()
        .map(|(rel, path)| match std::fs::read_to_string(path) {
            Ok(text) => {
                let format = Format::of(path).expect("collect_files filters by extension");
                load_source(rel, &text, format, ctx)
            }
            Err(e) => {
                let mut sink = Sink::new(rel);
                sink.error("io", None, None, format!("cannot read file: {e}"));
                FileResult {
                    file: rel.clone(),
                    workflow: None,
                    diagnostics: sink.out,
                }
            }
        })
        .collect();
    let mut cross = check_code_clashes(&mut results, code);
    cross.extend(check_duplicate_ids(&mut results));
    (results, cross)
}

/// The message for a workflow id declared both in code and in a file.
pub fn clash_message(id: &str, code_source: &str, file: &str) -> String {
    format!("workflow id `{id}` is declared in {code_source} and in {file}; rename one")
}

fn check_code_clashes(results: &mut [FileResult], code: &[(String, String)]) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    for r in results.iter_mut() {
        let Some(wf) = &r.workflow else { continue };
        if let Some((_, source)) = code.iter().find(|(id, _)| *id == wf.id) {
            let d = Diagnostic {
                severity: Severity::Error,
                rule: "code-workflow-clash",
                file: r.file.clone(),
                line: None,
                workflow: Some(wf.id.clone()),
                node: None,
                message: clash_message(&wf.id, source, &r.file),
            };
            r.diagnostics.push(d.clone());
            out.push(d);
            r.workflow = None;
        }
    }
    out
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        // Editors and atomic writers leave hidden temporary files behind.
        if name.to_string_lossy().starts_with('.') {
            continue;
        }
        if path.is_dir() {
            collect_files(root, &path, out);
        } else if Format::of(&path).is_some() {
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .components()
                .map(|c| c.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            out.push((rel, path));
        }
    }
}

/// A workflow id declared by two files: the first file (in path order) keeps
/// it, the later ones are rejected.
fn check_duplicate_ids(results: &mut [FileResult]) -> Vec<Diagnostic> {
    let mut seen: HashMap<String, String> = HashMap::new();
    let mut out = Vec::new();
    for r in results.iter_mut() {
        let Some(wf) = &r.workflow else { continue };
        if let Some(first) = seen.get(&wf.id) {
            let d = Diagnostic {
                severity: Severity::Error,
                rule: "duplicate-workflow",
                file: r.file.clone(),
                line: None,
                workflow: Some(wf.id.clone()),
                node: None,
                message: format!("workflow id `{}` is already declared in {first}", wf.id),
            };
            r.diagnostics.push(d.clone());
            out.push(d);
            r.workflow = None;
        } else {
            seen.insert(wf.id.clone(), r.file.clone());
        }
    }
    out
}

/// What a live [`Definitions`] needs to (re)load.
pub struct LoadSettings {
    /// The workflow directory.
    pub dir: PathBuf,
    /// Operators linked into this binary.
    pub registry: Arc<heddle_sdk::Registry>,
    /// The server config.
    pub server: crate::server_config::ServerConfig,
    /// Code-first workflows, compiled; they are listed with the files and
    /// keep their ids against them.
    pub code: Vec<crate::code::CodeWorkflow>,
}

/// The live set of file workflows.
///
/// Every reload builds a complete new [`DefinitionSet`] and publishes it in one
/// step, so readers never see a half-loaded directory. When a file that loaded
/// before now has errors, its last good workflow stays in the set (marked
/// `stale`) next to the new errors, so a bad edit never takes a workflow away.
pub struct Definitions {
    settings: LoadSettings,
    tx: watch::Sender<Arc<DefinitionSet>>,
    last_good: Mutex<HashMap<String, WorkflowDef>>,
}

impl Definitions {
    /// Load the directory once and hold the result.
    pub fn new(settings: LoadSettings) -> Arc<Self> {
        let (tx, _) = watch::channel(Arc::new(DefinitionSet::empty(&settings.dir)));
        let defs = Arc::new(Definitions {
            settings,
            tx,
            last_good: Mutex::new(HashMap::new()),
        });
        defs.reload();
        defs
    }

    /// The current set.
    pub fn current(&self) -> Arc<DefinitionSet> {
        self.tx.borrow().clone()
    }

    /// The compiled code workflow `id`, with its steps.
    pub fn code_workflow(&self, id: &str) -> Option<crate::code::CodeWorkflow> {
        self.settings.code.iter().find(|w| w.def.id == id).cloned()
    }

    /// A receiver that sees every new set.
    pub fn subscribe(&self) -> watch::Receiver<Arc<DefinitionSet>> {
        self.tx.subscribe()
    }

    /// Re-read the directory and publish the new set.
    pub fn reload(&self) -> Arc<DefinitionSet> {
        let ctx = LoadContext {
            registry: &self.settings.registry,
            server: &self.settings.server,
            now: Utc::now(),
        };
        let code_ids: Vec<(String, String)> = self
            .settings
            .code
            .iter()
            .map(|w| (w.def.id.clone(), w.source.clone()))
            .collect();
        let (results, _) = load_dir_beside(&self.settings.dir, &ctx, &code_ids);
        let mut last_good = self.last_good.lock().unwrap_or_else(|e| e.into_inner());

        let mut workflows: BTreeMap<String, LoadedWorkflow> = self
            .settings
            .code
            .iter()
            .map(|w| {
                (
                    w.def.id.clone(),
                    LoadedWorkflow {
                        definition: w.def.clone(),
                        origin: Origin::Code,
                        file: w.source.clone(),
                        stale: false,
                    },
                )
            })
            .collect();
        let mut files = Vec::new();
        let mut diagnostics = Vec::new();
        let mut present = Vec::new();
        for r in results {
            present.push(r.file.clone());
            let ok = r.workflow.is_some();
            let declared = r
                .workflow
                .as_ref()
                .map(|w| w.id.clone())
                .or_else(|| r.diagnostics.iter().find_map(|d| d.workflow.clone()));
            match r.workflow {
                Some(wf) => {
                    last_good.insert(r.file.clone(), wf.clone());
                    workflows.insert(
                        wf.id.clone(),
                        LoadedWorkflow {
                            definition: wf,
                            origin: Origin::File,
                            file: r.file.clone(),
                            stale: false,
                        },
                    );
                }
                None => {
                    if let Some(prev) = last_good.get(&r.file) {
                        // A duplicate id is never kept from an old version,
                        // because the other file owns the id now.
                        let duplicate = r.diagnostics.iter().any(|d| {
                            d.rule == "duplicate-workflow" || d.rule == "code-workflow-clash"
                        });
                        if !duplicate && !workflows.contains_key(&prev.id) {
                            workflows.insert(
                                prev.id.clone(),
                                LoadedWorkflow {
                                    definition: prev.clone(),
                                    origin: Origin::File,
                                    file: r.file.clone(),
                                    stale: true,
                                },
                            );
                        }
                    }
                }
            }
            files.push(FileSummary {
                file: r.file,
                workflow: declared,
                ok,
            });
            diagnostics.extend(r.diagnostics);
        }
        // A deleted file takes its workflow with it.
        last_good.retain(|file, _| present.contains(file));

        let generation = self.tx.borrow().generation + 1;
        let set = Arc::new(DefinitionSet {
            generation,
            loaded_at: Utc::now(),
            dir: self.settings.dir.clone(),
            workflows,
            files,
            diagnostics,
        });
        let errors = set.diagnostics.iter().filter(|d| d.is_error()).count();
        if errors > 0 {
            tracing::warn!(
                dir = %self.settings.dir.display(),
                workflows = set.workflows.len(),
                errors,
                "workflow definitions loaded with errors"
            );
        } else {
            tracing::info!(
                dir = %self.settings.dir.display(),
                workflows = set.workflows.len(),
                "workflow definitions loaded"
            );
        }
        self.tx.send_replace(set.clone());
        set
    }

    /// Reload whenever a file under the directory changes, after `debounce` of
    /// quiet. Runs until the returned handle is dropped. Must be called inside
    /// a Tokio runtime.
    pub fn watch(self: &Arc<Self>, debounce: Duration) -> Result<WatchHandle, notify::Error> {
        use notify::{RecursiveMode, Watcher};

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let mut watcher =
            notify::recommended_watcher(move |res: notify::Result<notify::Event>| match res {
                Ok(event) if event.kind.is_access() => {}
                Ok(_) => {
                    let _ = tx.send(());
                }
                Err(e) => tracing::warn!(error = %e, "workflow directory watch error"),
            })?;
        std::fs::create_dir_all(&self.settings.dir).map_err(notify::Error::io)?;
        watcher.watch(&self.settings.dir, RecursiveMode::Recursive)?;

        let defs = Arc::clone(self);
        let task = tokio::spawn(async move {
            while rx.recv().await.is_some() {
                // Wait for a quiet period: editors write files in bursts.
                loop {
                    match tokio::time::timeout(debounce, rx.recv()).await {
                        Ok(Some(())) => continue,
                        Ok(None) => return,
                        Err(_) => break,
                    }
                }
                let defs = Arc::clone(&defs);
                // Loading reads files and compiles expressions; keep it off
                // the async workers.
                if tokio::task::spawn_blocking(move || defs.reload())
                    .await
                    .is_err()
                {
                    tracing::error!("workflow reload panicked; keeping the previous definitions");
                }
            }
        });
        Ok(WatchHandle {
            _watcher: watcher,
            task,
        })
    }
}

/// Keeps a [`Definitions::watch`] running; dropping it stops the watch.
pub struct WatchHandle {
    _watcher: notify::RecommendedWatcher,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for WatchHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}
