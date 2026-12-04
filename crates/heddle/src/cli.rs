//! `serve()` and the command line every Heddle binary shares.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use heddle_core::code::{self, Dag, Resources};
use heddle_core::definitions::{self, Diagnostic, LoadContext, Severity, WorkflowDef};
use heddle_core::server_config::{self, ServerConfig};
use heddle_sdk::Registry;
use heddle_server::ServerOptions;
use serde::Serialize;

use crate::{Error, Result, VERSION};

const USAGE: &str = "\
usage: heddle <command>

commands:
  run             start the scheduler, the HTTP API and the dashboard
  run --once WORKFLOW [--date D] [--param K=V]...
                  run WORKFLOW once now, print the result, exit 1 if it failed
  test WORKFLOW --node NODE [--date D] [--param K=V]... [--input NODE.KEY=V]...
                  run one node on its own, against a throwaway store; --input
                  stands in for the outputs of the nodes it needs
  validate [DIR] [--json]
                  check the workflow files in DIR (default: [definitions] dir
                  in heddle.toml, or ./workflows); exit 1 on any error
  migrate         create or upgrade the database in [database] url
  operators       list the registered operators
  --version, -V   print the version
  --help, -h      print this help

environment:
  HEDDLE_SERVER_CONFIG
                  server config file (default heddle.toml)
  HEDDLE_ADDR     address to listen on (default 127.0.0.1:8420)
  RUST_LOG        log filter (default: info for Heddle and this program)";

/// Start building a Heddle program. Call [`Serve::run`] to parse the command
/// line and do what it says.
pub fn serve() -> Serve {
    Serve::default()
}

/// A Heddle program being configured. Settings left unset come from the
/// environment (see `heddle --help`).
#[derive(Debug, Default, Clone)]
pub struct Serve {
    server_config_path: Option<PathBuf>,
    addr: Option<SocketAddr>,
    workflows: Vec<fn() -> Dag>,
    resources: Resources,
}

impl Serve {
    /// Serve the code-first workflow `build` (a `#[heddle::workflow]`
    /// function). Once any workflow is given this way, only the given ones
    /// are served; otherwise every `#[heddle::workflow]` linked into the
    /// binary is.
    pub fn workflow(mut self, build: fn() -> Dag) -> Self {
        self.workflows.push(build);
        self
    }

    /// Share `value` with every step, which takes it as `Shared<T>`: a
    /// connection pool, an HTTP client. One value per type; a later one
    /// replaces an earlier one.
    pub fn resource<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.resources.insert(value);
        self
    }

    /// The code-first workflows this program serves.
    fn code_workflows(&self) -> Vec<fn() -> Dag> {
        if self.workflows.is_empty() {
            code::registered()
        } else {
            self.workflows.clone()
        }
    }

    /// Read the server config (`heddle.toml`) from `path` instead of
    /// `HEDDLE_SERVER_CONFIG` or the default.
    pub fn server_config(mut self, path: impl Into<PathBuf>) -> Self {
        self.server_config_path = Some(path.into());
        self
    }

    /// Listen on `addr` instead of `HEDDLE_ADDR` or the default.
    pub fn addr(mut self, addr: SocketAddr) -> Self {
        self.addr = Some(addr);
        self
    }

    /// Parse the process's command line and run the command.
    pub async fn run(self) -> Result<()> {
        let args: Vec<String> = std::env::args().skip(1).collect();
        self.run_with_args(args).await
    }

    /// Run the command given by `args` (without the program name).
    pub async fn run_with_args<I, S>(self, args: I) -> Result<()>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let args: Vec<String> = args.into_iter().map(|a| a.as_ref().to_string()).collect();
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        match args.as_slice() {
            [] | ["--help" | "-h" | "help"] => {
                println!("heddle {VERSION}\n\n{USAGE}");
                Ok(())
            }
            ["--version" | "-V"] => {
                println!("heddle {VERSION}");
                Ok(())
            }
            ["operators"] => {
                let registry = registry()?;
                for op in registry.list() {
                    println!("{:<24} {}  ({})", op.kind, op.summary, op.crate_name);
                }
                Ok(())
            }
            ["validate", rest @ ..] => {
                let mut json = false;
                let mut dir: Option<PathBuf> = None;
                for arg in rest {
                    match *arg {
                        "--json" => json = true,
                        flag if flag.starts_with('-') => {
                            return Err(Error::usage(format!(
                                "unknown flag '{flag}' for validate\n\n{USAGE}"
                            )))
                        }
                        path if dir.is_none() => dir = Some(PathBuf::from(path)),
                        extra => {
                            return Err(Error::usage(format!(
                                "unexpected argument '{extra}'\n\n{USAGE}"
                            )))
                        }
                    }
                }
                let server = server_config::load(self.server_config_path())?;
                let dir = dir.unwrap_or_else(|| server.definitions.dir.clone());
                let registry = registry()?;
                let report = validate_all(
                    &dir,
                    &server,
                    &registry,
                    chrono::Utc::now(),
                    &self.code_workflows(),
                    Some(&self.resources.types()),
                );
                print!(
                    "{}",
                    if json {
                        report.to_json()
                    } else {
                        report.to_text()
                    }
                );
                if report.summary.errors > 0 {
                    return Err(Error::failed(
                        format!("{} error(s) in {}", report.summary.errors, dir.display()),
                        1,
                    ));
                }
                Ok(())
            }
            ["migrate"] => {
                let server = server_config::load(self.server_config_path())?;
                let store = heddle_store::connect(&server.database).await?;
                store.close().await;
                println!("database ready: {}", server.database.url);
                Ok(())
            }
            ["run", "--once", rest @ ..] => self.once(rest, false).await,
            ["test", rest @ ..] => self.once(rest, true).await,
            ["run"] => {
                let options = self.options()?;
                let registry = Arc::new(registry()?);
                heddle_server::serve(options, registry, heddle_server::ctrl_c()).await?;
                Ok(())
            }
            [other, ..] => Err(Error::usage(format!(
                "unknown command '{other}'\n\n{USAGE}"
            ))),
        }
    }

    /// `run --once` and `test`.
    async fn once(&self, args: &[&str], single: bool) -> Result<()> {
        let once = parse_once(args, single)?;
        let options = self.options()?;
        let registry = Arc::new(registry()?);
        let result = heddle_server::run_once(options, registry, once).await?;
        print!("{}", once_report(&result));
        if result.run.state != heddle_core::store::DagRunState::Success {
            return Err(Error::failed(
                format!("run {} ended {}", result.run.id, result.run.state.as_str()),
                1,
            ));
        }
        Ok(())
    }

    fn server_config_path(&self) -> PathBuf {
        self.server_config_path
            .clone()
            .unwrap_or_else(server_config::resolve_path)
    }

    fn options(&self) -> Result<ServerOptions> {
        let mut options = ServerOptions::from_env()?;
        options.server_config_path = self.server_config_path();
        options.code = self.code_workflows();
        options.resources = self.resources.clone();
        if let Some(addr) = self.addr {
            options.addr = addr;
        }
        Ok(options)
    }
}

/// Parse the arguments of `run --once` (`single` false) or `test` (true).
fn parse_once(args: &[&str], single: bool) -> Result<heddle_server::Once> {
    let usage = |msg: String| Error::usage(format!("{msg}\n\n{USAGE}"));
    let mut once = heddle_server::Once::default();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        let mut value = |flag: &str| {
            it.next()
                .map(|v| v.to_string())
                .ok_or_else(|| usage(format!("{flag} needs a value")))
        };
        match *arg {
            "--date" => once.date = Some(value("--date")?),
            "--node" if single => once.node = Some(value("--node")?),
            "--param" => {
                let (k, v) = split_pair(&value("--param")?, "--param K=V")?;
                once.params.insert(k, v);
            }
            "--input" if single => {
                let (k, v) = split_pair(&value("--input")?, "--input NODE.KEY=V")?;
                let Some((node, key)) = k.split_once('.') else {
                    return Err(usage(format!("--input {k}: write NODE.KEY=V")));
                };
                let entry = once
                    .inputs
                    .entry(node.to_string())
                    .or_insert_with(|| serde_json::Value::Object(Default::default()));
                if let serde_json::Value::Object(m) = entry {
                    m.insert(key.to_string(), v);
                }
            }
            flag if flag.starts_with('-') => return Err(usage(format!("unknown flag '{flag}'"))),
            name if once.workflow.is_empty() => once.workflow = name.to_string(),
            extra => return Err(usage(format!("unexpected argument '{extra}'"))),
        }
    }
    if once.workflow.is_empty() {
        return Err(usage("name the workflow to run".into()));
    }
    if single && once.node.is_none() {
        return Err(usage("test needs --node NODE".into()));
    }
    Ok(once)
}

/// `K=V`, with `V` read as JSON when it parses (`5`, `true`, `[1]`) and as
/// a string otherwise.
fn split_pair(text: &str, form: &str) -> Result<(String, serde_json::Value)> {
    let (k, v) = text
        .split_once('=')
        .ok_or_else(|| Error::usage(format!("`{text}`: write {form}")))?;
    let value = serde_json::from_str(v).unwrap_or_else(|_| serde_json::Value::String(v.into()));
    Ok((k.to_string(), value))
}

/// The run and one line per node attempt, as `run --once` prints them.
fn once_report(r: &heddle_server::OnceResult) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let _ = writeln!(
        out,
        "run {} {} for {}: {}",
        r.run.id,
        r.run.workflow_id,
        r.run.logical_date.to_rfc3339(),
        r.run.state.as_str()
    );
    if let Some(e) = &r.run.error {
        let _ = writeln!(out, "  error: {e}");
    }
    let mut attempts: Vec<_> = r.attempts.iter().collect();
    attempts.sort_by_key(|a| (a.started_at.or(a.finished_at), a.node_id.clone(), a.attempt));
    for a in attempts {
        let took = match (a.started_at, a.finished_at) {
            (Some(s), Some(f)) => format!("{:.2}s", (f - s).num_milliseconds() as f64 / 1000.0),
            _ => "-".into(),
        };
        let outputs: Vec<String> = r
            .outputs
            .iter()
            .filter(|o| o.node_id == a.node_id)
            .map(|o| format!("{}={}", o.key, o.value))
            .collect();
        let _ = write!(
            out,
            "  {:<20} {:<16} attempt {}  {:>7}",
            a.node_id,
            a.state.as_str(),
            a.attempt,
            took
        );
        if !outputs.is_empty() {
            let _ = write!(out, "  {}", outputs.join(" "));
        }
        if let Some(e) = &a.error {
            let _ = write!(out, "  ({e})");
        }
        out.push('\n');
    }
    out
}

/// The outcome of `heddle validate`, in the shape `--json` prints.
#[derive(Debug, Serialize)]
pub struct ValidateReport {
    /// One entry per workflow file, in path order.
    pub files: Vec<FileReport>,
    /// Every finding, in file order.
    pub diagnostics: Vec<Diagnostic>,
    /// Counts.
    pub summary: Summary,
}

/// One file in a [`ValidateReport`].
#[derive(Debug, Serialize)]
pub struct FileReport {
    /// Relative to the validated directory.
    pub file: String,
    /// The workflow id, when the file got far enough to declare one.
    pub workflow: Option<String>,
    /// No errors.
    pub ok: bool,
    /// Node count, when the file loaded.
    pub nodes: Option<usize>,
    /// The schedule in words, when the file loaded.
    pub schedule: Option<String>,
}

/// Counts in a [`ValidateReport`].
#[derive(Debug, Serialize)]
pub struct Summary {
    /// Workflow files read.
    pub files: usize,
    /// Workflows that loaded.
    pub workflows: usize,
    /// Errors found.
    pub errors: usize,
    /// Warnings found.
    pub warnings: usize,
}

impl ValidateReport {
    /// The `--json` output: one pretty-printed JSON document and a newline.
    pub fn to_json(&self) -> String {
        let mut s = serde_json::to_string_pretty(self).expect("the report is plain data");
        s.push('\n');
        s
    }

    /// The human-readable output: one line per file, then every finding as
    /// `file:line: node x: error[rule]: message`, then the counts.
    pub fn to_text(&self) -> String {
        let mut out = String::new();
        for f in &self.files {
            match (&f.workflow, f.ok) {
                (Some(wf), true) => {
                    let n = f.nodes.unwrap_or(0);
                    out.push_str(&format!(
                        "{}: ok (workflow {wf}, {n} node{}, {})\n",
                        f.file,
                        if n == 1 { "" } else { "s" },
                        f.schedule.as_deref().unwrap_or("")
                    ))
                }
                _ => out.push_str(&format!("{}: failed\n", f.file)),
            }
        }
        if !self.diagnostics.is_empty() {
            out.push('\n');
            for d in &self.diagnostics {
                out.push_str(&format!("{d}\n"));
            }
        }
        let s = &self.summary;
        out.push_str(&format!(
            "\n{} file(s), {} workflow(s) loaded, {} error(s), {} warning(s)\n",
            s.files, s.workflows, s.errors, s.warnings
        ));
        out
    }
}

/// Compile the code-first workflow `build` the way `serve()` does: against
/// the operators linked into this binary and the server config at
/// `server_config` (the defaults when the file does not exist), without
/// checking resources. For tests that assert a workflow's graph.
pub fn compile_workflow(
    build: fn() -> Dag,
    server_config: impl AsRef<std::path::Path>,
) -> Result<code::CodeResult> {
    let server = server_config::load(server_config.as_ref())?;
    let registry = registry()?;
    let ctx = LoadContext {
        registry: &registry,
        server: &server,
        now: chrono::Utc::now(),
    };
    let dag = build();
    let source = dag
        .attrs()
        .map_or_else(|| "code".to_string(), code::WorkflowAttrs::source);
    Ok(code::compile_dag(&dag, &source, &ctx, None))
}

/// Load and check every workflow file under `dir`.
pub fn validate(
    dir: &std::path::Path,
    server: &ServerConfig,
    registry: &Registry,
    now: chrono::DateTime<chrono::Utc>,
) -> ValidateReport {
    validate_all(dir, server, registry, now, &[], None)
}

/// [`validate`] plus the code-first workflows `code`, checked against the
/// resource types `resources` when given. Each code workflow is reported as a
/// "file" named `code:<crate>`, before the workflow files.
pub fn validate_all(
    dir: &std::path::Path,
    server: &ServerConfig,
    registry: &Registry,
    now: chrono::DateTime<chrono::Utc>,
    code: &[fn() -> Dag],
    resources: Option<&code::ResourceSet>,
) -> ValidateReport {
    let ctx = LoadContext {
        registry,
        server,
        now,
    };
    let mut files = Vec::new();
    let mut diagnostics = Vec::new();
    let mut code_ids = Vec::new();
    for build in code {
        let dag = build();
        let source = dag
            .attrs()
            .map_or_else(|| "code".to_string(), code::WorkflowAttrs::source);
        let r = code::compile_dag(&dag, &source, &ctx, resources);
        let wf = r.workflow.as_ref().map(|w| &w.def);
        if let Some(wf) = wf {
            code_ids.push((wf.id.clone(), source.clone()));
        }
        files.push(FileReport {
            file: source,
            workflow: dag.attrs().map(|a| a.id.to_string()),
            ok: wf.is_some(),
            nodes: wf.map(|w| w.nodes.len()),
            schedule: wf.map(describe_schedule),
        });
        diagnostics.extend(r.diagnostics);
    }
    let (results, _) = definitions::load_dir_beside(dir, &ctx, &code_ids);
    for r in results {
        let declared = r
            .workflow
            .as_ref()
            .map(|w| w.id.clone())
            .or_else(|| r.diagnostics.iter().find_map(|d| d.workflow.clone()));
        files.push(FileReport {
            file: r.file.clone(),
            workflow: declared,
            ok: r.workflow.is_some(),
            nodes: r.workflow.as_ref().map(|w| w.nodes.len()),
            schedule: r.workflow.as_ref().map(describe_schedule),
        });
        diagnostics.extend(r.diagnostics);
    }
    let errors = diagnostics
        .iter()
        .filter(|d| d.severity == Severity::Error)
        .count();
    let summary = Summary {
        files: files.len(),
        workflows: files.iter().filter(|f| f.ok).count(),
        errors,
        warnings: diagnostics.len() - errors,
    };
    ValidateReport {
        files,
        diagnostics,
        summary,
    }
}

fn describe_schedule(wf: &WorkflowDef) -> String {
    use heddle_core::definitions::model::Schedule;
    let tz = wf.timezone.name();
    match &wf.schedule {
        Schedule::Cron(c) => format!("schedule {c} {tz}"),
        Schedule::Every(d) => format!("every {}", definitions::format_duration(*d)),
        Schedule::DailyAt { hour, minute } => format!("daily at {hour:02}:{minute:02} {tz}"),
        Schedule::HourlyAt { minute } => format!("hourly at :{minute:02}"),
        Schedule::Once(at) => format!("once at {}", at.with_timezone(&wf.timezone).to_rfc3339()),
        Schedule::Manual => "manual".to_string(),
    }
}

/// Every operator linked into this binary.
pub(crate) fn registry() -> Result<Registry> {
    #[cfg(feature = "builtins")]
    heddle_operators::link();
    Ok(Registry::from_inventory()?)
}

/// Install the `tracing` subscriber with Heddle's default filter, unless one is
/// installed already. `RUST_LOG` overrides the default.
pub(crate) fn init_tracing(crate_name: &str) {
    use tracing_subscriber::{EnvFilter, FmtSubscriber};

    // A binary's tracing target is its crate name (the stock binary is
    // `heddle`), which is why the calling crate is added to the defaults.
    let default = format!(
        "heddle=info,heddle_core=info,heddle_sdk=info,heddle_operators=info,\
         heddle_server=info,tower_http=info,{crate_name}=info,warn"
    );
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default));
    let _ = FmtSubscriber::builder()
        .with_env_filter(filter)
        .with_writer(crate::logging::Redacting(std::io::stdout))
        .try_init();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unknown_command_is_a_usage_error() {
        let err = serve().run_with_args(["frobnicate"]).await.unwrap_err();
        assert_eq!(err.exit_code(), 2);
        assert!(err.to_string().contains("unknown command 'frobnicate'"));
    }

    #[tokio::test]
    async fn version_help_and_operators_succeed() {
        for args in [
            &["--version"][..],
            &["-V"],
            &[],
            &["--help"],
            &["operators"],
        ] {
            serve().run_with_args(args.iter()).await.unwrap();
        }
    }

    #[test]
    fn builtins_are_registered() {
        let registry = registry().unwrap();
        assert!(registry.contains("shell"));
    }

    #[test]
    fn options_prefer_builder_values() {
        let addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();
        let options = serve()
            .server_config("x.toml")
            .addr(addr)
            .options()
            .unwrap();
        assert_eq!(options.addr, addr);
        assert_eq!(options.server_config_path, PathBuf::from("x.toml"));
    }

    #[test]
    fn errors_chain_sources_and_default_to_exit_code_1() {
        let io = std::io::Error::other("disk full");
        let err: Error = io.into();
        assert_eq!(err.exit_code(), 1);
        assert_eq!(err.to_string(), "disk full");
    }
}
