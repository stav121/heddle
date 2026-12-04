//! Server configuration (`heddle.toml`): the parts the workflow loader needs
//! today. See `.internal_docs/WORKFLOW_SPEC.md` section 8 for the full format.
//!
//! Built now: `[definitions]`, `[database]`, `[pools]`, `[variables]`,
//! `[connections.*]`, `[expressions]`, `[scheduler]` and `[runs]`. The other documented sections are
//! accepted and ignored until the features that read them land, so a valid
//! file written against the full format loads today. Layering with `HEDDLE_*`
//! environment variables is not built yet.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;

/// Environment variable naming the server config file.
pub const SERVER_CONFIG_ENV: &str = "HEDDLE_SERVER_CONFIG";

/// Default server config path, relative to the working directory.
pub const DEFAULT_SERVER_CONFIG: &str = "heddle.toml";

/// The parsed `heddle.toml`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// Where workflow files live.
    #[serde(default)]
    pub definitions: DefinitionsConfig,
    /// Named pools and their sizes.
    #[serde(default)]
    pub pools: BTreeMap<String, u32>,
    /// Instance variables, readable in expressions as `vars.<name>`.
    #[serde(default)]
    pub variables: BTreeMap<String, toml::Value>,
    /// Named connections. Only the name and kind are read today.
    #[serde(default)]
    pub connections: BTreeMap<String, ConnectionConfig>,
    /// Expression settings.
    #[serde(default)]
    pub expressions: ExpressionsConfig,
    /// The HTTP server.
    #[serde(default)]
    pub server: HttpConfig,
    /// Where Heddle's own state lives.
    #[serde(default)]
    pub database: DatabaseConfig,
    /// The coordinator's scheduler settings.
    #[serde(default)]
    pub scheduler: SchedulerConfig,
    /// Where runs keep their working directories.
    #[serde(default)]
    pub runs: RunsConfig,
    /// Limits on node outputs.
    #[serde(default)]
    pub outputs: OutputsConfig,
    /// Accepted for forward compatibility; not read yet.
    #[serde(default)]
    pub logs: Option<toml::Table>,
    /// Accepted for forward compatibility; not read yet.
    #[serde(default)]
    pub auth: Option<toml::Table>,
}

/// `[definitions]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DefinitionsConfig {
    /// The workflow directory, scanned recursively. Relative paths are taken
    /// from the working directory.
    #[serde(default = "default_dir")]
    pub dir: PathBuf,
    /// Whether to reload on file changes.
    #[serde(default = "default_true")]
    pub watch: bool,
}

impl Default for DefinitionsConfig {
    fn default() -> Self {
        DefinitionsConfig {
            dir: default_dir(),
            watch: true,
        }
    }
}

/// `[database]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseConfig {
    /// The store URL. `sqlite://heddle.db?mode=rwc` (the default) creates the
    /// file in the working directory; Postgres URLs arrive with P2.
    #[serde(default = "default_database_url")]
    pub url: String,
    /// Connection pool size.
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        DatabaseConfig {
            url: default_database_url(),
            max_connections: default_max_connections(),
        }
    }
}

fn default_database_url() -> String {
    "sqlite://heddle.db?mode=rwc".to_string()
}

fn default_max_connections() -> u32 {
    5
}

/// `[connections.<name>]`.
#[derive(Debug, Clone, Deserialize)]
pub struct ConnectionConfig {
    /// `postgres`, `sqlite`, `http`, ...
    pub kind: String,
    /// Everything else: plain fields, and secrets written as `{ env = ".." }`
    /// or `{ file = ".." }` references. [`resolve_connections`] reads them.
    #[serde(flatten)]
    pub settings: toml::Table,
}

/// `[expressions]`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpressionsConfig {
    /// Whether expressions may call `env("NAME")`.
    #[serde(default)]
    pub allow_env: bool,
    /// Per-expression time limit; read when evaluation exists.
    #[serde(default)]
    pub timeout: Option<String>,
}

/// `[scheduler]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchedulerConfig {
    /// Upper bound on the kernel loop's idle sleep, in milliseconds.
    #[serde(default = "default_max_sleep_ms")]
    pub max_sleep_ms: u64,
    /// A limit on node runs across all workflows; read from H7c.
    #[serde(default)]
    pub max_concurrent_nodes: Option<u32>,
    /// How long running nodes get to finish when the server stops.
    #[serde(default = "default_shutdown_grace")]
    pub shutdown_grace: String,
    /// How long a cancelled node gets to stop before it is aborted.
    #[serde(default = "default_cancel_grace")]
    pub cancel_grace: String,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        SchedulerConfig {
            max_sleep_ms: default_max_sleep_ms(),
            max_concurrent_nodes: None,
            shutdown_grace: default_shutdown_grace(),
            cancel_grace: default_cancel_grace(),
        }
    }
}

impl SchedulerConfig {
    /// `shutdown_grace` as a duration.
    pub fn shutdown_grace(&self) -> Result<std::time::Duration, String> {
        crate::definitions::values::parse_duration(&self.shutdown_grace.clone().into())
            .map_err(|e| format!("[scheduler] shutdown_grace: {e}"))
    }

    /// `cancel_grace` as a duration.
    pub fn cancel_grace(&self) -> Result<std::time::Duration, String> {
        crate::definitions::values::parse_duration(&self.cancel_grace.clone().into())
            .map_err(|e| format!("[scheduler] cancel_grace: {e}"))
    }
}

fn default_max_sleep_ms() -> u64 {
    500
}

fn default_shutdown_grace() -> String {
    "30s".into()
}

fn default_cancel_grace() -> String {
    "10s".into()
}

/// `[server]`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpConfig {
    /// Accepted; the address comes from `HEDDLE_ADDR` today.
    #[serde(default)]
    pub addr: Option<String>,
    /// Accepted; serving under a sub-path is not built yet.
    #[serde(default)]
    pub base_path: Option<String>,
    /// Host names (optionally `name:port`) the server answers to. A server
    /// bound to a loopback address always answers to `localhost`,
    /// `127.0.0.1` and `[::1]`; on any other address an empty list means no
    /// Host check.
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
}

/// `[outputs]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputsConfig {
    /// The most one node's outputs may take, as JSON: `64KiB`, `1MiB`.
    #[serde(default = "default_output_max")]
    pub max_bytes: String,
}

impl Default for OutputsConfig {
    fn default() -> Self {
        OutputsConfig {
            max_bytes: default_output_max(),
        }
    }
}

impl OutputsConfig {
    /// `max_bytes` in bytes.
    pub fn max_bytes(&self) -> Result<usize, String> {
        crate::definitions::values::parse_size(&self.max_bytes)
            .map(|n| n as usize)
            .map_err(|e| format!("[outputs] max_bytes: {e}"))
    }
}

fn default_output_max() -> String {
    "64KiB".into()
}

/// `[runs]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunsConfig {
    /// The parent of every run directory: `run.dir` is
    /// `<dir>/<workflow>/<run id>`.
    #[serde(default = "default_runs_dir")]
    pub dir: PathBuf,
    /// Run directories older than this are removed; read from L2.
    #[serde(default)]
    pub retain_days: Option<u32>,
}

impl Default for RunsConfig {
    fn default() -> Self {
        RunsConfig {
            dir: default_runs_dir(),
            retain_days: None,
        }
    }
}

fn default_runs_dir() -> PathBuf {
    PathBuf::from("runs")
}

fn default_dir() -> PathBuf {
    PathBuf::from("workflows")
}

fn default_true() -> bool {
    true
}

/// Why the server config could not be loaded.
#[derive(Debug, thiserror::Error)]
pub enum ServerConfigError {
    /// The file exists but could not be read.
    #[error("cannot read {path}: {source}")]
    Read {
        /// The file.
        path: PathBuf,
        /// The I/O error.
        source: std::io::Error,
    },
    /// The file is not valid.
    #[error("invalid {path}: {source}")]
    Parse {
        /// The file.
        path: PathBuf,
        /// The parse error.
        source: toml::de::Error,
    },
}

/// The server config path: `HEDDLE_SERVER_CONFIG`, or `heddle.toml`.
pub fn resolve_path() -> PathBuf {
    std::env::var_os(SERVER_CONFIG_ENV)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(DEFAULT_SERVER_CONFIG))
}

/// Load `path`. A missing file means the defaults.
pub fn load(path: impl AsRef<Path>) -> Result<ServerConfig, ServerConfigError> {
    let path = path.as_ref();
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(ServerConfig::default()),
        Err(source) => {
            return Err(ServerConfigError::Read {
                path: path.to_path_buf(),
                source,
            })
        }
    };
    toml::from_str(&text).map_err(|source| ServerConfigError::Parse {
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_file_is_defaults() {
        let c = load("/nonexistent/heddle.toml").unwrap();
        assert_eq!(c.definitions.dir, PathBuf::from("workflows"));
        assert!(c.definitions.watch);
        assert!(c.pools.is_empty());
        assert_eq!(c.database.url, "sqlite://heddle.db?mode=rwc");
        assert_eq!(c.database.max_connections, 5);
    }

    #[test]
    fn database_section() {
        let c: ServerConfig =
            toml::from_str("[database]\nurl = \"sqlite:///var/lib/heddle/heddle.db\"\n").unwrap();
        assert_eq!(c.database.url, "sqlite:///var/lib/heddle/heddle.db");
        assert_eq!(c.database.max_connections, 5);
        assert!(toml::from_str::<ServerConfig>("[database]\nuri = \"x\"\n").is_err());
    }

    #[test]
    fn reads_the_sections_the_loader_uses_and_accepts_the_rest() {
        let c: ServerConfig = toml::from_str(
            r#"
            [server]
            addr = "127.0.0.1:8420"
            [definitions]
            dir = "flows"
            watch = false
            [pools]
            warehouse = 2
            [variables]
            mart_schema = "mart"
            [connections.warehouse]
            kind = "postgres"
            url = { env = "WAREHOUSE_URL" }
            [expressions]
            allow_env = true
            "#,
        )
        .unwrap();
        assert_eq!(c.definitions.dir, PathBuf::from("flows"));
        assert_eq!(c.pools["warehouse"], 2);
        assert_eq!(c.connections["warehouse"].kind, "postgres");
        assert!(c.expressions.allow_env);
        assert!(c.variables.contains_key("mart_schema"));
    }

    #[test]
    fn unknown_sections_are_rejected() {
        let err = toml::from_str::<ServerConfig>("[pool]\nx = 1\n").unwrap_err();
        assert!(err.to_string().contains("pool"), "{err}");
    }
}

/// Connection kinds Heddle knows.
pub const CONNECTION_KINDS: [&str; 3] = ["postgres", "sqlite", "http"];

/// Fields that hold credentials and must therefore be written as references.
const SECRET_FIELDS: [&str; 6] = [
    "password",
    "token",
    "bearer",
    "secret",
    "api_key",
    "private_key",
];

/// Why a connection could not be resolved.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("connection `{connection}`: {message}")]
pub struct ConnectionError {
    /// The connection name.
    pub connection: String,
    /// What is wrong. Never contains a secret value.
    pub message: String,
}

/// Resolve every `[connections.*]` entry: plain fields are copied, fields
/// written as `{ env = "NAME" }` or `{ file = "/path" }` become secrets
/// (registered with the redactor), and credentials written inline are refused.
pub fn resolve_connections(
    config: &ServerConfig,
) -> Result<BTreeMap<String, std::sync::Arc<heddle_sdk::Connection>>, ConnectionError> {
    config
        .connections
        .iter()
        .map(|(name, c)| {
            resolve_connection(name, c).map(|conn| (name.clone(), std::sync::Arc::new(conn)))
        })
        .collect()
}

fn resolve_connection(
    name: &str,
    c: &ConnectionConfig,
) -> Result<heddle_sdk::Connection, ConnectionError> {
    let err = |message: String| ConnectionError {
        connection: name.to_string(),
        message,
    };
    match c.kind.as_str() {
        k if CONNECTION_KINDS.contains(&k) => {}
        "mysql" => return Err(err("mysql connections are not supported yet".into())),
        other => {
            return Err(err(format!(
                "unknown kind `{other}`; expected one of {}",
                CONNECTION_KINDS.join(", ")
            )))
        }
    }
    let mut conn = heddle_sdk::Connection::new(name, c.kind.as_str());
    for (key, value) in &c.settings {
        match value {
            toml::Value::Table(t) if t.len() == 1 && (t.contains_key("env") || t.contains_key("file") || t.contains_key("keyring")) => {
                let secret = resolve_reference(key, t).map_err(err)?;
                conn = conn.with_secret(key.as_str(), heddle_sdk::Secret::new(secret));
            }
            _ if SECRET_FIELDS.contains(&key.as_str()) => {
                return Err(err(format!(
                    "`{key}` is a credential and must be a reference such as {{ env = \"NAME\" }} or {{ file = \"/run/secrets/x\" }}, not a value"
                )))
            }
            toml::Value::String(s) if key == "url" && url_has_password(s) => {
                return Err(err(
                    "`url` contains a password; write it as { env = \"NAME\" } or { file = \"/path\" }".into(),
                ))
            }
            other => {
                let json = serde_json::to_value(other).map_err(|e| err(format!("`{key}`: {e}")))?;
                conn = conn.with_field(key.as_str(), json);
            }
        }
    }
    let has = |k: &str| conn.text(k).is_some();
    match c.kind.as_str() {
        "postgres" if !has("url") => Err(err("a postgres connection needs `url`".into())),
        "sqlite" if !has("path") && !has("url") => {
            Err(err("a sqlite connection needs `path` or `url`".into()))
        }
        _ => Ok(conn),
    }
}

fn resolve_reference(key: &str, t: &toml::Table) -> Result<String, String> {
    if let Some(var) = t.get("env").and_then(toml::Value::as_str) {
        return std::env::var(var)
            .map_err(|_| format!("`{key}` reads environment variable `{var}`, which is not set"));
    }
    if let Some(path) = t.get("file").and_then(toml::Value::as_str) {
        return std::fs::read_to_string(path)
            .map(|s| s.trim_end_matches(['\n', '\r']).to_string())
            .map_err(|e| format!("`{key}` reads file `{path}`: {e}"));
    }
    if t.contains_key("keyring") {
        return Err(format!(
            "`{key}`: keyring references are not supported yet; use env or file"
        ));
    }
    Err(format!(
        "`{key}`: a reference must be {{ env = \"NAME\" }} or {{ file = \"/path\" }}"
    ))
}

/// `scheme://user:password@host` carries a password.
fn url_has_password(url: &str) -> bool {
    url.split_once("://")
        .and_then(|(_, rest)| rest.split(['/', '?']).next())
        .and_then(|authority| authority.rsplit_once('@'))
        .is_some_and(|(userinfo, _)| userinfo.contains(':'))
}

#[cfg(test)]
mod connection_tests {
    use super::*;

    fn resolve(
        toml_text: &str,
    ) -> Result<BTreeMap<String, std::sync::Arc<heddle_sdk::Connection>>, ConnectionError> {
        resolve_connections(&toml::from_str(toml_text).unwrap())
    }

    #[test]
    fn env_and_file_references_become_masked_secrets() {
        std::env::set_var(
            "HEDDLE_TEST_PG_URL_RESOLVE",
            "postgres://heddle:pw-from-env-1234@db/app",
        );
        let dir = tempfile::tempdir().unwrap();
        let token = dir.path().join("token");
        std::fs::write(&token, "tok-from-file-5678\n").unwrap();
        let conns = resolve(&format!(
            r#"
            [connections.warehouse]
            kind = "postgres"
            url = {{ env = "HEDDLE_TEST_PG_URL_RESOLVE" }}
            host = "db"
            [connections.api]
            kind = "http"
            base_url = "https://api.example.com"
            bearer = {{ file = "{}" }}
            "#,
            token.display()
        ))
        .unwrap();
        let pg = &conns["warehouse"];
        assert_eq!(
            pg.text("url"),
            Some("postgres://heddle:pw-from-env-1234@db/app")
        );
        assert_eq!(pg.str_field("host"), Some("db"));
        assert_eq!(format!("{:?}", pg.secret("url").unwrap()), "***");
        assert_eq!(
            conns["api"].secret("bearer").unwrap().expose(),
            "tok-from-file-5678"
        );
        assert_eq!(
            heddle_sdk::redact::redact(
                "auth tok-from-file-5678 at postgres://heddle:pw-from-env-1234@db/app"
            ),
            "auth *** at ***"
        );
    }

    #[test]
    fn inline_credentials_are_refused() {
        for text in [
            "[connections.c]\nkind = \"http\"\nbearer = \"abc\"\n",
            "[connections.c]\nkind = \"postgres\"\nurl = \"postgres://u:p@h/db\"\n",
            "[connections.c]\nkind = \"postgres\"\npassword = \"x\"\nurl = \"postgres://u@h/db\"\n",
        ] {
            let e = resolve(text).unwrap_err();
            assert!(
                e.message.contains("reference") || e.message.contains("password"),
                "{e}"
            );
            assert!(
                !e.message.contains("abc") && !e.message.contains(":p@"),
                "no secret in the error: {e}"
            );
        }
        assert!(
            resolve("[connections.c]\nkind = \"postgres\"\nurl = \"postgres://u@h/db\"\n").is_ok()
        );
    }

    #[test]
    fn missing_references_and_bad_kinds_are_errors() {
        let e = resolve(
            "[connections.c]\nkind = \"postgres\"\nurl = { env = \"HEDDLE_TEST_SURELY_UNSET\" }\n",
        )
        .unwrap_err();
        assert!(e.message.contains("HEDDLE_TEST_SURELY_UNSET"));
        assert!(resolve("[connections.c]\nkind = \"mysql\"\n")
            .unwrap_err()
            .message
            .contains("not supported"));
        assert!(resolve("[connections.c]\nkind = \"redis\"\n")
            .unwrap_err()
            .message
            .contains("unknown kind"));
        assert!(resolve("[connections.c]\nkind = \"sqlite\"\n")
            .unwrap_err()
            .message
            .contains("path"));
        assert!(
            resolve("[connections.c]\nkind = \"http\"\nbearer = { keyring = \"x/y\" }\n")
                .unwrap_err()
                .message
                .contains("keyring")
        );
    }
}
