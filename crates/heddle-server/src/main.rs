//! The `heddle` binary: a small CLI that starts the HTTP API (and, in an
//! embedded build, serves the dashboard). The scheduler and store are wired in
//! in later milestones.

mod http;

fn main() {
    let version = env!("CARGO_PKG_VERSION");

    match std::env::args().nth(1).as_deref() {
        Some("--version" | "-V") => println!("heddle {version}"),
        Some("run") => run(),
        None => {
            println!("heddle {version}");
            println!("usage: heddle [--version | -V] [run]");
        }
        Some(other) => {
            eprintln!("heddle: unknown command '{other}'");
            eprintln!("usage: heddle [--version | -V] [run]");
            std::process::exit(2);
        }
    }
}

/// Start the server on a Tokio runtime and block until shutdown.
fn run() {
    init_tracing();

    let runtime = tokio::runtime::Runtime::new().expect("failed to build the Tokio runtime");
    if let Err(e) = runtime.block_on(http::serve()) {
        tracing::error!("fatal: {e}");
        std::process::exit(1);
    }
}

/// Set up structured logging. Level is controlled by `RUST_LOG`, defaulting to
/// `info` for Heddle and warnings elsewhere.
fn init_tracing() {
    use tracing_subscriber::{EnvFilter, FmtSubscriber};

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("heddle_server=info,tower_http=info,warn"));

    FmtSubscriber::builder().with_env_filter(filter).init();
}
