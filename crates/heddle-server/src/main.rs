//! The `heddle` binary. In later milestones this starts the axum HTTP API, the
//! scheduler, and serves the embedded UI. For now it is a CLI skeleton that
//! reports its version so the workspace produces a runnable artifact.

fn main() {
    let version = env!("CARGO_PKG_VERSION");

    match std::env::args().nth(1).as_deref() {
        Some("--version" | "-V") => println!("heddle {version}"),
        Some("run") => {
            println!("heddle {version}: server not implemented yet (scaffold).");
        }
        _ => {
            println!("heddle {version}");
            println!("usage: heddle [--version | -V] [run]");
        }
    }
}
