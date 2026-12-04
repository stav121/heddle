#![allow(unused_imports)]
use heddle_sdk::{operator, NodeRun, OperatorError, Outcome};

#[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
struct Params {
    n: u32,
}

#[operator(kind = "ui.err")]
async fn wrong(p: Params) -> Result<(), String> {
    let _ = p;
    Ok(())
}

fn main() {}
