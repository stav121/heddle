#![allow(unused_imports)]
use heddle_sdk::{operator, NodeRun, OperatorError, Outcome};

#[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
struct Params {
    n: u32,
}

#[operator(kind = "ui.none")]
async fn none(ctx: &NodeRun) -> Result<(), OperatorError> {
    let _ = ctx;
    Ok(())
}

fn main() {}
