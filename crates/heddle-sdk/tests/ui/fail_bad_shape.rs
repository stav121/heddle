#![allow(unused_imports)]
use heddle_sdk::{operator, NodeRun, OperatorError, Outcome};

#[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
struct Params {
    n: u32,
}

#[operator(kind = "ui.shape", shape = "source")]
async fn shape(p: Params) -> Result<(), OperatorError> {
    let _ = p;
    Ok(())
}

fn main() {}
