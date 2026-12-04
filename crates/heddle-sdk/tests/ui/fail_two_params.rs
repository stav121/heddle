#![allow(unused_imports)]
use heddle_sdk::{operator, NodeRun, OperatorError, Outcome};

#[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
struct Params {
    n: u32,
}

#[operator(kind = "ui.two")]
async fn two(a: Params, b: Params) -> Result<(), OperatorError> {
    let _ = (a, b);
    Ok(())
}

fn main() {}
