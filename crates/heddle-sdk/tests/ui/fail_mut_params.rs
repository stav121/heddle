#![allow(unused_imports)]
use heddle_sdk::{operator, NodeRun, OperatorError, Outcome};

#[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
struct Params {
    n: u32,
}

#[operator(kind = "ui.mut")]
async fn mutate(p: &mut Params) -> Result<(), OperatorError> {
    p.n += 1;
    Ok(())
}

fn main() {}
