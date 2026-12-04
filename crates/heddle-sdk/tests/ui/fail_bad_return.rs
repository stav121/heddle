#![allow(unused_imports)]
use heddle_sdk::{operator, NodeRun, OperatorError, Outcome};

#[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
struct Params {
    n: u32,
}

#[operator(kind = "ui.ret")]
async fn ret(p: Params) -> u32 {
    p.n
}

fn main() {}
