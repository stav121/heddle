use heddle_sdk::{operator, OperatorError};

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct NotClone {
    n: u32,
}

#[operator(kind = "ui.noclone")]
async fn not_clone(p: NotClone) -> Result<(), OperatorError> {
    let _ = p.n;
    Ok(())
}

fn main() {}
