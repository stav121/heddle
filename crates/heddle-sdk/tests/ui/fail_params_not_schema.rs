use heddle_sdk::{operator, OperatorError};

#[derive(Clone, serde::Deserialize)]
struct NoSchema {
    n: u32,
}

#[operator(kind = "ui.noschema")]
async fn no_schema(p: NoSchema) -> Result<(), OperatorError> {
    let _ = p.n;
    Ok(())
}

fn main() {}
