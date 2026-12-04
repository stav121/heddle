use heddle_sdk::{operator, NodeRun, OperatorError, Outcome};

#[derive(Clone, serde::Deserialize, schemars::JsonSchema)]
struct Params {
    n: u32,
}

/// Context and params by value.
#[operator(kind = "ui.by_value")]
async fn by_value(ctx: &NodeRun, p: Params) -> Result<(), OperatorError> {
    ctx.log.info(p.n);
    Ok(())
}

/// Params by reference, first, and an Outcome.
#[operator(kind = "ui.by_ref")]
async fn by_ref(p: &Params, _ctx: &heddle_sdk::NodeRun) -> Result<Outcome, OperatorError> {
    Ok(Outcome::Skipped { reason: format!("n = {}", p.n) })
}

/// Params only, branch shape.
#[operator(kind = "ui.branch", shape = "branch")]
async fn choose(p: Params) -> Result<Outcome, OperatorError> {
    Ok(Outcome::Branch { select: vec![p.n.to_string()] })
}

fn main() {
    let registry = heddle_sdk::Registry::from_inventory().unwrap();
    for kind in ["ui.by_value", "ui.by_ref", "ui.branch"] {
        assert!(registry.contains(kind), "{kind} registered");
    }
    let branch = registry.list().find(|i| i.kind == "ui.branch").unwrap();
    assert_eq!(branch.shape, heddle_sdk::NodeShape::Branch);
    assert_eq!(branch.summary, "Params only, branch shape.");
}
