//! The `branch` operator: choose which of the nodes that need it run.

use async_trait::async_trait;
use heddle_sdk::{Connections, NodeRun, Operator, OperatorError, OperatorSpec, Outcome};
use serde::Deserialize;

pub(crate) const KIND: &str = "branch";

/// One node id or a list of them.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum Selection {
    /// A single node id.
    One(String),
    /// Several node ids; an empty list skips every dependent node.
    Many(Vec<String>),
}

/// Parameters for the `branch` operator.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BranchParams {
    /// The nodes to run, chosen from the nodes that list this branch in
    /// `needs`. Usually an expression, evaluated before the node runs.
    pub select: Selection,
}

/// Selects the dependent nodes that run; the others are skipped. The choice is
/// published as the output `selected`.
#[derive(Debug)]
pub struct Branch {
    select: Vec<String>,
}

#[async_trait]
impl Operator for Branch {
    type Params = BranchParams;

    fn spec() -> OperatorSpec {
        OperatorSpec::branch(KIND, "Choose which of the nodes that need this one run")
    }

    fn build(p: BranchParams, _: &Connections) -> Result<Self, OperatorError> {
        let select = match p.select {
            Selection::One(id) => vec![id],
            Selection::Many(ids) => ids,
        };
        if let Some(bad) = select.iter().find(|id| id.trim().is_empty()) {
            return Err(OperatorError::config(format!(
                "select contains an empty node id `{bad}`"
            )));
        }
        Ok(Branch { select })
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        ctx.outputs.set("selected", &self.select)?;
        Ok(Outcome::Branch {
            select: self.select.clone(),
        })
    }
}

heddle_sdk::register!(Branch);

#[cfg(test)]
mod tests {
    use heddle_sdk::testing;
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn one_or_many() {
        let out = testing::run::<Branch>(json!({ "select": "load" }))
            .await
            .unwrap();
        assert_eq!(
            out.result,
            Ok(Outcome::Branch {
                select: vec!["load".into()]
            })
        );
        assert_eq!(out.outputs["selected"], json!(["load"]));
        let out = testing::run::<Branch>(json!({ "select": [] }))
            .await
            .unwrap();
        assert_eq!(out.result, Ok(Outcome::Branch { select: vec![] }));
    }

    #[tokio::test]
    async fn bad_selections_are_config_errors() {
        for p in [json!({}), json!({ "select": 3 }), json!({ "select": [""] })] {
            let err = testing::run::<Branch>(p.clone()).await.unwrap_err();
            assert!(matches!(err, OperatorError::Config(_)), "{p}: {err:?}");
        }
    }
}
