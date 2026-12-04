//! An `Operator` type written against the facade alone, as `docs/operators.md`
//! section 6 shows it.

use heddle::{Connections, NodeRun, Operator, OperatorError, OperatorSpec, Outcome};

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct EchoParams {
    /// Text to publish.
    text: String,
}

struct Echo {
    text: String,
}

#[heddle::async_trait]
impl Operator for Echo {
    type Params = EchoParams;

    fn spec() -> OperatorSpec {
        OperatorSpec::action("facade.echo", "Publish a text")
    }

    fn build(p: EchoParams, _: &Connections) -> Result<Self, OperatorError> {
        if p.text.is_empty() {
            return Err(OperatorError::config("text must not be empty"));
        }
        Ok(Echo { text: p.text })
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        ctx.outputs.set("text", &self.text)?;
        Ok(Outcome::Success)
    }
}

heddle::register!(Echo);

#[tokio::test]
async fn registered_type_runs_through_the_facade() {
    let registry = heddle::Registry::from_inventory().unwrap();
    let info = registry.list().find(|i| i.kind == "facade.echo").unwrap();
    assert_eq!(info.crate_name, "heddle");
    assert_eq!(
        info.params_schema["properties"]["text"]["description"],
        "Text to publish."
    );

    let out = heddle::testing::run::<Echo>(serde_json::json!({ "text": "hi" }))
        .await
        .unwrap();
    assert_eq!(out.result, Ok(Outcome::Success));
    assert_eq!(out.outputs["text"], "hi");
}

#[tokio::test]
async fn build_errors_come_back_as_err() {
    let err = heddle::testing::run::<Echo>(serde_json::json!({ "text": "" }))
        .await
        .unwrap_err();
    assert_eq!(err, OperatorError::config("text must not be empty"));
}
