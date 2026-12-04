//! A Heddle program with its own operator.
//!
//! `example.word_count` is defined below with `#[heddle::operator]`, and
//! `workflows/count_readme.yaml` calls it by name next to the built-in `shell`
//! operator. From `examples/custom-operator`:
//!
//! ```sh
//! cargo run -p example-custom-operator -- operators   # lists shell and example.word_count
//! cargo run -p example-custom-operator -- validate    # checks the workflow file
//! cargo run -p example-custom-operator -- run         # serves on 127.0.0.1:8420
//! curl -X POST -H 'X-Heddle-Request: 1' localhost:8420/api/workflows/count_readme/trigger
//! ```

use heddle::{NodeRun, OperatorError, Outcome};

/// Parameters for [`word_count`].
#[derive(Debug, Clone, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct WordCountParams {
    /// File to read, relative to the working directory.
    path: String,
    /// Warn (without failing) when the file has fewer words than this.
    #[serde(default)]
    min_words: Option<u64>,
}

/// Counts the words in a text file and publishes the count as `words`.
#[heddle::operator(kind = "example.word_count")]
async fn word_count(ctx: &NodeRun, p: WordCountParams) -> Result<Outcome, OperatorError> {
    let text = tokio::fs::read_to_string(&p.path)
        .await
        .map_err(|e| OperatorError::permanent(format!("cannot read {}: {e}", p.path)))?;
    let words = text.split_whitespace().count() as u64;
    ctx.log.info(format!("{} has {words} words", p.path));
    ctx.outputs.set("words", words)?;

    match p.min_words {
        Some(min) if words < min => Ok(Outcome::Warned {
            message: format!("{} has {words} words, fewer than {min}", p.path),
        }),
        _ => Ok(Outcome::Success),
    }
}

#[heddle::main]
async fn main() -> heddle::Result<()> {
    heddle::serve().run().await
}

#[cfg(test)]
mod tests {
    use heddle::testing;
    use heddle::Outcome;
    use serde_json::json;

    #[tokio::test]
    async fn counts_words_in_the_readme() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../README.md");
        let out = testing::run_kind("example.word_count", json!({ "path": path }))
            .await
            .unwrap();
        assert_eq!(out.result, Ok(Outcome::Success));
        assert!(out.outputs["words"].as_u64().unwrap() > 50);
    }

    #[tokio::test]
    async fn warns_below_the_minimum() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/workflows/count_readme.yaml");
        let out = testing::run_kind(
            "example.word_count",
            json!({ "path": path, "min_words": 1_000_000 }),
        )
        .await
        .unwrap();
        assert!(matches!(out.result, Ok(Outcome::Warned { .. })));
    }

    #[tokio::test]
    async fn missing_file_is_permanent() {
        let out = testing::run_kind("example.word_count", json!({ "path": "/nonexistent" }))
            .await
            .unwrap();
        assert!(matches!(
            out.result,
            Err(heddle::OperatorError::Permanent(_))
        ));
    }
}
