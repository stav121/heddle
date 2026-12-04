//! The example's graph, as `serve()` compiles it.

use example_code_first::daily_orders;
use heddle::model::{EdgeKind, NodeWork};

#[test]
fn the_dependencies_are_inferred() {
    let config = concat!(env!("CARGO_MANIFEST_DIR"), "/heddle.toml");
    let r = heddle::compile_workflow(daily_orders, config).unwrap();
    assert!(r.diagnostics.is_empty(), "{:#?}", r.diagnostics);
    let def = r.workflow.unwrap().def;

    let needs = |id: &str| def.node(id).unwrap().needs.clone();
    assert!(needs("export_orders").is_empty());
    assert!(needs("schema").is_empty());
    assert_eq!(needs("load_raw"), ["export_orders", "schema"]);
    assert_eq!(needs("build_daily"), ["load_raw"]);
    assert_eq!(needs("report"), ["build_daily"]);

    let by_type: Vec<(&str, &str, &str)> = def
        .edges
        .iter()
        .filter(|e| e.kind == EdgeKind::Value)
        .map(|e| {
            (
                e.from.as_str(),
                e.to.as_str(),
                e.type_name.as_deref().unwrap(),
            )
        })
        .collect();
    assert_eq!(by_type, [("build_daily", "report", "Built")]);

    assert!(matches!(
        &def.node("load_raw").unwrap().work,
        NodeWork::Operator { kind, .. } if kind == "sql.load"
    ));
    assert_eq!(def.node("build_daily").unwrap().retry.retries, 2);
}
