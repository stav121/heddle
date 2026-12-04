//! One bad file per rule in `WORKFLOW_SPEC.md` section 9: each must produce
//! exactly the expected rule, at the expected line and node, and (for errors)
//! keep the workflow from loading.

mod common;

use heddle_core::definitions::Severity;

/// A valid two-node workflow that each case breaks in one place.
const BASE: &str = "\
id: wf
schedule: manual
nodes:
  - id: first
    operator: shell
    params:
      command: echo one
  - id: second
    operator: shell
    needs: [first]
    params:
      command: echo two
";

struct Case {
    rule: &'static str,
    severity: Severity,
    line: Option<usize>,
    node: Option<&'static str>,
    text: String,
}

fn err(
    rule: &'static str,
    line: Option<usize>,
    node: Option<&'static str>,
    text: impl Into<String>,
) -> Case {
    Case {
        rule,
        severity: Severity::Error,
        line,
        node,
        text: text.into(),
    }
}

fn warn(
    rule: &'static str,
    line: Option<usize>,
    node: Option<&'static str>,
    text: impl Into<String>,
) -> Case {
    Case {
        rule,
        severity: Severity::Warning,
        line,
        node,
        text: text.into(),
    }
}

/// BASE with `from` replaced by `to` (which must occur).
fn edit(from: &str, to: &str) -> String {
    assert!(BASE.contains(from), "BASE does not contain {from:?}");
    BASE.replacen(from, to, 1)
}

/// BASE with `extra` lines appended to node `second`'s params.
fn second_params(extra: &str) -> String {
    format!("{BASE}{extra}")
}

fn cases() -> Vec<Case> {
    vec![
        // Syntax and structure.
        err("syntax", Some(4), None, "id: wf\nschedule: manual\nnodes: [\n"),
        err("structure", None, None, edit("nodes:\n", "nodes: 3\n").lines().take(3).collect::<Vec<_>>().join("\n")),
        err("unknown-field", Some(2), None, edit("schedule: manual", "shedule: manual")),
        err("unknown-field", Some(6), Some("first"), edit("    operator: shell\n    params:\n      command: echo one", "    operator: shell\n    command: echo one\n    params:\n      command: echo one")),
        // A type error inside a node is reported at the node: `flatten` hides the field.
        err("structure", Some(8), Some("second"), edit("    needs: [first]", "    needs: [first]\n    retries: many")),
        // Ids.
        err("invalid-id", Some(1), None, edit("id: wf", "id: Bad_WF")),
        err("invalid-id", Some(8), Some("sec-ond"), edit("- id: second", "- id: sec-ond")),
        err("duplicate-node", Some(4), Some("first"), edit("- id: second", "- id: first").replace("    needs: [first]\n", "")),
        // Schedule, timezone, durations, enums.
        err("schedule", Some(2), None, edit("schedule: manual", "schedule: \"0 0 *\"")),
        err("schedule", Some(2), None, edit("schedule: manual", "schedule: {every: 7h}")),
        err("timezone", Some(3), None, edit("schedule: manual", "schedule: manual\ntimezone: Mars/Base")),
        err("duration", Some(3), None, edit("schedule: manual", "schedule: manual\ntimeout: 5 minutes")),
        err("duration", Some(11), Some("second"), edit("    needs: [first]", "    needs: [first]\n    timeout: soon")),
        err("invalid-value", Some(3), None, edit("schedule: manual", "schedule: manual\noverlap: sometimes")),
        err("invalid-value", Some(11), Some("second"), edit("    needs: [first]", "    needs: [first]\n    trigger_rule: most_success")),
        err("max-active-runs", Some(3), None, edit("schedule: manual", "schedule: manual\nmax_active_runs: 0")),
        // Graph.
        err("unknown-node", Some(10), Some("second"), edit("needs: [first]", "needs: [frist]")),
        err("cycle", Some(4), Some("first"), edit("    operator: shell\n    params:\n      command: echo one", "    operator: shell\n    needs: [second]\n    params:\n      command: echo one")),
        err("cycle", Some(10), Some("second"), edit("needs: [first]", "needs: [first, second]")),
        // Operators and params.
        err("unknown-operator", Some(9), Some("second"), edit("    operator: shell\n    needs", "    operator: shel\n    needs")),
        err("params-schema", Some(11), Some("second"), edit("      command: echo two", "      cmd: echo two")),
        err("params-schema", Some(11), Some("second"), edit("      command: echo two", "      command: 42")),
        err("params-build", Some(11), Some("second"), edit("      command: echo two", "      command: \"\"")),
        // Connections, pools, variables.
        err("unknown-connection", Some(11), Some("second"), edit("    needs: [first]", "    needs: [first]\n    conn: nowhere")),
        err("unknown-connection", Some(11), Some("second"), edit("    needs: [first]", "    needs: [first]\n    conn: {source: warehouse, target: nowhere}")),
        err("unknown-pool", Some(11), Some("second"), edit("    needs: [first]", "    needs: [first]\n    pool: lake")),
        err("missing-connection", Some(8), Some("second"), edit("    operator: shell\n    needs: [first]\n    params:\n      command: echo two", "    operator: sql.execute\n    needs: [first]\n    params:\n      sql: select 1")),
        err("connection-slot", Some(11), Some("second"), edit("    needs: [first]", "    needs: [first]\n    conn: warehouse")),
        err("connection-slot", Some(11), Some("second"), edit("    operator: shell\n    needs: [first]\n    params:\n      command: echo two", "    operator: sql.execute\n    needs: [first]\n    conn: {target: warehouse}\n    params:\n      sql: select 1")),
        err("connection-kind", Some(11), Some("second"), edit("    operator: shell\n    needs: [first]\n    params:\n      command: echo two", "    operator: sql.execute\n    needs: [first]\n    conn: shop_api\n    params:\n      sql: select 1")),
        // A pool inherited from `defaults` is reported at each node that uses it.
        err("unknown-pool", Some(6), Some("first"), edit("schedule: manual", "schedule: manual\ndefaults:\n  pool: lake")),
        // Expressions.
        err("expression-parse", Some(11), Some("second"), edit("echo two", "\"echo ${ run.date + }\"")),
        err("expression-parse", Some(11), Some("second"), edit("echo two", "\"echo ${ run.date\"")),
        err("unknown-reference", Some(11), Some("second"), edit("echo two", "\"echo ${ run.datee }\"")),
        err("unknown-reference", Some(11), Some("second"), edit("echo two", "\"echo ${ params.missing }\"")),
        err("unknown-reference", Some(11), Some("second"), edit("echo two", "\"echo ${ vars.missing }\"")),
        err("unknown-reference", Some(11), Some("second"), edit("echo two", "\"echo ${ conns.warehouse.password }\"")),
        err("unknown-reference", Some(11), Some("second"), edit("echo two", "\"echo ${ nodes.first }\"")),
        err("unknown-reference", Some(11), Some("second"), edit("echo two", "\"echo ${ env(\\\"HOME\\\") }\"")),
        err("unknown-reference", Some(3), None, edit("schedule: manual", "schedule: manual\nparams:\n  out: \"${ nodes.first.x }\"")),
        err("unknown-reference", Some(11), Some("second"), edit("    needs: [first]", "    needs: [first]\n    when: \"${ run.nope }\"")),
        err("not-ancestor", Some(6), Some("first"), edit("echo one", "\"echo ${ nodes.second.x }\"")),
        // SQL.
        err("sql-interpolation", Some(11), Some("second"), edit("    operator: shell\n    needs: [first]\n    params:\n      command: echo two", "    operator: sql.execute\n    needs: [first]\n    params:\n      sql: \"delete from t where d = '${ run.date }'\"")),
        err("sql-unbound", Some(11), Some("second"), edit("    operator: shell\n    needs: [first]\n    params:\n      command: echo two", "    operator: sql.execute\n    needs: [first]\n    params:\n      sql: delete from t where d = :day")),
        err("sql-syntax", Some(11), Some("second"), edit("    operator: shell\n    needs: [first]\n    params:\n      command: echo two", "    operator: sql.execute\n    needs: [first]\n    params:\n      sql: \"select 'open\"")),
        // Branches.
        err("branch-no-dependents", Some(11), Some("second"), edit("    operator: shell\n    needs: [first]\n    params:\n      command: echo two", "    operator: branch\n    needs: [first]\n    params:\n      select: first")),
        err("branch-select", Some(6), Some("first"), edit("    operator: shell\n    params:\n      command: echo one", "    operator: branch\n    params:\n      select: [second, third]")),
        // Warnings.
        warn("no-schedule", Some(1), None, edit("schedule: manual\n", "")),
        warn("schedule-past", Some(2), None, edit("schedule: manual", "schedule: {once: \"2020-01-01T00:00:00\"}")),
        warn("max-active-runs", Some(3), None, edit("schedule: manual", "schedule: manual\nmax_active_runs: 3")),
        warn("retries-without-timeout", Some(11), Some("second"), edit("    needs: [first]", "    needs: [first]\n    retries: 2")),
        warn("sql-unused-bind", Some(12), Some("second"), edit("    operator: shell\n    needs: [first]\n    params:\n      command: echo two", "    operator: sql.execute\n    needs: [first]\n    conn: warehouse\n    params:\n      sql: select 1\n      bind: {day: x}")),
    ]
    .into_iter()
    .chain(second_params_cases())
    .collect()
}

fn second_params_cases() -> Vec<Case> {
    // Kept separate so the helper is exercised: an extra param on `second`.
    vec![err(
        "params-schema",
        Some(11),
        Some("second"),
        second_params("      shell: zsh\n"),
    )]
}

#[test]
fn the_base_file_is_valid() {
    let r = common::load("wf.yaml", BASE);
    assert!(r.diagnostics.is_empty(), "{:#?}", r.diagnostics);
    assert!(r.workflow.is_some());
}

#[test]
fn every_rule_reports_where_and_what() {
    let mut failures = Vec::new();
    for (i, case) in cases().iter().enumerate() {
        let r = common::load("wf.yaml", &case.text);
        let hit = r
            .diagnostics
            .iter()
            .find(|d| d.rule == case.rule && d.severity == case.severity);
        let Some(d) = hit else {
            failures.push(format!(
                "case {i} ({}): not reported; got {:?}\n{}",
                case.rule,
                r.diagnostics
                    .iter()
                    .map(|d| (d.rule, d.message.as_str()))
                    .collect::<Vec<_>>(),
                case.text
            ));
            continue;
        };
        if d.line != case.line || d.node.as_deref() != case.node {
            failures.push(format!(
                "case {i} ({}): at line {:?} node {:?}, expected line {:?} node {:?}: {}",
                case.rule, d.line, d.node, case.line, case.node, d.message
            ));
        }
        let has_error = r.diagnostics.iter().any(|d| d.severity == Severity::Error);
        match case.severity {
            Severity::Error if r.workflow.is_some() => failures.push(format!(
                "case {i} ({}): workflow loaded despite the error",
                case.rule
            )),
            Severity::Warning if has_error || r.workflow.is_none() => failures.push(format!(
                "case {i} ({}): a warning case must still load; got {:?}",
                case.rule,
                common::errors(&r)
            )),
            _ => {}
        }
        if d.message.trim().is_empty() {
            failures.push(format!("case {i} ({}): empty message", case.rule));
        }
    }
    assert!(
        failures.is_empty(),
        "{} failing cases:\n\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

#[test]
fn diagnostics_render_as_file_line_node() {
    let r = common::load("flows/wf.yaml", &edit("needs: [first]", "needs: [frist]"));
    let d = &common::errors(&r)[0];
    assert_eq!(
        d.to_string(),
        "flows/wf.yaml:10: node second: error[unknown-node]: needs unknown node `frist`"
    );
    assert_eq!(d.workflow.as_deref(), Some("wf"));
}

#[test]
fn toml_errors_have_lines_too() {
    let text = "id = \"wf\"\nschedule = \"manual\"\n\n[[nodes]]\nid = \"a\"\noperator = \"shel\"\n";
    let r = common::load("wf.toml", text);
    let d = &common::errors(&r)[0];
    assert_eq!(
        (d.rule, d.line, d.node.as_deref()),
        ("unknown-operator", Some(6), Some("a"))
    );
}

#[test]
fn expressions_whose_type_is_unknown_skip_the_schema() {
    // `args` is a list of strings; an expression there is only checked once
    // evaluated, so it must not be a schema error now.
    let text = edit(
        "      command: echo two",
        "      command: echo\n      args: \"${ params.list }\"",
    )
    .replace(
        "schedule: manual",
        "schedule: manual\nparams:\n  list: [a, b]",
    );
    let r = common::load("wf.yaml", &text);
    assert!(r.diagnostics.is_empty(), "{:#?}", r.diagnostics);
}
