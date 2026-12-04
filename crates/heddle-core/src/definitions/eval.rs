//! Evaluating `${ ... }` expressions when a node run starts
//! (`WORKFLOW_SPEC.md` section 4).
//!
//! A string that is exactly one expression takes the expression's type
//! (`"${ params.batch }"` stays an integer); a string with expressions
//! embedded in it is interpolated as text. Objects and arrays are evaluated
//! member by member; other JSON values are returned as they are.
//!
//! Rhai is the only expression language (ADR-011). Its engine has no file,
//! network or process access; each evaluation is bounded by an operation
//! count, a value size and a wall-clock limit.

use std::time::{Duration, Instant};

use rhai::{Dynamic, Engine, EvalAltResult, Scope};
use serde_json::{Map, Value};

use super::expr::find_expressions;

/// The largest string, array or map an expression may build.
const MAX_VALUE_BYTES: usize = 1024 * 1024;

/// Operations one expression may perform before it is stopped.
const MAX_OPERATIONS: u64 = 1_000_000;

/// The names an expression can read. Each is a JSON object (`Value::Null`
/// leaves the name undefined).
#[derive(Debug, Clone, Default)]
pub struct Names {
    /// `run.*`: id, date, logical_date, workflow, manual, dir.
    pub run: Value,
    /// `node.*`: id, attempt.
    pub node: Value,
    /// `params.*`: workflow params merged with trigger-time overrides.
    pub params: Value,
    /// `vars.*`: `[variables]` from the server config.
    pub vars: Value,
    /// `nodes.<id>.<key>`: outputs of finished upstream nodes.
    pub nodes: Value,
    /// `conns.<name>.<field>`: non-secret connection fields.
    pub conns: Value,
}

/// Limits and switches for one evaluation.
#[derive(Debug, Clone)]
pub struct Limits {
    /// Wall-clock limit per expression.
    pub timeout: Duration,
    /// Whether `env("NAME")` may read the process environment.
    pub allow_env: bool,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            timeout: Duration::from_secs(5),
            allow_env: false,
        }
    }
}

/// Evaluate every expression in `value`.
pub fn eval_value(value: &Value, names: &Names, limits: &Limits) -> Result<Value, String> {
    let host = Host::new(names, limits)?;
    host.value(value)
}

/// Evaluate `expr` (with or without `${ }`) as a condition. Anything but a
/// boolean is an error, so a typo cannot quietly skip a node.
pub fn eval_bool(expr: &str, names: &Names, limits: &Limits) -> Result<bool, String> {
    let host = Host::new(names, limits)?;
    let trimmed = expr.trim();
    let body = match find_expressions(trimmed)?.as_slice() {
        [one] if is_whole(trimmed, one) => *one,
        [] => trimmed,
        _ => return Err(format!("`{trimmed}` must be a single expression")),
    };
    match host.eval(body)? {
        Value::Bool(b) => Ok(b),
        other => Err(format!(
            "`{}` must be true or false, not {other}",
            body.trim()
        )),
    }
}

/// Whether `body` (a slice of `text`) is the whole of `text`, `${` and `}`
/// included.
fn is_whole(text: &str, body: &str) -> bool {
    let start = body.as_ptr() as usize - text.as_ptr() as usize;
    start == 2 && start + body.len() + 1 == text.len()
}

struct Host {
    engine: Engine,
    scope: Scope<'static>,
}

impl Host {
    fn new(names: &Names, limits: &Limits) -> Result<Self, String> {
        let mut engine = Engine::new();
        engine.set_max_operations(MAX_OPERATIONS);
        engine.set_max_string_size(MAX_VALUE_BYTES);
        engine.set_max_array_size(MAX_VALUE_BYTES / 8);
        engine.set_max_map_size(MAX_VALUE_BYTES / 8);
        // `nodes.fetch.fiel` must fail, not quietly read as nothing.
        engine.set_fail_on_invalid_map_property(true);
        let deadline = Instant::now() + limits.timeout;
        let timeout = limits.timeout;
        engine.on_progress(move |_| {
            (Instant::now() > deadline).then(|| {
                Dynamic::from(format!(
                    "expression stopped after {}s",
                    timeout.as_secs_f64()
                ))
            })
        });
        let allow_env = limits.allow_env;
        engine.register_fn(
            "env",
            move |name: &str| -> Result<String, Box<EvalAltResult>> {
                if !allow_env {
                    return Err(
                        "env() is turned off; set [expressions] allow_env = true in heddle.toml"
                            .into(),
                    );
                }
                std::env::var(name)
                    .map_err(|_| format!("environment variable {name} is not set").into())
            },
        );

        let mut scope = Scope::new();
        for (name, value) in [
            ("run", &names.run),
            ("node", &names.node),
            ("params", &names.params),
            ("vars", &names.vars),
            ("nodes", &names.nodes),
            ("conns", &names.conns),
        ] {
            if !value.is_null() {
                let d = rhai::serde::to_dynamic(value)
                    .map_err(|e| format!("cannot pass `{name}` to an expression: {e}"))?;
                scope.push_constant(name, d);
            }
        }
        Ok(Host { engine, scope })
    }

    fn value(&self, value: &Value) -> Result<Value, String> {
        match value {
            Value::String(s) => self.string(s),
            Value::Array(items) => items.iter().map(|v| self.value(v)).collect(),
            Value::Object(map) => {
                let mut out = Map::new();
                for (k, v) in map {
                    out.insert(k.clone(), self.value(v)?);
                }
                Ok(Value::Object(out))
            }
            other => Ok(other.clone()),
        }
    }

    fn string(&self, text: &str) -> Result<Value, String> {
        let bodies = find_expressions(text)?;
        match bodies.as_slice() {
            [] => Ok(Value::String(text.to_string())),
            [one] if is_whole(text, one) => self.eval(one),
            _ => {
                let mut out = String::with_capacity(text.len());
                let mut rest = 0;
                for body in bodies {
                    let start = body.as_ptr() as usize - text.as_ptr() as usize;
                    out.push_str(&text[rest..start - 2]);
                    match self.eval(body)? {
                        Value::String(s) => out.push_str(&s),
                        Value::Null => {}
                        other => out.push_str(&other.to_string()),
                    }
                    rest = start + body.len() + 1;
                }
                out.push_str(&text[rest..]);
                if out.len() > MAX_VALUE_BYTES {
                    return Err(format!(
                        "the interpolated value is over {MAX_VALUE_BYTES} bytes"
                    ));
                }
                Ok(Value::String(out))
            }
        }
    }

    fn eval(&self, body: &str) -> Result<Value, String> {
        let mut scope = self.scope.clone();
        let result = self
            .engine
            .eval_expression_with_scope::<Dynamic>(&mut scope, body)
            .map_err(|e| format!("`{}`: {}", body.trim(), describe(&e)))?;
        if result.is_unit() {
            return Ok(Value::Null);
        }
        rhai::serde::from_dynamic(&result)
            .map_err(|e| format!("`{}` gave a value that is not JSON: {e}", body.trim()))
    }
}

/// Rhai's message, without the position suffix that means nothing to a
/// workflow author (the expression is quoted instead).
fn describe(e: &EvalAltResult) -> String {
    match e {
        EvalAltResult::ErrorTerminated(token, _) => token.to_string(),
        EvalAltResult::ErrorRuntime(value, _) => value.to_string(),
        EvalAltResult::ErrorVariableNotFound(name, _) => format!("`{name}` is not defined"),
        EvalAltResult::ErrorPropertyNotFound(name, _) => format!("`{name}` is not defined"),
        other => {
            let text = other.to_string();
            match text.rfind(" (line ") {
                Some(i) => text[..i].to_string(),
                None => text,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn names() -> Names {
        Names {
            run: json!({"date": "2026-12-03", "id": "r1", "manual": false, "dir": "/tmp/r1"}),
            node: json!({"id": "load", "attempt": 2}),
            params: json!({"batch": 500, "full": true, "label": "x"}),
            vars: json!({"schema": "mart"}),
            nodes: json!({"fetch": {"file": "/tmp/r1/a.csv", "rows": 7}}),
            conns: json!({"warehouse": {"host": "db"}}),
        }
    }

    fn eval(v: Value) -> Result<Value, String> {
        eval_value(&v, &names(), &Limits::default())
    }

    #[test]
    fn a_whole_expression_keeps_its_type() {
        assert_eq!(eval(json!("${ params.batch }")).unwrap(), json!(500));
        assert_eq!(eval(json!("${params.full}")).unwrap(), json!(true));
        assert_eq!(eval(json!("${ nodes.fetch.rows * 2 }")).unwrap(), json!(14));
        assert_eq!(eval(json!("${ run.date }")).unwrap(), json!("2026-12-03"));
    }

    #[test]
    fn embedded_expressions_are_interpolated_as_text() {
        assert_eq!(
            eval(json!("${ run.dir }/out-${ node.attempt }.csv")).unwrap(),
            json!("/tmp/r1/out-2.csv")
        );
        assert_eq!(
            eval(json!("${ vars.schema }.daily (${ params.full })")).unwrap(),
            json!("mart.daily (true)")
        );
    }

    #[test]
    fn objects_and_arrays_are_walked() {
        let out = eval(json!({
            "bind": {"day": "${ run.date }", "n": 1},
            "list": ["${ conns.warehouse.host }", "plain"],
        }))
        .unwrap();
        assert_eq!(
            out,
            json!({"bind": {"day": "2026-12-03", "n": 1}, "list": ["db", "plain"]})
        );
    }

    #[test]
    fn unknown_names_are_errors() {
        let err = eval(json!("${ nodes.fetch.missing }")).unwrap_err();
        assert!(err.contains("missing"), "{err}");
        let err = eval(json!("${ nope }")).unwrap_err();
        assert_eq!(err, "`nope`: `nope` is not defined");
    }

    #[test]
    fn conditions_must_be_booleans() {
        let n = names();
        let l = Limits::default();
        assert!(eval_bool("${ params.full }", &n, &l).unwrap());
        assert!(!eval_bool("params.batch > 1000", &n, &l).unwrap());
        assert!(eval_bool("${ params.batch }", &n, &l)
            .unwrap_err()
            .contains("must be true or false"));
    }

    #[test]
    fn env_is_off_unless_allowed() {
        let err = eval(json!("${ env(\"HOME\") }")).unwrap_err();
        assert!(err.contains("allow_env"), "{err}");
        let on = Limits {
            allow_env: true,
            ..Limits::default()
        };
        let v = eval_value(&json!("${ env(\"HOME\") }"), &names(), &on).unwrap();
        assert!(v.is_string());
    }

    #[test]
    fn runaway_expressions_are_stopped() {
        let err = eval(json!("${ { let x = 0; loop { x += 1; } } }")).unwrap_err();
        assert!(!err.is_empty());
        let err = eval(json!("${ \"x\".pad(2_000_000, \"y\") }")).unwrap_err();
        assert!(!err.is_empty());
    }
}
