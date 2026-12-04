//! Reading a workflow file into one value tree, whatever its format, and
//! finding the line a node or key is on.
//!
//! YAML and TOML are both converted to `serde_json::Value`, so the rest of the
//! loader sees one shape and identical content compiles to identical models.
//! Lines for semantic errors come from a text search rather than parser spans:
//! a node is found by its `id` line, a key by its name within that node. That
//! is exact for files written as `WORKFLOW_SPEC.md` shows them, and falls back
//! to the node's line (or no line) for unusual layouts.

use serde_json::{Map, Number, Value};

/// A workflow file's format, from its extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// `.yaml` or `.yml`.
    Yaml,
    /// `.toml`.
    Toml,
}

impl Format {
    /// The format for a file name, if it is a workflow file.
    pub fn of(path: &std::path::Path) -> Option<Format> {
        match path.extension()?.to_str()? {
            "yaml" | "yml" => Some(Format::Yaml),
            "toml" => Some(Format::Toml),
            _ => None,
        }
    }
}

/// A syntax error with its line, if the parser gave one.
pub struct SyntaxError {
    pub line: Option<usize>,
    pub message: String,
}

/// Parse `text` into a JSON value tree.
pub fn parse(text: &str, format: Format) -> Result<Value, SyntaxError> {
    match format {
        Format::Yaml => serde_norway::from_str::<Value>(text).map_err(|e| SyntaxError {
            line: e.location().map(|l| l.line()),
            message: e.to_string(),
        }),
        Format::Toml => {
            let table = text.parse::<toml::Table>().map_err(|e| SyntaxError {
                line: e.span().map(|s| line_of_offset(text, s.start)),
                message: e.message().to_string(),
            })?;
            Ok(toml_to_json(toml::Value::Table(table)))
        }
    }
}

fn toml_to_json(v: toml::Value) -> Value {
    match v {
        toml::Value::String(s) => Value::String(s),
        toml::Value::Integer(i) => Value::Number(i.into()),
        toml::Value::Float(f) => Number::from_f64(f).map_or(Value::Null, Value::Number),
        toml::Value::Boolean(b) => Value::Bool(b),
        // TOML has a date-time type; YAML and JSON do not. Its text form is
        // what the same value looks like in a YAML file.
        toml::Value::Datetime(d) => Value::String(d.to_string()),
        toml::Value::Array(a) => Value::Array(a.into_iter().map(toml_to_json).collect()),
        toml::Value::Table(t) => Value::Object(
            t.into_iter()
                .map(|(k, v)| (k, toml_to_json(v)))
                .collect::<Map<_, _>>(),
        ),
    }
}

fn line_of_offset(text: &str, offset: usize) -> usize {
    text[..offset.min(text.len())].matches('\n').count() + 1
}

/// Finds lines in one file's text.
pub struct Locator<'a> {
    lines: Vec<&'a str>,
}

impl<'a> Locator<'a> {
    /// A locator over `text`.
    pub fn new(text: &'a str) -> Self {
        Locator {
            lines: text.lines().collect(),
        }
    }

    /// The line of a top-level key, outside any node.
    pub fn key(&self, key: &str) -> Option<usize> {
        let end = self.first_node_line().unwrap_or(self.lines.len() + 1);
        (0..end.saturating_sub(1).min(self.lines.len()))
            .find(|&i| is_key_line(self.lines[i], key) && indent(self.lines[i]) == 0)
            .map(|i| i + 1)
    }

    /// The line of node `id`: its `id:` / `id =` line.
    pub fn node(&self, id: &str) -> Option<usize> {
        self.lines
            .iter()
            .position(|l| is_node_id_line(l, Some(id)))
            .map(|i| i + 1)
    }

    /// The line of `key` within node `id`, or the node's line.
    pub fn node_key(&self, id: &str, key: &str) -> Option<usize> {
        let start = self.node(id)?;
        let end = self.lines[start..]
            .iter()
            .position(|l| is_node_id_line(l, None))
            .map_or(self.lines.len(), |p| start + p);
        (start..end)
            .find(|&i| is_key_line(self.lines[i], key))
            .map(|i| i + 1)
            .or(Some(start))
    }

    fn first_node_line(&self) -> Option<usize> {
        self.lines
            .iter()
            .position(|l| l.trim_start().starts_with("nodes:") || l.trim() == "[[nodes]]")
            .map(|i| i + 1)
    }
}

fn indent(line: &str) -> usize {
    line.len() - line.trim_start().len()
}

fn is_key_line(line: &str, key: &str) -> bool {
    let t = line.trim_start().trim_start_matches("- ");
    t.strip_prefix(key)
        .map(|rest| rest.trim_start())
        .is_some_and(|rest| rest.starts_with(':') || rest.starts_with('='))
}

/// `- id: x`, `id: x`, `id = "x"`; with `id = None`, any node id line under
/// `nodes`.
fn is_node_id_line(line: &str, id: Option<&str>) -> bool {
    let t = line.trim_start();
    let is_list_item = t.starts_with("- ");
    let t = t.trim_start_matches("- ");
    let Some(rest) = t.strip_prefix("id") else {
        return false;
    };
    let rest = rest.trim_start();
    let Some(value) = rest.strip_prefix(':').or_else(|| rest.strip_prefix('=')) else {
        return false;
    };
    // The workflow's own `id` sits at column 0 without a list marker.
    if !is_list_item && indent(line) == 0 && rest.starts_with(':') {
        return false;
    }
    let value = value
        .split('#')
        .next()
        .unwrap_or("")
        .trim()
        .trim_matches(['"', '\'']);
    match id {
        Some(id) => value == id,
        None => !value.is_empty(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const YAML: &str = "id: wf\nschedule: manual\nnodes:\n  - id: a\n    operator: shell\n    params:\n      command: x\n  - id: b\n    needs: [a]\n    operator: shell\n";
    const TOML: &str = "id = \"wf\"\nschedule = \"manual\"\n\n[[nodes]]\nid = \"a\"\noperator = \"shell\"\n\n[[nodes]]\nid = \"b\"\nneeds = [\"a\"]\noperator = \"shell\"\n";

    #[test]
    fn locates_nodes_and_keys_in_yaml() {
        let l = Locator::new(YAML);
        assert_eq!(l.key("schedule"), Some(2));
        assert_eq!(l.key("id"), Some(1));
        assert_eq!(l.node("a"), Some(4));
        assert_eq!(l.node("b"), Some(8));
        assert_eq!(l.node_key("b", "needs"), Some(9));
        assert_eq!(
            l.node_key("a", "needs"),
            Some(4),
            "falls back to the node line"
        );
        assert_eq!(l.node("wf"), None, "the workflow id is not a node");
    }

    #[test]
    fn locates_nodes_and_keys_in_toml() {
        let l = Locator::new(TOML);
        assert_eq!(l.key("schedule"), Some(2));
        assert_eq!(l.node("a"), Some(5));
        assert_eq!(l.node_key("b", "needs"), Some(10));
    }

    #[test]
    fn yaml_and_toml_parse_to_the_same_tree() {
        let y = parse(
            YAML.replace("    params:\n      command: x\n", "").as_str(),
            Format::Yaml,
        )
        .ok()
        .unwrap();
        let t = parse(TOML, Format::Toml).ok().unwrap();
        assert_eq!(y, t);
    }

    #[test]
    fn syntax_errors_carry_lines() {
        let e = parse("id: x\nnodes: [\n", Format::Yaml).err().unwrap();
        assert!(e.line.is_some());
        let e = parse("id = \"x\"\nnodes = [\n", Format::Toml)
            .err()
            .unwrap();
        assert_eq!(e.line, Some(2), "the line the unclosed array starts on");
    }

    #[test]
    fn toml_datetimes_become_strings() {
        let v = parse("at = 2026-12-24T09:00:00", Format::Toml)
            .ok()
            .unwrap();
        assert_eq!(v["at"], "2026-12-24T09:00:00");
    }
}
