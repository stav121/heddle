//! `${ ... }` expressions in workflow files: found, parsed and checked for the
//! names they reference. Evaluation arrives with the Rhai host (H7).

use std::sync::OnceLock;

/// A name an expression reads, such as `run.date` or `nodes.fetch.file`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reference {
    /// `run`, `node`, `params`, `vars`, `nodes`, `conns` or `env`.
    pub root: String,
    /// The dotted parts after the root (for `env`, the variable name if it is
    /// a string literal).
    pub path: Vec<String>,
}

impl std::fmt::Display for Reference {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.root == "env" {
            return write!(
                f,
                "env({})",
                self.path.first().map(String::as_str).unwrap_or("")
            );
        }
        write!(f, "{}", self.root)?;
        for p in &self.path {
            write!(f, ".{p}")?;
        }
        Ok(())
    }
}

/// The roots whose references are checked. Anything else (a local variable
/// in an expression, a function) is left to the expression engine.
const ROOTS: [&str; 6] = ["run", "node", "params", "vars", "nodes", "conns"];

/// The `${ ... }` bodies in `text`, in order. An unclosed `${` is an error.
pub fn find_expressions(text: &str) -> Result<Vec<&str>, String> {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while let Some(pos) = text[i..].find("${") {
        let start = i + pos + 2;
        let mut depth = 1usize;
        let mut j = start;
        let mut quote: Option<u8> = None;
        while j < bytes.len() {
            let b = bytes[j];
            match quote {
                Some(_) if b == b'\\' => j += 1,
                Some(q) if b == q => quote = None,
                Some(_) => {}
                None => match b {
                    b'"' | b'\'' | b'`' => quote = Some(b),
                    b'{' => depth += 1,
                    b'}' => {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => {}
                },
            }
            j += 1;
        }
        if depth != 0 {
            return Err(format!("`${{` at byte {} is not closed", start - 2));
        }
        let body = &text[start..j];
        if body.trim().is_empty() {
            return Err("empty `${ }`".into());
        }
        out.push(body);
        i = j + 1;
    }
    Ok(out)
}

/// Check that `expr` parses as a Rhai expression.
pub fn check_syntax(expr: &str) -> Result<(), String> {
    static ENGINE: OnceLock<rhai::Engine> = OnceLock::new();
    let engine = ENGINE.get_or_init(rhai::Engine::new_raw);
    engine
        .compile(expr)
        .map(|_| ())
        .map_err(|e| format!("expression `{}` does not parse: {e}", expr.trim()))
}

/// The checked references in `expr`: dotted paths starting at one of the known
/// roots, and `env("NAME")` calls. String literals are skipped.
pub fn references(expr: &str) -> Vec<Reference> {
    let bytes = expr.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' || b == b'\'' || b == b'`' {
            i = skip_string(bytes, i);
            continue;
        }
        if is_ident_start(b) && (i == 0 || !is_ident_char(bytes[i - 1]) && bytes[i - 1] != b'.') {
            let (ident, mut j) = ident_at(expr, i);
            if ident == "env" && next_non_space(bytes, j) == Some(b'(') {
                let open = skip_spaces(bytes, j) + 1;
                let arg = string_literal_at(expr, skip_spaces(bytes, open));
                out.push(Reference {
                    root: "env".into(),
                    path: arg.into_iter().collect(),
                });
                i = open;
                continue;
            }
            if ROOTS.contains(&ident) {
                let mut path = Vec::new();
                while bytes.get(j) == Some(&b'.')
                    && bytes.get(j + 1).copied().is_some_and(is_ident_start)
                {
                    let (part, next) = ident_at(expr, j + 1);
                    path.push(part.to_string());
                    j = next;
                }
                out.push(Reference {
                    root: ident.to_string(),
                    path,
                });
            }
            i = j;
            continue;
        }
        i += 1;
    }
    out
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn ident_at(s: &str, start: usize) -> (&str, usize) {
    let end = s.as_bytes()[start..]
        .iter()
        .position(|&b| !is_ident_char(b))
        .map_or(s.len(), |p| start + p);
    (&s[start..end], end)
}

fn skip_spaces(bytes: &[u8], mut i: usize) -> usize {
    while bytes.get(i).is_some_and(|b| b.is_ascii_whitespace()) {
        i += 1;
    }
    i
}

fn next_non_space(bytes: &[u8], i: usize) -> Option<u8> {
    bytes.get(skip_spaces(bytes, i)).copied()
}

fn skip_string(bytes: &[u8], start: usize) -> usize {
    let q = bytes[start];
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            i += 2;
            continue;
        }
        if bytes[i] == q {
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

fn string_literal_at(s: &str, i: usize) -> Option<String> {
    let bytes = s.as_bytes();
    let q = *bytes.get(i)?;
    if q != b'"' && q != b'\'' {
        return None;
    }
    let end = skip_string(bytes, i);
    s.get(i + 1..end.saturating_sub(1)).map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refs(expr: &str) -> Vec<String> {
        references(expr).iter().map(ToString::to_string).collect()
    }

    #[test]
    fn finds_expressions_with_nested_braces_and_strings() {
        let text = "a ${ run.date } b ${ if x { \"}\" } else { 1 } } c";
        assert_eq!(
            find_expressions(text).unwrap(),
            [" run.date ", " if x { \"}\" } else { 1 } "]
        );
        assert!(find_expressions("plain text").unwrap().is_empty());
        assert!(find_expressions("${ run.date").is_err());
        assert!(find_expressions("${  }").is_err());
    }

    #[test]
    fn collects_known_roots_only() {
        assert_eq!(
            refs("nodes.fetch.file + run.date + x.y + params.full && !vars.mart"),
            ["nodes.fetch.file", "run.date", "params.full", "vars.mart"]
        );
        assert_eq!(refs("conns.warehouse.host"), ["conns.warehouse.host"]);
        assert_eq!(refs("node.attempt > 1"), ["node.attempt"]);
    }

    #[test]
    fn skips_strings_and_member_access() {
        assert_eq!(refs("\"run.date\" + foo.run.date"), Vec::<String>::new());
    }

    #[test]
    fn records_env_calls() {
        assert_eq!(refs("env(\"HOME\") + env ( 'X' )"), ["env(HOME)", "env(X)"]);
    }

    #[test]
    fn syntax() {
        assert!(check_syntax("run.date").is_ok());
        assert!(check_syntax(r#"if nodes.f.status == 204 { [] } else { ["load"] }"#).is_ok());
        // Rhai has no single-quoted strings: 'load' is a malformed character.
        assert!(check_syntax("['load']").is_err());
        assert!(check_syntax("run.date +").is_err());
        assert!(check_syntax("(1").is_err());
    }
}
