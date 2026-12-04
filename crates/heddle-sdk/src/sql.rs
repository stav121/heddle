//! Named SQL placeholders (`:name`), shared by the loader, which checks them,
//! and the SQL operators, which bind them (ADR-020).
//!
//! A placeholder is `:` followed by `[A-Za-z_][A-Za-z0-9_]*`, where the `:` is
//! not part of `::` (a Postgres cast). Text inside string literals (`'...'`),
//! quoted identifiers (`"..."`), dollar-quoted strings (`$tag$...$tag$`), line
//! comments (`-- ...`) and block comments (`/* ... */`) is never a placeholder.

/// One `:name` placeholder found in SQL text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placeholder {
    /// The name, without the colon.
    pub name: String,
    /// Byte offset of the colon in the SQL text.
    pub offset: usize,
}

/// Why SQL text could not be scanned.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SqlScanError {
    /// A string literal, quoted identifier, dollar-quoted string or block
    /// comment is not closed.
    #[error("unterminated {what} starting at byte {offset}")]
    Unterminated {
        /// What was left open.
        what: &'static str,
        /// Where it started.
        offset: usize,
    },
}

/// Every placeholder in `sql`, in order of appearance (a name used twice
/// appears twice).
pub fn placeholders(sql: &str) -> Result<Vec<Placeholder>, SqlScanError> {
    Ok(scan(sql)?
        .into_iter()
        .filter_map(|t| match t {
            Token::Placeholder(p) => Some(p),
            Token::Semicolon(_) => None,
        })
        .collect())
}

/// The statements in `sql`, split at semicolons outside literals and
/// comments, trimmed, with empty ones dropped.
pub fn split_statements(sql: &str) -> Result<Vec<&str>, SqlScanError> {
    let mut out = Vec::new();
    let mut start = 0;
    for t in scan(sql)? {
        if let Token::Semicolon(at) = t {
            out.push(&sql[start..at]);
            start = at + 1;
        }
    }
    out.push(&sql[start..]);
    Ok(out
        .into_iter()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !is_only_comments(s))
        .collect())
}

/// How a driver writes positional parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ParamStyle {
    /// `$1`, `$2`: Postgres.
    Dollar,
    /// `?1`, `?2`: SQLite.
    QuestionNumbered,
}

/// SQL with its `:name` placeholders replaced by positional parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rewritten {
    /// The SQL the driver receives.
    pub sql: String,
    /// The name bound to each parameter: `names[0]` is `$1` (or `?1`). A name
    /// used twice in the SQL appears here once and both uses share a number.
    pub names: Vec<String>,
}

/// Replace each `:name` in `sql` with the positional form of `style`.
pub fn rewrite(sql: &str, style: ParamStyle) -> Result<Rewritten, SqlScanError> {
    let mut names: Vec<String> = Vec::new();
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0;
    for p in placeholders(sql)? {
        let n = match names.iter().position(|x| *x == p.name) {
            Some(i) => i + 1,
            None => {
                names.push(p.name.clone());
                names.len()
            }
        };
        out.push_str(&sql[copied..p.offset]);
        out.push(match style {
            ParamStyle::Dollar => '$',
            ParamStyle::QuestionNumbered => '?',
        });
        out.push_str(&n.to_string());
        copied = p.offset + 1 + p.name.len();
    }
    out.push_str(&sql[copied..]);
    Ok(Rewritten { sql: out, names })
}

fn is_only_comments(sql: &str) -> bool {
    let mut rest = sql.trim_start();
    loop {
        if let Some(r) = rest.strip_prefix("--") {
            rest = r.find('\n').map_or("", |p| &r[p + 1..]).trim_start();
        } else if let Some(r) = rest.strip_prefix("/*") {
            rest = r.find("*/").map_or("", |p| &r[p + 2..]).trim_start();
        } else {
            return rest.is_empty();
        }
    }
}

enum Token {
    Placeholder(Placeholder),
    Semicolon(usize),
}

fn scan(sql: &str) -> Result<Vec<Token>, SqlScanError> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => i = skip_quoted(bytes, i, b'\'', "string literal")?,
            b'"' => i = skip_quoted(bytes, i, b'"', "quoted identifier")?,
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i = bytes[i..]
                    .iter()
                    .position(|&b| b == b'\n')
                    .map_or(bytes.len(), |p| i + p + 1);
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = find(bytes, i + 2, b"*/")
                    .map(|p| p + 2)
                    .ok_or(SqlScanError::Unterminated {
                        what: "block comment",
                        offset: i,
                    })?;
            }
            b'$' => match dollar_tag(bytes, i) {
                Some(tag_end) => {
                    let tag = &bytes[i..tag_end];
                    i = find(bytes, tag_end, tag).map(|p| p + tag.len()).ok_or(
                        SqlScanError::Unterminated {
                            what: "dollar-quoted string",
                            offset: i,
                        },
                    )?;
                }
                None => i += 1,
            },
            b':' => {
                let prev_colon = i > 0 && bytes[i - 1] == b':';
                let next_colon = bytes.get(i + 1) == Some(&b':');
                let starts_ident = bytes
                    .get(i + 1)
                    .is_some_and(|&b| b.is_ascii_alphabetic() || b == b'_');
                if !prev_colon && !next_colon && starts_ident {
                    let start = i + 1;
                    let end = bytes[start..]
                        .iter()
                        .position(|&b| !(b.is_ascii_alphanumeric() || b == b'_'))
                        .map_or(bytes.len(), |p| start + p);
                    out.push(Token::Placeholder(Placeholder {
                        name: sql[start..end].to_string(),
                        offset: i,
                    }));
                    i = end;
                } else {
                    i += 1;
                }
            }
            b';' => {
                out.push(Token::Semicolon(i));
                i += 1;
            }
            _ => i += 1,
        }
    }
    Ok(out)
}

/// Skip a quoted run starting at `start`, where a doubled quote is an escape.
fn skip_quoted(
    bytes: &[u8],
    start: usize,
    quote: u8,
    what: &'static str,
) -> Result<usize, SqlScanError> {
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == quote {
            if bytes.get(i + 1) == Some(&quote) {
                i += 2;
                continue;
            }
            return Ok(i + 1);
        }
        i += 1;
    }
    Err(SqlScanError::Unterminated {
        what,
        offset: start,
    })
}

/// If a dollar-quote tag (`$$` or `$tag$`) starts at `start`, the index just
/// past it.
fn dollar_tag(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 1;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        // A tag cannot start with a digit; `$1` is a positional parameter.
        if i == start + 1 && bytes[i].is_ascii_digit() {
            return None;
        }
        i += 1;
    }
    (bytes.get(i) == Some(&b'$')).then_some(i + 1)
}

fn find(haystack: &[u8], from: usize, needle: &[u8]) -> Option<usize> {
    haystack
        .get(from..)?
        .windows(needle.len())
        .position(|w| w == needle)
        .map(|p| from + p)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(sql: &str) -> Vec<String> {
        placeholders(sql)
            .unwrap()
            .into_iter()
            .map(|p| p.name)
            .collect()
    }

    #[test]
    fn finds_placeholders_in_order_with_repeats() {
        assert_eq!(
            names("select * from t where a = :day and b > :min_id or c = :day"),
            ["day", "min_id", "day"]
        );
    }

    #[test]
    fn casts_are_not_placeholders() {
        assert_eq!(names("where d = :day::date and x::int > 1"), ["day"]);
    }

    #[test]
    fn quoted_text_and_comments_are_skipped() {
        let sql = "select ':no', \"col:no\", $$ :no $$, $t$ :no $t$ -- :no\n\
                   /* :no */ from t where a = :yes and b = 'it''s :no'";
        assert_eq!(names(sql), ["yes"]);
    }

    #[test]
    fn slices_and_positional_parameters_are_ignored() {
        assert_eq!(names("select arr[1:2], $1 from t where x = :x"), ["x"]);
    }

    #[test]
    fn offsets_point_at_the_colon() {
        let p = placeholders("a = :b").unwrap();
        assert_eq!(p[0].offset, 4);
    }

    #[test]
    fn rewrite_numbers_each_name_once() {
        let r = rewrite("a = :x and b = :y or c = :x::int", ParamStyle::Dollar).unwrap();
        assert_eq!(r.sql, "a = $1 and b = $2 or c = $1::int");
        assert_eq!(r.names, ["x", "y"]);
        let r = rewrite("v = :v -- :no", ParamStyle::QuestionNumbered).unwrap();
        assert_eq!(r.sql, "v = ?1 -- :no");
        assert_eq!(
            rewrite("select 1", ParamStyle::Dollar).unwrap().names.len(),
            0
        );
    }

    #[test]
    fn statements_split_outside_quotes_and_comments() {
        let sql =
            "insert into t values (';'); -- a;b\n update t set x = 1 /* ; */ ;\n ; -- trailing\n";
        assert_eq!(
            split_statements(sql).unwrap(),
            [
                "insert into t values (';')",
                "-- a;b\n update t set x = 1 /* ; */"
            ]
        );
        assert_eq!(split_statements("select 1").unwrap(), ["select 1"]);
        assert!(split_statements("select 'x;").is_err());
    }

    #[test]
    fn unterminated_constructs_are_errors() {
        for (sql, what) in [
            ("select 'open", "string literal"),
            ("select \"open", "quoted identifier"),
            ("select /* open", "block comment"),
            ("select $x$ open", "dollar-quoted string"),
        ] {
            assert!(
                matches!(placeholders(sql), Err(SqlScanError::Unterminated { what: w, .. }) if w == what),
                "{sql}"
            );
        }
    }
}
