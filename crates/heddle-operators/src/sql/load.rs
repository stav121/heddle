//! The `sql.load` operator: load a CSV or NDJSON file into a table.
//!
//! A blocking task reads and parses the file and hands batches of rows to the
//! async side through a small channel, so a large file is never held in memory
//! whole. On Postgres the rows are streamed with `COPY ... FROM STDIN`; on
//! SQLite they are inserted in batches. Either way the load, and the truncate
//! before it in `truncate` mode, is one transaction.

use std::io::BufRead;
use std::path::PathBuf;

use async_trait::async_trait;
use heddle_sdk::{
    Connection, Connections, NodeRun, Operator, OperatorError, OperatorSpec, Outcome,
};
use serde::Deserialize;
use sqlx::AssertSqlSafe;
use tokio::sync::mpsc;

use super::{cancellable, classify, pool, quote_name, Dialect, Pool, SLOTS};

pub(crate) const KIND: &str = "sql.load";

/// Rows per message from the reader to the writer.
const BATCH_ROWS: usize = 1000;

/// SQLite's historical default limit on bound parameters per statement; the
/// insert batch size is derived from it so any SQLite build accepts it.
const SQLITE_MAX_PARAMS: usize = 999;

/// The file format.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum LoadFormat {
    /// Comma-separated values, RFC 4180 quoting.
    #[default]
    Csv,
    /// One JSON object per line.
    Ndjson,
}

/// What happens to rows already in the table.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum LoadMode {
    /// Keep them and add the file's rows.
    #[default]
    Append,
    /// Delete them first, in the same transaction as the load.
    Truncate,
}

fn yes() -> bool {
    true
}

/// Parameters for `sql.load`.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SqlLoadParams {
    /// Path of the file to load, usually an upstream node's output such as
    /// `${ nodes.fetch.file }`.
    pub file: String,
    /// `csv` (the default) or `ndjson`.
    #[serde(default)]
    pub format: LoadFormat,
    /// Target table, optionally schema-qualified (`raw.orders`). It is
    /// quoted, so its case must match the table's.
    pub table: String,
    /// Target columns. CSV fields map to them by position; NDJSON objects by
    /// key. Defaults to the CSV header, or the keys of the first NDJSON
    /// object.
    #[serde(default)]
    pub columns: Option<Vec<String>>,
    /// `append` (the default) or `truncate`.
    #[serde(default)]
    pub mode: LoadMode,
    /// Whether the CSV file's first line is a header. Ignored for NDJSON.
    #[serde(default = "yes")]
    pub header: bool,
}

/// Loads a file into a table and publishes the number of rows as
/// `rows_loaded`. Empty CSV fields and JSON nulls load as NULL.
#[derive(Debug)]
pub struct SqlLoad {
    conn: Connection,
    file: PathBuf,
    format: LoadFormat,
    table: String,
    columns: Option<Vec<String>>,
    mode: LoadMode,
    header: bool,
}

type Record = Vec<Option<String>>;

enum Chunk {
    Columns(Vec<String>),
    Rows(Vec<Record>),
}

#[async_trait]
impl Operator for SqlLoad {
    type Params = SqlLoadParams;

    fn spec() -> OperatorSpec {
        OperatorSpec::action(
            KIND,
            "Load a CSV or NDJSON file into a table in one transaction; publishes rows_loaded",
        )
        .with_connections(SLOTS)
    }

    fn build(p: SqlLoadParams, conns: &Connections) -> Result<Self, OperatorError> {
        let conn = conns.get("default")?.clone();
        Dialect::of(&conn)?;
        let table = quote_name(&p.table, "table")?;
        if let Some(cols) = &p.columns {
            if cols.is_empty() {
                return Err(OperatorError::config("`columns` must not be empty"));
            }
            for c in cols {
                if c.contains('.') {
                    return Err(OperatorError::config(format!(
                        "column `{c}` must not contain a dot"
                    )));
                }
                quote_name(c, "column")?;
            }
        }
        if p.format == LoadFormat::Csv && !p.header && p.columns.is_none() {
            return Err(OperatorError::config(
                "a CSV file without a header needs `columns`",
            ));
        }
        if p.file.trim().is_empty() {
            return Err(OperatorError::config("`file` must not be empty"));
        }
        Ok(SqlLoad {
            conn,
            file: PathBuf::from(p.file),
            format: p.format,
            table,
            columns: p.columns,
            mode: p.mode,
            header: p.header,
        })
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        let pool = pool(&self.conn)?;
        let (tx, rx) = mpsc::channel(4);
        let (file, format, header, columns) = (
            self.file.clone(),
            self.format,
            self.header,
            self.columns.clone(),
        );
        // The reader stops on its own once `rx` is dropped (on failure or
        // cancellation), at its next send.
        let reader = tokio::task::spawn_blocking(move || {
            if let Err(e) = read(&file, format, header, columns, &tx) {
                let _ = tx.blocking_send(Err(e));
            }
        });
        let loaded = cancellable(ctx, self.write(&pool, rx)).await;
        let _ = reader.await;
        let rows = loaded?;
        ctx.log.info(format!(
            "loaded {rows} row(s) from {} into {} on `{}`",
            self.file.display(),
            self.table,
            self.conn.name()
        ));
        ctx.outputs.set("rows_loaded", rows)?;
        Ok(Outcome::Success)
    }
}

heddle_sdk::register!(SqlLoad);

impl SqlLoad {
    async fn write(
        &self,
        pool: &Pool,
        mut rx: mpsc::Receiver<Result<Chunk, OperatorError>>,
    ) -> Result<u64, OperatorError> {
        let columns = match rx.recv().await {
            Some(Ok(Chunk::Columns(c))) => c,
            Some(Err(e)) => return Err(e),
            Some(Ok(Chunk::Rows(_))) | None => {
                return Err(OperatorError::permanent(
                    "the file reader stopped before reading the columns",
                ))
            }
        };
        let quoted: Vec<String> = columns
            .iter()
            .map(|c| quote_name(c, "column"))
            .collect::<Result<_, _>>()
            .map_err(|e| OperatorError::permanent(e.to_string()))?;
        let cols = quoted.join(", ");
        let classify = |e| classify(e, pool.dialect());
        let clear = match (self.mode, pool.dialect()) {
            (LoadMode::Append, _) => None,
            (LoadMode::Truncate, Dialect::Postgres) => Some(format!("TRUNCATE {}", self.table)),
            (LoadMode::Truncate, Dialect::Sqlite) => Some(format!("DELETE FROM {}", self.table)),
        };
        if columns.is_empty() {
            // An empty file: no rows, but truncate mode still empties the
            // table, as loading an empty export should.
            if let Some(sql) = clear {
                super::execute(
                    pool,
                    &[super::Statement {
                        sql,
                        values: Vec::new(),
                    }],
                    false,
                )
                .await?;
            }
            return Ok(0);
        }
        match pool {
            Pool::Postgres(p) => {
                let mut tx = p.begin().await.map_err(classify)?;
                if let Some(sql) = &clear {
                    sqlx::query(AssertSqlSafe(sql.clone()))
                        .execute(&mut *tx)
                        .await
                        .map_err(classify)?;
                }
                let copy_sql = format!("COPY {} ({cols}) FROM STDIN WITH (FORMAT csv)", self.table);
                let mut copy = tx.copy_in_raw(&copy_sql).await.map_err(classify)?;
                let mut buf = Vec::new();
                while let Some(chunk) = rx.recv().await {
                    let rows = match chunk {
                        Ok(Chunk::Rows(rows)) => rows,
                        Ok(Chunk::Columns(_)) => continue,
                        Err(e) => {
                            let _ = copy.abort("the file could not be read").await;
                            return Err(e);
                        }
                    };
                    buf.clear();
                    encode_csv(&rows, &mut buf);
                    if let Err(e) = copy.send(buf.as_slice()).await {
                        return Err(classify(e));
                    }
                }
                let rows = copy.finish().await.map_err(classify)?;
                tx.commit().await.map_err(classify)?;
                Ok(rows)
            }
            Pool::Sqlite(p) => {
                let mut tx = p.begin().await.map_err(classify)?;
                if let Some(sql) = &clear {
                    sqlx::query(AssertSqlSafe(sql.clone()))
                        .execute(&mut *tx)
                        .await
                        .map_err(classify)?;
                }
                let per_insert = (SQLITE_MAX_PARAMS / columns.len()).max(1);
                let mut total = 0u64;
                while let Some(chunk) = rx.recv().await {
                    let rows = match chunk? {
                        Chunk::Rows(rows) => rows,
                        Chunk::Columns(_) => continue,
                    };
                    for part in rows.chunks(per_insert) {
                        let tuple = format!("({})", vec!["?"; columns.len()].join(", "));
                        let sql = format!(
                            "INSERT INTO {} ({cols}) VALUES {}",
                            self.table,
                            vec![tuple; part.len()].join(", ")
                        );
                        let mut q = sqlx::query(AssertSqlSafe(sql));
                        for field in part.iter().flatten() {
                            q = q.bind(field.clone());
                        }
                        total += q.execute(&mut *tx).await.map_err(classify)?.rows_affected();
                    }
                }
                tx.commit().await.map_err(classify)?;
                Ok(total)
            }
        }
    }
}

/// Postgres `COPY` CSV: an unquoted empty field is NULL, so every present
/// value is quoted (an empty string stays an empty string).
fn encode_csv(rows: &[Record], buf: &mut Vec<u8>) {
    for row in rows {
        for (i, field) in row.iter().enumerate() {
            if i > 0 {
                buf.push(b',');
            }
            if let Some(s) = field {
                buf.push(b'"');
                for b in s.bytes() {
                    if b == b'"' {
                        buf.push(b'"');
                    }
                    buf.push(b);
                }
                buf.push(b'"');
            }
        }
        buf.push(b'\n');
    }
}

type Sender = mpsc::Sender<Result<Chunk, OperatorError>>;

/// Read the file and send its columns, then its rows in batches. Returns early
/// without error when the receiver is gone.
fn read(
    file: &PathBuf,
    format: LoadFormat,
    header: bool,
    columns: Option<Vec<String>>,
    tx: &Sender,
) -> Result<(), OperatorError> {
    let f = std::fs::File::open(file).map_err(|e| {
        // A missing file will still be missing on retry.
        let msg = format!("cannot open {}: {e}", file.display());
        if e.kind() == std::io::ErrorKind::NotFound {
            OperatorError::permanent(msg)
        } else {
            OperatorError::transient(msg)
        }
    })?;
    match format {
        LoadFormat::Csv => read_csv(f, header, columns, tx),
        LoadFormat::Ndjson => read_ndjson(std::io::BufReader::new(f), columns, tx),
    }
}

fn read_csv(
    f: std::fs::File,
    header: bool,
    columns: Option<Vec<String>>,
    tx: &Sender,
) -> Result<(), OperatorError> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(header)
        .flexible(true)
        .from_reader(f);
    let bad = |e: csv::Error| OperatorError::permanent(format!("csv: {e}"));
    let columns = match columns {
        Some(c) => c,
        None => reader
            .headers()
            .map_err(bad)?
            .iter()
            .map(|h| h.trim().to_string())
            .collect(),
    };
    for c in &columns {
        quote_name(c, "column")
            .map_err(|e| OperatorError::permanent(format!("csv header: {e}")))?;
    }
    let width = columns.len();
    if tx.blocking_send(Ok(Chunk::Columns(columns))).is_err() {
        return Ok(());
    }
    let mut batch = Vec::with_capacity(BATCH_ROWS);
    for (i, record) in reader.records().enumerate() {
        let record = record.map_err(bad)?;
        if record.len() != width {
            let line = record.position().map_or(i as u64 + 1, |p| p.line());
            return Err(OperatorError::permanent(format!(
                "csv line {line} has {} fields; expected {width}",
                record.len()
            )));
        }
        batch.push(
            record
                .iter()
                .map(|f| (!f.is_empty()).then(|| f.to_string()))
                .collect(),
        );
        if batch.len() == BATCH_ROWS
            && tx
                .blocking_send(Ok(Chunk::Rows(std::mem::take(&mut batch))))
                .is_err()
        {
            return Ok(());
        }
    }
    if !batch.is_empty() {
        let _ = tx.blocking_send(Ok(Chunk::Rows(batch)));
    }
    Ok(())
}

fn read_ndjson(
    f: impl BufRead,
    mut columns: Option<Vec<String>>,
    tx: &Sender,
) -> Result<(), OperatorError> {
    if let Some(c) = &columns {
        if tx.blocking_send(Ok(Chunk::Columns(c.clone()))).is_err() {
            return Ok(());
        }
    }
    let mut batch: Vec<Record> = Vec::with_capacity(BATCH_ROWS);
    for (i, line) in f.lines().enumerate() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let line_no = i + 1;
        let obj = match serde_json::from_str::<serde_json::Value>(&line) {
            Ok(serde_json::Value::Object(o)) => o,
            Ok(_) => {
                return Err(OperatorError::permanent(format!(
                    "ndjson line {line_no} is not a JSON object"
                )))
            }
            Err(e) => {
                return Err(OperatorError::permanent(format!(
                    "ndjson line {line_no}: {e}"
                )))
            }
        };
        if columns.is_none() {
            let keys: Vec<String> = obj.keys().cloned().collect();
            if keys.is_empty() {
                return Err(OperatorError::permanent(format!(
                    "ndjson line {line_no} is an empty object; set `columns`"
                )));
            }
            for k in &keys {
                quote_name(k, "column")
                    .map_err(|e| OperatorError::permanent(format!("ndjson line {line_no}: {e}")))?;
            }
            if tx.blocking_send(Ok(Chunk::Columns(keys.clone()))).is_err() {
                return Ok(());
            }
            columns = Some(keys);
        }
        let cols = columns.as_deref().unwrap_or_default();
        batch.push(
            cols.iter()
                .map(|c| match obj.get(c) {
                    None | Some(serde_json::Value::Null) => None,
                    Some(serde_json::Value::String(s)) => Some(s.clone()),
                    Some(other) => Some(other.to_string()),
                })
                .collect(),
        );
        if batch.len() == BATCH_ROWS
            && tx
                .blocking_send(Ok(Chunk::Rows(std::mem::take(&mut batch))))
                .is_err()
        {
            return Ok(());
        }
    }
    if columns.is_none() {
        // An empty file and no `columns`: nothing to load.
        let _ = tx.blocking_send(Ok(Chunk::Columns(Vec::new())));
    } else if !batch.is_empty() {
        let _ = tx.blocking_send(Ok(Chunk::Rows(batch)));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
