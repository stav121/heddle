# Built-in operators

The stock `heddle` binary links seven operators. `heddle operators` lists them, and
`GET /api/operators` serves each one's parameter schema. A node fails validation when its
`params` do not match the schema; values that are expressions are checked when the node
runs.

| Kind | Connection | Does | Outputs |
|---|---|---|---|
| `shell` | none | Runs a command | `exit_code` |
| `branch` | none | Chooses which dependent nodes run | `selected` |
| `http.request` | `http`, optional | Sends one HTTP request | `status`, `body` or `file` and `bytes` |
| `sql.execute` | `postgres` or `sqlite` | Runs statements | `rows_affected` |
| `sql.query` | `postgres` or `sqlite` | Publishes a small result | `rows`, `row_count` |
| `sql.query_value` | `postgres` or `sqlite` | Publishes one value, optionally range-checked | `value` |
| `sql.load` | `postgres` or `sqlite` | Loads a CSV or NDJSON file into a table | `rows_loaded` |

Retries follow the error class. A transient failure (a timeout, a dropped connection, a
deadlock, a 503) is retried under the node's retry policy. A permanent failure (bad SQL, a
constraint violation, a 404) and a configuration error (bad params, a missing connection)
are not.

## shell

| Param | Type | Default | Meaning |
|---|---|---|---|
| `command` | string | required | Without `args`, a command line run with `sh -c`. With `args`, the program to run, with no shell. |
| `args` | list of strings | `[]` | Arguments passed verbatim. |
| `env` | map | `{}` | Extra environment variables. |
| `cwd` | string | server's | Working directory. |

Stdout lines are logged at info and stderr lines at warn. A non-zero exit is transient; a
program that cannot be started is permanent. Cancellation kills the process.

## branch

| Param | Type | Meaning |
|---|---|---|
| `select` | string or list | The node ids to run, chosen from the nodes that list this branch in `needs`; the rest are skipped. Usually an expression. |

## http.request

| Param | Type | Default | Meaning |
|---|---|---|---|
| `method` | string | `GET` | Any HTTP method, case-insensitive. |
| `url` | string | none | With a connection: a path joined to its `base_url`, or left out when `base_url` is the whole endpoint. Without one: an absolute `http` or `https` URL. |
| `headers` | map | `{}` | Request headers. |
| `query` | map | `{}` | Query string parameters. |
| `json` | any | none | A JSON body; sets `Content-Type: application/json`. |
| `body` | string | none | A text body. Not allowed with `json`. |
| `save_to` | string | none | Write the response body to this file (parent directories are created) instead of publishing it. |
| `expect_status` | list of integers | any 2xx | Statuses that count as success. |

With a connection, the request carries its `bearer` token, its `api_key` (in the header
named by `api_key_header`, `X-API-Key` by default) and its fixed `headers`. These never
leave the connection's host:

- An absolute `url` is refused when the node has a connection, and so is a `url` whose
  join to `base_url` would change the scheme, host or port.
- Redirects are followed (up to 10) only when they stay on the same scheme, host and
  port. A redirect to anywhere else is not followed: the node fails permanently with a
  message naming the target host, and that host receives nothing.

A request without a connection carries no credentials and follows up to 10 redirects to
any host.

A status outside `expect_status` fails the node with the first 500 characters of the
body. 5xx, 408 and 429 are transient; any other status is permanent. A connection, TLS or
timeout error is transient. Connecting times out after 30 seconds; the node's `timeout`
bounds the whole request.

Outputs: `status` always; then `body` (parsed JSON when the response says it is JSON,
otherwise text) or, with `save_to`, `file` (the path) and `bytes`. A body over 32 KiB is
published cut to 32 KiB, with a warning; use `save_to` for large responses.

## SQL operators

`sql.execute`, `sql.query`, `sql.query_value` and `sql.load` take a `postgres` or
`sqlite` connection on the slot `default` (`conn: <name>`). The SQL is never built from
values. Write `:name` in the SQL and put the value under `bind`:

```yaml
    params:
      sql: delete from raw.orders where order_date = :day::date
      bind: {day: "${ run.date }"}
```

Heddle rewrites each placeholder to the driver's form (`$1` on Postgres, `?1` on SQLite)
and binds the value with its JSON type: string, integer, float, boolean or null. A name
used twice binds one value. Placeholders inside quotes, dollar-quoted strings and comments
are ignored, and `::` is a Postgres cast. A list or a map cannot be bound. Postgres
checks parameter types strictly, so cast where the column type is not text:
`:day::date`, `:n::int`.

Errors are classified by the database's error code. Retried: Postgres classes 08
(connection), 40 (serialization failure, deadlock), 53 (insufficient resources) and 57P
(shutdown); SQLite `BUSY` and `LOCKED`; I/O errors and pool timeouts. Everything else, such
as a syntax error or a constraint violation, is permanent.

### sql.execute

| Param | Type | Default | Meaning |
|---|---|---|---|
| `sql` | string | required | One statement, or several separated by `;` with `transaction: true`. |
| `bind` | map | `{}` | Values for the placeholders. |
| `transaction` | bool | `false` | Run every statement in one transaction. |

Several statements without `transaction: true` are a configuration error. Output:
`rows_affected`, summed over the statements.

### sql.query

| Param | Type | Default | Meaning |
|---|---|---|---|
| `sql` | string | required | One query. |
| `bind` | map | `{}` | Values for the placeholders. |
| `max_rows` | integer | 1000 | More rows than this fails the node instead of publishing a partial result. |

Outputs: `rows`, a list of objects keyed by column name, and `row_count`. Outputs are
capped at 64 KiB per node, so keep results small: counts, ids, a few summary rows.

Column values become JSON as follows. Integers, floats, booleans, text and NULL map
directly. Postgres `json` and `jsonb` become JSON values; `numeric` becomes a JSON number
(cast to `text` to keep every digit); `date`, `time`, `timestamp`, `timestamptz` and
`uuid` become strings (`2026-12-03`, `2026-12-03T10:00:00+00:00`). Any other Postgres type
fails with a message naming the column and suggesting a cast, for example `iv::text`.
SQLite values map by storage class, and BLOBs become lowercase hex strings.

### sql.query_value

| Param | Type | Default | Meaning |
|---|---|---|---|
| `sql` | string | required | A query returning exactly one row with one column. |
| `bind` | map | `{}` | Values for the placeholders. |
| `expect_min` | number | none | Fail when the value is below this. |
| `expect_max` | number | none | Fail when the value is above this. |

Output: `value`. No row, more than one row or more than one column fails the node. With
`expect_min` or `expect_max` the node is a data check: a value outside the range, or one
that is not a number, fails permanently. `value` is published before the check, so the
run history shows what the value was.

### sql.load

| Param | Type | Default | Meaning |
|---|---|---|---|
| `file` | string | required | The file to load, often an upstream output such as `${ nodes.fetch.file }`. |
| `format` | `csv` or `ndjson` | `csv` | CSV with RFC 4180 quoting, or one JSON object per line. |
| `table` | string | required | Target table, optionally schema-qualified (`raw.orders`). |
| `columns` | list of strings | see below | Target columns. CSV fields map to them by position, NDJSON objects by key. |
| `mode` | `append` or `truncate` | `append` | `truncate` empties the table first, in the same transaction. |
| `header` | bool | `true` | Whether the CSV file's first line is a header. Ignored for NDJSON. |

Without `columns`, a CSV file's header names the columns, and NDJSON uses the keys of the
first object. A CSV file without a header needs `columns`. The table and column names are
quoted, so their case must match the table's, and they may contain only letters, digits,
underscores and `$`.

On Postgres the rows go through `COPY ... FROM STDIN`; on SQLite through batched inserts.
Either way the load is one transaction: a bad line (a wrong field count, a value the
column rejects) fails the node and leaves the table as it was. Empty CSV fields and JSON
nulls load as NULL; other JSON values load as their JSON text. The file is read in
batches, so its size is not limited by memory. Output: `rows_loaded`.

## Writing your own

Operators from your own crates appear in the same registry and are called the same way.
See [operators.md](operators.md), and [connections.md](connections.md) for operators that
use a connection.
