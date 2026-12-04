# Connections and secrets

A connection is a named database or HTTP endpoint declared once in `heddle.toml` and
used by name from workflow nodes. Credentials stay in the environment or in files: Heddle
refuses a connection that writes one inline, and masks every resolved secret in logs,
outputs and error messages.

## 1. Declaring a connection

```toml
[connections.warehouse]
kind = "postgres"
url = { env = "WAREHOUSE_URL" }     # postgres://heddle:...@db:5432/warehouse
host = "db"                         # optional; readable as conns.warehouse.host
max_connections = 5

[connections.local]
kind = "sqlite"
path = "warehouse.db"               # created on first use

[connections.shop_api]
kind = "http"
base_url = "https://shop.example.com/api"
bearer = { file = "/run/secrets/shop_token" }
```

Each connection has a `kind` and the fields that kind reads:

| Kind | Required | Optional |
|---|---|---|
| `postgres` | `url` | `max_connections` (default 5), `host`, `port`, `database`, `user` |
| `sqlite` | `path` or `url` (`sqlite://file.db?mode=rwc`) | `max_connections` (default 5) |
| `http` | `base_url`, unless every node gives an absolute `url` | `bearer`, `api_key` with `api_key_header` (default `X-API-Key`), `headers` (a table of fixed headers) |

`mysql` is not supported yet; a connection of that kind stops the server at start-up with
that message.

## 2. Secrets

A field written as a reference is a secret:

| Reference | Value |
|---|---|
| `{ env = "NAME" }` | The environment variable `NAME`. |
| `{ file = "/path" }` | The file's contents, without the trailing newline. This fits Docker and Kubernetes secrets mounted as files. |

`keyring` references are not supported yet and are refused with that message.

The fields `password`, `token`, `bearer`, `secret`, `api_key` and `private_key` must be
references. So must a `url` that contains a password (`scheme://user:password@host`): a
plain URL without one, such as `postgres://heddle@db/warehouse` with the password in
`PGPASSWORD`, may be written inline.

`heddle run` resolves every connection before it starts the scheduler. A variable that is
not set or a file that cannot be read stops the server with the connection's name and the
variable or path, never the value. `heddle validate` does not read secrets, so CI can
validate workflows without them.

## 3. Redaction

Every resolved secret value is registered with a process-wide redactor before an operator
can read it. Heddle replaces each registered value with `***` in:

- every log line the `heddle` binary writes;
- node log lines (`ctx.log`);
- node outputs (`ctx.outputs.set`), including keys;
- operator error messages, which the run history and the API show.

Values shorter than four characters are not registered: masking every `a` in every line
would make the logs unreadable and protect nothing. The redactor matches exact values, so
a secret that an operator transforms (base64-encodes, say) before logging it is not
masked; operators should not log credentials in any form.

Expressions cannot read a secret. `conns.<name>.<field>` exposes only `host`, `port`,
`database` and `user`.

## 4. Using a connection from a node

In a workflow file, `conn` binds a connection to the operator's connection slot:

```yaml
  - id: clear_day
    operator: sql.execute
    conn: warehouse                 # binds the slot `default`
    params:
      sql: delete from raw.orders where order_date = :day::date
      bind: {day: "${ run.date }"}
```

An `http` connection's credentials and headers are sent only to its own scheme, host and
port: `http.request` does not follow a redirect that leads anywhere else, and fails the
node instead ([builtin-operators.md](builtin-operators.md)).

An operator with several slots takes a map, `conn: {source: shop_db, target: warehouse}`.
`heddle validate` reports a node that does not bind a required slot (`missing-connection`),
binds a slot the operator does not have (`connection-slot`), names an unknown connection
(`unknown-connection`), or binds a connection of a kind the slot does not accept
(`connection-kind`, for example an `http` connection on `sql.execute`).

## 5. Pools

The `sql.*` operators keep one connection pool per connection for the life of the
process, shared by every node that uses it. `max_connections` caps it. A statement waits
up to 30 seconds for a free connection before the attempt fails as transient, and is then
retried by the node's retry policy. To keep a busy workflow from taking every connection,
put its nodes in a pool (`[pools]` in `heddle.toml`, `pool:` on the node).

## 6. Connections in your own operators

An operator declares its slots in its spec and reads them in `build`:

```rust
use heddle::{ConnSlot, Connections, OperatorError, OperatorSpec};

const SLOTS: &[ConnSlot] = &[ConnSlot::required("default", &["http"])];

// in `impl Operator`:
fn spec() -> OperatorSpec {
    OperatorSpec::action("acme.refresh", "Refresh the ACME cache").with_connections(SLOTS)
}

fn build(params: Self::Params, conns: &Connections) -> Result<Self, OperatorError> {
    let api = conns.get("default")?;               // a config error if unbound
    let base = api.str_field("base_url").unwrap_or_default().to_string();
    let token = api.secret("bearer").cloned();     // a Secret; prints as ***
    Ok(Self { base, token, params })
}
```

`Secret::expose()` returns the value for the moment it is needed, such as setting a
header. Never log it, put it in an error or publish it as an output.
