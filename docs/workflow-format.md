# Workflow files

A workflow file declares one workflow: when it runs, and the nodes it runs, each with an
operator, its parameters and the nodes it depends on. Files are YAML or TOML; both mean
exactly the same thing.

> Heddle loads, validates, hot-reloads and runs these files; [running.md](running.md)
> describes how runs work.

Examples: [`examples/workflows`](../examples/workflows).

## 1. Where files live

Heddle reads every `*.yaml`, `*.yml` and `*.toml` under the workflow directory, recursively,
skipping hidden files. The directory is `[definitions] dir` in `heddle.toml`, default
`workflows`:

```toml
# heddle.toml
[definitions]
dir = "workflows"
watch = true        # reload on change
```

`heddle.toml` is read from the working directory, or from the path in
`HEDDLE_SERVER_CONFIG`. A missing file means the defaults. It also declares the pools,
connections and variables that workflow files refer to (section 7).

When `watch` is on, a change to any file reloads the directory after half a second of
quiet. A file that stops validating does not take its workflow away: the last version that
loaded stays active, marked `stale`, and the errors are reported next to it. Deleting a
file removes its workflow.

## 2. A workflow

```yaml
id: daily_orders               # required; lowercase, [a-z][a-z0-9_.-], at most 64 characters
name: Daily orders             # optional; defaults to the id
description: Loads yesterday's orders.
tags: [elt, shop]

schedule: "0 30 2 * * * *"     # section 3
timezone: Europe/Athens        # IANA name; default UTC
enabled: true                  # false: loaded but paused
catchup: false                 # run missed slots on start-up
max_active_runs: 1
overlap: skip                  # skip | queue
timeout: 2h                    # whole-run limit
resume_policy: retry_from_failed   # fail | retry_from_failed | rerun

params:                        # workflow parameters, overridable when triggering
  full_refresh: false

defaults:                      # applied to every node that does not set its own
  retries: 2
  retry_delay: 30s
  retry_backoff: exponential   # fixed | exponential
  retry_max_delay: 5m
  retry_jitter: none           # none | full | equal
  timeout: 15m
  pool: warehouse

nodes: [...]                   # section 4
```

Defaults when a field is left out everywhere: `retries: 0`, `retry_delay: 30s`,
`retry_backoff: exponential`, no `retry_max_delay`, `retry_jitter: none`, no timeout, no
pool.

Durations are `10s`, `5m`, `2h`, `1d`, or a plain number of seconds.

## 3. Schedules

| Form | Example | Runs |
|---|---|---|
| Cron, 7 fields | `schedule: "0 30 2 * * * *"` | `sec min hour day-of-month month day-of-week year` |
| Interval | `schedule: {every: 10m}` | every 10 minutes, on the clock |
| Daily | `schedule: {daily_at: "02:30"}` | once a day |
| Hourly | `schedule: {hourly_at: 15}` | at minute 15 of every hour |
| Once | `schedule: {once: "2026-12-24T09:00:00"}` | once, at that time in the workflow's timezone (or a full RFC 3339 time with an offset) |
| Manual | `schedule: manual` | only when triggered |

Times are read in the workflow's `timezone`. An interval must divide its unit evenly
(`15s`, `10m`, `6h`, `1d`): `every: 7h` is rejected because the cron it becomes restarts
at midnight and would not run every seven hours. A cron expression with no upcoming slot
is rejected. A `once` time in the past is a warning. A workflow without `schedule` is
treated as `manual`, with a warning.

## 4. Nodes

```yaml
nodes:
  - id: load_raw               # required; lowercase identifier [a-z][a-z0-9_]
    operator: sql.load         # required; `heddle operators` lists them
    description: Load the export
    needs: [fetch_orders, clear_day]
    conn: warehouse            # or a map: {source: shop_db, target: warehouse}
    pool: warehouse
    when: "${ !params.full_refresh }"
    trigger_rule: all_success  # all_success | all_done | one_success | one_failed
    retries: 3
    retry_delay: 1m
    timeout: 45m
    params:                    # the operator's parameters
      file: "${ nodes.fetch_orders.file }"
      table: raw.orders
```

Everything the operator takes goes under `params`; the other keys are Heddle's. An
unknown key outside `params` is an error, so a misplaced parameter is caught.

Node ids are plain identifiers (no `.` or `-`) because expressions refer to them as
`nodes.<id>.<key>`.

### Dependencies

`needs` lists the nodes this one runs after. Nodes without `needs` start when the run
starts. What happens once the needed nodes have finished depends on `trigger_rule`:

| Rule | Runs when |
|---|---|
| `all_success` (default) | every needed node succeeded or was skipped, and not all were skipped |
| `all_done` | every needed node finished, whatever the outcome |
| `one_success` | at least one needed node succeeded |
| `one_failed` | at least one needed node failed |

A node whose rule cannot be met is marked `upstream_failed` when a needed node failed, or
`skipped` when nothing failed (a branch did not select it, or everything it needs was
skipped). `when: false` (or an expression that is false) skips the node.
[running.md](running.md) section 3 has the full table.

### Outputs

Operators publish small named values when they finish: `exit_code` from `shell`,
`selected` from `branch`, and so on; each operator's documentation lists its outputs. A node reads an upstream output as `nodes.<id>.<key>`, and only from nodes it
depends on, directly or through other nodes.

### Branches

```yaml
params:
  publish: true

nodes:
  - id: check
    operator: shell
    params:
      command: ./check.sh
  - id: choose
    operator: branch
    needs: [check]
    params:
      select: '${ if params.publish { "publish" } else { [] } }'
  - id: publish
    operator: shell
    needs: [choose]
    params:
      command: ./publish.sh
```

`select` names one node or a list of nodes among those that list the branch in `needs`.
The others are skipped, and so is everything below them that becomes unreachable.

## 5. Expressions

Any string in `params`, `conn`, `when` and the workflow's `params` may contain
`${ ... }`. A value that is exactly one expression keeps the expression's type; otherwise
the result is inserted as text.

| Name | Meaning |
|---|---|
| `run.id` | the run's id |
| `run.date` | the logical date, `YYYY-MM-DD`, in the workflow timezone |
| `run.logical_date` | the slot the run stands for, RFC 3339 |
| `run.prev_date`, `run.next_date` | the neighbouring slots' dates |
| `run.workflow` | the workflow id |
| `run.manual` | `true` when triggered rather than scheduled |
| `run.dir` | a working directory shared by the run's nodes |
| `node.id`, `node.attempt` | this node, and its attempt number from 1 |
| `params.<name>` | a workflow parameter |
| `vars.<name>` | a variable from `heddle.toml` `[variables]` |
| `nodes.<id>.<key>` | an upstream node's output |
| `conns.<name>.host` (`port`, `database`, `user`) | non-secret connection fields |
| `env("NAME")` | an environment variable, only with `[expressions] allow_env = true` |

The expression language is [Rhai](https://rhai.rs). Strings in Rhai use double quotes;
`'x'` is a single character. Inside a YAML double-quoted value, write the expression in a
single-quoted YAML string instead (see the branch example).

`heddle validate` checks that each expression parses and that every name above exists:
an unknown parameter, variable, connection or node, a node that is not upstream, or a
misspelt `run.` field is an error.

## 6. SQL parameters

SQL text never contains `${ }`. Values go in `bind` and are written `:name` in the SQL:

```yaml
  - id: clear_day
    operator: sql.execute
    conn: warehouse
    params:
      sql: delete from raw.orders where order_date = :day::date
      bind: {day: "${ run.date }"}
```

`:day::date` is the placeholder `day` followed by a Postgres cast. Placeholders inside
quotes and comments are ignored. A placeholder with no `bind` entry is an error; a `bind`
entry the SQL never uses is a warning. Table names cannot be bound: operators that take a
table take it as a separate parameter.

## 7. What `heddle.toml` provides

```toml
[pools]
warehouse = 2               # at most two nodes in this pool at once

[variables]
mart_schema = "mart"        # vars.mart_schema

[connections.warehouse]
kind = "postgres"
url = { env = "WAREHOUSE_URL" }

[expressions]
allow_env = false
```

A node's `conn`, `pool` and the `vars.` and `conns.` names in its expressions must exist
here. Secret values are never written inline: `{ env = "NAME" }` or `{ file = "/path" }`.
[connections.md](connections.md) covers connection kinds, secrets and redaction, and
[builtin-operators.md](builtin-operators.md) the operators that use them.

## 8. Checking files

```sh
heddle validate                     # the [definitions] dir
heddle validate path/to/workflows   # another directory
heddle validate --json              # for CI tools
```

Each file gets one line, then every finding as `file:line: node <id>: error[rule]:
message`, then the counts. The command exits 1 when any file has an error, which makes it
the CI check for a repository of workflows. `--json` prints the same report as one JSON
document with a `files` list, a `diagnostics` list (each with `severity`, `rule`, `file`,
`line`, `workflow`, `node`, `message`) and a `summary`.

Rules reported as errors:

| Rule | Meaning |
|---|---|
| `syntax` | the YAML or TOML does not parse |
| `structure`, `unknown-field` | a field has the wrong type, or is not a known field |
| `invalid-id` | a workflow or node id breaks the naming rule |
| `duplicate-workflow`, `duplicate-node` | an id is used twice |
| `schedule`, `timezone`, `duration`, `invalid-value`, `max-active-runs` | a value is not valid |
| `unknown-node`, `cycle` | `needs` names a missing node, or the dependencies loop |
| `unknown-operator`, `params-schema`, `params-build` | the operator does not exist, or its params are wrong |
| `unknown-connection`, `unknown-pool` | not declared in `heddle.toml` |
| `missing-connection`, `connection-slot`, `connection-kind` | the operator needs a connection the node does not bind, the node binds a slot the operator does not have, or the connection is of a kind the slot does not take |
| `expression-parse`, `unknown-reference`, `not-ancestor` | an expression does not parse or reads a name that does not exist or is not upstream |
| `sql-interpolation`, `sql-unbound`, `sql-syntax` | SQL contains `${ }`, uses an unbound placeholder, or has an unclosed quote or comment |
| `branch-no-dependents`, `branch-select` | a branch has nothing to choose from, or selects a node that does not need it |

Warnings: `no-schedule`, `schedule-past`, `max-active-runs` (above 1), `retries-without-timeout`,
`sql-unused-bind`.

A parameter whose value is an expression is not checked against the operator's schema,
because its type is known only once it is evaluated.

## 9. The same workflow in TOML

```toml
id = "hello"
schedule = { every = "1m" }

[[nodes]]
id = "greet"
operator = "shell"
timeout = "10s"
  [nodes.params]
  command = "echo hello"
```

TOML date-times are read as text, so `once = 2026-12-24T09:00:00` and
`once = "2026-12-24T09:00:00"` mean the same thing.
