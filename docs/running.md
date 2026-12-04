# Running workflows

`heddle run` starts every workflow on its schedule and records each run in the store. A
run's nodes start as soon as the nodes they need have succeeded, so independent nodes run
at the same time. This page covers scheduling, manual runs, node order, retries,
expressions and what the store keeps. Workflow files and code workflows run the same way.


## 1. Schedules and slots

Each scheduled workflow has one task in the scheduler. When a slot comes due, that task
starts a run whose `logical_date` is the slot, in UTC; `run.date` is the slot's date in the
workflow's `timezone`. A slot fired a little late still gets its own time, not the time the
run started.

| Situation | What happens |
|---|---|
| `schedule: manual` | No scheduled runs; only triggers start one. |
| `{once: ..}` in the future | One run at that time. In the past: never on its own. |
| The previous run is still going | With `max_active_runs: 1` (the default), `overlap: skip` drops the slot and `overlap: queue` runs it once the previous run ends. |
| `max_active_runs` above 1 | Up to that many runs at once. A slot that comes due at the limit is dropped (`overlap: skip`) or kept, one at most, until a run ends (`overlap: queue`). Runs started by hand are never refused, and they count toward the limit for scheduled slots. |
| `timeout` | A run still going when it passes is stopped: its running nodes are cancelled, the nodes not started yet are cancelled, and the run fails with `workflow timeout: the run took longer than ..`. |
| The server was down at slot time | A slot missed by more than 60 s is not run at start-up. Catch-up is not built yet. |
| A scheduled run already exists for the slot | No second run; the slot is logged as taken. |
| `enabled: false` | The workflow starts paused. |

`POST /api/workflows/{id}/pause` stops scheduled runs until `resume`. A paused workflow can
still be triggered by hand. A change to a workflow file takes effect on reload: a new
schedule replaces the old one, and a run in progress keeps the definition it started
with.

## 2. Starting a run by hand

```sh
curl -X POST http://127.0.0.1:8420/api/workflows/daily_orders/trigger \
  -H 'X-Heddle-Request: 1' -H 'content-type: application/json' \
  -d '{"logical_date": "2026-12-02T02:30:00+02:00", "params": {"full_refresh": true}}'
# 202 {"run_id":"01KC..."}
```

Both fields are optional. Without `logical_date` the run is for now; `params` override the
workflow's own params for this run. A manual run never takes a scheduled run's slot, so a
day can be run again by hand at any time.

## 3. Node order, trigger rules and failures

A node is considered once every node in its `needs` has finished. Its `trigger_rule` then
decides, and `skipped` counts as "nothing to do", not as a failure:

| Rule | Runs when | Otherwise |
|---|---|---|
| `all_success` (default) | none failed (succeeded or skipped), and not all skipped | `upstream_failed` if one failed; `skipped` if all were skipped |
| `all_done` | always | |
| `one_success` | at least one succeeded | `upstream_failed` if one failed, else `skipped` |
| `one_failed` | at least one failed or was `upstream_failed` | `skipped` |

"Failed" here includes `upstream_failed` and `cancelled`. Nodes without `needs` start when
the run starts. A failure therefore reaches every node below it that uses the default
rule, and those nodes never start; parts of the DAG that do not depend on it keep running.
A cleanup node with `trigger_rule: all_done` runs either way.

After the rule, `when` is checked: `false`, or an expression that gives `false`, skips the
node, and the nodes that only it leads to are skipped as well. An expression that gives
anything but `true` or `false`, or that fails, fails the node. In a code workflow,
`Node::when(|run| ..)` is called with the run in the same place.

This differs from Airflow, where a skipped dependency also skips an `all_success` node:
here a node runs when nothing it needs failed, so a join below a branch runs without a
separate rule.

A `branch` node selects which of the nodes that need it run. The others count as skipped
for the nodes below them, so everything only they lead to is skipped too, while a node
that also needs a selected path still runs. Selecting a node that does not need the
branch fails the branch node, and its error lists the nodes that were selected wrongly.

The run ends when every node has finished:

| Nodes | Run |
|---|---|
| None failed, upstream_failed or cancelled | `success` |
| Otherwise | `failed`, with an error naming the failed nodes |

A run whose cleanup node succeeded after another node failed is still `failed`. An operator
that returns `Warned` counts as succeeded; its message is logged as a warning.

## 4. Retries and timeouts

Each node attempt runs under the node's settings, after the workflow's `defaults`:

| Key | Effect |
|---|---|
| `retries` | Attempts after the first one, for transient errors |
| `retry_delay`, `retry_backoff`, `retry_max_delay`, `retry_jitter` | The wait between attempts |
| `timeout` | Limit per attempt; an attempt that times out is retried like a transient error |

A permanent error fails the node at once, whatever `retries` says: a command that cannot
start, a configuration error, a failed data check. A `shell` command that exits non-zero
is transient. Each attempt is recorded with its own start, end and error.

## 5. Expressions

`${ ... }` in `params` is evaluated when the node starts, once per node run: a retry reuses
the values of the first attempt.

| Name | Value |
|---|---|
| `run.id`, `run.workflow` | The run id and the workflow id |
| `run.date` | The slot's date in the workflow's timezone, `YYYY-MM-DD` |
| `run.logical_date` | The slot, RFC 3339 in the workflow's timezone |
| `run.manual` | `true` for a run started by hand |
| `run.dir` | The run's working directory (section 6) |
| `node.id`, `node.attempt` | The node, and `1` |
| `nodes.<id>.<key>` | An output of a node this one depends on (section 7) |
| `params.<name>` | The workflow's params with the run's overrides |
| `vars.<name>` | `[variables]` in `heddle.toml` |
| `conns.<name>.<field>` | `kind`, `host`, `port`, `database` and `user` of a connection; never a secret |
| `env("NAME")` | Only with `[expressions] allow_env = true` |

A value that is exactly one expression keeps its type; an expression inside a longer
string is inserted as text. An expression that fails, for example a name that does not
exist or a division by zero, fails the node without running it, and the error says which
expression failed. Each expression has 5 s (`[expressions] timeout`) and a cap of 1 MB
on any value it builds.

## 6. Run directories

Every run gets a directory, `<[runs] dir>/<workflow>/<run id>`, created when the run
starts and shared by its nodes. Nodes use it through `${ run.dir }` (or `run.dir()` in
Rust) for files they hand to each other. Old directories are not removed yet.

```toml
[runs]
dir = "runs"        # the default, relative to the working directory
```

## 7. Outputs and values

A node can publish small named outputs when it finishes: `exit_code` from `shell`,
`selected` from `branch`, and what each operator lists in
[builtin-operators.md](builtin-operators.md). A Rust step publishes with
`heddle::output(ctx, "rows", n)?`. Nodes below it read them in expressions as
`${ nodes.<id>.<key> }`; a key the node did not publish fails the reading node. Outputs are
stored with the run, JSON, and capped per node by `[outputs] max_bytes` (default 64 KiB);
going over the cap fails the node that published them. The outputs of a failed node are
kept too.

Rust steps also pass typed values: a step that returns `T` writes the run's value of type
`T`, and a step that takes `&T` or `&mut T` gets that value. Heddle keeps the value in memory with
its run, separately for every run, and drops it when the run ends, however it ends. It is
never stored, so a restart loses it ([code-first.md](code-first.md)). Two nodes that only
read a value can run at the same time; a node that changes it is always ordered against
every other node that uses it, which `heddle validate` checks.

## 8. What the store records

For each run: the workflow, `logical_date`, trigger (`scheduled` or `manual`), the params
used, the state and the time it was queued, started and finished, and the error of a
failed run. A snapshot of the workflow's definition is kept beside it, so a later edit to
the file does not change what the run is shown to have run.

For each node attempt: the state (`queued`, `running`, `succeeded`, `failed`, `skipped`,
`upstream_failed`, `cancelled`), when it was queued, started and finished, and its error.
The scheduler's own view is kept with it: its task and run numbers, how many attempts it
counted, and its start and end times. For each node, its outputs. [storage.md](storage.md)
has the tables.

## 9. Settings

```toml
[scheduler]
max_sleep_ms = 500           # longest idle sleep of the scheduler loop
max_concurrent_nodes = 8     # node runs at once across all workflows; unset means no limit
shutdown_grace = "30s"       # how long runs get to finish when the server stops
cancel_grace = "10s"         # how long a node gets to stop when it is cancelled

[pools]
warehouse = 2                # nodes with `pool: warehouse` run at most two at a time

[outputs]
max_bytes = "64KiB"          # per node
```

A node waiting for a place under `max_concurrent_nodes` or in its pool shows as `queued`.

## 10. Stopping and restarting

Ctrl-C stops the HTTP server, then the runs: no new run or node starts, and runs in flight
get `shutdown_grace` to finish on their own. A run still going after that is halted: its
running nodes are cancelled (each gets `cancel_grace`) and recorded as `cancelled`, and the
run itself stays `running` in the store. While the server is down, anything that reads the
database sees those runs as `running`. The next start resolves them, together with any run
a crash left behind, before the API answers, and logs how many it found per workflow.

How a run left going is resolved depends on the workflow's `resume_policy`; the reason is
recorded as the run's error:

| `resume_policy` | The run | And then |
|---|---|---|
| `fail` | `failed` | nothing |
| `rerun` | `interrupted` | a new run (trigger `retry`, linked by `retry_of`) starts it over |
| `retry_from_failed` (default) | `interrupted` | a new linked run continues it: nodes that had succeeded or been skipped are carried over, shown as `skipped` with "succeeded in run ..", with their outputs and branch choices; the others run again |

`retry_from_failed` starts over instead of continuing, and says why, when the workflow
file changed since the run started, or when a node still to run needs a typed value from a
Rust step that had finished: those values lived in memory and are gone
([code-first.md](code-first.md)). A run whose workflow is no longer loaded fails. Nodes
cannot be resumed halfway; a node that was running runs again from its start, so nodes
should be safe to repeat.

## 11. Cancelling a run

```sh
curl -X POST -H 'X-Heddle-Request: 1' http://127.0.0.1:8420/api/runs/01KC.../cancel
# 202 {"run_id":"01KC..."}
```

No node of the run starts any more; nodes that had not started are recorded as
`cancelled`, and running nodes are cancelled, each with `cancel_grace` to stop. The run
ends `cancelled` with the error "cancelled by request", and every node ends `succeeded`,
`failed`, `skipped` or `cancelled`, never `running`. Cancelling a run that already ended
answers `409`; an unknown run, `404`. The dashboard's "Recent runs" table has a Cancel
button for runs that are queued or running.

`GET /api/runs` lists runs, newest first (`?workflow=`, `?state=running,failed`,
`?limit=`, default 50). `GET /api/runs/{id}` returns one run with its node attempts,
their timing and its outputs.

## 12. One run from the command line

```sh
heddle run --once daily_orders --date 2026-12-02 --param full_refresh=true
```

starts one manual run without the HTTP server or the schedules, prints each node's
state, time and outputs, and exits 1 when the run did not succeed. The run is recorded in
the store like any other. `--date` is a day (midnight in the workflow's timezone) or an
RFC 3339 time; `--param K=V` reads `V` as JSON when it parses and as text otherwise.

```sh
heddle test daily_orders --node build_daily --input load_raw.rows_loaded=6
```

runs one node on its own, with the nodes it needs left out. `--input NODE.KEY=V` stands
in for their outputs (`nodes.<id>.<key>`). It uses a throwaway store and run directory, so
nothing is recorded. A Rust step that reads a value another node writes cannot run alone;
run the workflow instead.
