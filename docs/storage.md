# Storage

Heddle keeps its own state (runs, node attempts, logs, node outputs, watermarks, and a
copy of the definition each run used) in one SQLite file. Workflow definitions are not
stored there: they live in your workflow files, under version control.

> **Current state.** Runs, node attempts with their timing, and the definition snapshot
> of each run, and node outputs, are written as workflows run ([running.md](running.md)).
> Logs and watermarks are not written yet.

## 1. Where the file is

```toml
# heddle.toml
[database]
url = "sqlite://heddle.db?mode=rwc"   # the default: heddle.db in the working directory
max_connections = 5
```

`mode=rwc` creates the file if it does not exist. Use an absolute path in production
(`sqlite:///var/lib/heddle/heddle.db?mode=rwc`) so the database does not depend on the
directory Heddle was started from. In the container image, put the file on a mounted
volume.

`heddle migrate` creates the file and brings its schema up to date, then exits.
`heddle run` does the same at start-up, so a separate migrate step is optional; it is
useful to check a `[database]` setting before deploying.

Postgres is planned (`url = "postgres://..."`) and refused with a clear error until it
exists.

## 2. Files next to the database

The database runs in SQLite's WAL (write-ahead log) mode, which lets the API read while
runs are being recorded. Next to `heddle.db` you will see:

| File | What it is |
|---|---|
| `heddle.db` | The database. |
| `heddle.db-wal` | Recent writes not yet folded into the main file. |
| `heddle.db-shm` | An index for the WAL, shared by connections. |

All three belong together. Never delete or copy the `-wal` file on its own while Heddle
runs: it can hold committed data that is not in `heddle.db` yet.

Heddle uses `synchronous = NORMAL`: a committed write survives a crash of the Heddle
process; the last writes before a power cut or an operating-system crash can be lost.

## 3. Backups

Copying `heddle.db` while Heddle runs can give you an inconsistent file. Use one of:

- **Online, with the `sqlite3` tool:**
  ```sh
  sqlite3 /var/lib/heddle/heddle.db ".backup /backups/heddle-$(date +%F).db"
  ```
  This takes a consistent copy while Heddle keeps running.
- **Online, from SQL:** `VACUUM INTO '/backups/heddle.db'` produces a compact copy.
- **Offline:** stop Heddle, then copy `heddle.db`, together with `heddle.db-wal` and
  `heddle.db-shm` if they exist.

To restore, stop Heddle, replace the file, and start it again. A backup taken with an
older Heddle is upgraded by the migrations on start-up; a backup from a newer Heddle
cannot be opened by an older one.

## 4. What it holds

| Table | Contents |
|---|---|
| `definition_snapshots` | The exact definition each run used, stored once per distinct version. |
| `dag_runs` | One row per run: workflow, logical date, state, trigger, parameters, times, error. |
| `node_runs` | One row per node attempt, including retries, with times, error and what the scheduler reported. |
| `node_run_logs` | Captured log lines per attempt. |
| `node_outputs` | Node outputs (`nodes.<id>.<key>`). |
| `watermarks` | The last successfully completed slot per workflow, which drives catch-up. |

A scheduled, catch-up or backfill run claims its slot: there is never more than one such
run per workflow and logical date, which is what makes catch-up and backfill safe to
repeat. Manual runs and retries may run a slot again.

Times are stored in UTC with microsecond precision.

## 5. How writes happen

Runs never wait for the database. State changes are handed to a single writer that
records them in batches. If the database is busy or unavailable, the writer retries with
growing delays and logs every failed attempt at `error`; state changes are kept until they
are written, however long that takes. Log lines are the exception: when the writer falls
behind, new log lines are dropped and counted, with a warning, so a flood of output cannot
use unbounded memory.

## 6. Size and housekeeping

The database grows with run history and logs. Retention settings arrive with the log and
run-history work; until then, `VACUUM` (with Heddle stopped) reclaims space after rows are
removed by hand.
