# Configuration

lazyview is configured only through environment variables. Most invalid values are a
configuration error: lazyview logs `configuration error: …` and exits with code `2`. Exceptions:

* An unparseable `LAZYVIEW_DSN`, a DSN without a schema and a missing `LAZYVIEW_TLS_CA` file are
  reported when the engine starts, as `fatal: …` with exit code `1`.
* Health settings (`LAZYVIEW_LIVENESS_STALL_SECS`, `LAZYVIEW_LIVENESS_BOOT_STALL_SECS`,
  `LAZYVIEW_READY_*`): each invalid variable is named in a warning and falls back to its own
  default.
* `LAZYVIEW_LOG_FORMAT` other than `json` means `text`, and an invalid `RUST_LOG` falls back to
  `info`.

Value formats:

* Booleans: `1`, `true`, `yes`, `on` or `0`, `false`, `no`, `off` (any case).
* Durations: whole numbers in the unit the name says (`_MS` milliseconds, `_SECS` seconds).
* Enumerations (`LAZYVIEW_START_MODE`, `LAZYVIEW_TLS`, …): any case.

## The two runs and their accounts

`lazyview setup` (the setup and migration run) and `lazyview` / `lazyview run` (the operations run)
read the same variables, and each run takes its own account ([the two runs](operations.md#the-two-runs)):

| account | used by | what it needs |
|---|---|---|
| setup | `lazyview setup`, at install and at upgrade | DDL on lazyview's own tables, plus the `SELECT` rights that let it plan the definitions. With the definitions in a schema of their own, `CREATE`, `ALTER` and `INDEX` there too: that schema holds `rebuild`, which the setup run widens to a counter |
| control | whoever writes the definitions (the service never does) | `SELECT`, `INSERT`, `UPDATE`, `DELETE` on `_lazyview` — the definitions, `enabled`, `targets`, and rebuild requests (`SET rebuild = rebuild + 1`) |
| consumption | the operations run | `SELECT` on `_lazyview` (that is all it needs there: it writes no column of it), DML on the status tables, `SELECT` on the sources its views read, DDL for its own view tables, and `REPLICATION SLAVE` / `REPLICATION CLIENT` where it reads the binlog |

The simple setup gives one account all of these; the [server setup](server-setup.md#advanced-setup-recommended-for-production)
is the production layout and carries one `GRANT` script per account and per layout (a control
database on the source, a separate control instance, a target instance). Nothing else in this page
differs between the runs: the setup run reads the connection variables exactly as the operations
run does, so pointing it at the setup account is a matter of the Secret or the env file you start
it with.

## Connection

The source is the server whose binlog lazyview reads. It also holds the metadata tables and is the
default target for views. Set either the separate variables or a DSN.

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_HOST` | — | source host name or IP address (IPv6 without brackets is fine) |
| `LAZYVIEW_PORT` | `3306` | source port |
| `LAZYVIEW_USER` | `root` | user name |
| `LAZYVIEW_PASSWORD` | none | password; may hold a [reference](#secrets) instead of the value |
| `LAZYVIEW_PASSWORD_FILE` | — | read the password from that file instead of the environment: the file's content, one trailing newline trimmed (see [Secrets](#secrets)) |
| `LAZYVIEW_DATABASE` | required with `LAZYVIEW_HOST` | the schema lazyview works in: it holds the metadata tables and the views, and `_lazyview` unless `LAZYVIEW_DEFINITIONS_DATABASE` names another schema |
| `LAZYVIEW_DSN` | — | alternative to the five above: `mysql://user:pass@host:3306/app` (`mariadb://` is accepted too). Takes precedence when set |
| `LAZYVIEW_DEFINITIONS_DATABASE` | — | the schema that holds `_lazyview`, the definitions table, for the setup where the definitions are owned by a migration tool or a DBA role. Unset or empty (both read as unset, `from_lookup_with_mem_read` in [`src/config.rs`](../src/config.rs)) it is the schema of `LAZYVIEW_DSN` / `LAZYVIEW_DATABASE` — the simple setup, unchanged (the fallback in `start`, [`src/engine/startup.rs`](../src/engine/startup.rs)). A definitions schema the setup run was not pointed at is not created there, and the operations run then refuses to start with exit `2`, naming the setup run (`SetupRequired`, [`src/meta.rs`](../src/meta.rs); `main`, [`src/main.rs`](../src/main.rs)). The service account then needs `SELECT` there and nothing else, and it holds no DDL there: the migrations of `_lazyview` are the setup account's, run by `lazyview setup`. The status tables, the commit fence, `_lazyview_overview` and the view tables stay in the service's own schema. Grants: [server setup](server-setup.md#definitions-in-a-schema-of-their-own) |
| `LAZYVIEW_TLS` | `disabled` | `disabled`, `required`, `verify-ca`, `verify-full` (see [TLS](#tls)) |
| `LAZYVIEW_TLS_CA` | — | PEM file with the CA certificates to trust; implies `verify-full` when `LAZYVIEW_TLS` is not set |
| `LAZYVIEW_READ_DSN` | — | the optional **read endpoint**: a second server that every `SELECT` lazyview issues against the source (the lookups, the refresh reads, the build's one big `SELECT`) runs on, typically a replica of the source. The binlog stream, the metadata tables and every write stay on `LAZYVIEW_DSN`. Unset, no second endpoint is opened at all and the query role is `LAZYVIEW_DSN` itself. Instead of the DSN it accepts the same separate variables the source itself has, each one the `LAZYVIEW_READ` prefix plus the suffix: `_HOST`, `_PORT` (default `3306`), `_USER` (default `root`) and `_DATABASE` (required once `_HOST` is set), with the password pair `_PASSWORD` / `_PASSWORD_FILE` — the names are built from the prefix by `connection` ([`src/config.rs`](../src/config.rs)) and `assemble` ([`src/config.rs`](../src/config.rs)), the same code `LAZYVIEW_DSN` / `LAZYVIEW_DATABASE` go through, so no separate literal exists for them |
| `LAZYVIEW_READ_TLS` | — | the read endpoint's TLS mode, the modes of `LAZYVIEW_TLS`; falls back to it when unset |
| `LAZYVIEW_READ_TLS_CA` | — | the read endpoint's CA file; implies `verify-full`, falls back to `LAZYVIEW_TLS_CA` |
| `LAZYVIEW_READ_MAX_LAG_MS` | `5000` | with a read endpoint: how long one read batch may wait for it to reach the stream position the batch needs. A failed wait fails the read attempt (retried like any other source read failure) — never a silent stale read. Must be greater than `0` when `LAZYVIEW_READ_DSN` is set |

* The separate variables are used verbatim. Special characters in the password need no escaping.
  In `LAZYVIEW_DSN`, URL-encode them (`p@ss` becomes `p%40ss`). One exception: a password written as
  `file://…` or `aws-secret://…` is a [reference](#secrets), not a value; a password that really
  starts that way is written `plain://p@ss`.
* Empty values count as unset.
* `LAZYVIEW_DEFINITIONS_DATABASE` moves only `_lazyview`, and it is always read schema-qualified:
  unqualified names in a definition still mean the service's own schema, and your own writes to the
  definitions — including a rebuild request,
  `UPDATE <definitions schema>._lazyview SET rebuild = rebuild + 1` — are made in that schema
  ([rebuilding a view](views.md#rebuilding-a-view)).
* With neither `LAZYVIEW_HOST` nor `LAZYVIEW_DSN` set, lazyview exits with code `2` and
  `no database configured`.
* The DSN may carry extra driver parameters after `?`. For example, `?prefer_socket=false` keeps
  a connection to `localhost` / `127.0.0.1` on TCP. By default the driver switches such
  connections to the server's unix socket. Do not put `stmt_cache_size=0` there: it turns the
  driver's prepared-statement cache off, and the driver then closes no statement it prepared —
  lazyview prepares its reads and writes and closes none of them itself — so the run leaves
  thousands open on the server (15,518 after two minutes, measured 2026-12-17) and stops when that
  server reaches `max_prepared_stmt_count`, `ERROR 1461`, a limit every client of the server
  shares. Leave the parameter out: the driver's default is 32 statements per connection.
* A read endpoint has to be a real second server: lazyview compares server identities and refuses
  startup when `LAZYVIEW_READ_DSN` turns out to be the source itself (under another name) or the
  metadata server. A replica that cannot be fenced exactly to the stream position (with the read
  wait of `LAZYVIEW_READ_MAX_LAG_MS`) is refused at connect, not read unchecked: the pre-flight on
  the read connection runs the GTID wait itself with no timeout — `WAIT_FOR_EXECUTED_GTID_SET` on
  MySQL and Percona, `MASTER_GTID_WAIT` on MariaDB — so GTIDs being on and the grants existing are
  answered in the server's own words, and on MySQL and Percona `gtid_mode` must be `ON`. A Galera
  node (PXC included) additionally needs `wsrep_sync_wait` and `wsrep_gtid_mode=ON`; a Group
  Replication member must be `ONLINE`. The startup line
  says `reads run on <endpoint> (N ms bound); the stream, the metadata and every write stay on
  the source`.

## Secrets

A password never has to be an environment value. Each password input accepts two variables, and the
password field of a DSN accepts a reference too:

| variable | meaning |
|---|---|
| `LAZYVIEW_PASSWORD` | the value itself, or a reference below |
| `LAZYVIEW_PASSWORD_FILE` | a file to read: its content is the value, or a reference below |
| `LAZYVIEW_DSN` password field | the same references, percent-encoded like any other DSN character |

Targets use the same pair with their own prefix (`LAZYVIEW_TARGET_<NAME>_PASSWORD[_FILE]`), and so
does the health token (`LAZYVIEW_HEALTH_TOKEN[_FILE]`, see [Health and logging](#health-and-logging)).

| reference | resolved to |
|---|---|
| `file:///run/secrets/lazyview_password` | the contents of that file, one trailing newline trimmed |
| `aws-secret://prod/lazyview` | AWS Secrets Manager `GetSecretValue`, the whole secret string |
| `aws-secret://prod/lazyview#password` | the `password` field of that JSON secret |
| `plain://file:///etc/pw` | the literal text after `plain://`: the escape hatch for a password that starts with a scheme |

* A file (or a `_FILE` variable) may itself hold a reference, so an indirection layer stays out of
  the environment. Up to eight levels; more is refused as a configuration error.
* Absolute paths only, the file must be a regular file, and at most 1 MiB.
* Setting both `LAZYVIEW_PASSWORD` and `LAZYVIEW_PASSWORD_FILE` is an error, not a precedence rule:
  one place to look, one place to fix.
* An unknown scheme (`vault://…`) is an error that lists the known ones. `aws-secret://` in a build
  without the cargo feature `aws-secrets` is an error naming the feature. In either case nothing is
  tried and the text is never used as a password.
* A resolved value is held in a buffer that is zeroized when it is last used, and it is never
  logged: an error names the variable and the secret id, never the value. `Debug` of the resolved
  type prints `Secret(***)`. (The environment's own copy of an unread reference, and the copy inside
  a DSN, are not ours to clear.)
* `aws-secret://` uses the default AWS credential chain: the environment, an EKS pod identity, an
  instance profile. No lazyview variable selects credentials, so none can be pointed at the wrong
  account. Build with `cargo build --features aws-secrets`; the published image does not include it.
* A secret file is read at startup, so a rotation needs a restart (`kill -HUP` is not watched):
  `kubectl rollout restart`, `docker restart`, `systemctl restart`.

```sh
# Kubernetes mounts a Secret as files; nothing else has to change
LAZYVIEW_PASSWORD_FILE=/run/secrets/lazyview_password
# Docker: -v ./secrets:/run/secrets:ro with a 0400 file owned by uid 65532
LAZYVIEW_PASSWORD=file:///run/secrets/lazyview_password   # a _FILE variable also takes the bare path
```

## Targets

Views can be materialized on other servers as well (see
[Targets](views.md#targets-one-source-many-servers)). Each target is configured like the source,
with the prefix `LAZYVIEW_TARGET_<NAME>_`:

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_TARGET_<NAME>_HOST`, `_PORT`, `_USER`, `_PASSWORD`, `_DATABASE` | —, `3306`, `root`, none, required | target connection; `_DATABASE` is the schema the views are created in |
| `LAZYVIEW_TARGET_<NAME>_DSN` | — | alternative to the separate variables |
| `LAZYVIEW_TARGET_<NAME>_TLS`, `_TLS_CA` | `LAZYVIEW_TLS`, `LAZYVIEW_TLS_CA` | TLS for this target; the source's settings apply when unset |
| `LAZYVIEW_TARGETS` | discovered | comma-separated target names. When unset, every `LAZYVIEW_TARGET_<NAME>_DSN` or `_HOST` variable defines a target |
| `LAZYVIEW_TARGET_TIMEOUT_MS` | `60000` | upper bound for one write round trip to a target (minimum `1000`), so an unresponsive target cannot stall the binlog loop. A build or swap statement is held to it differently: every interval the engine opens a connection of its own to that target, and one that gets through the 10 s connect bound means the target is only busy — a starved link, a metadata-lock wait, an index built on a large shadow table — so its statement runs on however long it needs. A target that answers nothing fails that build alone, never the view ([targets](views.md#targets-one-source-many-servers)). The same rule holds the build's reads of its source — the `SELECT` that fills the new table and each of its chunks, the probe, the cascade seed, the read-endpoint position wait — against the source: a source that keeps answering its connection is waited for however slow the read, and a source that answers nothing fails the whole build, retried with backoff like any failed build. The engine's own statements on its source connection — the reads a flush makes, its visibility fence, the catalog and position reads of a re-plan, the loop's 30 s `DO 1` ping, the start checks and the resume seed — on its metadata connection — the position saves and the rows of `_lazyview_state`, the reads of `_lazyview`, the checks a start makes of lazyview's own tables — and the start's resume check of each target follow the same rule: a source, a metadata endpoint or a target that answers its connection is waited for however slow the statement, and one that answers nothing fails that statement |
| `LAZYVIEW_PLAN_TIMEOUT_MS` | `10000` | upper bound for planning one definition. Planning runs off the binlog loop; a definition that takes longer goes into error (``planning took longer than 10 s; simplify the definition or raise LAZYVIEW_PLAN_TIMEOUT_MS``) and is not planned again until it changes, its rebuild counter is bumped (`rebuild = rebuild + 1`), or lazyview restarts |

Discovered targets get lower-case names: `LAZYVIEW_TARGET_ANALYTICS_HOST` defines `analytics`.
Names listed in `LAZYVIEW_TARGETS` are used as written; their variables use the name in upper
case with `-` replaced by `_` (`re-port` reads `LAZYVIEW_TARGET_RE_PORT_DSN`). `_lazyview.targets`
must use the same spelling. The name `source` always means the source server.

```sh
LAZYVIEW_TARGET_ANALYTICS_HOST=analytics-db
LAZYVIEW_TARGET_ANALYTICS_USER=lazyview
LAZYVIEW_TARGET_ANALYTICS_PASSWORD=change-me
LAZYVIEW_TARGET_ANALYTICS_DATABASE=marts
LAZYVIEW_TARGET_REPORTING_DSN=mysql://lazyview:change-me@reporting-db:3306/reports
```

## Behaviour

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_START_MODE` | `resume` | `resume`: continue from the saved binlog position and reuse existing tables. `rebuild`: rebuild every view, then stream from the current position. `once`: rebuild every view, also those already built, and exit (code `1` if any failed). See [start modes](operations.md#start-modes). Starting with `rebuild` once, by hand, is also what a lost read position tells the operator to run: that is the one case where a rebuild is the operator's decision and never a setting's (`LAZYVIEW_ON_MISSING_BINLOG`, [restart and resume](operations.md#restart-and-resume)) |
| `LAZYVIEW_SYNC` | `true` | **Deprecated (one release): `false` is an alias of the `lazyview setup` command** — it logs a WARN and does what the setup run does: create or migrate lazyview's own tables, validate every enabled definition, log its mode and its access plan, and compare each plan's fingerprint with the one stored in `_lazyview_state.access`: per (view, target) it logs `access same`, `access changed (stored X, now Y)` or `access new (no state)`. A change is logged, not an error — the exit code is `1` only for invalid definitions, so this works as a CI check. It takes the instance lock first: next to a running instance, give it another `LAZYVIEW_INSTANCE_ID` (for example `ci`). Write `lazyview setup` (with the setup account) instead; see [the two runs](operations.md#the-two-runs) |
| `LAZYVIEW_FULL_REFRESH_MS` | `60000` | full-mode views are rebuilt at most once per interval. A change marks the view stale; the rebuild starts once the interval since the previous rebuild started has passed. `0` rebuilds as soon as possible. The same limit applies to incremental views that need a rebuild because the affected rows are unknown: a cascading foreign key (see [foreign keys](views.md#foreign-key-cascades)) |
| `LAZYVIEW_DROP_REMOVED` | `true` | drop the tables of removed or disabled definitions and of removed targets. `false` keeps them (no longer maintained). Tables lazyview did not create are never dropped |
| `LAZYVIEW_ON_MISSING_BINLOG` | `fail` | the source no longer has the position the stream would resume from — on the MySQL family, the saved binlog file was purged from it: `fail` exits with an error, `rebuild` rebuilds every view from the source's current position. It is the **one** knob for both source families — there is no `LAZYVIEW_ON_MISSING_SLOT`: on a PostgreSQL source the position a stream resumes from is the WAL its replication slot pins, so a position that cannot be resumed from there is a slot the server invalidated, one that was dropped, or one restored ahead of the saved cursor, and every one of those is the same `fail` stop — one line naming the slot and what the server said (the cause with the position nothing can be streamed from again, or both positions when the slot was moved ahead), with the views untouched, no slot made or moved, the saved cursor where it was, and no rebuild lazyview takes on its own ([`ResumeVerdict`](../src/pgsrc/slot.rs) has no rebuild arm; `admission`, [`src/pgsrc/slot.rs`](../src/pgsrc/slot.rs), is its one gate, and [restart and resume](operations.md#restart-and-resume) is the play). `rebuild` is refused as a configuration error (exit `2`) for a PostgreSQL source ([`check_missing_binlog`](../src/config.rs)): continuing past a slot lazyview neither made nor moved is the operator's call, not a config default's, and the way to make that call is to start ONCE with `LAZYVIEW_START_MODE=rebuild`, which stays allowed. The PostgreSQL half is nothing to set today either: a PostgreSQL source cannot be configured yet (#57) — a `postgres://` `LAZYVIEW_DSN` is refused at startup ([server setup](server-setup.md#postgresql-as-a-target)) — so every run reads this knob the MySQL-family way, and the slot sentences above are what the code already does for the source #57 is still landing |
| `LAZYVIEW_INSTANCE_ID` | `default` | names the saved position in `_lazyview_status` and the lock that lets only one instance per schema and id be active (see [duplicate instances](operations.md#duplicate-instances-and-hot-standby)) |
| `LAZYVIEW_SERVER_ID` | random | replica server id, random in [2^30, 2^31) by default. Set it if your topology needs fixed ids. Must not be `0` and must be unique among the server's replicas |

## Tuning

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_BATCH_WINDOW_MS` | `200` | de-duplication window: how long changed units are collected before a refresh |
| `LAZYVIEW_BATCH_MAX_KEYS` | `50000` | flush earlier when this many unit keys are buffered |
| `LAZYVIEW_QUERY_CHUNK` | `1000` | unit keys per refresh or lookup query (must be greater than `0`) |
| `LAZYVIEW_WRITE_BATCH_ROWS` | `500` | rows per multi-row `INSERT` into a view table |
| `LAZYVIEW_WRITE_BATCH_BYTES` | `4194304` | estimated bytes per `INSERT` or `DELETE` statement into a view table (at least `1024`), capped at half of each server's `max_allowed_packet`. A row larger than that is written alone. Statements also stay under 60,000 placeholders |
| `LAZYVIEW_BUILD_CONCURRENCY` | `2` | view builds running at once; each holds one source connection plus one per target |
| `LAZYVIEW_SWAP_LOCK_WAIT_S` | `5` | how long one try of the online rebuild's shadow-table swap waits for the view table's metadata lock (MySQL `lock_wait_timeout` / PostgreSQL `lock_timeout`, set on the swap's own statements only), a bounded number of tries. A swap that cannot get the lock is reported at WARN and left to the next full rebuild: the process does not fail, the view is not marked broken, and the live table stays serving its readers. It is never retried on the binlog loop. Every other statement keeps the general session table-lock wait of 60 s (`SET SESSION lock_wait_timeout`) |
| `LAZYVIEW_VISIBILITY_DELAY_MS` | `20` | fallback wait before reading the sources when no exact visibility check is available: Oracle MySQL with GTIDs off and `binlog_order_commits=OFF`, or when lazyview cannot write `_lazyview_fence` (both logged as a warning). Unused otherwise |
| `LAZYVIEW_HEARTBEAT_MS` | `5000` | replication heartbeat period (minimum `100`); 3 × this (at least 15 s) with nothing received from the source marks the binlog connection dead (see [metrics](operations.md#metrics)) |
| `LAZYVIEW_NET_WRITE_TIMEOUT_MS` | unset | how long the source waits on a **blocked write to the binlog dump connection** before it ends the dump thread. The source takes that timeout from the *session* of the connection the dump was requested on, so lazyview sets it there: one `SET SESSION net_write_timeout = <seconds>` on the replication connection, immediately before it asks for the dump ([`BinlogReader::connect_session`](../src/binlog/stream.rs)). What the setting has to outlast is one flush writing its batch to the targets while the binlog read-ahead queue is full — past that queue's bounds nothing is read from the stream until the flush is through, and the source's dump thread sits blocked in its write all that time (see [metrics](operations.md#metrics)). A target that keeps answering its connection is waited for however slow its write is (`LAZYVIEW_TARGET_TIMEOUT_MS` bounds an unresponsive target, not a slow one), and how much a flush owes its slowest target is what `LAZYVIEW_BATCH_MAX_KEYS` and `LAZYVIEW_WRITE_BATCH_ROWS` / `LAZYVIEW_WRITE_BATCH_BYTES` make big. The global of both families is 60 s, so a run whose targets are slower than that ends its own dump thread and pays a reconnect and a re-read for a pause that is its own normal behaviour: set this above the longest pause the run really takes and the connection is kept. Unset or `0` sends no statement at all and the source's global governs, exactly as before. A set value is at least `1000`, and the source's own unit is the second, so what it is told is this many milliseconds rounded **up** — never down, since the timeout that can cost anything is the one that ends a dump too early. It is a setting of this one connection: no other session on the source is touched |
| `LAZYVIEW_POSITION_PERSIST_MS` | `5000` | how often the binlog position is saved when nothing else is written |
| `LAZYVIEW_LOCK_HEARTBEAT_MS` | `5000` | period (minimum `1000`) of the leadership lock's own session: a `DO 1` and an ownership check on a connection of its own, from a task of its own — never on the binlog loop and never per binlog event. Also how fast a lost lock is noticed: two periods without an answered beat close every write gate. Nothing to do with `LAZYVIEW_HEARTBEAT_MS` above but the name (that one is the binlog heartbeat) |
| `LAZYVIEW_LOCK_LEASE_MS` | `20000` | the `wait_timeout` (minimum `2000`) the leadership lock's own session sets for itself: the server ends a session it has heard nothing from this long, and a MySQL named lock dies with its session. How long a lost node keeps the lock, so the main term of how long a replacement waits for it (see [duplicate instances](operations.md#duplicate-instances-and-hot-standby)). Must be at least `4 × LAZYVIEW_LOCK_HEARTBEAT_MS` — two periods to notice the beats have stopped and one more to confirm the lock on the way back have to end before the lease does, and startup refuses a combination that does not |

## Concurrent refreshes

Refreshes read the dirty units of a view in chunks from the source and write each chunk to every
target, several chunks and targets at once, on persistent connection pools: one read pool on the
source and one write pool per target (the source included). Each unit is in exactly one chunk
of a refresh, and a refresh finishes every write before the next one of the view starts, so no
older write lands after a newer one. Each chunk is written to a target as autocommit statements in
one key order shared by every writer, so concurrent chunks queue instead of deadlocking (a
transaction held every row lock of the chunk to its `COMMIT`, #331): the rows that vanished are
deleted by key and the changed and new rows upserted, or, for a view without a row key, the new
copies of each row value go in first and the surplus old copies are deleted one per copy by their
exact values (see
[internals](internals.md)), in statements of `LAZYVIEW_WRITE_BATCH_ROWS` rows and
`LAZYVIEW_WRITE_BATCH_BYTES` bytes. Tables without an index on the unit get one write at a time
per target. Errors of an overloaded or unreachable server (too many connections, lock wait
timeout, deadlock, lost connection, `LAZYVIEW_TARGET_TIMEOUT_MS`) are retried up to 3 times with
backoff and never lead to a rebuild. The server-code list behind that is the MySQL family's
(`is_transient`, [`src/source/mod.rs`](../src/source/mod.rs) — the deadlock 1213 and the lock-wait
timeout 1205 among its fourteen codes), and the PostgreSQL family's two write-conflict codes are
added beside that list at the retry's own predicate (`is_overload`,
[`src/supervisor.rs`](../src/supervisor.rs)), so a target write the PostgreSQL server deadlocked
(40P01) or answered with a serialization failure (40001) is repeated there too; what the statement
retry sees on a PostgreSQL target is those two codes, a lost backend and a timeout (#772). A write that
times out after its first statement began is killed (`KILL CONNECTION`, `pg_terminate_backend`
on a PostgreSQL target) and the target takes no further writes until the server no longer
lists it. See [design: refresh supervisor](design-supervisor.md).

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_SUPERVISOR` | `adaptive` | `adaptive` or `fixed`: concurrent refreshes (`adaptive` uses fixed limits until the adaptive limiter exists, and logs that at startup); `off`: one sequential refresh at a time on single connections (the engine before concurrent refreshes) |
| `LAZYVIEW_MAX_SOURCE_CONCURRENCY` | `4` | source reads at once (read pool size) |
| `LAZYVIEW_MAX_TARGET_CONCURRENCY` | `2` | writes at once per target, the source included (write pool size per target) |
| `LAZYVIEW_TARGET_<NAME>_MAX_CONCURRENCY` | | the same for one target (`SOURCE` for the source) |
| `LAZYVIEW_MAX_INFLIGHT_ROWS` | `200000` | rows read but not yet written to every target; no further chunk is read while more are in flight |
| `LAZYVIEW_CPU_WORKERS` | `min(4, max(1, cores/4))` | large diffs (4096 rows or 64k values) running off the async threads at once |
| `LAZYVIEW_MEMORY_BUDGET_BYTES` | the container's cgroup limit, else 1152 MiB or 3/8 of the host's RAM, whichever is less | the **total memory budget** every engine byte budget is derived from once at startup. A byte count (`96Mi`, `1G` too). Unset, the cgroup v2 limit (`memory.max`), else the v1 limit, else the historical constants **capped by the host's own memory** (`MemTotal × 3/8`, so a 1 GiB host budgets 384 MiB and a host of 3 GiB and above gets the full 1152 MiB). The value is **never capped when you set it**: a setting larger than the host's `MemTotal` is kept as set and costs one `WARN` at startup naming both numbers, because the operator knows the box. The startup log names the total, where it came from and the budgets it gave. What each budget is, what it bounds and how the total is split: [performance](performance.md#memory-what-is-bounded-and-by-what) |
| `LAZYVIEW_LAG_HOLD_MAX_MS` | `3600000` | how long the keys kept for ONE target that is behind are held before the bound sheds them and reports that target (`lazyview_lag_keys_dropped`; what that target is owed from then on is the whole view, which the streamed catch-up build fills — an operator's `UPDATE _lazyview SET rebuild = rebuild + 1` belongs to the next step, the target even that build never brought back is released and says so in its state row, see [metrics](operations.md#metrics)). The time counts from the moment the target fell behind, or from the last write or build that reached it. Once it has passed, one more attempt is made, and only if that fails too is the target given up. The saved position waits for a behind target's kept keys, so keep this below the source's binlog retention |
| `LAZYVIEW_LAG_OVER_BUDGET` | `pause` | what the lag bound does when a behind target passes its share of the lag budget: `pause` keeps the keys to the `LAZYVIEW_LAG_HOLD_MAX_MS` deadline and then sheds and reports, as above. `drop_refresh` (shed at once, answered by a bounded whole-view catch-up refresh) is refused at startup until that bounded catch-up exists; `pause` is the setting meanwhile, and it never holds the binlog reader |
| `LAZYVIEW_XA_HOLD_WAIT_MS` | `60000` | how long the rows a **prepared** XA transaction keeps may sit in memory while the [XA hold](performance.md#memory-what-is-bounded-and-by-what) is full, before the bound gives them up (`lazyview_xa_txn_shed_total`, `lazyview_xa_rows_dropped_total`). Nothing is kept once that budget is full, so this deadline does not protect memory: it decides how long a transaction that may still resolve is given before the views that read its tables pay one whole-view refresh each. `0` gives them up as soon as the pot is full. The binlog reader never waits for a prepared transaction, so the setting costs no lag for the rest of the instance; the saved position does wait for one, until it is an hour old ([XA transactions](views.md#xa-transactions)) |

The defaults of the two pool sizes are interim values; they become 8 and 4 with the adaptive
limiter. Neither is a throughput dial alone: **2 on each is the floor for a whole-view refresh to
be swept in chunks instead of read in one statement.** The sweep's pass S holds one permit of the
read pool for its whole pass (its cursor *is* that connection's open result set) and pass T holds
one permit of a target's endpoint for its pass, while every chunk op of the same run acquires a
permit of its own — so a pool of 1 on either side cannot host a sweep at all, the run would wait on
its own cursor. `Supervisor::sweep_permits` refuses the sweep in that case and the view is read
whole instead, which `lazyview_budget_decisions_total{kind="whole_pool_permits"}` counts
([`pool_permits`](../src/engine/sweep.rs)); the shipped defaults clear the floor, and setting a
pool to 1 buys a smaller read pool at the price of one view's whole peak per refresh
([performance](performance.md#what-is-not-bounded-yet)). Pooled connections take the same session
settings as the others (READ COMMITTED, the
[sql_mode](server-setup.md#sql_mode) lazyview uses) and close after 30 s idle. What the pools
cost in connections per server (the per-server counts and the build allowance):
[performance](performance.md#memory-what-is-bounded-and-by-what).

## Health and logging

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_HEALTH_ADDR` | `127.0.0.1:8080` | listen address of the health and metrics endpoint (also `/stats`, see [operations.md](operations.md#per-view-update-statistics)). `off` (or empty) disables it. Loopback by default, so a container or a pod that must be scraped from outside sets `0.0.0.0:8080` explicitly. An unspecified address (`0.0.0.0` or `[::]`) listens on IPv4 and IPv6 |
| `LAZYVIEW_HEALTH_TOKEN` | — | with it set, `/metrics` and `/stats` answer only to `Authorization: Bearer <token>`; `/livez`, `/healthz`, `/startupz`, `/readyz` and `/` stay open |
| `LAZYVIEW_HEALTH_TOKEN_FILE` | — | read the token from that file instead (see [Secrets](#secrets)) |
| `LAZYVIEW_LIVENESS_STALL_SECS` | `120` | `/livez` fails after this many seconds without engine progress. At least `30`, and at least 2 × the heartbeat in seconds + 10 (an idle source only wakes the engine with binlog heartbeats). With a warning, a value below 30 falls back to the default and a value below the heartbeat minimum is raised to it. The default also rises to that minimum when `LAZYVIEW_HEARTBEAT_MS` is above 55000 |
| `LAZYVIEW_LIVENESS_BOOT_STALL_SECS` | `900` | `/livez` limit while the engine boots (before the first binlog connect, also after a standby takes over); never lower than `LAZYVIEW_LIVENESS_STALL_SECS` |
| `LAZYVIEW_READY_DISCONNECT_GRACE_SECS` | `30` | `/readyz` tolerates a disconnected binlog stream this long |
| `LAZYVIEW_READY_REQUIRE_ALL` | `false` | `true`: a view in error makes `/readyz` fail |
| `RUST_LOG` | `info` | log filter, for example `debug` or `lazyview=debug,warn`. `info` logs lifecycle events and problems only. Engine events carry the target of their own module (`lazyview::engine::build`, `::stream`, …, `src/engine/`), so `lazyview::engine::stream=debug` turns on the binlog loop's own lines without the rest of the engine |
| `LAZYVIEW_LOG_FORMAT` | `text` | `json` writes one JSON object per line |
| `NO_COLOR` | — | set to anything to disable colored output (colors are only used on a terminal anyway) |
| `OTEL_CONFIG_FILE` | — (off) | the standard declarative-configuration file: its path is the switch *and* the config. Unset is off; the path of an existing readable file turns telemetry on and that file says everything; any other value is off with one `WARN`. See [OpenTelemetry](#opentelemetry) |

The endpoints are described in [operations](operations.md#health-endpoints).

* The token is compared without an early exit on the first differing byte, so a scraper cannot learn
  it one character at a time. A refusal is `401` with `WWW-Authenticate: Bearer realm="lazyview"`,
  and its body does not repeat the token. Set it when `/metrics` is reachable from outside the host:
  the metrics name your views, tables and error counts.

Before 0.2.0 the default was `0.0.0.0:8080` — v0.1.0 itself bound that address. An endpoint that
describes the workload should not be published by default, so from 0.2.0 it binds loopback.
Anything that scraped it from outside the container or the pod must set
`LAZYVIEW_HEALTH_ADDR=0.0.0.0:8080` (the Helm chart already does, through
`config.LAZYVIEW_HEALTH_ADDR`, and so does `deploy/k8s/base/config.env`).

## OpenTelemetry

Spans, opt-in, off by default, and with no bespoke name of our own anywhere in the surface: the
standard declarative-configuration variable `OTEL_CONFIG_FILE` is the switch *and* the config source
("why would we need explicit params if OTEL_CONFIG_FILE can have everything we need for otel").

| `OTEL_CONFIG_FILE` | effect |
|---|---|
| unset, empty or whitespace-only | off. No tracer provider and no exporter are ever built, and the instrumented paths are one atomic load each and allocate nothing — `tests/otel_off_free.rs` counts the allocations and fails if that stops being true |
| the path of an existing readable regular file | on, and **that file is the whole config**: resource, propagators, sampler, processors, exporters and limits all come from it |
| anything else (a missing path, a directory, an unreadable file) | off, with one `WARN` naming the variable and the path — never a failed start, never a panic |

| key | default | meaning |
|---|---|---|
| `file_format` | — (required) | the model version, `1.x`. Missing, or a major this build does not read, is off with one `WARN` |
| `disabled` | `false` | `true` is off, silently: that is what the operator asked for |
| `resource.attributes` | — | `[{name, value}]`, added to the resource |
| `resource.attributes_list` | — | `"k1=v1,k2=v2"`. The recommended file puts `${OTEL_RESOURCE_ATTRIBUTES}` here, which is how `service.name` and `service.instance.id` are carried |
| `propagator` | `tracecontext` | `tracecontext`, `baggage`; anything else is `WARN`ed and skipped, and `tracecontext` is always kept — the shared-core seam propagates W3C `traceparent` |
| `tracer_provider.sampler` | `always_on` | `always_on`, `always_off`, `trace_id_ratio_based{ratio}` (`arg` is accepted for `ratio`, `traceid_ratio` is an alias), `parent_based{root, remote_parent_sampled, remote_parent_not_sampled, local_parent_sampled, local_parent_not_sampled}` (the `_parented` / `_unsampled` spellings are aliases). A sampler this build does not have (`jaeger_remote`, …) is `WARN`ed and the SDK's own default is used. A ratio sampler with no fraction in `0..=1` refuses the file: sampling everything because the operator wrote 5% wrong is a cost and a privacy incident, not a fallback |
| `tracer_provider.enabled` | — | not a key of the 1.x model, but an operator who writes `false` means it: traces stay off |
| `tracer_provider.processors[]` | one batch `otlp_grpc` | `batch{exporter, schedule_delay, export_timeout, max_queue_size, max_export_batch_size}` and `simple{exporter}`, built with the SDK's own builders so the values land in the real processor. Durations are `5s`, `200ms` or a number of seconds; a float-formatted whole number is that many seconds (`30.0` is 30) and a true fraction is refused with one `WARN` naming the key — the model's fraction form is the string `"1.5s"`, which is accepted. Numbers read the
same in both `serde_json` feature sets the module is built under (the dev-only
`copyset-serde-compat` feature, run in CI, is the second one). A `tracer_provider` that names
processors and none of them usable is off with one `WARN`: falling back to the default exporter would
send spans to a collector nobody chose |
| `…exporter.otlp_grpc` | `endpoint` `http://localhost:4317`, `timeout` `10s` | `endpoint`, `headers` (`k1=v1,k2=v2`, **sent** as gRPC request metadata — see below), `timeout`, `insecure`. **gRPC only**: `otlp_http` and `otlp_http/json` are off with one `WARN`, as are `certificate`, `client_certificate` and `client_key` — the HTTP transport and TLS are not taken on for one signal |
| `…exporter.otlp_grpc.compression` | none | `none` is the only value this build exports with: the exporter crate is compiled without `gzip-tonic` and `zstd-tonic`, so `gzip` or `zstd` leaves telemetry off with one `WARN`, and any other name is `WARN`ed with exports going uncompressed |
| `…exporter.console` | — | one line per span on stdout |
| `tracer_provider.limits` | the SDK's defaults | `attribute_count_limit`, `event_count_limit`, `link_count_limit`, `event_attribute_count_limit` and `link_attribute_count_limit`, honoured as the SDK's span limits. `attribute_value_length_limit` is recognised and `WARN`ed: this SDK build has no such limit |
| `meter_provider`, `logger_provider` | — | recognised and reported as ignored, once each: each gets one `WARN` that it is not supported in this version |

Unknown optional keys and components are `WARN`ed and skipped, as the model asks; something *required*
that is missing (a processor with no exporter) is off with one `WARN`. Traces are the only signal
this build carries, so a file that leaves `tracer_provider` out — or names no processor it can use —
is off with one `WARN` rather than on with nothing to export through.

The recommended starting file is the Helm chart's
`deploy/helm/lazyview/files/otel-config.example.json`, and it is the fixture the reader's own tests
read, so the file you deploy is the file CI checks:

```json
{
  "file_format": "1.2",
  "resource": {
    "attributes_list": "${OTEL_RESOURCE_ATTRIBUTES}"
  },
  "propagator": ["tracecontext", "baggage"],
  "tracer_provider": {
    "sampler": "always_on",
    "processors": [
      {
        "batch": {
          "schedule_delay": "5s",
          "export_timeout": "30s",
          "max_queue_size": 2048,
          "max_export_batch_size": 512,
          "exporter": {
            "otlp_grpc": {
              "endpoint": "${OTEL_EXPORTER_OTLP_ENDPOINT:-http://localhost:4317}",
              "timeout": "10s"
            }
          }
        }
      }
    ],
    "limits": {
      "attribute_count_limit": 128,
      "event_count_limit": 128,
      "link_count_limit": 128
    }
  }
}
```

JSON is the encoding this build reads — the model's own, and a strict subset of YAML 1.2, so anything
the model has to say is sayable, and no YAML parser (maintained or otherwise) enters the tree for
syntax this configuration never uses.

Two limits fall out of how the exporter crate is built, and both are worth knowing before you write
an endpoint:

* **No TLS on the wire.** No TLS feature is compiled into the exporter, so an `https://` endpoint
  cannot be built: telemetry stays off with one `WARN` naming the endpoint. Since a scheme-less
  endpoint without `insecure` is read as `https://` (`insecure: true` is what reads it as `http://`),
  the way to a collector that speaks TLS is a collector or gateway you reach in the clear — the
  endpoint lazyview dials is plaintext, and TLS is terminated there.
* **No compression**, for the same reason (see the table's `compression` row).

The file's `headers` are **sent**: each pair becomes gRPC request metadata on every export
(`grpc_metadata` in `src/otel.rs`, handed to the exporter's `WithTonicConfig::with_metadata`), which
is why `Cargo.toml` names `tonic` directly at the version the exporter already resolves —
`WithTonicConfig` takes a `tonic::metadata::MetadataMap`, and that type cannot be spelled without the
name. A pair this transport cannot carry (a name that is not a valid HTTP field name, a value with a
control character) is dropped with one `WARN` naming the **header**, never its value — a header value
is a credential, so no value of yours reaches the log.

What the export itself costs the tree is said plainly, because an audit reads the lock, not this
page's prose: `Cargo.toml` names the four official SDK crates at 0.33.1 and the `grpc-tonic` exporter
pulls their gRPC set in transitively — `opentelemetry-proto`, `tonic`, `tonic-prost`, `tonic-types`,
`prost`, `prost-derive`, `prost-types`, `tokio-stream`, `futures-executor`, `hyper-timeout`,
`itertools`, `pin-project`, `pin-project-internal`, `portable-atomic`, `ppv-lite86`, `rand_chacha`,
`sync_wrapper`, `zerocopy` and `zerocopy-derive` — 23 names new to `Cargo.lock` (`rand` and
`rand_core` appear at a second, older version as well). They compile in every build: there is no
`otel` feature to build them out, and `OTEL_CONFIG_FILE` is a runtime switch, not a compile-time one.

### `${…}` substitution, and what else the environment does

The reader resolves references inside the file, and that is the only environment access anywhere in
the module: `${NAME}`, `${env:NAME}` and `${NAME:-default}`, with `$$` for a literal `$`. An unset
name with no default is empty. Substitution happens in **values only, never in a key** — the
environment must not be able to rename a section — and a value stays one string, so a value carrying
`:` or a newline cannot add a member to the document.

**When the file is set, no other `OTEL_*` variable is consulted** — which surprises people who arrive
with a collector setup that worked for another language's SDK, so it is worth saying plainly.
Identity travels *through the file*: `attributes_list: ${OTEL_RESOURCE_ATTRIBUTES}` and
`endpoint: ${OTEL_EXPORTER_OTLP_ENDPOINT:-http://localhost:4317}` are exactly why the recommended file
looks the way it does. Every value the SDK is given is named by the builder call that takes it, which
is why the flat `OTEL_BSP_*` and `OTEL_EXPORTER_OTLP_*` names change nothing about the queue, the
delay, the batch size, the endpoint or the timeout. The few names the SDK still resolves inside
itself, each for a knob this build cannot set programmatically, are here with exactly what they do:

| variable | effect, with the file set |
|---|---|
| `OTEL_EXPORTER_OTLP_HEADERS` (and `OTEL_EXPORTER_OTLP_TRACES_HEADERS`) | the SDK appends these to the request **in addition to** the file's `headers`. For a name both set, both values go out: the variable can add a header, never remove or replace one the file wrote |
| `OTEL_EXPORTER_OTLP_COMPRESSION` (and `…_TRACES_COMPRESSION`) | consulted only when the file names no compressor — and in this build it cannot turn compression on either way |
| `OTEL_EXPORTER_OTLP_INSECURE` (and `…_TRACES_INSECURE`) | nothing: the SDK consults it only for an endpoint without a scheme, and the reader hands it one that always has one (`http://` with `insecure: true`, `https://` without) |
| `OTEL_BSP_MAX_QUEUE_SIZE`, `OTEL_BSP_SCHEDULE_DELAY`, `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` | nothing: all three are always given to the SDK's builder, the file's own values or the model's defaults. A test pins it |
| `OTEL_BSP_EXPORT_TIMEOUT` | nothing, and neither does the file's `export_timeout`: the thread-based batch processor this build uses has no export-timeout knob (the setter sits behind the SDK's experimental async-runtime feature). An export is bounded by the exporter's own `timeout`, and a forced flush by the processor's own 5 s wait |
| `OTEL_BSP_MAX_CONCURRENT_EXPORTS` | nothing: that processor exports serially, so the value is read and ignored |

### Two deliberate deviations from the specification

1. The specification has the loader return an error for a missing or unreadable config file. Here it
   is off with one `WARN` and a normal start (`gate` in `src/otel/config.rs`): telemetry must never be
   able to stop a pipeline.
2. The specification's model is larger than this build reads: only the keys in the table above are
   implemented, and everything else is warn-and-skip rather than an error — except the components the
   table marks, where something required cannot be carried and traces stay off.

The resource carries `service.name` (the file's, or `lazyview`), `service.version` (the crate version,
unless the file sets it), `lazyview.source.server` (the source's server identity — a name, never a
DSN), whatever `resource` says, plus `telemetry.sdk.*`. Nothing in the telemetry path reads
`LAZYVIEW_INSTANCE_ID`: that variable names the saved position row, the single-active-instance named
lock and the fence counter, and it is not telemetry's to use.

### What is traced

Spans, one per unit of work, with the attributes a backend groups on. `lazyview.binlog.*` are opened
by the binlog reader ([`src/binlog/stream.rs`](https://github.com/kirmorozov/lazyview/blob/main/src/binlog/stream.rs));
the rest by the engine and the coordinator.

| span | one per | attributes |
|---|---|---|
| `lazyview.binlog.read_batch` | the events read between two flushes | `lazyview.source.position`, `lazyview.source.flavor` |
| `lazyview.binlog.transaction` | one source transaction read | `lazyview.source.position`, `lazyview.source.gtid`, `lazyview.events`, `lazyview.rows` |
| `lazyview.view.flush` | one engine flush | `lazyview.epoch`, `lazyview.links`, `lazyview.outcome` |
| `lazyview.view.refresh` | one view brought up to date | `lazyview.view.id`, `lazyview.view.name`, `lazyview.mode`, `lazyview.keys`, `lazyview.targets`, `lazyview.forced`, `lazyview.links`, `lazyview.outcome` |
| `lazyview.target.write_batch` | one batch of statements to one target | `lazyview.target.name`, `lazyview.rows`, `lazyview.keys`, `lazyview.outcome` |
| `lazyview.position.persist` | one save of the replay position | `lazyview.epoch`, `lazyview.source.position`, `lazyview.outcome` |
| `lazyview.epoch.takeover` | one leadership takeover | `lazyview.epoch`, `lazyview.outcome` |

`lazyview.outcome` is `success` or `error`; the class of the failure — `timeout`, `target`, `meta`,
`connect`, `flush`, `refresh` — goes into the span's status, which a failing span sets to error with
that description, so a dashboard counts failures without matching on message text.

**No span carries anything a customer wrote.** Attribute values are names, ids, counts, positions and
outcomes: never a row value, never a key, never a statement, never a DSN or a credential. `Span::fail`
takes a `&'static str` error class (`"timeout"`, `"target"`, `"meta"`) rather than an error's text for
exactly that reason.

A flush and a refresh **link** the source transactions whose rows they merged, they are not parented
by them: `N` transactions merge into one delivery, and a parent–child relation would make a span of
one row event the ancestor of everything that row ever touched. A batch links at most
`otel::MAX_LINKS` (16) of them, which is why the parents live on the reader (one per transaction) and
in a capped sidecar in the engine rather than in the dedup core's pending-key entry.

Telemetry never breaks the pipeline: a file that is missing, unreadable, malformed or full of
components this build does not have leaves telemetry off with one `WARN`, and an export that fails
afterwards is counted (`otel::export_errors()`; that counter is not on `/metrics`) and `WARN`ed about
at most once a minute. The last spans are flushed on the exit path, bounded
by 3 s so a collector that has gone cannot hold a shutdown open.

### Why an embedder sees the same traces

[lazy-wire-fire](https://github.com/kirmorozov/lazy-wire-fire) does not copy this code: it takes the
crate as a git dependency pinned to one rev, with `default-features = false` plus `otel-otlp` (and
`testkit` for its tests). The binlog reader and the telemetry module it runs are this crate's own
code at that rev, so a fix to shared code lands here first and lazy-wire-fire bumps its pin. The
`traceparent` of a source transaction is stamped **inside the reader**, at read time, and handed out
by `BinlogReader::tx_parent()`: the same reader stamps it for the embedder, and the delivery it
later merges those rows into can link back to the transaction — in the same process or another one.
The telemetry module reads no `LAZYVIEW_*` variable and imports nothing outside `src/otel.rs` and
`src/otel/**`: what the host knows (the resolved config file, the service name and version, the
source's identity, and the instrumentation scope that names its spans and attributes) arrives as
parameters of `otel::init`, which is how lazy-wire-fire feeds its own — its switch is the standard
`OTEL_CONFIG_FILE`, which the host reads and hands to `otel::gate`, so it stays on that host's side
of the seam.

### Prometheus, and the other two signals

`/metrics` is untouched: it stays the pull-based Prometheus endpoint it always was (see
[health and logging](#health-and-logging)), and it does not depend on this switch. lazyview exports
traces only: `OTEL_METRICS_EXPORTER` and `OTEL_LOGS_EXPORTER` are not read by this build, and nothing
from the OTel path is registered with `/metrics`. For Kubernetes, see
[kubernetes → OpenTelemetry](kubernetes.md#opentelemetry).

## TLS

`LAZYVIEW_TLS` sets the mode for the source and, unless a target sets `LAZYVIEW_TARGET_<NAME>_TLS`,
for every target.

| mode | aliases | effect |
|---|---|---|
| `disabled` | `off`, `false` | no TLS (the default) |
| `required` | `require`, `on`, `true` | encrypted, the server certificate is not checked |
| `verify-full` | `verify-identity`, `verify_identity` | the certificate chain and the host name are checked |
| `verify-ca` | `verify_ca` | accepted, but currently works like `verify-full` (see below) |

* `required` works with the certificates MySQL generates by itself. Those carry no host name, so
  they can never be verified.
* `verify-full` trusts the public CAs out of the box: the Mozilla root certificates are compiled
  into the binary. The container's `/etc/ssl/certs` is not used.
* For a private or managed CA (corporate, AWS RDS / Aurora, Azure, Cloud SQL), point
  `LAZYVIEW_TLS_CA` at its PEM bundle. Without an explicit
  `LAZYVIEW_TLS` this implies `verify-full`. A missing file is reported at startup.
* `verify-ca` (check the chain, skip the host name) does not work yet: the MySQL driver's host-name
  override has no effect with the current TLS library, so the host name is still checked. Use
  `required`, or a certificate that names the host you connect to.
* A failed handshake ends with `TLS to source database at host:port failed`, followed by these
  options.
* Without TLS, accounts that use `caching_sha2_password` (the MySQL 8 default) still work: the
  driver fetches the server's RSA public key and sends the password encrypted with it. This needs
  `caching_sha2_password_auto_generate_rsa_keys=ON`, the server default.
* MariaDB 10.11 offers no TLS unless certificates are configured on the server
  (`have_ssl=DISABLED`).
* A connection whose TLS is off and whose server is not on this host logs one `WARN` at startup, per
  endpoint, naming the variable that turns TLS on:

  ```
  WARN source: db.example.com connects without TLS; set LAZYVIEW_TLS=required (or verify-full) to keep credentials and data off the wire
  ```

  (A target's line starts `target analytics: …` and names `LAZYVIEW_TARGET_ANALYTICS_TLS`.)
  Loopback and unix-socket endpoints are silent (nothing crosses the wire), and one line per endpoint
  per start, never per reconnect: an internal network is a legitimate choice, so this informs and
  changes nothing else. `LAZYVIEW_TEST_*` role DSNs are not warned about; they point at the same
  server as the source.

### Managed databases (RDS, Aurora, Azure, Cloud SQL)

Download the provider's CA bundle, mount it into the container and point `LAZYVIEW_TLS_CA` at it.
For Amazon RDS and Aurora:

```sh
curl -fsSLo global-bundle.pem https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem
docker run -d --name lazyview --restart unless-stopped \
  -v "$PWD/global-bundle.pem:/certs/global-bundle.pem:ro" \
  -e LAZYVIEW_TLS_CA=/certs/global-bundle.pem \
  -e LAZYVIEW_HOST=mydb.abc123.eu-west-1.rds.amazonaws.com \
  -e LAZYVIEW_USER=lazyview \
  -e LAZYVIEW_PASSWORD='change-me' \
  -e LAZYVIEW_DATABASE=app \
  ghcr.io/kirmorozov/lazyview:edge
```

Connect to the instance or cluster endpoint whose name is in the certificate. The container runs
as uid 65532, so the file must be readable by that user.
