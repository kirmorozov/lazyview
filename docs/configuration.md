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
| setup | `lazyview setup`, at install and at upgrade | DDL on lazyview's own tables, `INSERT` and `UPDATE` on `_lazyview_status` (the instance lock and fencing epoch), plus the `SELECT` rights that let it plan the definitions. With the definitions in a schema of their own, `CREATE`, `ALTER` and `INDEX` there too: that schema holds `rebuild`, which the setup run widens to a counter |
| control | whoever writes the definitions (the service never does) | `SELECT`, `INSERT`, `UPDATE`, `DELETE` on `_lazyview` — the definitions, `enabled`, `targets`, and rebuild requests (`SET rebuild = rebuild + 1`) |
| consumption | the operations run | `SELECT` on `_lazyview` (that is all it needs there: it writes no column of it), DML on the status tables, `SELECT` on the sources its views read, DDL for its own view tables, one `CREATE TABLE IF NOT EXISTS` for the commit fence when it is absent, and `REPLICATION SLAVE` / `REPLICATION CLIENT` where it reads the binlog |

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
| `LAZYVIEW_HOST` | unset | source host name or IP address (IPv6 without brackets is fine) |
| `LAZYVIEW_PORT` | `3306` | source TCP port |
| `LAZYVIEW_USER` | `root` | user name |
| `LAZYVIEW_PASSWORD` | unset | password; may hold a [reference](#secrets) instead of the value |
| `LAZYVIEW_PASSWORD_FILE` | unset | read the password from that file instead of the environment: the file's content, one trailing newline trimmed (see [Secrets](#secrets)) |
| `LAZYVIEW_DATABASE` | unset; required with `LAZYVIEW_HOST` | the schema lazyview works in: it holds the metadata tables and the views, and `_lazyview` unless `LAZYVIEW_DEFINITIONS_DATABASE` names another schema |
| `LAZYVIEW_DSN` | unset | alternative to the source connection fields above: `mysql://user:pass@host:3306/app` (`mariadb://` is accepted too). Takes precedence when set |
| `LAZYVIEW_DEFINITIONS_DATABASE` | unset | the schema that holds `_lazyview`, the definitions table, for the setup where the definitions are owned by a migration tool or a DBA role. Unset or empty (both read as unset, `from_lookup_with_mem_read` in [`src/config.rs`](../src/config.rs)) it is the schema of `LAZYVIEW_DSN` / `LAZYVIEW_DATABASE` — the simple setup, unchanged (the fallback in `start`, [`src/engine/startup.rs`](../src/engine/startup.rs)). A definitions schema the setup run was not pointed at is not created there, and the operations run then refuses to start with exit `2`, naming the setup run (`SetupRequired`, [`src/meta.rs`](../src/meta.rs); `main`, [`src/main.rs`](../src/main.rs)). The service account then needs `SELECT` there and nothing else, and it holds no DDL there: the migrations of `_lazyview` are the setup account's, run by `lazyview setup`. The status tables, the commit fence, `_lazyview_overview` and the view tables stay in the service's own schema. Grants: [server setup](server-setup.md#definitions-in-a-schema-of-their-own) |
| `LAZYVIEW_TLS` | `disabled` | `disabled`, `required`, `verify-ca`, `verify-full` (see [TLS](#tls)) |
| `LAZYVIEW_TLS_CA` | unset | PEM file with the CA certificates to trust; implies `verify-full` when `LAZYVIEW_TLS` is not set |
| `LAZYVIEW_READ_DSN` | unset | the optional **read endpoint**: a second server that the source read batches (the lookups, the refresh reads, the build's one big `SELECT`) run on, typically a replica of the source. The binlog stream, the metadata tables, writer-side startup checks and every write stay on `LAZYVIEW_DSN`. Unset, no second endpoint is opened at all and the query role is `LAZYVIEW_DSN` itself. The separate `LAZYVIEW_READ_*` fields below assemble the same DSN through `connection` and `assemble` ([`src/config.rs`](../src/config.rs)) |
| `LAZYVIEW_READ_HOST` | unset | read endpoint host; with `LAZYVIEW_READ_DATABASE` set, the separate fields assemble a DSN |
| `LAZYVIEW_READ_PORT` | `3306` | read endpoint TCP port |
| `LAZYVIEW_READ_USER` | `root` | read endpoint user name |
| `LAZYVIEW_READ_PASSWORD` | unset | read endpoint password; may hold a [reference](#secrets) |
| `LAZYVIEW_READ_PASSWORD_FILE` | unset | file containing the read endpoint password or a reference (see [Secrets](#secrets)) |
| `LAZYVIEW_READ_DATABASE` | unset; required with `LAZYVIEW_READ_HOST` | read endpoint schema |
| `LAZYVIEW_READ_TLS` | `disabled`; inherits `LAZYVIEW_TLS` when set | the read endpoint's TLS mode, the modes of `LAZYVIEW_TLS` |
| `LAZYVIEW_READ_TLS_CA` | unset; inherits `LAZYVIEW_TLS_CA` | the read endpoint's CA file; implies `verify-full` when no TLS mode is set at either level |
| `LAZYVIEW_READ_MAX_LAG_MS` | `5000` ms | with a read endpoint: the server-side position wait for one read batch, rounded up to whole seconds; the client read bound adds a `1000` ms cancellation allowance. A failed wait fails the read attempt (retried like any other source read failure) — never a silent stale read. Must be greater than `0` when `LAZYVIEW_READ_DSN` is set |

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
  wait of `LAZYVIEW_READ_MAX_LAG_MS`) is refused at connect, not read unchecked. For a non-Galera
  endpoint, the pre-flight runs the GTID wait with timeout `0` — `WAIT_FOR_EXECUTED_GTID_SET` on
  MySQL and Percona, `MASTER_GTID_WAIT` on MariaDB — so the wait, GTID state and grants are answered
  in the server's own words. On MySQL and Percona `gtid_mode` must be `ON`; a non-Galera MariaDB
  endpoint requires `gtid_strict_mode=ON`. Galera needs the provider's `wsrep_sync_wait` guard (set
  to `1` on the read session); MySQL/Percona Galera, PXC included, also requires
  `wsrep_gtid_mode=ON`, while MariaDB Galera checks its readable `gtid_binlog_state` instead. A
  Group Replication member must be `ONLINE`. The startup line says `reads run on <endpoint> (N ms
  bound); the stream, the metadata and every write stay on the source`.

## Secrets

A password never has to be an environment value. Each password input accepts two variables, and the
password field of a DSN accepts a reference too:

| input | meaning |
|---|---|
| password value | the value itself, or a reference below |
| password file | a file to read: its content is the value, or a reference below |
| DSN password field | the same references, percent-encoded like any other DSN character |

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
with the prefix `LAZYVIEW_TARGET_<NAME>_`. PostgreSQL targets **17–19** are supported: use a
`postgres://` target DSN (the separate `HOST` / `PORT` / `DATABASE` fields assemble a MySQL URL; see
[server setup](server-setup.md#postgresql-as-a-target)):

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_TARGET_<NAME>_DSN` | unset | alternative to the separate variables; a `postgres://` DSN selects a PostgreSQL target |
| `LAZYVIEW_TARGET_<NAME>_HOST` | unset | target host name or IP address |
| `LAZYVIEW_TARGET_<NAME>_PORT` | `3306` | target TCP port |
| `LAZYVIEW_TARGET_<NAME>_USER` | `root` | target user name |
| `LAZYVIEW_TARGET_<NAME>_PASSWORD` | unset | target password; may hold a [reference](#secrets) |
| `LAZYVIEW_TARGET_<NAME>_PASSWORD_FILE` | unset | file containing the target password or a reference (see [Secrets](#secrets)) |
| `LAZYVIEW_TARGET_<NAME>_DATABASE` | unset; required with `LAZYVIEW_TARGET_<NAME>_HOST` | target schema the views are created in |
| `LAZYVIEW_TARGET_<NAME>_TLS` | `disabled`; inherits `LAZYVIEW_TLS` when set | TLS for this target; the source's mode applies when unset |
| `LAZYVIEW_TARGET_<NAME>_TLS_CA` | unset; inherits `LAZYVIEW_TLS_CA` | target CA file; the source's CA applies when unset |
| `LAZYVIEW_TARGETS` | dynamic: discovered-targets | comma-separated target names. When unset, every `LAZYVIEW_TARGET_<NAME>_DSN` or `_HOST` variable defines a target |
| `LAZYVIEW_TARGET_TIMEOUT_MS` | `60000` ms | upper bound for one target write round trip (minimum `1000`), and for each small metadata/control-store statement. Build and swap statements, long source reads and fences use answer probes: once a fresh connection gets through the 10 s connect bound, a slow statement may continue while the peer answers; a peer that stops answering fails that operation. The metadata role instead bounds each round trip on its own connection: position saves, state rows, definitions reads and start checks that do not answer within this bound are retried on a new connection, even when fresh connections still answer. See [targets](views.md#targets-one-source-many-servers). |
| `LAZYVIEW_TARGET_LOCK_WAIT_MS` | `5000` ms | bound on one row-lock wait of a target write session (minimum `1000`). It is set on target write connections only (MySQL `innodb_lock_wait_timeout` / PostgreSQL `lock_timeout`); source, read-pool, probe, sweep, declared-index DDL and swap sessions keep their own lock waits. A server answer `1205` / `55P03` is lock contention, not a lost connection |
| `LAZYVIEW_PLAN_TIMEOUT_MS` | `10000` ms | upper bound for planning one definition (minimum `1` ms). Planning runs off the binlog loop; a definition that takes longer goes into error (``planning took longer than 10 s; simplify the definition or raise LAZYVIEW_PLAN_TIMEOUT_MS``) and is not planned again until it changes, its rebuild counter is bumped (`rebuild = rebuild + 1`), or lazyview restarts |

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
| `LAZYVIEW_START_MODE` | `resume` | `resume`: continue from the saved binlog position and reuse existing tables, except a view kept in full mode, which is built from a whole read at startup instead. `rebuild`: rebuild every view, then stream from the current position. `once`: rebuild every view, also those already built, and exit (code `1` if any failed). See [start modes](operations.md#start-modes). Starting with `rebuild` once, by hand, is also what a lost read position tells the operator to run: that is the one case where a rebuild is the operator's decision and never a setting's (`LAZYVIEW_ON_MISSING_BINLOG`, [restart and resume](operations.md#restart-and-resume)) |
| `LAZYVIEW_SYNC` | `true` | **Deprecated (one release): `false` is an alias of the `lazyview setup` command** — it logs a WARN and does what the setup run does: create or migrate lazyview's own tables, validate every enabled definition, log its mode and its access plan, and compare each plan's fingerprint with the one stored in `_lazyview_state.access`: per (view, target) it logs `access same`, `access changed (stored X, now Y)` or `access new (no state)`. A change is logged, not an error — the exit code is `1` only for invalid definitions, so this works as a CI check. It takes the instance lock first: next to a running instance, give it another `LAZYVIEW_INSTANCE_ID` (for example `ci`). Write `lazyview setup` (with the setup account) instead; see [the two runs](operations.md#the-two-runs) |
| `LAZYVIEW_FULL_REFRESH_MS` | `600000` ms (10 min) | Routine rebuilds of the same full-mode view start at most once per interval, measured from the previous rebuild's start; if no rebuild has started in this run, the next routine rebuild is eligible immediately. A change marks the view stale; it does not refresh an idle view on a timer. The same limit applies to incremental views whose affected rows are unknown, such as a cascading foreign key (see [foreign keys](views.md#foreign-key-cascades)). A value below `600000` ms logs one WARN at startup (600000 ms itself does not); the value is kept exactly as set, never clamped or refused, and `0` still rebuilds as soon as possible. On a resume start, a full-mode view is built from a whole read rather than resumed; while it merely waits for its refresh slot, its deferred changes do not hold the engine's saved position, and its own `/stats` `since` shows them until the rebuild goes live |
| `LAZYVIEW_DROP_REMOVED` | `true` | drop the tables of removed or disabled definitions and of removed targets. `false` keeps them (no longer maintained). Tables lazyview did not create are never dropped |
| `LAZYVIEW_ON_MISSING_BINLOG` | `fail` | the source no longer has the position the stream would resume from — on the MySQL family, the saved binlog file was purged from it: `fail` exits with an error, `rebuild` rebuilds every view from the source's current position. It is the **one** knob for the MySQL family and, in development, the PostgreSQL source path — there is no `LAZYVIEW_ON_MISSING_SLOT`. In the development path, on a PostgreSQL source the position a stream resumes from is the WAL its replication slot pins, so a position that cannot be resumed from there is a slot the server invalidated, one that was dropped, or one restored ahead of the saved cursor, and every one of those is the same `fail` stop — one line naming the slot and what the server said (the cause with the position nothing can be streamed from again, or both positions when the slot was moved ahead), with the views untouched, no slot made or moved, the saved cursor where it was, and no rebuild lazyview takes on its own ([`ResumeVerdict`](../src/pgsrc/slot.rs) has no rebuild arm; `admission`, [`src/pgsrc/slot.rs`](../src/pgsrc/slot.rs), is its one gate, and [restart and resume](operations.md#restart-and-resume) is the play). `rebuild` is refused as a configuration error (exit `2`) for a PostgreSQL source ([`check_missing_binlog`](../src/config.rs)): continuing past a slot lazyview neither made nor moved is the operator's call, not a config default's, and the way to make that call is to start ONCE with `LAZYVIEW_START_MODE=rebuild`, which stays allowed. PostgreSQL source support is **in development**, not a user-facing configuration on main: a `postgres://` source DSN is refused in a normal build. |
| `LAZYVIEW_INSTANCE_ID` | `default` | names the saved position in `_lazyview_status` and the lock that lets only one instance per schema and id be active (see [duplicate instances](operations.md#duplicate-instances-and-hot-standby)) |
| `LAZYVIEW_SERVER_ID` | dynamic: random-server-id | replica server id, random in [2^30, 2^31) by default. Set it if your topology needs fixed ids. Must not be `0` and must be unique among the server's replicas |

## Tuning

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_BATCH_WINDOW_MS` | `200` ms | de-duplication window: how long changed units are collected before a refresh |
| `LAZYVIEW_BATCH_MAX_KEYS` | `50000` keys | flush earlier when this many unit keys are buffered |
| `LAZYVIEW_QUERY_CHUNK` | `1000` keys | unit keys per refresh or lookup query (must be greater than `0`) |
| `LAZYVIEW_WRITE_BATCH_ROWS` | `500` rows | rows per multi-row `INSERT` into a view table |
| `LAZYVIEW_WRITE_BATCH_BYTES` | dynamic: write-batch-bytes = `4194304` bytes | estimated bytes per `INSERT` or `DELETE` statement into a view table (at least `1024`), capped at half of each server's `max_allowed_packet`. A row larger than that is written alone. Statements also stay under 60,000 placeholders |
| `LAZYVIEW_BUILD_CONCURRENCY` | `2` builds | view builds running at once; each holds one source connection plus one per target |
| `LAZYVIEW_SWAP_LOCK_WAIT_S` | `5` s | how long one try of the online rebuild's shadow-table swap waits for the view table's metadata lock (MySQL `lock_wait_timeout` / PostgreSQL `lock_timeout`, set on the swap's own statements only), a bounded number of tries. A swap that cannot get the lock is reported at WARN and left to the next full rebuild: the process does not fail, the view is not marked broken, and the live table stays serving its readers. It is never retried on the binlog loop. Every other statement keeps the general session table-lock wait of 60 s (`SET SESSION lock_wait_timeout`) |
| `LAZYVIEW_VISIBILITY_DELAY_MS` | `20` ms | fallback wait before reading the sources when no exact visibility check is available: Oracle MySQL with GTIDs off and `binlog_order_commits=OFF`, or when lazyview cannot write `_lazyview_fence` (both logged as a warning). Unused otherwise |
| `LAZYVIEW_HEARTBEAT_MS` | `5000` ms | replication heartbeat period (minimum `100`); 3 × this (at least 15 s) with nothing received from the source marks the binlog connection dead (see [metrics](operations.md#metrics)) |
| `LAZYVIEW_NET_WRITE_TIMEOUT_MS` | `0` ms (unset) | how long a MySQL-family source waits on a **blocked write to the binlog dump connection** before it ends the dump thread. The source takes that timeout from the *session* of the connection the dump was requested on, so lazyview sets it there: one `SET SESSION net_write_timeout = <seconds>` on the replication connection, immediately before it asks for the dump ([`BinlogReader::connect_session`](../src/binlog/stream.rs)). What the setting has to outlast is one flush writing its batch to the targets while the binlog read-ahead queue is full — past that queue's bounds nothing is read from the stream until the flush is through, and the source's dump thread sits blocked in its write all that time (see [metrics](operations.md#metrics)). A target write attempt is bounded by `LAZYVIEW_TARGET_TIMEOUT_MS` (with the statement retry policy), and how much a flush owes its slowest target is what `LAZYVIEW_BATCH_MAX_KEYS` and `LAZYVIEW_WRITE_BATCH_ROWS` / `LAZYVIEW_WRITE_BATCH_BYTES` make big. The MySQL family's global is 60 s, so a run whose targets are slower than that ends its own dump thread and pays a reconnect and a re-read for a pause that is its own normal behaviour: set this above the longest pause the run really takes and the connection is kept. Unset or `0` sends no statement at all and the source's global governs, exactly as before. A set value is at least `1000`, and the source's own unit is the second, so what it is told is this many milliseconds rounded **up** — never down, since the timeout that can cost anything is the one that ends a dump too early. It is a setting of this one connection: no other session on the source is touched |
| `LAZYVIEW_POSITION_PERSIST_MS` | `5000` ms | how often a changed position is saved when changes touch tables a view reads (and when the status row owes a set rewrite or a GTID seed is waiting to be attached). Transactions that touch no table any view reads do not arm a save; their position still moves on an idle backstop of `max(12 × this interval, 60 s)` |
| `LAZYVIEW_LOCK_HEARTBEAT_MS` | `5000` ms | period (minimum `1000`) of the leadership lock's own session: a `DO 1` and an ownership check on a connection of its own, from a task of its own — never on the binlog loop and never per binlog event. Also how fast a lost lock is noticed: two periods without an answered beat close every write gate. Nothing to do with `LAZYVIEW_HEARTBEAT_MS` above but the name (that one is the binlog heartbeat) |
| `LAZYVIEW_LOCK_LEASE_MS` | `20000` ms | the `wait_timeout` (minimum `2000`) the leadership lock's own session sets for itself: the server ends a session it has heard nothing from this long, and a MySQL named lock dies with its session. How long a lost node keeps the lock, so the main term of how long a replacement waits for it (see [duplicate instances](operations.md#duplicate-instances-and-hot-standby)). Must be at least `4 × LAZYVIEW_LOCK_HEARTBEAT_MS` — two periods to notice the beats have stopped and one more to confirm the lock on the way back have to end before the lease does, and startup refuses a combination that does not |

## Concurrent refreshes

Refreshes read the dirty units of a view in chunks from the source and write each chunk to every
target, several chunks and targets at once, on persistent connection pools: one read pool on the
source and one write pool per target (the source included). Each unit (or partial key in a partial
cursor) is in exactly one chunk of its cursor, and a refresh finishes every write before the next
one of the view starts, so no older write lands after a newer one. The unit cursor runs before each
partial-key cursor; different cursors can cover the same rows, so the later cursor waits for the
earlier cursors' writes (#1005). Each chunk is written to a target as autocommit statements in
one key order shared by every writer, so concurrent chunks queue instead of deadlocking (#331): no
transaction holds every row lock of the chunk until `COMMIT`, and each statement releases its locks
at once. The rows that vanished are deleted by key and the changed and new rows upserted, or, for a
view without a row key, the new copies of each row value go in first and the surplus old copies are
deleted one per copy by their exact values (see [internals](internals.md)), in statements of
`LAZYVIEW_WRITE_BATCH_ROWS` rows and `LAZYVIEW_WRITE_BATCH_BYTES` bytes. Tables without an index on
the unit get one write at a time per target. Errors of an overloaded or unreachable server (too many
connections, lock wait timeout, deadlock, lost connection, `LAZYVIEW_TARGET_TIMEOUT_MS`) are retried
up to 3 times with backoff and never lead to a rebuild. The retryable list is the MySQL family's
(`is_transient`, [`src/source/mod.rs`](../src/source/mod.rs) — the deadlock 1213 and the lock-wait
timeout 1205 among its fourteen codes), plus PostgreSQL's lost backends and write-conflict codes at
the retry's own predicate (`is_overload`, [`src/supervisor.rs`](../src/supervisor.rs)): 40P01, 40001
and 55P03. An answered lock conflict (MySQL 1205/1213; PostgreSQL 55P03/40P01/40001) is statement
contention on a live connection: the retry keeps the same connection and permit instead of taking
the zombie fence (#1005). A write that times out after its first statement began is killed
(`KILL CONNECTION`, `pg_terminate_backend` on a PostgreSQL target) and the target takes no further
writes until the server no longer lists it. See [design: refresh supervisor](design-supervisor.md).

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_SUPERVISOR` | `adaptive` | `adaptive` or `fixed`: concurrent refreshes (`adaptive` uses fixed limits until the adaptive limiter exists, and logs that at startup); `off`: one sequential refresh at a time on single connections (the engine before concurrent refreshes) |
| `LAZYVIEW_MAX_SOURCE_CONCURRENCY` | `4` reads | source reads at once (read pool size) |
| `LAZYVIEW_MAX_TARGET_CONCURRENCY` | `2` writes | writes at once per target, the source included (write pool size per target) |
| `LAZYVIEW_TARGET_<NAME>_MAX_CONCURRENCY` | `1` write (registry default); effective fallback is `LAZYVIEW_MAX_TARGET_CONCURRENCY` (`2` writes by default) | the same for one target (`SOURCE` for the source) |
| `LAZYVIEW_MAX_INFLIGHT_ROWS` | `200000` rows | rows read but not yet written to every target; no further chunk is read while more are in flight |
| `LAZYVIEW_CPU_WORKERS` | dynamic: cpu-workers = `min(4, max(1, visible_cores × max(1, configured_named_target_count)))` workers (src/config.rs:626-640; zero named targets counts as one) | large diffs (4096 rows or 64k values) running off the async threads at once |
| `LAZYVIEW_MEMORY_BUDGET_BYTES` | dynamic: cgroup-or-fallback — the container's cgroup limit, else 1152 MiB or 3/8 of the host's RAM, whichever is less | the **total memory budget** every engine byte budget is derived from once at startup. A byte count (`96Mi`, `1G` too). Unset, the cgroup v2 limit (`memory.max`), else the v1 limit, else the historical constants **capped by the host's own memory** (`MemTotal × 3/8`, so a 1 GiB host budgets 384 MiB and a host of 3 GiB and above gets the full 1152 MiB). The value is **never capped when you set it**: a setting larger than the host's `MemTotal` is kept as set and costs one `WARN` at startup naming both numbers, because the operator knows the box. The startup log names the total, where it came from and the budgets it gave. What each budget is, what it bounds and how the total is split: [performance](performance.md#memory-what-is-bounded-and-by-what) |
| `LAZYVIEW_LAG_HOLD_MAX_MS` | `3600000` ms | how long the keys kept for ONE target that is behind are held before the bound sheds them and reports that target (`lazyview_lag_keys_dropped`; what that target is owed from then on is the whole view, which the streamed catch-up build fills — an operator's `UPDATE _lazyview SET rebuild = rebuild + 1` belongs to the next step, the target even that build never brought back is released and says so in its state row, see [metrics](operations.md#metrics)). The time counts from the moment the target fell behind, or from the last write or build that reached it. Once it has passed, one more attempt is made, and only if that fails too is the target given up. The saved position waits for a behind target's kept keys, so keep this below the source's binlog retention |
| `LAZYVIEW_LAG_OVER_BUDGET` | `pause` | what the lag bound does when a behind target passes its share of the lag budget: `pause` keeps the keys to that share and the `LAZYVIEW_LAG_HOLD_MAX_MS` deadline, then sheds and reports as above. `drop_refresh` sheds the keys at once and answers the target with a bounded whole-view catch-up refresh; both values are accepted. Neither arm holds the shared binlog reader for one lagging target |
| `LAZYVIEW_XA_HOLD_WAIT_MS` | `60000` ms | how long the rows a **prepared** XA transaction keeps may sit in memory while the [XA hold](performance.md#memory-what-is-bounded-and-by-what) is full, before the bound gives them up (`lazyview_xa_txn_shed_total`, `lazyview_xa_rows_dropped_total`). Nothing is kept once that budget is full, so this deadline does not protect memory: it decides how long a transaction that may still resolve is given before the views that read its tables pay one whole-view refresh each. `0` gives them up as soon as the pot is full. The binlog reader never waits for a prepared transaction, so the setting costs no lag for the rest of the instance; the saved position does wait for one, until it is an hour old ([XA transactions](views.md#xa-transactions)) |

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
| `LAZYVIEW_HEALTH_TOKEN` | unset | with it set, `/metrics` and `/stats` answer only to `Authorization: Bearer <token>`; `/livez`, `/healthz`, `/startupz`, `/readyz` and `/` stay open |
| `LAZYVIEW_HEALTH_TOKEN_FILE` | unset | read the token from that file instead (see [Secrets](#secrets)) |
| `LAZYVIEW_LIVENESS_STALL_SECS` | dynamic: health-stall = `120` s (minimum) | `/livez` fails after this many seconds without engine progress. At least `30`, and at least `2 × ceil(LAZYVIEW_HEARTBEAT_MS / 1000) + 10` seconds (an idle source only wakes the engine with binlog heartbeats). With a warning, a value below 30 falls back to the default and a value below the heartbeat minimum is raised to it. The default also rises to that minimum when `LAZYVIEW_HEARTBEAT_MS` is above 55000 |
| `LAZYVIEW_LIVENESS_BOOT_STALL_SECS` | dynamic: health-boot-stall = `900` s | `/livez` limit while the engine boots (before the first binlog connect, also after a standby takes over); never lower than `LAZYVIEW_LIVENESS_STALL_SECS` |
| `LAZYVIEW_READY_DISCONNECT_GRACE_SECS` | dynamic: health-disconnect-grace = `30` s | `/readyz` tolerates a disconnected binlog stream this long |
| `LAZYVIEW_READY_REQUIRE_ALL` | `false` | `true`: a view in error makes `/readyz` fail |
| `RUST_LOG` | `info` | log filter, for example `debug` or `lazyview=debug,warn`. `info` logs lifecycle events and problems only. Engine events carry the target of their own module (`lazyview::engine::build`, `::stream`, …, `src/engine/`), so `lazyview::engine::stream=debug` turns on the binlog loop's own lines without the rest of the engine |
| `LAZYVIEW_LOG_FORMAT` | `text` | `json` writes one JSON object per line |
| `NO_COLOR` | — | set to anything to disable colored output (colors are only used on a terminal anyway) |
| `OTEL_CONFIG_FILE` | unset (off) | the standard declarative-configuration file: its path is the switch *and* the config. Unset is off; the path of an existing readable file turns telemetry on and that file says everything; any other value is off with one `WARN`. See [OpenTelemetry](#opentelemetry) |

The endpoints are described in [operations](operations.md#health-endpoints).

* The token is compared without an early exit on the first differing byte, so a scraper cannot learn
  it one character at a time. A refusal is `401` with `WWW-Authenticate: Bearer realm="lazyview"`,
  and its body does not repeat the token. Set it when `/metrics` is reachable from outside the host:
  the metrics name your views, tables and error counts.

**Upgrading from 0.1.0 to 0.2.0:** the endpoint moves from `0.0.0.0:8080` to loopback, so a
container scraped from outside must set `LAZYVIEW_HEALTH_ADDR=0.0.0.0:8080` to keep serving the
endpoints (`deploy/k8s/base/config.env` and the Helm chart's `config` already do; the image itself
sets nothing, so a bare `docker run` needs the line); per-release changes:
[upgrading](upgrading.md), endpoints: [operations](operations.md#health-endpoints).

Before 0.2.0 the default was `0.0.0.0:8080` — v0.1.0 itself bound that address. An endpoint that
describes the workload should not be published by default, so from 0.2.0 it binds loopback.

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
| `tracer_provider.processors[]` | one batch `otlp_grpc` | `batch{exporter, schedule_delay, export_timeout, max_queue_size, max_export_batch_size}` and `simple{exporter}`; only batch processors are installed, so a `simple` entry uses a batch processor over the same exporter and emits one `WARN` naming the file. Durations are `5s`, `200ms` or a number of seconds; a float-formatted whole number is that many seconds (`30.0` is 30) and a true fraction is refused with one `WARN` naming the key — the model's fraction form is the string `"1.5s"`, which is accepted. Numbers read the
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
page's prose: `Cargo.toml` names the four official SDK crates at 0.33.1, and the default `service`
feature enables `otel-otlp`, whose gRPC exporter pulls in the tonic/prost stack. The shared
`--no-default-features` build omits that transport; a file asking for OTLP there is refused with one
`WARN`. `OTEL_CONFIG_FILE` is a runtime switch, not a compile-time one.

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
| `OTEL_EXPORTER_OTLP_HEADERS` (and `OTEL_EXPORTER_OTLP_TRACES_HEADERS`) | the SDK reads these while building the exporter and merges them with the file's `headers`. For a name both set, the environment value replaces the file value; it does not add a second value for that name |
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
| `lazyview.binlog.read_batch` | the events read between two flushes | `lazyview.source.position`, `db.system.name` |
| `lazyview.binlog.transaction` | one source transaction read | `lazyview.source.position`, `lazyview.source.gtid`, `lazyview.events`, `lazyview.rows` |
| `lazyview.view.flush` | one engine flush | `lazyview.epoch`, `lazyview.links`, `lazyview.outcome` |
| `lazyview.view.refresh` | one view brought up to date | `lazyview.view.id`, `lazyview.view.name`, `lazyview.mode`, `lazyview.keys`, `lazyview.targets`, `lazyview.forced`, `lazyview.links`, `lazyview.outcome` |
| `lazyview.target.write_batch` | one batch of statements to one target | `lazyview.target.name`, `lazyview.rows`, `lazyview.keys`, `lazyview.outcome` |
| `lazyview.position.persist` | one save of the replay position | `lazyview.epoch`, `lazyview.source.position`, `lazyview.outcome` |
| `lazyview.epoch.takeover` | one leadership takeover | `lazyview.epoch`, `lazyview.outcome` |

`lazyview.outcome` is `success` or `error`; the class of the failure — `timeout`, `target`, `meta`,
`connect`, `flush`, `refresh` — goes into both the span's error status and the standard
`error.type` attribute, so a dashboard counts failures without matching on message text.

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

## Test-only settings

These `LAZYVIEW_TEST_*` entries are server-harness hooks for development and tests, not
operator-facing features. Release builds ignore them. The defaults below reproduce the registry
in `src/config.rs` (`setting!(...)`), with units made explicit. A role DSN takes precedence over
its separate fields; an unset role `_TLS` / `_TLS_CA` inherits the source's `LAZYVIEW_TLS` /
`LAZYVIEW_TLS_CA`, and an unset role DSN follows the fallback named in its row.

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_TEST_BINLOG_DSN` | fallback: source-dsn | test binlog dump endpoint; unset falls back to the source DSN |
| `LAZYVIEW_TEST_BINLOG_HOST` | unset | separate binlog endpoint host; with `_DATABASE`, assembles a DSN |
| `LAZYVIEW_TEST_BINLOG_PORT` | `3306` | binlog endpoint TCP port |
| `LAZYVIEW_TEST_BINLOG_USER` | `root` | binlog endpoint user name |
| `LAZYVIEW_TEST_BINLOG_PASSWORD` | unset | binlog endpoint password or a [secret reference](#secrets) |
| `LAZYVIEW_TEST_BINLOG_PASSWORD_FILE` | unset | file containing the binlog endpoint password or a reference |
| `LAZYVIEW_TEST_BINLOG_DATABASE` | unset; required with `LAZYVIEW_TEST_BINLOG_HOST` | binlog endpoint schema |
| `LAZYVIEW_TEST_BINLOG_TLS` | `disabled` | binlog endpoint TLS mode; inherits the source mode when unset |
| `LAZYVIEW_TEST_BINLOG_TLS_CA` | unset | binlog endpoint CA file; inherits the source CA when unset |
| `LAZYVIEW_TEST_QUERY_DSN` | unset | test query-role endpoint; unset leaves the normal query-role selection (read endpoint, then source) |
| `LAZYVIEW_TEST_QUERY_HOST` | unset | separate query endpoint host; with `_DATABASE`, assembles a DSN |
| `LAZYVIEW_TEST_QUERY_PORT` | `3306` | query endpoint TCP port |
| `LAZYVIEW_TEST_QUERY_USER` | `root` | query endpoint user name |
| `LAZYVIEW_TEST_QUERY_PASSWORD` | unset | query endpoint password or a [secret reference](#secrets) |
| `LAZYVIEW_TEST_QUERY_PASSWORD_FILE` | unset | file containing the query endpoint password or a reference |
| `LAZYVIEW_TEST_QUERY_DATABASE` | unset; required with `LAZYVIEW_TEST_QUERY_HOST` | query endpoint schema |
| `LAZYVIEW_TEST_QUERY_TLS` | `disabled` | query endpoint TLS mode; inherits the source mode when unset |
| `LAZYVIEW_TEST_QUERY_TLS_CA` | unset | query endpoint CA file; inherits the source CA when unset |
| `LAZYVIEW_TEST_META_DSN` | fallback: metadata-dsn | test metadata endpoint; unset falls back through the metadata DSN to the source DSN |
| `LAZYVIEW_TEST_META_HOST` | unset | separate metadata endpoint host; with `_DATABASE`, assembles a DSN |
| `LAZYVIEW_TEST_META_PORT` | `3306` | metadata endpoint TCP port |
| `LAZYVIEW_TEST_META_USER` | `root` | metadata endpoint user name |
| `LAZYVIEW_TEST_META_PASSWORD` | unset | metadata endpoint password or a [secret reference](#secrets) |
| `LAZYVIEW_TEST_META_PASSWORD_FILE` | unset | file containing the metadata endpoint password or a reference |
| `LAZYVIEW_TEST_META_DATABASE` | unset; required with `LAZYVIEW_TEST_META_HOST` | metadata endpoint schema |
| `LAZYVIEW_TEST_META_TLS` | `disabled` | metadata endpoint TLS mode; inherits the source mode when unset |
| `LAZYVIEW_TEST_META_TLS_CA` | unset | metadata endpoint CA file; inherits the source CA when unset |
| `LAZYVIEW_TEST_LOCK_DSN` | fallback: metadata-dsn | test leadership-lock endpoint; unset falls back through the metadata DSN to the source DSN |
| `LAZYVIEW_TEST_LOCK_HOST` | unset | separate lock endpoint host; with `_DATABASE`, assembles a DSN |
| `LAZYVIEW_TEST_LOCK_PORT` | `3306` | lock endpoint TCP port |
| `LAZYVIEW_TEST_LOCK_USER` | `root` | lock endpoint user name |
| `LAZYVIEW_TEST_LOCK_PASSWORD` | unset | lock endpoint password or a [secret reference](#secrets) |
| `LAZYVIEW_TEST_LOCK_PASSWORD_FILE` | unset | file containing the lock endpoint password or a reference |
| `LAZYVIEW_TEST_LOCK_DATABASE` | unset; required with `LAZYVIEW_TEST_LOCK_HOST` | lock endpoint schema |
| `LAZYVIEW_TEST_LOCK_TLS` | `disabled` | lock endpoint TLS mode; inherits the source mode when unset |
| `LAZYVIEW_TEST_LOCK_TLS_CA` | unset | lock endpoint CA file; inherits the source CA when unset |
| `LAZYVIEW_TEST_CATCHUP_PARK` | unset | marker that parks a catch-up at its lookup gate in tests |
| `LAZYVIEW_TEST_PG_SOURCE` | `false` | development-only switch for PostgreSQL source tests; not a user-facing source feature |
| `LAZYVIEW_TEST_PUBLICATION` | `lazyview` | publication name used by the development PostgreSQL source tests |
| `LAZYVIEW_TEST_BUILD_HOLD_BYTES` | `0` bytes | nonzero overrides the build hold budget in tests; zero keeps the derived budget |
| `LAZYVIEW_TEST_LAG_HOLD_BYTES` | `0` bytes | nonzero overrides the total lag hold budget in tests; zero keeps the derived budget |
| `LAZYVIEW_TEST_LAG_TARGET_BYTES` | `0` bytes | nonzero overrides one behind target's share of the lag budget in tests; zero keeps the derived budget |
| `LAZYVIEW_TEST_LAG_BUILD_HOLD_BYTES` | `0` bytes | nonzero overrides the lagging-target catch-up build hold in tests; zero keeps the derived budget |
| `LAZYVIEW_TEST_CASCADE_HOLD_BYTES` | `0` bytes | nonzero overrides the cascade cache pot in tests; zero keeps the derived budget |
| `LAZYVIEW_TEST_XA_HOLD_BYTES` | `0` bytes | nonzero overrides the prepared-XA hold budget in tests; zero keeps the derived budget |
| `LAZYVIEW_TEST_PLAN_DELAY` | unset | `<marker>:<ms>` planning delay in milliseconds for tests |
| `LAZYVIEW_TEST_BUILD_DELAY` | unset | `<marker>:<ms>` build delay in milliseconds for tests |
| `LAZYVIEW_TEST_READ_CHECK_MISREAD` | unset | marker that makes the read-check analysis deliberately disagree in tests |
| `LAZYVIEW_TEST_PANIC_VIEW` | unset | `<marker>[:<op>[:<skip>[:<fire>]]]` test panic specification |
| `LAZYVIEW_TEST_FLOOR_STALL_MS` | `0` ms | test override for the reported-position stall bound; zero keeps the production bound |
| `LAZYVIEW_TEST_IDLE_SAVE_FLOOR_MS` | `0` ms | test override for the idle position-save floor; zero keeps the 60 s production floor |
| `LAZYVIEW_TEST_FAIL_IDENTITY` | `0` failures | first N source identity reads fail in tests; zero disables the hook |
| `LAZYVIEW_TEST_FAIL_SNAPSHOT` | `0` failures | first N snapshot-position reads fail in tests; zero disables the hook |
| `LAZYVIEW_TEST_FAIL_STATE_READ` | `0` failures | first N startup state-row reads fail in tests; zero disables the hook |
| `LAZYVIEW_TEST_CATCHUP_STALE_REPORT` | unset | marker for the stale catch-up report test |
| `LAZYVIEW_TEST_CATCHUP_FAIL_TARGET` | unset | `<marker>:<target>` for injecting a catch-up target failure |
| `LAZYVIEW_TEST_CATCHUP_TRANSIENT` | unset | marker for a transient catch-up failure |
| `LAZYVIEW_TEST_CATCHUP_SHADOW_WINDOW` | unset | marker for the shadow-window read test |
| `LAZYVIEW_TEST_UNDECODABLE_ROWS` | `0` rows | first N row events are treated as undecodable in tests; zero disables the hook |
| `LAZYVIEW_TEST_LOCK_WAIT_S` | `60` s | general session table-lock wait used by test sessions; minimum `1` s |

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
  `required`, or a certificate that names the host you connect to. A PostgreSQL target refuses
  `verify-ca`; use `verify-full`, or `required` when certificate verification is not wanted.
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
  ghcr.io/kirmorozov/lazyview:0.2.0
```

Connect to the instance or cluster endpoint whose name is in the certificate. The container runs
as uid 65532, so the file must be readable by that user.
