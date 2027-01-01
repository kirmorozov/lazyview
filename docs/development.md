# Development

## Building

macOS: develop with Docker; building and testing inside a Linux container is the supported path.
Windows: use WSL 2 (then everything below applies) or Docker.

```sh
make build        # cargo build --release --locked → target/release/lazyview
make cross        # static musl binaries for x86_64 and aarch64 (needs zig, cargo-zigbuild and both rustup targets)
make fmt          # cargo fmt
make lint         # cargo fmt --check + clippy -D warnings
```

`ci.yml` uses Rust 1.100.1 (`RUST_TOOLCHAIN` in `.github/workflows/ci.yml`, the same as the rust image
in the `Dockerfile`); the nightly coverage workflow has its own instrumentation pin (`RUST_TOOLCHAIN`
in `coverage.yml`, currently 1.100.0). The minimum supported version is 1.99 (`rust-version` in
`Cargo.toml`).

## Local test servers

Integration tests run against real MySQL, MariaDB and Percona servers: the matrix of
[Server setup](server-setup.md#supported-servers), one flavor name per line. Compose mode (Docker)
works on macOS and Windows; on Windows, WSL 2 works too. The tarball mode needs the host libraries
libaio, libnuma, libncurses and libtinfo, and is Linux only. Two ways to get
them, with the same flavor names, ports, credentials and settings (so `LAZYVIEW_TEST_DSNS` and the
test harness do not care which one runs a flavor):

* **As containers** (the default; the same pinned images CI runs, so local == CI):

  ```sh
  scripts/test-servers.sh compose up mysql84 mariadb130   # the flavors you test (or: make compose-up SERVICES=...)
  scripts/test-servers.sh compose up --pre         # the 13 blocking servers plus the advisory pre-release: too much for one host
  scripts/test-servers.sh compose up mysql2610     # one flavor
  scripts/test-servers.sh status                   # mode, state, port, version per flavor
  scripts/test-servers.sh dsns                     # LAZYVIEW_TEST_DSNS for the servers that are up
  scripts/test-servers.sh compose logs mariadb130
  scripts/test-servers.sh compose down             # stop (data volumes kept); `compose clean` drops them
  ```

  Plain `docker compose -f docker-compose.test.yml ...` works too (`--profile prerelease` for
  the advisory flavor). Every image is on a public registry; the MariaDB 13.2 RC is pinned by
  digest because its tag moves.

* **From official tarballs**, without Docker: `scripts/test-servers.sh fetch [flavor...]`
  downloads the pinned tarball (checksum verified) into `tmp/out/db/<flavor>/`, then

  ```sh
  scripts/test-servers.sh start      # the matrix flavors that are installed; or name some: start mysql84 mariadb130
  scripts/test-servers.sh stop
  ```

  Each instance lives in `tmp/out/servers/<flavor>/` (`my.cnf`, data, binlogs, error log).
  The MySQL tarballs need `libaio`, `libnuma`, (the client) `libncurses` and `libtinfo` on the host;
  `scripts/test-servers.sh libs` copies them out of the Percona image into `tmp/out/lib` when the
  host lacks them. Overrides: `LV_DB_ROOT`, `LV_SERVERS_ROOT`, `LV_LIB_DIR`,
  `LV_START_TIMEOUT` (seconds, default 180). Every compose flavor has a tarball pin too; the EOL `percona80` exists in
  tarball mode only, on request.

Flavors and ports (blocking): `mysql80` 33080 (AWS-only), `mysql84` 33084, `mysql97` 33097,
`mysql2610` 33261, `percona84` 33184, `percona97` 33197, `mariadb106` 33106 (AWS-only),
`mariadb1011` 33111, `mariadb114` 33114, `mariadb118` 33118, `mariadb123` 33123, `mariadb130`
33130, `mariadb131` 33131; advisory: `mariadb132-pre` 33132. The thirteen blocking servers do not
fit one developer host (a heavy suite takes 1-3 GiB per server): start one to three at a time and
`compose down` them afterwards.
Every server listens on 127.0.0.1, has ROW binlogs with FULL row images (GTIDs on MySQL and
Percona, except `mysql80` and `percona84`, which run without so both fence modes are tested), a 128M InnoDB buffer pool, a user `lv`/`lv` with all privileges (setup and oracle queries), a user `lvdoc`/`doc` with only the
grants of [Server setup](server-setup.md#user-and-grants) (CI runs every engine as `lvdoc` through
`LAZYVIEW_TEST_ENGINE_USER=lvdoc:doc`; set it locally to do the same, on servers started after
this change) and a database
`lvtest`. MySQL and Percona run without `performance_schema` (lazyview does not use it) and with
`temptable_max_ram=1G` (8.4 would size it from the host's RAM, not the container's); their
containers are limited to 3 GiB, MariaDB's to 2 GiB. Idle they take 200-400 MiB (MySQL,
Percona) and about 100 MiB (MariaDB), several times that under the heavy suites: start only what
you test.

**One HA pair, when a test needs a real promotion.** A pair is not a flavor of
`scripts/test-servers.sh`: that matrix is one service = one server, while this standby's data directory
is a `pg_basebackup` COPY of the primary's, made by a one-shot init container before the standby's own
postmaster may start. The `pg-ha` profile of `docker-compose.test.yml` holds one trio per major (`pg17`,
`pg18`, `pg19`: primary + standby + init) on ports 35450/35451, 35452/35453, 35454/35455 — outside every
single-server range, so a pair run cannot collide with a `pg17` run — and each side runs the image digest
its own single-server service already pins: a standby is a copy of a primary, not another server, so the
digest the database-matrix rule pins is the pair's pin too. Nothing starts them by default: the profile is
in no CI job's `SERVICES`. Bring a pair up with the script and not a bare `--profile pg-ha up`, because the
trio has an order (primary healthy → init exits 0 → standby healthy) that a bare `up` cannot report a
failure of:

```sh
scripts/pg-ha-pair.sh reset pg17     # drop the volumes, bring a fresh trio up, print its assignments
scripts/pg-ha-pair.sh up pg17        # start (idempotent) and wait for the same trio
scripts/pg-ha-pair.sh status pg17    # state + health of each side
scripts/pg-ha-pair.sh dsns pg17      # both DSNs and the primary container, when running
scripts/pg-ha-pair.sh down pg17      # containers only, volumes kept
```

`up` and `reset` print the two `LAZYVIEW_TEST_PG_HA_*_DSN` assignments and, when the primary is
running, `LAZYVIEW_TEST_PG_HA_PRIMARY_CONTAINER`; a caller exports every `LAZYVIEW_TEST_PG_HA_*`
assignment that comes back. The standby is what streams — `healthy` there means `pg_isready` accepts
reads *and* `pg_stat_wal_receiver` reports `streaming`, which is the flavor's whole meaning. `reset` ends with a
RUNNING pair, not an empty project: the standby of a pair that already ran a promotion is a promoted node,
and a promoted node cannot be promoted twice. `COMPOSE_PROJECT_NAME` runs the trio in your own project and
`HA_COMPOSE_FILES` adds one override file (e.g. all three on `network_mode: bridge`, for a host that must
not gain a network); on that bridge there is no compose DNS, so `up` derives the primary's address itself —
it exists only once the primary is running, which is between the two stages that need it, and
`PGHA_PRIMARY_HOST` overrides either. Every wait is a bounded poll on a condition (`LV_HA_TIMEOUT` seconds
at `LV_HA_POLL`, 300 and 0.5 s by default) and a failure names the stage that failed and prints its log.

### Local speed settings

On a developer host `scripts/test-servers.sh compose ...` adds `docker-compose.local.yml` to
`docker-compose.test.yml`. That file mounts `docker/local.cnf` into every server:
`sync_binlog=0` and `innodb_flush_log_at_trx_commit=2`, so commits no longer wait for an fsync of
the binlog and the redo log. On a shared host with ZFS-backed Docker volumes this took an
autocommit from 35-80 ms to 1-4 ms; DDL still syncs (a `RENAME TABLE` takes 0.1-0.6 s). A
crash of the container can lose the last second of commits, which test servers can afford.
The same file keeps the table caches small (`table_open_cache=400`,
`table_open_cache_instances=1`, `table_definition_cache=400`), and `docker-compose.local.yml`
sets `MALLOC_ARENA_MAX=2` in every server's environment. Hours of suites that create thousands
of tables otherwise grow mysqld's memory (table caches, allocator arenas) until a container hits
its memory limit and is killed. Images, flags and memory limits stay exactly as in CI.

CI never loads the file: it runs `docker compose` on `docker-compose.test.yml` alone with the
durable server defaults (`sync_binlog=1`, `innodb_flush_log_at_trx_commit=1`), and the script
leaves the file out when `CI` is set. To reproduce the CI servers locally, for example when a
failure only shows up in CI, recreate a flavor without it:

```sh
LV_COMPOSE_LOCAL=0 scripts/test-servers.sh compose up mysql84
scripts/test-servers.sh compose up mysql84      # back to the local speed settings
```

`compose up` prints which of the two configurations it starts and recreates a container whose
configuration changed (the data volume stays). The other `compose` verbs (`status`, `logs`,
`down`) see the same containers either way. Tarball instances keep the server defaults.

## Tests

```sh
make test               # unit tests (cargo test --lib --bins)
make test-integration   # every integration suite against every server
```

`make test-integration` takes the servers from `LAZYVIEW_TEST_DSNS`, else from
`scripts/test-servers.sh dsns` (containers or tarball instances), else its hard-coded
`COMPOSE_DSNS` fallback in `Makefile`. That fallback currently contains 12 flavors and omits
`mariadb131`; use `LAZYVIEW_TEST_DSNS` or the script's `dsns` output when the complete 13-flavor
blocking matrix is needed. It runs the suites one test at a time. To run one suite against one server:

```sh
LAZYVIEW_TEST_DSNS=mysql84=mysql://lv:lv@127.0.0.1:33084/lvtest cargo test --test lifecycle -- --test-threads=1
```

The `LAZYVIEW_TEST_*` hooks described here are development and test-harness controls, not part of
the published 0.2.0 user-configuration contract. They exist only in a dev-profile build: a shipped
binary (no `debug_assertions`) honours none of them — a hook set there is ignored, once, with a debug
line naming what was ignored (`src/config.rs:464-491`). PostgreSQL as a source remains development-only;
a `postgres://` source DSN is refused in a normal build, while PostgreSQL targets are supported. The
engine-setting registry is [Test-only settings](configuration.md#test-only-settings); the suite-level
controls below are harness inputs as well.

* Without `LAZYVIEW_TEST_DSNS`, scenarios that need a server print a skip note and pass unless the
  CI/require-multi rules below make that skip a failure.
* Multi-server scenarios need two or three servers in `LAZYVIEW_TEST_DSNS` (every listed server
  is the source once, the next ones in the list are its targets):

  | test | suite | servers |
  |---|---|---|
  | `targets_fan_out_and_retarget` | `targets` | 3 |
  | `targets_invalid_configurations_error` | `targets` | 2 |
  | `targets_one_target_down` | `targets` | 2 |
  | `reg_multi_target_with_one_down` | `regressions` | 2 |

  With fewer servers they print `SKIP <tag>: needs N servers ...` on stderr (past the
  harness's output capture, numbered per test binary), pass, and are listed once more after the
  binary's `test result:` line (`SKIPPED n multi-server scenario(s) ...`). They fail instead of
  skipping when `CI` is set (GitHub Actions) or `LAZYVIEW_TEST_REQUIRE_MULTI=1`;
  `LAZYVIEW_TEST_REQUIRE_MULTI=0` allows the skip even in CI (the single-server matrix jobs; a
  separate job runs these four against three servers). To run them locally:

  ```sh
  LAZYVIEW_TEST_REQUIRE_MULTI=1 \
  LAZYVIEW_TEST_DSNS=mysql84=mysql://lv:lv@127.0.0.1:33084/lvtest,mariadb1011=mysql://lv:lv@127.0.0.1:33111/lvtest,percona84=mysql://lv:lv@127.0.0.1:33184/lvtest \
  cargo test --test targets --test regressions -- --test-threads=1 targets_ reg_multi_target_with_one_down
  ```
* Every scenario runs against every listed server in parallel, in fresh schemas
  (`lvt_<tag>_<random>`). These are dropped on success and kept on failure for debugging.
* The harness creates `_lazyview` the way the release before the `rebuild` counter left it
  ([`ensure_lazyview_table`](../tests/common/meta.rs)), deliberately: every scenario that pre-loads
  definitions gets a table the harness's own setup step has to migrate, because `EngineProc::start`
  runs [`setup_run`](../tests/common/mod.rs), called at
  [`start_with`](../tests/common/engineproc.rs),
  exactly as an upgrade of an installed deployment does. Syncing the fixture with [`CREATE_DEFS`](../src/meta.rs) would look like a tidy-up and would silently leave the `ADD COLUMN`
  migrations of [`MIGRATIONS`](../src/meta.rs), and the way two setup runs converge on a
  column the other added first (#602), with nothing covering them.
* Engine logs go to `tmp/out/test-logs/<schema>/engine-<n>.log` (kept on failure).
* `LAZYVIEW_TEST_SEED` reproduces a randomized run (the seed is printed on failure).
  `LAZYVIEW_TEST_SCALE` (default 1) scales the size, and `LAZYVIEW_TEST_TIMEOUT_S` sets the per-run
  timeout (default 900 × scale). `LAZYVIEW_TEST_LOG` sets the engine log filter (falls back to
  `RUST_LOG`, default `lazyview=debug,warn`).
* An engine-log assertion matches the **event text**, never the target: the target is the
  `module_path!()` of the file the call lives in (`lazyview::engine::build`, …, `src/engine/`), so
  it changes whenever code moves between files — the harness counts the build line by its text
  (`" building view="`, `tests/common/renamed.rs`). A synthetic fixture line in a harness self-test
  may carry any target; there it is only bytes fed to a parser.
* `LAZYVIEW_TEST_EXCLUSIVE=<flavor>=<container>,...` enables `tests/exclusive.rs`: scenarios that
  restart a server (`docker restart`), purge its binlogs, kill its sessions or need it idle. Only
  name a container no one else uses (for example one from a compose project of your own).
* `LAZYVIEW_TEST_GLOBAL_TZ=1` enables `values_timestamp_dst_fall_back`, which changes the servers'
  GLOBAL `time_zone` while it runs. Only set it when no other suite uses the same servers at the
  same time (CI sets it; it runs one test binary at a time).
* `LAZYVIEW_TEST_PLAN_DELAY=<marker>:<ms>` (an engine setting, for tests only): planning a
  definition whose text contains `marker` first sleeps `ms` milliseconds
  (`reg_slow_planning_is_bounded` uses it to test `LAZYVIEW_PLAN_TIMEOUT_MS`).
* `LAZYVIEW_TEST_BUILD_DELAY=<marker>:<ms>` (an engine setting, for tests only): a build of a
  definition whose text contains `marker` first sleeps `ms` milliseconds, after it took its build
  slot.
* `LAZYVIEW_TEST_BUILD_HOLD_BYTES=<bytes>` (an engine setting, for tests only): the byte budget of
  changes buffered for building versions, instead of the value the engine derives from the process's
  memory total (256 MiB at the historical fallback).
* `LAZYVIEW_TEST_XA_HOLD_BYTES=<bytes>` (an engine setting, for tests only): the byte budget of the
  rows the unresolved XA transactions keep (the XA hold), instead of the derived value, so a test can
  drive a transaction past the bound and see what that costs the views (`Engine::xa_keep_rows`,
  `Engine::shed_aged_xa_rows`; `tests/xa.rs`).
* `LAZYVIEW_TEST_CATCHUP_PARK=<marker>` (an engine setting, for tests only): the catch-up of a view
  whose name contains `marker` stands still inside its lookup phase — after it took the baseline of
  its own statement tally, before it asks a statement of its own — until the test lets it go
  ([`Engine::release_catchup_park`](../tests/common/engine.rs)). A GATE, not a delay: while the run
  stands there the test commits the change that has to arrive mid-run, or drives the statements the
  run must not count, so nothing in that proof waits on a clock. Each of the `LAZYVIEW_TEST_CATCHUP_*`
  hooks fires once, on the first catch-up of the view its marker names ([`CatchupHooks`](../src/engine/catchup.rs)): they stand for the shapes of one run, and a hook that fired again on
  the rebuild a failed catch-up earns would leave the view in a loop that never serves.
* `LAZYVIEW_TEST_FENCE_PARK` is a test-only switch: with any non-empty value, the first
  connection-class GTID fence failure parks before its error is handled; the harness releases it
  after healing the source. The value is not compared with a view name
  (`src/config.rs:1193-1196`, `src/engine/fence.rs:763-769`,
  `tests/common/engine.rs:151-163`).
* `LAZYVIEW_TEST_GLOBAL_SQL_MODE=1` enables the regression test that changes the servers' GLOBAL
  `sql_mode` (`tests/regressions.rs`, ANSI quotes); same rule: no other suite on the same servers
  at the same time.
* `LAZYVIEW_TEST_GLOBAL_REQUIRE_PK=1` enables the key-rule regressions in
  `tests/regressions/keys.rs`: `reg_required_primary_key_server_key_or_one_refusal`,
  `reg_gipk_name_collision_is_one_server_refusal`, and
  `reg_existing_keyless_table_is_refused_without_rebuild`. These scenarios may change GLOBAL
  `sql_require_primary_key`, `innodb_force_primary_key`, and `sql_generate_invisible_primary_key`;
  the first also creates and drops two temporary engine accounts.
  Same rule: no other suite on the same servers at the same time. CI sets the opt-in on the
  integration step, which runs one test binary at a time
  ([`ci.yml`](../.github/workflows/ci.yml)).
* `LAZYVIEW_TEST_GLOBAL_BINLOG_COMPRESS=1` enables `lifecycle_refuses_log_bin_compress`, which
  turns MariaDB's GLOBAL `log_bin_compress` on for a moment; same rule (CI sets it). Compressed
  events other sessions write meanwhile would stop every engine reading them.
* `LAZYVIEW_TEST_GLOBAL_BINLOG_COMMIT=1` enables `tests/visibility.rs`, which changes the servers'
  GLOBAL `sync_binlog`, `binlog_group_commit_sync_delay` and `binlog_order_commits` while each test
  runs (restored afterwards); the killed-session test also changes MariaDB's `binlog_commit_wait_count`
  and `binlog_commit_wait_usec`. Each test runs where its fence applies:
  `visibility_fence_per_flavor` and `visibility_killed_session_is_listed_until_its_commit_ends` run on
  every server, the others only on the flavor their fence covers. Same rule: no other suite on the same
  server at the same time (CI sets it).
* `LAZYVIEW_TEST_PURGE_BINLOGS=1` enables `reg_saved_position_purged_while_down`, which purges the
  server's binlogs up to the newest file; only on a server no other binlog reader uses (CI sets it).
* `LAZYVIEW_TEST_SKIP_VIEWS` and `LAZYVIEW_TEST_ONLY_VIEWS` (comma-separated view names) drop or
  keep views of the shared view sets, to look past a known bug in one view or to reduce a failure
  to a minimal reproduction. The run prints what was filtered.
* `LAZYVIEW_TEST_FULL_REFRESH_MS` is the `LAZYVIEW_FULL_REFRESH_MS` the test engines get
  (default `0`: full-mode views are rebuilt on every flush, so checks are exact right after
  catch-up). With a larger value the checks poll the lazily rebuilt views for up to twice that.
* `LAZYVIEW_TEST_RENAME=<seed>` runs the monkey-wrench rename test on any suite: every scenario
  runs twice with the same workload seed, as written and with every name renamed (all schemas,
  tables, columns, views, CTEs, table and column aliases, indexes and constraints, see
  `src/analyzer/rename.rs`). The renamed names are opaque random ones plus some that look
  meaningful or need care: a non-key column named `id`, a key column named `zz9`, plain columns
  named `x_id` or `*_id`, tables named `*_link`, reserved words and names with spaces, dots,
  dashes or backticks, mixed case (names that differ only in letter case stay different), and,
  with `LAZYVIEW_TEST_RENAME_CASE=1`, columns written in a different letter case at each
  occurrence (off by default while findings RI-1 to RI-4 are open: the analyzer compares some
  expressions as text). The harness renames every statement a renamed run's connections send
  (sqlparser's AST finds the names; only lazyview's reserved `_lv_*` / `__lv_*` / `_lazyview*`
  names and the system schemas stay) and maps names back where a test reads them (result column names, the
  results of queries on lazyview's metadata, `detail` and `last_error`). Both runs must pass;
  at the end of the scenario the renamed run must have left the same `_lazyview_state` rows
  (state, mode, detail, error) and its engines must have logged the same plans (`building
  view=… mode=… tracing=…`) as the plain run, names mapped back. Engine metrics are compared and
  printed; they must be equal only with `LAZYVIEW_TEST_RENAME_METRICS=strict` (batching follows
  timing, so only quiesced, single-writer scenarios have reproducible metrics).
  Tests that hand names or SQL to lazyview's own functions use `rename_for`, `name_for`,
  `unrename_plan` and the `typed_*` query helpers of `tests/common`.
  `tests/rename_invariance.rs` is the strict form: one view per pair of engines, plain and
  renamed in lockstep, every step quiesced, the same metrics at every step. At the planner level
  `cargo test --lib` always plans every statement of the block planner's and the analyzer's test
  corpus under 8 fixed renamings (`src/analyzer/tests_rename.rs`); the known differences (RI-1 to
  RI-4) run in the ignored `rename_findings`.
   The same `tests/rename_invariance.rs` (an integration binary, so `cargo test` runs it, not
   `cargo test --lib`) holds the strictest offline check,
   `ri_renamer_round_trips_the_suites_statements`: every `.rs` under `tests/` and `tests/common/`
   is a **statement corpus** it reads off disk at run time, and every string literal that starts
   like SQL and parses in its suite's SQL family is a statement the renamer must round-trip.
   PostgreSQL suites also try the MySQL family for cross-family fixtures, so those statements are
   checked rather than skipped. A literal that *uses* a name registers it (`Scan::referenced` hands
   every table and column reference to `Names::assign` in `src/analyzer/rename.rs`), across four
   seeds, every file, in file-name order. Two consequences,
   to know before a red lands on someone else: a literal that must not enter the corpus is written
   as a `format!` template — the check refuses any literal containing `{` (`tests/pgsrc_transport.rs`
   uses this for its `pg_stat_ssl` query) — and a column named with a word a server also spells as
   a built-in function (`version`, `user`, …) collides with a statement that *calls* that function
   elsewhere in the corpus: the renamer never renames a function's name — correctly, it is not a
   name (`name_idents_in`, `src/analyzer/rename.rs`) — so the check that demands every identifier
   report a correct renaming reports the problem in whichever file the call happens to be written
   (the shard-D red of PR #673 was exactly this). The statements that made #667, #668 and #673 red
   are pinned in `SERVER_OWN_STATEMENTS` in `tests/rename_invariance.rs`, and the check asserts
   each one really reached the corpus: a pinned statement dropped from a file is a test defect,
   not a pass.

* `LAZYVIEW_TEST_FAIL_IDENTITY=<n>`, `LAZYVIEW_TEST_FAIL_SNAPSHOT=<n>` and
  `LAZYVIEW_TEST_FAIL_STATE_READ=<n>` (engine settings, for tests only): the first `n` source
  identity reads of a start, the first `n` consistent-snapshot position reads of a fence, and the
  first `n` startup reads of `_lazyview_state` fail with a transient error — the stand-ins for a
  connection blip on those reads. Each read is retried, so the exact fence survives and only an
  exhausted retry falls back to `LAZYVIEW_VISIBILITY_DELAY_MS`.
* `LAZYVIEW_TEST_UNDECODABLE_ROWS=<n>` (an engine setting, for tests only): the first `n` rows the
  reader delivers are handled as undecodable, the stand-in for an event this build cannot decode
  (the `events_undecodable` and `stream_reconnect_undecodable` paths).
* `LAZYVIEW_TEST_LAG_HOLD_BYTES=<bytes>`, `LAZYVIEW_TEST_LAG_TARGET_BYTES=<bytes>` and
  `LAZYVIEW_TEST_LAG_BUILD_HOLD_BYTES=<bytes>` (engine settings, for tests only): the byte budgets
  of the lag hold — all behind targets together, one behind target, and the catch-up-build buffer
  of lagging targets — instead of the values derived from `LAZYVIEW_MEMORY_BUDGET_BYTES`, so a
  test can drive a target past the lag bound and see what that costs.
* `LAZYVIEW_TEST_CASCADE_HOLD_BYTES=<bytes>` (an engine setting, for tests only): the ONE
  process-wide byte budget the in-memory cascade caches keep their child rows in
  (`Config::mem.cascade_hold_bytes`, half a hold by default), instead of the one
  `LAZYVIEW_MEMORY_BUDGET_BYTES` derives, so a test can run that cache far below the size of the
  child table it keeps rows for. `chaos_cascade_budget_bounds_and_repairs` (`tests/chaos.rs`)
  fills the pot with it and proves the aggregate bound across several views, the budget-gap latch
  and both repairs (the bounded name read and the whole-view refresh).
* `LAZYVIEW_TEST_LOCK_DSN=<dsn>`: the endpoint the leadership lock's own session opens (default:
  the metadata connection's server). `LAZYVIEW_TEST_LOCK_WAIT_S=<s>` lowers the 60 s table-lock
  wait the engine's sessions set for themselves.
* `LAZYVIEW_TEST_ENGINE_BIN=<path>`: the `lazyview` binary the integration suites drive as their
  own process — the engine-as-process harness (health port, `/startupz`/`/readyz` waits, a
  Prometheus-text reader, CPU/RSS from `/proc`, real signals). Default: the binary cargo just
  built for this run; a missing candidate is refused rather than a stale one being used. Engine
  logs stream to files under `tmp/out/test-logs/<schema>/`. With `LAZYVIEW_TEST_ENGINE_USER` set to
  `<user>:<pass>`, the engine's own connections run as that account instead of the harness's — CI
  uses the [server-setup](server-setup.md) account, so setup and oracle queries stay admin while
  the engine's writes cross the fence as a pod's would.
* `LAZYVIEW_TEST_KEEP_LOGS=1` keeps the engine-as-process runs' log dirs (evidence, deleted after
  a successful run by default); `LAZYVIEW_TEST_SKIP_SETUP=1` leaves the test schema untouched by
  the harness's setup step, for tests that drive the two runs themselves.
* `LAZYVIEW_TEST_PG_DSNS=<label>=<postgres://…>,...` (for example
  `pg17=postgres://lv:lv@127.0.0.1:35433/lvtest`) names PostgreSQL endpoints for target scenarios;
  the shared target helper reads only this list. `LAZYVIEW_TEST_SOURCE_PG_DSNS` is the dedicated
  PostgreSQL-source list for `common::pgsrc` suites and takes precedence over the `LAZYVIEW_TEST_PG_DSNS`
  fallback there. These PostgreSQL lists are distinct from `LAZYVIEW_TEST_DSNS`, the MySQL-family
  source list. Without the
  applicable list the pg legs print a skip note; `LAZYVIEW_TEST_REQUIRE_PG=1` turns the missing server
  into a failure (CI sets it). `docker-compose.test.yml` carries the services `pg17` (35433), `pg18`
  (35434) and `pg19` (35437) that CI wires here, plus `pg17-tls` (35443), the grid's one TLS-enabled
  PostgreSQL service. The `pg14`/`pg15`/`pg16` rows and their ports (35431/35432/35436) went with the
  target floor of 2026-12-06 and stay unassigned, so nothing that remembers them can dial a server
  that is not what it expects.
* `LAZYVIEW_TEST_PG_HA_PRIMARY_DSN` and `LAZYVIEW_TEST_PG_HA_STANDBY_DSN` name the two sides of a
  PostgreSQL HA pair: the `pg-ha` trio of [Local test servers](#local-test-servers), whose
  `scripts/pg-ha-pair.sh up`/`reset` print those assignments and the primary container when available.
  `LAZYVIEW_TEST_PG_HA_PRIMARY_CONTAINER` names the primary container for the metadata-failover leg
  that pauses its physical walsender. `LAZYVIEW_TEST_REQUIRE_PG_HA=1` turns "no pair published" from
  a printed SKIP into a failure, so a suite that needs a pair cannot be left green by a skip — the
  failover suites below.
* `LAZYVIEW_TEST_BINLOG_DSN`, `LAZYVIEW_TEST_QUERY_DSN` and `LAZYVIEW_TEST_META_DSN` (each also as
  the usual `_HOST`/`_PORT`/`_USER`/`_PASSWORD`/`_TLS` set): per-role source endpoints — the
  binlog dump, the reads and the metadata connection each go to a server of their own when set
  (unset: `LAZYVIEW_DSN`, nothing extra opened). The network tests cut one link alone with them.
* `LAZYVIEW_TEST_FAILOVER_DSNS` is the comma-separated `label=dsn` list of promotion and member-switch
  endpoints for `tests/failover_source.rs`; `LAZYVIEW_TEST_READ_DSNS` is the corresponding read-endpoint
  list for `tests/read_endpoint.rs`, in the same order as `LAZYVIEW_TEST_DSNS`. These are test-only
  topology lists, not the production `LAZYVIEW_READ_DSN` setting.
* `LAZYVIEW_TEST_PG_EXCLUSIVE=<flavor>=<container>,...` is the PostgreSQL-target counterpart of
  `LAZYVIEW_TEST_EXCLUSIVE`: it names containers that the exclusive suite may restart or purge.
* `LAZYVIEW_TEST_REPO_DIR` overrides the checkout used by prebuilt test binaries for source and log
  paths; `LAZYVIEW_TEST_TMPDIR` overrides the temporary directory used by test harnesses (including
  secret tests and coverage's engine-profile collection).

Suites in `tests/`: `bench_throughput` (steady-state throughput per view shape and flavor, the
real binary as its own process; see below), `binlog_stream`, `brutal` (randomized correctness with
many overlapping views), `chaos` (network faults on the engine's own connections; see
[chaos tests](#chaos-tests)), `chaos_recovery` (the real binary killed, and what a recovery costs;
same section), `cte`, `ddl`, `efficiency`, `exclusive`, `generated_facts`
(row-image facts of VIRTUAL/STORED generated columns), `harness_selftest`, `health`, `indexes`
(user-declared secondary indexes and generated columns on view tables), `lifecycle`, `migration`,
`otel_off_free` (otel being off-and-free, proved from outside the crate), `pgsrc_failover` (PostgreSQL as
a source across a REAL promotion, and a reader suite that needs a pair — the `pg-ha` trio of
[Local test servers](#local-test-servers), which `scripts/pg-ha-pair.sh` brings up. It holds three tests,
and each promotes for real on a trio of its own: a standby is promotable once per reset, so each of its
three CI legs starts with `scripts/pg-ha-pair.sh reset` rather than share a bring-up, and none can pass
on a topology another already promoted. A
`pg_create_logical_replication_slot(…, failover => true)` slot is created on the primary and read back
from `pg_replication_slots`, so the leg cannot pass on a mistyped fifth argument, and the standby is then
promoted FOR REAL with `pg_promote`. The claim is the gap: rows written in two batches, one consumed on
the primary, one NEVER consumed, must still decode out of the resumed slot on the NEW primary at or past
the position the old primary confirmed, with `wal_status` still `reserved` or `extended` — a `lost` slot is
the silent-gap class this row exists to catch, and it makes the gap unreadable rather than merely old.
Server identity is proven with it: the promoted node's timeline id grows by exactly one over the id the
standby itself reported before the promote, and that timeline's `NNNNNNNN.history` file parses, its first
field naming the timeline it branched from and its second the switch-point LSN. Four server behaviors
shaped the harness and each has a method, because the intuitive version of each one is wrong. A fresh
IDLE failover slot is NOT synchronizable: the physical slot the standby streams through pins a low
`catalog_xmin` on the primary, `pg_create_logical_replication_slot` inherits it, and the copy the standby
is about to make is stamped with the standby's own newest xid, so the worker refuses it every cycle — the
server's own `DETAIL` says `Synchronization could lead to data loss, because the remote slot needs WAL at
LSN 0/3000060 and catalog xmin 740, but the standby has LSN 0/3000060 and catalog xmin 743.` One consume
does not lift the horizon either (measured: 403 records decoded with the slot still at catalog_xmin 740),
because it moves only when the slot decodes PAST NEW XIDS, so `HaPair::advance_until_synchronized` writes
bursts of one-row transactions and drains, and the leg prints how many rounds that cost — the horizon is
per transaction and not per row, which is why a round of one 10-row insert needed 24 rounds where a burst
converges in a couple (measured). The gate is the STANDBY's own row and it must exclude `temporary`: a copy
that cannot build a consistent snapshot reports `synced` and is then dropped, so `synced` alone passes on a
vanishing row, and the primary's `synced` renders false even beside a perfect copy (the `pgsrc_ha` leg's own
finding), so neither side's `synced` alone gates. The gap's WAL must be FLUSHED on the node before it is
promoted, so the wait is on `pg_stat_wal_receiver.flushed_lsn` (PG17 renamed that column; asking for
`received_lsn` there is an error and not a NULL). And a promoted node keeps naming the vanished standby in
`synchronized_standby_slots`, which makes PG17 hold logical decoding for a confirmation that can never
arrive — the leg PINS that wait (a read that must time out, bounded by the server's own
`statement_timeout`, never left to hang) and then applies the operator's fix, which costs no restart only
because the pair's setting reached the standby through `postgresql.auto.conf` and not its command line: `-c`
beats the file, and only a file value is what `ALTER SYSTEM ''` + `pg_reload_conf()` can clear (the GUC's
context is `sighup`). Objects are named per run and dropped best-effort afterwards. Needs
`LAZYVIEW_TEST_PG_HA_PRIMARY_DSN` + `LAZYVIEW_TEST_PG_HA_STANDBY_DSN` — the harness skips when either is
missing, capability-gated and never by flavor name — and `LAZYVIEW_TEST_REQUIRE_PG_HA=1` turns a missing
pair into a failure. CI runs that test — `pgsrc_failover_failover_slot_resumes_after_promotion` — by name
per major `pg17`–`pg19` in `integration-pgsrc`'s leg "failover
promotion (pg17 + pg18 + pg19, blocking)" (`scripts/pgsrc-legs.d/23-failover-promote.sh`), which owns its
servers: the trio is in no job's `SERVICES`, so the leg brings the pair up through
`scripts/pg-ha-pair.sh reset` and exports the assignments that come back — which is also what keeps six containers
off every pull request that does not touch the PostgreSQL source. That first leg starts no engine;
the separate `pgsrc_failover_engine` entry below does.
The suite's second test, `pgsrc_failover_the_resume_gate_judges_both_sides_of_a_real_fork`, is the
reader's two connect-time gates judged across ONE real fork, and it reads **data back, not only a
verdict** — which is the gap the `pgsrc_resume` verdict leg could not close, since that truth table was
recorded off a promoted server and never met `PgReader::connect`. Three things it pins: a position a
stream saved on the primary before the promote resumes on the promoted node and the stream then hands
over the rows behind it, so a real branch got through the guard and the reader delivered what it owes; a
position PAST the switch point STOPS, and the row behind it is read back ABSENT from the promoted node in
SQL — really gone, not merely unconsumed, which is what makes the stop the right answer rather than a
precaution, and that half is written on the OLD primary of a switchover because that is the only way "a
saved position past the fork" is a position that exists rather than a number the test made up; and the
ORDER of the gates, since the slot the promoted node still carries says nothing about a position on the
dead side of the fork (it is ours, reservable, and its flush position sits behind the saved one, the shape
a resume wants), so `slot::admission` alone answers `Usable` — the leg pins that `Usable` beside the branch
line the run actually got, which is the proof the identity gate is asked BEFORE the slot is. Needs the
same pair; `integration-pgsrc` runs it by name per major in a leg of its own, "failover resume gate
(pg17 + pg18 + pg19, blocking)" (`scripts/pgsrc-legs.d/23d-failover-resume-gate.sh`, its own
`PGSRC_LEG=failover-resume-gate`, no new compose service — the `pg-ha` profile above), with
`LAZYVIEW_TEST_REQUIRE_PG_HA=1` and `LAZYVIEW_TEST_STRICT=pgsrc_` so a missing pair is red and a skip is
red. These reader legs prove the gate, not a recovery an operator sees. The third reader test,
`pgsrc_failover_a_standby_is_waited_for_and_an_unpersisted_copy_stops`, covers the in-recovery wait
and the refused unpersisted copy; CI runs it in "failover standby admit"
(`scripts/pgsrc-legs.d/23e-failover-standby-admit.sh`), with the same fresh-pair requirements.),
`pgsrc_failover_engine` (the development-only running-engine half: three tests cover a branch stop
surviving restart, following a promotion without restart, and restarting across a promotion. Every
stream connect logs the failover readiness verdict in the development source path
(`src/engine/stream.rs:854-869`, `src/pgsrc/ha.rs:695-710`); CI runs the tests in "failover engine
branch stop", "failover engine follow" and "failover engine restart"
(`scripts/pgsrc-legs.d/23f-failover-engine-branch-stop.sh`, `scripts/pgsrc-legs.d/23g-failover-engine-follow.sh`,
`scripts/pgsrc-legs.d/23h-failover-engine-restart.sh`), each with a fresh pair, `LAZYVIEW_TEST_REQUIRE_PG_HA=1` and the
MySQL metadata server.), `pgsrc_failover_meta` (the development-only engine failover with lazyview's
own tables on the PostgreSQL source: one test proves that the slot ack waits for the stream to read
the status save back and that the restarted engine is admitted after promotion. It needs the pair and
`LAZYVIEW_TEST_PG_HA_PRIMARY_CONTAINER`; CI runs it in "failover with lazyview's tables on the source"
(`scripts/pgsrc-legs.d/23g-meta-on-source-failover.sh`), which resets the pair.), `pgsrc_ha` (the H2
failover-readiness verdict of #57: `pgsrc::ha::readiness` against a live primary; its live leg is
one test, because the fixture writes the cluster-wide `synchronized_standby_slots` and a sibling
test on the shared server would be racing it for that GUC. The case plays the operator: a slot
made without the HA flag reads `failover: degraded (…not failover-ready)`, and the recreate
statement the verdict PRINTS —
`SELECT pg_create_logical_replication_slot('<slot>', 'pgoutput', temporary => false, failover => true)` —
is cut out of the printed text and executed verbatim, which is how "the fix names the real
statement" is proven: the same server then reads `failover: ready`. Every verdict runs on its own
session whose startup packet carries `default_transaction_read_only = on` — in force before the
session's first statement, where nothing that runs afterwards can reset it — so a write the
module ever grows fails inside the call instead of becoming a row some check has to notice, and
every verdict first has the server confirm the session really is that session: both
`default_transaction_read_only` and `transaction_read_only` read `on`, and an INSERT of the leg's
own making into its own table is refused by the read-only rule (SQLSTATE 25006, asserted as the
code rather than the sentence), while the operator's writable session is accepted for the same
INSERT — the refusal is the session, not the table, the role or the publication. The leg counts
nothing and waits on no window: its one wait is a bounded condition wait — the shared
`tests/common` helper, 50 ms polls, a value the leg itself chose — on the
`synchronized_standby_slots` setting its own fixture wrote with `ALTER SYSTEM`, because
`pg_reload_conf()` only posts a signal and the verdict must not read whichever side of the
reload it landed on. It deliberately asserts no `pg_stat_database` counters: a
committed-transaction count depends on the driver's session setup, on the server major and on the
statistics timer, so a leg that asserts one has to be calibrated against a measurement — and a
calibrated leg is tomorrow's flake (ruled 2026-12-11, after a first pass pinned such counts and a
probe found that establishing a session is itself charged transactions, differently by shape).
The fixes `readiness` prints are statements to run verbatim, so a name they carry is spelled the
way the server would read it: the slot names need no care because `check_slot_name` has already
refused every name an unquoted identifier could not be, while the publication name — free-form
PostgreSQL by design, `CREATE PUBLICATION "Any Name"` is legal — reaches the printed
`CREATE PUBLICATION` as a quoted identifier with an embedded `"` doubled; the leg runs what it
prints for a name with a space, an upper-case letter and an embedded quote (its `FOR TABLE …`
placeholder filled with the leg's own table), and the server holds the publication under exactly
that name. It also pins the two shapes the lib fixtures can only imitate: the primary renders
`synced` false even beside a real physical slot (the verdict records that column and never gates
on it), and a physical slot's `plugin`, `database` and `confirmed_flush_lsn` are real nulls the
row reader survives with `try_get`. Objects are named per run and torn down before the asserts —
slots, publications, table, database, and the one `ALTER SYSTEM` setting is RESET. Needs
`LAZYVIEW_TEST_PG_DSNS`; CI runs the test by name per major `pg17`–`pg19` in `integration-pgsrc`'s
leg "failover readiness verdict (pg17 + pg18 + pg19, blocking)"
(`scripts/pgsrc-legs.d/17-failover-readiness.sh`) — the only job that runs it,
since a group cell has no PostgreSQL source to read: `scripts/ci-cells.sh`'s `pgsrc` leg and its
rule 7 pin on `tests/pgsrc_ha.rs` route that; the seven server-free rule tests of
`src/pgsrc/ha.rs` are named in the job's `postgres source code` leg
(`scripts/pgsrc-legs.d/01-postgres-source-code.sh`)), `pgsrc_replication` (the
PostgreSQL-as-source logical-replication smoke), `pgsrc_resume` (the resume guard's identity half,
#57's H3: two legs that ask a running server the two questions
[`src/pgsrc/resume.rs`](../src/pgsrc/resume.rs) asks — `IDENTIFY_SYSTEM` and `TIMELINE_HISTORY` on a
`replication=database` session opened by its own `server_facts`, on the transport's own path with the
walsender client and the source-floor refusal included — and check each answer against a second,
ordinary SQL reading of the same fact from the same server: `systemid` against `pg_control_system()`,
`timeline` against the timeline prefix of `pg_walfile_name(pg_current_wal_lsn())`, and `xlogpos`
bracketed by two `pg_current_wal_flush_lsn()` readings around the session — the flush end is the end
`IDENTIFY_SYSTEM` answers with (PostgreSQL's `IdentifySystem()` prints `GetFlushRecPtr()`) and the
end that only moves forward, while the write end `pg_current_wal_lsn()` prints is no bound for it:
WAL reaches the operating system before it reaches the platter, and PostgreSQL leaves such a written
tail unflushed until `wal_writer_flush_after` bytes accumulate or `wal_writer_delay` passes. So the
leg drives that tail on purpose before it opens the session — a second session inserts inside one
transaction that is never committed and is rolled back at the end, and the driving loop's condition
is the server's own pair of ends, read in one statement, with a round bound that FAILS the leg when
the ends never separate. The bracket this leg replaced read the WRITE end, and #867 went red on it
88 bytes under a write end that had not moved: a server in order, not a server disagreeing with
itself. So the bracket is now checked with the two ends apart — the leg asserts `flush <= write` at
both readings, so a helper that read one end twice cannot pass, and `flush < write` at the first, so
a leg that quietly stopped driving says so here instead of going green having measured nothing.
Reading a replication position from the flush end is the suite's convention: `pgsrc_cursor`,
`pgsrc_metrics` and `pgsrc_slot` read theirs from `pg_current_wal_flush_lsn()` too. The second leg
then drives
`verdict` on those live facts: the identity the server just printed goes on, one digit changed in it
stops naming both clusters, a saved timeline above the server's stops with no branch point to name,
and a cursor carrying no identity stops naming the row that has to save one
(`_lazyview_status.binlog_cursor`, the column [`save_position_sql`](../src/meta/postgres.rs) writes —
today's rows carry the cluster id and the database only, no timeline, so the branch rule has no live
cursor to fire on yet). Nothing is created: the slot and publication names the session opens with are
per-run probes that are never made, and the leg asserts afterwards that no slot by the probe name
exists. This leg promotes nothing: it runs on the single-server flavors, and CI's three majors are all on
timeline 1, so the multi-hop history file the branch rule needs is pinned in the module's lib tests, from
bytes recorded off a real promoted pg17.12 — the promote that happens for real is `pgsrc_failover`'s above,
on the `pg-ha` pair. Needs
`LAZYVIEW_TEST_PG_DSNS`; CI runs both by name in `integration-pgsrc`'s legs "resume guard identity
live leg (pg17 + pg18 + pg19, blocking)" (`scripts/pgsrc-legs.d/23-resume-identity.sh`) and "resume
guard verdict code leg (offline, blocking)" (`scripts/pgsrc-legs.d/23b-resume-verdict-code.sh`, the
module's sixteen lib tests, no server) — the only job that runs them, since a group cell has no
PostgreSQL source to open a replication session on: `scripts/ci-cells.sh`'s `pgsrc` leg routes that,
its map rows for the suite being this file's `PGSRC_LEGS` and `PGSRC_PATHS` lines, which rule 7 of
its self-test pins. These two legs prove the reader guard; the separate `pgsrc_failover_engine`
entry above covers the running engine), `pgsrc_slot` (the S2c slot lifecycle on an
ordinary session: the slot of one `LAZYVIEW_INSTANCE_ID` — `slot_name` — is created by
`pg_create_logical_replication_slot` with `failover => true`, read back from `pg_replication_slots`
and dropped, with `drop` idempotent; its second test makes the same failover assertion about the
slot the walsender command `CREATE_REPLICATION_SLOT ... LOGICAL pgoutput (SNAPSHOT 'nothing',
FAILOVER true)` makes, and checks the text lazyview prints for an operator's slot that lacks the
flag — `ALTER_REPLICATION_SLOT <slot> (FAILOVER true)`, run on a replication connection, never a
write to `pg_replication_slots`, which is a view. Needs `LAZYVIEW_TEST_PG_DSNS`; CI runs six cases
of this binary by name in `integration-pgsrc`'s leg "slot lifecycle (pg17 + pg18 + pg19, blocking)"
(`scripts/pgsrc-legs.d/09-slot-lifecycle.sh`) — the two above, and the four that make a foreign
slot a refusal rather than a takeover: a slot of our name that is physical, that carries another
plugin, or that belongs to another database, and dropping a slot this instance did not create. It
is the only job that runs them, since a group cell has no PostgreSQL source to create a slot on:
`scripts/ci-cells.sh`'s `pgsrc` leg and its rule 7 pin on `tests/pgsrc_slot.rs` and
`src/pgsrc/slot.rs` route that. The lost-slot case (row 11 of the PostgreSQL-as-source parity
inventory) makes PostgreSQL kill the slot for real rather than simulate the row that says so: the
case puts `max_slot_wal_keep_size` on the SERVER (`ALTER SYSTEM` + `pg_reload_conf`, waited for on
a fresh session: the setting is `sighup` in `pg_settings` — server-wide, applied by the reload with
no restart, and a session `SET` is the one route that cannot change it), writes WAL past the slot's
`restart_lsn` on both sides of giving it a resume position
(`pg_replication_slot_advance`, so there IS a position to lose) and issues the `CHECKPOINT` that
recycles that WAL — the statement PostgreSQL's own `CreateCheckPoint()` invalidates slots from, so
the trigger is the server's code path and nothing in the case sleeps or hopes. The row must then
agree read two ways: the server's own columns (`wal_status` `lost` or `unreserved`,
`invalidation_reason = wal_removed`, `confirmed_flush_lsn` still printed) and this module's
(`Slot::resume_verdict` → `ResumeVerdict::Lost`, naming the slot, the cause and the gone position),
beside the shape with no row at all — dropped, so no position to name (`ResumeVerdict::Gone`).
Neither path moves `Metrics::full_rebuilds`, with the control that the counter does move when a
build is recorded: no engine runs in this binary, so without the control a `0` would only say an
untouched atomic. Only this module reads the verdict — a running engine consults nothing of it, so
nothing here is documented as an operator recovery an engine performs. CI runs that case by name
per major in `integration-pgsrc`'s leg "slot lost (pg17 + pg18 + pg19, blocking)"
(`scripts/pgsrc-legs.d/09b-slot-lost.sh`) — the only job that runs it, on the same `pgsrc` route as
the cases above. It is a leg file of its own, although it is the same binary as the lifecycle leg,
because it bounds WAL retention for the whole SERVER: reserved WAL is counted against the server's
position, so the WAL it writes and the checkpoint it forces decide the fate of every slot on the
box; one file per leg means its own invocation of the binary, so no other test is streaming while
the bound is on (every test of the binary also takes its turn on the server under the `SERVER`
lock, for the runs that invoke it some other way), and a guard whose `Drop` takes the bound off on
every exit path keeps a process that died mid-leg from leaving the bound standing for whoever runs
next. A PostgreSQL position is read as a value and never compared as text:
[`parse_cursor`](../src/pgsrc/slot.rs) accepts both spellings because pg17 and pg18 print
`0/3246BD0` where pg19 prints `0/03246BD0` (19 pads the low half to eight digits), so a STRING
compare of a position read out of a server row against our own rendering of it is a check whose
verdict depends on how many significant digits the WAL happened to reach — which is how this case
first showed, red on pg19 and green on pg17 and pg18, that green being luck of the position rather
than any property of those majors, until the comparison went through the parse),
`pgsrc_source_select` (the S3b build read of a PostgreSQL source
(#57): six of its eight cases take one view definition through the real pipeline —
`parse_definition` / `referenced_tables` / `plan` over a catalog the test reads from `pg_catalog`
(`pg_attribute`, `format_type`, `pg_index`) — render the plan with `ViewPlan::select_sql`, hidden
`_lv_u<i>` unit and join lineage columns included. The first-build path calls
`Layout::source_sql_family` (`src/pgsrc/build.rs`), whose PostgreSQL arm calls
`dialect::postgres::source_select_labeled` with the layout's column labels, because the build reads
the layout's columns rather than the plan text's names: every item is cast to `text` and given a
quoted layout name, so mixed case survives and an item written without `AS` takes the layout's name.
The live proof separately asks `dialect::postgres::source_select`
directly and **runs that text on the server**. Each of those six cases then pins, from the server,
that unlabeled rendering: every result column comes back as `text` (which is what lets the read ask
the driver for a `String` of each — no `with-*` type feature), every label is the name the plan gives
the column, and the cells are the plan's rows — the join with its `_lv_u0` and `_lv_a1_pk0`, the
aggregate with a NULL group key, the `ORDER BY … LIMIT` tail copied verbatim, `DISTINCT` with
aliased expressions, the `LEFT JOIN` NULL-extension, one row of every type the read carries (the
integers, `numeric`, a float, a boolean, text, `date` at `0001-01-01`, both timestamps, `time`,
both JSONs, `bytea` as hex, `uuid`) beside one row of NULLs, that row read through a name the
server keeps the case of (a backtick-quoted name of the plan's text becomes this family's double
quotes, so its label keeps its case while every unquoted name — a column's or an alias the plan
wrote — is folded by the server). The separate seventh case refuses a plan whose item is written
without `AS` in that unlabeled live proof, naming the item, and shows the server rejecting the plan's
own text outright (the backtick quoting of its hidden unit column), which is why the read is a
`Result` and not a text that quietly falls back. The eighth case,
`pgsrc_source_select_runs_every_statement_kind`, prepares and executes every statement kind produced
by the production sample templates and checks refresh, chunk/unit, lineage, partial and cascade reads
against server oracles. The session carries the GUCs of
`target::postgres::session_setup` (`TimeZone='UTC'`, `DateStyle='ISO'`, `bytea_output='hex'`,
`extra_float_digits=1`) and asserts them back, because those are the text forms the read's values
are. Needs `LAZYVIEW_TEST_PG_DSNS`; CI runs all eight by name in `integration-pgsrc`'s leg
"build read of a PostgreSQL source (pg17 + pg18 + pg19, blocking)"
(`scripts/pgsrc-legs.d/16-build-read.sh`) — the only job that runs them,
since a group cell has no PostgreSQL source to run a plan read against: `scripts/ci-cells.sh`'s
`pgsrc` leg and its rule 7 pin on `tests/pgsrc_source_select.rs` route that), `pgsrc_transport`
(the S2a walsender transport: one real walsender
session — startup with `replication=database`, `CREATE_REPLICATION_SLOT ...
LOGICAL pgoutput`, `START_REPLICATION SLOT ... LOGICAL` — carrying one committed INSERT out of the
slot, which the test then acks, with the assertion made on the server: the slot's
`confirmed_flush_lsn` in `pg_replication_slots` must BE the acked position; needs
`LAZYVIEW_TEST_PG_DSNS`, and CI runs it per major `pg17`–`pg19` in `integration-pgsrc`'s leg
"transport stream + ack" (`scripts/pgsrc-legs.d/05-transport-ack.sh`) — the only job that runs
it, since a group cell has no PostgreSQL source
to read from: `scripts/ci-cells.sh`'s `pgsrc` leg and its rule 7 pin that route), `regressions`,
`rename_invariance`, `soak`,
`soak_widen` (the soak's `SourceDdl` event in isolation), `source_units` and `target_units` (the
unit cursors of a whole-view refresh), `supervisor`, `targets` (many targets per view: every
MySQL-family target is a schema on the one server, the "target down" target is a closed port; the
PostgreSQL legs need `LAZYVIEW_TEST_PG_DSNS`), `tls_harness` (the six cases proving the harness's
own clients speak TLS the way the engine does: four against `pg17-tls`, read on `pg_stat_ssl` (TLS
for a DSN that asks, plaintext for one without `sslmode`, the host-name and `verify-ca` refusals),
two against `mysql84-tls`, read on `Ssl_cipher` (TLS for `require_ssl=true`, and the refusal of the
same DSN with every TLS parameter stripped — the control that makes a cipher evidence about the
parameter, not about a driver default); gated on `LAZYVIEW_TEST_PG_TLS_DSN`/`LAZYVIEW_TEST_PG_TLS_CA`
and `LAZYVIEW_TEST_MYSQL_TLS_DSN`. `LAZYVIEW_TEST_REQUIRE_PG`, `LAZYVIEW_TEST_REQUIRE_PG_TLS` or
`LAZYVIEW_TEST_REQUIRE_PG_TLS_HARNESS=1` makes a missing PostgreSQL TLS pair a failure; the latter two
also gate the MySQL TLS DSN. CI sets `LAZYVIEW_TEST_REQUIRE_PG_TLS=1` and runs all six in
`integration-pg`'s "harness TLS leg" step, and no cell ever runs the binary — `scripts/ci-cells.sh`
routes its legs to that one step), `types`,
`upsert`,
`values`, `view_stats`, `visibility`, `xa`. The other integration binaries in `tests/` are
`failover_source`, `interface_contract`, `json_table`, `leftover`, `meta_own_ddl`, `pgsrc_build`,
`pgsrc_ddl_check`, `pgsrc_engine_stream`, `pgsrc_fence`, `pgsrc_flags`,
`pgsrc_harness`, `pgsrc_items`, `pgsrc_meta_ddl`, `pgsrc_meta_twin`, `pgsrc_preflight`, `pgsrc_stream`,
`public_surface`, `read_endpoint` and `virtual_image_map`.

The catch-up cases of `tests/regressions/catchup.rs` (the `regressions` binary) hold the rules of the
apply that runs off the binlog loop (`src/engine/catchup.rs`; see
[internals](internals.md), "The catch-up after a build"). Each of them pins `LAZYVIEW_SUPERVISOR` to
`adaptive`: that apply is the supervisor's chunked run, and under `off` the engine keeps the inline
one, where no run exists to observe (the [`SUPERVISED`](../tests/regressions/catchup.rs) constant).
`reg_catchup_and_the_inline_apply_agree` changes a joined table once and compares the two paths of the
same lookups — a live version's table read on the loop's session, a new version's shadow read on the
run's own sessions — against the oracle on every target, and holds the run to having applied the
change itself: its own cost line must name the units the lookup resolved, and no catch-up of the view
may have failed, because a failed one is replaced by a rebuild whose catch-up has nothing left to do
and the oracle could not tell the two apart. `reg_catchup_changes_during_the_run_hold_the_floor` lets
one change arrive while the run stands at its park and be refused by one target after the swap (a
trigger on the shadow, which travels with the table when it is renamed), then applies further witness
rows and reads `applied()`: it must stay below that change until the target that refused it writes it.
`reg_catchup_definition_change_mid_run_replaces_the_run` lands a renaming definition change while the
run stands at its park: the live version resumes, the newest definition serves exactly, and the
abandoned shadow and the retired table are gone from every target.

Throughput benchmark:

```sh
cargo run --release --example throughput -- --list
cargo run --release --example throughput -- --dsn mysql://lv:lv@127.0.0.1:33084/bench \
    --scenario join_direct --seconds 30 --writers 8 --batch 50
```

Two maintenance tools are examples too, run by hand (the default `cargo test` neither builds nor
runs them):

```sh
# drop leftover lvt_* schemas on every server of LAZYVIEW_TEST_DSNS, clear the engine log dir
LAZYVIEW_TEST_DSNS="mysql84=mysql://lv:lv@127.0.0.1:33084/lvtest" \
    cargo test --example cleanup_test_schemas -- --exact tool --nocapture
# print the statements of a workload seed (brutal/crash runs) to tmp/out/workload-<seed>.sql
LAZYVIEW_DUMP_SEED=<sub-seed> LAZYVIEW_DUMP_BATCHES=150 \
    cargo test --example dump_workload -- --exact tool --nocapture
```

`tests/bench_throughput.rs` measures the steady state per view shape and flavor the way a
deployment runs: the real `lazyview` binary as its own process (`LAZYVIEW_TEST_ENGINE_BIN`), load
from seeded writers, every rate a delta of the engine's own `/metrics` counters over one measured
window, CPU and RSS sampled from `/proc` in the harness. After each window the views are compared
with their oracle by the server (one `COUNT(*)` plus a checksum over the wire, so the harness never
holds a view). Five shapes, all over the neutral tables `entities`, `items`, `links`, one per
engine run because the engine's counters are process-global: `simple` (filter and projection of one
table), `join`, `aggregate` (`GROUP BY` plus a global aggregate), `cascade` (a chained view fed by
FK cascade deletes) and `setop` (`UNION ALL` with independent incremental branches). Every shape is
incremental: a refresh is allowed, but `full_rebuilds` may not rise (`tests/common/benchwork.rs:30-35`).
Knobs, all optional and all printed in the run header:
`LAZYVIEW_TEST_BENCH_ROWS` (row budget per window, default 6000), `LAZYVIEW_TEST_BENCH_REPS` (5
windows per shape, the medians are printed), `LAZYVIEW_TEST_BENCH_WRITERS` (2 concurrent writer
connections), `LAZYVIEW_TEST_BENCH_SHAPES` (comma list filter), `LAZYVIEW_TEST_BENCH_FULL_MS` (sets
the engine's `LAZYVIEW_FULL_REFRESH_MS`, default `0`),
`LAZYVIEW_TEST_BENCH_MIN_WINDOW_S` (5: the shortest window that counts), `LAZYVIEW_TEST_BENCH_PIN`
(a `taskset` cpu list the run pins), `LAZYVIEW_TEST_BENCH_JSON=<file>` (write the measured windows
as JSON). The PostgreSQL-target leg needs `LAZYVIEW_TEST_PG_DSNS` and prints a visible `SKIP`
without it (`tests/common/pg.rs` `servers_or_skip`), which is a failure wherever the leg has its
subject — the `integration-pg` step `throughput (postgres target)` runs it with
`LAZYVIEW_TEST_REQUIRE_PG=1` and `LAZYVIEW_TEST_STRICT=bench_` exactly for that.
The nightly runs the suite in release and publishes its table —
[the nightly throughput report](#the-nightly-throughput-report).

### Golden plan corpus

The analyzer's golden plan check covers the static view definitions used by the test suites.
`scripts/extract-golden-corpus.py <output-dir>` writes `corpus.tsv` (the definitions) and
`catalog.tsv` (the static tables they resolve against) into the directory you choose. Runtime-built
definitions are recorded as `# skipped:` notes. The lib test in
`src/analyzer/tests/golden_plans.rs` reads that directory through `LAZYVIEW_GOLDEN_CORPUS_DIR` and
renders MySQL and PostgreSQL plans; parse errors, plan errors and Full reasons are included in the
dumps. The corpus and its catalog are generated output, not files to commit.

`scripts/golden-plans.sh dump` wraps the lib test's `golden_plan_corpus_dump` command and sets
`LAZYVIEW_GOLDEN_DUMP`, `LAZYVIEW_GOLDEN_OUT` and `LAZYVIEW_GOLDEN_CORPUS_DIR`. For a local
comparison with a base ref (default `origin/main`), run:

```sh
scripts/golden-plans-local-diff.sh [origin/main]
```

The script keeps its trees, extracted corpora, plan dumps and binaries under
`tmp/out/golden-plans/`; it prints the comparison and exits nonzero when the plans differ.

### Chaos tests

The network-chaos suite (`cargo test --test chaos`) runs the engine against the same test servers
as the integration suites with every **engine** connection routed through a
[Toxiproxy](https://github.com/Shopify/toxiproxy) proxy, so a test can cut, slow or fragment one
connection in the middle of a stream, a result set or a write. The workload writers and the oracle
read the servers directly: only the engine's own links are faulted, which keeps it clear which
side of the fence a finding belongs to.

Toxiproxy is a stateless container in `docker-compose.test.yml` under its own `chaos` profile —
the default stack does not depend on it. One daemon serves the whole host (its API and proxy port
band published on loopback only); the harness never starts a container, and every proxy is named
`lv_<schema>_<role>` and deleted when the test ends. The suite is opt-in like `tests/exclusive.rs`:

```sh
scripts/test-servers.sh compose up --chaos mysql84    # the servers + the toxiproxy daemon
LAZYVIEW_TEST_TOXI=127.0.0.1:18474 cargo test --test chaos
```

Without `LAZYVIEW_TEST_TOXI` every chaos test prints the harness's skip note and passes, so jobs
without a container never run it. `LAZYVIEW_TEST_TOXI_HOST` names the host the container dials
back to when it is reachable under another name (default `host.docker.internal`), and
`LAZYVIEW_TEST_TOXI_UPSTREAM` / `LAZYVIEW_TEST_TOXI_PG_UPSTREAM` point a proxy's upstream at a
server outside the compose network — the tarball mode of `scripts/test-servers.sh`, e.g.
`host.docker.internal:33084`. Each proxy arms its own flavor's upstream; a bounded CI chaos cell
starts all of that cell's servers (at most two flavors) plus the daemon. CI runs the suite wherever
the map routes the chaos binary: in bounded cells covering every blocking flavor (unit `chaos`) for
`tests/chaos.rs` itself and the version-sensitive replication paths (`src/binlog*`, `src/source/*`,
`src/fence*`); in one mixed `mysql84` + `mariadb1011` cell (unit `chaos2`) for `src/meta.rs` and the
orchestration core (`src/engine/*`, `src/supervisor.rs`, `src/coord.rs`, `src/mem.rs`); and in nine
bounded comprehensive cells — three MySQL-family, four MariaDB, one advisory and one supervisor-off
— covering every flavor, the advisory one included (its PostgreSQL target scenarios are a separate
leg of `pgall`). `scripts/chaos-gate.sh` fails the step on any failure
`tests/chaos-known-red.txt` does not list (the plain integration shards are gated the same way, on
`tests/integration-known-red.txt`).

`tests/chaos_recovery.rs` (`cargo test --test chaos_recovery`) is the kill-and-recover suite of the
same family: it kills the **real binary** instead of simulating a crash inside the test process and
measures what a recovery costs — boot, lock wait, streaming, caught up — as a `MEASURED` line
per kill and p50/p95/max per mode. Three modes: `SIGKILL` at seeded points across the whole
lifecycle, plus a crash loop of `LAZYVIEW_TEST_RECOVERY_LOOP` (5) kills each landing during the
previous recovery; `SIGSTOP`, a host that dies without closing a socket, with the replacement
starting while the frozen old process still holds its connections (the lock's lease
`LAZYVIEW_LOCK_LEASE_MS` and the fence decide the takeover, and the old process must write
nothing); and a toxiproxy `reset_peer` on the engine↔source link while a flush is in flight.
What is asserted after every kill is correctness, not duration — durations get budgets once the
nightly distribution exists: the views are exact against their own definitions (no lost and no
duplicated row), no incrementally-maintained view fell back to a rebuild (a whole-view refresh is
allowed), and the saved position advances on every crash-loop cycle.
`LAZYVIEW_TEST_RECOVERY_KILLS` sizes each loop (3, the default; no CI job sets it today, the
nightly running only the soak jobs). The `reset_peer` mode needs
`LAZYVIEW_TEST_TOXI`, the kill with a PostgreSQL target needs `LAZYVIEW_TEST_PG_DSNS`. CI runs the
suite wherever its paths route it (`--select tests/chaos_recovery.rs` is `base lts chaos pgall`):
the MySQL-only kills in the flavor's chaos cell, the two-target kill in the PostgreSQL-target job,
the daemon-free kills in the plain shards — under
`LAZYVIEW_TEST_STRICT=rec_`, so a skip there counts as a failure.

### Running the soak (the release gate)

`scripts/soak.sh` runs, locally, two of the three opt-in modes of `tests/soak.rs`: `soak_smoke_30m`
and `soak_long`; the third, `soak_source_pause`, the runner never runs — CI's `soak-pr` does. The long
run is the release gate: it runs before a `vX.Y.Z` tag ([CI and publishing](#ci-and-publishing)) and
before any pilot. GitHub Actions have time limits, so the multi-hour soak is not a CI job; CI keeps the
bounded ones (`soak-pr`, the 5-minute smoke on `mysql84` and `mariadb1011`, which runs wherever the
map's `soak` unit leads and in every comprehensive run, and `soak-smoke`, the 30-minute smoke on the
same two flavors, the job of `soak.yml` that no pull request runs: it is the nightly's and a manual
run's), and the long mode here runs the very same `soak_long` test.

`soak-pr` runs `soak_source_pause` after its 5-minute smoke, on the same two flavors: two minutes in
which the source's own container is stopped and started while the writers keep writing, the one event
of the long run the smoke cannot perform, because it needs a server it may stop. The job's compose
project is named `lvtmp-soak-ci` for that reason: the soak stops and starts only `lvtmp-soak-*`
containers, so a soak never reaches another test's server. The mode names its server in
`LAZYVIEW_TEST_SOAK_CONTAINERS=source=<c>,target=<c>`; without it the test skips, and the
`LAZYVIEW_TEST_STRICT=soak_` the soak jobs set refuses a skipped soak as a failure.

```sh
scripts/soak.sh smoke [flavor]   # the 30-minute smoke (default mysql84), the whole run under the
                                 # heavy-suite lock, like every suite here
scripts/soak.sh long [hours]     # the release run, 1..72 hours (default 48), on the harness's own
                                 # servers: the soak plan's two throwaways, lvtmp-soak-1
                                 # (mysql84, :34941) as the source and lvtmp-soak-2 (mariadb1011,
                                 # :34942) as the chaos target; the chaos events stop and start
                                 # only those two containers
```

Both build `cargo test --locked --test soak` under the build lock (or through the host's cargo
runner, `LV_SOAK_CARGO_RUNNER`) and then run the one test single-threaded, with the environment
`tests/soak.rs` needs: `LAZYVIEW_TEST_SOAK=<mode>` (without it both soaks skip), a source-only
`LAZYVIEW_TEST_DSNS` (the harness runs one soak per flavor, and two would fight over the chaos
source), `LAZYVIEW_TEST_ENGINE_USER=lvdoc:doc` and `LAZYVIEW_TEST_STRICT=soak_` (a skipped soak is
a failure, as in CI's soak jobs). The smoke takes its DSN from `scripts/test-servers.sh dsns
<flavor>`, so start that server first (`scripts/test-servers.sh compose up mysql84`, or tarball
mode). The long run pre-flights and refuses when its throwaways are not running, accepts only
`lvtmp-soak-*` containers, and never holds the heavy-suite lock while it runs — only around the
pre-flight, so a multi-hour soak does not block the suites. Set
`LAZYVIEW_TEST_SOAK_CONTAINERS=` to run the long mode with no container chaos, on one server.
The run's shape comes from the environment too, each with the default the soak plan uses:
`LAZYVIEW_TEST_SOAK_HOURS` (48) or `LAZYVIEW_TEST_SOAK_MINUTES=<5..=4320>` for the length,
`LAZYVIEW_TEST_SOAK_TPS` (40) and `LAZYVIEW_TEST_SOAK_WRITERS` (4) for the load,
`LAZYVIEW_TEST_SOAK_SEED` (decimal or `0x` hex) to replay the seed a failing run printed,
`LAZYVIEW_TEST_SOAK_CHECK_S` (300; the smoke uses 60) for the interval of the correctness checks,
`LAZYVIEW_TEST_SOAK_RSS_GROWTH_MIB` (64) for the leak check of the long run,
`LAZYVIEW_TEST_SOAK_CHAOS_PER_H` (4) for the rate of chaos events, and
`LAZYVIEW_TEST_SOAK_TOXI=1` to draw the network-fault kind into the long mode's schedule (it needs
the toxiproxy daemon as well).

The soak uses the in-process engine by default. For a release run, set `LAZYVIEW_TEST_SOAK_ENGINE=process`,
`LAZYVIEW_TEST_ENGINE_BIN` to the release binary to test, and `LAZYVIEW_TEST_SOAK_ENGINE_VERSION` to the bare
version reported by `lazyview --version`; the harness checks the full `lazyview <version>` line. The published
musl image uses a different allocator from the test build, so this form is the release check for that binary.
A release build ignores the engine's `LAZYVIEW_TEST_*` hooks, and the network-fault event is refused in
process mode when it is drawn because it needs those test-only proxy settings.

Both forms start with deployment defaults for `LAZYVIEW_FULL_REFRESH_MS`, `LAZYVIEW_BATCH_WINDOW_MS`,
`LAZYVIEW_HEARTBEAT_MS`, `LAZYVIEW_INSTANCE_ID` and `LAZYVIEW_SERVER_ID`, with no metrics token and the
default text log, rather than the short timings of the ordinary in-process test engines (including their
default `LAZYVIEW_FULL_REFRESH_MS=0`). The harness gives the normal engines `LAZYVIEW_DSN` and
`LAZYVIEW_HEALTH_ADDR=127.0.0.1:0`; port `0` lets the kernel choose a port for each engine on a shared
test host. The soak uses that endpoint for `/metrics`, and for `/stats` when the engine is a separate
process. It also passes the run's `LAZYVIEW_SUPERVISOR` to every engine when that variable is set, before
applying event-specific overrides (a CI leg; the release runner does not set one). The target-down event uses a
dedicated engine with `LAZYVIEW_SUPERVISOR=off` so its checks measure the changes kept for a down target
without the supervisor. In the in-process form it also sets `LAZYVIEW_TEST_LAG_HOLD_BYTES=1`; the process
form does not set that hook, and release builds ignore it in any case.

What a run is judged on. A check pauses the writers, waits (bounded) for the engine to apply the
source's position, and only then compares every view with its oracle, both reads in one consistent
snapshot. Routine whole-view rebuilds of a view the engine keeps in `full` mode
(`_lazyview_state.mode`) happen at most once per `LAZYVIEW_FULL_REFRESH_MS` while its tables change.
A maintained full-mode view's own deferred buffer does not hold the engine's reported or saved
positions while it waits for its refresh slot; a start rebuilds that view from a whole read instead
of resuming it. During a routine rebuild, the live buffer holds those positions until the swap.
The soak catch-up reads the engine's reported `lazyview_applied_binlog_pos` (in the process form),
then uses the `/stats` hand-over for the views' positions. With `FullViews::Wait` it waits for
full-mode rebuilds and the oracle comparison includes those views; with `FullViews::Defer` it
defers them within the bound and excludes them from that comparison.
The harness allows one failed connect cycle and one timed-out statement, using the engine's
timeout bounds, plus one full-refresh interval; the post-event settle check uses the same bound.

A view that still disagrees on its re-check ends the run there and then, because a schema that
disagrees with its oracle is not worth 40 more hours, and an `ERROR` or `panicked at` line in the
engine log that check scans ends it the same way. The rest are rows of the report, read once the run
is over: a `WARN` bucket outside the expected list, a rise of one of the four hard-budget counters
(`refresh_errors`, `plans_timed_out`, `binlog_backpressure`, `supervisor_zombie_kills`) that no chaos
event of the run owns, an incremental view rebuilt past the bar its events and the engine's own
documented reasons earned, and the own check of a chaos event — that last row was read by nothing until
#843, so a run whose `stop` event failed still printed `ALL_OK`.

The long run adds the leak check. With the engine inside the test process, it uses the test process's
heap in use when a heap series is available, otherwise its `VmRSS`. Growth over the second half of the
run may not exceed `LAZYVIEW_TEST_SOAK_RSS_GROWTH_MIB`, which is that half's least-squares slope times
the length of that half, and the second half needs at least four samples. The first half is warm-up:
its slope is printed, never judged.

With the engine as a process of its own, each engine process has its own `VmRSS` life series. The same
growth and sample rules apply to lives of at least two hours; shorter lives are listed as `NOT JUDGED`,
not passed. In a run of 24 hours or more, the schedule keeps engine-restarting events in the first half
only, and the memory check fails if no process engine was eligible to judge.

A source outage the run causes itself explains two things while it lasts, and nothing else: the
`WARN` lines that name the lost server, and rises of `refresh_errors` and `supervisor_zombie_kills` —
the refreshes due while the server is away fail and are retried, and the write that was in flight is
fenced. The reported-position stall watchdog rides with them, being a clock rather than a verdict, and
the check that ends the outage waits for that same position to catch up, so one that is really stuck
still fails. Every other `WARN`, every other counter and every `ERROR` fail the run as they always
did. `report.md` has a "source outages" table — each outage with the number of those `WARN` lines and
the rises put down to it — and the totals of all of them on one line at the top, so what a run was
allowed because it caused the event itself is the first thing a reader sees.

Every run writes its log, `summary.txt` and `DONE` (`ALL_OK`, or `FAILED <check>`) into its own
directory under `tmp/out/lvs-soak/runs/` (`<utc>-smoke-<flavor>`, `<utc>-long-<hours>h`), and prints
the path of the one-page `report.md` (with `report.json` and `samples.csv` beside it) that the
harness writes under `tmp/out/lvs-soak/runs/`. The script exits non-zero when the run or one of its
checks failed.

The report separates whole-view rebuilds into `incremental: N` and `full-mode, by design …: M` in
each check row and in the run's top-level rebuilds line (the cadence is printed as `every <interval>`
or `on every flush`). `report.json` carries the same split under `whole_view_rebuilds`; when a rate is
measurable, the run line and its JSON `line` string include rebuilds per full-mode view per minute.
Full-mode views are expected to rebuild on that cadence while their tables change, and their rate is
judged separately; incremental views remain subject to the per-view rebuild rule.

### The nightly scale report

`src/scale_check.rs` answers, on the schedule, the question a profile only asks once: **what does
one unique id of one flush window cost the core?** It is the owner's question of 2026-12-06 — "it
should be near O(1) per unique main id — is it?" — and it is answered in process, with no server:
one `Core` with `views` targets on one table, driven the way the read loop drives it through ONE
flush window of `n` unique ids — per id one rows event plus the read loop's per-item byte check
(`flush_due_within` asks `over_bound` once per item, and one row of one autocommit transaction is
two items, TABLE_MAP and ROWS), then the `commit` of the whole window, then the flush (`due` /
`complete` until the core starts nothing more). The shapes: an integer PK and a VARCHAR PK (the
tuple id) at `n` = 1k / 10k / 100k unique ids with one target (the id sweeps, the ones the rule
below compares), and 10 and 100 targets on a 10k-id tuple window (the fan-out, reported as
context); three rounds per shape, medians.

What it reports per unique id is **counted work**, the model #607 reported on: the allocations the
core's own thread made, from the counting `#[global_allocator]` of `src/alloc_measure.rs`. A count
is the same number on every runner — the host and a GitHub runner agreed to the allocation on every
column while their wall columns differed — so the nightly's verdict cannot depend on how loaded the
machine is. Nanoseconds per id are printed beside each count as context and decide nothing. `feed`
is the read loop's per-item path, `flush` the generation's drain; the two are counted apart because
that is where a term that grows with the window shows up first.

The job is **advisory and nightly-only**: `continue-on-error: true`, never a required check, never
on a pull request (its workflow triggers are the schedule and a manual run). `scripts/scale-check.sh`
turns the check's `SCALE_CORE` lines into a job-summary table and applies the one rule — per-id
counted work at n = 100k more than **2x** (`SCALE_MAX_RATIO`) the n = 1k value of the same shape is
work per id that grows with the window, a super-constant term: annotate it with `::warning::`,
naming the step of the window that grew (`feed` or `flush`). A warning, never a red run. What does
fail, as `::error::`, is a report that cannot be trusted: no `SCALE_CORE` line at all (the test
never ran), or a shape of `all_cases()` missing (a case renamed or dropped, which would otherwise
leave the nightly green over a report that quietly stopped measuring it). The test's own assert is
that the window really went through the core: every id of every target left it exactly once.

The measured table and what it says about the engine's scaling live in
[performance](performance.md#measured-scaling-the-nightly-scale-check) — the single
home for scale numbers; this section keeps only how the check works and how to run
it.

Run it by hand (the release binary is what makes the wall column mean anything):

```sh
cargo test --release --lib -- --exact --nocapture --test-threads=1 scale_check::core_scale \
  2>&1 | tee tmp/out/scale-core.log
scripts/scale-check.sh --summary tmp/out/scale-report.md tmp/out/scale-core.log   # the nightly's report step
```

`LAZYVIEW_SCALE_CASES` (a comma list of the case names — `int1000` … `tuple100000`, `views10`,
`views100`, or `*`) narrows the sweep for a local round; the nightly never sets it, and
`scripts/scale-check.sh` fails a run that reported fewer shapes than `all_cases()` holds.

### The nightly throughput report

`tests/bench_throughput.rs` answers the other half of "what does it cost": **how many changes a
second does a view of a given shape keep current, on this server family, while its rows stay
exactly right?** It is the owner's request of 2026-12-09 — a document may publish only a throughput
number a run produced — and the answer comes out of the nightly's advisory `throughput` job
(the [`throughput`](../.github/workflows/nightly.yml) job, PR #676), which runs that suite in **release** on three
legs. The rates themselves, what each column of its table is and the rule for citing one live in
[performance](performance.md#throughput-the-nightly-report) — the single home for throughput
numbers; this section keeps only how the job works and how to run it.

The job has **no pull-request tier at all**: not a fast tier, not `ci:full`, not a path a diff can
select. Its gate is the workflow's own `on:` — `schedule` (02:17 UTC) and `workflow_dispatch`, no
`pull_request` (the `on:` block of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)) — so no pull request can run it, which is
also why the job lives in `nightly.yml` and not in `ci.yml`: a job of `ci.yml` is a job some run of
some pull request can reach, and every one of those needs a `scope` output, a check name in
`scripts/ci-cells.sh --jobs` and a slot in `ci ok`'s allowlist to keep honest about a job that must
never block anything.
`scripts/ci-cells.sh --self-test` **rule 11** ([rule 11 of `scripts/ci-cells.sh`](../scripts/ci-cells.sh)) is what keeps that
shape: it fails when the job grows a `pull_request` trigger or a `needs`, loses
`continue-on-error`, stops running `scripts/throughput-check.sh` with its args, builds in debug,
changes its three legs, stops naming the engine it spawns, promises rounds it does not measure,
drops the artifact, lets the `*_only` dispatch inputs stop gating each other, or stops pinning the
nightly toolchain to `ci.yml`'s. The two report scripts and `nightly.yml` itself route to `base`
(the path map of [`scripts/ci-cells.sh`](../scripts/ci-cells.sh)): the base jobs are the whole cost a change to a report can cause a
pull request — widened to the comprehensive matrix a typo in a table would cost it, and narrowed to
nothing the reporter's own `--self-test` would stop running. The suite's **correctness** gate is
separate and stays a pull request's, and it has two legs: the `c` shard of the integration cells
runs `tests/bench_throughput.rs` for real (the source table, `bench_throughput_shapes`; the `c` row
of the `SHARDS` table of [`scripts/ci-cells.sh`](../scripts/ci-cells.sh)), and `integration-pg`
runs the PostgreSQL-target leg (`bench_throughput_pg_target`) in its own
`throughput (postgres target)` step on the `mysql84` plus `pg17` (full tier) / `pg19` (fast tier)
pair the XA step uses. The cells never run that name: the `LEGS` table of
[`scripts/ci-cells.sh`](../scripts/ci-cells.sh) hands it to `integration-pg` and `--skips` filters
it out there, the shape `tests/xa.rs`'s target test uses — a cell has no PostgreSQL server, and
before #737 the leg ran in shard `c` anyway and went green on zero PG numbers after one `MEASURED`
note saying it measured nothing. It cannot go green quietly now: `LAZYVIEW_TEST_REQUIRE_PG=1` plus
`LAZYVIEW_TEST_STRICT=bench_` turn a run with no target into a failure (`tests/common/pg.rs`
`servers_or_skip`), the step requires the test by name, counts the `PG-LEG` lines
(`tests/common/pg.rs` `leg_ran`; zero is an error) and refuses a JSON without windows of
`leg: "pg"`. So a nightly that goes quiet cannot hide a broken throughput suite, a red nightly
blocks nothing, and neither leg goes green without reaching a server.

What one leg does: boot its servers (`mysql97` on :33097, `mariadb123` on :33123, or `mysql97`
plus `pg19` on :35437 for the target leg), prove they are up before any measurement
(the "prove the servers are up before any measurement"
step of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)), print their exact versions so the rates belong to a
named build and not to a flavor name (the "server versions" step of
[`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)), then build the
release binary and the suite from the same commit (the "build the release binary and the throughput suite"
step of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)) and run
one test by name — `bench_throughput_shapes` on the two source legs, `bench_throughput_pg_target`
on the target leg — under
`LAZYVIEW_TEST_ENGINE_BIN=target/release/lazyview` (a harness that quietly ran a stale binary
would publish numbers for a build that does not exist), `LAZYVIEW_TEST_BENCH_REPS=3`,
`LAZYVIEW_TEST_STRICT=bench_throughput` (a skip is not a measurement in a job that owns its
subject), `LAZYVIEW_TEST_REQUIRE_PG=1` on the target leg, and `LAZYVIEW_TEST_BENCH_JSON` for the
machine-readable copy (the env of the "measure … (3 rounds per shape)" step of
[`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)). The three legs share a cargo cache keyed
`throughput-release` that only `main` writes (the `save-if: github.ref == 'refs/heads/main'` on the
[`throughput`](../.github/workflows/nightly.yml) job's cache step), and every
run uploads its logs and its JSON as the artifact `throughput-<leg>` — 30 days, `if: always()`,
because the numbers are the artifact of an advisory job and a red one included holds the rounds
that did measure (the "upload the run (the JSON windows, the log, the
engine logs)" step of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)).
The servers always come down with `docker compose down -v`
(the "stop the servers" step of
[`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)).

`scripts/throughput-check.sh` then writes the job-summary table and is the only thing that decides
what is publishable. It holds **no rate threshold** — a slower number is never red, because the
table is a report and the budgets belong to a pull request, not to the nightly — and it exits 1
only over a run that cannot be trusted: a shape of `tests/common/benchwork.rs` missing from the
table, no libtest `test result:` line, a suite that failed or was counted ignored, a printed `SKIP`,
no `bench start` header for the leg, an empty `engine_bin`, fewer rounds than `--rounds` promised,
a median that is not a positive rate, a `TABLE` line of another flavor or leg than the command
names, or a JSON artifact without a shape's windows or without its build sha
([the header comment of `scripts/throughput-check.sh`](../scripts/throughput-check.sh)). A noisy night earns `::warning::`s instead of an error:
rounds disagreeing by over `--spread-warn` (default 25 %) on `events/s` or `rows/s`, or a runner
whose PSI `some avg10` for cpu or io crosses `--psi-warn` (default 25 %), or a loadavg above the
runner's cpu count (`scripts/throughput-check.sh`'s option comment,
warning sites in [`report()`](../scripts/throughput-check.sh)). Every summary opens with what
the numbers were taken on — runner, arch, image, VM, cpu model, cores, memory, loadavg, PSI and the
build sha ([`runner_context`](../scripts/throughput-check.sh)) — because a rate without its machine is an
anecdote. Two self-tests keep the reporter honest, and `lint` runs both: `--self-test`, whose
fixtures are made of the real line shapes and which reads the required shapes and the four test and
header names back out of `tests/` so a renamed test breaks the self-test rather than publishing an
empty table (`scripts/throughput-check.sh`'s shape list, and the
"throughput-check.sh self-test" step of [`.github/workflows/ci.yml`](../.github/workflows/ci.yml)), and rule
11 above, which keeps the nightly running *this* script with *these* legs and rounds.

Run one leg by hand — the release binary is what makes a rate mean anything, and these are the
job's own commands:

```sh
cargo build --release --bins --test bench_throughput
LAZYVIEW_TEST_ENGINE_BIN=target/release/lazyview \
LAZYVIEW_TEST_DSNS="mysql97=mysql://lv:lv@127.0.0.1:33097/lvtest" \
LAZYVIEW_TEST_STRICT=bench_throughput LAZYVIEW_TEST_BENCH_REPS=3 \
LAZYVIEW_TEST_BENCH_JSON=tmp/out/bench-throughput-mysql97.json \
  cargo test --release --test bench_throughput -- --exact --nocapture --test-threads=1 \
    bench_throughput_shapes 2>&1 | tee tmp/out/throughput-mysql97.log
scripts/throughput-check.sh --summary tmp/out/throughput-mysql97.md --leg source \
  --flavor mysql97 --rounds 3 --json tmp/out/bench-throughput-mysql97.json \
  tmp/out/throughput-mysql97.log
```

`--test-threads=1` is not ceremony: a rate is only a rate when nothing else on the machine was
competing for the engine's cpus during its window. The suite's own knobs (`LAZYVIEW_TEST_BENCH_ROWS`,
`_REPS`, `_WRITERS`, `_SHAPES`, `_FULL_MS`, `_MIN_WINDOW_S`, `_PIN`, `_JSON`, with their defaults)
are listed above with the suite. A `workflow_dispatch` of the nightly takes `throughput_only` (and
`scale_only`, default off) to run one advisory check without the soak graph
(the `workflow_dispatch` inputs of the `on:` block
of [`.github/workflows/nightly.yml`](../.github/workflows/nightly.yml)) — how a branch proves a change to a report before merge,
which is what the workflow's manual trigger is for.

### The throughput guard

`scripts/throughput-check.sh` publishes the table and refuses to publish a run it cannot trust, but it
holds **no rate** — a slower number is never red there. `scripts/throughput-guard.sh` is the half that
can see a regression (PR
[#761](https://github.com/kirmorozov/lazyview/pull/761), the owner's ask of 2026-12-13 to make sure the
MySQL-family rates do not drift while the PostgreSQL-source work lands), and it runs in the same
advisory `throughput` job, as the step right after the check step, on the servers that job already has
up. Like every step of that job it is `continue-on-error`: a confirmed red opens an owner issue, it
never closes anyone's merge.

A **cell** is one `(leg, flavor, shape) × one rate` (`events_s` or `rows_s`), and its input is
`throughput-check.sh --cells` — the machine-readable twin of the published table, written only for a run
that script already found publishable, so the trust gate lives once. What a run is judged against is
never a percentage somebody picked: it is the **floor `F`**, the lowest median that cell's *green
reference nights* published. Those nights are the cell's `K` lines in
[`scripts/throughput-baseline.tsv`](../scripts/throughput-baseline.tsv) and they are the only nights the
band is measured over at all — the centre `C` (median of the nightly medians), `F`, the spread `T` (the
widest relative disagreement between the cell's own nights) and the watch line `W` (the median of the
per-night minima) all come from that kept set in `band()`. `T >= 1` makes the cell **blind** rather than
red: a drop there would be indistinguishable from the noise the cell itself measures. The floor is a
minimum rather than centre-minus-spread because the measured night-to-night spread of ONE build of ONE
commit on this shared four-core host is 25–67 %: a band wide enough to hold that is a band a halved
engine walks through.

A night the cell has a reading for but does not keep is a night that measured while its runner was
**contended**: `reject()` leaves it out when its median sits below the floor its own cell-mates derive
for it, by more than that cell's spread — judged against its cell-mates and a measured margin, never a
constant — and its numbers stay in the file as `C` lines, because what a contended host measures is
evidence, just not a reference. The rule that comes out of it, and the measurement behind it
(`scripts/throughput-guard.sh`'s own header, on `a55ae2b4`):

> **A night the cell excludes moves no part of that cell's band.** Before this, `F` was the minimum over
> *every* `C` line of the cell, so one night at 420 in a cell whose green nights published 1000, 1100
> and 900 made the floor 420 — and a run at 500, half the centre, exited 0 with "no confirmed
> regression". A contended night was deciding for itself what "slower than anything this cell has
> published" means. The self-test cases *"the rate of an excluded night is no longer the floor"* and *"a
> night the cell excludes moves no part of its band"* pin both halves, and a cell is never silently
> un-gated by an exclusion either: where excluding strangers would leave fewer than two green nights,
> they are all kept and the band stays as wide as its data, said out loud by `--make-baseline`.

Two consequences a reader of a nightly run should expect:

* **An excluded rate shows up as a candidate, never as the bound.** In the twelve nights the committed
  band was measured from that is two of them — `48846317597-mariadb123` (2 readings) and
  `48599266607-mysql97-pg19` (9 readings) — and a run judged against one of those exits 3 with
  `Throughput guard candidate`, because one draw is not a regression: the guard re-measures exactly those
  shapes once, independently, on the servers the job already has up, and only two draws below the same
  floor are a red (`--remeasure-cmd` is how the nightly hands it the command; without a re-measure a
  candidate stays a warning).
* **A cell's floor is always some green night's own rate**, so the lowest `K` line of a cell *is* what
  that cell gates on until greener nights arrive. `--validate-baseline` stopped printing "run
  `--make-baseline`" for that: regenerating changes nothing, and the number is the floor precisely
  because a green night published it — the `K` line is where that fact lives.

`--validate-baseline` reads a band file and refuses one that would gate nothing or gate the wrong thing,
with `::error::` and exit 4: a median that is not a positive number, `min..max` that does not contain the
median, a round count below 1, a cell no band can be measured from, a cell with fewer nights than
`--min-nights` (3), a cell with fewer than two green references, a cell with **no `K` line at all** (its
band would be every night it holds, strangers included), and — the one that keeps the file honest — any
`K` mark that disagrees with what `reject()` decides for those very `C` lines when it is asked with no
`K` line in scope, so a file can never vouch for its own exclusions. A stale mark is an error rather than
a warning precisely because the nightly gates on the committed file and not on the script: `reject()`
changed without `--make-baseline` would otherwise keep gating on the dragged floor the old marks wrote.
What stays a named warning is an excluded night (it says so with the floor its cell-mates derive) and a
blind cell. So: **`K` lines are generated, never hand-edited** — a baseline is regenerated with

```sh
scripts/throughput-guard.sh --make-baseline tmp/out/cells/*.tsv \
  --out scripts/throughput-baseline.tsv
```

and the diff is reviewed like any other code, because every number in it is a number a green nightly
measured and its provenance is in the line itself (`M` the machine and recipe of a night, `C` a reading,
`K` a green reference). The committed file holds 120 cell readings over 12 group-nights, of which 109 are
green references: 30 cell-metrics, 29 able to go red and 1 reported blind, and
`--validate-baseline` names each of the 11 excluded readings with the floor its cell-mates derive.

`lint` runs both halves of that (`scripts/throughput-guard.sh --self-test`, thirteen cases over fixtures
of the real line shapes — the four decisions, like-with-like, the noise rule with its independent
re-measure, the report, and the committed band — and "committed throughput baseline is self-consistent",
which validates the committed file), and the nightly's own invocation is pinned: `scripts/ci-cells.sh`
**rule 11** fails when the job stops running the guard with these args, and the path map routes both
`scripts/throughput-guard.sh` and `scripts/throughput-baseline.tsv` to `base`, so a change to the guard
costs a pull request the six cheap base jobs and nothing heavier. Exit codes: `0` nothing confirmed, `1`
at least one cell red, `2` usage, `3` a candidate needs the second draw, `4` it could not judge at all
(no cells file, no baseline) or `--validate-baseline` refused the committed band — never a silent green,
because a guard that cannot judge must not look like a guard that found nothing. A confirmed red leaves
the run through the nightly's `throughput-guard-report` job: `--report` turns the verdict files of the
three legs into one issue labelled `throughput-regression`, commented on rather than recreated each
night, with the numbers, the band and the commits since the baseline build's sha.

## Coverage

`make coverage` (which runs `scripts/coverage.sh $(ARGS)`) measures the production-line
coverage figure quoted in the README: an instrumented build (`-C instrument-coverage`), the
lib tests, then every integration test binary against each server of `LAZYVIEW_TEST_DSNS`,
one at a time (as CI runs them), merged and exported with `llvm-profdata` / `llvm-cov`
(needs the `llvm-tools` rustup component).

Test coverage: 81.7 % of production lines combined (48,763/59,688; integration + unit), nightly
coverage run [52096229292](https://github.com/kirmorozov/lazyview/actions/runs/52096229292) of
2026-12-27 on main `5a4dd56`, re-measured nightly; how it is measured: [this section](#coverage).

* The figure counts production code only: `tests/`, test-only files and inline
  `#[cfg(test)]` modules are excluded (the owner's rule of 2026-11-05). "Test-only file"
  means four things, all applied in `scripts/coverage-summary.py`: the file is
  `#![cfg(test)]`; it is what some `#[cfg(test)] mod x;` includes — `src/dedup/consumer/tests.rs`
  is test code because the only module that names it sits under `#[cfg(test)]`, and a
  production `mod` of the same name elsewhere puts it back; it is what a `mod` (gated or not)
  INSIDE a test-only file includes, transitively — the rule runs to a fixpoint, so a chain of
  those is one rule, not three — which is how `src/analyzer/tests.rs` reaches `tests_rename.rs`
  through `#[path = "tests_rename.rs"] mod tests_rename;` with no cfg of its own; or, inside a
  kept file, it is the line range of a `#[cfg(test)]` item, found by brace matching. The second
  rule came with the nightly workflow (#633) and was not cosmetic: when the 90.6 % figure was
  measured (2026-11-05, `21c950a`) the unit tests were still inline `#[cfg(test)] mod tests { … }`
  blocks, which the last rule excluded; they have since moved into 14 files of their own, and
  between the move and the fix those 11,287 instrumented lines — ~98 % "covered", by the tests
  themselves — counted as production code. Any coverage figure printed in that window was too
  high on the unit side and too low on the integration side. `scripts/coverage.sh --self-test`
  (which `lint` runs, like every other `scripts/*.sh` self-test) fabricates a crate with exactly
  that shape and refuses a percentage that counts it.
* `make coverage` needs `LAZYVIEW_TEST_DSNS` set; `make coverage ARGS=--lib-only` gives the
  lib-test-only figure.
* The suites that need more than one server, a server of their own, or a change of `GLOBAL`
  state skip visibly unless their opt-in variable is set (each is documented in
  [Tests](#tests) above): `LAZYVIEW_TEST_REQUIRE_MULTI` (multi-server scenarios; they fail
  instead of skipping when `CI=true` or `=1`), `LAZYVIEW_TEST_EXCLUSIVE` (scenarios that
  restart a server, purge its binlogs, kill its sessions or need it idle),
  `LAZYVIEW_TEST_GLOBAL_BINLOG_COMMIT`, `LAZYVIEW_TEST_GLOBAL_TZ`,
  `LAZYVIEW_TEST_GLOBAL_BINLOG_COMPRESS`, `LAZYVIEW_TEST_PURGE_BINLOGS` (GLOBAL changes).
* `CARGO_BUILD_JOBS` defaults to 1 inside the script: instrumented builds of the lazyview
  crate need much more memory than plain ones (export a higher value to override).
* The report lands in `target/coverage/`: `report.md`, `summary.json`, `cov.lcov`, `html/`
  and `logs/`.
* `scripts/coverage.sh` also carries the CI modes the nightly workflow uses — `--build`,
  `--cell`, `--unit`, `--legs`, `--merge-report`, `--summary` and `--self-test` — additions,
  not replacements: the local one-shot above is unchanged by them.
* `--merge-report` refuses to report when the tree is a different commit from the one
  `--build` recorded in `cov-bins/SOURCE_SHA`: the denominator comes from the binary and the
  test-only decisions from the source tree, so a rebase between the two changes which lines
  count. Rebuild, or report from a checkout of the recorded sha; `COV_ALLOW_SHA_MISMATCH=1`
  says you meant it. `COV_WARN_BELOW` moves the 90 % bar for an experiment.
* `scripts/coverage-summary.py` takes `--category NAME` (headline wording per category) and
  `--json PATH`; its five-positional-argument form is unchanged, so nothing that called it
  before has to change.
* `default_<hash>_<n>_<m>.profraw` files can appear in the repository root while a suite that
  starts the engine runs, and `.gitignore` ignores them. They are not junk: the harness starts
  the engine with `.env_clear()` (`tests/common/engineproc.rs`), so the child never sees
  `LLVM_PROFILE_FILE` and its runtime names the file itself in the inherited cwd — those files
  are the out-of-process engine's production counters, and `collect_engine_profraw` in
  `scripts/coverage.sh` gathers them into the category's set (that is what makes the engine's
  lines count at all). Files left behind mean the run died before the gather step, and the
  next run's number is missing the engine's counters for those tests. In the CI modes the
  harness's own files are named `%p-%4m.$COV_TAG.profraw` — the job's tag is in the name
  because the report job unpacks every cell's set into one directory, and the runners reuse
  pids freely.

### The nightly coverage workflow

`.github/workflows/coverage.yml` publishes **three** production-line numbers every night at
03:37 UTC (80 minutes after `nightly.yml`'s 02:17, so the two never compete for runners), all
three measured on **one** instrumented build (`-C instrument-coverage`, no debuginfo, the
pinned toolchain's `llvm-profdata` / `llvm-cov`) and all three with the exclusion rule above:

| number | what ran to make it | what it answers |
|---|---|---|
| **integration-only** | the integration suites only — every `tests/*.rs` binary against real servers, plus the engine the harness spawns | how far the integration tests alone reach into production code (the owner's ask of 2026-12-06; the headline, first line of the summary) |
| **unit-only** | the lib + bin unit tests only | how far the unit tests alone reach |
| **combined** | both sets | the figure the owner's 90 % bar of 2026-11-05 was measured on — the only one the below-bar `::warning::` guards |

Each category keeps **its own** `.profraw` set and its own merged `.profdata`; the three are
never merged into one another's denominator. The `coverage-report` artifact (30 days) holds
`cov.lcov`, the HTML and `summary-<category>.json` / `report-<category>.md` per category; it is
also what the next night downloads to print the integration-only and unit-only **deltas**
against the previous night. When it is gone (a first nightly, or past retention) the summary
says there was nothing to compare with rather than inventing a delta, and a category whose
profiles never arrived reads `NOT MEASURED`, never 0 %.

The workflow is **advisory**: `schedule` + `workflow_dispatch` only — never `pull_request`,
and no required check or branch protection reads it, because PR CI time is the constraint
(owner, 2026-12-01 and 2026-12-03). A `workflow_dispatch` runs from any ref, which is how a
branch proves this file before it merges. A suite that goes red there prints its result, emits
a `::warning::`, and still contributes the lines it executed, because the profile set is
packed and uploaded under `if: always()`. A run job turns red only when the workflow itself is
broken — the servers never came up, or the instrumented binaries wrote no profile at all
(the `count_prof` check in `scripts/coverage.sh`) — because those two make the number a lie
rather than a measurement.

What it runs is not a matrix of its own: the cells come from `scripts/ci-cells.sh --cells`,
each cell's suites from `--binaries`, the other jobs' filters from `--skips`, the servers and
their ports from `docker-compose.test.yml`, every suite through `scripts/ci-run-binaries.sh`,
and the known-red verdicts through `scripts/chaos-gate.sh`. Adding a suite to CI adds it to
coverage with no edit to the workflow — that is the test for "reuse, not a second matrix". The
default set is `--cells "groups supoff chaos2"`: 16 integration cells — the MySQL and MariaDB
shards A–E with the slow tier included (coverage wants every test), the four supervisor-off shards
A–D, one mixed `mysql84` + `mariadb1011` chaos cell, and the supervisor-off chaos cell. The fault
paths in `src/` are flavor-independent, the same argument that keeps the chaos binary out of the
plain shards — plus the PostgreSQL target matrix with the `pg17-tls` verify-full leg of #521, the
mysql-family-source × `pg17` grid, the
`pg17` + `pg18` + `pg19` source job with the S2a-tls walsender-over-TLS leg, the multi-server
job, and the unit tests — that last one the WHOLE lib binary, through the script's own `ci_run`
helper, with `--skip scale_check::core_scale`: the nightly's benchmark of the dedup core is 13
minutes of that job and buys no line this report needs, since `nightly.yml`'s `scale` job measures
that sweep in release. It is the same skip `ci.yml`'s three debug lib steps carry, and rule 6b of
`scripts/ci-cells.sh --self-test` reads these `ci_run` lines exactly to refuse losing it. A
`workflow_dispatch` with `full_matrix` switches to
`scripts/ci-cells.sh --cells full` — 32 integration cells: 23 group cells plus nine bounded chaos
cells (three MySQL-family, four MariaDB, one advisory and one supervisor-off), with the advisory
pre-release group included. What is left out cannot add a line of `src/`: the soaks
(timed, not behavioural), the image/e2e/scan jobs, and the cluster lanes.

The historical cost replay from main run `47672629370` (the same jobs, uninstrumented, before the
bounded-chaos change) recorded 16,970 s of test time ≈ 4.7 runner-hours and a 9.1-runner-hour push
over 56 jobs. Those figures are not a current `full_matrix` estimate; a current dispatch cost must
be measured rather than inferred from the old matrix. The workflow never runs beside a pull request.

Two properties of the number to keep in mind when reading one, both inherited from the local
method: it is a **lower bound** — crash and chaos tests `SIGKILL` the engine, and a process
killed by a signal writes no profile, so those runs' counters are lost — and the engine's own
process counts only because `collect_engine_profraw` gathers the `default_*.profraw` files its
`.env_clear()`'d child leaves in the job's workspace root (the bullet above); without that
step `src/main.rs` reads 0 %.

## Image

* `ghcr.io/kirmorozov/lazyview` is based on `gcr.io/distroless/static-debian12:nonroot`, pinned by
  digest in the `Dockerfile`. It has no shell and no package manager. It includes tzdata
  (`/usr/share/zoneinfo`) and the Debian CA bundle; lazyview does not use the bundle (see
  [TLS](configuration.md#tls)). `/lazyview` is a static musl binary. The release musl binary uses
  mimalloc as its global allocator (musl-only dependency, `src/main.rs`) so freed memory is
  returned to the OS: musl's own allocator keeps freed pages (#868). glibc builds and the library
  use the system allocator. One multi-arch image covers `linux/amd64` and `linux/arm64`.
* It runs as `65532:65532` (`nonroot`) with `ENTRYPOINT ["/lazyview"]`, exposes port 8080 and has
  `HEALTHCHECK ["/lazyview", "healthcheck"]` (every 30 s). It writes no files.
* Tags:
  * `edge`: the latest push to `main`.
  * `sha-<commit>` (7 hex digits): every published build; commit images are retained for 90 days.
  * Releases (`vX.Y.Z` git tags): `X.Y.Z` and `X.Y` (including `0.2`), `X` for non-0.x releases,
    and `latest`. Pre-release tags (`v1.2.0-rc.1`) publish only `1.2.0-rc.1` (plus `sha-<commit>`).
    Release, `edge` and `latest` images are never deleted.
  * The published release is v0.2.0 (2026-12-27). Use `0.2.0` or a release digest for a released
    build; `edge` means only the latest build of `main`.
* Pushed images carry BuildKit provenance (`mode=max`) and SBOM attestations, and a signed GitHub
  build-provenance attestation (substitute `edge` only when the latest `main` build is intended):

  ```sh
  docker buildx imagetools inspect ghcr.io/kirmorozov/lazyview:0.2.0 --format '{{json .SBOM}}'
  docker buildx imagetools inspect ghcr.io/kirmorozov/lazyview:0.2.0 --format '{{json .Provenance}}'
  gh attestation verify oci://ghcr.io/kirmorozov/lazyview:0.2.0 --owner kirmorozov
  ```

## Building the image

* `make docker`: image for the host architecture, loaded into the local Docker as `lazyview:dev`
  (`IMAGE=` changes the tag). To run it: `make docker IMAGE=lazyview:local`, then use
  `lazyview:local`. `docker-compose.example.yml` builds the same image (target `runtime`).
* `make docker PLATFORMS=linux/amd64,linux/arm64 PUSH=1 IMAGE=ghcr.io/kirmorozov/lazyview:tag`
  pushes a multi-arch image. Without `PUSH=1` the result is an OCI archive in
  `tmp/out/lazyview-oci.tar`. Multi-platform builds need a docker-container buildx builder (the
  default `docker` driver supports them only with the containerd image store). So when the
  current builder uses the `docker` driver, the Makefile creates and uses one named
  `lazyview-multiarch`. `BUILDER=<name>` selects another builder. With plain buildx, run
  `docker buildx create --use --driver docker-container` once.
* The Makefile does not explicitly request provenance or SBOM attestations; add them with
  `DOCKER_FLAGS='--provenance=mode=max --sbom=true'`.
* `make docker-smoke [IMAGE=...]` checks a loaded image: `--version`, exit code `2` without
  configuration, user and entrypoint, healthcheck, no shell. CI runs the same target.
* `make image-digests` prints the current digests of the pinned base images, to refresh the pins.
  Dependabot also proposes base image updates weekly.
* Plain `docker buildx build .` works too. The build stages cross-compile on the build platform
  with cargo-zigbuild (no QEMU). BuildKit cache mounts keep the crate downloads, and a separate
  layer keeps the compiled dependencies.

CI's `image smoke + end-to-end` job uses `scripts/ci-image-build.sh` to build one OCI archive per
architecture with max provenance and SBOM, loads each archive into Docker for the smoke tests, and
uploads the `image-archives` artifact. The image-scan job scans the downloaded archive, and
`publish-image.yml` uses `scripts/ci-image-publish.sh` to push those archived bytes and assemble the
multi-arch index rather than rebuilding a different image.

## CI and publishing

Workflows in `.github/workflows/`:

* `ci.yml` classifies every run in its `scope` job and the other jobs only read the result. The
  ONE definition of what a run runs is `scripts/ci-cells.sh` (#449): a **path → units map**
  (first matching glob wins; a path no line matches selects `full`, so a gap in the map costs
  runner time and never a missed test), the **legs** (which job runs which test of which binary),
  and the **cells**. A unit is a named group of jobs — `none`, `base`, `lts`, `slow`, `groups`,
  `supoff`, `chaos2`, `chaos`, `soak`, `soak30`, `pg`, `pgall`, `pgsrc`, `multi`, `e2e`,
  `cluster`, `full` — and a run gets the union of the units its paths select.
  `scripts/ci-cells.sh --explain` prints the table (units → check names → test binaries →
  flavors, per event); `--explain BASE HEAD` adds the routing of each path of that diff and the
  checks it needs; `lint` runs the script's `--self-test`, which fails on a gap: a tracked `src/`
  or `tests/` path with no rule, a test no job runs, a leg whose filter matches nothing, one of
  the routes rule 7 pins, or a pull-request step that would pay for the nightly's benchmark of the
  dedup core (rule 6b, under `src/scale_check.rs` below).
  * a **draft pull request** runs the `base` jobs and nothing that needs a server or a container
    (a prose-only draft is narrower, as below): `lint (fmt + clippy)`, `helm chart (lint + render)`,
    `build test binaries`, `unit tests` (from that artifact), `golden plans`,
    `supply-chain (cargo-deny: advisories + licenses)`, `library shape (--no-default-features)` and
    the two `optional features` jobs — minutes, which is what makes pushing work in progress cheap.
    Marking the PR ready (`ready_for_review`, one of `ci.yml`'s pull-request types) is what starts
    the heavy set.
    `ci.yml` is the only workflow that **runs checks** on a pull request: the other two that
    trigger on `pull_request` are `ci-full-label.yml` and `ci-selected-label.yml`, both only for
    `types: [labeled]` — each has one job that dispatches `ci.yml` for its own label and is
    skipped for any other, so neither runs checks of its own (see the `ci:full` and
    `ci:selected` bullets below).
  * a **ready pull request** runs `base` plus the checks its changed paths select:
    `src/engine/*` the latest-LTS cells with the slow tier, the supervisor-off cells, one mixed
    chaos2 cell on `mysql84` and `mariadb1011`, the four blocking cluster lanes, the bounded soak and
    the PostgreSQL target; `tests/chaos.rs` the chaos binary in bounded cells covering every blocking
    flavor; `src/dedup/*`
    and `src/intset.rs` the latest-LTS cells of every family with the slow tier, which rule 7 of
    the self-test pins. The map is the list, and
    `scripts/ci-cells.sh --explain BASE HEAD` shows it, per path, for a diff. `scope` reads the
    PR's own file list from the API, and a list it cannot read takes the full set: a run never
    guesses smaller than its diff.
  * a **prose-only pull request** — every one of its paths routes to `none`: a file under `docs/`,
    a `*.md` outside `.github/` and `.claude/` (the map sends those two directories to `base`),
    or `LICENSE` — runs `lint` and `unit tests`, and the `golden plans` job reports a docs-only
    no-op: minutes, and no test binary is built. `.github/workflows/ci.yml`, the CI scripts
    (`scripts/ci-*.sh`), the known-red files the gate reads (`tests/*-known-red.txt`), the compose test stack with its `docker/initdb/` files,
    and the manifest and lockfile are not prose: the map routes each of them to the full set. The
    other workflow files are not on that list: `publish-image.yml` routes to `base e2e`, and
    `nightly.yml`, `soak.yml` (the graph it calls, #327) and `ci-full-label.yml` to `base` under
    `.github/*` — a pull request that touches one of them runs those jobs, not the full set.
    `src/scale_check.rs` is the exception at the other end: a `cfg(test)`-only report of the lib test
    binary that no cell reads, so it routes to `base` alone and its leg in `scripts/ci-cells.sh` is
    `none` — the `none` leg is what tells the self-test that the run which has that test is the
    nightly. The three debug steps that take the WHOLE lib binary — `unit tests`, the `optional
    features` jobs and `library shape (--no-default-features)` — each filter it out with
    `--skip scale_check::core_scale`: one debug run of the sweep is 823 s of an 841 s lib run
    (measured 2026-12-14) and the wall column it prints there means nothing. Rule 6b of the
    self-test (#791) is what keeps those skips in place. Over the same `invocations()` record rules
    3 and 5 read — the steps of `ci.yml` and `soak.yml`, the `# ci-run-block:` step bodies under
    `scripts/`, and `scripts/coverage.sh`'s `ci_run` lines as `coverage.yml`'s unit category — it
    fails lint on any step that runs the `lib` binary without `--exact` and with nothing, filter or
    skip, that keeps the benchmark out. A step that pins its tests with `--exact` states on its own
    line what it runs (the shape of `nightly.yml`'s own `scale` run, which runs the benchmark on
    purpose), and a filter that cannot match the name — `lint`'s `otel::` copy-set run — never
    reaches it. The shape it refuses is the one that cost two green pull requests a red: the
    library-shape job was written once without the skip, 15–22 min of that job's 25-minute cap went
    to the sweep, and runs 49325750656 of #773 and 49474327750 of #778 were cut off at the cap
    (2026-12-14/15). It is rule 6 for a different measurement: rule 6 keeps the 30-minute soak off a
    pull request, this keeps the nightly's benchmark off it. The nightly's own coverage job sits
    inside the rule for the same reason — its unit category runs that same whole lib binary,
    instrumented ([the nightly coverage workflow](#the-nightly-coverage-workflow)) — and a second
    check of rule 6b reddens lint when the reader stops SEEING `scripts/coverage.sh --unit` skip the
    benchmark, because a rule that guards a run it can no longer read guards nothing. There is no
    workflow-level `paths` filter, so `unit tests` reports on every pull request (a required check
    that never reports blocks the merge forever).
  * the **`golden plans`** job generates the MySQL and PostgreSQL plan dumps at run time and compares
    them at the PR head and at the pull request merge ref's first parent (the main tree the head
    binary was built on); a `workflow_dispatch` keeps its merge-base comparison. Identical plans
    pass; moved plans report the diff count and first 40 lines per family in the job summary and fail
    unless the PR carries `plans-change`. A push to `main` generates and caches the pushed commit's
    plans for later pull requests instead of comparing them. The corpus and dumps are generated,
    never committed.
  * the label **`ci:full`** on a pull request runs the COMPREHENSIVE set on the pull request's own
    run, **draft included** (lv-super, 2026-12-03): the author gets the full proof from the PR's own
    run, with no second run of the same head sha. Before it the draft flag won, so a labelled draft
    ran only the fast base set while the author paid for a manual full run of the same commit; an
    unlabelled draft still runs just that fast `base`
    set. `ci-full-label.yml` still dispatches `ci.yml` when the label is *added* — a trigger cannot
    be filtered by label (`labeled` inside `ci.yml` would start a run for every label, and a run that
    skips its jobs leaves skipped check-runs on the head), so that is the only moment the label
    itself starts a run, and it is now the way to get the full set on a commit that will not be
    pushed again (a finished PR where the author adds the label instead of an empty commit), not the
    only way to get it. The `pull_request` event does not fire on a label, so adding it costs exactly
    one run; when that run is green, `scripts/ci-cover.sh` lets it cover the PR's next run of the
    same sha. That dispatch is a `workflow_dispatch` too, and since #327 it runs exactly what the PR's
    own `ci:full` run runs: the 30-minute smoke is no check of `ci.yml` at all (it is `soak.yml`'s
    `soak-smoke`, `scripts/ci-cells.sh` rule 6), so the two differ only in their event, and a completed
    successful pull request run of the same head covers a manual run like any other tier (the cover
    bullet below). Only `ci:full` and `ci:selected` have label-dispatch workflows; any other label,
    including `plans-change`, starts both workflows but skips their jobs without dispatching `ci.yml`.
  * the label **`ci:selected`** on a pull request runs the PATH-SELECTED required set — the
    units a *ready* pull request of the same diff runs — on the **draft** (owner, 2026-12-06:
    "will it speed up ci/cd?"). It is not the cheap draft base set and not the comprehensive
    `ci:full`, and when both labels are present `ci:full` wins. `ci-selected-label.yml`
    (mirrors `ci-full-label.yml`) dispatches `ci.yml` with `selected=true` + `pr_number` when
    the label is *added* — the `pull_request` event does not fire on a label, so the label
    costs exactly one run — and a push to a PR already carrying the label reads it from the
    event payload; the same mode is a `workflow_dispatch` input for a head that will not be
    pushed again. This is how lv-super's lander proves a head: it adds `ci:selected` once the
    head has a guard PASS marker, the required checks go green while the PR is still a draft,
    and `gh pr ready` waits for those check-runs to have SUCCEEDED on the exact head. A
    selected run never gets the 30-minute soak (rule 6 of the self-test keeps `soak30` false
    for every pull request), and a selected run whose PR file list cannot be read takes the
    full set instead of guessing smaller. When the lander then marks the PR ready, the
    one-proof-per-commit rule does the rest: `scripts/ci-cover.sh` finds the completed
    successful `ci:selected` run of the exact same head sha (a `workflow_dispatch` is a
    candidate like a `pull_request` run, and since #790 the proof may be spread over several
    such runs — the draft's `base` run and the `ci:selected` dispatch together stand for the
    checks neither ran alone) and **covers** the `ready_for_review` run — only
    `run scope` + `ci ok` execute, ~1–2 min instead of the path-selected set again (measured
    on one head: 59 jobs / 68 m 13 s against 2 jobs / 1 m 47 s). The path-selected set still
    runs once per head, now on the draft; the saving is the ready-gate wall clock. There is no
    per-job partial skip: the reuse is the same all-or-nothing rule, and a required check is
    skipped only when its check-run on the exact head SUCCEEDED — a failed, pending, absent or
    foreign-sha proof never covers, so that run still executes its set.
    `scripts/ci-cover.sh --self-test` cases 15–16 pin exactly that: a green `ci:selected`
    draft run covers the ready run; the same proof missing one integration cell, FAILED, or on
    another sha does not; and a base-only (fast) run never covers a `ci:selected` run, whose
    cells must actually execute.
  * the label **`plans-change`** tells the `golden plans` job that moved plans are intentional. When
    the comparison finds differences, the label makes the job report the diff and pass instead of
    failing; the diff count and first 40 lines per family stay in the job summary. Adding it starts
    workflow runs of `ci-full-label.yml` and `ci-selected-label.yml`, but both `dispatch` jobs are
    skipped for `plans-change` because their conditions require `ci:full` or `ci:selected`; it does
    not start a `ci.yml` run. A later `pull_request` run reads the PR's current labels through the
    GitHub API, falling back to the event payload if that lookup cannot decide, so a re-run sees a
    label added after the original event.
  * a **push to `main` or a `v*` tag** gets the COMPREHENSIVE set (`full`): every supported
    flavor with the slow tier included, the chaos binary in bounded cells covering every flavor,
    the multi-server job, every PostgreSQL grid, the bounded soak and the image — but not the
    30-minute smoke, which the nightly runs on main. Concurrency is per workflow and ref: the
    next push to a pull request's branch cancels its in-flight run, a run of `main` is never
    cancelled — one goes, at most one waits, and a newer merge replaces the waiting run.
  * a **manual run** (`workflow_dispatch`, `gh workflow run ci.yml --ref <branch>`) gets the same
    comprehensive set of `ci.yml` a push to `main` gets, so no 30-minute smoke in it: that smoke is a
    job of `soak.yml` since #327. A branch proves the smoke and the two advisory cluster legs with
    `gh workflow run nightly.yml --ref <branch> -f long_soak=true` (without the box, that run proves
    the smoke alone) — the wrapper's `soak` job forwards that box to `soak.yml`, and dispatching
    `soak.yml` by name works once the file is on the default branch (`ci.yml` has no `long_soak` box
    any more).
  * **one proof per commit** (lv-super, 2026-12-03): a run of `ci.yml` short-circuits when the
    COMPLETED, SUCCESSFUL runs of `ci.yml` on the SAME head sha have already passed every check this
    run would run. The `scope` job asks `scripts/ci-cover.sh --decide`; on a cover the scope keys come
    back empty, so every job of the run skips, `ci ok` is green and names the covering run or runs
    (ids, tier, URLs) in its summary, and the run costs two executed jobs — `run scope` and `ci ok`.
    The rules are all in `scripts/ci-cover.sh` (its `--self-test` runs in `lint`, and one case fails
    the build if a `ci.yml` job could still start on a covered run):
    * a candidate shares this run's `head_sha`, is `status=completed` and `conclusion=success`,
      is a `pull_request` or `workflow_dispatch` run, and is never the run itself. A push to `main`
      proves main's tree, not a pull request's merge ref, so it is never a candidate — and a push to
      `main` or a `v*` tag and the nightly never short-circuit either: main proves itself every time.
    * it covers by a SUBSET test on check names, read PER CHECK over EVERY usable candidate at once
      (#790): a check counts when SOME completed successful run of this head has its SUCCESS check-run
      on that exact head, so the checks this run needs — from `scripts/ci-cells.sh --jobs`, the same
      names `ci ok` reads — may sit in different runs of the head (the shape that brought this: a
      draft's `base` run plus the `ci:selected` dispatch that skipped those base jobs under #647).
      One run covering alone is still the usual case and is then the one named; when only their union
      covers, `covered_by` names EVERY run the decision used, newest first, and the job summary links
      each. A red, cancelled, in-progress or queued run contributes no check and enters neither the
      union nor `covered_by`. The tier (full ≥ ready ≥ fast) is read off the job names of the union
      the cover used, never off a label.
    * no run of `ci.yml` has a manual-only check any more (#327): the 30-minute smoke and the two
      advisory cluster legs are `soak.yml`'s jobs, so a manual run's proof set is exactly the
      comprehensive set of this file and a completed successful pull request run of the same head
      covers it under the same all-or-nothing rule. A run of `soak.yml` is never covered: the schedule
      proves its own tree and a manual run of it is an explicit ask.
    * a stale proof is no proof: the candidate started within `LV_COVER_MAX_AGE_HOURS` (24) and at or
      after the pull request's base commit date, so a run from before `main` moved — which tested an
      older merge ref — never covers.
  * the **nightly** (`nightly.yml`, 02:17 UTC) runs the soak graph only — `soak.yml`'s `soak-smoke`,
    its `soak-proved` guard, the two advisory cluster legs and `report`, below — because every push to
    `main` already ran the comprehensive set on that very commit; the two jobs it runs outside that
    called graph are its own advisory reports, `scale`
    ([the nightly scale report](#the-nightly-scale-report)) and `throughput`
    ([the nightly throughput report](#the-nightly-throughput-report)).
  * **the soaks**: the 5-minute `soak-pr` on `mysql84` and `mariadb1011` is the pull request's
    soak; it runs wherever the map's `soak` unit leads (`tests/soak.rs`, `tests/common/soak*`,
    the orchestration and the replication core) and in every comprehensive run, and the job ends with
    `soak_source_pause` on the same flavor — the two-minute source outage of
    [running the soak](#running-the-soak-the-release-gate), on the job's own `lvtmp-soak-ci-*` server.
    The 30-minute `soak-smoke` of `soak.yml` is NEVER a pull request's check, not `ci:full` and not a
    diff of the soak's own files, and that is held in three places, none of them the wording of a
    job's `if:`:
    `scope` keeps `soak30` false for every pull request and rule 6 of the self-test fails the map if
    it ever stops doing that; `soak.yml` has no `pull_request` trigger at all — grep `^on:` of
    `.github/workflows/soak.yml` for it (`workflow_call` and `workflow_dispatch` only, main
    ~:46-60) — and the self-test fails if it grows one, or if `ci.yml` ever calls `soak.yml`; and
    `soak-proved` turns any run of that graph red whose smoke did not actually run and pass, so an
    excluded leg cannot pass as a nightly that ran. It is the nightly's on `main` and a manual run
    of the nightly's on a branch.
  * a test whose subject is a **PostgreSQL target** (`pg::servers_or_skip`,
    `LAZYVIEW_TEST_PG_DSNS`) does not belong in the catch-all shard of the integration cells: no
    cell has a PostgreSQL server, so there it can only print `SKIP`, and the job-ending skip guard
    of #285 reads a `SKIP` in a job that holds the test as a failure, with no allowlist. Placement
    is three coordinated pieces — the shape `tests/indexes.rs`, `tests/xa.rs` and
    `tests/bench_throughput.rs`'s target leg use: a **legs**
    line in `scripts/ci-cells.sh` naming the test and the `pg` unit (that is what adds its `--skip`
    to `scripts/ci-cells.sh --skips`, which every cell passes to its shard, so a test is filtered
    out of the cells only because another job runs it); a **path rule** for the suite that selects
    `pg` too (rule 2 of `--self-test` fails when a leg runs where the suite's own rule does not
    route, so editing the map cannot silently un-run the leg); and a step in `integration-pg` that
    runs the test BY NAME with `LAZYVIEW_TEST_REQUIRE_PG=1` and `LAZYVIEW_TEST_STRICT=<prefix>`,
    tees into `$LV_TEST_LOGS` and greps its own log, so neither a missing `... ok` nor a printed
    `SKIP` can leave the step green. `build test binaries` runs `scripts/ci-cells.sh --self-test` on the
    built manifest, so a leg whose filter matches no test, or a test no job selects, breaks the
    build instead of shipping uncovered. Concretely:
    `tests/xa.rs::xa_shed_rows_on_a_postgres_target_are_repaid_by_the_unit_sweep` runs in
    `integration-pg`, step "XA rows shed on a PostgreSQL target (one whole read)" — the step's name
    predates PR [#889](https://github.com/kirmorozov/lazyview/pull/889), which inverted the premise it
    was named for: the whole-view debt a shed leaves on a PostgreSQL target is now repaid by the unit
    sweep (`whole_view_sweeps` +1, `whole_view_refreshes` unmoved, no chunk above
    `LAZYVIEW_QUERY_CHUNK`), while the XA bound still refuses the whole branch around it — on pg17 (the
    comprehensive tier) or pg19 (the fast one) next to the `mysql84` source, and the cells never
    get it.
* **What a pull request lands on** (lv-super, 2026-12-03): every check
  `scripts/ci-cells.sh --required BASE HEAD` names for its diff is green on its exact head — the
  checks of `--jobs` for the selected units, minus the advisory legs, which are
  `continue-on-error`. No separate full run per PR: the PR's own ready run is what covers the diff
  (the 2026-11-30 rule of one full dispatch per PR touching `src/` cost every PR a second run, and
  #301's soak lesson is now the map's: a soak path selects the soak). A green full
  `workflow_dispatch` run of `ci.yml` on the exact head still lands on its own, being a superset. A
  covered run is no evidence of its own: `scripts/ci-cover.sh` leaves its checks SKIPPED on the head,
  and a skipped check-run proves nothing either way — the landing gate reads only the latest EXECUTED
  check-run per name on the exact head (a skipped or a superseded-cancelled entry is no evidence), so
  the green checks that count are the covering run's, which sit on that same head sha — for a PR
  the lander readies, that run is its own `ci:selected` run on the draft (bullet above). The landing
  pass reads the same names (see [COMMITTING.md](COMMITTING.md)), and `ci ok` stays the one aggregate
  check a branch ruleset requires.
* The integration matrix builds once (`build test binaries`; the unit tests run from the same
  artifact, so a run compiles the test profile once) and then runs only cells: (server group × binary
  shard), each cell downloading the test binaries, starting its group's servers with one
  `docker compose up` and executing its shard against all of them. `scripts/ci-cells.sh` is the
  one definition of the cells: a pull request runs the cells of its units (`--cells UNIT...`, the
  latest-LTS group's 5 for the `lts` unit alone — and those same 5 in the comprehensive set too
  since #606: lv-super's ruling of 2026-12-06, main and the nightly run the latest-lts tier) and
  the comprehensive set is 32: 23 group cells (5 + 5 + 5 + 4 + 4 — the latest-LTS group next to
  the mysql, mariadb, advisory and `LAZYVIEW_SUPERVISOR=off` legs, the last two with no shard E)
  plus nine bounded chaos cells (three MySQL-family, four MariaDB, one advisory and one
  supervisor-off), with at most two flavors per cell. Rule 10 of the script's own `--self-test` keeps it that
  way: it fails when a comprehensive run stops including the latest-LTS cells, when a pull
  request's paths start running cells they did not before, or when `ci.yml`'s header states a
  count other than what `--cells full` gives.
  `integration-multi` runs the multi-server scenarios against `mysql84`, `percona97` and
  `mariadb130` together (`LAZYVIEW_TEST_REQUIRE_MULTI=1`). Failures are gated by
  `scripts/chaos-gate.sh`: an unlisted FAILED test fails the step; a test listed in
  `tests/chaos-known-red.txt` / `tests/integration-known-red.txt` passes the step and shows in
  the job summary with its issue — and a listed test that PASSES fails the step until its line is
  removed, so a declared red cannot outlive the issue that justified it (the gate's own parser is
  checked by `--self-test` in the lint job).
* A step's commands do not have to sit inside the workflow file. GitHub parses a `run:` block that
  contains an interpolation as **one expression**, and an expression has a length cap (quoted 21,000;
  every byte of the block counts, block-scalar comments included). Past the cap the whole file fails
  to parse: no job of the run starts, there is no failing step to read, and the only symptom is a 422
  `Exceeded max expression length` from the workflow that dispatched the file — `ci-selected-label.yml`
  (#689, the way #482's wall was found). So a step body big enough to approach the cap is a script the
  step calls: the `integration` job's shard-D step is `run: scripts/ci-shard-d.sh` — 21 characters, no
  interpolation — with the four matrix values its body reads arriving as that step's `env:` entries
  (`LV_MATRIX_RUN`, `LV_MATRIX_GROUP`, `LV_MATRIX_SHARD`, `LV_MATRIX_SUPERVISOR`
of the "integration tests (shard …)" step of [`.github/workflows/ci.yml`](../.github/workflows/ci.yml)). Its block had reached 18,406 of those characters with 10
  interpolations, so the next row of its filter list was the cliff. Such a script says which step it
  is with a marker line in its header, within its first eight lines:

  ```
  # ci-run-block: integration "integration tests (shard <shard>)"
  ```

  Only the job id is read — the reader takes the line's third field — and the quoted step name is for
  the reader's eye; the eight-line window is the `head -n 8` of the two readers, which discover these
  files the same way. They are the gates that read a step's scope out of `ci.yml`, and both run in
  `lint`: `scripts/ci-cells.sh`'s `invocations()` attributes the script's
  `scripts/ci-run-binaries.sh` runs to the named job (its [`step_scripts`](../scripts/ci-cells.sh) discovery and the reader), so the rule "the workflow runs exactly the binaries the legs say"
  still sees shard D's per-flavor `ddl` run — a binary no leg names, which is why case 3a of its
  `--self-test` ([case 3a of `ci-cells.sh --self-test`](../scripts/ci-cells.sh)) pins exactly that — and
  `scripts/named-flakes-check.sh` runs its workflow extractor over the same marked scripts
  ([`nf_step_scripts`](../scripts/named-flakes-check.sh), appended to the workflow file set in
  the same script), so the `^test <name> ... ok$` greps, the `lv_shard_d_proof <binary> <test>` pair and the
  `--exact`/`--skip` filters that now live in the script stay checked, in the scope they were read in
  before the move. The two self-tests cover the marker from different sides: `ci-cells.sh --self-test`
  proves the marked side, since the case 3a pin above is what fails when the marker line is dropped,
  and `named-flakes-check.sh --self-test` proves both sides — its `phantom_script_case` name blocks
  inside a marked step script, while the same name in an unmarked one is ordinary shell its extractor
  never reads (the `phantom_script_case` fixture of
  [`named-flakes-check.sh --self-test`](../scripts/named-flakes-check.sh)). So a new step body under `scripts/` needs
  that one line and nothing else — and losing it is the trap: the step's scope vanishes from both gates
  **silently**, and only a self-test says so. The fast check that a workflow file still parses is a `workflow_dispatch` of it on a branch
  with no pull request (`gh workflow run ci.yml --ref <branch>`): GitHub answers the dispatch itself at
  once, so an over-cap block is a 422 there in seconds rather than an hour of a run that never started
  — and it proves the file only, never the checks, which are the pull request's own run's job (the
  bullets above).
* Prose in a CI script can turn into a gate, because `scripts/named-flakes-check.sh`'s pinned-path
  reader is line-wise and comment-blind. It pulls every `::`-qualified path out of `scripts/**` and
  the non-workflow files of `.github/**` (the workflow YAML goes through its own extractor, and the
  gate's own file is exempt — its fixtures name paths of the throwaway repo they build), and a path
  followed straight away by a **colon** is read as a MODULE FILTER: `a::b::tests::` means "every
  test of that module", so the module has to hold a `#[test]` somewhere in the tree. A line that
  merely mentions such a path is judged when the path is the unambiguous shape — one with a `tests`
  segment (`analyzer::tests::group_scope:` passes because tests really do live under it) — and on a
  line the reader sees PUT TO WORK, every `::`-path is, the comments on that line included: such a
  line carries `--exact` or `--skip`, or is a `for t in …` list, a `scripts/ci-cells.sh` LEGS row, or
  a backslash continuation of one. That last half is the trap for a comment. A `--skip` line whose
  trailing comment ends the benchmark's own path with a colon reddens lint with "the module filter
  … matches no test anywhere in the tree", because `scale_check::core_scale`
  ([the nightly scale report](#the-nightly-scale-report)) is a test and not a module, so the test the
  filter demands cannot exist and the step goes red on a sentence rather than on a lost name — #802
  hit it writing the comment above `scripts/coverage.sh`'s `--skip scale_check::core_scale` line. The
  rule for CI-script prose: name the path inside the sentence and end the sentence with a word — "the
  benchmark `scale_check::core_scale`", never "`scale_check::core_scale:`". Backticks, quotes and the
  word after it change nothing: the reader judges the `::` token, not the text around it. `docs/` and
  `tests/` are outside that reader's file set, so documentation prose may name a path however it
  reads best.
* The PostgreSQL jobs: `integration-pg` (the majors of the target floor — `pg17` + `pg18` + `pg19` —
  as a TARGET on the baseline source `mysql84`; the `chaos_tgt_pg_` scenarios run here, next to the
  daemon; a run of the `pg` unit alone gets the newest GA major, `pg19`, and `pgall` or a full run
  the whole grid), `integration-pg-multi` (every MySQL-family source against the baseline target
  `pg17`; the `pgall` unit) and `integration-pgsrc` (development-only PostgreSQL as a SOURCE over the majors its
  floor keeps, `pg17` + `pg18` + `pg19` — `MIN_SOURCE_MAJOR` in `src/pgsrc/transport.rs`;
  `pg14`–`pg16` are gone from `docker-compose.test.yml` as well: the target floor of 2026-12-06
  left them no target code either), with the
  logical-replication smoke, the `pgsrc_transport` walsender legs (stream + ack, transaction
  boundaries + heartbeat, and a TLS leg against `pg17-tls`), the `pgsrc_slot` slot lifecycle and its
  lost-slot leg — that one its own file, because it bounds WAL retention for the whole server
  (the `pgsrc_slot` entry above) — the
  `pgsrc_ha` failover-readiness verdict, the `pgsrc_items` item streams, the `pgsrc_preflight`
  connect and table-name planning probes, the `pgsrc_cursor` cursor
  grammar, the `pgsrc_source_select` build read, the `pgsrc_stream` quiet-source leg (the published
  tables idle on a busy server: the keepalive advances the slot, and the ack never runs ahead of the
  save, #801), the `pgsrc_failover` promotion leg (a real `pg_promote` of a streaming standby, on a pair
  of its own that the leg starts itself through `scripts/pg-ha-pair.sh` — the `pgsrc_failover` entry
  above) and its sibling, the `pgsrc_failover` **resume-gate** leg
  (`scripts/pgsrc-legs.d/23d-failover-resume-gate.sh`, `PGSRC_LEG=failover-resume-gate`, pg17 + pg18 +
  pg19, blocking), which runs that suite's second test by name on a pair the leg starts and RESETS itself
  through the same script, with `LAZYVIEW_TEST_REQUIRE_PG_HA=1` and `LAZYVIEW_TEST_STRICT=pgsrc_` so a
  missing pair is red and a skip is red; `scripts/named-flakes-check.sh` and `scripts/ci-cells.sh` read
  that file's `PGSRC_CMD` / `PGSRC_LEGS` / `PGSRC_PATHS` lines and the name is in
  `scripts/ci-pgsrc-legs.sh`'s `PGSRC_LEGS_PINNED`, so nothing else in the CI tables carries it — and the
  two `pgsrc_resume` resume-guard legs (its identity read back from a live
  server, its truth table offline) as leg files — one per row of its matrix, in
  `scripts/pgsrc-legs.d/` — so the job has ONE test step, `run: scripts/ci-pgsrc-legs.sh`, the
  generic runner (the bullet below); each per-major leg run
  on all three pins with the test's own name grepped out of its log so a skip cannot be green.
  The failover set also includes `scripts/pgsrc-legs.d/23e-failover-standby-admit.sh` for the third
  reader test, `scripts/pgsrc-legs.d/23f-failover-engine-branch-stop.sh`,
  `scripts/pgsrc-legs.d/23g-failover-engine-follow.sh` and
  `scripts/pgsrc-legs.d/23h-failover-engine-restart.sh` for the three engine tests, and
  `scripts/pgsrc-legs.d/23g-meta-on-source-failover.sh` for the metadata-on-source test. Each resets
  its own pair and is pinned in `scripts/ci-pgsrc-legs.sh`'s `PGSRC_LEGS_PINNED`.
  The target floor has a step of its own in `integration-pg` — "target floor (a pre-17 PostgreSQL
  target is refused at connect)", a `lib` leg
  (`target::postgres::connect::tests::the_target_floor_refuses_16_and_accepts_17`) that boots no
  server and is gated by the same by-name grep; `scripts/ci-cells.sh` keeps it a `base` + `pg` leg.
  On the comprehensive tier `integration-pg` also boots
  `mysql84-tls` (a `mysql:8.4.13` with `--require-secure-transport=ON`, the flag the managed
  parameter family sets) next to `pg17-tls` and runs the six `tls_harness` cases in the step
  "harness TLS leg (pg17-tls + mysql84-tls, six cases, blocking)": it sets
  `LAZYVIEW_TEST_PG_TLS_DSN`/`LAZYVIEW_TEST_PG_TLS_CA` (from `scripts/pg-tls-cert.sh`) and
  `LAZYVIEW_TEST_MYSQL_TLS_DSN` with the require switches — `LAZYVIEW_TEST_REQUIRE_PG_TLS=1`
  turns a missing TLS pair into a panic, `LAZYVIEW_TEST_STRICT=harness_` turns the suite's skip
  paths into failures — and names every case and greps its own log for each one, so a green step
  there has run all six.
* **The PostgreSQL-as-source job's legs are files, not workflow steps** (#725): `integration-pgsrc`
  has ONE test step, `run: scripts/ci-pgsrc-legs.sh`, and every row of its matrix is a file of
  `scripts/pgsrc-legs.d/` (`01-`…, file order = run order, the runner's glob). A leg file is fields
  plus one command line, no shell logic: its header carries
  `# ci-run-block: integration-pgsrc <step name>` within its first 8 lines (the `# ci-run-block:`
  convention described above, one level deeper), then `PGSRC_LEG=<id>` — the row's name, its log
  stem and the label in the runner's output, unique in the directory — `PGSRC_MAJORS=( pg17 pg18
  pg19 )` for one run per major, or `PGSRC_SERVER=<flavor>` for one run with that flavor's DSN
  (neither: the row boots no server, the offline lib rows), `PGSRC_STRICT` (the leg's
  `LAZYVIEW_TEST_STRICT`),
  `PGSRC_SKIP_REFUSE=1` (a printed `SKIP <t>:` fails the leg), `PGSRC_UNITS`,
  `PGSRC_LEGS=( "bin filter units" … )` (the map rows, when a filter is not a test name),
  `PGSRC_PATHS`/`PGSRC_PATH_UNITS` (the map rule this row owns), the optional `pgsrc_leg_env()`
  hook for the env a leg needs beyond the server DSN (the TLS row's DSN and CA), and the one
  required command line
  `PGSRC_CMD="scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv <bin> -- --color never --exact <test> <test> "`.
  The runner exports `LAZYVIEW_HEALTH_ADDR=off` for every run and the flavour's
  `LAZYVIEW_TEST_PG_DSNS` + `LAZYVIEW_TEST_REQUIRE_PG=1` for a server leg (host ports read from
  `docker-compose.test.yml`, never from the leg), tees each run into
  `$LV_TEST_LOGS/<leg>[-<major>].log`, and after it greps `^test <t> ... ok$` per named test: a leg
  whose suite runs nothing is red, never empty-green (#285's shape), and a `SKIP` in a leg that
  sets `PGSRC_SKIP_REFUSE` is red too. That gate is the WHOLE line, so a test a leg names prints
  nothing of its own: libtest splits the line as soon as the test writes, so a print lands between
  the dots and the `ok` and a leg whose test passed reads as one that never ran. `pg::leg_ran` (the
  `PG-LEG` line, `tests/common/pg.rs`) is for the legs gated by the run's count, never for a
  name-gated one — `tests/pgsrc_resume.rs` says so at the places it does not call it. `PGSRC_CMD`'s
  literal prefix `scripts/ci-run-binaries.sh ci-bins/ci-manifest.tsv ` is **pinned**: the runner executes that
  line and both readers of that convention parse that same line — `scripts/ci-cells.sh`'s
  `step_scripts()` feeds `invocations()` and `legs()` from it (the map rows: one per name in the
  `--exact` list with the leg's units, or the exact `PGSRC_LEGS` rows when the leg states them) and
  `scripts/named-flakes-check.sh`'s `nf_step_scripts()` asserts every named test, module filter and
  strict switch it mentions still exists — so a leg cannot run without being mapped and gated.
  `scripts/ci-pgsrc-legs.sh --check` refuses a file that spells that prefix another way, names no
  test after `--exact` (a whole-binary leg instead sets `PGSRC_WHOLE=1` and names its gates on the
  `PGSRC_LEGS` rows), repeats a `PGSRC_LEG`, asks for a server the compose file does not publish,
  or claims a map row its own tests do not prove; `--list`, `--print`, `--check`, `--legs` and
  `--self-test` inspect without a server. So **adding a leg is one new file and one line, not a
  `ci.yml` edit**: write `scripts/pgsrc-legs.d/NN-<row>.sh` with those header lines and fields and
  add its `PGSRC_LEG` name, on its own line, to `scripts/ci-pgsrc-legs.sh`'s `PGSRC_LEGS_PINNED`.
  That array is the ONE pinned list (#802): `scripts/ci-cells.sh --self-test` used to keep its own
  copy of the names — two files, every PostgreSQL PR reflowing both — and now reads the runner's
  array through its `pgsrc_pinned_names()`, so there is nothing second to keep in step. Nothing
  else names a leg, which is why the pin has teeth: the CI step and lint each refuse a directory
  that has lost a pinned leg or holds one the list does not (every reader of the directory reads
  what is there, so an unpinned file could vanish quietly, taking its map row and its by-name gate
  with it), rule 3a of that self-test reddens lint per file when a marker is dropped or the list and
  the directory drift apart in either direction, and the self-test itself runs
  `ci-pgsrc-legs.sh --check` and goes red with it. The
  runner itself carries no marker: it is not a step body, and reading its header's field examples
  as commands would invent invocations. The job's skip guard, log upload and `servers-up` gate are
  unchanged and shared by every leg: the guard globs `$LV_TEST_LOGS/*.log`, so a leg that writes no
  log has nothing judged.
* The high-availability lanes prove the resume-by-GTID path on real topologies — the compose
  services behind the `cluster` profile, which `scripts/test-servers.sh` and a plain
  `docker compose up` never start: `failover-async` (an async pair per flavor — `mysql84` and
  `mariadb114`: can the reader resume when the source is swapped for its replica, and does the
  saved GTID state cover it?), `galera114`, `pxc84` and `gr84` blocking, `gr84-mp` (multi-primary
  GR) and `galera114-rsu` (RSU/IST churn) advisory — the nightly runs them, a manual run only
  with the `long_soak` box. The map's `cluster` unit brings the four blocking lanes up on a PR
  whose diff touches the resume-by-GTID path (the source, binlog and engine readers, the saved
  position, the lock, the fence, the config, and the compose test stack and `ci.yml` themselves,
  whose steps these lanes are the proof of); a push runs all of them unconditionally, so a filter
  never hides a red lane from main.
* The supply chain gates images and releases and is never advisory: the `supply-chain` job (`deny`
  id) runs cargo-deny (RustSec advisories plus a licence allow-list) over the whole `Cargo.lock`, the
  optional-feature trees included, where each known exception is a line in `deny.toml` with a written
  reason; `image scan (trivy)` runs Trivy over the downloaded OCI archive of the built runtime image
  (`--severity HIGH,CRITICAL --ignore-unfixed --exit-code 1`: what a rebuild can remove). Both tools
  are pinned to an exact version and sha256, never a floating tag. The two `optional features` jobs
  build and unit-test the optional cargo features (`roaring`, `aws-secrets`), so no part of the
  lockfile ships untested, and `lint (fmt + clippy)` clippy-checks both features over all targets
  (`-D warnings`).
* `ci ok` (job id `ci-ok`) is the ONE aggregate check a branch ruleset requires: it reports on every pull request
  — prose-only, draft, path-selected, `ci:full`, `ci:selected`, **or a run covered by a green run
  of the same head sha** — and reads the results of every job a PR can run, the four blocking
  cluster lanes included:
  a lane left out of its list could report a failure nobody has to act on, which is what "blocking"
  must not mean. It is an allowlist: only `success` and `skipped` pass (skipped = not in this run's
  scope), and `run scope`, `lint (fmt + clippy)` and `unit tests` must have SUCCEEDED — except on a
  covered run, where `run scope` is the only gate that ran and `lint (fmt + clippy)` and `unit tests`
  are skipped by the cover, their proof
  being the covering run `ci ok` names in its summary with its id, tier and URL. Advisory legs are
  `continue-on-error` and already report success. The bounded `soak-pr` is in its list and the
  30-minute smoke is not: since #327 `soak-smoke` is a job of `soak.yml`, so `ci ok` judges only what
  `ci.yml` itself can run — and no pull request runs the smoke either (rule 6 of the map).
* `nightly.yml` calls `soak.yml` on the schedule (02:17 UTC), the graph that holds the nightly's jobs
  (#327) — `soak-smoke`, the 30-minute smoke on `mysql84` and `mariadb1011`, its `soak-proved` guard,
  the two advisory cluster legs, and `report`, which opens or updates the one open issue labelled
  `nightly` after a failed nightly. A run of it holds none of `ci.yml`'s checks — no `scope`, `lint`,
  `unit tests` or `ci ok`: every push to `main` already ran those on that very commit. The graph is a
  file of its own rather than a slice of `ci.yml` because GitHub checks a called reusable workflow's
  WHOLE graph against the caller's permission ceiling, `if`-skipped jobs included: calling `ci.yml`
  forced this read-only schedule to grant the `packages`/`attestations`/`id-token` write its
  `image`/`release` jobs ask for (#326, #327). The smoke is strict — `LAZYVIEW_TEST_STRICT=soak_` plus
  the job's own skip guard — so a soak that skipped fails the job (the bounded `soak-pr` is strict the
  same way).
* `soak-proved` (check name `soak smoke proved (guard)`) is the nightly's honesty guard (#717).
  `soak-smoke` is the schedule's MANDATORY leg, and a SKIPPED job does not redden a run, so a nightly
  that ran no smoke could report success. The guard `needs: [soak-smoke]`, keeps its own `!cancelled()`,
  carries no `continue-on-error`, and exits non-zero unless `needs.soak-smoke.result` is `success`. It
  also prints `github.event_name` on every run of the graph — the name #717 had to measure rather than
  guess, because inside a called reusable workflow it is the CALLER's trigger, never `workflow_call`
  (which is why the two advisory legs' `schedule` arm matches on the nightly). An event name is
  therefore a fine way to EXCLUDE an event and a bad way to MANDATE one: a name that stops matching
  skips the job GREEN. So `soak-smoke`'s `if:` says only what must be excluded
  (`!cancelled() && github.event_name != 'pull_request'`) and the mandate rests on the guard's outcome.
  Rule 6 of `scripts/ci-cells.sh --self-test` keeps both honest: the smoke's `if:` must keep its
  `!cancelled()`, must be able to come out false and must not select the pull request; `soak.yml`'s
  `on:` must stay free of a `pull_request` arm and `ci.yml` must never call `soak.yml`; and the guard
  must still need the smoke, keep its `!cancelled()`, and still END THE RUN on that one comparison —
  the words of its step are free, its verdict is not.
* The long soak is not a CI job — GitHub Actions have time limits, so it runs locally as the release
  gate ([running the soak](#running-the-soak-the-release-gate)).
* Besides calling `soak.yml`, the wrapper runs two jobs of its own, both advisory and both outside
  that called graph: `scale` (check name `dedup core scale (per-unique-id, advisory)`), the in-process
  report of the dedup core described
  in [the nightly scale report](#the-nightly-scale-report), and `throughput` (check name
  `nightly throughput (advisory, <leg>)`, one job per leg — `mysql97`, `mariadb123`,
  `mysql97-pg19`), the release-build rates of `tests/bench_throughput.rs` described in
  [the nightly throughput report](#the-nightly-throughput-report). They are the exception to "the
  jobs live in `ci.yml`": the scale job needs no server, no compose and no artifact of the called
  graph, and the throughput job boots servers but must never be reachable from a pull request, so
  for both the gate is `nightly.yml`'s own `on:` (the schedule and a manual run) rather than a
  `scope` output, a check name in `scripts/ci-cells.sh --jobs` or a slot in `ci ok`'s allowlist —
  putting either in `ci.yml` would only add a job every pull request's run has to skip. A
  `workflow_dispatch` of the nightly takes `scale_only` or `throughput_only` (default off) to run
  one of the two alone: how a branch proves a check without running the soak graph. Its third box,
  `long_soak`, asks the called graph for the two advisory cluster legs, and the `soak` job forwards it
  COERCED — the line `long_soak: ${{ inputs.long_soak == true }}` in the `soak` job's `with:`
  (`.github/workflows/nightly.yml`, main ~:335 — grep for that exact string, the needle rule 11
  greps for). The `== true` is the fix, not decoration (#717): `inputs` exists only for
  `workflow_dispatch`, so the bare `${{ inputs.long_soak }}` hands the call a null on the schedule
  and GitHub refuses the whole call before the called graph is built — #717's nightly went red with
  `nightly.yml`'s own jobs green, no `soak.yml` job at all, and no failed step in the log. Rule 11
  of `scripts/ci-cells.sh --self-test` pins the coercion, so tidying it back to the bare input
  fails the map instead of reopening the issue.
* `helm chart (lint + render)` runs `helm lint --strict` and the render checks of
  `scripts/helm-render-check.sh` offline (the chart is the Kubernetes deployment path of record);
  `image smoke + end-to-end` builds, loads, smokes and runs the per-architecture images.
* The managed-database test stacks live under `deploy/cloud-test/` (the weekly managed matrix,
  owner-side infrastructure — no workflow of a pull request or a push runs it). `aws/` is a CDK
  app: private, encrypted RDS instances of the MySQL, MariaDB and PostgreSQL families, the
  Multi-AZ and Aurora variants, the engine parameter groups and the Secrets Manager secret, on a
  VPC whose Fargate task runs the suites — the databases keep no public endpoint, which is the
  surface this matrix exists to measure the absence of. `gcp/` is Terraform (`.terraform-version`
  pinned): Cloud SQL for the MySQL lines and the PostgreSQL rows currently defined in
  `deploy/cloud-test/gcp/postgres.tf` (`pg-15` through `pg-18` in this owner-side matrix), each as a
  target and, only in development/test runs, a WAL-decoded source. Those rows do not redefine main's
  supported target floor (`pg17`–`pg19`), and a normal 0.2.0 build refuses a PostgreSQL source DSN.
  The source settings are carried as Cloud SQL database flags, with a promotable standby in a second
  zone for the failover lane. The AWS PostgreSQL rows and their leg source, the contract the runner
  image's entrypoint owes, and what a run costs: [the weekly managed-database matrix](#the-weekly-managed-database-matrix).
* Every image is built and tested before it is pushed: `--version`, exit code `2` without
  configuration, user `65532`, no shell and the healthcheck, on both architectures (arm64 under
  QEMU). An end-to-end run of `docker-compose.example.yml` against MySQL 8.4 (amd64) follows.
* `publish-image.yml` is called by `ci.yml`; it uses the OCI archives from `image smoke + end-to-end`
  and the metadata passed by that job, pushes those archived bytes and creates the multi-arch index.
  Pushes to `main` publish `edge` once lint, unit and end-to-end tests pass (the integration jobs run
  alongside, not required). `v*` tags publish a release, which additionally needs the integration
  matrix (`scripts/ci-cells.sh --cells full` is its one definition, the same set a `v*` push's `scope`
  gives the run; a cell blocks the release unless its `advisory` flag is set, which makes it
  `continue-on-error` — today the four `mariadb132-pre` group cells and that group's chaos cell),
  `integration-multi` and the supply-chain gate (`supply-chain` + `image scan (trivy)` +
  `optional features`). Pull requests never get registry credentials and never push.
* `ghcr-cleanup.yml` deletes untagged images older than one hour and `sha-*` images older than 90
  days. It runs after each publish, daily, and on demand (dry run by default). Release, `edge` and
  `latest` tags are protected, as are the platform and attestation manifests of kept multi-arch images.
* Dependabot (`.github/dependabot.yml`) proposes weekly updates for GitHub Actions, crates and the
  base images.

Releasing: run `scripts/soak.sh long` before tagging — the long soak (`soak_long`, 1–72 hours,
default 48) is the release gate, and CI runs no long soak at all, so if it is not run by hand
nothing runs it. The run has to *finish*: the script exits `0` only when the whole soak passed, and
prints its `report.md` ([running the soak](#running-the-soak-the-release-gate)). Then bump
`version` in `Cargo.toml`, merge, and push a `vX.Y.Z` tag. CI fails the release if the binary's
`--version` does not match the tag.

The package `ghcr.io/kirmorozov/lazyview` is public (anonymous `docker pull` works) and linked to
the repository. In a fork, the first push may create the package as private: package page,
Package settings, Change visibility, Public.

### The weekly managed-database matrix

Owner-side infrastructure: the composition lives in `deploy/cloud-test/aws` (the CDK app of the
`cloud-test` bullet above), no workflow of a pull request or a push runs or deploys it, and
nothing in the repository bills by itself. `cdk synth` looks nothing up in an account, so a run
is composed and reviewed offline:

```bash
cdk synth -c targets=rds-pg-17 -c expiry=2027-01-31T09:00:00Z -c run-id=1234 \
          -c runner-image=<account>.dkr.ecr.<region>.amazonaws.com/<repo>:<tag>
```

Use a future ISO-8601 expiry; `assertValidExpiry` refuses a past instant (`lib/tags.ts:45-53`). The
managed stacks also contain development-only PostgreSQL-source legs. Those are not a released
feature: use a dev-profile test build with `LAZYVIEW_TEST_PG_SOURCE=1`; a published binary refuses
the source DSN. The row sets are owner-side infrastructure, not the main support matrix.

**A PostgreSQL row is a target, and a target needs something to read from.** lazyview reads a
MySQL-family binlog and writes PostgreSQL, so the unit of a run is a *leg*: one MySQL-family
database the suites read and one PostgreSQL database they write. A run that names only PostgreSQL
rows therefore also deploys `POSTGRES_LEG_SOURCE` (`rds-mysql-84`, `bin/app.ts`) — the same pinned
build CI drives the PostgreSQL-target suites from (MySQL 8.4.13), the same class, the same
parameter-group family as the standalone row of that name, so a leg and a row cannot drift apart.
A run that already names a MySQL-family row adds nothing and pays nothing extra. The three rules
that follow are asserted by `npm test` in `deploy/cloud-test/aws`: the app adds `POSTGRES_LEG_SOURCE`
for a PostgreSQL-only run, and `assertRunShape` refuses a composition that still has no MySQL-family
source (such a row would bill for hours while every leg skipped); the two halves are one run (one VPC, one subnet group, one database
security group, one artifact bucket, one task, and the task opens 3306 and 5432 — 3306 because
the source is a database too); and a row that is not deployed has no rule about it: `MATRIX_ROWS`
names exactly the databases this run created, in row order, so an entrypoint cannot test a host
from a previous run.

**What the template hands the task** is one variable set per deployed database plus one Secrets
Manager reference per database — never a password in the task definition (`lib/runner.ts`):

| variable | meaning |
|---|---|
| `MATRIX_ROWS` | every database this run created, in row order |
| `MATRIX_ROW_<ID>_ROLE` | `target` (a row the matrix measures) or `source` (a row that exists to be read from) |
| `MATRIX_ROW_<ID>_ENGINE` | `mysql`, `mariadb`, `postgres` — the protocol a client reaches it with (an Aurora row answers as its family) |
| `MATRIX_ROW_<ID>_FLAVOR` | the label the suites know the row by (`pg17`, `mysql84`, …) |
| `MATRIX_ROW_<ID>_HOST` / `_PORT` / `_DATABASE` | the endpoint's host, private to the VPC; the family's port, the same rule the task's firewall opens; the database the suites start from (`lvtest`) |
| `MATRIX_CREDENTIAL_<ID>` | the row's master credential: a Secrets Manager reference to `{"username","password"}` |

`<ID>` is the row id upper-cased with non-alphanumerics folded to `_` (`rds-pg-17` →
`MATRIX_ROW_RDS_PG_17_…`), and two rows may not name the same variable.

**What the runner image's entrypoint owes.** The task exists only when the run names a pinned
image (`-c runner-image=…` or `MATRIX_RUNNER_IMAGE`); an unpinned URI or `:latest` is refused at
synth, because a run has to be reproducible from its own log. The template cannot check the
image, so the contract is written down here: compose `LAZYVIEW_TEST_DSNS` (the MySQL-family
servers the suites read) and `LAZYVIEW_TEST_PG_DSNS` (the PostgreSQL targets they write) as
comma-separated `flavor=dsn` lists from the `MATRIX_ROW_*` facts, filling each password from
`MATRIX_CREDENTIAL_<ID>` (the template deliberately stops short of that — a DSN with a password
in it would be a credential in plain environment). For a development-only PostgreSQL-source leg,
also compose `LAZYVIEW_TEST_SOURCE_PG_DSNS` (or its `LAZYVIEW_TEST_PG_DSNS` fallback), set
`LAZYVIEW_TEST_PG_SOURCE=1` in a dev-profile test build, and use `LAZYVIEW_TEST_STRICT=pgsrc_`;
never enable that hook in the published binary. Create the unprivileged suite account on every
database of the run, as the master, over TLS, with a password generated inside the task and never
written to environment — on MySQL-family rows the accounts and grants of
`docker/initdb/01-lazyview.sql` (`lv` for the harness, `lvdoc` for the engine — replication
rights on the server, data rights on `lvt_%` only), on PostgreSQL rows `CREATE ROLE lvdoc LOGIN
CREATEDB …`, with `REPLICATION` as well for development-only source rows, since a managed
PostgreSQL has no SUPER and the harness creates and drops each test's `lvt_*` database
itself (`DROP DATABASE … WITH (FORCE)`) — and export `LAZYVIEW_TEST_ENGINE_USER=lvdoc:<password>`;
call `CALL mysql.rds_set_configuration('binlog retention hours', 24)` once on each MySQL-family
source (it is a server-administration procedure, not engine state, so no parameter group can
carry it: `lib/params.ts`); state TLS on every DSN — `?require_ssl=true` on the MySQL-family
ones, `?sslmode=verify-full` on the PostgreSQL ones — because the run's parameter groups make TLS
mandatory (`require_secure_transport=1`, `rds.force_ssl=1`) and both sides then verify:
`require_ssl=true` builds mysql_async's default `SslOpts` (chain and host-name verification
against the webpki root bundle), and the PostgreSQL side verifies against the product's own root
store, with `&sslrootcert=<path>` available for a pinned bundle. Amazon's root CAs are in the
webpki bundle, so neither family needs a mounted CA. What the entrypoint must **never** compose
are the opt-outs — `verify_ca=false`, `verify_identity=false`, `sslmode=verify-ca` — each of
which makes a client read a database it cannot identify; lazyview has no path that opens an
unverified PostgreSQL target connection at all (`sslmode=verify-ca` is refused, not upgraded,
`src/target/postgres/connect.rs`), and the harness proving all of this is `tests/tls_harness.rs`
([Tests](#tests)). Export what turns a missing server from a SKIP into a failure
(`LAZYVIEW_TEST_REQUIRE_PG=1` when the run has a PostgreSQL target, `LAZYVIEW_TEST_REQUIRE_MULTI=1`,
`LAZYVIEW_TEST_STRICT=targets_pg_,idx_`, plus `pgsrc_` for development source legs), keep the `PG-LEG` proof the CI leg keeps
(`tests/indexes.rs` prints one `PG-LEG <test> <flavor>: ran on <host>` line per executed
PostgreSQL leg, and zero of them is a failure, not a green run), and upload what the suites
produced under `s3://<MATRIX_ARTIFACT_BUCKET>/artifacts/<MATRIX_RUN_ID>/`.

**What the PostgreSQL rows of a run cost** (at `db.t4g.medium`, on-demand, per hour — the figures
`bin/app.ts` and `lib/runner.ts` carry): each named target ~$0.11; the leg source ~$0.11, free
when the run already names a MySQL-family row; a Multi-AZ variant (`rds-pg-17-maz`) ~$0.22 — the
standby the failover scenario promotes; one Fargate Spot task (1 vCPU, 3 GiB); and the ten
interface endpoints ~$0.01 per AZ-hour, the honest price of databases with no road to the
internet — they cost more than the task does. Storage (20 GiB gp3 each), one day of backup
retention and the capped logs come on top. Everything is `RemovalPolicy.DESTROY`, tagged
`managed-by=cloud-db-matrix` with the run id and the expiry the run passed with `-c expiry=`, and
torn down after the run.
