# Upgrading

Every behaviour change an operator must act on, one section per release, newest first, each line
saying what to do. The sections are written **as the PRs land**, not at tag time: a PR that
changes operator-visible behaviour carries its own line here. The GitHub Release body for a tag
**links the section for that release** instead of restating it, so nobody has to keep two copies
of the same text.

A version named below is the release the change arrives in. *v0.2* is the release that makes the
definitions table read-only for the service
([server setup](server-setup.md#advanced-setup-recommended-for-production)); `Cargo.toml` still
says `0.1.0` and no tag beyond `v0.1.0` exists, so until that release is tagged these are the
planned names.

## Upgrading from v0.1 to v0.2

* Rebuild requests are a counter: use `UPDATE _lazyview SET rebuild = rebuild + 1`.
  `SET rebuild = 1` works only once per view
  ([rebuilding a view](views.md#rebuilding-a-view)).
* Run `lazyview setup` with the setup account before starting the v0.2 service. It widens
  `_lazyview.rebuild` to `BIGINT UNSIGNED` and adds every column v0.2 needs (the bullets below list
  them); the operations run checks them and exits `2` naming the setup run until they exist
  (`ensure` widens and adds, `verify` checks, [`src/meta.rs`](../src/meta.rs)). The
  widening is an `ALTER TABLE` on your definitions table, so on a large `_lazyview` plan the upgrade
  like any `ALTER TABLE`.
* Repeating `lazyview setup`, or running two of them at once, converges on the same schema instead
  of failing. What an overlapping setup run added between this run's `information_schema` read and
  its own statement — `1060 Duplicate column name`, `1061 Duplicate key name` — is read back and
  accepted, and the run that converged then passes the operations run's own pre-flight over the
  whole schema before it reports the tables ready (`verify`, [`src/meta.rs`](../src/meta.rs), called from
  `verify_mysql`). Before this fix the same race failed the run
  outright: two pods whose `setup` initContainers overlapped while `_lazyview.rebuild` was still
  missing, or the pass that came after a `SIGKILL`ed `lazyview setup`, died with
  `ERROR 1060 (42S21): Duplicate column name 'rebuild'`. Nothing for you to do, and no grant
  changes ([the two runs](operations.md#the-two-runs)).
* `_lazyview_state` gains **five** columns over v0.1, not two: `rebuild_served` (the next bullet), and
  four `MEDIUMTEXT` index records — `failed_indexes` (the declared indexes a view operates without),
  `pending_indexes` (the ones the online pass still owes its table), `built_indexes` (which indexes
  lazyview made itself, so an operator's own index is never mistaken for one) and `carry_indexes`
  (the shape of an operator's index, kept once the old table of a rebuild is dropped)
  ([declared indexes](views.md#declared-indexes)). `_lazyview` gains `statements`, the home of the
  follow-up `CREATE INDEX` declarations you write after a `CREATE VIEW`
  ([#278](https://github.com/kirmorozov/lazyview/issues/278)), and `_lazyview_status` gains
  `binlog_cursor`, the position a start resumes from ([#347](https://github.com/kirmorozov/lazyview/issues/347)).
  All of them are columns the setup run adds and the operations run requires: run `lazyview setup`
  once before starting the v0.2 service, or the operations run refuses to start (`SetupRequired`, exit
  `2`) naming the missing column (`MIGRATIONS`, `REQUIRED` and `verify`, [`src/meta.rs`](../src/meta.rs)).
* `_lazyview_overview` (the convenience view `lazyview setup` creates) gains only `failed_indexes`
  from `_lazyview_state`; `route` and `access` were already present in v0.1.0. Its output columns,
  in the order in `create_overview`, are `id`, `name`, `target`, `enabled`, `state`, `mode`, `detail`,
  `route`, `access`, `last_error`, `failed_indexes`, `refreshed_at`, `definition_updated_at`,
  `definition` (`origin/main@11f6c8da src/meta.rs:409-414`). `route` holds the view's maintenance
  route (`viewplan` means refreshed through the view plan rather than per-table keys), and `access`
  holds the access-plan text naming the occurrence or cascade and why (`origin/main@11f6c8da
  src/meta.rs:333-343`; `origin/main@11f6c8da docs/operations.md:1109`). Read lazyview's metadata
  tables by column name; column additions are additive. For the columns added by the v0.2 migrations,
  `AFTER` places each after the named predecessor, and fresh setup runs the same list; older migrations
  such as `enabled`, `created_at` and `updated_at` do not all use `AFTER`, so there is no universal
  ordering guarantee for every column (`origin/main@11f6c8da src/meta.rs:279-391, 763-806`).
* `last_error` is `MEDIUMTEXT` where v0.1 had `TEXT`, and that is a fix rather than a nicety
  ([#600](https://github.com/kirmorozov/lazyview/issues/600),
  [#347](https://github.com/kirmorozov/lazyview/issues/347)): these servers keep the first 65,535 bytes
  of an over-long value in a `TEXT` column and say nothing, so a stopped view could read `stale:
  lazyview stopped: saved binlog position …` with no verdict after it, and an edge install whose
  `binlog_cursor` is still `TEXT` resumes from a **cut** position after a restart. `lazyview setup`
  widens `last_error`, `binlog_cursor`, `failed_indexes`, `pending_indexes`, `built_indexes` and
  `carry_indexes`; the operations run refuses to start on a narrow one; and a value too long for even
  `MEDIUMTEXT` is refused with an error, never cut (`MEDIUMTEXT_RULES`, [`src/meta.rs`](../src/meta.rs)).
* A request the previous release left unserved is served once after the upgrade: `rebuild = 1`
  with a new `rebuild_served` row at `0` is a pending request. Expect one rebuild per view that had
  a flag set when you stopped the old service, and no others.
* The service no longer writes any column of `_lazyview`, so it needs no write right there. Revoke
  what v0.1 needed —
  `REVOKE UPDATE (name, rebuild) ON lazyview._lazyview FROM 'lazyview_svc'@'%';` —
  and keep its `SELECT` ([the accounts](server-setup.md#advanced-setup-recommended-for-production)).
* `name` is no longer filled in from a view's `CREATE VIEW` statement: it is your column now, and
  a definition that is a bare `SELECT` fails until you set it (``the definition needs a name: set
  `_lazyview.name`, or write CREATE VIEW name AS SELECT …``, `parse_definition` in [`src/analyze/parse.rs`](../src/analyze/parse.rs)). Rows
  written on the old release already carry the name their statement gives them, so they keep it; a
  row you add whose definition is a bare `SELECT` needs `name` from you.
* To put the definitions in a schema of their own, set `LAZYVIEW_DEFINITIONS_DATABASE` for **both**
  runs and grant the service account `SELECT` in that schema and nothing else; the DDL rights there
  belong to the setup account
  ([definitions in a schema of their own](server-setup.md#definitions-in-a-schema-of-their-own)).
* Engine log events now carry the target of their own module — `lazyview::engine::build`,
  `::stream`, `::startup`, `::state`, `::lag`, `::fence`, `::flush`, `::refresh`, `::reconcile`,
  `::catchup`, `::sweep`, `::slots`, `::plan`, `::read`, `::routes`, `::connect`, `::indexes` —
  because tracing's target defaults to `module_path!()` and the engine became `src/engine/`, one file
  per concern. The two lines that
  live in `src/engine/mod.rs` itself keep plain `lazyview::engine`. Nothing to do for a level
  filter: `RUST_LOG=lazyview::engine=debug`, `RUST_LOG=lazyview=debug,warn` and the default `info`
  match every engine event by prefix, exactly as they did before. What changes is a query on the
  exact text `lazyview::engine:` — a Loki or CloudWatch line filter, a `target ==
  "lazyview::engine"` predicate on `LAZYVIEW_LOG_FORMAT=json` output — which now finds only those
  two lines: match the prefix instead (`|~ "lazyview::engine:"`, `"target" startswith
  "lazyview::engine"`).
* The health and metrics endpoint listens on loopback now: `LAZYVIEW_HEALTH_ADDR` defaults to
  `127.0.0.1:8080`, where v0.1 bound `0.0.0.0:8080`
  ([configuration.md](configuration.md)). If something outside the container or pod scrapes
  `/metrics` or probes it, set `LAZYVIEW_HEALTH_ADDR=0.0.0.0:8080` (or the address you publish)
  explicitly — `deploy/k8s/base/config.env` and the Helm chart's `config.LAZYVIEW_HEALTH_ADDR`
  already do, so those deployments need nothing, and `EXPOSE 8080` in the image publishes a port only
  once the address is set. A bare `docker run` with no environment therefore loses its scraped metrics
  and its Prometheus target until you set it. `off` (or empty) disables the endpoint, and then run the
  image with `--no-healthcheck`, since `lazyview healthcheck` probes `/livez` on the same address.
* Set `LAZYVIEW_HEALTH_TOKEN` (or `LAZYVIEW_HEALTH_TOKEN_FILE`) wherever that address is reachable
  beyond localhost: `/metrics` and `/stats` then answer only to `Authorization: Bearer <token>`, while
  `/livez`, `/healthz`, `/startupz`, `/readyz` and `/` stay open so a kubelet carrying no secret never
  evicts a healthy pod. The two endpoints describe your workload and its shape, which is why they are
  the gated pair ([`src/health/server.rs`](../src/health/server.rs)).
* A failover of the source endpoint under a running stream is now an exit rather than a risk: the run
  ends before that server is asked for anything and the process exits `3`, with one WARN saying
  `… (exit code 3: restart lazyview)` ([#684](https://github.com/kirmorozov/lazyview/issues/684),
  [#741](https://github.com/kirmorozov/lazyview/issues/741), [`src/main.rs`](../src/main.rs)). Nothing
  for you to do if a supervisor restarts lazyview — the next start attributes the saved cursor to the
  new server by the adoption rules and resumes from the saved GTID set, or stops with the one ERROR
  naming why that set cannot prove the new server holds what the views consumed. What you must not do
  is treat exit `3` as a crash-loop and roll back: the views were not fed anything wrong.
* `LAZYVIEW_SYNC=false` is now a **deprecated alias of `lazyview setup`** (one release, then it is
  gone): it logs a `WARN` and does what the setup run does. Write `lazyview setup` with the setup
  account instead; used as a CI check, give it its own `LAZYVIEW_INSTANCE_ID` (for example `ci`) so it
  does not take the instance lock from a running instance
  ([the two runs](operations.md#the-two-runs),
  [`LAZYVIEW_SYNC`](configuration.md#the-two-runs-and-their-accounts)).
* On a host with no container limit, the memory budget is `MemTotal × 3/8` rather than the historical
  1152 MiB when 1152 MiB is more than the box has — so a small VM can now see lazyview use
  *less* than v0.1 budgeted for it, and a large one the full 1152 MiB
  ([#817](https://github.com/kirmorozov/lazyview/issues/817),
  [#823](https://github.com/kirmorozov/lazyview/issues/823)). Nothing to do; the startup log names the
  total, where it came from and the budgets it gave, and `LAZYVIEW_MEMORY_BUDGET_BYTES` pins it when
  you know the box ([configuration.md](configuration.md)).
* A rebuild that a server going away interrupts is no longer something you have to act on: the
  view's live table keeps serving, its row reads `building` with the reason in `last_error`, and the
  engine logs one WARN — the retry is lazyview's own business
  ([#840](https://github.com/kirmorozov/lazyview/issues/840), `retry_is_enough`,
  [`src/engine/state.rs`](../src/engine/state.rs)). The build is retried with a backoff of 1 s,
  doubling to at most 64 s between two tries, and the ninth such failure in a row — three to four
  minutes of retries — puts the row in `error`, where the retries still go on. Any other reason
  (nothing was wrong with the server) reads `error` at once, as does a view whose first build fails:
  it serves nothing, so there is nothing to keep warm. Two causes keep the row at `building` for as
  long as they last instead: a write or a swap of the build met a lock wait that expired (MySQL 1205,
  PostgreSQL 55P03, the swap losing the table's metadata lock), or the leadership gate holds this
  instance's writes while another instance leads — `last_error` names which. Nothing to do while the
  row says `building`; keep alerting on `error`, which is still the state that means an operator
  ([rebuilding a view](views.md#rebuilding-a-view)).
* A restart on a busy source replays seconds, not everything since the source last went quiet: the
  saved GTID set now follows the saved position instead of waiting for a moment when nothing was
  pending ([#844](https://github.com/kirmorozov/lazyview/issues/844),
  [`src/engine/state.rs`](../src/engine/state.rs)). Edge builds since 2026-11-21 had the old
  behaviour; v0.1.0 is not affected, because it resumes at the saved file position. And when the
  server has already removed the binlogs the saved set needs, the run no longer stops there: the
  saved file position is a complete resume point on its own, so the stream goes on from it and the
  set is read from the server again, with one WARN saying
  `the server no longer has the binlogs the saved GTID set needs (…)`. Nothing to do
  ([restart and resume](operations.md#restart-and-resume)).
* A target write the PostgreSQL server deadlocked (SQLSTATE 40P01) or answered with a serialization
  failure (40001) rides the same statement retry as a MySQL 1213: the try is repeated inside the same
  flush under `Policy::STATEMENTS`, its `WARN` names the target and the server's own
  `deadlock detected`, and `supervisor_retries` moves. Edge builds before 2026-12-17 failed such a
  write where it stood and left the next flush to re-run it, so the sign there was the refresh's own
  `refresh failed: …; retrying in …` line coming back on every flush; v0.1.0 is not affected, because
  it had no PostgreSQL target at all
  ([#772](https://github.com/kirmorozov/lazyview/issues/772), `pg_transient`,
  [`src/supervisor.rs`](../src/supervisor.rs)). Nothing for you to do; a `lock_not_available` (55P03)
  stays outside that retry on purpose, being contention the lag reports (`Lag::lock_waits`, #763), and
  what the retry costs is in [concurrent refreshes](configuration.md#concurrent-refreshes).
* A behind target that never takes its rows is now given up, and the give-up is an ERROR:
  `LAZYVIEW_LAG_HOLD_MAX_MS` (new in v0.2, default 1 h) bounds how long the keys kept for ONE
  target that is behind are held; at the deadline they are shed and reported, the target is owed
  the whole view, and when even the streamed catch-up build never reaches it, one ERROR line names
  it, its `_lazyview_state` row goes to `error` with a `last_error` naming the seconds it was
  behind and saying its rows are out of date and stay so until it is rebuilt with
  `UPDATE _lazyview SET rebuild = rebuild + 1`, and the saved position goes on without the target
  (`lazyview_lag_targets_released`, `lag_release`, [`src/engine/lag.rs`](../src/engine/lag.rs);
  [metrics](operations.md#metrics)). The deadline is the time after which **one more** failed
  attempt gives the target up, not the moment of the give-up itself: the clock starts again with
  every write or build that reaches the target, so a merely slow target is never given up, and one
  whose database was away for longer than the deadline and is back takes its rows. v0.1.0 had no
  give-up at all: it kept a behind target's keys and let the saved position wait for them forever.
  Edge builds since 2026-11-29 had a defect here: after a lost write, a view without `GROUP BY`
  was rebuilt again and again for as long as the source kept writing, the saved position stood
  still, and after an hour the view was given up and kept wrong rows until it was rebuilt by hand
  ([#855](https://github.com/kirmorozov/lazyview/issues/855)); a payment that reached the target
  now ends its debt, so one build pays such a debt however fast the source writes. Nothing to
  configure; keep alerting on `error`, and ask the rebuild only once the target is back
  ([rebuilding a view](views.md#rebuilding-a-view)).

## Downgrading from v0.2 to v0.1

* Going back to v0.1.0 rebuilds once, on its first start, every view whose v0.2 `rebuild` counter
  has moved. v0.1.0 reads a non-zero `rebuild` as a pending request (its `load_definitions` takes
  `rebuild != 0`) and clears the column to `0` once the rebuilt table is live (`clear_rebuild`,
  [`src/meta.rs`](../src/meta.rs) at the `v0.1.0` tag), while v0.2 acknowledges a request by
  copying the counter into `_lazyview_state.rebuild_served` (`serve_rebuild`,
  [`src/meta.rs`](../src/meta.rs)) and leaves `rebuild` itself alone — so every view that was
  rebuilt at all on v0.2 still shows a non-zero counter and looks pending to the old release.
  Expect one rebuild per such view and none for the rest: it is expected, it happens once, nothing
  is lost, and it is the work of a rebuild — plan the time for it.
* v0.1.0's service writes `_lazyview` again (`set_name`, `clear_rebuild`), so re-grant the
  `UPDATE` rights the upgrade above told you to revoke before starting it. Nothing else needs
  doing to the schema: everything v0.2 added to the tables is nullable or defaulted and v0.1.0's
  statements name their own columns (`MIGRATIONS`, [`src/meta.rs`](../src/meta.rs)).
