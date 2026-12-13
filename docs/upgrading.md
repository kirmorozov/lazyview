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
  `_lazyview.rebuild` to `BIGINT UNSIGNED` and adds `_lazyview_state.rebuild_served`; the
  operations run checks both and exits `2` naming the setup run until they exist
  (`ensure` widens it and `verify` checks it, [`src/meta.rs`](../src/meta.rs)). The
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
* `_lazyview_state` gains two columns: `failed_indexes`, the record of the declared indexes a view
  operates without, and `pending_indexes`, the record of the ones the online pass still owes its
  table ([declared indexes](views.md#declared-indexes)). Both are columns the setup run adds and the
  operations run requires: run `lazyview setup` once before starting the v0.2 service, or the
  operations run refuses to start (`SetupRequired`, exit `2`) naming the missing column
  (`MIGRATIONS`, `REQUIRED` and `verify`, [`src/meta.rs`](../src/meta.rs)).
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
  `::stream`, `::startup`, `::state`, `::lag`, `::fence`, `::flush`, `::refresh`, `::slots`,
  `::plan`, `::read`, `::routes`, `::connect`, `::indexes` — because tracing's target defaults to
  `module_path!()` and the engine became `src/engine/`, one file per concern. The two lines that
  live in `src/engine/mod.rs` itself keep plain `lazyview::engine`. Nothing to do for a level
  filter: `RUST_LOG=lazyview::engine=debug`, `RUST_LOG=lazyview=debug,warn` and the default `info`
  match every engine event by prefix, exactly as they did before. What changes is a query on the
  exact text `lazyview::engine:` — a Loki or CloudWatch line filter, a `target ==
  "lazyview::engine"` predicate on `LAZYVIEW_LOG_FORMAT=json` output — which now finds only those
  two lines: match the prefix instead (`|~ "lazyview::engine:"`, `"target" startswith
  "lazyview::engine"`).
