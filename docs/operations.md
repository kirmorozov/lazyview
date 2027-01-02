# Operations

What lazyview costs — per-operation complexity, the measured scaling, and which memory is
bounded by which setting — is in [performance](performance.md), the single home for those facts;
this page is how to run and watch the service.

## The two runs

lazyview has exactly two kinds of runs, and each account only needs what its run does (the
accounts and their `GRANT`s: [server setup](server-setup.md#advanced-setup-recommended-for-production)):

| run | command | what it does | account |
|---|---|---|---|
| setup and migration | `lazyview setup` | creates and migrates lazyview's own tables (`_lazyview` in the definitions schema — `LAZYVIEW_DEFINITIONS_DATABASE`, or the service's own schema (`LAZYVIEW_DATABASE`) when unset — and `_lazyview_state`, `_lazyview_status`, `_lazyview_fence` in the service's own schema), validates every enabled definition and logs its mode and plan; exits `0` when all is ready, `1` when a definition is invalid. Idempotent, and safe to run twice at once or again after a run that was killed: an `ADD` another setup run already made converges, and a run that converged re-checks the whole schema with the operations run's own pre-flight before it says ready. It builds no view tables and never moves the saved binlog position | setup (DDL on lazyview's own tables, and on the definitions table) |
| operations | `lazyview` (or `lazyview run`) | streams the binlog and maintains the views. It issues no DDL on lazyview's own tables except one `CREATE TABLE IF NOT EXISTS` of the commit fence, which it sends itself when the server orders commits and that table is absent (`probe`, [`src/fence.rs`](../src/fence.rs)); everything else it checks through `information_schema` with `SELECT` rights only, and a missing table or column is a startup error (exit `2`) naming the fix — run `lazyview setup` with the setup account. Because that CREATE runs only while the table is absent, an account without `CREATE` works once the table exists | consumption (no DDL on lazyview's own tables beyond that one fence `CREATE`) |

The commit-fence probe also heals a dropped fence, and layout checks use temporary `_lv_probe_*` views.

View tables are **not** lazyview's own tables: their DDL (build, swap, drop) stays in the
operations run, as always. `lazyview setup` is also a CI check: an invalid definition is exit `1`.
It takes the instance lock first, so next to a running instance give it another
`LAZYVIEW_INSTANCE_ID` (for example `ci`).

`LAZYVIEW_SYNC=false` is a **deprecated alias of `lazyview setup`** (one release): it logs a WARN
and behaves exactly like the setup run. Replace it in scripts and CI with `lazyview setup`, run
with the setup account.

An upgrade is the setup run of the new build first, then the operations run. What a release
changes for an operator, and what to do about it, is listed per release in
[upgrading](upgrading.md).

## Install

The service is one static Linux binary (x86_64 and aarch64) from the
[releases page](https://github.com/kirmorozov/lazyview/releases), or the distroless Docker image
(linux/amd64, linux/arm64) at `ghcr.io/kirmorozov/lazyview`. On macOS run the image (native
linux/arm64 on Apple Silicon); on Windows use WSL 2 with the Linux binary, or Docker.

## Running with Docker

```sh
docker run -d --name lazyview --restart unless-stopped \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  -p 8080:8080 \
  --env-file lazyview.env \
  ghcr.io/kirmorozov/lazyview:0.2.0
```

* Use the published `0.2.0` image for both the service and setup; do not mix a newer setup run with
  an older service.
* `lazyview.env` holds `NAME=value` lines (`LAZYVIEW_HOST=…`, `LAZYVIEW_USER=…`,
  `LAZYVIEW_PASSWORD=…`, `LAZYVIEW_DATABASE=…`). This keeps the password out of your shell history.
  Docker takes the values literally: no quotes, no `$` expansion.
* Before the first start of the service, and once per upgrade, run the setup run with the same
  file ([the two runs](#the-two-runs)): `docker run --rm --env-file lazyview.env
  ghcr.io/kirmorozov/lazyview:0.2.0 setup`. It creates and migrates lazyview's own tables and
  validates the definitions; apart from the commit-fence `CREATE TABLE IF NOT EXISTS` described
  above, the operations run creates and alters none of them and refuses to start until they exist.
* The image runs as `65532:65532` and writes no files, so `--read-only`, `--cap-drop ALL` and
  `--security-opt no-new-privileges` work.
* The endpoint binds `127.0.0.1:8080` inside the container, which is not the host: `-p 8080:8080`
  publishes `/metrics`, `/stats`, `/livez`, `/readyz` and `/startupz` only together with
  `LAZYVIEW_HEALTH_ADDR=0.0.0.0:8080` in `lazyview.env`. Since 0.2.0 the default is loopback;
  the published 0.1.0 image bound `0.0.0.0:8080`, so an upgrade of a container whose `/metrics`
  the host scraped has to add that line once.
  The image's own `HEALTHCHECK` and `docker exec lazyview /lazyview healthcheck` need nothing: they
  run inside the container.
* A password can stay out of the environment: `LAZYVIEW_PASSWORD_FILE` names a file the container
  reads at startup. With `-v ./secrets:/run/secrets:ro`:

  ```sh
  echo 'change-me' > secrets/lazyview_password    # 0400, readable by uid 65532
  echo 'LAZYVIEW_PASSWORD_FILE=/run/secrets/lazyview_password' >> lazyview.env
  ```

  `LAZYVIEW_PASSWORD=file:///run/secrets/lazyview_password` does the same; a variable that holds a
  `file://`, `aws-secret://` or `plain://` prefix is a reference, everything else is the value
  ([Secrets](configuration.md#secrets)).
* For a database on the Docker host itself, add `--add-host=host.docker.internal:host-gateway`
  and set `LAZYVIEW_HOST=host.docker.internal`.
* The image has no shell, so there is nothing to `docker exec` into. Use
  `docker exec lazyview /lazyview healthcheck`, the HTTP endpoints, the logs and the
  [database tables](#status-from-the-database).
* Image tags: releases are `X.Y.Z`, `X.Y` and `latest` (for 0.x there is no bare `X` tag), `edge`
  is built from every push to `main` and may be unstable (use a release for production),
  `sha-<commit>` is every published build.
  Details: [development](development.md#image).

As Compose services for an existing database — the two runs, so the one-shot setup run comes
first and the service starts only once it exits `0`
([docker-compose.example.yml](../docker-compose.example.yml) is this, with a database of its own;
the images below use the published `0.2.0` release):

```yaml
services:
  lazyview-setup:                            # the setup run: once, at install and at upgrade
    image: ghcr.io/kirmorozov/lazyview:0.2.0
    command: ["setup"]
    restart: "no"
    healthcheck:
      disable: true                          # the image's HEALTHCHECK probes the service
    read_only: true
    cap_drop: [ALL]
    security_opt: ["no-new-privileges:true"]
    environment: &db
      LAZYVIEW_HOST: db.example.com
      LAZYVIEW_USER: lazyview
      LAZYVIEW_PASSWORD: change-me
      LAZYVIEW_DATABASE: lazyview
  lazyview:                                  # the operations run
    image: ghcr.io/kirmorozov/lazyview:0.2.0
    restart: unless-stopped
    depends_on:
      lazyview-setup:
        condition: service_completed_successfully
    read_only: true
    cap_drop: [ALL]
    security_opt: ["no-new-privileges:true"]
    environment:
      <<: *db
```

Compose expands `$` in the file, so write a `$` in a value as `$$` (`s3cr$$t` for `s3cr$t`).

To try everything at once, [docker-compose.example.yml](../docker-compose.example.yml) starts
MySQL 8.4 (ROW binlog, GTIDs, replication grants) plus lazyview built from the checkout. Its header
shows how to define a first view and how to use a published image instead. It needs Docker
Compose v2.23.1 or newer (inline `configs`).

```sh
docker compose -f docker-compose.example.yml up -d --build --wait
```

For an existing database, the setup run can use a DSN directly (run it once at install and once per upgrade):

```sh
export LAZYVIEW_DSN=mysql://lazyview:change-me@db.example.com:3306/lazyview
lazyview setup
docker run --rm -e LAZYVIEW_DSN="$LAZYVIEW_DSN" ghcr.io/kirmorozov/lazyview:0.2.0 setup
```

The service uses the same connection settings; the Docker command above shows the operations run. To use
the published image with the bundled Compose file instead of a local build, set
`LAZYVIEW_IMAGE=ghcr.io/kirmorozov/lazyview:0.2.0` before
`docker compose -f docker-compose.example.yml pull && docker compose -f docker-compose.example.yml up -d --no-build`.

## Command line

| command | effect |
|---|---|
| `lazyview` (`lazyview run`) | run the service — the operations run (configured by environment variables); apart from the commit-fence `CREATE TABLE IF NOT EXISTS` described above, it issues no DDL on lazyview's own tables |
| `lazyview setup` | the setup and migration run: create and migrate lazyview's own tables, validate every enabled definition and log its mode and plan, then exit (`0` ready, `1` a definition is invalid). Run it as the setup account, once at install and once per upgrade |
| `lazyview healthcheck` | exit `0` if the running service's `/livez` answers `200` within 3 s, else `1` |
| `lazyview --version` (`-V`, `version`) | print the version |
| `lazyview --help` (`-h`, `help`) | short usage |

Exit codes of the service: `0` after a clean stop (SIGTERM or Ctrl-C), after
`LAZYVIEW_START_MODE=once` and after a successful `lazyview setup`. `2` for a
configuration error (`configuration error: {}`), an unknown argument, and for a missing
table or column of lazyview's own (the error names `lazyview setup` with the setup account as
the fix). `3` when the source endpoint reaches another server under a running stream (a VIP or
DNS failover, a proxy that moved its backend): one `WARN` line containing
`the source endpoint now reaches server {found}, but the stream's positions belong to server {expected}`.
Nothing is wrong with lazyview or its data; the restart (the restart policy makes it) resumes on the
new server by the saved GTID set, or stops with one `ERROR` naming why the set cannot prove the new
server holds what the views consumed (the server-change bullet under
[Restart and resume](#restart-and-resume)). `1` for any other fatal
error (`fatal: {}`), including an invalid or schema-less `LAZYVIEW_DSN` and a missing
`LAZYVIEW_TLS_CA` file (see [configuration](configuration.md)). Run it with a restart
policy; it resumes from the saved position. To see the last exit and the restart count:

```sh
docker inspect -f '{{.State.Status}} exit={{.State.ExitCode}} restarts={{.RestartCount}}' lazyview
```

`lazyview healthcheck` reads `LAZYVIEW_HEALTH_ADDR` (default `127.0.0.1:8080`) and reaches an
unspecified address (`0.0.0.0`, `[::]`) through loopback. The image's `HEALTHCHECK` runs it in
exec form, so `docker ps` shows `healthy` or `unhealthy`. If you set `LAZYVIEW_HEALTH_ADDR=off`,
also run the container with `--no-healthcheck`.

## Health endpoints

Served on `LAZYVIEW_HEALTH_ADDR` (default `127.0.0.1:8080`; `off` disables it). A container or a pod
that has to be scraped from outside sets `0.0.0.0:8080` explicitly. A failed bind is retried every
5 s and never stops the engine.

With `LAZYVIEW_HEALTH_TOKEN` (or `LAZYVIEW_HEALTH_TOKEN_FILE`, see
[Secrets](configuration.md#secrets)) set, `/metrics` and `/stats` answer only to
`Authorization: Bearer <token>`; a request without it gets `401` with
`WWW-Authenticate: Bearer realm="lazyview"`. The probes do not look at the token, so kubelet,
Docker's `HEALTHCHECK` and `lazyview healthcheck` keep working unchanged.

| endpoint | `200` when | `503` when | never fails because of |
|---|---|---|---|
| `/livez` (alias `/healthz`) | the engine loop made progress within `LAZYVIEW_LIVENESS_STALL_SECS` (120), or `LAZYVIEW_LIVENESS_BOOT_STALL_SECS` (900) while booting | the process is wedged; a restart fixes it | long builds or flushes, database outages, binlog lag, hot standby, views in error |
| `/startupz` | the engine loop makes progress (the same verdict as `/livez`, with the boot limit while booting); `?verbose` shows the boot phase (booting, hot standby, binlog stream connected) | only when the engine is stalled | waiting for the database, migrating metadata, acquiring the lock |
| `/readyz` | this instance is active, streams the binlog and every view has a live table | starting; hot standby (unless `?standby=ok`); binlog disconnected longer than `LAZYVIEW_READY_DISCONNECT_GRACE_SECS` (30); a view without a live table yet (first build; unless `?building=ok`); engine stalled; a view in error, only with `LAZYVIEW_READY_REQUIRE_ALL=true` | a view rebuilding behind its live table, short reconnects |
| `/metrics` | always (Prometheus text format); with `LAZYVIEW_HEALTH_TOKEN` set, only for `Authorization: Bearer <token>` | — | — |
| `/stats` | always (JSON, [per-view update statistics](#per-view-update-statistics)); with `LAZYVIEW_HEALTH_TOKEN` set, only for `Authorization: Bearer <token>` | — | — |

* `?verbose` lists the individual checks. `?format=json` or `Accept: application/json` returns
  JSON. `?require_all=1` (or `=0`) overrides `LAZYVIEW_READY_REQUIRE_ALL` for one request.
  `?standby=ok` counts a healthy hot standby as ready. `?building=ok` does not fail readiness for
  views still building their first version (the Kubernetes probe uses both). `HEAD` works
  everywhere.
* Views in error do not affect readiness by default. A broken definition is not a fault of the
  instance. The error shows up in the `/readyz` body, in `lazyview_views_error` (alert on it) and
  in `_lazyview_state`.

```sh
curl -s 'localhost:8080/readyz?verbose'
curl -s 'localhost:8080/readyz?format=json'
curl -s -H "Authorization: Bearer $(cat /run/secrets/lazyview_health_token)" \
  'localhost:8080/metrics' | head
# without the header, when a token is set:
#   HTTP/1.1 401 Unauthorized
#   WWW-Authenticate: Bearer realm="lazyview"
```

How long a catch-up may take. `applied` moves only when a flush finishes, so the engine's retry
bounds say how long a healthy instance can stand still. One statement of a refresh, on a target
that answers nothing until the timeout, costs `LAZYVIEW_TARGET_TIMEOUT_MS` (60 s) for every try
the statement policy allows: the live `Policy::STATEMENTS` ([`src/supervisor.rs`](../src/supervisor.rs),
`pub const STATEMENTS`) is 3 retries on top of the first try, and `retrying` runs the operation
until `next_try` says no more ([`src/supervisor.rs`](../src/supervisor.rs)). Thus
`Policy::STATEMENTS.attempts + 1` tries, plus the `backoff` waits between them (`base · 2^(n−1)`,
capped and jittered ±50 %; [`backoff_max`](../src/supervisor.rs)): **240.525 s** at the shipped
defaults. Both loops, `retrying` and `retrying_mut`, decide through that one shared step
`next_try` ([`src/supervisor.rs`](../src/supervisor.rs)) — the overload predicate, the two
counters, the folding WARN and the liveness beat — so the statement retry never repeats a failed
write connect or a zombie fence that could not confirm. In the flush it also does not repeat a write
whose target stopped answering: that write goes to the target's own retry, which starts right after
the flush. The outage is reported once per target, not once per view: one WARN
`write failed: {e}` with the target and the number of views that wait (`views_waiting`) when the
flush ends, and one INFO `the target takes writes again` when it is over (`report_outages` and
`target_takes_writes`, [`src/engine/lag.rs`](../src/engine/lag.rs)). The per-view lines use
`write failed: {e:#}; retrying`. One failed reconnect round of the binlog stream runs
`Policy::CONNECT` through `retrying`: five retries after the first try, hence six attempts of
`BINLOG_CONNECT_TIMEOUT` (20 s; [`src/engine/connect.rs`](../src/engine/connect.rs)), the widest
backoff between them, and one 30 s cap wait after a wholly failed run
([`src/engine/stream.rs`](../src/engine/stream.rs)). Its upper bound is therefore
`(5 + 1) × 20 s + Σ backoff_max(1..=5) + 30 s` = **196.5 s**. If one such statement-policy run is
followed by one such reconnect-policy run, their isolated upper bounds sum to **437.025 s**. That is
not a universal catch-up or stall bound: stream pause/backoff and target-owned retries can extend
the wait, even without advancing `applied`. The retry loop beats the liveness heartbeat every round,
so `/livez` can stay up while it retries. A source that goes
silent under one of the engine's own statements is bounded the same way: the statement is given
up after at most one `LAZYVIEW_TARGET_TIMEOUT_MS` plus the connect bound
(`supervisor::CONNECT_TIMEOUT`, 10 s, [`src/supervisor.rs`](../src/supervisor.rs)) — the engine ends it only when a
connect of its own to the source gets no answer — and the reconnect that follows costs one more
connect bound every 30 s while the silence lasts (`SRC_PING`, [`src/engine/connect.rs`](../src/engine/connect.rs)). A
silent metadata endpoint is bounded the same way: a position save or a state-row write on it ends
after at most one `LAZYVIEW_TARGET_TIMEOUT_MS` plus the connect bound, and the reconnect that
follows costs one more connect bound at every save the loop attempts while that endpoint stays
silent — the metadata role has no ping, so it is the next failed position save or definitions read
that opens the new connection. The policy is public (`supervisor::Policy`, with
`supervisor::backoff_max` for the widest wait, `engine::BINLOG_CONNECT_TIMEOUT` and
`config::DEFAULT_TARGET_TIMEOUT_MS`), so a dashboard can compute the same bound instead of
hard-coding a number.

In the supervised refresh path, a lock conflict the target server answers inside a chunk's writes
is contention on a live connection, not a lost one (#1005): MySQL-family 1213 (a deadlock) or 1205
(a lock wait timeout; row-lock waits use `LAZYVIEW_TARGET_LOCK_WAIT_MS`), and PostgreSQL 40P01 (a
deadlock), 40001 (a serialization failure) or 55P03 (`lock_not_available` at the write session's
`lock_timeout`). The classifier is `lock_conflict` in [`src/supervisor.rs`](../src/supervisor.rs).
The statement retry uses `Policy::STATEMENTS` (three retries after the first try); for an answered
conflict the write keeps the same connection and its permit, so the zombie fence does not park or
kill it and `supervisor_zombie_kills` does not count it. Each failed lock-conflict try still counts
in `supervisor_overload_errors`, and each retry decision counts in `supervisor_retries`;
`lock_conflicts_retried` counts only conflicts cleared by a later successful retry.

When a retry wins, the write logs the INFO message
`writing to target {}: a lock conflict cleared on retry {attempt} of {} ({cause})`. It is
rate-limited per operation and engine to one line per minute and counts the cleared conflicts in
`lock_conflicts_retried`. The per-view
`/stats` field and its `lazyview_view_lock_conflicts_retried_total` series cover the non-UNION live
refresh's supervised writes (src/engine/refresh.rs:2379-2382; src/engine/union.rs:159-172); the
engine-wide `lazyview_lock_conflicts_retried_total` also covers other engine retry helpers,
including the commit-order fence write. If the retries are spent, the failed-write WARN is
`write failed: {e:#}; retrying` (or `write failed: {e:#}; retrying the branch` for a branch-scoped
refresh; src/engine/refresh.rs:922), or `lagged target refresh failed: {e:#}` for a target that is
already behind; the owed work stays buffered for the target's backoff retry. On MySQL write
statements, the error chain names the statement that met 1205 or 1213 (`mv::LockConflict`; src/mv.rs:1243-1266), as the
first 300 characters with the tail of a longer statement replaced by `{}… ({} bytes)`. Row values
never appear in it, since they are bound; key values an integer unit's filter inlines (`42,43`, or
a `BETWEEN` range) do. PostgreSQL lock-conflict failures instead carry the server's own words and
do not get that MySQL statement wrapper.

The refresh's own cursors are ordered too: its units run first, then each partial-key set starts
only after the units and the earlier partial sets' chunks have finished. Chunks within one cursor
are disjoint, but two cursors can cover the same rows; the ordering keeps one refresh from writing
overlapping rows at once (#1005; `Supervisor::run` in
[`src/supervisor.rs`](../src/supervisor.rs)). Writers of a chunk still take row locks in the
target's own index order ([internals](internals.md), #331), so a persistent conflict usually names
someone else's transaction on the target table — your own writes to it, a bulk load, a DDL — or one
of the cases where that order is only an approximation: text beyond Latin-1, a case-sensitive
collation outside the UCA, or a PostgreSQL target's database collation. When a retry clears an
answered conflict, the write converges, so the INFO line is not a failure
(src/supervisor.rs:1915-1932); a WARN that comes back on every flush, or a statement you did not
expect, is worth an issue. A `lock_not_available`
(55P03), like MySQL 1205, is still reported as contention (`Lag::lock_waits`, #763) when the retry
cannot clear it; a lock-wait expiry is busy, not a target that went down.

The MySQL source's commit-order fence write uses the same retry helper. A metadata lock on
`_lazyview_fence` (or the table an embedding program sets) held past `lock_wait_timeout` answers
1205; the fence write retries on that same source connection, and a successful retry lets the flush
continue. If the retries are spent, the changes stay buffered for a later attempt. An answered
conflict does not reconnect the source session or increment `src_heals`; the usual connection-loss
and lost-answer healing paths are unchanged (#1005).

## Metrics

`/metrics` in Prometheus format. With `LAZYVIEW_HEALTH_TOKEN` set, Prometheus needs the same token:

```yaml
scrape_configs:
  - job_name: lazyview
    metrics_path: /metrics
    authorization:
      # the file's content, trailing newline trimmed
      credentials_file: /etc/prometheus/lazyview_token
    static_configs:
      - targets: ["lazyview:8080"]
```

Keep the probes unauthenticated (they are, by design) and gate only what describes the workload:
`/metrics` and `/stats` name your views, their tables, error counts and row volumes.

Counters (`lazyview_<name>_total`): `events` (binlog events), `rows_seen`, `rows_skipped` (rows
no view needed), `flushes`, `units_refreshed`, `units_changed`, `lookup_queries`,
`source_queries`, `mv_queries`, `mv_rows_inserted` (rows written by `INSERT`, upserts
included), `mv_rows_upserted` (of those, rows upserted by their row key), `mv_rows_deleted`,
`mv_writes_deferred` (writes of a chunk that the target refused for a value another row of the same
chunk holds, and that waited for the chunk's other statements — [views](views.md#declared-indexes)
has what that costs; it does not move on a view that converges, and it is the number to read next to
`mv_queries` when a declared UNIQUE is being retired),
`full_rebuilds` (every table build: first builds, changed definitions and full-mode refreshes),
`definition_reloads`, `plans_timed_out` (definitions whose planning took longer than
`LAZYVIEW_PLAN_TIMEOUT_MS`), `stats_batches_dropped` (flush batches of per-view statistics dropped
because the aggregator lagged; see [per-view update statistics](#per-view-update-statistics)), and
for [concurrent refreshes](configuration.md#concurrent-refreshes)
`supervisor_overload_errors` (failed tries that met an overload error; src/supervisor.rs:1851-1867),
`supervisor_retries` (retry decisions after those failures, including handoff to the target's own
retry; src/supervisor.rs:1862-1876),
`supervisor_zombie_kills` (writes parked for a zombie fence, counted once when listed rather than
when a kill is confirmed; src/supervisor.rs:731-737),
`supervisor_cpu_offloads` (row preparation and diffs run off the async threads;
src/supervisor.rs:2259-2267, src/supervisor.rs:2727-2734),
`supervisor_cpu_offload_wait_ns` and `supervisor_cpu_offload_waits` (time and count of CPU-permit
acquisitions before an offloaded diff or prepare), and `lock_conflicts_retried`
(server-answered lock conflicts cleared by a retry; the retry after an answered target-write or
commit-order-fence conflict keeps that connection; src/supervisor.rs:1905-1932,2383-2449;
src/engine/source_session.rs:221-235; see below). The binlog keeps
being read while a flush runs, within the read-ahead queue's event and byte bounds
([performance](performance.md#memory-what-is-bounded-and-by-what)): `flushes_overlapped` counts
the flushes during which it was read, `binlog_backpressure` those during which the queue was full
(the stream then waits). `binlog_backpressure` also counts the pauses while the changes buffered
for building views exceed the build hold (the [budget](performance.md#memory-what-is-bounded-and-by-what)
it is derived from; logged as
`binlog reading paused until a build is applied`): every view lags meanwhile. `cascade_rows` sums
over the views the child rows a mapped cascade changed, replayed from the in-memory cascade cache.
`short_row_images` counts the rows events lazyview refused because an image left out a column a
view reading that table needs by position
([a session that writes short row images](server-setup.md#a-session-that-writes-short-row-images)).
The remaining operational counters are `position_saves` (source position statements that landed),
`src_heals` (query-session replacements after a fault), `shadow_reads_in_window` (a diagnostic for
shadow reads inside a resumed replay window), `index_catalog_reads` (answered catalog round trips
in reconcile turns), `image_refusals` (latched unreadable-image decisions),
`supervisor_increases` and `supervisor_decreases` (declared but currently unused: they remain zero;
adaptive limiting is not implemented), and `supervisor_pg_reuses` and `supervisor_pg_reconnects`
(PostgreSQL pool backend reuse and reconnect; process-wide counters, including the source read pool
in the development PostgreSQL-source configuration as well as target write pools).
`lazyview_build_writes_in_flight` is the build/swap write-phase gauge.

The keys kept for a target that is behind have their own counters, and with the two gauges below
they tell a behind target's whole story: the keys are kept (their estimate is
`lazyview_lag_bytes_held`), a crossing of the aggregate byte budget is reported once
(`lag_over_budget`, a WARN naming the view and the target), at the `LAZYVIEW_LAG_HOLD_MAX_MS`
deadline the target's keys are shed and it is reported (`lag_keys_dropped` — what it is owed from
then on is the whole view, which the streamed catch-up build fills), and if even that build never
lands the behind target is released (`lag_targets_released`): the reported position stops waiting
for it and its state row tells the operator to bring its rows back with
`UPDATE _lazyview SET rebuild = rebuild + 1`. The deadline starts again with every write or build
that reaches the target, and once it has passed there is always one more attempt: only if that one
fails too is the target given up. So it ends the wait for a target that does not take its rows, not
for one that is slow, and not for a database that was away for longer than the deadline and is
back. Giving up is logged as an ERROR: from then on the target's rows are out of date, and the
saved position goes on without it. None of these states holds the binlog reader. A target that
stops accepting writes reports the failure in its `_lazyview_state` row — `state` and `last_error`
on that `(name, target)` — while the view's other targets stay current; what it is owed is kept
and retried, never dropped and never answered by a rebuild of the view. A behind target caught up
from its kept keys counts
one `target_catchups`. What a target owes is normally keys, and it becomes the whole view in five
cases: the view has no keys to list, because it is a single row (an aggregate without `GROUP BY`,
or a top-N) or a `full`-mode view; its kept keys reached the deadline above; the view was rebuilt
on the targets that answer anyway, because the change could not be traced to keys — a cascading
foreign key the cascade cache cannot keep ([foreign keys](views.md#foreign-key-cascades)), a
lookup that overflowed, or another untraced change — and a target behind at that moment is then
owed everything, not the keys the
flushes named; the view was given a new version of its table — a changed definition, or the rows a
rebuild found without a key — and a target that was behind at that moment had no part in the swap,
because it was down or the build failed on it, so the units it owed the old table name nothing of
the new one ([`still_owed`](../src/engine/build.rs)); or a resumed run could not read its rows
while replaying what the run before it may have written to some targets only
([restart and resume](#restart-and-resume)). Each of the five is
paid by the same streamed catch-up build, and it counts one `target_catchups` and logs `target
caught up` only once that build has been swapped in. One build pays such a debt, however fast the
source writes meanwhile. What changed during the build is written with the next flush. If a change
that cannot be traced to keys arrived during the build, a view maintained by key is rebuilt once
more. Failed writes to PostgreSQL-family targets are
counted per error class in `target_write_err_reset`, `target_write_err_closed`,
`target_write_err_terminated`, `target_write_err_server`, `target_write_err_connect` and
`target_write_err_other` (per failed write attempt, never per row); `lazyview_target_down` below says whether
the target is down now.

A PostgreSQL *source* keeps a replication slot per instance, and the slot is what lets this instance
come back where it left off. Its two numbers are `lazyview_pg_flush_lsn` (where the instance is) and
`lazyview_pg_slot_lag_bytes` (how much WAL that leaves behind); the flush pass writes both from the
one measurement, and both go back to 0 when the stream's round ends, because a dead stream must not
show a stale lag (the same rule `lazyview_streaming` follows). **Development only:** PostgreSQL
source support is in development and is not a user-facing deployment option. A release build refuses
both `postgres://` and `postgresql://` source DSNs at startup; `LAZYVIEW_TEST_PG_SOURCE` is a
test-hook development path honored only by builds with test hooks, not a user feature. On a MySQL
source, and in a release build without that path, both gauges are 0. In the development path, when
the slot runs: when the lag
passes the server's `max_slot_wal_keep_size` the engine logs one WARN naming the slot, the gap it
measured and the bound, and one INFO when the gap comes back under it — never one line per
measurement, because a busy source measures many times a second. Read that line as what this
instance owns: the gap is counted from the position the instance acknowledged, so a number that
grows is a consumer that is not keeping up (a slow target, a stalled write, a paused process), and
the fix is here rather than in `postgresql.conf`. The server's own decision is counted from the
slot's `restart_lsn`, which sits at or below that acknowledged position, so PostgreSQL may drop the
slot — and with it the resume point, which stops the stream and requires an explicit operator
rebuild to recover — at or before that warning, not only after it. Raise the parameter only when the source must keep WAL for longer for its own
reasons: lazyview never changes a server setting. It is a server-level one (`pg_settings.context`
says `sighup`), so changing it means `ALTER SYSTEM` plus a reload, and lazyview reads it once, when
the stream connects — a running instance picks up a new bound on its next connect, not mid-stream.
`lazyview setup`'s connect preflight already prints the same setting among the headroom numbers of
its report (with `max_replication_slots` and `max_wal_senders`, which this run costs one of each);
these two gauges are how an operator sees the bound being reached while the instance is still
running (`observe_slot`, [`src/pgsrc/stream.rs`](../src/pgsrc/stream.rs); `KeepSize`,
[`src/pgsrc/slot.rs`](../src/pgsrc/slot.rs)).

What the two of them say while the *source* is quiet is the part worth reading. pgoutput sends
nothing for a transaction that touches no published table, so on a busy server whose published
tables are idle no commit ever arrives and the slot stays at the last published commit, pinning
every segment written since. The server's keepalives answer that: between transactions the stream
follows a keepalive's `wal_end`, but only once the server is a whole WAL segment beyond the saved
position, and never inside a transaction whose rows are still arriving ([`follow`](../src/pgsrc/stream.rs)
— the segment is the server's own `wal_segment_size`, read once when the stream connects, 16 MB
unless the cluster was created with another `--wal-segsize`). So the WAL a quiet source's slot pins is
on the scale of what the server writes between two keepalives plus one segment — one or two segments
on a normally-beaten stream — rather than every segment written since the last published change;
`confirmed_flush_lsn` moves in whole-segment steps and stands still in between, which is normal — a
slot that has not moved while the server wrote less than one segment is not stuck; and the step is
what keeps a save from feeding the next one, because lazyview's own tables can sit on the source and
every save writes WAL there. That is why a source nobody writes to gets no saves, and nothing written
to it, from lazyview at all. What the advance never crosses is a position the consumer cannot save: it
stands still, for as long as it lasts, while a view is built for the first time and while a target is
down — the flush's floor moves, not the reader's position — and while lazyview itself is stopped.
There the server keeps all WAL from that point on, and that is the case `max_slot_wal_keep_size` has
to be sized for: set it to what the disk can spare, and to more than the server writes during your
longest planned outage or your first build. Growing lag on a *running* instance is not that case and
raising the bound does not fix it: it is a consumer that is not keeping up, as above. In a normal
build this development path is not reachable because the source DSN is refused; these notes describe
the development implementation, not a supported production setup.

In the development path, a stopped instance reads back from its PostgreSQL source as one stream,
whatever the number of transactions: each delivered transaction is proven against the server's own
snapshot, one `SELECT pg_catalog.pg_current_snapshot()::text` per 8192 of them
([`MAX_UNPROVEN`, `verdict_from`](../src/pgsrc/fence.rs)), and what one snapshot sees leaves the
batch for good, so a backlog drains on the stream it is already on. If a full batch waits, the
warning's format string starts
`{} transactions were committed on the source and are visible to nobody yet`; it names the
synchronous standby and says that the stream waits for it. The reader asks the server again every
100 ms (a wait its own loop may drop) and logs the line once per episode.
Check the standby: the stream goes on by itself once it answers.

The leadership lock ([duplicate instances](#duplicate-instances-and-hot-standby)) keeps its own
counters: `leader_beat_failures` (beats of the lock's own session that were not answered: the
session is dropped, re-opened and the lock confirmed again, so a GC pause or a proxy blip shows here
and is not fatal), `leader_uncertain` (episodes of two periods without an answered beat, during
which every write gate was closed and the writes in flight ended through the zombie fence until the
lock was confirmed again — the instance is not lost, but each entry is a stall of its refreshes)
and `leader_fenced` (this instance was replaced: another session holds the lock or the fencing epoch
moved while its session was away).

The binlog stream reports why one round of the binlog loop ended and the reader reconnected:
`stream_reconnect_undecodable`, `stream_reconnect_transient`, `stream_reconnect_closed` and
`stream_reconnect_silence` (each counted per round, never per event), so `/metrics` tells a reader
stuck on one event (`stream_reconnect_undecodable`
rising while the applied position does not move) from a source that keeps cutting the connection.
`stream_reconnect_silence` counts rounds in which the binlog connection received nothing at all
for 3 × `LAZYVIEW_HEARTBEAT_MS`, never less than 15 s
([`stream_silence`](../src/engine/connect.rs)): no event, no heartbeat, not a byte. That is a
half-open connection, and the engine reconnects from its saved boundary. A single event that takes
longer than that to arrive is not silence: a row with a large BLOB or TEXT value, or a whole
transaction that `binlog_transaction_compression=ON` writes as one `Transaction_payload` event,
over a slow link. The server sends no heartbeat in the middle of an event, but the event's bytes
keep arriving — the bound asks what the socket received
([`Liveness::receiving`](../src/source/liveness.rs), the shared detector of the library half: a
host reading a replication stream with its own loop drives this same one) — so the engine keeps
reading. Once per bound it logs at INFO
`no complete binlog event for {silence:?}, but the binlog socket is still receiving: one large event is arriving over a slow link; reading on`.
If the connection dies in the middle of such an event, the engine notices within two bounds of the
last byte it received.
`events_undecodable` counts events the decoder could not map, once per event. A reconnecting round
re-reads from the saved boundary, so none of these counters means a change was lost. DML that
arrives as a statement-format `QUERY` event (a session whose `binlog_format` was moved away from
`ROW`) never reaches the stream with its rows: `statement_events_ignored` counts those events, and
the views reading the table stay stale until a rebuild (the WARN line is rate-limited per table).
An alert on it is worth having: a counted event is a change its views did not receive, and no
startup check can catch such a session — the check reads the `GLOBAL` value only, and a client
that set the format for its own session keeps it
([session `binlog_format`](server-setup.md#a-session-that-sets-its-own-binlog_format)).
`binlog_incidents` counts `INCIDENT` events, by which a MySQL-family source says that it lost
changes without saying of which table. lazyview then rebuilds every view online (the old rows
serve until the swap, the saved position waits for it) and logs one ERROR line with the event's
position and the number of views; nothing has to be done by hand. An incident that a reconnect or
a restart re-reads after every view was built again is not counted a second time (`an INCIDENT
event was re-read; every view was built after it`, at INFO). An alert on this counter is worth
having: the rebuild repairs the views, but a replica of the same source has lost the same changes.
`refresh_errors` counts failed refresh attempts of live views — each is retried with backoff and
never re-plans or rebuilds, so the per-view streak is `lazyview_view_refresh_failures` below.
`late_build_reports` counts reports that arrived for a build already abandoned or retired: an
expected event, never a fault. `cascade_children_named` and `cascade_gap_mark_all` count gap-window
fallback decisions whose vanished children the cascade cache could, respectively could not, name
from the materialized table — the latter is the fallback that costs a whole-view refresh. The
whole-view ask coalesces, but `cascade_gap_mark_all` counts each fallback decision; lag-retry
decisions are process-wide only and do not enter the per-view `/stats` field.

The source can also end the dump thread while the run is only busy. The loop keeps reading the
stream while a flush runs, but only until the read-ahead queue reaches its event and byte bounds
([performance](performance.md#memory-what-is-bounded-and-by-what)); past them nothing is read from the
binlog connection until that flush has written its batch, and the source's dump thread spends the
whole pause blocked in a write to it. The source gives up on a blocked dump write after
`net_write_timeout`, which it takes from the **session** of the connection that requested the dump —
the global of both families is 60 s — so a run whose targets are slower than that loses the stream
to nothing but its own pause: a reconnect round (`stream_reconnect_transient` or `_closed`) and a
re-read from the saved boundary, with nothing wrong on the source and nothing lost by it. That is
what [`LAZYVIEW_NET_WRITE_TIMEOUT_MS`](configuration.md#tuning) is for: it reaches the source as a
session setting of the replication connection, in effect before the dump is asked for, so the source
holds the blocked write open for as long as this run's own worst pause needs. It is per connection,
so it changes nothing about any other session on that server, and unset it sends no statement at all.
The pattern is recognizable in these counters: `binlog_backpressure` rising while
`stream_reconnect_transient` or `_closed` rises with it is the stream waiting on a full queue and the
source ending the write on the far side of it.

Per connection pool of concurrent refreshes, labelled
`{pool="read|write", endpoint="source|<target>"}`: `lazyview_supervisor_limit`, `_max` (pool
size), `_inflight`, `_peak_inflight`, and `_queued` (ops waiting for a permit). `_connections` and
`_idle` are published only by a pool that maintains its own backends (PostgreSQL pools, including
the source read pool in the development PostgreSQL-source configuration); on other pools they are
absent, not zero. `supervisor_pg_reuses` and `supervisor_pg_reconnects` are the process-wide counters
listed above.
`lazyview_inflight_rows`: rows read from the sources and not yet written to every target. It is the
refresh supervisor's admission-budget counter itself, read when `/metrics` is scraped, so it is
zero whenever no refresh holds rows (#599: it used to be a second value, mirrored from the budget
by a plain store, and a lost race could leave it stuck above zero on an idle engine).

Gauges:

| gauge | meaning |
|---|---|
| `lazyview_views` | view definitions loaded |
| `lazyview_views_ready` | views with a live, error-free version |
| `lazyview_views_building` | views with a version building in the background |
| `lazyview_views_error` | views in error (see `_lazyview_state.last_error`) |
| `lazyview_streaming` | 1 while connected to the binlog stream |
| `lazyview_standby` | 1 while waiting for another instance's lock (hot standby) |
| `lazyview_starting` | 1 until the binlog stream is first connected |
| `lazyview_alive`, `lazyview_ready` | 1 while `/livez` and plain `/readyz` pass |
| `lazyview_heartbeat_age_seconds` | seconds since the engine loop last reported progress |
| `lazyview_liveness_limit_seconds` | heartbeat age at which `/livez` fails (`LAZYVIEW_LIVENESS_STALL_SECS`, or the boot limit while booting) |
| `lazyview_binlog_disconnected_seconds` | seconds an instance that streamed before has been without a connected binlog stream (0 while streaming, on standby and before the first connect) |
| `lazyview_applied_position_age_seconds` | seconds since the applied binlog position last changed; also grows while the source is idle. Present once a position has been applied |
| `lazyview_applied_binlog_pos{file}` | the engine's floor: binlog position up to which every change has been applied to every view kept incrementally, and the position the saved resume point follows. A maintained full-mode view may defer changes before it to its next refresh slot (its own `/stats` `since`); every start rebuilds such a view from a whole read instead of replaying them. Other engine holds, such as target debt, builds and stale tables, still lower it. Always in the binlog of the server lazyview reads (after a resume on another server, that server's own file and position) |
| `lazyview_views_applied_binlog_pos{file}` | the lowest of `lazyview_applied_binlog_pos` and maintained full-mode views' deferred buffers: the binlog position up to which every live view has applied every change, full-mode views included. A build in flight or another engine hold can lower both; views in error do not hold it back. With no full-mode buffer older than the engine floor it equals `lazyview_applied_binlog_pos` |
| `lazyview_lag_bytes_held` | estimated bytes of the keys kept for targets that are behind, all targets together (published at the housekeeping tick; the bound that acts is per target, see the lag counters above) |
| `lazyview_pg_flush_lsn` | the WAL position this instance last told its PostgreSQL *source* is durable — the `flush` of its walsender status update, which the server records as the slot's `confirmed_flush_lsn` and what a restart resumes from; it moves only when a flush lands. 0 until the first commit is acknowledged, and on a MySQL source, which has no slot. In a normal build the PostgreSQL-source development path is not enabled (see the slot paragraph above) |
| `lazyview_pg_slot_lag_bytes` | how far that position trails the server's own WAL position, as the last message on the stream carried it: the WAL this instance has not drained. A number that only grows says this stream is the slow part (`lazyview_supervisor_*` and `lazyview_inflight_rows` say whether the writes are). PostgreSQL bounds a slot's reserved WAL with `max_slot_wal_keep_size` and invalidates the slot — and the resume point with it — when that bound is exceeded; the engine warns once on the way past it and once on the way back under, naming the size, so compare this number with the size the warning names. 0 until **both** positions are known — this instance's first acknowledged commit and the server's first reported position — and on a MySQL source. In a normal build the development path is not enabled |
| `lazyview_bytes_held{kind}` | estimated bytes one bounded buffer of the engine holds, loaded from the counter that bound itself maintains (never a copy computed about itself). The kinds are `cascade` — the child rows the in-memory cascade caches keep, summed over every live version of every view, and that sum IS the budget, because the pot is one for the process — and `xa`: the rows the unresolved XA transactions keep, together with the share each whole-view read holds while it reads, one pot for both. The `whole_*` kinds hold no bytes: their rows are the register of why a whole refresh is not a chunked sweep (below). Sizes and rules: [performance](performance.md#memory-what-is-bounded-and-by-what) |
| `lazyview_bytes_budget_bytes{kind}` | the byte budget that kind is held to, as startup derived it from the process's memory total ([`LAZYVIEW_MEMORY_BUDGET_BYTES`](configuration.md#concurrent-refreshes); the split rule: [performance](performance.md#memory-what-is-bounded-and-by-what)) |
| `lazyview_target_down{target}` | 1 while no write to this target lands (its changes are buffered and retried at the connect backoff); 0 once it answered and its owed rows were written. The entry appears when the target is first reported down and stays after the recovery, so "was down" is told apart from "never down" |
| `lazyview_read_refused{endpoint}` | current streak of server-answered position refusals for one configured read endpoint (`endpoint="host:port"`); each such refusal increments it, a successful position ask resets it to `0`, and the series remains at `0` after recovery |
| `lazyview_build_info{version}` | always 1 |

When a read endpoint cannot reach the stream position within
[`LAZYVIEW_READ_MAX_LAG_MS`](configuration.md#connection), lazyview keeps serving its current state and
retries the read instead of stopping or rebuilding it. The first refused position ask in a streak logs
one WARN, later position refusals log DEBUG, and the first successful position ask after a streak logs
one INFO with the streak's `refused` count and `elapsed_ms` duration, and resets the gauge to `0`.
Connection failures remain with the connection retry policy and do not move the gauge
([`src/engine/read.rs`](../src/engine/read.rs#L77-L145),
[`src/engine/read.rs`](../src/engine/read.rs#L227-L331), [`src/metrics.rs`](../src/metrics.rs#L784-L827)).

If `lazyview_read_refused{endpoint="host:port"}` rises while the materialization is not catching up,
check the reader's applier/replication status (the refusal names the endpoint-specific check, such as
`SHOW REPLICA STATUS`), or unset `LAZYVIEW_READ_DSN` to return reads to the source
([`src/engine/read.rs`](../src/engine/read.rs#L91-L107),
[`src/health/prometheus.rs`](../src/health/prometheus.rs#L251-L269)).

The counter that goes with those two series is `lazyview_budget_decisions_total{kind}`: times that
kind's byte budget made a decision — a keep it refused (the rows were never kept, the route latched
as a budget gap) or a repair it cost (a parent change on such a route paying the bounded name read or
the whole-view refresh). One per decision, never per binlog event.

Read the `cascade` rows together: `lazyview_bytes_held{kind="cascade"}` pinned at its budget while
`lazyview_budget_decisions_total{kind="cascade"}` rises says the pot is full and views are being
turned away from keeping child rows — each such view pays the bounded name read or the whole-view
refresh on a parent change instead ([foreign-key cascades](views.md#foreign-key-cascades)). The pot
is first-come, with no fairness beyond that: the view that fills it first takes the room. The remedy
is more memory to the process (`LAZYVIEW_MEMORY_BUDGET_BYTES`, which the hold and so this budget
follow) or fewer views whose cascade the plan cannot trace through the parent's row; a held far below
the budget with decisions flat only says the caches are not full.

The row images that unresolved XA transactions choose to retain, and the share each whole-view read
holds while it reads, are `lazyview_bytes_held{kind="xa"}` against
`lazyview_bytes_budget_bytes{kind="xa"}`. The keep gate refuses additional retained images when they
would exceed that pot (`lazyview_xa_rows_dropped`); a prepared transaction still unresolved past
[`LAZYVIEW_XA_HOLD_WAIT_MS`](configuration.md#concurrent-refreshes) gives up its retained rows
(`lazyview_xa_txn_shed`, one per transaction given up) — the two units differ, so read them beside the
decisions counter and not against it. The pot does not bound the routed/core dirty buffers fed before
the gate or all XA transaction metadata.
`lazyview_budget_decisions_total{kind="xa"}` counts both kinds of refusal: a rows event whose images
were not kept, and a whole-view read that was refused rather than started. For a live view that read
one of those tables, a shed takes ONE whole-view refresh at the commit — the WARN names the table and
the xid. A building version can instead be marked for rebuild (`XaRowBudget`), and rows dropped
because no view read the table can also cause a rebuild (`XaTableDrop`)
([XA transactions](views.md#xa-transactions)). A refused read is not lost: the view keeps its
whole-view debt and asks again after the backoff the WARN names. Like the lag bound, this one never
holds the binlog reader: the only pauses `binlog_backpressure` counts are a full read-ahead queue and
a building version over its byte budget. The remedy is again more memory to the process.

Why a view reads its source whole instead of in chunks is the same counter with a `whole_*` kind, one
per whole-view ask, whether the read then ran or was refused. There are six, the list
[`WholeReason::ALL`](../src/engine/sweep.rs) registers at startup so an idle instance still shows each
with its `0`: `lazyview_budget_decisions_total{kind="whole_window"}` for a window whose partitions are
not the unit (a `HAVING` on a grouped window plan is counted here too, since it can drop rows inside a
partition), and its neighbours
`whole_order_limit` (a top-N), `whole_no_units` (the plan has no unit list for a cursor to walk),
`whole_not_incremental`, `whole_unit_pos_mismatch` (the materialized layout and the plan's unit
expressions disagree, normally transient) and `whole_pool_permits` (the read pools cannot spare a
permit for each cursor — `LAZYVIEW_MAX_SOURCE_CONCURRENCY` and `LAZYVIEW_MAX_TARGET_CONCURRENCY` are
the knobs that make it a sweep again, and 2 each is the floor: below it a view that a cursor COULD
walk is read whole, because the sweep holds one permit for its cursor and one for the chunk ops beside
it). A PostgreSQL target is not a reason any more: since PR
[#889](https://github.com/kirmorozov/lazyview/pull/889) its units are swept by keyset statement
([`TargetUnitsPg`](../src/target/postgres.rs)), so a target of that family never lands on this counter
for being that family. `whole_window` rising together with `kind="xa"` decisions says
views are waiting on the XA pot for a read no cursor could walk.

Per view, labelled `{view="<schema>.<view>"}`: the counters of
[`/stats`](#per-view-update-statistics) as `lazyview_view_<name>_total` (`source_rows`,
`source_rows_skipped`, `ids_marked`, `ids_absorbed`, `images_marked`, `images_absorbed`,
`cascade_rows`, `cascade_gaps`, `cascade_gap_mark_all`, `xa_unknown_commits`,
`cascade_short_images`, `cascade_budget_decisions`, `entities_updated`, `rows_inserted`,
`rows_updated`, `rows_deleted`, `rows_unchanged`, `whole_view_refreshes`, `whole_view_sweeps`,
`whole_view_reads`, `sweep_chunks`, `builds`, `source_queries`, `lookup_queries`,
`lock_conflicts_retried`, `flushes`). `cascade_budget_decisions` is the per-view form of the ONE
process-wide cascade byte budget's decisions. `rebuild_reasons` is exported separately as
`lazyview_view_rebuild_reason_total{view,reason}`. The gauges are
`lazyview_view_ids_pending`, `lazyview_view_cascade_cached_rows`,
`lazyview_view_cascade_cached_bytes` (this view's share of the one cascade pot, which
`lazyview_bytes_held{kind="cascade"}` sums over the process),
`lazyview_view_sweep_max_chunk_rows`, and the index/count gauges below,
`lazyview_view_last_flush_timestamp_seconds`, `lazyview_view_refresh_failures` (failed refreshes
in a row, the next success resets it — the alert signal for a view that keeps failing its refresh
while staying `ready`), `lazyview_view_failed_indexes` (the declared indexes the view operates
without: refused or broken, recorded once, never retried until the declaration changes — alert on
`> 0`, see [declared indexes](views.md#declared-indexes); `/readyz` is not affected: the view
serves correct rows, only slower), `lazyview_view_pending_indexes` (the declared indexes the view's
table does not carry yet because the online pass still owes them — asked of the table before its
statement went out, and back to 0 when the pass converges the set. Above 0 is normal while an index
is being added, so alert on one that *stays* above 0, see
[declared indexes](views.md#declared-indexes); not the same series as `lazyview_view_ids_pending`,
which counts buffered row ids), `lazyview_view_covered_keys` (declarations the view's table serves
with its own primary key — the declared key it already is, and indexes over exactly its columns;
satisfied, never pending, see
[the declared `PRIMARY KEY`](views.md#the-declared-primary-key)),
`lazyview_view_built_indexes` (the indexes lazyview built itself on this view's tables from a
declaration; an index on a target's table that is neither counted here nor one of the engine's
keys is the operator's own hand-made index, which the reconciler never drops, never logs and
never calls an error, and a rebuild carries onto the new table — `0` for a view that declares nothing, which
is a state and not a case, see
[the three kinds of index](views.md#the-three-kinds-of-index-on-the-views-table)) and
`lazyview_view_source_lag_seconds` (seconds this view is
behind the source's clock, 0 once it has applied every change to the tables it reads that the
reader has seen: the engine's own writes (its position saves, state rows and the views' own
tables) and rows of tables no view reads never count, so an idle source reads exactly 0 while it
stays idle. Both sides of the number are the source's own clock — unlike
`lazyview_applied_position_age_seconds`, which also grows then and stays a diagnostic).

Alerts worth having: `lazyview_streaming == 0` for 10 minutes, `lazyview_views_error > 0`, and
views without a live table for a long time (`lazyview_views - lazyview_views_ready -
lazyview_views_error > 0` for 2 h). [docs/kubernetes.md](kubernetes.md#metrics) has these as a
PrometheusRule. Four more cover the stall states, where the process runs and the probes stay green
while something stops advancing: a view whose refresh fails on every attempt while it keeps its live
version and still reads `ready` (`lazyview_view_refresh_failures >= 3` for 2 min, the streak at
which `_lazyview_state.last_error` starts naming the reason); a view behind its source while the
stream runs (`lazyview_view_source_lag_seconds` above 300 s for 10 min — 300 s is the shipped
default and a per-deployment setting, not a code constant: a deployment whose refresh cadence is
normally slower overrides it under `prometheus.rules.groups` together with the engine's own cadence
knobs); binlog reading repeatedly held by a building view over its byte budget (any
`increase(lazyview_binlog_backpressure_total[30m]) > 0` sustained 30 min is a pattern to look at,
sustained 2 h is a build that never gets applied); and a target that stays past its lag budget
(`increase(lazyview_lag_over_budget_total[30m]) > 0` for 30 min). Two more rules keep those honest
instance-wide: `lazyview_refresh_errors_total` rising across two 30-minute windows, and the
per-view series being gone at all while views exist, which blinds the per-view rules.
An incremental view rebuilt as a whole (`increase(lazyview_view_whole_view_refreshes_total[1h]) > 0`
on a view whose `_lazyview_state.mode` is `incremental`) is worth a look too: ordinary traced row
changes do not cause that, so its reason (in `/stats`) says what did. Of the lock's own counters,
`lazyview_leader_fenced_total` rising on an instance you did not restart says a second instance
took the lock, and `lazyview_leader_uncertain_total` rising steadily says the lock server keeps
going silent on it — each entry is a stall of that instance's refreshes. A
`lazyview_short_row_images_total` that grows is a writing session with `binlog_row_image` below
`FULL` ([server setup](server-setup.md#a-session-that-writes-short-row-images)).

## Per-view update statistics

`GET /stats` returns, per view, whether the work follows the change: an update of one row may
refresh rows in several views and, when the change cannot be traced to keys, a whole view. The
top-level object contains `since_unix`,
`now_unix`, `batches_dropped`, `read_position`, and `views`; `views` maps each `<schema>.<view>` to
the fields below. The counters are kept in memory only: they start at zero when the process starts
and are never written to the database. `since_unix` records that start, `now_unix` is the snapshot
time, and `read_position` is the replay position of the newest batch the aggregator actually folded
and applied (`null` before the first folded batch). A batch dropped because the channel was full does
not advance it.

The numbers are best effort. Each flush hands them to a background task, which folds them and
publishes the snapshot `/stats` and `/metrics` serve, so they may lag the binlog by about a
second. When that task falls 64 flushes behind, a flush's batch is dropped instead of slowing the
engine and counted in `batches_dropped` (`/stats`) and `lazyview_stats_batches_dropped_total`
(`/metrics`). After a drop the counters are low and `balanced` may be false.

```sh
curl -s localhost:8080/stats | jq '.views["mydb.my_view"]'
```

```json
{ "since_unix": 1792990000, "now_unix": 1792990321, "batches_dropped": 0,
  "read_position": "binlog.000012:1234",
  "views": { "<schema>.<view>": { "mode": "incremental", "ids_marked": 12000, "...": "..." } } }
```

| field | meaning |
|---|---|
| `mode` | as `_lazyview_state.mode`: `incremental` or `full` |
| `source_rows`, `source_rows_skipped` | binlog row changes fed to the view (once per occurrence of their table in the definition), and of those the ones skipped as irrelevant (no column the view reads changed, or the row fails the view's constant filters) |
| `ids_marked` | target ids (the view's units: group keys, or the key a row of the view hangs off) marked for a refresh, before deduplication. An update that keeps its id marks it once; one that moves a row marks the old and the new id. Ids found by lookups of row images are marked when the flush resolves them. A partial unit key (a table that carries only part of the unit; every unit matching it is refreshed) counts as one id |
| `ids_absorbed` | marks of an id that was already pending (absorbed by deduplication) |
| `ids_pending` | ids buffered and not refreshed yet |
| `images_marked`, `images_absorbed` | row images of tables that do not carry the target id, buffered for a lookup at the flush, and of those the ones already buffered |
| `cascade_rows` | child rows replayed from the in-memory cascade cache for a parent delete or key update ([mapped cascade routes](views.md#foreign-key-cascades)) |
| `cascade_gaps` | parent changes replayed from before the cache's startup seed: counted and warned about at most once a minute, no recovery — the rows heal on their next change |
| `cascade_gap_mark_all` | gap-window fallback decisions on this view's mapped routes that chose a whole-view refresh instead of the bounded naming read. It is not limited to one per flush because the whole-view ask itself coalesces; lag-retry decisions increment only the process-wide `lazyview_cascade_gap_mark_all_total`, not this per-view field |
| `xa_unknown_commits` | unknown `XA COMMIT`s (prepared before this run) that refreshed the whole view |
| `cascade_short_images` | flushes that refreshed the whole view because a row image left out a column the view reads of a kept child row or a cascade parent image |
| `cascade_cached_rows` | child rows kept in the live version's in-memory cascade cache; the view holds one entry per kept row |
| `cascade_cached_bytes` | estimated bytes those kept rows occupy — this view's share of the ONE process-wide cascade pot, which `lazyview_bytes_held{kind="cascade"}` sums over the process. The bound that acts is that one pot, not a per-view ceiling, so a view's number depends on what the other views kept first ([foreign-key cascades](views.md#foreign-key-cascades)) |
| `cascade_budget_decisions` | times that pot refused this view a keep or cost it a repair (the per-view form of `lazyview_budget_decisions_total{kind="cascade"}`). Rising while the view's parent changes get slower is the signature of a full pot: its routes keep nothing new and pay the bounded name read or the whole-view refresh |
| `entities_updated` | target ids refreshed after deduplication (each id once per flush), summed over flushes |
| `rows_inserted`, `rows_updated`, `rows_deleted`, `rows_unchanged` | view rows written by refreshes (summed over targets): new, replaced in place, deleted, and compared but equal (not written) |
| `whole_view_refreshes`, `last_whole_view_refresh` | builds that replaced a live version of the view (a full-mode refresh, affected ids unknown, a changed definition or source schema, a target rebuilt after it was down), with the last one's legacy object `{reason, unix}`, or `null` before the first replacement build |
| `rebuild_reasons` | an object keyed by the stable `RebuildReason::as_str()` labels, counting the typed causes carried by replacement builds; several coalesced causes each count once |
| `whole_view_sweeps` | completed whole-view refreshes that used the unit-cursor sweep, one per sweep rather than per chunk; a sweep is a refresh, not a rebuild |
| `whole_view_reads` | times a whole-view ask was answered by an in-place source read, including the cascade-gap fallback; not a rebuild alarm |
| `sweep_chunks` | unit chunks processed by those sweeps, including chunks with no write and chunks skipped for a target that already failed, summed over them |
| `sweep_max_chunk_rows` | the largest number of view rows held by one sweep chunk at once (a peak, not a tally) |
| `builds` | first builds (no live version yet) |
| `last_build` | `{reason, unix}` of the last build that replaced no live version (including a first build or a start's whole read of a view kept in `full` mode), or `null` before the first such build |
| `source_queries`, `lookup_queries` | source reads and lookups the view's refreshes ran |
| `lock_conflicts_retried` | server-answered lock conflicts on the view's supervised writes that a retry on the same connection cleared; a write that exhausts its retries is not counted here. Also `lazyview_view_lock_conflicts_retried_total` on `/metrics`. A lagging target's own catch-up retry does not contribute to these per-view work counters |
| `flushes`, `last_flush_unix` | refreshes of the view, and the last one's time |
| `refresh_failures` | consecutive failed refreshes at the last flush (the next success resets it to 0). A view whose refresh fails on every attempt keeps its live version and stays `ready` — a failed refresh is retried with backoff, never re-planned or rebuilt — so this gauge, not `lazyview_views_error`, is its alert signal; from the third failure the streak also fills `_lazyview_state.last_error` |
| `failed_indexes` | the declared indexes the view operates without: `[{target, index, reason, since_unix}]` ([declared indexes](views.md#declared-indexes)). The view is served correctly, only without that index |
| `failed_index_count` | how many; the `lazyview_view_failed_indexes` gauge above, whose alert signal is `> 0` |
| `pending_indexes` | the declared indexes the view's table does not carry yet: `[{target, index, since_unix}]`, `index` being the name the target knows the index under (on PostgreSQL the physical `<view>_<name>`). The online pass asked the table what it lacks before sending its statement and owes these until a pass converges the set — a record beside the failed list, so the view keeps serving its rows and stays `ready` ([declared indexes](views.md#declared-indexes)) |
| `pending_index_count` | how many; the `lazyview_view_pending_indexes` gauge above. Above 0 is the normal state while an index is being added; one that stays above 0 says a declaration is waiting (a `FULLTEXT` on its rebuild, a metadata lock held by a reader), never that the rows are wrong |
| `covered_keys` | declarations the view's table serves with its own primary key: `[{target, name, columns, primary}]` — the key the definition declares that the table's key already is (`primary: true`, `name` the one `ADD CONSTRAINT` wrote, `PRIMARY` when the clause named none), and every plain or `UNIQUE` index over exactly the key's columns in that order (`primary: false`, the index's name). Satisfied, never pending, never built a second time; derived from the table by the same read that decides `pending_indexes`, so the two never disagree ([the declared `PRIMARY KEY`](views.md#the-declared-primary-key)) |
| `covered_key_count` | how many; the `lazyview_view_covered_keys` gauge above. `0` when the view declares no key and no index the key covers |
| `built_indexes` | the indexes lazyview built itself on this view's tables from a declaration: `[{target, index}]`, `index` being the physical name on the target (on PostgreSQL the prefixed `<view>_<name>`). Kind 2 of the index model: this record, not a shape, is what tells the reconciler its own indexes from the operator's — one named here that the definition no longer declares is dropped, and anything on the table that is in neither this list nor the engine's keys is the operator's own, never dropped, never logged, carried onto the new table by a rebuild. The persisted copy is `_lazyview_state.built_indexes` ([the three kinds of index](views.md#the-three-kinds-of-index-on-the-views-table)) |
| `built_index_count` | how many; the `lazyview_view_built_indexes` gauge above. `0` for a view that declares nothing, which is a state and not a case |
| `since` | the oldest replay position the view's table does not have yet and the unix time it was first shown, as `{position, unix}`, or `null` when it holds nothing back; a full-mode view can show one for up to one `LAZYVIEW_FULL_REFRESH_MS` and its rebuild, an incremental one for about a flush |
| `source_lag_seconds` | seconds this view is behind the source's clock: 0 once it has applied every change to the tables it reads that the reader has seen and the stream has proven it reached the source's head (a binlog heartbeat); the age of the newest applied change during a backlog. An idle caught-up source is exactly 0, however long it has been idle — writes to other tables and the engine's own bookkeeping (position saves, state rows, the views' own tables) never move it. Both sides are the source's own clock, so no host clock skew enters it |
| `balanced` | `ids_marked == ids_absorbed + entities_updated + ids_pending` |

`rebuild_reasons` uses the stable labels from `RebuildReason::as_str()`
([`src/accumulate.rs`](../src/accumulate.rs), consumed by [`src/engine/build.rs`](../src/engine/build.rs)
and [`src/stats.rs`](../src/stats.rs)). The possible labels are (the object contains only causes
that occurred):

```text
cascading-foreign-key, unreadable-image, derivation-failure, cascade-layout,
cascade-cache-distrust, untraced-change, blind-cascade-route, shape-stale-replacement,
core-unknown, xa-row-budget, xa-table-drop, in-flight-replan, in-flight-handoff,
build-failure, swap-lock-wait, lag-handback, definition-change, source-schema-change,
upstream-replaced, operator-request, full-mode-cadence, startup, binlog-incident,
binlog-purged, view-table-lost, index-rebuild, plan-retry, unknown
```

When `last_whole_view_refresh` is present, its `.reason` remains the older single summary string; it
is not a substitute for the typed `rebuild_reasons` object.

Every mark either finds its id pending or adds it to the buffer, from which the next flush
refreshes it once, so `balanced` is true after every flush unless batches were dropped. A
whole-view refresh drops the ids it covers; after one, `ids_marked` may be larger. `ids_marked /
entities_updated` shows how much deduplication saves. For an incremental view, ordinary traced row
changes leave `whole_view_refreshes` at 0. A nonzero value is a whole-view replacement to investigate;
when present, `last_whole_view_refresh.reason` says why, including an untraced change. There are no
recent-window fields; for a recent rate use `/metrics`, e.g.
`rate(lazyview_view_ids_marked_total[1m])` or `rate(lazyview_view_entities_updated_total[1m])`.

`scripts/stats-check.sh [URL]` (curl + jq; URL defaults to `http://127.0.0.1:8080/stats`) prints
marked / absorbed / updated / pending / whole-view refreshes per view and exits 1 when an
incremental view was refreshed whole or a view's counters do not balance (2 when `/stats` cannot
be read); with `batches_dropped` above 0 it prints a note and does not fail on balance. Run it
after a load test to confirm deduplication works. Full-mode views are listed but never fail it.

Cost: per binlog row and view, a few additions to plain integers in the view's change buffer
(whose insert already says whether the id was new). Everything else is handed to a background
task once per flush (one non-blocking channel send, no lock on the engine's path), which folds it
and publishes a snapshot. Every statistic is a counter summed since start (or a gauge): no per-id
state, so the memory per view is constant. The
in-memory cascade cache adds one entry per kept child row of a view's mapped cascade routes:
`cascade_cached_rows` shows how many, so a view over a large child table the plan cannot trace
through the parent's row grows with that table's kept rows. Those bytes are bounded by ONE pot for
the whole process rather than per view: `cascade_cached_bytes` is the view's share of it, and
`cascade_budget_decisions` counts what the pot cost the view once it was full
([foreign-key cascades](views.md#foreign-key-cascades)).

## Logs

Logs go to stdout (`docker logs -f lazyview`). `LAZYVIEW_LOG_FORMAT=json` writes one JSON object
per line. The default level `info` logs lifecycle events and problems only:

| message | meaning |
|---|---|
| ``connected to {} at {}, schema `{schema}` `` | startup reached the source |
| `waiting for {what} at {endpoint}: {}; retrying in {:?}` | the database is unreachable; lazyview keeps retrying (backoff up to 30 s) |
| ``another lazyview instance (LAZYVIEW_INSTANCE_ID={instance_id}) is active on schema `{schema}`; standing by and taking over if it stops`` | hot standby (see [below](#duplicate-instances-and-hot-standby)) |
| `took over as active instance` | a standby became active |
| `building` (with `view`, `targets`, `mode`, `tracing`, and `reason` for replacements) | a view is being built; `mode` is, for example, `incremental (grouped)` or `full rebuild (non-deterministic function NOW)` |
| `live` (with `view` and `targets` fields) | a newly built table was swapped in |
| `ready: {ready} view(s) live`; ``ready: {ready} view(s) live, {errors} in error (see `{}`._lazyview_overview)`` | every view has a table, with the error count and overview link when some failed |
| `streaming binlog` (with `position` field) | reading the binlog from that position |
| `definition changed; building the new version online (current version stays live)` | an `UPDATE` of `_lazyview` was picked up |
| `source schema changed; the view reads the same columns: new column positions, no rebuild` | a source table was altered without changing what the view reads |
| `source schema changed ({why}); rebuilding online`; `source schema changed; rebuilding online` | a source table was altered in a way that changes what the view reads, or a change could not be checked in place |
| ``no views defined yet; add one with: INSERT INTO `{}`.`_lazyview` (definition) VALUES ('CREATE VIEW my_view AS SELECT ...')`` | `_lazyview` is empty |
| `the cascade cache missed binlog events (gap); the kept rows under this parent key may be stale` (warning, at most once a minute per view) | a parent delete or key update was replayed from before the cache's startup seed; it is counted in `cascade_gaps` and the kept rows heal on their next change |
| ``the cascade cache reached its byte budget: this route stops keeping child rows, and a parent change on it costs a bounded name read or a whole-view refresh (the memory budget of the process, and so this budget, is set by LAZYVIEW_MEMORY_BUDGET_BYTES)`` (warning, once per route when the latch closes; it carries `route`, `budget` and `held`) | the ONE process-wide cascade pot is full, so this route keeps nothing new and its parent changes pay the bounded name read or the whole-view refresh until a build seeds the route again. Counted per view in `cascade_budget_decisions`; the budget follows `LAZYVIEW_MEMORY_BUDGET_BYTES` ([foreign-key cascades](views.md#foreign-key-cascades)) |

`RUST_LOG=lazyview=debug` adds a summary on 60-second rounds that had binlog events
(`last 60s: {} binlog events, {} rows ({} irrelevant), {} units refreshed ({} changed), +{}/-{} rows written, {} flushes`);
idle rounds do not emit that summary. Routine full-mode rebuilds are logged separately.

A connection string is printed as `scheme://user@host:port/db` — never its password, never its
parameters ([`safe_dsn`](../src/config.rs)). That covers every place one is printed: the debug line of
a PostgreSQL target connect, the three errors that name the leadership lock's server, the hint about a
secret reference that was not percent-encoded, and the `Debug` of `Config` (the source, every target,
the read endpoint, the test endpoints). A string that cannot be split for certain prints as
`scheme://...`, because an unencoded `#`, `?` or `://` in a password moves a piece of it to where the
host would be read.

## Status from the database

Without touching the container:

```sql
SELECT * FROM _lazyview_overview;                     -- every view: state, mode, last error
SELECT name, target, state, last_error, refreshed_at
  FROM _lazyview_state WHERE state <> 'ready';        -- what is building or broken
SELECT * FROM _lazyview_status;                       -- saved binlog position per LAZYVIEW_INSTANCE_ID
SELECT * FROM _lazyview_fence;                        -- Oracle MySQL without GTIDs: visibility-fence counter per LAZYVIEW_INSTANCE_ID (safe to drop; re-created)
SELECT id, user, host, time FROM information_schema.PROCESSLIST
 WHERE command LIKE 'Binlog Dump%';                   -- lazyview's replication connection
```

A `building` row whose `last_error` is set names a retry lazyview is running by itself, normally
after a server went away: it needs nobody, and the view's live table keeps serving. `error` is the
state to act on — it is what the `LazyviewViewsInError` alert keys on
([Kubernetes](kubernetes.md#metrics)), and [rebuilding a
view](views.md#rebuilding-a-view) says what a failed rebuild does to the row while it retries.

## Panic recovery: explicit operator rebuild

A caught panic in one view's operation is not an ordinary refresh failure. For this panic, the
engine never falls back to an automatic rebuild of that incremental view: while the halt is active,
the view's target rows (and any blocked descendants) remain in `error`, and every other view
continues. The view's `last_error` names the panic site. The engine logs the following message at
`ERROR` (the logger adds its normal level, target and `view` fields; the panic error and view name
are substituted):

```text
{e:#}; view halted after a caught panic; no automatic re-plan or rebuild will run; after fixing the panic, request an explicit operator rebuild with UPDATE _lazyview SET rebuild = rebuild + 1 WHERE name = '{name}'
```

`slot_error` emits that message through `error!` and stores the same text in `last_error`
([`src/engine/state.rs`](../src/engine/state.rs), [`src/engine/refresh.rs`](../src/engine/refresh.rs)).
It freezes that view's live version, suppresses its routes and automatic re-plans, rebuilds and
catch-ups, cancels an in-flight next version, and makes best-effort DROP requests for its unswapped
shadow tables (DROP failures are ignored by this cleanup). It does not create rebuild/`all` debt,
restart the binlog loop, or touch the leadership lock. Automatic DDL, incident, and reconciliation
re-plans do not clear the halt. A half-written chunk remains subject to the idempotent write ordering.

For an unchanged definition, the way out is the operator's explicit request, not routine maintenance
or general incremental-view rebuild advice. Fix the cause named in `last_error` first, then ask for
one explicit rebuild:

```sql
UPDATE _lazyview SET rebuild = rebuild + 1 WHERE name = 'my_view'
```

That request re-reads the view from the source once rather than retrying the unwound round. Increment
the counter for another attempt: a panic abandons a request without acknowledging it automatically.
A changed view body or target set also starts a new episode and clears the halt; a declaration-only
change by itself does not. A process restart creates fresh in-memory halt state, so an unacknowledged
request can be retried at startup
([`src/engine/refresh.rs`](../src/engine/refresh.rs), [`src/engine/slots.rs`](../src/engine/slots.rs),
[`src/engine/plan.rs`](../src/engine/plan.rs)).

## Start modes

| `LAZYVIEW_START_MODE` | behaviour |
|---|---|
| `resume` (default) | continue from the position saved in `_lazyview_status`. Tables whose definition is unchanged and whose columns still match are reused; the others are rebuilt. Without a saved position (first start) every view is built. A view in `full` mode is never resumed: every start builds it from a whole source read instead. The same applies to a table the last run kept in `full` mode whose definition now plans incrementally (for example after source DDL while lazyview was stopped): it is built once instead of resumed |
| `rebuild` | rebuild every view, then stream from the current binlog position |
| `once` | rebuild every view, also those already built, and exit: `0` if all succeeded, `1` if any failed |

Neither mode creates or migrates lazyview's own tables: that is the job of
[`lazyview setup`](#the-two-runs), which also checks every definition without building anything
(see [defining a view](views.md#defining-a-view)).

## Restart and resume

* On SIGTERM (or Ctrl-C), lazyview stops reading the binlog, flushes buffered changes, saves the
  position and releases its lock.
* Being killed is safe as well. The changes since the saved position are applied again, and that
  gives the same result.
* A view on several targets is written target by target, and the position is saved only once every
  target took the flush. So a run killed or replaced between two targets' writes can leave one
  target ahead of another, and the changes it applied to one and not the other are replayed on top
  of rows that differ. The run that resumes reads the source's binlog end once, at its start, and
  until its saved position passes that mark it reads the view's rows on every target a change is
  written to — and on every other target of the view that is behind and still owed keys — rather
  than on the first target that answers, then puts the rows together: the targets no longer hold
  the same rows, so one target's rows cannot say what another still owes. A target whose rows do
  not answer such a read (unreachable, or past `LAZYVIEW_TARGET_TIMEOUT_MS`) is written nothing by
  that flush and is owed the whole view, which the streamed catch-up build fills; the engine logs
  a WARN naming the view and the target, and `target_catchups` counts it once that build is
  swapped in ([metrics](#metrics)). After the mark nothing changes: the targets hold the same rows
  again and one of them answers for all.
* A target that comes back after it fell behind is read as well, for a short time. While a target of
  a view is behind, lazyview writes what it owes from a source read of its own — the read of the
  retry that brings its kept keys back, or the streamed catch-up build that brings the target back —
  and that read is later than the one the flush wrote the view's other targets from. A row that
  entered the view before that read and left it after stands on this target alone: no other target
  ever held it. The change that takes it out again names the row by a key of another table, and only
  the view's own rows say which unit that row is, so until a flush has read the binlog past that read
  a change looked up in the view's table is looked up on this target too, and not only on the first
  target that answers: the targets that still hold the same rows answer for each other, this one
  answers for itself. The window usually closes one or two flushes after `target caught up`. It costs
  one more read of the view's table on that target per chunk of keys a lookup runs — never one per
  binlog event — and `mv_queries` counts those reads with the rest ([metrics](#metrics)). A target
  that does not answer such a read (unreachable, or past `LAZYVIEW_TARGET_TIMEOUT_MS`) does not hold
  the others up: they go on with their own rows, it is written nothing by that flush, it is owed the
  keys the flush looked up without it, and its own retry takes over exactly as it does after a lost
  write. Only a view whose changes can be looked up in its own rows opens such a window — a join view
  with hidden [lineage columns](views.md#the-materialized-table), a pinned cascade's hidden mark
  columns, or a mapped cascade whose children are named by a read of the view's own table — and a
  view whose targets all hold the same rows pays nothing for the rule. Nothing to configure, no new
  metric, nothing for the operator to rebuild
  ([`tests/supervisor.rs`](../tests/supervisor.rs): `sup_a_row_only_a_retry_saw_is_taken_back`,
  `sup_a_row_only_a_build_saw_is_taken_back`).
* While idle, the position is saved every `LAZYVIEW_POSITION_PERSIST_MS` (5 s). It also moves on
  while nothing is written: after a binlog rotation (`FLUSH BINARY LOGS`, a server restart) the
  saved and reported position follow the server into the new file at the next heartbeat
  (`LAZYVIEW_HEARTBEAT_MS`, 5 s).
* The saved position stays `file:pos` (`binlog.000012:1234`), plus, on a source that reports
  GTIDs, its GTID state in brackets: `binlog.000012:1234[g=3e11fa47-…:1-5:10]` on MySQL and
  Percona, a domain-server-seq list on MariaDB (`[g=0-1-100,1-2-50]`). The bracketed part is
  optional — every cursor written without it still parses and loads unchanged, nothing needs
  converting — and the ordering coordinate stays `file:pos`.
* When the saved position carries a set, the binlog dump is **anchored on that set**: the server is
  asked to start after the transactions lazyview proved it had applied (`COM_BINLOG_DUMP_GTID` on
  the MySQL family, MariaDB's own GTID start on MariaDB), so that server's file names and offsets
  need not mean anything to lazyview. That survives a binlog rotation, a lost file, and a source
  that has been promoted from a replica. Without a set — GTIDs off, nothing consumed yet, a cursor
  written before GTIDs — the request is the ordinary file-and-offset one, exactly as before.
  A set that cannot be used is refused, never guessed with: the message names it
  (`the saved GTID set {text:?} leaves no transaction to resume after`, MariaDB says
  `the saved GTID list {text:?} leaves no transaction to resume after`) and the fix is the same as
  for a purged position below.
* The set a save writes is the set of transactions the stream had **consumed** when it last stood
  at a position the saved rows have reached (`ExecutedRenders::marked`,
  [`src/engine/fence.rs`](../src/engine/fence.rs)): what a restart reads again is the gap between
  that position and the saved one — the binlog the stream read while the saved position caught up
  with the boundary the set was taken at, not everything since the source last went quiet. A set
  never claims more than the position it travels with can back: a save below its boundary takes the
  older marked set, or the set the row already holds, never the set the stream has run ahead to,
  because an over-claiming set would let a GTID resume skip changes the views never got.
* Five things can hold one run back from the set to file-and-offset, each named in the startup line
  `binlog dump anchored on the {}`: the `{}` is `consumed GTID set` or `file and position`, while the
  separate `held_back` field names the reason (when present). The reasons are: the seeding read's
  high-water mark is not consumed through yet, so the set
  would skip transactions; the seed's over-claim cannot be proven for this run; an XA `COMMIT`
  arrived without its prepared transaction, so part of the set is unattributable; the MySQL-family
  set does not yet contain everything the server has purged (the server would refuse such a dump
  outright, while the file-and-offset request fails with the error
  [`LAZYVIEW_ON_MISSING_BINLOG`](configuration.md#behaviour) is written to speak); and, on
  MariaDB, the set never saw a `domain-server` pair the server's own state carries, so no dump could
  be located on it. A run held back resumes from file and offset instead — slower, never wrong.
* The set is also what lets a reader resume on another server of the same topology: at startup it
  asks the candidate source whether the saved GTID state is covered there and can be waited for
  before it streams (the CI failover lane proves exactly this question on async pairs).
* Once the set is adopted, the run stands on the new server's binlog. Before it reads or saves
  anything, it opens one dump anchored on the set: the server starts that dump in the first of its
  files holding a transaction outside the set, and the dump's opening rotate names the position
  the run takes as its own (when the set cannot anchor a dump here — a MariaDB `domain-server` pair
  the set never saw, or no dump could be opened — the cursor stays as saved and the stream answers
  the refusal as before). One `INFO` line carries the move, with fields `adopted=` and `position=`:
  `the adopted cursor's file and position belong to the server that wrote it; on this server its set
  starts the stream at this position, which every position this run saves and reports follows from`.
  From then on `lazyview_applied_binlog_pos{file}` and the status row's
  `binlog_file`/`binlog_pos` name the new server's binlog, so a lag or progress alert comparing
  them with the new server's `SHOW BINARY LOG STATUS` stays correct across a promotion. The row's
  `server_identity` and position are separate writes, not an atomic pair. On the current successful
  adoption path, the identity is saved before the forced position save; that ordering is an open
  implementation issue, so do not rely on the intended “identity second, never first” invariant.
  A restart after the adopted start finds the saved position in the new server's coordinates and
  resumes by the set again; the run never streams from the old server's file and position.
* The same holds when the server behind the source endpoint changes while lazyview runs, with no
  restart in between (a VIP or DNS failover, RDS Multi-AZ, a proxy that moved its backend). A
  binlog position means something only in the binlog it names, so every binlog connection first
  asks the server it reached for its identity (`@@server_uuid`, on MariaDB
  `server_id:gtid_domain_id`), before it requests a dump. When that is not the server the run
  started on, the run ends at once: it asks the new server for nothing, writes no final flush and
  no final position save (with lazyview's tables on the source, that save would land in the new
  server's row), and exits with code `3` and one `WARN` naming both servers. The restart is a
  normal start: the saved cursor names the old server, so the adoption rules above decide —
  resume by the set in the new server's coordinates, or a clean stop when the new server lacks
  part of what the views consumed. The check costs one `SELECT` per binlog connection and nothing
  per event. What resumes it is the orchestrator's restart policy, the one fatal errors already
  rely on: the Helm chart's and the kustomize base's Deployment (`restartPolicy: Always`) and the
  example compose file (`restart: unless-stopped`) restart it on their own. Without a restart
  policy, a failover behind the endpoint leaves lazyview stopped with exit code `3` until it is
  started again.

  The exact line (one `WARN`, the process's last words) is
  `{sw}: the run ended before reading anything from it, and the next start resumes there by the saved
  GTID set or refuses when that set cannot prove the server holds what the views consumed (exit code
  3: restart lazyview)`; `sw` is the `ServerChanged` text above.

  MariaDB: the server change is detected and ends the run the same way, but a resume on a
  promoted MariaDB node is not proven yet: issue #568 (open) — the promoted node's own bootstrap
  writes leave a `domain-server` pair in its GTID state that the saved set never saw, which holds
  the dump's anchor back to the old node's file and position, where nothing on the new server can
  read it.
* After a fatal error, lazyview exits non-zero. Lost connections are not fatal: the binlog stream
  reconnects with backoff, and the source connection is re-established. That includes a server
  shutting down or restarting (`Server shutdown in progress`) and sessions killed by an admin or a
  proxy; lazyview waits for the server and goes on. A reconnect that reaches a different server
  than the run's is the one exception: see the server-change bullet above (exit code `3`).
* At startup every definition is planned again, views in error included: a view stays in
  `error` only if it still fails (with a fresh `last_error` and `updated_at`), and the state rows
  of definitions deleted while lazyview was stopped are removed.
* If the saved binlog file has been purged in the meantime, lazyview fails with
  `saved binlog position {start} is no longer available on the server`, and before it exits every
  view's state row says so (`state = 'error'`, `last_error` starting with `stale: lazyview stopped:`),
  since the views no
  longer follow the source. For MySQL-family sources, other reasons the position cannot be read (a
  position saved on another server, a replication error while the file still exists) stop lazyview
  too but leave the state rows as they are: once the cause is fixed, the next start resumes. Set
  `LAZYVIEW_ON_MISSING_BINLOG=rebuild` (or start once with `LAZYVIEW_START_MODE=rebuild`) to
  rebuild instead; the rebuild clears it. Keep binlogs long enough
  ([server setup](server-setup.md#requirements)).
* **Development only — PostgreSQL source resume.** PostgreSQL source support is in development and
  is not a user-facing deployment option; a release build refuses both `postgres://` and
  `postgresql://` source DSNs at startup. In the development path, a saved cursor carries its LSN
  and, when available, `[g=system_identifier:database:timeline=N]`. On a saved-cursor resume, before
  `START_REPLICATION`, the stream checks the cluster with `IDENTIFY_SYSTEM`, requests
  `TIMELINE_HISTORY` when the timeline is above 1, and checks the replication slot with `admission`
  ([`src/pgsrc/stream.rs`](../src/pgsrc/stream.rs), [`src/pgsrc/resume.rs`](../src/pgsrc/resume.rs),
  [`src/pgsrc/slot.rs`](../src/pgsrc/slot.rs)). A cursor with no saved timeline goes directly from
  the cluster check to the slot check. `ResumeFrom::FirstStream` has no saved identity to check and
  may create or reuse a slot; it still refuses a slot the server marks lost. Another cluster, an
  unproven cursor identity, or a position past the fork named by the timeline history stops; the
  same cluster and a covered timeline, or a position at or before that fork, goes on to the slot
  check. A gate refusal stops before streaming and does not itself trigger an automatic rebuild.
  The refusal distinguishes identity/timeline problems from a lost/gone slot and from a slot ahead
  of the cursor or without a readable flush position. The slot gate also stops for an invalidated or
  dropped slot (`wal_removed`, `rows_removed`, `wal_level_insufficient`, or `idle_timeout` on 18+),
  and a saved-cursor resume never creates, advances or drops that slot. For a lost/gone slot, fix the
  server-side cause (the server log names it; `max_slot_wal_keep_size` is usual, with
  `max_replication_slots` and `wal_level` the other checks), recreate the slot, and start ONCE with
  `LAZYVIEW_START_MODE=rebuild`; PostgreSQL cannot move a slot back to the saved position. For an
  ahead/no-flush slot, the operator must judge the skipped or unknown range and rebuild if it cannot
  be resumed. In every case, fix the reported cause and resume only when the saved cursor is valid;
  otherwise start ONCE with `LAZYVIEW_START_MODE=rebuild` (the gate never chooses that rebuild
  itself). `LAZYVIEW_ON_MISSING_BINLOG=rebuild` is refused for a PostgreSQL source, while an explicit
  `LAZYVIEW_START_MODE=rebuild` remains the operator's choice
  ([`check_missing_binlog`](../src/config.rs)). Startup lost/gone handling is intended to mark the
  affected state rows stale; the current startup/reconnect wiring discrepancies are open code issues,
  not a supported state-row recovery contract.

## Duplicate instances and hot standby

Instances with the same `LAZYVIEW_INSTANCE_ID` on the same schema share a MySQL named lock
(`GET_LOCK`) on the source. Only the holder is active. A second instance logs `standing by`,
stays connected, and takes over a few seconds after the active one stops or loses its connection.
`/readyz` reports a standby as not ready unless asked with `?standby=ok`.

A named lock has no expiry: it is freed when its session ends, so the lock lives on a connection of
its own, beaten there by a task of its own — a `DO 1` and an ownership check every
`LAZYVIEW_LOCK_HEARTBEAT_MS` (5 s), never on the binlog loop. That session also sets its own
`wait_timeout` to `LAZYVIEW_LOCK_LEASE_MS` (20 s). While the process lives, its beats keep the
session; when the process is gone — killed hard, its node powered off, or cut off so that nothing
ever closes the connection — nobody beats, the server waits out the lease, ends the session, and
the lock dies with it. The lock is thus *released* by the server, with nothing on the lazyview side
having to notice anything, and the replacement streams after about one lease plus its own poll
(≤ 5 s) and its start. Lowering the source's `wait_timeout` or the database host's TCP keepalive is
no longer needed for that recovery; it stays harmless. Set the lease from your recovery objective:
it is the time a partitioned node still holds the lock, and the biggest part of how long a
replacement waits.

The other direction is the beats noticing: every statement the lock's session sends carries a
client-side deadline of one `LAZYVIEW_LOCK_HEARTBEAT_MS`, and two periods without an answered beat
close every write gate at once — flushes, the saved position, the state rows, the refresh writes,
and the target DDL (a rebuild's `RENAME TABLE` swap, dropping a shadow or an owned table, reclaiming
an orphan) — while the writes already in flight are ended through the zombie fence instead of being
left to run to `LAZYVIEW_TARGET_TIMEOUT_MS`. Checking a gate is one read of the lock task's own
state, so it is not work on the event path. The task then re-opens the session and asks for the
lock without waiting (`GET_LOCK(name, 0)`: the answer is immediate, or the server is not there). A
fencing epoch that moved while the session was away says this instance was replaced: it logs
`fenced: {why}; this instance is the replaced one and stops at its next check` at WARN and exits without
touching the state rows the replacement now owns; an unchanged epoch means the lock is merely busy,
and it stays gated and tries again on the next beat. A merely slow instance is not replaced: its
beats are answered by their own task, so a busy binlog loop, a long catch-up or a swap waiting its
`lock_wait_timeout` never loses the lock.

The gate is asked before every statement that writes view rows, not only when a refresh starts
(#919): a refresh's deletes, inserts and moves on both target families, and every INSERT that fills
a shadow table during a build. Each check reads the lease's own deadline from the clock — two beat
periods after the last answered beat — so an instance frozen in the middle of a refresh (`SIGSTOP`,
a paused VM, a starved host) issues none of that refresh's remaining statements when it wakes, even
before its beat task has run again. What the gate cannot take back is a statement already on the
wire when the freeze came: the server runs that one at once, before any lease can run out, and the
zombie fence ends anything still running. A refused statement leaves its chunk half written — the
same safe state a crash leaves, since the position is saved only after a whole chunk and the
instance that holds the lock writes the rest.

A target that is behind is not caught up while the gates are closed, with or without the
supervisor. A catch-up that comes due is not started: nothing is read from the source or the
target, the keys it owes stay owed, and it is tried again one backoff step later. A write that the
instance's own gate refused is never counted as the target's failure. So `failures=` in the lagged
target WARN, `lazyview_target_down` and the target error counters describe the target only, and a
healthy target is never reported down because this instance lost its lock. Once the lock is
confirmed again, the owed keys are caught up as usual.

Every takeover increments `_lazyview_status.epoch`, and every position write checks it. An
instance that lost the lock without noticing stops at its next position save with a fatal error
whose chain contains `another lazyview instance took over (epoch {cur}, ours {epoch}); stopping`
(the pair-save form uses `{cur:?}`). A disconnected rejoin instead reports
`another lazyview instance took over while disconnected (epoch {got}, ours {ours}); stopping`.

A single instance with a restart policy is enough for most setups. A standby only shortens the gap
after a failure. Do not run instances with *different* `LAZYVIEW_INSTANCE_ID`s against the same
schema: each would maintain the same views.

### One instance per target

One instance maintains the views of all its targets under one saved position: a
target that is down, or a view whose refresh keeps failing while it shows
`ready`, holds that position and so holds back everything else in the instance.
When a target that may be down must not hold back the others, run a separate
lazyview instance per target (per group of targets): each instance has its own
position, lock and failure domain, so a stuck target delays only its own
instance.

* Each instance needs its own `LAZYVIEW_DATABASE`. This is the warning above
  turned into a rule: different instances mean different schemas, never two
  instance ids on one schema.
* The costs: one more full binlog stream and connection set on the source per
  instance, and the instances wake each other with a position write at most
  every 5 s (`LAZYVIEW_POSITION_PERSIST_MS`).
* Give each instance the grants of its own schema as usual; with the
  [advanced setup](server-setup.md#advanced-setup-recommended-for-production),
  each instance's service account touches only its own control schema.

The pattern isolates target failures. Inside one instance it does not help
against a `ready` view whose refresh fails on every attempt: it still holds the
position for the views of its own instance.

## Troubleshooting

| error or symptom | fix |
|---|---|
| `configuration error: no database configured` (exit 2) | set `LAZYVIEW_HOST`, `LAZYVIEW_USER`, `LAZYVIEW_PASSWORD`, `LAZYVIEW_DATABASE` or `LAZYVIEW_DSN` |
| `server {version} does not meet {}'s binlog requirements:` | each listed item says what to change; see [server setup](server-setup.md) |
| `access denied for user '{user}': check LAZYVIEW_USER / LAZYVIEW_PASSWORD (or the DSN) and that the user may connect from this host` | wrong credentials, or the user may not connect from this host |
| `the lazyview database user lacks privileges; as an admin run:` | run the printed `GRANT`s |
| `registering as a replica was refused: the account needs the REPLICATION SLAVE privilege (GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO <user>)` | `GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO <user>` |
| `` database `{schema}` does not exist; create it first: CREATE DATABASE `{schema}` `` | create the database, or fix `LAZYVIEW_DATABASE` |
| `TLS to {what} at {endpoint} failed; for a private/managed CA set LAZYVIEW_TLS_CA=/path/to/ca.pem (the certificate must name this host), or LAZYVIEW_TLS=required to encrypt without verifying it` | set `LAZYVIEW_TLS_CA` to the server's CA bundle, or use `LAZYVIEW_TLS=required`; see [TLS](configuration.md#tls) |
| `` TLS CA file `{c}` not found ({}TLS_CA / tls_ca DSN parameter) `` (exit 1) | the path in `LAZYVIEW_TLS_CA` does not exist in the container (mount it) |
| `saved binlog position {start} is no longer available on the server` (also in `last_error` of every view) | binlogs were purged while lazyview was down; see [restart and resume](#restart-and-resume) |
| `the saved GTID set {text:?} leaves no transaction to resume after`, `the saved GTID set names a source id that is not a uuid: {sid:?}` | the saved set is unusable, and lazyview refused to ask the server rather than silently restart the stream from its oldest binlog; start once with `LAZYVIEW_START_MODE=rebuild` to begin fresh, or report the row of `_lazyview_status` |
| `the server no longer has the binlogs the saved GTID set needs ({why}): the stream goes on from the saved file position, and the set is read from the server again` (warning) | nothing to do: the saved file position is a resume point of its own on the server that wrote it, so the stream continues from it and the set is read from that server again (the line names both the set it left and the position it kept). If it comes back at every start, the source removes binlogs faster than lazyview is ever stopped — compare the line's position with `SHOW BINARY LOGS` and see [restart and resume](#restart-and-resume) |
| `another replica connected with the same server_id {server_id} and the server dropped this stream (at {at}); give every {} instance and every real replica a unique server_id ({}SERVER_ID)` | give every lazyview instance and every real replica a unique `LAZYVIEW_SERVER_ID` |
| `Amazon RDS/Aurora binlog retention is {}; after an outage longer than that lazyview cannot resume and rebuilds all views. Run once: CALL mysql.rds_set_configuration('binlog retention hours', 24);` (warning) | set the retention long enough for the planned outage |
| a view in `error`: `` name `{}` already used by row #{owner_id}: rename this view, or remove the other definition with DELETE FROM {} WHERE id = {owner_id} `` | the view name of its `CREATE VIEW` statement belongs to row N; rename one of the two views |
| `` another definition already materializes `{}` `` | two rows define the same view; remove one |
| `` refusing to replace existing {} `{ts}`.`{name}` on target {t} that lazyview does not manage `` | a table with that name exists; rename or drop it, or pick another view name |
| `` table `{}`.`{}` does not exist `` | create the table; the view is retried when it appears |
| `` unknown target `{t}` (configure LAZYVIEW_TARGETS / LAZYVIEW_TARGET_<NAME>_DSN) `` | configure `LAZYVIEW_TARGET_<NAME>_*`, or fix `_lazyview.targets` |
| `` view reads `{}`, which is materialized only on other instances; chained views need the upstream view on target `source` `` | add `source` to the upstream view's `targets` |
| `` view calls stored function `{f}`: the tables it reads are invisible to lazyview, so the view could not be kept correct `` | stored and loadable functions are not supported; inline the logic |
| a view is `full` but should be incremental | `detail` names the construct; see [views](views.md#what-makes-a-view-full). `SELECT name, detail FROM _lazyview_overview WHERE mode = 'full' AND state <> 'error'` lists them (a view in `error` keeps the mode of its plan) |
| a view is on the `viewplan` route (it is refreshed through the view plan, not by per-table keys) | `access` in `_lazyview_overview` names the occurrence (or cascade) and why; the plan log prints the same text at build time (`RUST_LOG=info`, the default) |
| a full-mode view lags | it is rebuilt at most once per `LAZYVIEW_FULL_REFRESH_MS`; lower it, or make the view incremental |
| `the rows the unresolved XA transactions keep are at their budget; this transaction's rows of the table are not kept, so every view that reads it takes one whole-view refresh at the commit (never a rebuild)` (one line per transaction and table) | no action: that is the XA byte bound working, and the binlog reader keeps running. The warning is verbatim but overbroad: a live view takes a whole-view refresh, while a building version can be marked for rebuild and rows dropped for tables no view read can also cause a rebuild. `lazyview_xa_rows_dropped_total` and `lazyview_xa_txn_shed_total` say how much it gave up; more memory (`LAZYVIEW_MEMORY_BUDGET_BYTES`, which the hold follows) is the lever ([XA transactions](views.md#xa-transactions), [metrics](#metrics)) |
| `the whole-view read this view owes does not fit the bytes the XA hold is bounded by, so it did not start: the view keeps its whole-view debt and asks again after the backoff; the rows it will read stay in the source meanwhile, and the saved position keeps waiting for them` | no action either: the view keeps its whole-view debt and asks again after the backoff the line names. If the line's `reason` is `whole_pool_permits`, the read pools are why the read is whole at all — raise `LAZYVIEW_MAX_SOURCE_CONCURRENCY` / `LAZYVIEW_MAX_TARGET_CONCURRENCY` so its units can be swept in chunks ([metrics](#metrics)) |
| `XA transaction prepared over {XA_PIN_MAX:?} ago is still unresolved; the saved position no longer waits for it (if it commits after a restart, every view is rebuilt)` | a two-phase coordinator that died between `XA PREPARE` and `XA COMMIT`. Nothing at the engine needs a hand — the memory is bounded and the views are repaired — but find the session that left it prepared: while the position waited, a restart re-reads the transaction, and once it stops waiting, a commit that lands after a restart rebuilds every view ([XA transactions](views.md#xa-transactions)) |
| the container is `unhealthy` with `LAZYVIEW_HEALTH_ADDR=off` | run it with `--no-healthcheck` |
| `/readyz` stays 503 on an otherwise fine instance | `curl 'localhost:8080/readyz?verbose'` names the failing check |

The RDS/Aurora warning above is quoted verbatim. Its “rebuilds all views” wording is not the default
recovery behavior: `LAZYVIEW_ON_MISSING_BINLOG` defaults to `fail`, which stops; a rebuild requires
the explicit `rebuild` setting or `LAZYVIEW_START_MODE=rebuild`. The warning's automatic-rebuild
claim is an open code wording issue.

## Upgrading

1. Pin the new version (`ghcr.io/kirmorozov/lazyview:X.Y.Z`) and restart the container, or roll
   the Deployment ([Kubernetes](kubernetes.md#rollouts-drains-and-standby)).
2. Run `lazyview setup` with the new version **once, before the new operations run starts**
   ([the two runs](#the-two-runs)). The new image may need a table or a column the old schema
   lacks, and the operations run no longer migrates: it checks its own tables and refuses to
   start (exit `2`) until the setup run has created or migrated them. The setup run only adds
   columns and is safe to run repeatedly — and, since #666, two of them at once: the `ADD` another
   setup run made first converges, so pods whose `setup` initContainers overlap all come up. On
   Kubernetes the `setup` initContainer does this by itself on every pod start, so
   `kubectl apply -k` stays a single copy-paste step
   ([Kubernetes](kubernetes.md#deploy)).
3. With `LAZYVIEW_START_MODE=resume` (the default) it continues from the saved position. Views
   whose definition and table layout are unchanged are reused; the rest are rebuilt online.
   Select/join views over several tables are rebuilt once when an upgrade adds hidden lineage
   columns to their layout (see [the materialized table](views.md#the-materialized-table)).
4. Views that are resumed keep their previous `_lazyview_state.mode` and `detail` (`detail` is
   NULL after the upgrade that introduced it) until they are next rebuilt.
   `lazyview setup` with another `LAZYVIEW_INSTANCE_ID` prints the current classification of
   every definition.
5. Before an upgrade you can preview which views plan differently: run `lazyview setup` of the new
   image with another `LAZYVIEW_INSTANCE_ID`. It prints each definition's access plan and, per
   (view, target), `access same`, `access changed (stored X, now Y)` or `access new (no state)`.
   A change is not an error — the new binary may plan better — but `access changed` lists the
   views whose routes or traced columns differ from what the running instance stored.
6. Since 0.2.0 the health and metrics endpoint binds `127.0.0.1:8080` by default (the published
   0.1.0 image listened on `0.0.0.0:8080`). A deployment that scrapes `/metrics` from another host must set
   `LAZYVIEW_HEALTH_ADDR=0.0.0.0:8080` explicitly — and once the endpoint is reachable beyond the
   host, set `LAZYVIEW_HEALTH_TOKEN` (or `LAZYVIEW_HEALTH_TOKEN_FILE`) so `/metrics` and `/stats`
   answer only to `Authorization: Bearer <token>`; the probes stay open. Details:
   [Health and logging](configuration.md#health-and-logging),
   [Secrets](configuration.md#secrets).
