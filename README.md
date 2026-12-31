# lazyview

[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/kirmorozov/lazyview)

lazyview is materialized views for MySQL, Percona Server and MariaDB, with PostgreSQL 17–19 as a
target. You store a view definition (a `SELECT`) in a table, and lazyview keeps a real table
current from it. It is a small Rust service that reads the binlog as a replica, and the table it
maintains is an InnoDB table on the source or another MySQL-family server, or a plain table in a
PostgreSQL schema. Reading a view is a plain table read, and lazyview reads source tables with
non-locking `SELECT`s.

A real session (MySQL 8.4): one row into a metadata table turns a `SELECT` into a table that
keeps itself current.

```text
mysql> SELECT * FROM app.orders;
+----+----------+-------+
| id | customer | total |
+----+----------+-------+
|  1 | ann      | 10.00 |
|  2 | bob      |  5.00 |
|  3 | ann      |  7.00 |
+----+----------+-------+
mysql> INSERT INTO lazyview._lazyview (definition) VALUES
    ->  ('CREATE VIEW customer_totals AS
    ->     SELECT customer, SUM(total) AS total, COUNT(*) AS n FROM app.orders GROUP BY customer');
mysql> SELECT * FROM lazyview.customer_totals;        -- lazyview built this table
+----------+-------+---+
| customer | total | n |
+----------+-------+---+
| ann      | 17.00 | 2 |
| bob      |  5.00 | 1 |
+----------+-------+---+
mysql> UPDATE app.orders SET total = 12 WHERE id = 1;  -- one row of the source changes
mysql> SELECT * FROM lazyview.customer_totals;          -- the view followed it, unprompted
+----------+-------+---+
| customer | total | n |
+----------+-------+---+
| ann      | 19.00 | 2 |
| bob      |  5.00 | 1 |
+----------+-------+---+
```

* **For whom:** you run MySQL-family as your system of record and want aggregates, roll-ups and
  pre-joined reads served from plain tables — without a second database to feed.
* **What it is not:** not a caching proxy (you query the view tables explicitly), not
  transaction-consistent (a view lags by the batch window plus the refresh) — [when not to use
  lazyview](docs/comparison.md#when-not-to-use-lazyview) lists that and more.
* **State of the project:** [version 0.2.0](https://github.com/kirmorozov/lazyview/releases/tag/v0.2.0)
  is published (2026-12-27). Test it beside your existing queries first: lazyview only ever reads
  your source tables.

## Quickstart

lazyview runs in two runs, and each one needs only the rights of its own run:

| run | command | what it does |
|---|---|---|
| setup and migration | `lazyview setup` | creates and migrates lazyview's own tables (`_lazyview`, `_lazyview_state`, `_lazyview_status`, `_lazyview_fence`) and logs a plan for every enabled definition; exits `0` when everything is ready. Run it once at install and once per upgrade (the simple setup below uses one account for both runs) |
| operations | `lazyview` (or `lazyview run`) | the service: streams the binlog and maintains the views. It does not create or alter the definitions, state or status tables — a missing required table or column stops it at startup (exit `2`) with the setup run named as the fix. The commit-fence probe may create `_lazyview_fence` when commits are ordered and it is absent (including when healing a dropped fence), and layout checks use temporary `_lv_probe_*` views |

**1. Prepare the database** (once, as an admin). lazyview keeps its own tables, and the tables it
builds for your views, in a schema of its own (`lazyview`); `app` holds your tables, which lazyview
only reads.

```sql
CREATE DATABASE IF NOT EXISTS lazyview;
CREATE USER 'lazyview'@'%' IDENTIFIED BY 'change-me';
-- lazyview's own schema: its tables, the view tables it builds there, its probe views:
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, CREATE VIEW, SHOW VIEW
  ON lazyview.* TO 'lazyview'@'%';
-- your schema: the sources the views read (lazyview never writes here):
GRANT SELECT ON app.* TO 'lazyview'@'%';
-- the binlog stream (global on MySQL / MariaDB, never per schema):
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'lazyview'@'%';
```

This is the simple setup: one account plays both runs, and it creates and drops tables only in
lazyview's own schema. [Server setup](docs/server-setup.md#advanced-setup-recommended-for-production)
is the production layout: three accounts — **setup**, **control** (it alone writes the definitions)
and **consumption** (the service). The binlog must be on, in ROW format with full row images;
`log_bin_compress` must be `OFF` on MariaDB, and `binlog_row_value_options` must not request
`PARTIAL_JSON` on MySQL or Percona. See [server setup](docs/server-setup.md) for the required
settings and the MariaDB, RDS and Aurora configuration.

**2. The setup run** (once at install, once per upgrade — the static Linux binary (x86_64, aarch64); on macOS or Windows use Docker — or the image as a one-shot):

```sh
export LAZYVIEW_DSN=mysql://lazyview:change-me@db.example.com:3306/lazyview
lazyview setup        # creates and migrates the tables, validates the definitions, exits 0
docker run --rm -e LAZYVIEW_DSN="$LAZYVIEW_DSN" ghcr.io/kirmorozov/lazyview:0.2.0 setup   # the image
```

**3. The service** (database on the Docker host, health port: see [operations](docs/operations.md#running-with-docker)).

```sh
docker run -d --name lazyview --restart unless-stopped \
  -e LAZYVIEW_HOST=db.example.com \
  -e LAZYVIEW_USER=lazyview \
  -e LAZYVIEW_PASSWORD='change-me' \
  -e LAZYVIEW_DATABASE=lazyview \
  ghcr.io/kirmorozov/lazyview:0.2.0
```

On Kubernetes the two runs are one copy-paste step: the [Helm chart](deploy/helm/lazyview) runs
`lazyview setup` in a `setup` initContainer before the service container, on every pod start —
also the upgrade step ([Kubernetes](docs/kubernetes.md#deploy)).

```sh
# Create the Secret first; the setup initContainer runs step 2.
helm install lazyview deploy/helm/lazyview -n lazyview --set image.tag=0.2.0
```

**Try both runs at once** with a bundled MySQL 8.4: `docker compose -f docker-compose.example.yml
up -d --build --wait` from a checkout (its `lazyview-setup` one-shot is the setup run);
`export LAZYVIEW_IMAGE=ghcr.io/kirmorozov/lazyview:0.2.0` first runs the published build instead
(tags and Kubernetes: [operations](docs/operations.md#running-with-docker),
[docs/kubernetes.md](docs/kubernetes.md)).

**4. Define a view** (any client, once the setup run has created `_lazyview`). Each row is one
view, here a `CREATE VIEW` statement; an unqualified name means lazyview's own schema, so sources
from your schema are qualified (`app.orders`).

```sql
CREATE TABLE app.orders (id INT PRIMARY KEY, customer VARCHAR(50), total DECIMAL(10,2));
INSERT INTO app.orders VALUES (1, 'ann', 10), (2, 'bob', 5), (3, 'ann', 7);

INSERT INTO lazyview._lazyview (definition) VALUES
 ('CREATE VIEW customer_totals AS
   SELECT customer, SUM(total) AS total, COUNT(*) AS n FROM app.orders GROUP BY customer');

SELECT * FROM lazyview._lazyview_overview;   -- what each view is doing
SELECT * FROM lazyview.customer_totals;      -- a plain table, once built
```

`_lazyview_overview` shows each view's `state` (`building`/`ready`/`waiting`/`error`, or `NULL` before
the first pickup — `last_error` says why), `mode` (`incremental`/`full`/`unknown`) and `detail`
([writing views](docs/views.md#incremental-or-full));
when every view has a table the log says `ready: N view(s) live` (`docker logs -f lazyview`).
Change a definition and the old table stays readable until the new one is ready; delete the row
and the table is dropped ([changes while running](docs/views.md#changes-while-running)).

## How it works

* The binlog says which rows changed; lazyview re-reads only the affected units (rows or groups)
  with plain, non-locking `SELECT`s and writes only what differs.
* Incremental by default: select/join views (also with `DISTINCT`, subqueries, non-recursive CTEs
  and derived tables), `GROUP BY`, aggregates, window functions and top-N (`ORDER BY … LIMIT`) are
  all maintained from the binlog. A view is `full` where lazyview cannot trace a source change to
  the rows it affects, or does not support that construct yet (`NOW()` and other non-deterministic
  functions, set operations such as `UNION`/`INTERSECT`/`EXCEPT`, a few more, see
  [what makes a view full](docs/views.md#what-makes-a-view-full)). A full view is rebuilt into a
  shadow table and swapped in, so changes reach it within about `LAZYVIEW_FULL_REFRESH_MS` (10 min)
  plus one build.
* Changed definitions and `ALTER`, `TRUNCATE` or `RENAME` of a source table are handled online: a
  new table is built next to the live one and swapped in online (an atomic `RENAME TABLE` on
  MySQL-family targets, a transactional rename on PostgreSQL targets).
* After a crash or restart, lazyview resumes from the binlog position saved in `_lazyview_status`;
  a view kept in full mode is instead built from a whole read at startup (details:
  [internals](docs/internals.md)).

**Speed** (measured, not a budget; nightly run
[49808858785](https://github.com/kirmorozov/lazyview/actions/runs/49808858785) of 2026-12-16 on a
shared GitHub runner, MySQL 9.7 source leg): a view over one table 13,252 events/s and 48,895
rows/s, a join of three tables 12,111 and 23,451, a view chained on another view and kept current
through cascading foreign-key deletes 13,696 and 42,434 — `events/s` is binlog events the engine
applied per second, `rows/s` the materialized rows it wrote over the same window (medians of three
rounds, spreads ≤ 13 %). Shapes, table, method: [performance](docs/performance.md).

## Configuration

All settings are environment variables; every one of them, with defaults and TLS, is in
[docs/configuration.md](docs/configuration.md) (also keeping a password out of the environment:
`LAZYVIEW_PASSWORD_FILE`, [Secrets](docs/configuration.md#secrets)). A first run sets:

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_HOST`, `LAZYVIEW_PORT` | —, `3306` | source server, the one whose binlog is read |
| `LAZYVIEW_USER`, `LAZYVIEW_PASSWORD` | `root`, — | credentials, used verbatim (no URL encoding); every password also has a `…_FILE` form |
| `LAZYVIEW_DATABASE` | required with `LAZYVIEW_HOST` | schema holding `_lazyview` and the views |
| `LAZYVIEW_DSN` | — | instead of the five above: `mysql://user:pass@host:3306/app` |
| `LAZYVIEW_HEALTH_ADDR` | `127.0.0.1:8080` | `/livez`, `/readyz`, `/startupz`, `/metrics`, `/stats`; `off` disables. Loopback inside a container is not the host: one that has to be scraped from outside sets `0.0.0.0:8080` |

**Upgrading from 0.1.0 to 0.2.0:** the endpoint moves from `0.0.0.0:8080` to loopback, so a
container scraped from outside must set `LAZYVIEW_HEALTH_ADDR=0.0.0.0:8080` to keep serving the
endpoints (`deploy/k8s/base/config.env` and the Helm chart's `config` already do; the image itself
sets nothing, so a bare `docker run` needs the line); per-release changes:
[upgrading](docs/upgrading.md), endpoints: [operations](docs/operations.md#health-endpoints).

## Supported servers

The **source** — the server whose binlog lazyview reads — is MySQL, Percona Server or MariaDB. A
view's table lives on the source, on other servers of those families or in PostgreSQL, and one
view can be materialized on several targets at once
([targets](docs/views.md#targets-one-source-many-servers)):

| role | families and versions in the blocking CI matrix |
|---|---|
| source | MySQL 8.0, 8.4, 9.7, 26.10; Percona Server 8.4, 9.7; MariaDB 10.6, 10.11, 11.4, 11.8, 12.3, 13.0 and 13.1 |
| target | the same MySQL-family lines as targets, plus PostgreSQL 17–19 |

MariaDB 13.2 RC is also tested, but only as an advisory pre-release, not as a supported line. Every
major line a vendor supports is in the list plus the latest GA; the lines kept past community EOL,
the advisory pre-releases and the RDS/Aurora coverage are in
[Server setup](docs/server-setup.md#supported-servers). PostgreSQL is a target only in the published
build: a `postgres://` source DSN is refused at startup; PostgreSQL as a *source* is in development
([issue #57](https://github.com/kirmorozov/lazyview/issues/57)). For views whose tables live in
PostgreSQL, the target's user and grants:
[Server setup](docs/server-setup.md#postgresql-as-a-target).

## Known limitations

Known limitations are tracked as GitHub issues with the label "known limitation":
https://github.com/kirmorozov/lazyview/issues?q=is:issue%20is:open%20label:%22known%20limitation%22

## Documentation

* Test coverage: 81.7 % of production lines combined (48,763/59,688; integration + unit), nightly
  coverage run [52096229292](https://github.com/kirmorozov/lazyview/actions/runs/52096229292) of
  2026-12-27 on main `5a4dd56`, re-measured nightly; how it is measured:
  [docs/development.md#coverage](docs/development.md#coverage).
* [Server setup](docs/server-setup.md): binlog settings per server, RDS and Aurora, user and grants, the PostgreSQL target.
* [Configuration](docs/configuration.md): every environment variable, TLS.
* [Writing views](docs/views.md): definitions, incremental and full mode, joins, targets, metadata.
* [Operations](docs/operations.md): Docker, health, metrics, logs, restarts, troubleshooting.
* [Performance](docs/performance.md): what each operation costs, the measured scaling, which memory is bounded by which setting, how to measure a rate yourself.
* [Upgrading](docs/upgrading.md): what each release changes for an operator, and what to do about it.
* [Kubernetes](docs/kubernetes.md): the Helm chart, probes, rollouts.
* [Internals](docs/internals.md): units, de-duplication, diff writes, resume.
* [Comparison](docs/comparison.md): similar projects and when not to use lazyview.
* [Development](docs/development.md): building, tests, the container image, CI.

License: [MIT](LICENSE). Security: [SECURITY.md](SECURITY.md).
