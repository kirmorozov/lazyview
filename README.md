# lazyview

[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/kirmorozov/lazyview)

Materialized views for MySQL, Percona Server and MariaDB, with PostgreSQL 17–19 as a target. You
store a view definition (a `SELECT`) in a table. lazyview, a small Rust service that reads the
binlog as a replica, materializes it as a real table — an InnoDB table on the source server or on
another MySQL-family one, a plain table in a PostgreSQL target's schema — and keeps it up to date
incrementally. Reading a view is a plain table read, and the source tables are never locked.

## Quickstart

lazyview runs in two runs, and each one needs only the rights of its own run:

| run | command | what it does |
|---|---|---|
| setup and migration | `lazyview setup` | creates and migrates lazyview's own tables (`_lazyview`, `_lazyview_state`, `_lazyview_status`, `_lazyview_fence`) and logs a plan for every enabled definition; exits `0` when everything is ready. Run it once at install and once per upgrade (the simple setup below uses one account for both runs) |
| operations | `lazyview` (or `lazyview run`) | the service: streams the binlog and maintains the views. It never creates or alters lazyview's own tables — a missing table or column stops it at startup (exit `2`) with the setup run named as the fix |

**1. Prepare the database** (once, as an admin). lazyview keeps its own tables, and the tables it
builds for your views, in a schema of its own (`lazyview` below). `app` is the schema that holds
your tables: lazyview only reads it.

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

This is the simple setup: one account plays both runs, and it can create and drop tables only in
lazyview's own schema. [Server setup](docs/server-setup.md#advanced-setup-recommended-for-production)
is the production layout: three accounts — **setup**, **control** (it alone writes the definitions)
and **consumption** (the service) — with one `GRANT` script per account.

The binlog must be on, in ROW format with full row images. MySQL and Percona 8.x do that by
default. MariaDB, RDS and Aurora need some configuration, see [server setup](docs/server-setup.md).

**2. The setup run** (once at install, once per upgrade — the binary, or the same image as a
one-shot):

```sh
export LAZYVIEW_DSN=mysql://lazyview:change-me@db.example.com:3306/lazyview
lazyview setup        # creates and migrates the tables, validates the definitions, exits 0
docker run --rm -e LAZYVIEW_DSN="$LAZYVIEW_DSN" ghcr.io/kirmorozov/lazyview:0.1.0 setup   # the image
```

**3. The service** (database on the Docker host, health port: see [operations](docs/operations.md#running-with-docker)).

```sh
docker run -d --name lazyview --restart unless-stopped \
  -e LAZYVIEW_HOST=db.example.com \
  -e LAZYVIEW_USER=lazyview \
  -e LAZYVIEW_PASSWORD='change-me' \
  -e LAZYVIEW_DATABASE=lazyview \
  ghcr.io/kirmorozov/lazyview:0.1.0
```

On Kubernetes the two runs are still one copy-paste step: the
[Helm chart](deploy/helm/lazyview) runs `lazyview setup` in a `setup` initContainer
(`setup.enabled`) before the service container, on every pod start — that is also the upgrade step
([Kubernetes](docs/kubernetes.md#deploy)).

```sh
helm install lazyview deploy/helm/lazyview -n lazyview   # create the Secret first;
                                                         # the setup initContainer runs step 2 first
```

Releases are tagged `X.Y.Z`, `X.Y` and `latest`; `edge` is built from every push to `main` and may
be unstable — for trying what is coming, not for production. To try both runs at once with a
bundled MySQL 8.4, run `docker compose -f docker-compose.example.yml up -d --build --wait` from a
checkout (its `lazyview-setup` one-shot is the setup run, and the service starts once it exits `0`),
or set `LAZYVIEW_IMAGE=ghcr.io/kirmorozov/lazyview:0.1.0` to use the published image (see the header
of [docker-compose.example.yml](docker-compose.example.yml)). Kubernetes:
[docs/kubernetes.md](docs/kubernetes.md).

**4. Define a view** (any client, once the setup run has created `_lazyview`). Each row is one view, here
a `CREATE VIEW` statement (or `name` plus a plain `SELECT`). An unqualified table name means
lazyview's own schema, so the sources it reads from your schema are qualified (`app.orders`).

```sql
CREATE TABLE app.orders (id INT PRIMARY KEY, customer VARCHAR(50), total DECIMAL(10,2));
INSERT INTO app.orders VALUES (1, 'ann', 10), (2, 'bob', 5), (3, 'ann', 7);

INSERT INTO lazyview._lazyview (definition) VALUES
 ('CREATE VIEW customer_totals AS
   SELECT customer, SUM(total) AS total, COUNT(*) AS n FROM app.orders GROUP BY customer');

SELECT * FROM lazyview._lazyview_overview;   -- what each view is doing
SELECT * FROM lazyview.customer_totals;      -- a plain table, once built
```

`state` is `building`, `ready` or `error` (see `last_error`). `mode` is `incremental` or `full`,
and `detail` says how (`spj`, `grouped`, `global`) or why (for example `non-deterministic function
NOW`). The mode is known as soon as the definition is parsed, before the table is built. A view in
`error` keeps the mode of its plan; it shows `unknown` only when the definition could not be planned. Once every view has a table, the log says `ready: N view(s) live`
(`docker logs -f lazyview`).

Later, change the view (the old version stays readable until the new one is ready) or remove it
(drops the table):

```sql
UPDATE lazyview._lazyview SET definition = 'SELECT customer, COUNT(*) AS n FROM app.orders GROUP BY customer'
 WHERE name = 'customer_totals';
DELETE FROM lazyview._lazyview WHERE name = 'customer_totals';
```

Platforms:

* Linux: the static binary (x86_64, aarch64) or the Docker image (linux/amd64, linux/arm64).
* macOS: use Docker; the image runs natively on Apple Silicon as linux/arm64.
* Windows: use WSL 2 and follow the Linux steps, or Docker.

## How it works

* The binlog says which rows changed; lazyview re-reads only the affected units (rows or groups)
  with plain, non-locking `SELECT`s and writes only what differs.
* Incremental by default: select/join views (also with `DISTINCT`, subqueries, CTEs and derived
  tables), `GROUP BY`, aggregates, window functions and top-N (`ORDER BY … LIMIT`) are all
  maintained from the binlog. A view is `full` only where a source change cannot be traced to the
  rows it affects (`NOW()` and other non-deterministic functions, `UNION`, a few more, see
  [what makes a view full](docs/views.md#what-makes-a-view-full)). A full view is rebuilt into a
  shadow table and swapped in, so changes reach it within about `LAZYVIEW_FULL_REFRESH_MS` (60 s)
  plus one build.
* Changed definitions and `ALTER`, `TRUNCATE` or `RENAME` of a source table are handled online: a
  new table is built next to the live one and swapped in with an atomic `RENAME TABLE`.
* After a crash or restart, lazyview resumes from the binlog position saved in `_lazyview_status`.

Details: [internals](docs/internals.md).

## Configuration

All settings are environment variables. The most used ones are listed here. See
[docs/configuration.md](docs/configuration.md) for all of them and for TLS.

| variable | default | meaning |
|---|---|---|
| `LAZYVIEW_HOST`, `LAZYVIEW_PORT` | —, `3306` | source server, the one whose binlog is read |
| `LAZYVIEW_USER`, `LAZYVIEW_PASSWORD` | `root`, — | credentials, used verbatim (no URL encoding); every password also has a `…_FILE` form |
| `LAZYVIEW_DATABASE` | required with `LAZYVIEW_HOST` | schema holding `_lazyview` and the views |
| `LAZYVIEW_DSN` | — | instead of the five above: `mysql://user:pass@host:3306/app` |
| `LAZYVIEW_TLS`, `LAZYVIEW_TLS_CA` | `disabled`, — | `required`, `verify-ca` or `verify-full`; CA bundle for private or managed CAs |
| `LAZYVIEW_START_MODE` | `resume` | `resume`, `rebuild` (rebuild everything, then stream) or `once` (rebuild every view, exit non-zero if any fails) |
| `LAZYVIEW_FULL_REFRESH_MS` | `60000` | full-mode views are rebuilt at most once per interval |
| `LAZYVIEW_HEALTH_ADDR` | `127.0.0.1:8080` | `/livez`, `/readyz`, `/startupz`, `/metrics`, `/stats`; `off` disables |
| `LAZYVIEW_HEALTH_TOKEN` | — | with `…_TOKEN_FILE` as alternatives: `/metrics` and `/stats` then need `Authorization: Bearer <token>`; the probes stay open |
| `RUST_LOG`, `LAZYVIEW_LOG_FORMAT` | `info`, `text` | log level; `json` for log shippers |
| `OTEL_CONFIG_FILE` | — (off) | opt-in OpenTelemetry traces: the path of the standard declarative-config file is the switch *and* the whole config (resource, sampler, exporter); unset is off and costs nothing. See [OpenTelemetry](docs/configuration.md#opentelemetry) |

**Secrets.** A password (source, target or the health token) is read from one of two variables and
never needs to be an environment value: `LAZYVIEW_PASSWORD` holds the value or a reference,
`LAZYVIEW_PASSWORD_FILE` names a file to read (Kubernetes secrets, Vault agent, `docker --secret`).
A reference is `file:///abs/path`, or `aws-secret://<secret-id>[#<json-field>]` in a build made with
`--features aws-secrets` (the default credential chain decides what it can read). Other targets take
the same two variables, `LAZYVIEW_TARGET_<NAME>_PASSWORD[_FILE]`, and a DSN carries a reference in
its password field, percent-encoded like any other character there:
`mysql://lv:file%3A%2F%2F%2Frun%2Fsecrets%2Fpw@db:3306/app`. Setting both variables, an unreadable
file or an unknown scheme stops startup with the variable named; a resolved value is never logged.

**Health endpoint.** It binds to loopback by default, because it describes the workload
(`/metrics`, `/stats`). **Upgrading from any earlier release: containers must now set
`LAZYVIEW_HEALTH_ADDR=0.0.0.0:8080` explicitly** to keep serving it to the host or the pod network
(the published image and the chart already do). A connection to any server without TLS logs one
warning naming the variable that turns it on (`LAZYVIEW_TLS`, or the target's own `…_TLS`).

## Supported servers

The **source** — the server whose binlog lazyview reads — is MySQL, Percona Server or MariaDB. A
view's table lives on the source, on other servers of those families, or in PostgreSQL, and one
view can be materialized on several targets at once
([targets](docs/views.md#targets-one-source-many-servers)):

| role | families and versions, each tested on every change |
|---|---|
| source | MySQL 8.0, 8.4, 9.7, 26.10; Percona Server 8.4, 9.7; MariaDB 10.6, 10.11, 11.4, 11.8, 12.3, 13.0 and 13.1 |
| target | the same families and versions, plus PostgreSQL 17–19 |

Every major line a vendor supports is in the source list (the oldest included) plus the latest GA;
MySQL 8.0 and MariaDB 10.6 are community-EOL and kept because AWS still runs them. The MySQL-family
lines are tested on Amazon RDS and Aurora MySQL as well. The published pre-release (MariaDB 13.2
RC) is tested as advisory: tested, not supported. PostgreSQL is a target only: the source stays
MySQL, Percona Server or MariaDB, and a `postgres://` source DSN is refused at startup.
PostgreSQL as a *source* is in development
([issue #57](https://github.com/kirmorozov/lazyview/issues/57)): the catalog read, the
failover-ready slots, the walsender transport (items and cursor) and the SQL of the first build
have landed and are proven against live servers, and a pgoutput tuple now decodes to the same
pair of row images a binlog row event becomes: from the point where a relation's oid names a table
the two families share one streaming machinery, so a PostgreSQL change feeds a view through the
same code a MySQL change does. A `postgres://` source DSN is still refused at startup, so none of this runs
for an operator yet — the stream, a view's first build over a PostgreSQL source, and a whole-view
rebuild of one all stand behind that refusal, which lasts until #57 lands the rest. Details
and dates: [Server setup](docs/server-setup.md#supported-servers); for
a view whose tables live in PostgreSQL, the target's user and grants:
[Server setup](docs/server-setup.md#postgresql-as-a-target).

## Known limitations

Known limitations are tracked as GitHub issues with the label "known limitation":
https://github.com/kirmorozov/lazyview/issues?q=is:issue%20is:open%20label:%22known%20limitation%22

## Documentation

* Test coverage: 90.6 % of production lines (2026-11-05, commit 21c950a), re-measured nightly by
  the advisory `.github/workflows/coverage.yml` — its `coverage-report` artifact carries the three
  numbers of each run: integration-only, unit-only, combined (how it is measured:
  docs/development.md "Coverage").
* [Server setup](docs/server-setup.md): binlog settings per server, RDS and Aurora, user and grants,
  the PostgreSQL target.
* [Configuration](docs/configuration.md): every environment variable, TLS.
* [Writing views](docs/views.md): definitions, incremental and full mode, joins, targets, metadata.
* [Operations](docs/operations.md): Docker, health, metrics, logs, restarts, troubleshooting.
* [Performance](docs/performance.md): what each operation costs, the measured scaling, which
  memory is bounded by which setting, and how to measure a rate on your own workload.
* [Upgrading](docs/upgrading.md): what each release changes for an operator, and what to do about it.
* [Kubernetes](docs/kubernetes.md): the Helm chart, probes, rollouts.
* [Internals](docs/internals.md): units, de-duplication, diff writes, resume.
* [Comparison](docs/comparison.md): similar projects and when not to use lazyview.
* [Development](docs/development.md): building, tests, the container image, CI.

License: [MIT](LICENSE).
