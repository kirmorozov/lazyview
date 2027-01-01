# lazyview

[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/kirmorozov/lazyview)

Asynchronous incremental materialized views for MySQL, Percona Server and MariaDB: changes are read from the binlog and only the affected rows are updated; a view that cannot be maintained incrementally is refreshed in full instead. Views are plain tables on the MySQL family or PostgreSQL 17-19.

You store a `SELECT` in lazyview's metadata table and it becomes a maintained table.
Reads are plain table reads, so applications can query the view without a proxy or a second query engine.
lazyview is a small Rust service, installed as a static binary or a container.

## Quickstart

From a checkout, start the bundled MySQL 8.4 database and both lazyview runs
(setup, then the service):

```sh
docker compose -f docker-compose.example.yml up -d --build --wait
```

The [example file](docker-compose.example.yml) header shows how to define and read a first view.
For an existing database, see [Operations](docs/operations.md#running-with-docker);
for Kubernetes/Helm, see [Kubernetes](docs/kubernetes.md#deploy).

## Supported servers

- **Sources:** MySQL 8.0, 8.4, 9.7 and 26.10; Percona Server 8.4 and 9.7;
  MariaDB 10.6, 10.11, 11.4, 11.8, 12.3, 13.0 and 13.1.
- **Targets:** the same MySQL-family lines, plus PostgreSQL 17–19.
  MariaDB 13.2 RC is advisory only.
- **Details:** the [full server matrix](docs/server-setup.md#supported-servers), including RDS, Aurora, grants and target
  setup.

## Known limitations

[Open issues with the label "known limitation"](https://github.com/kirmorozov/lazyview/issues?q=is:issue%20is:open%20label:%22known%20limitation%22)

## Documentation

- [Server setup](docs/server-setup.md): source settings, the server matrix, accounts and grants, RDS/Aurora and PostgreSQL targets.
- [Configuration](docs/configuration.md): every environment variable, defaults, TLS and secrets.
- [Writing views](docs/views.md): definitions, incremental and full modes, joins, targets, metadata and a session example.
- [Operations](docs/operations.md): installation, Docker and Compose, health, metrics, logs, restarts and troubleshooting.
- [Performance](docs/performance.md): operation costs, measured scaling, memory bounds and how to measure them.
- [Upgrading](docs/upgrading.md): operator actions for each release.
- [Kubernetes](docs/kubernetes.md): the Helm chart, deployment, probes, rollouts and metrics.
- [Internals](docs/internals.md): units, de-duplication, diff writes, visibility and resume.
- [Comparison](docs/comparison.md): similar projects, fit and when not to use lazyview.
- [Development](docs/development.md): building, tests, coverage, images and CI.
- [Analyzer design](docs/design-analyzer.md): query tracing and planning design.
- [Supervisor design](docs/design-supervisor.md): concurrent refresh design and implementation status.
- [MySQL source](docs/sources/mysql.md): MySQL settings, grants and caveats.
- [Percona source](docs/sources/percona.md): Percona Server settings, grants and caveats.
- [MariaDB source](docs/sources/mariadb.md): MariaDB settings, grants and caveats.
- [RDS and Aurora](docs/sources/aws-rds-aurora.md): managed MySQL and MariaDB settings and caveats.
- [PostgreSQL target](docs/targets/postgresql.md): PostgreSQL target versions, grants, TLS and limitations.
- [Team roles](docs/TEAM.md): project roles and ownership.
- [Commit and landing guide](docs/COMMITTING.md): branches, pull requests and landing.

License: [MIT](LICENSE).
Security: [SECURITY.md](SECURITY.md).
