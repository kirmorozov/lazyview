# Server setup

lazyview reads a MySQL-family source's binlog as a replica. It needs row-based binary logging and
an account with replication privileges. Startup checks report every unmet setting; the flavor
pages give the exact configuration, grants, session pitfalls and known limitations.

## Common source requirements

* Every source needs `log_bin=ON`, `binlog_format=ROW` and `binlog_row_image=FULL`.
* MySQL, Percona and Aurora MySQL need `binlog_row_value_options` empty (not `PARTIAL_JSON`).
* MariaDB needs `log_bin_compress=OFF`; on 12.3+ leave `binlog_storage_engine` unset.
* The service account needs `REPLICATION SLAVE` and `REPLICATION CLIENT` (MariaDB's `BINLOG MONITOR` alias), plus the schema grants on its flavor page.
* Binlog filters must include lazyview's metadata schema, the source schema and a separate definitions schema when used.
* Keep binlogs longer than the longest outage you want to survive; use GTIDs where available or the documented visibility fence.
* Writers must not disable `sql_log_bin` or change session `binlog_format` / `binlog_row_image`.
* The startup check does not cover later session changes; use the flavor page's SQL checks and monitoring.

Choose a page: [MySQL](sources/mysql.md), [Percona Server](sources/percona.md),
[MariaDB](sources/mariadb.md), [Amazon RDS and Aurora](sources/aws-rds-aurora.md), or
[PostgreSQL as a target](targets/postgresql.md). PostgreSQL is a target only in the published build:
a `postgres://` source DSN is refused at startup; PostgreSQL as a *source* is **in development**
([issue #57](https://github.com/kirmorozov/lazyview/issues/57)), not a user-facing source on main;
there is no PostgreSQL source page.

## Supported servers

The **source** — the server whose binlog lazyview reads — is MySQL, Percona Server or MariaDB. A view's
table lives on the source, on other servers of those families or in PostgreSQL, and one view can be
materialized on several targets at once ([targets](views.md#targets-one-source-many-servers)).

The blocking source matrix and the advisory pre-release are pinned in
`docker-compose.test.yml` and `.github/workflows/ci.yml`; the build column is the exact CI pin,
not necessarily the vendor's newest patch. Each row links to its operator page. PostgreSQL rows
are targets only.

| Product | Line | Tested build | Tier | GA / community support ends | Amazon RDS / Aurora | Page |
|---|---|---|---|---|---|---|
| MySQL | 8.0 | 8.0.46 | blocking, AWS-only | GA 2018-04-19; community EOL 2026-04-30 | RDS Extended to 2029-07-31; Aurora MySQL 3 standard to 2028-04-30, Extended to 2029-07-31 | [MySQL](sources/mysql.md) |
| MySQL | 8.4 LTS | 8.4.13 | blocking, LTS | GA 2024-04-30; community EOL 2029-04-30 | RDS standard to 2029-07-31, Extended to 2032-07-31; Aurora MySQL 8.4 standard to 2032-04 | [MySQL](sources/mysql.md) |
| MySQL | 9.7 LTS | 9.7.4 | blocking, LTS | GA 2026-04-21; community EOL 2031-04-30 | RDS standard to 2031-07-31, Extended to 2034-07-31 | [MySQL](sources/mysql.md) |
| MySQL | 26.10 Innovation | 26.10.0 | blocking, latest GA in CI | GA 2026-10-20; next Innovation ends this line | RDS Database Preview only; Aurora not offered | [MySQL](sources/mysql.md) |
| Percona Server | 8.4 LTS | 8.4.11-12 | blocking, LTS | GA 2024-08-28; follows upstream 8.4 EOL | not offered | [Percona](sources/percona.md) |
| Percona Server | 9.7 LTS | 9.7.2-3 | blocking, LTS (latest GA line) | 2026 release line; follows upstream 9.7 EOL | not offered | [Percona](sources/percona.md) |
| MariaDB | 10.6 | 10.6.28 | blocking, AWS-only | GA 2021-07-06; community EOL 2026-07-06 | RDS standard to 2026-12-31 | [MariaDB](sources/mariadb.md) |
| MariaDB | 10.11 LTS | 10.11.20 | blocking, LTS | GA 2023-02-16; community EOL 2028-02-16 | RDS to 2028-02 | [MariaDB](sources/mariadb.md) |
| MariaDB | 11.4 LTS | 11.4.14 | blocking, LTS | GA 2024-05-29; community EOL 2029-05-29 | RDS to 2029-05 | [MariaDB](sources/mariadb.md) |
| MariaDB | 11.8 LTS | 11.8.10 | blocking, LTS | GA 2025-06-04; community EOL 2028-06-04 | RDS to 2028-06 | [MariaDB](sources/mariadb.md) |
| MariaDB | 12.3 LTS | 12.3.4 | blocking, LTS | GA 2026-05-28; community EOL 2029-06-12 | RDS to 2029-06 | [MariaDB](sources/mariadb.md) |
| MariaDB | 13.0 rolling | 13.0.2 | blocking, rolling | GA 2026-09-15; community support ended 2026-11-23 | not offered | [MariaDB](sources/mariadb.md) |
| MariaDB | 13.1 rolling | 13.1.2 | blocking, latest GA rolling | GA 2026-11-23; community EOL Q1 2027 | not offered | [MariaDB](sources/mariadb.md) |
| MariaDB | 13.2 | 13.2.1 RC | advisory, pre-release | RC 2026-11-23; unsupported | not offered | [MariaDB](sources/mariadb.md) |
| PostgreSQL (target) | 17 | 17.12 | blocking target | target floor | not a source | [PostgreSQL target](targets/postgresql.md) |
| PostgreSQL (target) | 18 | 18.7 | blocking target | supported target line | not a source | [PostgreSQL target](targets/postgresql.md) |
| PostgreSQL (target) | 19 | 19.0 | blocking target, latest GA | released 2026-11-19 | not a source | [PostgreSQL target](targets/postgresql.md) |

Every major line a vendor supports is in the list plus the latest GA; the lines kept past community
EOL, the advisory pre-releases and the RDS/Aurora coverage are detailed in the flavor pages above.
The source matrix has 13 blocking servers plus one advisory pre-release. Percona has no Innovation
or pre-release line; its latest GA line is 9.7 LTS. AWS-only lines remain because RDS / Aurora still
run them. The separate PostgreSQL-target rotation marks mysql2610, mariadb130 and the 13.2
pre-release as advisory legs; the general source-matrix tiers above are unchanged. When AWS retires
an AWS-only line, its matrix entry and compose service are removed; Percona 8.0 remains only an
opt-in tarball pin. Vendor lifecycle sources: [MySQL EOL notices](https://www.mysql.com/support/eol-notice.html),
[RDS MySQL](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/MySQL.Concepts.VersionMgmt.html),
[Aurora MySQL](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraMySQLReleaseNotes/AuroraMySQL.release-calendars.html),
[Percona lifecycle](https://www.percona.com/release-lifecycle-overview/#mysql),
[MariaDB maintenance](https://mariadb.org/about/#maintenance-policy) and
[RDS MariaDB](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/MariaDB.Concepts.VersionMgmt.html).

## Verify

As the lazyview user, on the source, run the flavor page's SQL check block. The common checks are:

```sql
SHOW VARIABLES WHERE Variable_name IN
  ('log_bin', 'binlog_format', 'binlog_row_image', 'binlog_row_value_options',
   'log_bin_compress', 'binlog_order_commits', 'gtid_mode');
SHOW GRANTS;
SHOW BINARY LOGS;  -- works only with REPLICATION CLIENT / BINLOG MONITOR
```

Expect `log_bin ON`, `binlog_format ROW`, `binlog_row_image FULL`, an empty
`binlog_row_value_options` on MySQL / Percona, `log_bin_compress OFF` on MariaDB, and
`binlog_order_commits ON` when the MySQL commit-order fence is used. Use the flavor page's status
statement: `SHOW MASTER STATUS` on older MySQL / MariaDB, `SHOW BINARY LOG STATUS` where supported.

After lazyview has started, its replication connection shows up in the process list:

```sql
SELECT id, user, host, time FROM information_schema.PROCESSLIST
 WHERE command LIKE 'Binlog Dump%';
```

## Target and control accounts

The exact simple and advanced source-account scripts are repeated on every source page. A MySQL-family
target needs DDL and DML rights on its target schema and no replication privileges:

```sql
CREATE USER 'lazyview_target'@'%' IDENTIFIED BY 'change-me';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, CREATE VIEW, SHOW VIEW
  ON app.* TO 'lazyview_target'@'%';            -- the target's schema
```

For a PostgreSQL target, use [the target page](targets/postgresql.md); its role and schema grants
are different.

## Requirements

The common requirements are above; exact per-flavor blocks are in [MySQL](sources/mysql.md#required-server-settings),
[Percona](sources/percona.md#required-server-settings), [MariaDB](sources/mariadb.md#required-server-settings),
and [RDS / Aurora](sources/aws-rds-aurora.md#required-server-settings).

## User and grants

The simple and advanced/production scripts now live on each source page: [MySQL](sources/mysql.md#user-and-grants),
[Percona](sources/percona.md#user-and-grants), [MariaDB](sources/mariadb.md#user-and-grants),
and [RDS / Aurora](sources/aws-rds-aurora.md#user-and-grants).

## Advanced setup (recommended for production)

The production layout is three accounts — **setup**, **control** (it alone writes the definitions) and
**consumption** (the service). The exact layout is on each source page under
[User and grants](#user-and-grants); start with [MySQL](sources/mysql.md#advanced-setup-recommended-for-production)
or the page for your flavor.

## Definitions in a schema of their own

`LAZYVIEW_DEFINITIONS_DATABASE` is documented with the complete grants on each source page, for
example [MySQL](sources/mysql.md#definitions-in-a-schema-of-their-own) and
[MariaDB](sources/mariadb.md#definitions-in-a-schema-of-their-own).

## Caveats per line

Flavor-specific caveats are on [MySQL](sources/mysql.md#caveats-per-line),
[Percona](sources/percona.md#caveats-per-line), [MariaDB](sources/mariadb.md#caveats-per-line),
and [RDS / Aurora](sources/aws-rds-aurora.md#caveats-per-line).

## A session that writes short row images

The short-image behavior and recovery are on each source page's
[per-session pitfalls](sources/mysql.md#a-session-that-writes-short-row-images); see also
[Percona](sources/percona.md#a-session-that-writes-short-row-images),
[MariaDB](sources/mariadb.md#a-session-that-writes-short-row-images), and
[RDS / Aurora](sources/aws-rds-aurora.md#a-session-that-writes-short-row-images).

## A session that sets its own binlog_format

Statement-format DML is ignored and views can stay stale until rebuilt; the flavor pages explain
the check and remedy: [MySQL](sources/mysql.md#a-session-that-sets-its-own-binlog_format),
[Percona](sources/percona.md#a-session-that-sets-its-own-binlog_format),
[MariaDB](sources/mariadb.md#a-session-that-sets-its-own-binlog_format), and
[RDS / Aurora](sources/aws-rds-aurora.md#a-session-that-sets-its-own-binlog_format).

## sql_mode

The session `sql_mode` reset rules are on each source page, for example
[MySQL](sources/mysql.md#sql_mode) and [MariaDB](sources/mariadb.md#sql_mode).

## sql_log_bin=0: changes that never reach the binlog

Changes made with `sql_log_bin=0` never reach lazyview; see the
[MySQL pitfalls](sources/mysql.md#sql_log_bin0-changes-that-never-reach-the-binlog) and the
corresponding sections on the other source pages.

## binlog-do-db / binlog-ignore-db

The startup filter check and its schema consequences are on each source page, for example
[MySQL](sources/mysql.md#binlog-do-db--binlog-ignore-db) and
[MariaDB](sources/mariadb.md#binlog-do-db--binlog-ignore-db).

## MySQL 8.4 / 26.x and Percona Server 8.4 / 9.7

The copy-paste configuration is now in [MySQL](sources/mysql.md#required-server-settings) and
[Percona](sources/percona.md#required-server-settings).

## MariaDB 10.11 / 13.x

The copy-paste configuration is in [MariaDB](sources/mariadb.md#required-server-settings).

## Amazon RDS and Aurora

The parameter-group blocks, retention command and endpoint caveats are in
[RDS and Aurora](sources/aws-rds-aurora.md).

## Simple setup

**Prepare the database** (once, as an admin). lazyview keeps its own tables, and the tables it builds
for your views, in a schema of its own (`lazyview`); `app` holds your tables, which lazyview only reads.
The simple setup uses one account for both runs and creates and drops tables only in lazyview's own schema.
The one-account script is repeated under [User and grants](sources/mysql.md#simple-setup) on each
source page; choose the page for your server. See [Common source requirements](#common-source-requirements)
for the required binlog settings and the flavor-specific RDS and Aurora configuration.

## PostgreSQL as a target

PostgreSQL 17–19 target setup, grants, TLS and known limitations are in
[PostgreSQL as a target](targets/postgresql.md). For views whose tables live in PostgreSQL, use the
target's user and grants in [User and grants](targets/postgresql.md#user-and-grants).
