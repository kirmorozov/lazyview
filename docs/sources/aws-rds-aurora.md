# Amazon RDS and Aurora sources

## Supported versions

RDS for MySQL / MariaDB and Aurora MySQL use the engine lines shown here. Percona is not offered on RDS / Aurora. MySQL 26.10 is a Database Preview only, not a production preview environment; Aurora PostgreSQL is not a source on main. The CI build is the exact pin, while AWS can offer a different RDS patch version.

| Engine / line | CI-tested build | lazyview tier | GA / EOL note | RDS / Aurora |
|---|---|---|---|---|
| MySQL 8.0 | 8.0.46 | blocking, AWS-only | GA 2018-04-19; community EOL 2026-04-30 | RDS Extended Support to 2029-07-31; Aurora MySQL 3 standard to 2028-04-30, Extended to 2029-07-31 |
| MySQL 8.4 LTS | 8.4.13 | blocking, LTS | GA 2024-04-30; community EOL 2029-04-30 | RDS standard to 2029-07-31, Extended to 2032-07-31; Aurora MySQL 8.4 standard to 2032-04 |
| MySQL 9.7 LTS | 9.7.4 | blocking, LTS | GA 2026-04-21; community EOL 2031-04-30 | RDS standard to 2031-07-31, Extended to 2034-07-31 |
| MySQL 26.10 Innovation | 26.10.0 | blocking, latest GA in CI | GA 2026-10-20; next Innovation ends this line | RDS Database Preview only; Aurora not offered |
| MariaDB 10.6 | 10.6.28 | blocking, AWS-only | GA 2021-07-06; community EOL 2026-07-06 | RDS standard to 2026-12-31 |
| MariaDB 10.11 LTS | 10.11.20 | blocking, LTS | GA 2023-02-16; community EOL 2028-02-16 | RDS to 2028-02 |
| MariaDB 11.4 LTS | 11.4.14 | blocking, LTS | GA 2024-05-29; community EOL 2029-05-29 | RDS to 2029-05 |
| MariaDB 11.8 LTS | 11.8.10 | blocking, LTS | GA 2025-06-04; community EOL 2028-06-04 | RDS to 2028-06 |
| MariaDB 12.3 LTS | 12.3.4 | blocking, LTS | GA 2026-05-28; community EOL 2029-06-12 | RDS to 2029-06 |

Version and lifecycle sources: [RDS MySQL versions](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/MySQL.Concepts.VersionMgmt.html), [Aurora MySQL calendars](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraMySQLReleaseNotes/AuroraMySQL.release-calendars.html), [RDS MariaDB versions](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/MariaDB.Concepts.VersionMgmt.html).

## Required server settings

RDS for MySQL, Aurora MySQL and RDS for MariaDB need different parameter-group entries. Use the
one block for the engine you operate; static changes require the instance or writer reboot that
the parameter group requires.

### Amazon RDS for MySQL parameter group

```ini
# DB parameter group for RDS for MySQL
binlog_format=ROW
binlog_row_image=FULL
binlog_row_value_options=
# Recommended when GTIDs are off; GTIDs are recommended for the exact fence:
binlog_order_commits=ON
gtid_mode=ON
enforce_gtid_consistency=ON
```

### Amazon Aurora MySQL DB cluster parameter group

```ini
# DB cluster parameter group for Aurora MySQL; do not copy RDS-only GTID parameters
binlog_format=ROW
binlog_row_image=FULL
binlog_row_value_options=
```

On RDS for MySQL and MariaDB, binary logging is on when automated backups are enabled (backup
retention of at least one day). On Aurora MySQL, setting `binlog_format` in the DB cluster
parameter group turns it on. Aurora's enhanced binlog can provide commit ordering where available;
lazyview also probes that status instead of requiring the RDS-only variable.

### Amazon RDS MariaDB parameter group

```ini
# DB parameter group for RDS for MariaDB
binlog_format=ROW
binlog_row_image=FULL
log_bin_compress=OFF
```

SQL to check both engine families and the RDS retention setting:

```sql
SHOW VARIABLES WHERE Variable_name IN
  ('log_bin', 'binlog_format', 'binlog_row_image', 'binlog_row_value_options',
   'log_bin_compress', 'binlog_order_commits', 'gtid_mode', 'enforce_gtid_consistency',
   'binlog_storage_engine');
SELECT value FROM mysql.rds_configuration WHERE name = 'binlog retention hours';
-- RDS MySQL 8.0: SHOW MASTER STATUS; newer MySQL: SHOW BINARY LOG STATUS;
-- RDS MariaDB: SHOW MASTER STATUS (13.x also accepts SHOW BINARY LOG STATUS);
SHOW GRANTS;
SHOW BINARY LOGS;
```

RDS purges binlogs within minutes by default. lazyview warns at startup if retention is under 12
hours. Run once, as the master user:

```sql
CALL mysql.rds_set_configuration('binlog retention hours', 24);
```

## User and grants

Choose the script for the engine. RDS for MySQL and Aurora MySQL use the MySQL grants; RDS for MariaDB uses the same account model with MariaDB's `BINLOG MONITOR` alias. The MySQL/Percona commit-order fence note below does not apply to MariaDB, which uses the snapshot fence described on the MariaDB page.

lazyview runs in two runs ([the two runs](../operations.md#the-two-runs)), and the rights follow the
run: the setup run is the only one that does DDL on lazyview's own tables. Two layouts: a
**simple setup** with one account that plays both roles, and an **advanced setup** with the three
accounts — **setup**, **control** and **consumption** — the recommended production layout. The
neutral names below are yours to choose: `app` is the application's schema, `lazyview` the schema
of lazyview's own (`LAZYVIEW_DATABASE`: its status tables, the view tables it builds on the
source, and `_lazyview` unless [the definitions have a schema of their
own](#definitions-in-a-schema-of-their-own)), `other_schema` any schema a view reads.

### Simple setup

Run once as an admin. One account does both runs; the cost of that is the last bullet below. The
setup run creates lazyview's own tables in a schema of lazyview's own — not in `app`, which it only
reads.

```sql
CREATE DATABASE IF NOT EXISTS lazyview;
CREATE USER 'lazyview'@'%' IDENTIFIED BY 'change-me';
-- lazyview's own schema: its tables (the setup run creates them), the view tables it builds there,
-- the `_lazyview_overview` view and the planner's probe views:
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, CREATE VIEW, SHOW VIEW
  ON lazyview.* TO 'lazyview'@'%';
-- the application schema: the sources the views read (lazyview never writes here):
GRANT SELECT ON app.* TO 'lazyview'@'%';
-- every other schema a view reads:
GRANT SELECT ON other_schema.* TO 'lazyview'@'%';
-- the binlog stream (global on the MySQL family, never per schema):
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'lazyview'@'%';
```

* The schema must exist (`CREATE DATABASE lazyview`): `lazyview setup` creates lazyview's own tables
  in it, and the operations run only checks that they are there.
* `CREATE VIEW`, `SHOW VIEW` and `DROP` are used to work out the column types of a view (the
  planner's `_lv_probe_…` views) and to build the view tables, which on the source are created in
  this same schema.
* A view reads another schema with a qualified name (`app.items`) — that is what the `SELECT` on
  `app` is for. An unqualified name means lazyview's own schema.
* On each MySQL-family [target](../views.md#targets-one-source-many-servers), the target's user needs the schema
  `GRANT` above on the target's schema. Targets need no replication privileges. A PostgreSQL target
  uses the separate role and schema grants in [PostgreSQL as a target](../targets/postgresql.md).
* If a privilege is missing, lazyview's error message includes the `GRANT` statements to run.
* On MariaDB 10.5.2 and later, `REPLICATION CLIENT` is an alias of `BINLOG MONITOR`: `SHOW GRANTS`
  prints `GRANT REPLICATION SLAVE, BINLOG MONITOR ON *.*` for the documented `GRANT`. Same
  privilege, nothing to change.
* The cost of the one account: it holds `CREATE`, `DROP` and `ALTER` on lazyview's own schema, and
  it is also the account that writes the definitions — disabling or deleting a row of `_lazyview`
  drops the view's table by default ([changes while running](../views.md#changes-while-running)).
  The service writes no row of `_lazyview` at all (the name and the rebuild request are
  yours), so with one account the audit log cannot even tell the service's operator from the
  control plane. No extra grant is needed for that: the `SELECT` above is what the service uses
  there. Where the distinction matters, use the
  [advanced setup](#advanced-setup-recommended-for-production).

### Advanced setup (recommended for production)

Three accounts, one per job: the account that installs, the account that writes the definitions,
and the long-lived account that runs the service. The neutral names below are the accounts
themselves: `lazyview_setup`, `lazyview_control`, `lazyview_svc`.

| account | used | grants |
|---|---|---|
| setup | `lazyview setup` only — at install and at upgrade, never at run time | `CREATE`, `ALTER`, `INDEX`, `CREATE VIEW`, `DROP` on lazyview's own schema (its tables and the `_lazyview_overview` view), `INSERT` and `UPDATE` on `_lazyview_status` (the run takes the instance lock, whose fencing epoch lives there), `SELECT` on every schema a definition reads: validating a definition plans it, and a table the account cannot see reads as missing — and, with the definitions in a schema of their own, `SELECT`, `CREATE`, `ALTER` and `INDEX` there: it is the setup account that creates `_lazyview` and widens its `rebuild` counter |
| control | whoever writes the definitions (your control plane); the service never does | `SELECT` on lazyview's own schema; `INSERT`, `UPDATE`, `DELETE` on `_lazyview` — it alone changes definitions, enables and disables them, sets `targets` and asks for a rebuild (`rebuild = rebuild + 1`) |
| consumption | the operations run: the service | `SELECT` on `_lazyview`; DML on the status tables; DDL/DML for its view tables and the fence when the engine requires it; replication privileges. The schema-wide view-table grant also covers other tables in `lazyview.*`; use a separate definitions schema for least privilege. |

Privilege note: in the default layout, the schema-wide view-table grant also
gives the service DML on `_lazyview`; the service never issues that write, but
least privilege requires `LAZYVIEW_DEFINITIONS_DATABASE` to move definitions out
of `lazyview`.

The status tables are `_lazyview_state` (one row per view and target, upserted),
`_lazyview_status` (the saved position per instance) and `_lazyview_fence` (the
visibility-fence counter). Those are the only tables the service writes:
the definitions table is read-only for it, so every change of a definition —
including a rebuild request, `UPDATE _lazyview SET rebuild = rebuild + 1` — is a
write of the control account, and the request is acknowledged in the service's own
`_lazyview_state.rebuild_served`
([rebuilding a view](../views.md#rebuilding-a-view)). The release before this one
also wrote two columns of `_lazyview`: `name`, filled in from a view's `CREATE VIEW`
statement, and `rebuild`, cleared when a rebuild request was served; while you are
still on that release, keep the column grant its consumption script carried
(`GRANT UPDATE (name, rebuild) ON lazyview._lazyview TO 'lazyview_svc'@'%';`). The
current service needs neither.

The two runs are what makes the split exact. `lazyview setup`, run with the setup account, is the
run that creates and migrates lazyview's own tables; the operations run issues none of that DDL —
with one exception, the commit fence's `CREATE TABLE IF NOT EXISTS`, which it sends itself when
commits are ordered and that table is absent ([`probe`](../../src/fence.rs), the pre-check below) — and
otherwise it checks them through `information_schema` with `SELECT` rights only and refuses to start
(exit `2`) naming the setup run when one is missing ([the two runs](../operations.md#the-two-runs)). So
the install and upgrade step is one `lazyview setup` with the setup account's credentials, and
nothing else at run time (`LAZYVIEW_SYNC=false` is a deprecated alias of it, kept for one release).
Two setup runs at once, or a repeat of a run that was killed, converge instead of failing: when the
`ADD` itself answers `1060 Duplicate column name` or `1061 Duplicate key name` — what happens when
another `lazyview setup` adds the column between this run's `information_schema` read and its
statement, as two pods' `setup` initContainers can, or when the pass after a `SIGKILL`ed one meets
the `ALTER` its dead client left the server running — the run reads `information_schema` once more
and continues on what the other run added ([`ensure`](../../src/meta.rs)). Every `ADD` is still decided by such a read first, so a run with nothing to
migrate issues no DDL at all, and a run that converged does not take its own word for the result: it
passes the operations run's own pre-flight over the whole schema before it reports the tables ready
(`verify`, [`src/meta.rs`](../../src/meta.rs), called from `verify_mysql`). Every other failure of an `ADD`
stays the error you see, a refused privilege is still the same `SetupRequired` message, and nothing
about the grants changes: it runs the same DDL as before, with the same `CREATE`, `ALTER` and
`INDEX` rights. On Kubernetes the `setup` initContainer runs it on every pod start; the advanced
layout gives that container its own Secret with the setup account
([Kubernetes](../kubernetes.md#deploy)).

Today the control tables live on the source server in `LAZYVIEW_DATABASE`. In the
advanced layout the definitions table `_lazyview` lives in a schema of its
own, apart from the schemas where the service creates and drops view tables:
MySQL-family grants `CREATE` and `DROP` per schema, so a service that may create its
view tables in the same schema could drop the definitions table too. The
setting that places it there is `LAZYVIEW_DEFINITIONS_DATABASE`, and the
service account then holds `SELECT` in that schema and nothing else
([definitions in a schema of their own](#definitions-in-a-schema-of-their-own)).
The service's view tables on the source are still created in the schema of
lazyview's own (`LAZYVIEW_DATABASE`), which is why the consumption script below
carries the schema-wide DDL line. Once a view's tables are known ahead of time,
grant them per table instead:
`v_example`, `v_example__lv_new`, `v_example__lv_old`, and the
planner's `_lv_probe_%` views (`CREATE VIEW` and `DROP`).

Through a view the control user can read whatever the service account can
read: the view tables are ordinary tables, and the service built them from what
its own `SELECT` rights allowed. Grant `SELECT` on them deliberately. Note too
how much the control user holds: disabling or deleting a row of `_lazyview`
drops the view's table by default
([changes while running](../views.md#changes-while-running)).

**Audit of definition changes.** `_lazyview` records no actor and no history. The
row-based binlog carries each change and its time, not the account that made it.
Attribution comes from the database's audit log (MySQL Enterprise Audit, MariaDB
Audit Plugin): in the advanced layout every change to `_lazyview` comes from the
control account, so the audit log names it for every definition change — the
account, not the person behind it; separating the two is a matter of one account
per person on your side.

**GRANT script — setup account, control database on the source.** Run once as an
admin; the account is then used only by `lazyview setup`, at install and at
upgrade.

```sql
CREATE DATABASE lazyview;                       -- the schema of lazyview's own

CREATE USER 'lazyview_setup'@'%' IDENTIFIED BY 'change-me';
GRANT SELECT, CREATE, ALTER, INDEX, CREATE VIEW, DROP ON lazyview.* TO 'lazyview_setup'@'%';
GRANT INSERT, UPDATE ON lazyview._lazyview_status TO 'lazyview_setup'@'%';  -- the setup run takes the instance lock, which writes the fencing epoch there
GRANT SELECT ON app.* TO 'lazyview_setup'@'%';            -- the schemas its definitions read
GRANT SELECT ON other_schema.* TO 'lazyview_setup'@'%';
```

**GRANT script — control account, control database on the source.** The only
account that changes definitions; nothing runs as it.

```sql
CREATE USER 'lazyview_control'@'%' IDENTIFIED BY 'change-me';
GRANT SELECT ON lazyview.* TO 'lazyview_control'@'%';      -- also reads the state tables and the overview
GRANT INSERT, UPDATE, DELETE ON lazyview._lazyview TO 'lazyview_control'@'%';
```

**GRANT script — consumption account, control database on the source.** The service, the operations
run: no DDL on lazyview's metadata tables except the commit fence's one `CREATE TABLE IF NOT EXISTS`,
which it sends when commits are ordered and that table is absent ([`probe`](../../src/fence.rs)). The
`CREATE` on `lazyview.*` at the end of this script covers that fence when needed and the view tables
it builds; an account without `CREATE` works once those tables exist, created by a setup run or by
an administrator (`probe`'s comment, [`src/fence.rs`](../../src/fence.rs)).

```sql
CREATE USER 'lazyview_svc'@'%' IDENTIFIED BY 'change-me';
GRANT SELECT ON lazyview._lazyview TO 'lazyview_svc'@'%';
-- the service itself issues no UPDATE on _lazyview; the schema-wide grant below
-- also covers it. The name and rebuild counter are written by the control account.
-- an install still on the release before this one needs
-- GRANT UPDATE (name, rebuild) ON lazyview._lazyview TO 'lazyview_svc'@'%';  until it upgrades
GRANT SELECT, INSERT, UPDATE, DELETE ON lazyview._lazyview_state TO 'lazyview_svc'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON lazyview._lazyview_status TO 'lazyview_svc'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON lazyview._lazyview_fence TO 'lazyview_svc'@'%';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'lazyview_svc'@'%';
GRANT SELECT ON app.* TO 'lazyview_svc'@'%';              -- the source tables the views read
GRANT SELECT ON other_schema.* TO 'lazyview_svc'@'%';     -- every other schema a view reads
-- required by the code as it stands today, for a different reason than the tables above: the
-- service's view tables on the source are built in this same schema (they move out with the
-- definitions table); remove this line when that lands, and grant the view tables per table:
GRANT INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, CREATE VIEW, SHOW VIEW
  ON lazyview.* TO 'lazyview_svc'@'%';

-- optional, for dashboards and humans:
CREATE USER 'lazyview_monitor'@'%' IDENTIFIED BY 'change-me';
GRANT SELECT ON lazyview._lazyview_overview TO 'lazyview_monitor'@'%';
GRANT SELECT ON lazyview._lazyview TO 'lazyview_monitor'@'%';  -- the overview is SQL SECURITY
                                                                -- INVOKER and joins _lazyview
GRANT SELECT ON lazyview._lazyview_state TO 'lazyview_monitor'@'%';
GRANT SELECT ON lazyview._lazyview_status TO 'lazyview_monitor'@'%';
GRANT SELECT ON lazyview._lazyview_fence TO 'lazyview_monitor'@'%';
```

On the MySQL family the replication privileges (`REPLICATION SLAVE`, `REPLICATION CLIENT`) are
global, never per schema: the service sees each source's whole binlog and filters it client-side.

#### Definitions in a schema of their own

`LAZYVIEW_DEFINITIONS_DATABASE` places `_lazyview` in a schema of its own —
`shop_views` below; unset it is the schema of `LAZYVIEW_DSN`, which is the simple setup
unchanged. This is the setting to use when the definitions are owned by a migration tool or a
DBA role and the runtime account should not be able to touch them: the service account holds
`SELECT` in that schema and nothing else, so it cannot write, widen or rename anything there. Its
own tables (`_lazyview_state`, `_lazyview_status`, the commit fence, `_lazyview_overview`) and its
view tables stay in `LAZYVIEW_DATABASE`. The definitions table is always addressed
schema-qualified (`shop_views`.`_lazyview`), so the service does not need that schema as its
connection schema and unqualified names in a definition still mean `LAZYVIEW_DATABASE`. Rebuild
requests are read through the same `SELECT` and acknowledged in the service's own
`_lazyview_state.rebuild_served`, so the definitions schema needs no write grant at all.

```sh
LAZYVIEW_DSN=mysql://lazyview_svc:change-me@db:3306/lazyview   # the service's own schema
LAZYVIEW_DEFINITIONS_DATABASE=shop_views                       # where _lazyview lives
```

Both runs read the variable, so give the setup run the same value: pointed at no definitions
schema, it creates `_lazyview` in the service's own schema ([`ensure`](../../src/meta.rs), the
fallback in `start`, [`src/engine/startup.rs`](../../src/engine/startup.rs)) and the operations run then stops with
``lazyview's own tables are not ready (table `lazyview`.`_lazyview` is missing). Fix: run
`lazyview setup` with the setup account, then start the service again``, exit `2` ([`verify`](../../src/meta.rs) raises
[`SetupRequired`](../../src/meta.rs) naming it, and `main` turns that into exit `2` ([`src/main.rs`](../../src/main.rs))). A service that started with the setting logs ``definitions table
`shop_views`.`_lazyview` (the service reads it only)`` (`start`, [`src/engine/startup.rs`](../../src/engine/startup.rs)).

And the definitions schema has to be binlogged: a definition you change there reaches the service
as a binlog event on that table, which the service treats as one of its own for this ([`own_defs`](../../src/engine/stream.rs), the pair built in `start`, [`src/engine/startup.rs`](../../src/engine/startup.rs)), so a `binlog-do-db` / `binlog-ignore-db`
that drops it leaves the service seeing the definitions only at its next restart — the startup
check says exactly that
(`binlog-do-db / binlog-ignore-db exclude the definitions schema {defs_schema}: … noticed only when
the service restarts; remove the filter or include {defs_schema}`, `binlog_filter_checks`, [`src/engine/startup.rs`](../../src/engine/startup.rs), and see
[binlog-do-db / binlog-ignore-db](#binlog-do-db--binlog-ignore-db)).

**GRANT script — setup account, definitions in their own schema.** Run once as an admin. The
setup run is the only run that does DDL, and it owns the DDL on *both* schemas: lazyview's own
tables in `lazyview`, and the definitions table in `shop_views` — creating `_lazyview` where it is
missing and running the two migrations that make the counter, `rebuild` widened to `BIGINT UNSIGNED` and
`rebuild_served BIGINT UNSIGNED NOT NULL DEFAULT 0` added to `_lazyview_state`. The `SELECT` on
the definitions schema is what lets the run read the definitions to validate them and create
`_lazyview_overview` over them. There is no `DROP` there: lazyview drops nothing in the
definitions schema, and the management user's table should not be droppable by the installer.

```sql
CREATE DATABASE shop_views;                        -- the definitions' own schema
CREATE USER 'lazyview_setup'@'%' IDENTIFIED BY 'change-me';
GRANT SELECT, CREATE, ALTER, INDEX, CREATE VIEW, DROP ON lazyview.* TO 'lazyview_setup'@'%';
GRANT INSERT, UPDATE ON lazyview._lazyview_status TO 'lazyview_setup'@'%';  -- the instance lock writes the fencing epoch there
GRANT SELECT, CREATE, ALTER, INDEX ON shop_views.* TO 'lazyview_setup'@'%'; -- creates _lazyview, adds its columns, widens rebuild
GRANT SELECT ON app.* TO 'lazyview_setup'@'%';            -- the schemas its definitions read
```

**GRANT script — consumption account, definitions in their own schema.** `SELECT` in the
definitions schema and nothing else there. With only those rights the service still reads the
definitions, serves a rebuild request and acknowledges it in its own schema. It runs no migration there: the DDL is the setup run's, and a setup run whose account is refused
one of its statements stops with the same message rather than half-migrating (the server's 1044,
1142 and 1143, [`access_denied`](../../src/meta.rs)); the operations run asks
`information_schema` first and stops with a message naming the missing table or column and the
`lazyview setup` that adds it (exit `2`). On `lazyview.*` and on the source schemas it holds
exactly what the consumption script above grants:

```sql
CREATE USER 'lazyview_svc'@'%' IDENTIFIED BY 'change-me';
GRANT SELECT ON shop_views.* TO 'lazyview_svc'@'%';          -- SELECT only: no write, no DDL
GRANT SELECT, INSERT, UPDATE, DELETE ON lazyview._lazyview_state TO 'lazyview_svc'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON lazyview._lazyview_status TO 'lazyview_svc'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON lazyview._lazyview_fence TO 'lazyview_svc'@'%';
GRANT INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, CREATE VIEW, SHOW VIEW
  ON lazyview.* TO 'lazyview_svc'@'%';                        -- its own view tables
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'lazyview_svc'@'%';
GRANT SELECT ON app.* TO 'lazyview_svc'@'%';
```

**GRANT script — control account, definitions in their own schema.** Definitions, `enabled`,
`targets` and rebuild requests are all its writes, so the audit log names it for every change:

```sql
CREATE USER 'lazyview_control'@'%' IDENTIFIED BY 'change-me';
GRANT SELECT ON lazyview.* TO 'lazyview_control'@'%';        -- also reads the state tables and the overview
GRANT SELECT, INSERT, UPDATE, DELETE ON shop_views._lazyview TO 'lazyview_control'@'%';
```

**The pending-check query.** A request is pending while the counter and the acknowledged value
differ, and that is exactly what the service checks before it builds: the definition's counter
against the minimum `rebuild_served` of its own state rows for that view's current name and current
targets ([`served_sofar`](../../src/engine/startup.rs); the acknowledged `UPDATE` is
[`serve_rebuild`](../../src/meta.rs)). The same rule as a query, over the two schemas of this layout:

```sql
SELECT d.id, d.name, d.rebuild, MIN(s.rebuild_served) AS rebuild_served
FROM   shop_views._lazyview AS d
JOIN   lazyview._lazyview_state AS s
       ON s.definition_id = d.id AND s.name = d.name
WHERE  d.enabled = 1
  AND  (d.targets IS NULL OR FIND_IN_SET(s.target, REPLACE(d.targets, ' ', '')))
GROUP BY d.id, d.name, d.rebuild
HAVING d.rebuild <> MIN(s.rebuild_served);
```

What it returns is what the service will rebuild the next time it reads the table: at its start, or
on a binlog change of it. `targets` NULL means `source` ([`parse_targets`](../../src/meta.rs)). A
definition with no state row yet has nothing acknowledged and is built as a new view anyway, so it
is not listed here; a `CREATE VIEW` definition whose `name` column is NULL is keyed by the view name
its statement gives ([`parse_definition`](../../src/analyze/parse.rs)), so compare against that name.

**The pre-check, and which run issues the DDL.** The operations run asks `information_schema`
whether the definitions schema and lazyview's own tables are ready: the table present, every
required column present, and `rebuild` a `BIGINT` counter ([`verify`](../../src/meta.rs), with the
counter check in [`REQUIRED`](../../src/meta.rs)). Something missing is a startup error naming the fix
(`table `x`.`_lazyview` is missing`, [`SetupRequired`](../../src/meta.rs)), exit `2`
(`main`, [`src/main.rs`](../../src/main.rs)). Against
the definitions, state and status tables it issues no DDL: which run checks and which run creates is
decided at one branch in `start` ([`src/engine/startup.rs`](../../src/engine/startup.rs)), the setup run is the only caller of
[`ensure`](../../src/meta.rs), and for those tables `ensure` is the only place they are created or
altered — the commit fence, below, is the one exception. Its CREATEs, `ADD COLUMN` migrations,
`rebuild` widening and `ADD UNIQUE KEY` run through
[`own_ddl`](../../src/meta.rs), so a refused privilege on one of those is still the
[`SetupRequired`](../../src/meta.rs) `no right to create or alter` message; the other two statements go directly
to the server — the `_lazyview_status.binlog_cursor` widening and the
`_lazyview_state.name` key-collation fix ([`src/meta.rs`](../../src/meta.rs)) — so there a refused privilege
reaches the operator as the server's own privilege error, not that message. The convenience view is
issued directly too, but there a refusal is only a `warn!` ([`src/meta.rs`](../../src/meta.rs)),
never a failed run. The service's one statement against the definitions table is the read
([`load_definitions`](../../src/meta.rs)). The one crossover goes the other way: a setup run that
converged on an `ADD` another setup run had already made did not issue every statement this schema
is made of, so `ensure` runs this same `verify` over the whole schema before it says the tables are
ready (`verify_mysql`, [`src/meta.rs`](../../src/meta.rs)).

**The one table the operations run creates: the commit fence.** `verify` requires `_lazyview_fence`
with the others — its name is the configurable `fence::table()` and its `id`
and `n` columns are checked as any other required table's are ([`REQUIRED`](../../src/meta.rs)) — and the setup
run creates it beside the status tables ([`ensure`](../../src/meta.rs), the text in
[`create_fence`](../../src/meta.rs)). It is also the one table of lazyview's
own that the service creates by itself: when the server orders commits and the table is absent (the
two reads and the decision in [`probe`](../../src/fence.rs)), it sends `CREATE TABLE IF NOT EXISTS`
before the fence's own row ([`commit`](../../src/fence.rs)). That is the operations run's only DDL against a
table it pre-checks. It runs once per connection from
[`commit_order`](../../src/source/mysql.rs) (`src/fence.rs` reaches the MySQL family through the re-export
there), whose only caller is the engine's fence step
([`src/engine/fence.rs`](../../src/engine/fence.rs)). So the CREATE lands in the default schema of that
connection, the code's own words for it
([`src/fence.rs`](../../src/fence.rs)): the service's query-role source connection
([`Engine::src`](../../src/engine/mod.rs), opened in `start`, [`src/engine/startup.rs`](../../src/engine/startup.rs)),
whose database is the one its DSN names ([`role_opts`](../../src/engine/connect.rs)) —
`LAZYVIEW_DSN`'s unless a source role is pointed elsewhere, so normally the `schema` `verify` checks
(`start`, [`src/engine/startup.rs`](../../src/engine/startup.rs)) and the same schema `ensure` creates the table in. The fence is a
writer-side mechanism: it is not tried on a read endpoint, where the read's own position wait is the
fence, nor on a read-only node ([`src/engine/fence.rs`](../../src/engine/fence.rs), the writer-side gate). Two consequences for the
grants. The CREATE is `IF NOT EXISTS` and is sent only while the table is absent, so a service
account without the `CREATE` privilege works once the table exists — created once by a setup run or
by an administrator (`probe`'s comment, [`src/fence.rs`](../../src/fence.rs)). And where such an account does meet the table missing,
the refused CREATE is not a failed start: the fence is ruled out, the run warns and falls back to
`LAZYVIEW_VISIBILITY_DELAY_MS` (`commit_order`, [`src/source/mysql.rs`](../../src/source/mysql.rs)).

One thing to know about this layout: whoever reads `_lazyview_overview` needs the read right in
**both** schemas. The view is created `SQL SECURITY INVOKER` and joins the definitions table
([`create_overview`](../../src/meta.rs)), so its reader is checked against both sides — add
`GRANT SELECT ON shop_views._lazyview TO 'lazyview_monitor'@'%';` to the monitor script above,
next to the `SELECT` on `lazyview._lazyview_overview`.


**GRANT script — MySQL-family target instance.** On each
[target](../views.md#targets-one-source-many-servers), the target's user needs the
DDL and DML rights on the target schema that holds the view's tables, and no
replication privileges:

```sql
CREATE USER 'lazyview_target'@'%' IDENTIFIED BY 'change-me';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, CREATE VIEW, SHOW VIEW
  ON app.* TO 'lazyview_target'@'%';            -- the target's schema
```

## Per-session pitfalls

### binlog-do-db / binlog-ignore-db

The server's binlog filters must not exclude the schema lazyview works in (the
database named in `LAZYVIEW_DSN` / `LAZYVIEW_DATABASE`, where its metadata
tables and the `_lazyview_fence` table live) or the source DSN's default
schema when it differs: row events are filtered by the table's own schema, so
an excluded schema is invisible in the binlog. At startup lazyview reads
`Binlog_Do_DB` and `Binlog_Ignore_DB` from the same status statement that
gives the current binlog position (`SHOW BINARY LOG STATUS`, `SHOW MASTER
STATUS` on older servers) and warns when either schema is excluded; it cannot
detect the filters on the target servers it writes to. While lazyview's own
schema is excluded its metadata and visibility-fence writes are not binlogged,
so the visibility fence proves nothing; changes to tables in an excluded
source schema never reach lazyview at all. The filters are startup options:
changing them needs a server restart, then restart lazyview to clear the
warning.

How the check works, and what it covers: the checks run once, at startup, from `Engine::start`
([`src/engine/startup.rs`](../../src/engine/startup.rs)). The two lists are columns 2 and 3 of that same status statement
([`binlog_filters`](../../src/binlog/probe.rs), exported at [`src/binlog.rs`](../../src/binlog.rs)). A schema counts as
excluded when a non-empty `binlog-do-db` leaves it out, or when `binlog-ignore-db` names it
([`schema_filtered`](../../src/binlog/probe.rs)) — comma-separated lists, spaces around the entries
ignored, names compared exactly and case-sensitively, as the server compares database names on the
platform; the unit test [`schema_filtered_by_binlog_filters`](../../src/binlog/tests.rs) pins those
cases. A server whose status cannot be read is debug-logged rather than warned
(`binlog_filter_checks`,
[`src/engine/startup.rs`](../../src/engine/startup.rs)): the filters are one possible reason for missing changes, not something a
run needs in order to start.

| excluded schema | what stops arriving | what to do |
|---|---|---|
| lazyview's own (`LAZYVIEW_DATABASE`) | its metadata and visibility-fence writes are not binlogged, so the fence cannot prove visibility | remove the filter or include the schema |
| a source schema (the source DSN's default, when it differs from it) | changes to tables in that schema never reach lazyview | remove the filter or include the schema |
| a separate definitions schema (`LAZYVIEW_DEFINITIONS_DATABASE`) | definition changes are noticed only at the next restart | remove the filter or include the schema |

The startup check does not enumerate every schema named by a view definition; inspect the filters for all source schemas.

These are branches of `binlog_filter_checks` ([`binlog_filter_checks`](../../src/engine/startup.rs)), and the metadata and definitions warnings name the remedy: it ends `remove the filter or include {schema}`
(`binlog_filter_checks`, [`src/engine/startup.rs`](../../src/engine/startup.rs)), while the source-schema warning stops at `changes to tables in {s} never reach
lazyview` (`binlog_filter_checks`, [`src/engine/startup.rs`](../../src/engine/startup.rs)). The server asked is the one whose binlog lazyview reads, the
writer: the control connection when `LAZYVIEW_READ_DSN` moves the `SELECT`s to a replica
(`start`, [`src/engine/startup.rs`](../../src/engine/startup.rs)), the source connection when there is no read split. A replica is
not asked — its own status statement speaks for its own log, and these are writer-side checks,
"properties of the server the stream comes from" (`start`, [`src/engine/startup.rs`](../../src/engine/startup.rs)).

### sql_mode

lazyview's own sessions reset the parts of the server's `sql_mode` that change how SQL text is
parsed: `ANSI_QUOTES`, `PIPES_AS_CONCAT`, `HIGH_NOT_PRECEDENCE`, `NO_BACKSLASH_ESCAPES` and
`IGNORE_SPACE` (and the combination modes `ANSI`, `TRADITIONAL`, `ORACLE`, ... that imply them;
their other members stay). View definitions are read, and the SQL lazyview runs is written, in the
default mode: `"value"` is a string, `||` is `OR`, `NOT a = b` is `NOT (a = b)`. A global
`ANSI_QUOTES` therefore does not break a definition written for the default mode; a definition
that relies on `ANSI_QUOTES` (double-quoted identifiers) must use backticks instead. The strict and
zero-date flags are dropped as well so values are copied as stored (see
[internals](../internals.md)). Other flags (`ONLY_FULL_GROUP_BY`, `NO_ENGINE_SUBSTITUTION`, ...) are
kept.

`binlog_transaction_compression=ON` on MySQL is supported. `binlog_format` and `binlog_row_image`
are dynamic, but sessions that are already connected keep the old value until they reconnect.

### sql_log_bin=0: changes that never reach the binlog

A session that sets `sql_log_bin=0` writes nothing to the binlog — and the binlog
is all lazyview reads. Every change made in such a session is invisible to it:
the view tables keep serving rows that no longer match the source, and the views
stay `ready`, because from lazyview's side nothing happened. Switching
`sql_log_bin` off takes a privileged account (`SUPER`, or `SYSTEM_VARIABLES_ADMIN`
on MySQL 8), so this is about who holds such accounts and about tools that run
with them (dumps and restores, bulk loaders, migrations). With `log_bin=OFF` on
the server lazyview refuses to start
([requirements](#required-server-settings)); it cannot see a single session turning its own
writes off.

A pre-flight check can cover the static server settings of this page: `log_bin`
on, `binlog_format=ROW`, `binlog_row_image=FULL`, the binlog filters not excluding lazyview's metadata, source default, or definitions schema. What no check can cover is a session changing
its own settings while lazyview runs: a session that writes short row images is
caught by the engine instead
([below](#a-session-that-writes-short-row-images)), a session that sets its own
`binlog_format` the same way
([below](#a-session-that-sets-its-own-binlog_format)), and nothing can cover
`sql_log_bin=0` above. There is no separate `preflight` command on main; run the SQL checks above and let lazyview perform its startup checks.

### A session that writes short row images

`binlog_row_image` is dynamic, and a session may set it for its own writes
(`MINIMAL`, or `NOBLOB` on MySQL), so the stream can carry images shorter than
the server's global value; a global change after startup reaches only the
sessions that connect afterwards ([above](#required-server-settings)). That matters because a
view reading a table incrementally needs every column below the highest one it
reads to be present in the row images it consumes: the values carry no column
ids, only the event's present-column bitmap says which columns are there, so a
column left out *below* a column the view reads shifts every value after it and
the feed would read one column as another.

lazyview never applies such a row. The whole rows event is refused, counted
(`lazyview_short_row_images_total`) and named in a WARN — kind, schema, table
and binlog position, never a row value — printed at most once a minute. The
views that read the table are refreshed from the source instead, which is what
an incremental view does when it cannot attribute a change to units: where the
images that did arrive still name the unit keys of every route the view has on
the table, only the units that event touched are read back; otherwise the whole
view is. Those are the two answers a refused event gets, and neither of them
rebuilds a view; a view is never left `ready` holding values read from a
shifted image. Rows of a table no view reads yet are kept across a prepared XA
transaction only while their images are full: a compacted image keeps nothing,
so the table joins the ones whose rows that transaction dropped, and a view
defined inside that window that reads such a table is rebuilt for that commit;
its WARN names the case:
`a view defined while this XA transaction was prepared reads a table whose rows were dropped; rebuilding it`.

What to do: find the session or loader that sets `binlog_row_image` below
`FULL` and stop it, or accept the extra refreshes — the counter going flat is
the sign the stream is clean again. The views need no hand attention either
way.

### A session that sets its own binlog_format

`binlog_format` is dynamic and session-settable like `binlog_row_image`, and
lazyview's startup check reads the `GLOBAL` value only (`@@GLOBAL.binlog_format`
in `server_info`, [`src/binlog/connect.rs`](../../src/binlog/connect.rs)): a
client that sets `STATEMENT` or `MIXED` for its own session passes it, and the
changes written on that session land in the binlog as statement events — a
`QUERY` event carrying the SQL, with no row images in it. Rows cannot be read
out of such an event, so lazyview never guesses what the rows were: the
statement-format DML is ignored, counted (`statement_events_ignored`, the
counter paragraph of [metrics](../operations.md#metrics)) and named in a WARN per
schema and table — statement kind, schema, binlog position, and the number of
events folded into the line — at most one line per table per minute
(`note_statement_dml`, [`src/engine/stream.rs`](../../src/engine/stream.rs)),
with the words `DML logged in statement format: its rows never reach the
stream, the views reading the table stay stale until they are rebuilt`. The
views reading those tables do stay stale until each is rebuilt
([rebuilding a view](../views.md#rebuilding-a-view)).

What to do: do not let clients that write to a source lazyview reads change
`binlog_format` for their own session — set it in those clients' own
configuration, or keep the right to change it off the accounts that write
there. Alert on `statement_events_ignored`: it is the only operator-visible
sign of changes that never reached the views.


## Caveats per line

* **RDS for MySQL / MariaDB:** binary logging is on when automated backups are enabled (backup
  retention of at least one day). RDS purges binlogs aggressively by default; set retention to at
  least 24 hours with the master-user stored procedure above. lazyview warns when it is under 12
  hours. If the saved position has been purged, the default `LAZYVIEW_ON_MISSING_BINLOG=fail`
  exits; an explicit `rebuild` rebuilds every view from the source's current position.
* **Aurora MySQL:** set `binlog_format=ROW` in the DB cluster parameter group to turn binary
  logging on. Use the cluster writer endpoint directly; RDS Proxy is not supported because lazyview
  connects as a replica and holds a named lock for the session.
* **Parameter groups:** set `binlog_format=ROW`, `binlog_row_image=FULL`, and leave
  `binlog_row_value_options` empty on MySQL. On MariaDB leave `log_bin_compress=OFF` and on 12.3+
  leave `binlog_storage_engine` unset. Reboot the instance or writer after a static change.
* **MySQL 9.7 on RDS:** `innodb_native_foreign_keys` defaults to `ON`, unlike the community
  default `OFF` ([RDS feature support](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/MySQL.Concepts.FeatureSupport.html)).
  Native cascades are therefore not individually written to the binlog; lazyview handles both
  layouts. Setting it `OFF` produces child-row events and more binlog volume.
* **GTIDs and visibility:** RDS for MySQL can use `gtid_mode=ON` and
  `enforce_gtid_consistency=ON`; lazyview logs a tip when they are off. Aurora uses its enhanced
  binlog/commit-order mechanism where available. RDS for MariaDB uses the consistent-snapshot
  watermark instead, as on the MariaDB page. Without an exact fence lazyview uses the fixed
  `LAZYVIEW_VISIBILITY_DELAY_MS` fallback and warns.
* **TLS and endpoints:** use Amazon's CA bundle with `LAZYVIEW_TLS_CA`; see
  [TLS for managed databases](../configuration.md#managed-databases-rds-aurora-azure-cloud-sql).
  Connect to the instance endpoint or Aurora writer endpoint, not RDS Proxy. Aurora PostgreSQL is
  not a source on main; this page covers RDS MySQL / MariaDB and Aurora MySQL only.

## Known limitations

The label query used for this review was `gh issue list --label "known limitation" --state all`.
The following items apply to this flavor; issue text and main's current code are distinguished
where a label is stale.

* **[#58 — partial row images from a session](https://github.com/kirmorozov/lazyview/issues/58).**
  A writer can change its session's `binlog_row_image` (or `binlog_row_value_options`) and omit
  columns needed by a cascade. lazyview refuses the affected row/event path and refreshes the view
  instead of guessing; the warning and `lazyview_short_row_images_total` / whole-view-refresh
  signals are the operator-visible cost. Do not grant session-variable administration to writers.
* **[#79 — XA COMMIT whose PREPARE predates the start position](https://github.com/kirmorozov/lazyview/issues/79).**
  The rows are no longer in the readable binlog range. lazyview refreshes all affected views (and
  a full-mode view rebuilds); start only when `XA RECOVER` is empty, or resolve prepared XA
  transactions within the one-hour `XA_PIN_MAX` window.
* **[#470 — declared generated columns in view definitions](https://github.com/kirmorozov/lazyview/issues/470).**
  `ALTER TABLE <view> ADD COLUMN ... AS (...) VIRTUAL|STORED` declarations are dropped on main;
  definitions accept `CREATE ... INDEX` only. Use an ordinary source column or a separate migration.
* **[#630 — post-quantum TLS key exchange](https://github.com/kirmorozov/lazyview/issues/630).**
  The rustls `ring` provider does not offer `X25519MLKEM768`; changing providers would conflict
  with the static-musl/no-`aws-lc-rs` build constraint. Classical X25519/ECDHE remains available;
  this is an owner decision, not a flavor-specific binlog setting.

The MariaDB engine on RDS also has the MariaDB-specific #462 and generated-column caveats; use
those exact version limits rather than applying them to Aurora MySQL. The #7 and #25 labels are
stale on main for the reasons recorded on the MariaDB page.
