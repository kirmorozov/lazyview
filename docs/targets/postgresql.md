# PostgreSQL as a target

A view's table can live in PostgreSQL while the binlog is still read from a MySQL-family source.
This page is for the **target** only. PostgreSQL as a source is **in development** on main: a
`postgres://` `LAZYVIEW_DSN` is refused unless the test-only hook is set, and the hook is not a
user-facing feature.

## Supported versions

| Major | CI-tested build | Status |
|---|---|---|
| 17 | 17.12 | blocking target; the oldest supported major and the floor |
| 18 | 18.7 | blocking target |
| 19 | 19.0 | blocking target; latest GA, released 2026-11-19 |

`MIN_TARGET_MAJOR` is 17 in `src/target/postgres/connect.rs`; a server below the floor is refused
at connect with `PostgreSQL 16 as a target is not supported yet; supported: 17 and newer` (or the
reported older major). The floor accepts newer majors, but only 17–19 are in the tested target
matrix. CI runs each target major against the baseline source in `integration-pg` and rotates the
MySQL-family sources against the baseline target in `integration-pg-multi`; the target grid is
blocking, while the latter marks mysql2610, mariadb130 and mariadb132-pre as advisory legs. See
`.github/workflows/ci.yml` and `docker-compose.test.yml`. The 19.0 release moved the old advisory
`pg19rc2` leg into the blocking target set, and the
[19.0 release notes](https://www.postgresql.org/docs/release/19.0/) give the 2026-11-19 date.

## Required server settings

A PostgreSQL target needs **no binlog parameter group and no `wal_level=logical` setting**:
lazyview reads the change stream from the MySQL-family source, not from PostgreSQL. Do not copy
the CI source settings into a target-only server. There is no server-wide configuration block to
paste for a target-only server; lazyview applies these settings on every target session itself
(`src/target/postgres.rs` `session_setup`):

```sql
SET TimeZone = 'UTC';
SET DateStyle = 'ISO';
SET bytea_output = 'hex';
SET extra_float_digits = 1;
SET lock_timeout = '5s';
```

The `lock_timeout` value above is an example for a manual check, not a required global default;
lazyview sets its own general and row-lock bounds. To check a connection, run:

```sql
SELECT current_setting('server_version_num') AS server_version_num,
       current_setting('TimeZone') AS timezone,
       current_setting('DateStyle') AS datestyle,
       current_setting('bytea_output') AS bytea_output,
       current_setting('extra_float_digits') AS extra_float_digits,
       current_setting('lock_timeout') AS lock_timeout;
```

Use a `postgres://` or `postgresql://` target DSN, for example:

```sh
LAZYVIEW_TARGET_ANALYTICS_DSN=postgres://lazyview_target:change-me@pg.example.com:5432/lv_views
```

The path names both the database to connect to and the schema in which view tables are created:
`.../lv_views` connects to database `lv_views` and builds `lv_views.items`, not a second schema name. Use
the `_DSN` form for PostgreSQL; the generic separate-variable assembler emits a MySQL URL, so it
is not a PostgreSQL target configuration path (`src/config.rs` `assemble`, `src/target/mod.rs`
`schema_of`). lazyview never creates the database or schema.

## User and grants

### Simple setup

Run these statements as an administrator. Create the schema in the `lv_views` database after creating
that database; the role owns the schema, which gives it `USAGE` and `CREATE` there:

```sql
CREATE ROLE lazyview_target LOGIN PASSWORD 'change-me';
CREATE DATABASE lv_views;
-- connect to database lv_views before the next statement:
CREATE SCHEMA lv_views AUTHORIZATION lazyview_target;
GRANT CONNECT ON DATABASE lv_views TO lazyview_target;
```

An existing schema owned by another role needs no `CREATE SCHEMA`; grant the two schema rights
instead and keep `CONNECT`:

```sql
GRANT USAGE, CREATE ON SCHEMA lv_views TO lazyview_target;
GRANT CONNECT ON DATABASE lv_views TO lazyview_target;
```

No `SELECT`, `INSERT`, `UPDATE` or `DELETE` grant is needed on the view tables: lazyview creates
them, their indexes and their ownership comment in that schema, so the target role owns them. Its
upserts, deletes and the `ALTER TABLE ... RENAME` of an online rebuild run on those tables. It
reads no change stream on the target and needs no replication right. `targets` names the target in
the definition; see [targets: one source, many servers](../views.md#targets-one-source-many-servers)
and [configuration](../configuration.md#targets).

### Advanced / production setup

For a production layout, let a migration or DBA role own the database and schema and give only the
target role the rights lazyview needs. This is an alternative to the simple setup, not an additional
step after it:

```sql
-- Run as an administrator.
CREATE ROLE lazyview_admin LOGIN PASSWORD 'change-me';
CREATE ROLE lazyview_target LOGIN PASSWORD 'change-me';
CREATE DATABASE lv_views OWNER lazyview_admin;
-- connect to database lv_views before the next statement:
CREATE SCHEMA lv_views AUTHORIZATION lazyview_admin;
GRANT USAGE, CREATE ON SCHEMA lv_views TO lazyview_target;
GRANT CONNECT ON DATABASE lv_views TO lazyview_target;
```

Keep table ownership with `lazyview_target` when lazyview creates the view tables. A separate
read-only monitor can be granted deliberately, rather than making the service role a superuser:

```sql
CREATE ROLE lazyview_monitor LOGIN PASSWORD 'change-me';
GRANT CONNECT ON DATABASE lv_views TO lazyview_monitor;
GRANT USAGE ON SCHEMA lv_views TO lazyview_monitor;
GRANT SELECT ON ALL TABLES IN SCHEMA lv_views TO lazyview_monitor;
```

Every path of a view's life uses that one target connection: restart checks the table columns and
unique row-key index from the catalog; a whole-view refresh reads current rows, diffs and writes the
chunk in one transaction (`LAZYVIEW_SUPERVISOR=off` takes that path directly, the supervisor through
its pool); incremental maintenance and pinned cascade lookups ask the target which units a changed
row holds; shadow tables of interrupted builds and removed targets are removed with
`DROP TABLE IF EXISTS` (`LAZYVIEW_DROP_REMOVED`). See `src/target/postgres.rs` and
`src/engine/build.rs`.

## Per-session pitfalls

* lazyview sets `TimeZone`, `DateStyle`, `bytea_output`, `extra_float_digits` and `lock_timeout` on
  every target session. Do not rely on role defaults or change them in the write path; the session
  settings are part of the text codec and lock behavior.
* TLS is the target's own `LAZYVIEW_TARGET_<NAME>_TLS`, mapped onto `sslmode`: `required` or
  `verify-full`, the latter with `LAZYVIEW_TARGET_<NAME>_TLS_CA` naming the CA bundle. `verify-ca`
  (chain without host-name verification) is refused for a PostgreSQL target; use `verify-full` or
  `require` (`src/target/postgres/connect.rs` `tls_policy`).
* The target DSN's path is both database and schema. There is no separate schema setting, and
  lazyview does not create either object.
* No replication slot, publication or `sql_log_bin` setting applies to a target. PostgreSQL source
  configuration is not part of this page and remains in development.

## Caveats per line

* **17–19:** the target floor is a support decision, not a degraded-mode branch. There is no code
  path for 16 or older and no fallback; newer majors are accepted by the floor but are outside the
  tested 17–19 matrix.
* **Online rebuilds:** the target connection checks the existing table and unique row-key index on
  restart, keeps it when it matches, and uses shadow-table swap / rename for an interrupted or
  online rebuild. The target role therefore needs schema `CREATE`, not just DML on existing tables.
* **TLS:** `verify-full` verifies chain and host name; `verify-ca` is intentionally refused rather
  than silently opening an unverified connection.

## Known limitations

The label query used for this review was `gh issue list --label "known limitation" --state all`.
The MySQL-family binlog issues #7, #25, #58, #79 and #462 do not describe a PostgreSQL target.

* **[#630 — post-quantum TLS key exchange](https://github.com/kirmorozov/lazyview/issues/630).**
  The PostgreSQL target uses the same rustls `ring` provider as the other TLS path. It does not
  offer `X25519MLKEM768`; switching to `aws-lc-rs` would conflict with the static-musl build
  constraint. Classical X25519/ECDHE remains available. This is an owner decision.
* **[#470 — declared generated columns in view definitions](https://github.com/kirmorozov/lazyview/issues/470).**
  The declaration form `ALTER TABLE <view> ADD COLUMN ... AS (...) VIRTUAL|STORED` is dropped on
  main for definitions generally; use an ordinary column or a separate migration. This is not a
  reason to enable the PostgreSQL source test hook.
