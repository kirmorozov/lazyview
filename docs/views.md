# Writing views

## Defining a view

Each row of `_lazyview` (in the schema `LAZYVIEW_DATABASE`, or in the schema named by
`LAZYVIEW_DEFINITIONS_DATABASE`) is one view, and there can be any number of them. lazyview picks
up inserts, updates and deletes from the binlog; no restart is needed. The table is yours: the
service only reads it, so every change of a definition is a write of yours — which is
what the database's audit log then attributes
([definitions in a schema of their own](server-setup.md#definitions-in-a-schema-of-their-own)).

### Example session

With the source table prepared, any client with the appropriate grants can define a view. Each row is one
view; an unqualified name means lazyview's own schema, so sources from another schema are qualified. This
MySQL 8.4 session uses neutral names:

```sql
-- source setup, as an admin
CREATE DATABASE IF NOT EXISTS app;
CREATE TABLE app.items (id INT PRIMARY KEY, category VARCHAR(50), amount DECIMAL(10,2));
INSERT INTO app.items VALUES (1, 'a', 10), (2, 'b', 5), (3, 'a', 7);

-- definition, after lazyview setup has created _lazyview
INSERT INTO lazyview._lazyview (definition) VALUES
 ('CREATE VIEW group_totals AS
   SELECT category, SUM(amount) AS total, COUNT(*) AS n FROM app.items GROUP BY category');

SELECT * FROM lazyview._lazyview_overview;
SELECT * FROM lazyview.group_totals;
```

```text
mysql> SELECT * FROM app.items;
+----+----------+--------+
| id | category | amount |
+----+----------+--------+
|  1 | a        | 10.00  |
|  2 | b        |  5.00  |
|  3 | a        |  7.00  |
+----+----------+--------+
mysql> SELECT * FROM lazyview.group_totals;        -- lazyview built this table
+----------+-------+---+
| category | total | n |
+----------+-------+---+
| a        | 17.00 | 2 |
| b        |  5.00 | 1 |
+----------+-------+---+
mysql> UPDATE app.items SET amount = 12 WHERE id = 1;  -- one row of the source changes
mysql> SELECT * FROM lazyview.group_totals;          -- the view followed it, unprompted
+----------+-------+---+
| category | total | n |
+----------+-------+---+
| a        | 19.00 | 2 |
| b        |  5.00 | 1 |
+----------+-------+---+
```

`_lazyview_overview` shows each view's `state` (`building`/`ready`/`waiting`/`error`, or `NULL` before
the first pickup — `last_error` says why), `mode` (`incremental`/`full`/`unknown`) and `detail`; see
[incremental or full](#incremental-or-full). When every view has a table the log says
`ready: N view(s) live` ([logs](operations.md#logs)). Change a definition and the old table stays readable
until the new one is ready; delete the row and the table is dropped ([changes while running](#changes-while-running)).

```sql
-- a name and a plain SELECT
INSERT INTO _lazyview (name, definition) VALUES
 ('customer_totals', 'SELECT customer_id, SUM(total) AS total, COUNT(*) AS n FROM orders GROUP BY customer_id');

-- or a complete CREATE VIEW statement; its view name is the view's name
INSERT INTO _lazyview (definition) VALUES
 ('CREATE VIEW paid_orders AS SELECT id, total FROM orders WHERE status = ''paid''');

-- change, disable, re-enable, remove
UPDATE _lazyview SET definition = 'SELECT id, total, status FROM orders' WHERE name = 'paid_orders';
UPDATE _lazyview SET enabled = 0 WHERE name = 'paid_orders';
UPDATE _lazyview SET enabled = 1 WHERE name = 'paid_orders';
DELETE FROM _lazyview WHERE name = 'paid_orders';

-- rebuild one view from scratch (online): bump the counter, see
-- [rebuilding a view](#rebuilding-a-view)
UPDATE _lazyview SET rebuild = rebuild + 1 WHERE id = 7;
```

* `name` is unique (enforced by the table). In a `CREATE VIEW` statement the view name of the
  statement counts, so changing the name in the statement renames the view online. A bare SELECT
  takes its name from `name`, which is why a bare SELECT needs one. `name` is yours: the service derives the view's name from the definition on every read and never
  writes the column (the only statement it runs against the table is the read, [`load_definitions`](../src/meta.rs)), so a `name` you store stays as you wrote it. If another row resolves to the same name, the row with the lower `id` keeps it
  and the other goes into error (the owner of a name is its smallest `id` — [`index_definitions`](../src/engine/indexes.rs)):
  ``name `x` already used by row #7: rename this view, or remove the other definition with DELETE
  FROM `lv_views`.`_lazyview` WHERE id = 7`` (`check_name`, [`src/engine/indexes.rs`](../src/engine/indexes.rs); the qualified table name is
  [`defs_table`](../src/meta.rs), so it names the definitions schema).
* `name` ignores letter case. A view whose name differs from another row's only in case
  (`lz_case` next to `Lz_Case`) goes into error, keeping its own name:
  ``name `lz_case` is already used by row #N as `Lz_Case`: … remove this row with DELETE FROM
  _lazyview WHERE id = M``. Delete it by `id`: `WHERE name = 'lz_case'` matches the other row.
* The `CREATE VIEW` form accepts what `SHOW CREATE VIEW` prints:
  `CREATE [OR REPLACE] [ALGORITHM=…] [DEFINER=…] [SQL SECURITY …] VIEW name [(columns)] AS SELECT …
  [WITH CHECK OPTION]`.
* The same `definition` may carry the view's index declarations after its own statement, each
  after a `;`, in either spelling: `CREATE [UNIQUE|FULLTEXT] INDEX <name> ON <view> (<cols>)` or
  `ALTER TABLE <view> ADD [UNIQUE|FULLTEXT] {INDEX|KEY} <name> (<cols>)`.
  See [declared indexes](#declared-indexes).
* A column list (`CREATE VIEW v (a, b, c) AS SELECT …`) renames the result columns in order. It
  must have as many names as the SELECT has columns.
* Unqualified table names refer to `LAZYVIEW_DATABASE`. Other schemas work when qualified
  (`other.customers`) and when the user may read them. Where the definitions live makes no
  difference here: `_lazyview` is always read schema-qualified, so a definition's unqualified
  names still mean `LAZYVIEW_DATABASE`, not `LAZYVIEW_DEFINITIONS_DATABASE`.
* The view is always created in `LAZYVIEW_DATABASE` (and in each target's schema). A view name
  qualified with that schema (`CREATE VIEW app.x AS …`) is accepted; a name qualified with any
  other schema is rejected: ``schema-qualified view name `other`.`x` is not supported``.
* Reserved names: `_lazyview`, `_lazyview_state`, `_lazyview_status`, `_lazyview_overview`, names
  starting with `_lv_` and names ending in `__lv_new` or `__lv_old`. The metadata tables cannot be
  read by a view either.
* A view that reads itself or forms a cycle with other views is refused, as are calls to stored
  functions identified by the routine catalog. An unknown or loadable function (UDF) is not assumed
  deterministic and becomes Full (`unknown function`) instead. A view named like a table it reads
  (`table_a` over `table_a`) is refused like any table lazyview does not manage: ``refusing to replace
  existing base table … that lazyview does not manage (the view reads it: give the view another
  name)``. lazyview cannot see the tables those functions read, so it could not keep the view
  correct.
* An executable comment — `/*! … */`, `/*!NNNNN … */` or `/*M! … */` (case-insensitive `M`) — is
  refused anywhere in the definition text, including inside string literals, because MySQL and
  MariaDB execute its content: ``the definition contains an executable comment (`/*!` or `/*M!`):
  the server would run its content; write the SQL without it``. Optimizer hints (`/*+ … */`) and
  ordinary `/* … */` and `--` comments are fine.
* To check definitions without changing anything (for example in CI), run lazyview with
  `LAZYVIEW_SYNC=false`. It logs ``definition #N: `name` ok — <mode> → <targets>`` for each
  definition and exits with code `1` if any is invalid.

A definition that cannot be planned does not stop the service. The view gets `state = 'error'`
with the reason in `last_error`, and the other views keep working. Planning one definition may
take at most `LAZYVIEW_PLAN_TIMEOUT_MS` (10 s); past that it is in error until it changes. A view in error because a table
was missing is retried when the table appears. A live view whose definition is changed into one
that does not parse or plan keeps its last good table (readable, no longer maintained) until the
definition is fixed; the table is dropped only when the definition row is deleted or disabled.
At startup every definition is planned again, views in error included: a view stays in error
only if it still fails, with a fresh `last_error` and `updated_at`.

## Rebuilding a view

Hand-edited a view's table, or want one view rebuilt from scratch online? Bump its rebuild
counter. The request is one `UPDATE` of your own; it needs no restart and no kick:

```sql
UPDATE _lazyview SET rebuild = rebuild + 1 WHERE id = <definition id>;
-- or, when you store the name yourself (a `name` lazyview never overwrites):
UPDATE _lazyview SET rebuild = rebuild + 1 WHERE name = 'my_view';
```

* lazyview notices the new value on the binlog, rebuilds that one view — its other views are
  untouched — and swaps the table in, online, like any changed definition
  ([changes while running](#changes-while-running)): a pending request is a build, not a resume
  (`start`, [`src/engine/startup.rs`](../src/engine/startup.rs)), so the new table is filled from the source and the changes that arrive
  while it fills are applied before the swap. The swap rebuilds the chained views that read it.
* It is a counter, so a request is served exactly once: lazyview records the value it built from
  in its own `_lazyview_state.rebuild_served` ([`serve_rebuild`](../src/meta.rs)), and a request
  is pending while `rebuild <> rebuild_served` (`reload_definitions`, [`src/engine/slots.rs`](../src/engine/slots.rs); the compared value is the minimum `rebuild_served` over the view's current name and targets, [`served_sofar`](../src/engine/startup.rs)) — a difference, not
  a greater-than, so the counter never has to come back down. Lazyview never writes `rebuild`
  itself, so a request cannot be answered away or reset under you. A request made while lazyview is
  stopped is served by the next start.
* Ask with `rebuild = rebuild + 1`, never with `rebuild = 1`. Setting the same value twice asks
  for nothing, so a `SET rebuild = 1` on a view whose request was already served is a silent
  no-op. (The release before this one held a flag in place of the counter, `rebuild` as
  `TINYINT(1)`, and cleared it when the new table was live; the widening migration is
  in [`MIGRATIONS` and `ensure`](../src/meta.rs)).
* A rebuild that fails never takes the live table away: it keeps serving, and the build is retried
  with exponential backoff — 1 s, doubling, at most 64 s between two tries. When a server went away
  or stopped answering under the build (a restart of the source or of a target, a network cut), the
  view's row reads `building` with the reason in `last_error` and the engine logs it at WARN: the
  retry needs nobody. The ninth such failure in a row — three to four minutes of retries — puts the
  view in `error` with the reason in `last_error`, and the retries go on. Any other reason puts it
  there at once, except two that name no fault of the view or of an operator: a write or a swap of
  the build met a lock wait that expired (MySQL 1205, PostgreSQL 55P03, the shadow-table swap
  spending its bounded wait on the table's metadata lock —
  [`LAZYVIEW_SWAP_LOCK_WAIT_S`](configuration.md#tuning)), or this instance's writes are held by the
  leadership gate because another instance leads the view
  ([duplicate instances](operations.md#duplicate-instances-and-hot-standby)). Both leave the row at
  `building`, the first until the lock is free and the second until this instance holds the
  leadership lock, and `last_error` names which. Nothing resets the request, so the retry keeps
  working at the same counter value
  ([`retry_is_enough` and `OUTAGE_FAILURES`](../src/engine/state.rs),
  [`supervisor::backoff`](../src/supervisor.rs), [`is_leader_hold`](../src/engine/fence.rs)).
* `rebuild_served` is a column of lazyview's own `_lazyview_state`, and `rebuild` is a
  `BIGINT UNSIGNED` counter. Both arrive with `lazyview setup`, the run that holds the DDL rights
  ([the two runs](operations.md#the-two-runs)): the `MIGRATIONS` entries and the widening in `ensure` ([`src/meta.rs`](../src/meta.rs)). The operations run
  issues no DDL there: it checks the two through `information_schema` ([`verify`](../src/meta.rs)) and refuses to start with exit `2` (`main`, [`src/main.rs`](../src/main.rs)) until the setup
  run has run.
* **Upgrading from the release before this one:** the old single-shot request is served once. A `rebuild = 1` the previous
  version left unserved becomes pending, because a new `rebuild_served` row starts at `0`. After
  that, the flag form asks for nothing until the counter is bumped
  ([upgrading](upgrading.md#upgrading-from-v01-to-v02)).
* With the definitions in a schema of their own, run the statement there
  (`UPDATE lv_views._lazyview SET rebuild = rebuild + 1 WHERE id = …`, or connect with that
  schema): it is `LAZYVIEW_DEFINITIONS_DATABASE`
  ([definitions in a schema of their own](server-setup.md#definitions-in-a-schema-of-their-own)).

## The materialized table

* A real table (InnoDB on a MySQL-family target) with the view's name, in `LAZYVIEW_DATABASE` (and
  on each target). For an ordinary plan, column types are taken from the SELECT itself: lazyview
  creates a temporary view `_lv_probe_<hash>` on the source and reads its columns. A top-level
  `UNION ALL` branch plan probes both the whole union (`_lv_probe_v_<hash>`) and its generated
  branch SELECT (`_lv_probe_u_<hash>`).
* The table gets a real `PRIMARY KEY` (derived or declared by lazyview) only in the two shapes listed
  under [which view tables get a PRIMARY KEY](#which-view-tables-get-a-primary-key). A select/join
  view (no `GROUP BY`, no `DISTINCT`) that **joins tables has no key of its own, also a one-to-one
  join**: its first table's key columns can repeat when the join multiplies rows. When lazyview
  derives or declares no key, the server can add its own generated invisible key on a MySQL-family
  target that requires one, as described below.
* In an ordinary plan, only the `PRIMARY KEY` columns are declared `NOT NULL`; every other column
  is declared `NULL`, whatever the source column says. A `UNION ALL` layout additionally declares
  its hidden `_lv_branch` column `NOT NULL`.
* In an ordinary plan, a unit (see below) that is not selected is stored in hidden `INVISIBLE`
  columns `_lv_u0`, `_lv_u1`, … with an index. `SELECT *` does not return them. A top-level
  `UNION ALL` layout uses branch-scoped `_lv_b<branch>_u<i>` columns instead.
* Ordinary select/join views also keep the lineage of their rows: for each joined table whose rows
  map to units only through a lookup, its row key (its primary key or a `UNIQUE NOT NULL` key, or
  the whole row when it has no key and the values compare exactly) in hidden, indexed `INVISIBLE`
  columns `_lv_a<i>_pk<j>`. A change to such a row is traced to the materialized rows it was part of
  through them, also when its join partners changed at the same time. A `UNION ALL` layout uses
  `_lv_branch` and branch-scoped `_lv_b<branch>_a<alias>_pk<j>` lineage columns instead.
* lazyview never replaces or drops a table it did not create. If a table of that name already
  exists, the view goes into error: `refusing to replace existing base table … that lazyview does
  not manage`. Ownership is recorded in `_lazyview_state.managed`.

### Which view tables get a PRIMARY KEY

lazyview decides its own `PRIMARY KEY` once, when `CREATE TABLE` runs: it does not add or drop
that key later and never sends `ALTER … ADD/DROP PRIMARY KEY`, and a `PRIMARY KEY` declared for a
view that cannot carry one is refused
([the declared `PRIMARY KEY`](#the-declared-primary-key)). A `GROUP BY` (or `DISTINCT`) view gets
its `PRIMARY KEY` **with or without joins**: what it joins does not matter for a grouped view. A
select/join view (no `GROUP BY`, no `DISTINCT`) gets one only over exactly one table that has a key.
Only these two shapes get the view's own `PRIMARY KEY`, only a view lazyview
maintains incrementally (never a [full rebuild](#incremental-or-full), a single-row aggregate, a
top-N or a window without `PARTITION BY`), and only when every unit column (see below) is selected,
`NOT NULL`, not `TEXT`, `BLOB` or `JSON`, and the whole key fits the index budget of the view's
targets. The server-generated key that a key-requiring MySQL-family target can add is separate;
see below.

| the view | its `PRIMARY KEY` (the unit) is |
|---|---|
| `GROUP BY` (or `DISTINCT`), without window functions | the `GROUP BY` columns — for `DISTINCT`, the selected columns — **reduced** to a source key among them that determines the rest (below) |
| a select/join view over **one** table that has a row key | that table's primary key, or, when it has no primary key, its shortest `UNIQUE NOT NULL` key (by column count) |

The unit of a grouped view is the `GROUP BY` list with a column dropped whenever the rest of the
list already determines it — through the query's own equalities and a whole `PRIMARY KEY` or
`UNIQUE` `NOT NULL` key of a source table, which is the "source key that determines them" of [what
makes a view incremental](#what-makes-a-view-incremental). So the key is the reduced unit and can
be narrower than the `GROUP BY` (or, for `DISTINCT`, the selected) list: over `customers` with
`PRIMARY KEY (id)`, `GROUP BY c.id, c.name` gives `PRIMARY KEY (id)`, and
`SELECT DISTINCT code, note, s FROM skus` over a `skus` whose unique key is `code` gives
`PRIMARY KEY (code)` — `note` and `s` add nothing, `code` identifies their rows. And when the
reduced key is not one of the selected columns — a `GROUP BY` column the SELECT list never names, as
in `SELECT COUNT(*) AS n FROM items GROUP BY cat_id` — the table has no `PRIMARY KEY` of its own
at all (every unit column has to be selected for one): the key is kept in the hidden
`_lv_u*` columns and `_lv_row` is the unique index over them. This reduction applies to grouped,
`DISTINCT` and partitioned-window units; a single-table select/join unit is not reduced by another
unique key.

Every other view — a **select/join view (no `GROUP BY`, no `DISTINCT`) that joins tables, also
a one-to-one join**, a view with a window function, a select/join view whose table has no key —
has no `PRIMARY KEY` of its own. For an ordinary plan with row identity, what identifies and
indexes its rows is then the unique index `_lv_row` over the columns no two rows agree on: the unit
columns, plus for such a join view the hidden lineage columns `_lv_a<i>_pk<j>` (above) — so the
first table's key columns of the join are **not** a key, they repeat when the join multiplies rows.
A grouped view (`DISTINCT` included) whose unit
columns are nullable gets no `PRIMARY KEY` of its own either — the common hit of the `NOT NULL`
condition, for example a nullable `GROUP BY` column — but one row per unit still holds there, so
`_lv_row` covers exactly its unit columns; a grouped view never needs the lineage columns to identify a
row. When `_lv_row` cannot be built (for example the key is too long, wider than 16 columns, or
holds a column indexable only by a prefix), the table gets the plain index `_lv_unit` over a
leading part of the unit instead; a view whose rows have no identity at all (a window function,
or a select/join view over a table without a key) gets only `_lv_unit`.

A top-level `UNION ALL` branch-plan view is keyless by design: its common layout has no unit or
`PRIMARY KEY` and uses `_lv_branch` with per-branch non-unique `_lv_unit_b<branch>` indexes. It
therefore follows the
no-key `WARN` and, on a key-requiring MySQL-family target, the GIPK/refusal rules below; branch
keys do not turn the common union table into a primary-keyed table. For a tool reading that table,
use those branch indexes rather than the ordinary `_lv_row` / `_lv_unit` fallback.

```sql
-- grouped over a join: PRIMARY KEY (id). The join is no obstacle, id is NOT NULL, and the key is
-- the REDUCED unit: GROUP BY c.id, c.name, where c.id (customers' key) already determines c.name
CREATE VIEW v_cust AS SELECT c.id, c.name, COUNT(*) AS n FROM orders o
  JOIN customers c ON c.id = o.customer_id GROUP BY c.id, c.name;

-- select over a join: no PRIMARY KEY of its own — a join can multiply rows, so the first table's
-- key is never treated as one; the unique _lv_row (id, _lv_a1_pk0) identifies a row
-- instead
CREATE VIEW v_orders AS SELECT o.id, c.name FROM orders o
  JOIN customers c ON c.id = o.cust_id;
```

For a tool that looks for the key of a view's table: take the `PRIMARY KEY` where the table has
one (unless it is the server's generated invisible key, normally `my_row_id`, below), else
`_lv_row`, else `_lv_unit`, and ignore the other `_lv_*` columns; a key that is not
selected lives in the hidden `_lv_u*` columns. Read that key off the table itself —
`information_schema.STATISTICS` is where the engine's own tests read it — and never derive it from
the `GROUP BY` or `DISTINCT` list of the definition: the key is a reduced subset of that list, and
it can sit in hidden columns the list never mentions. The same rule decides a PostgreSQL target's
table, with the same `NOT NULL` placement; there the engine indexes are separate statements and
carry the view's name in front, because index names are schema-wide: `{view}_pkey`, `{view}_lv_row`,
`{view}_lv_unit` (the MySQL family omits the unit index when `_lv_row` was built, the PostgreSQL
one keeps both).

**A view without a primary key of its own is told so.** When lazyview first learns the layout
during a build or resume and the resulting table has no `PRIMARY KEY` of its own (derived or
declared), it logs one `WARN` for that view per engine run (normally once per process; a restart can
warn again).
The line starts `the view's table gets no primary key`, says lazyview cannot derive one and the view
declares none, names the view as `view=...`, and gives the fixes above: select the source key of a
single keyed table, or `GROUP BY` / `DISTINCT` the columns its rows are unique by; the view may then
also declare that key. This warning is independent of whether a target requires a key. On
a target that does not require one, the view continues as before; the warning is not a fault.

**A target that requires a primary key.** For a keyless table, lazyview checks the target when it
builds the view's table and when it resumes one. Group Replication (the `group_replication` plugin
is active), `sql_require_primary_key = ON`, and MariaDB's `innodb_force_primary_key = ON` can require
a key. Group Replication refuses writes to a table with neither a primary key nor a qualifying
`NOT NULL` unique key (`ERROR 3098`); the two settings can refuse a keyless `CREATE TABLE`
(`ERROR 3750` and `ERROR 1173`, respectively).

Where the server has `sql_generate_invisible_primary_key` (MySQL 8.0.30 and later), lazyview turns
it on for the session for that one `CREATE TABLE` and turns it off again; where it is already on,
lazyview sets nothing. The server adds `my_row_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT INVISIBLE`
as the first column and makes it the `PRIMARY KEY`. It is not a column of the view's layout, and its
invisibility keeps it out of `SELECT *`; lazyview's row reads and writes use the view's own columns.

If the account cannot enable that session variable, the server's `ERROR 1227` becomes one refusal
naming the view and the fix: `GRANT SESSION_VARIABLES_ADMIN ON *.* TO '<account>'@'<host>'`, or
turn the variable on for the whole server with `SET PERSIST sql_generate_invisible_primary_key = ON`.
If the server has no `sql_generate_invisible_primary_key`, lazyview refuses the view on that target
instead, naming the requirement and the ways to give the view a key. A refused view's state row on that target
is `error`, with the reason in `last_error`; other views and any healthy targets continue. lazyview
does not put the refusal back on the ordinary retry/backoff path. After fixing the cause with the
privilege, server-setting, or view-definition changes above, a restart tries the view again during
startup.

On resume, lazyview recognizes the server's key for a keyless layout by its catalog shape, not by
its name alone: it is the first column, `bigint unsigned`, `information_schema.COLUMNS.EXTRA`
contains both `INVISIBLE` and `auto_increment`, and it is the sole column of the `PRIMARY` key in
`information_schema.STATISTICS`. A user column called `my_row_id` with a different shape is not
skipped; another name with that exact shape is recognized. A view column with that name is not
renamed by lazyview; where GIPK is available and the target requires a key, the server decides whether
it can add its key, and a server `ERROR 3750` or `4108` is reported as the view's refusal.

When the startup resume check finds an existing table that predates this behavior and has no
`PRIMARY KEY` on a target that now requires one, it refuses the keyless view rather than implicitly
rebuilding it, provided the server exposes the catalog metadata needed for that check. Where
GIPK is available, the error gives this explicit migration:

```sql
ALTER TABLE <table>
  ADD COLUMN my_row_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT INVISIBLE PRIMARY KEY FIRST;
```

Where the server has no GIPK, it instead tells you to give the view a key as above. Other views
continue. The resume check relies on the
server's catalog metadata; if GIPK is hidden from `information_schema`, lazyview cannot perform that
metadata check.

### JSON values

On MySQL and Percona a `JSON` column of the materialized table holds the value the server
stores for the JSON text the view returns. The server parses that text: integers stay integers,
every other number becomes a `DOUBLE`, and object keys are sorted. JSON copied from a `JSON`
column of a source table is unchanged, because it was parsed the same way when it was stored.

A `DECIMAL` inside a JSON value the view computes is different. `JSON_ARRAYAGG(amount)`,
`JSON_OBJECTAGG(k, amount)`, `JSON_OBJECT('sum', SUM(amount))` and `CAST(amount AS JSON)` keep
the `DECIMAL` while the value stays inside the server, but no client can write it back as one.
The materialized table stores it as a `DOUBLE`:

| the view returns | the materialized table holds |
|---|---|
| `[10.00, 20.50]` | `[10.0, 20.5]` |
| `{"sum": 30.50}` | `{"sum": 30.5}` |
| `12345678901234567890.1234567890` | `1.2345678901234567e19` |

The values are numerically equal, and JSON comparisons (`=`, `JSON_CONTAINS`, `GROUP BY`) treat
them as equal, but the text differs (`->>` returns `10.0`). Precision beyond a `DOUBLE`'s 15-17
significant digits is lost. To keep the exact decimal text, select it as a string instead, for
example `GROUP_CONCAT(amount)` or `CAST(amount AS CHAR)` inside `JSON_ARRAYAGG`.

lazyview compares JSON columns by the value the server stores, so such a view does not rewrite
its rows on every refresh. On MariaDB `JSON` is a `LONGTEXT` alias: the text is stored exactly
as the view returns it, and it is compared as text.

## Incremental or full

Each definition is classified when it is parsed, before anything is built. The result is in
`_lazyview_state` and `_lazyview_overview`, in the `building` log line (`mode=…`) and in the
`LAZYVIEW_SYNC=false` output. The log uses longer names: `incremental (select/join)`,
`incremental (grouped)`, `incremental (single-row aggregate)` and `full rebuild (<reason>)`.

Right after the `INSERT`, `state`, `mode` and `detail` are NULL in `_lazyview_overview` until
lazyview picks the row up from the binlog (a fraction of a second). Resumed views keep the values
written by the version that built them (see [upgrading](operations.md#upgrading)).

```sql
SELECT name, target, state, mode, detail FROM _lazyview_overview;
```

| `mode` | `detail` | how it is maintained |
|---|---|---|
| `incremental` | `spj` | select / join (also with subqueries, CTEs, derived tables and `ORDER BY` without `LIMIT`, where the analyzer can merge them). Unit: the first table's primary key or `UNIQUE NOT NULL` key, or, for a first table without a row key, its referenced columns whose binlog values compare exactly; no exact column means full. Only changed units are re-read; with a [row key](internals.md) only their rows that differ are written, otherwise the changed units are rewritten as multisets: new copies first, then surplus old copies deleted by value, with each delete capped at the surplus copies it removes (see [internals](internals.md)) |
| `incremental` | `grouped` | `GROUP BY`, `DISTINCT` (unit: the row, or a source key that determines it) and window functions with `PARTITION BY` (unit: the partition, reduced by keys like GROUP BY). Only changed groups are recomputed |
| `incremental` | `global` | aggregates without `GROUP BY` (a single row), top-N (`ORDER BY … LIMIT n`) and windows without `PARTITION BY`. One unit, recomputed with one query per batch when a source changes |
| `full` | the reason (see below) | rebuilt completely into a shadow table and swapped in, at most once per `LAZYVIEW_FULL_REFRESH_MS` |
| `unknown` | NULL | the definition could not be planned (for example it reads a lazyview metadata table or names a schema-qualified view). `LAZYVIEW_SYNC=false` still reports such a definition as invalid |

A plain top-level `UNION ALL` chain is incremental as branch plans, not as one ordinary select/join
unit: its state detail is `union all: <branch modes>`, its access route is `viewplan (branch plans)`,
and its occurrences are branch-qualified. A referenced `UNION ALL` inside a CTE or derived table,
or another shape the top-level branch planner cannot split, remains full with the reason below.

A view in state `error` keeps the `mode` and `detail` of its plan, also when the definition is
fine and only the build failed (a missing table, a name clash, a server error), so `mode = 'full'`
also lists broken views. Filter with `state <> 'error'` (see [metadata tables](#metadata-tables)).

### What makes a view incremental

lazyview keeps a view incremental whenever a change to a source row can be traced to the output
rows it affects. That covers:

* select / join views over any number of tables (`JOIN`, `LEFT JOIN`, a leading `RIGHT JOIN`,
  `NATURAL` when its rewrite applies, `STRAIGHT_JOIN`, `USING`, comma joins), including tables
  without a primary key when the first table has a row key or exact-comparable referenced columns;
  the join forms and their full-mode exceptions are below;
* `GROUP BY` and aggregates (`COUNT(DISTINCT …)`, `GROUP_CONCAT`, `HAVING` included);
* `DISTINCT` (it groups by the selected columns, or by a source key that determines them);
* subqueries: `IN`, `NOT IN`, `EXISTS`, `NOT EXISTS` and comparisons against them (semi-joins and
  anti-joins), also over joined subqueries;
* CTEs (non-recursive) and derived tables, where they can be merged into the outer query;
* `JSON` columns as `GROUP BY` keys (a JSON value computed by a function is full, see below);
* window functions (the unit is the `PARTITION BY` group; without it the whole window is
  recomputed) and top-N (`ORDER BY … LIMIT n`: the `ORDER BY` columns count as read columns, so
  changing one that is not selected is noticed too);
* generated columns: `STORED` ones are plain columns; a `VIRTUAL` one is replaced by its
  expression, with the column keeping its name, when that expression can be read and converted
  exactly (otherwise the view is full with the column/type named);
* primary and unique keys, `NOT NULL` and column types come from the server's schema, so a key
  that is unique and not null lets lazyview trace a join without a lookup.

### What makes a view full

These constructs switch a view to `full`: no usable trace exists, or lazyview does not trace it
yet. `detail` shows the text in the first column.

| `detail` | example |
|---|---|
| `set operation (UNION/INTERSECT/EXCEPT)` | `SELECT … UNION SELECT …`, `INTERSECT`, `EXCEPT`; a plain top-level `UNION ALL` chain is instead maintained as branch plans |
| `UNION ALL … (needs branch plans)` | for example `WITH u AS (SELECT … UNION ALL …) SELECT … FROM u`; the top-level branch planner does not split this nested shape |
| `LIMIT without ORDER BY` | `… LIMIT 10` (which rows are returned is up to the server) |
| `recursive CTE `x`` | `WITH RECURSIVE x AS (…)` |
| `LATERAL derived table `x`` | `JOIN LATERAL (SELECT …) x` |
| `subquery` | a scalar subquery that is not a lookup by a whole key (`(SELECT name FROM t WHERE t.region = o.region)`) |
| ``correlated aggregate subquery in the SELECT list`` (or `… in the WHERE clause`, `uncorrelated …`) | `(SELECT COUNT(*) FROM orders o WHERE o.customer_id = c.id)` |
| `unsupported FROM item` | other FROM items, such as table functions |
| `MATCH ... AGAINST` | full-text search |
| `non-deterministic function <NAME>` | the family's clock, random, identity, sequence, advisory-lock, file and replication-wait functions (`NOW`, `SYSDATE`, `RAND`, `UUID`, `NEXTVAL`, `GET_LOCK`, `LOAD_FILE`, `MASTER_POS_WAIT`, …), per-connection values (`PS_CURRENT_THREAD_ID`, `PS_THREAD_ID`) and `ANY_VALUE`; also inside the `ORDER BY` of a top-N view |
| `unknown function <NAME>` | a scalar function or UDF not identified as a stored routine and not in the family's deterministic allow-list; lazyview does not assume it is deterministic |
| `GROUP BY modifiers (ROLLUP)` | `GROUP BY a WITH ROLLUP` |
| `GROUP BY ALL` | `GROUP BY ALL` (MySQL and MariaDB reject it: the view is in `error`) |
| `no FROM clause` | `SELECT 1` |
| ``table `t` contributes to every row (no join condition)`` | `FROM orders o JOIN regions r` without a condition, `CROSS JOIN` |
| ``first table `t` has no primary key`` | a first table without a primary key and without any column lazyview can compare exactly |
| `SELECT * over a USING or NATURAL join …` | in a shape the base-table chain expansion does not cover (for example a derived table in the chain); list the columns instead — the server coalesces the shared ones |
| ``unaliased column `…` reads a VIRTUAL generated column: give it an alias`` | a select item over a `VIRTUAL` column whose text is longer than 64 characters (or ends in a space or contains a newline) and has no `AS` alias |
| ``<TYPE> column `t`.`c` decides which rows match, but its binlog value cannot be compared with its SQL value`` | a filter or join on a column type whose binlog form differs from its SQL form |
| ``reads SQL view `v` `` | the definition reads a plain SQL view; lazyview watches the view's base tables |
| ``group key `…` is a JSON value computed by a function …`` | `GROUP BY JSON_EXTRACT(doc, '$.type')` (MariaDB compares it as JSON, its refresh filter as text); group by the `JSON` column itself or by `doc->>'$.type'` |
| `group key on the NULL side of a LEFT JOIN` | `… LEFT JOIN order_items i … GROUP BY i.order_id` (see [LEFT JOIN](#left-join)) |
| ``GROUP BY in CTE `c` joined to other tables`` (also `DISTINCT`, window, `ORDER BY … LIMIT`, in a CTE or derived table) | an aggregated CTE joined on columns that are not its group key |
| ``derived table `d` joins several tables on the NULL side of a LEFT JOIN`` (also an aggregate or window there) | `o LEFT JOIN (SELECT … FROM a JOIN b …) d ON …` |
| ``parenthesized join (…) that cannot be flattened into the FROM chain`` | `x LEFT JOIN (a JOIN b ON …) ON …` |
| ``ORDER BY … LIMIT over a UNION ALL`` | `(SELECT …) UNION ALL (SELECT …) ORDER BY total DESC LIMIT 5` |
| reasons naming an IN / EXISTS subquery (``IN subquery with an aggregate``, ``EXISTS subquery with LIMIT``, `… with an outer join`, …) | what inside the subquery keeps it from being a semi-join |

**Planned, still full today.** This reason names a missing piece of lazyview, not a limit of the
idea. The view is correct, only rebuilt instead of maintained:

| `detail` | example | waits for |
|---|---|---|
| reasons ending in `(needs branch plans)` | `WITH u AS (SELECT … UNION ALL …) SELECT … FROM u` | a branch-plan shape the top-level planner does not accept; plain top-level `UNION ALL` is already supported |

How full mode behaves:

* Any change to a table the view reads marks it stale, except an `UPDATE` that leaves every
  column the statement names unchanged. The rebuild runs the definition exactly as written
  (`ORDER BY` included) into `<name>__lv_new`, then swaps it in. The old table stays readable
  the whole time; `state` is `building` meanwhile.
* At most one rebuild of a view runs at a time. Changes during it schedule one more rebuild after
  it; they never restart it. A rebuild that fails is retried with exponential backoff (1 s,
  doubling, at most 64 s between two tries), or right away when a table it reads is altered,
  renamed or created.
* Rebuilds start at most once per `LAZYVIEW_FULL_REFRESH_MS` (default 60 s), measured from the
  start of the previous one. Under constant writes a full view is therefore up to about one
  interval plus one build behind. `0` rebuilds as soon as possible.
* At every start a view kept in `full` mode is built from a whole source read instead of resumed.
  The same applies when the last run kept its table in `full` mode but the current definition plans
  incrementally (for example, source DDL while lazyview was stopped). A normal resume start logs
  `kept in full mode: built from a whole read at the start, not resumed` once per view, and `/stats`
  `last_build.reason` records the start whole read.
* Between refresh slots, the saved resume position and `lazyview_applied_binlog_pos` do not wait for
  changes a maintained full-mode view defers to its refresh slot. The view's own `/stats` `since`
  shows that deferral, and `lazyview_views_applied_binlog_pos` shows the position every live view
  reflects. A build in flight or a frozen full-mode version still holds the saved position.
* Views are only refreshed when a source table changes, never because time passes. A view that
  filters on `NOW()` is not updated while its tables are idle.
* A rebuild runs the whole query, so keep full-mode views cheap, or remove the construct that
  makes them full: for example filter on a column instead of `NOW()`.

### Access plan

Every build logs the view's access plan (`route` and `fp` in the structured fields; the
EXPLAIN text in the message) one line after the existing `building` line. The EXPLAIN names,
per source table, how a changed row reaches the view's units (`direct` / `partial` / `lineage`
/ `hop` / `untraced` / `whole`), the view's unit expressions, and, per cascading foreign key, how the
parent's change reaches the child. For `SELECT i.id FROM items i`:

```
view db.item_ids route dedup fp 7bb4d534ec5b4ab6
id 0 `i`.`id` (output 0)
occ i db.items read (0) -> direct id = (0)
```

and for `SELECT i.id, k.name FROM items i JOIN kinds k ON k.id = i.kind_id`, where the joined
table's id is reached through the link (one hop):

```
view db.item_kind_names route dedup fp ef3c6e199471321c
id 0 `i`.`id` (output 0)
occ i db.items read (0, 1) -> direct id = (0)
occ k db.kinds read (0, 1) -> hop 0 = `i`.`kind_id` -> id[0] (2 tables)
```

The `route` is how the view's changes will be maintained: `dedup` (the row images give the
units straight away), `viewplan` (the view plan's refresh queries; the reason names the first
occurrence or cascade that cannot be derived from an image), `recompute` (a single row,
recomputed per batch) or `full` (rebuilt; the reason is the planner's). A live view on the
`dedup` route is maintained by the **dedup core**: a table's row events go to the targets that
read that table, each row is buffered as the exact ids it gives those targets, and a flush runs
the core's due items as the same refresh reads the view plan runs. A building version, and a plan
the core declines, stay on the view plan: `core_refusal` (`src/exec.rs`) declines a plan with a
cascade of any kind — a traced one, which the core cannot follow its parent's changes for, and
any cascade at all while the core lacks #167's replay-window fixes — and a plan whose occurrence
resolves its units through a hop, whose answers the core keeps in a cache a same-window partner
change cannot invalidate. Each refused definition is reported once while it stays refused, at
INFO, naming the view and the core's reason ([`rebuild_routes`](../src/engine/routes.rs)). A plain
top-level `UNION ALL` branch-plan view is the exception to the single-route description:
`AccessPlan::of` reports `viewplan (branch plans)`, with occurrences named `b<branch>:<alias>` and
branch-scoped plans, rather than one dedup-core route. `route` and `access` are also columns of
[`_lazyview_overview`](#metadata-tables); the plan comparison of the setup run is in
[configuration](configuration.md#behaviour).

The `hop` line (`hop <link columns> = <partner columns> -> id[<positions>] (<n> tables)`) says
the occurrence's id is read through `n - 1` link hops: `<partner columns>` are the chain's
columns the executor pins with the occurrence's link values. The hop SQL itself is logged at
debug level, one line per hop (`hop <view>.<alias>: SELECT DISTINCT …`). Views whose lookup
aliases all hop are on the `dedup` route; a refused hop keeps the alias's `lineage` /
`untraced` line, with the refusal as the why.

The `fp` token is a fingerprint of the EXPLAIN text: it changes only when an access path,
filter, read column, unit, cascade or route changes (a new binary may plan the same
definition differently; that is reported, not an error). The line grammar is in
[design-analyzer.md §10](design-analyzer.md#10-accessplan).

## Joins

* Supported incrementally: `JOIN` / `INNER JOIN`, `LEFT [OUTER] JOIN`, a leading `RIGHT [OUTER]
  JOIN` (rewritten to `LEFT JOIN`), `STRAIGHT_JOIN`, comma joins and `CROSS JOIN` with the condition
  in `WHERE`, and `USING (…)`. A `NATURAL` join over two base tables in the first join position is
  rewritten using their common columns; a `RIGHT`/`FULL` join that remains, or a `NATURAL` form the
  rewrite cannot cover, can be full (`RIGHT/FULL/other join` or `NATURAL join`).
* Over a single chain of base tables, unqualified `SELECT *` over `USING` or `NATURAL` is expanded
  in the server's order, including a leading `RIGHT JOIN`, so the columns do not have to be listed.
  Where that expansion does not cover the shape (for example a derived table in the chain), list
  the columns; the full reason is `SELECT * over a USING or NATURAL join …`.
* For select/join views, the first table in FROM is the anchor: its primary key is the unit, or its
  shortest `UNIQUE NOT NULL` key when it has no primary key. Without a row key, the referenced
  exact-comparable columns form a value unit; if there are none, the view is full. A multi-table
  select/join view does not get a `PRIMARY KEY` of its own (see [which view tables get a PRIMARY
  KEY](#which-view-tables-get-a-primary-key)).
* Equalities between columns (`i.order_id = o.id`) let lazyview map a changed row to its units
  straight from the binlog row, without a query. This needs columns of the same type family
  (integers with integers, decimals with decimals, strings with the same character set and
  collation). `TIMESTAMP`, `JSON`, `FLOAT`, `DOUBLE` and `YEAR` keys always use a lookup query.
* A changed row only counts for a table alias whose constant conditions it meets: `col = 5`,
  `col IN (2, 3, 4)` or `col <=> 1` on an integer column, in the `WHERE`, in an inner join's `ON`
  or in that alias's own `LEFT JOIN` condition, also through equalities (`a.kind = b.kind AND
  b.kind = 5` pins both). A key / value table joined once per key (`JOIN item_attr w ON
  w.item_id = i.id AND w.attr = 5`, `JOIN item_attr h ON h.item_id = i.id AND h.attr = 6`)
  therefore sends each changed value row only to the aliases of its own key, so a transaction
  that changes several values of one item stays a small incremental refresh.
* In a grouped view, a table joined to part of the group key (in a view grouped by `g.id, i.id`,
  a value table joined on `w.item_id = i.id`) is traced without a lookup query: its changed row
  refreshes every group with that `i.id`. The materialized table gets an index on that part of
  the key when its own key does not start with it.
* A join without any condition between a table and the rest (`FROM orders o JOIN regions r`,
  `CROSS JOIN`) makes the view full: every row of that table belongs to every output row.

### LEFT JOIN

The rows a LEFT JOIN adds with NULLs (NULL-extended rows) are traced too, so these are all
incremental: conditions on the NULL side such as `IS NULL`, `IFNULL()`, `COALESCE()` and `OR`, and
the anti-join

```sql
SELECT o.id FROM orders o LEFT JOIN customers c ON c.name = o.customer WHERE c.id IS NULL
```

The exception is a `GROUP BY` key taken from the NULL side: `… LEFT JOIN order_items i … GROUP BY
i.order_id` is full (`group key on the NULL side of a LEFT JOIN`).
Group by `o.id` instead:

```sql
SELECT o.id, COUNT(i.order_id) AS n
  FROM orders o LEFT JOIN order_items i ON i.order_id = o.id
 GROUP BY o.id
HAVING COUNT(i.order_id) = 0
```

`HAVING` is evaluated on refresh, so NULL-side columns are fine there.

## Foreign-key cascades

For MySQL 8.x, Percona 8.x and MariaDB, changes made by `ON DELETE` / `ON UPDATE` `CASCADE` or `SET NULL` are
done by the storage engine and never reach the binlog; lazyview therefore also watches the parent
tables of every table a view reads. MySQL 9.x/26.x with `innodb_native_foreign_keys=OFF` is
different: the server cascades at the SQL layer and logs the child rows, which lazyview can apply,
while its parent-derived route remains the fallback. In the storage-engine case, **a cascade child
delete is not a logged row delete**: lazyview derives it from the parent's logged row image and the
plan's cascade route. The derivation needs a traceable
route — directly through the view's unit or join, through a traced/derived route, or through the
cascade cache when the child has a primary or `NOT NULL` unique key and the foreign key is compared
by equality — and the parent image must be `FULL` with every column that route reads. An untraced
route uses the cascade cache when it can keep the child; a cache-budget gap instead uses the
bounded name read or the in-place refresh described below. An `EXISTS`
child not correlated on the foreign key can make the view full. Thus
the view rows are maintained without waiting for a child row event,
only under those route and image conditions.

* If the view's unit is the foreign-key column (grouped by `order_id`, or joined
  `i.order_id = o.id`), the affected units come from the parent's binlog row. The same holds for
  part of the unit: in a view grouped by `g.id, i.item_id`, a child joined on `item_id` is
  refreshed for the groups with the parent's key.
* If the view joins the parent on the foreign key (`JOIN customers c ON c.id = a.customer_id`),
  the rows a cascade changes are found through the parent's row as well, also over several
  levels (groups → parents → children) when every level is joined. The parent may also be read
  through part of the group key.
* A child that the view pins to some foreign-key values (`JOIN item_attr w ON w.item_id = i.id
  AND w.attr = 5`, with `attr` referencing a definitions table) is only affected by those parent
  rows: deleting or renumbering any other parent row changes nothing in the view. Deleting or
  renumbering a pinned parent row refreshes exactly the rows that hold such children: the
  materialized table keeps a hidden column per pinned value (`_lv_c<k>`, a count per group or the
  child's key value per row) that names them. In a grouped view with `HAVING` this needs the child
  inner-joined and pinned to one value; otherwise the pinned rows go through the cascade cache
  (below), while every other parent row still changes nothing. This holds wherever every alias of
  the child is pinned on the foreign-key column, also when the view cannot follow the pinned rows
  from the parent's row.
* These routes read the parent's row image, so what a short image costs depends on how short it
  is. An image that leaves a stored column of the parent out is never read at all: the engine
  refuses the whole rows event and refreshes the views that read the table from the source, as for
  any short image ([server setup](server-setup.md#a-session-that-writes-short-row-images)). An
  image that carries every column up to the last stored one but not the whole row (a trailing
  VIRTUAL generated column left out) the derivation cannot use either: its safety net is a rebuild
  of the view, with a warning naming the parent.
* Through a `LEFT JOIN` with the parent on the NULL side, the parent is traced only when the join
  condition is the foreign-key equality and nothing else (`LEFT JOIN customers c ON c.id =
  a.customer_id`, or `USING`). With any other condition (`… ON c.id = a.customer_id AND
  c.active = 1`), a child row whose parent fails it stays in the view without its parent, so the
  parent's row does not lead to it: the cascade cache follows such a view (below); where it
  cannot keep the child, such a view is rebuilt as described below.
* A child read only in an `IN` / `EXISTS` subquery is handled the same way: correlated on the
  view's unit through the foreign-key column (`WHERE EXISTS (SELECT 1 FROM kids k WHERE k.par_id =
  p.id)`), the parent's row gives the units; otherwise the view is full (``EXISTS subquery over
  `kids`: the units a cascade from `pars` changes are not known``).
* Otherwise the **cascade cache** follows the cascade: when the child table has a primary or
  NOT NULL unique key and the foreign key is compared by equality, lazyview keeps the child rows
  the view can read (their key, their foreign-key value and the columns its routes take values
  from; only rows some alias's filters keep) in memory. It seeds them from the source when the
  view is built and when lazyview starts, and keeps them current from the child's own row
  changes. A delete or key update on the parent takes the rows kept under the old key and
  replays them as the deletes, or foreign-key updates, the storage engine made: every way the
  view reads that table (units, lookups, further cascades) follows them as logged changes, and
  only the affected rows are refreshed.
* That cache's memory is **one byte budget for the whole process**, not one per view or per live
  version: half a hold of `LAZYVIEW_MEMORY_BUDGET_BYTES` (`U / 8`, `U` being the total less its
  reserve), one pot every view and every live version of it draws from, so the number of cascade
  views does not scale what the process holds there. A child row that would take the aggregate past
  the pot is not kept (nothing already kept is evicted, which is why the pot reads at its budget
  plus one row) and the route is latched as a **budget gap**: from then on a parent change on that
  route does not trust the cache — it names the units from the materialized table where the route
  can (a cascade `DELETE` whose foreign key the view projects as a bare column), else it refreshes
  the whole view in place. Correct either way, and slower; never a rebuild. The pot is first-come,
  so one view over a large child table can fill it and leave the views that come after keeping
  nothing new; the latch heals when the route is seeded again (a build of the view). What it costs
  this view is counted per view (`cascade_budget_decisions` in
  [/stats](operations.md#per-view-update-statistics)) and [metrics](operations.md#metrics) says how
  to read the pot itself. The remedy is more memory to the process ([performance](performance.md#memory-what-is-bounded-and-by-what)), or fewer views whose cascade the
  plan cannot trace through the parent's row.
* Where the cache cannot keep the child — no primary or NOT NULL unique key, or a foreign key
  compared by collation or type conversion — a delete or key update on the parent triggers an
  online rebuild of the view (at most once per `LAZYVIEW_FULL_REFRESH_MS`, never more than one at
  a time). lazyview logs a warning when such a view is created (with the `reasons` that apply):
  `reads a child of a cascading foreign key whose units cannot be derived from the parent`. Group
  or join by the foreign-key column to avoid the rebuilds.
* After a restart the cache is re-seeded from the source before the binlog is read again. A
  parent delete or key update whose event was logged before that seed may miss the child changes
  in between: each such event is counted (`cascade_gaps` in
  [/stats](operations.md#per-view-update-statistics)) and warned about at most once a minute;
  there is no recovery, and the rows heal on their next change.

Changes that arrive while a view is being built are kept, however many, and applied to the new
table before it is swapped in; they never cause a rebuild. If the changes buffered for all views
being built exceed their byte budget (the build hold, derived from
[`LAZYVIEW_MEMORY_BUDGET_BYTES`](configuration.md#concurrent-refreshes); 256 MiB where nothing
derives it), lazyview stops reading the binlog until a build is applied (a warning;
`binlog_backpressure`): every view lags meanwhile. The changes buffered for one **behind target's**
whole-view catch-up are a separate, smaller budget and never pause the reader: past it the largest
attempts are dropped, the target keeps its whole-view debt and asks again at its own connect backoff
(`lag_over_budget`, a warning naming the view and the target —
[metrics](operations.md#metrics)).

## XA transactions

Rows of an XA transaction are held back until `XA COMMIT`, including a commit from another session
after the preparing session disconnected, and `XA COMMIT … ONE PHASE`. `XA ROLLBACK` discards
them. Prepared but unresolved XA data never appears in a view. Its rows are kept so that the commit
can apply them again: the rows of the tables the views read (the transaction's own changes) and, for
the case of a view *defined* while the transaction is prepared, the rows of tables no view reads yet.
Everything the unresolved transactions keep — the open one plus every prepared one — shares one byte
budget, the XA hold (derived from
[`LAZYVIEW_MEMORY_BUDGET_BYTES`](configuration.md#concurrent-refreshes); 256 MiB where nothing
derives it, [performance](performance.md#memory-what-is-bounded-and-by-what)). Past it nothing more
is kept at all, and the prepared transaction that has waited longest gives up what it holds once it
is past [`LAZYVIEW_XA_HOLD_WAIT_MS`](configuration.md#concurrent-refreshes), so the kept rows cannot
pass the memory the process was given however long a session keeps a transaction prepared. What the
given-up rows cost depends on who needed them: a view that already read the table takes **one
whole-view refresh** at the commit — a refresh, never a rebuild of the view's table — and only a
version that was still being built when the rows went up pays a rebuild, which is the shape of a view
*defined* while the transaction was prepared: its build read the source without them. A warning names
the table and the transaction's xid where the rows were refused, and
`lazyview_xa_rows_dropped_total` with `lazyview_xa_txn_shed_total` count what the bound gave up
([metrics](operations.md#metrics)). Reading the binlog is **never** paused for a prepared transaction:
with no room left the rows simply are not kept, so `binlog_backpressure` says nothing about this
bound. The saved position does keep waiting for an unresolved prepared transaction (lazyview never
saves a position inside an open `XA PREPARE`), so a restart before the refresh lands re-reads the
transaction and its rows are applied as the transaction's own; one prepared for over an hour stops
holding the position back and logs that. If it still sees an `XA COMMIT` for a transaction prepared
before the current run, it logs a warning and rebuilds all views.

## Chained views

A view may read another lazyview table, for example a daily summary over `order_totals`. Only the
source's binlog is read, so the upstream view must be materialized on target `source`. Otherwise
the definition fails with ``chained views need the upstream view on target `source` ``. When the
upstream view is rebuilt and swapped, its dependent views are rebuilt online too.

The upstream may be defined in the same transaction, or after the dependent view. Until the
upstream table is live, the dependent view has `state = 'waiting'` (``waiting for upstream view
`x` to be built``); it is built as soon as the upstream is swapped in. While the upstream view is
in error, the dependent view is in `error` too, with ``upstream view `x` is in error: <its
error>`` in `last_error` (also further down a chain of views). It goes back to `waiting` when the
upstream is built again, and is built once the upstream is live.

### Freshness positions and chained waits

For a healthy, non-error **incremental first-level view** (one reading source tables, not a view
reading another lazyview table; including a single-row/global recompute), a saved
`_lazyview_status` position X is a freshness boundary: every change to a source table that the view
reads before X has been applied to that view's table on every target that is neither shed nor in
`error`. The save floor
also waits for changes still owed to a table, dedup ids, lookup images, behind-target debt, builds
in flight and unresolved XA transactions.

This is not a guarantee for:

* a view or an individual target in `error` (a whole view in `error` also does not hold the
  position);
* a target that has been shed (its kept debt no longer holds X; it is owed a catch-up build and is
  not current until that build lands); or
* a `full`-mode view, whose refresh/rebuild schedule is controlled by `LAZYVIEW_FULL_REFRESH_MS`
  (default 60 s). Do not use X as its freshness proof; inspect `_lazyview_state.refreshed_at` and
  the target state instead.

For a chain, X covers only the first level. The upstream view's writes are new transactions on the
source, logged after the changes that caused them, so a dependent view need not have their effect at
X. The protocol is one P wait followed by one Q wait per chained level:

1. After your commit, read its binlog position P from the source (`SHOW BINARY LOG STATUS` on
   MySQL 8.4+/9.x, or `SHOW MASTER STATUS` on MariaDB/older MySQL), immediately on the same
   connection.
2. Wait until the `_lazyview_status` row for your `LAZYVIEW_INSTANCE_ID` has
   `(binlog_file, binlog_pos) >= P`, comparing the file name first and then the position. The first
   level now has your change, subject to the exceptions above.
3. Read the source's current position Q. The upstream writes for everything through P were
   committed before a save at X >= P could complete, so they are before Q.
4. Wait until the status is >= Q. The first chained level now has your change. Repeat steps 3–4
   once for each further level.

The status row is saved on the position-persist cadence (`LAZYVIEW_POSITION_PERSIST_MS`, default
5000 ms), so each wait can include that interval plus processing. A level in `error`, shed or full
mode needs its own freshness check rather than another blind wait.

A plain SQL view (`CREATE VIEW` run directly on the server) can also be a source. It has no binlog
rows of its own, so lazyview watches its base tables and maintains the view in full mode.

## Targets: one source, many servers

`_lazyview.targets` is a comma-separated list of target names. `NULL` or empty means `source`, the
server whose binlog is read. Targets are configured with `LAZYVIEW_TARGET_<NAME>_*` (see
[configuration](configuration.md#targets)).

```sql
INSERT INTO _lazyview (name, definition, targets) VALUES
 ('order_totals', 'SELECT o.id, SUM(i.qty * i.price) AS total FROM orders o LEFT JOIN order_items i ON i.order_id = o.id GROUP BY o.id',
  'source,analytics');
```

* Sources are read once per batch. The result is compared and written to each target
  separately, in the target's schema.
* An unknown target name puts the view in error: `unknown target`.
* A target that is down or slow does not hold up the others. A single write round trip is capped
  by `LAZYVIEW_TARGET_TIMEOUT_MS`.
* A build or swap of one target is never given up on for being slow. Each of its statements runs
  for as long as the target answers a connection of its own, opened every
  `LAZYVIEW_TARGET_TIMEOUT_MS`: one that gets through the 10 s connect bound means the target is
  only busy (a starved link, a metadata-lock wait, an index built on a large shadow table) and the
  statement runs on. A target that answers nothing fails that build alone: the engine logs
  `build failed on this target` or `swap failed on this target` at WARN, naming the view and the
  target, and the view goes live on the targets that answer. What that one target owes is then the
  same debt any behind target has: a maintained `full`-mode target catches up the whole view on
  its own streamed build, and any other is reported down and rebuilt once it answers again
  ([metrics](operations.md#metrics)). Each failure is that target's alone.
* A view has one build at a time, and a target owed the whole view gets a catch-up build of its own:
  owed everything because its kept keys reached the lag deadline, because the change could not be
  traced to keys so the view was rebuilt on the answering targets anyway, because the view went live
  with a new version while the target was behind, so it had no part in that swap, or because resume
  did not find it live at the start. That build asks the target for a connection first, on a task
  outside the build slot, and takes the slot only once the target has answered — so a target that
  accepts no connection holds nothing up, and the view's other targets are rebuilt while its connect
  is still pending. A silent target is asked again on the attempt's own growing backoff; an answer
  that arrives while another build of the view holds the slot is kept and goes next, so there is
  still one build per view at a time. Nothing is configured or counted for it — no setting, no
  metric — and the one visible difference is the state row: a target that was never built keeps
  `error` in `_lazyview_state` while it stays down, where it used to read `building` for the length of
  every attempt. The start is the exception — a target resume did not find live is marked `building`
  there until its first attempt has ended.
* The online pass that converges a view's declared indexes follows the same rule. Each of its
  statements on a target — the read of the table's index set, and each online `CREATE INDEX` or
  `DROP INDEX` — runs for as long as the target answers a connection of its own, opened every
  `LAZYVIEW_TARGET_TIMEOUT_MS`, so an index built on a large table is waited for. A target that
  answers nothing ends only its own turn of the pass: the engine logs `declared index reconcile got
  no answer, retrying in …` at WARN, naming the view and the target, the target's `pending_indexes`
  record keeps naming what it owes, and the pass is tried again on its backoff. Every other target
  and every other view keeps being maintained meanwhile ([declared indexes](#declared-indexes)).
* A build's reads of its source follow the same rule. While one of the build's source round trips
  waits — the `SELECT` that fills the new table and each of its chunks, the probe, the cascade seed,
  the read-endpoint position wait — the engine opens a connection of its own to the source every
  `LAZYVIEW_TARGET_TIMEOUT_MS`; one that gets through the 10 s connect bound means the source is only
  busy and the read runs on. A source that answers nothing fails the whole build, since every target
  needs its rows: the engine logs `build failed: the source read stopped after N row(s): the peer
  stopped answering …` at WARN, the view's row reads `building` with that reason while its live
  table goes on serving (a view that has no live table yet reads `error`), and the build is
  retried with backoff once the source answers again.
* The catch-up after a build follows the same rule. It applies the changes buffered while the build
  ran on a source connection of its own, and while one of its round trips there waits — a lookup
  that names the units those changes moved, or the position read that closes them — the engine
  opens a connection of its own to the source every `LAZYVIEW_TARGET_TIMEOUT_MS`; one that gets
  through the 10 s connect bound means the source is only busy and the read runs on. A source that
  answers nothing fails that catch-up. The binlog loop takes its report in once the source answers
  again (the flush that reads it checks visibility on the source first), and then the catch-up
  fails the way any failed catch-up does: the engine logs ``applying the changes buffered during
  the build of `<view>`: … the peer stopped answering while a long statement ran …`` and the
  version that never served is built again with backoff; that build reads the changes the catch-up
  held from the source, so none is lost. While the view's live table goes on serving — a rebuild or
  a changed definition of a view that serves — that line is a WARN and the row reads `building`
  with the reason; for a view with no live table yet (its first build) it is an ERROR and the row
  reads `error`. Nothing
  else is failed for it: the loop's own source connection is not replaced, and the other views are
  not touched.
* The engine's own work on the source follows the same rule. While one of the binlog loop's round
  trips to the source waits — a flush's reads and its visibility fence, the catalog and position
  reads of a re-plan, the loop's 30 s `DO 1` ping, the start checks, the resume seed — the engine
  opens a connection of its own to the source every `LAZYVIEW_TARGET_TIMEOUT_MS`; one that gets
  through the 10 s connect bound means the source is only busy and the statement runs on. A source
  that answers nothing fails that statement: the view's refresh is logged `refresh failed: … the
  peer stopped answering while a long statement ran …` at WARN and retried with backoff, and the
  loop replaces its source connection on its next turn (`reconnected to source database` at INFO,
  or `source database still unreachable` at WARN, then again every 30 s while the silence lasts).
  An endpoint that refuses connects outright is held by the same rule and the same ladder: the
  query role's connects belong to one policy — `Engine::src_heal` holds them to `Policy::CONNECT`
  ([`src/supervisor.rs`](../src/supervisor.rs)), 1 s doubling to 30 s and jittered, priced at
  [health endpoints](operations.md#health-endpoints) — so an outage costs one WARN and then one
  line per 30 s rather than one line per turn of the flush loop, and the loop waits out the hold
  without losing its beat (#845: 2 949 connects and 2 949 WARN lines in 33 s was what no policy
  meant; the case that pins it is `reg_unreachable_source_lets_the_flush_sleep` in
  [`tests/regressions/availability.rs`](../tests/regressions/availability.rs)).
  What the view owes stays buffered meanwhile and the loop keeps running — it still answers
  [`/livez`](operations.md#health-endpoints), stops when asked, and picks up where it was once the
  source answers again, with no restart.
* The metadata connection follows the same rule. It is the connection that reads `_lazyview` and
  writes `_lazyview_state` and `_lazyview_status`, and each of its round trips — a position save, a
  `_lazyview_state` write, a read of `_lazyview`, the checks a start makes of lazyview's own tables —
  runs for as long as that endpoint answers a connection of its own, opened every
  `LAZYVIEW_TARGET_TIMEOUT_MS`, within the 10 s connect bound. An endpoint that answers nothing ends
  the statement within one `LAZYVIEW_TARGET_TIMEOUT_MS` plus that bound: the loop logs `saving the
  binlog position: the peer stopped answering while a long statement ran …; reconnecting` at WARN
  (the words name whichever statement it was) and gives that connection up, because a late answer to
  it would be read as the answer to the next one. A start whose own checks of those tables are ended
  this way fails the start, which whoever supervises the process runs again. Nothing goes on the
  given-up connection — every round trip on it answers `not sent: …` at WARN — until the next
  position save or definitions read opens a new one (`metadata connection re-established` at INFO,
  `metadata connection still unreachable` at WARN, asked again at the save after it). A flush writes
  its refreshes to the targets before the save of its position, so the views keep being maintained
  while the endpoint is silent, every save attempt
  paying one connect bound for that new connection; the first save that gets through writes the
  position the loop has reached, so the saved position only catches up, and a restart in between
  re-applies what was applied since the last saved position, which gives the same result
  ([restart and resume](operations.md#restart-and-resume)). A silent endpoint cannot prove the
  leadership lock either, because the lock's own session lives on that same endpoint: then the engine
  holds these writes and waits for the lock's next beat instead of reconnecting, as it does whenever
  the lock is unproven.
* A target that answers nothing while a start checks whether its table can be resumed is not
  resumed: it is built once it answers (`the resume check got no answer from the target` at WARN),
  the path an unreachable target already takes.
* Changing `targets` builds the view on the new targets, then drops it from the removed ones
  (`LAZYVIEW_DROP_REMOVED`, on by default).
  This holds for a target that is behind as well: its table and its state row go once the new
  version is live. If that target does not answer at the moment of the swap, its table stays where
  it is and one warning names it (`dropping <view>@<target>: …`), while its state row goes — so a
  table an unreachable target left behind is a leftover to delete by hand, not a view still
  maintained (`drop_owned`, [`src/engine/slots.rs`](../src/engine/slots.rs)).

## Changes while running

Every structural change is done online. The old table stays readable (and, unless noted,
maintained) until an atomic `RENAME TABLE` swap.

| change | what happens |
|---|---|
| new definition | built in the background into `<name>__lv_new`, then renamed into place |
| `UPDATE _lazyview SET definition = …` | the new version is built next to the live one; changes during the build are buffered and applied; then swapped |
| appending an index declaration (`CREATE INDEX …` or `ALTER TABLE … ADD INDEX …`) to the definition, or changing or removing one | the view's indexes are reconciled online, no rebuild; the view's own statement is compared without the `;` that ends it, so appending after `…;` keeps the table too, as does appending while lazyview was stopped. The same index in the other spelling, and a clause lazyview only reads and ignores, are not a change of the index set: nothing is re-created. A `FULLTEXT` the family will not add to a live table is the exception: the view is rebuilt online once to take it ([declared indexes](#declared-indexes)) |
| new `name` for the same `_lazyview.id`, or another view name in its `CREATE VIEW` statement | the new table is built; the old one is dropped after the new one is live. `name` follows the statement's view name |
| `targets` changed | built on the new targets; removed targets are dropped after the swap |
| `enabled = 0` or row deleted | the table is dropped (with `LAZYVIEW_DROP_REMOVED=true`, the default) |
| `UPDATE _lazyview SET rebuild = rebuild + 1 WHERE id = …` | the view is rebuilt online like a changed definition; the request is noticed on the binlog, no restart. It is served exactly once: lazyview records the counter value it built from in its own `_lazyview_state.rebuild_served`, so pending is `rebuild <> rebuild_served` and lazyview never writes the counter back. Set while lazyview is stopped, the view is rebuilt at the next start instead of resumed. See [rebuilding a view](#rebuilding-a-view) |
| `TRUNCATE` or `DROP TABLE` of a view's table on the source | the view is rebuilt online (lazyview never truncates its tables); after a `DROP` the table is missing until the rebuilt one is renamed into place. A statement logged before the table the view runs on was built (for a view a restart resumed, before the position it resumed from) acted on an earlier table and is not a loss: the view keeps its table. That happens when a restart re-reads history, such as lazyview's own drop of a removed definition's table, and one line at INFO says why (`… was re-read from before the table the view runs on came into being …`), naming the statement's position and the table's |
| an `INCIDENT` event in the source's binlog (the source lost a statement's rows and does not say of which table; for example a statement on a MyISAM table that outgrew `max_binlog_stmt_cache_size`: its rows are in the table, not in the binlog) | every view is rebuilt online, nothing has to be done by hand. A reconnect or a restart that re-reads the event does not rebuild a view built after it; a restart before the last of these rebuilds has finished repeats them all, and the ERROR line it logs names the same position |
| `ALTER TABLE` of a source table (an added index or column, a moved column, a type change that leaves what the view reads alone), or `CREATE INDEX` / `DROP INDEX` on it | the view is re-planned and keeps its table: the new plan only decodes rows with the new column positions, no rebuild. What the view reads is compared by column name, type, collation, nullability, generation, the keys and foreign keys it uses, and the SQL lazyview runs. Views with `mode = 'full'` still rebuild, and so does a view whose plan may already include later changes of the table (after a restart or while catching up across several DDLs) |
| `RENAME TABLE` of a source table (an online schema change tool's table swap: `RENAME TABLE t TO t_old, t_new TO t`), `ALTER TABLE ... RENAME`, `TRUNCATE`, `REPAIR` or re-creation, or any other `ALTER TABLE` (a column the view reads retyped, recollated or dropped, a key it uses changed) | the view is re-planned and rebuilt online: a swapped-in table may hold other rows. The old table stays readable but is not maintained until the swap |
| `DROP TABLE` of a source table | the view goes into error (`table … does not exist`); the old table stays readable. It is rebuilt once the table exists again |
| an upstream lazyview table is swapped (chained view) | the dependent view is rebuilt online; the old version stays maintained |

On the MySQL family, if another view holds the saved position below a same-reads DDL, lazyview
records the DDL position in each affected target's `_lazyview_state.resume_at` when that view itself
holds everything before it. A restart resumes there instead of replaying the DDL into a newer plan;
the record is cleared when a replacement build starts. PostgreSQL does not use this same-reads
resume path.

If a re-plan fails (for example, the source table is gone), the view goes into error and is
retried with exponential backoff (1 s, doubling, at most 64 s between two tries).

Other hand edits of a view's table (`DELETE`, `UPDATE`, `INSERT`, or any change on a target) are
not noticed: lazyview keeps maintaining the table on top of them, so rows that are not changed
again stay wrong. Repair such a view by bumping its rebuild counter
(`UPDATE _lazyview SET rebuild = rebuild + 1 WHERE id = …`, see
[rebuilding a view](#rebuilding-a-view)).

## Declared indexes

A definition may carry index declarations after the view's own statement, each after a `;`, in
either of the two spellings MySQL accepts. They declare the same index and mean the same thing
here:

```sql
CREATE VIEW item_totals AS SELECT owner_id, SUM(amount) AS total FROM items GROUP BY owner_id;
CREATE INDEX i_total ON item_totals (total);                       -- the way you would write it
ALTER TABLE item_totals ADD INDEX i_total (total);                 -- the way a dump writes it
ALTER TABLE item_totals ADD KEY i_total (total);                   -- KEY is the same thing
ALTER TABLE item_totals ADD UNIQUE KEY u_owner (owner_id);         -- UNIQUE (or FULLTEXT)
ALTER TABLE item_totals ADD UNIQUE u_owner (owner_id);             -- the INDEX keyword optional
ALTER TABLE item_totals ADD CONSTRAINT u_owner UNIQUE (owner_id);  -- …or the name from CONSTRAINT
-- one statement may carry several comma-separated ADD clauses, as mysqldump writes them:
ALTER TABLE item_totals ADD INDEX i_total (total), ADD UNIQUE KEY u_owner (owner_id);
```

lazyview converges the view's table to its accepted declarations with the family's online DDL and keeps it
converged — the same statements the build runs on the shadow table, applied online to the live one
— and never invents an index you did not write. A declaration that fails validation or the UNIQUE proof is
recorded as described below.

**The two spellings are one index.** What is applied is identical for both: same name, same kind
(plain, `UNIQUE`, `FULLTEXT`), same columns in the order written. Switching a declaration from one
spelling to the other is not a change of the index set and re-creates nothing. Column lists are
checked the same way in both (one grammar, one set of options): a column the view does not define
is refused, and so is anything in the engine's reserved `_lv_*` namespace, its index name or one of
its columns. The name is required in both
spellings — an unnamed `ADD INDEX (…)`, `ADD KEY (…)` or `ADD UNIQUE (…)` is refused with a message
saying the name is missing, because lazyview drops and re-creates an index by its name. One refused
clause never takes the clauses beside it down: the named indexes of the same statement are still
created. And lazyview never replays your `ALTER TABLE`: each accepted declaration becomes its own
`CREATE [UNIQUE|FULLTEXT] INDEX` on each target, PostgreSQL included, where no
`ALTER TABLE … ADD INDEX` exists (there the index lands under the physical name
`<view>_<name>`).

### A UNIQUE the query proves

A declared B-tree `UNIQUE` needs a proof: the view's own `SELECT` can prove it in one of the three ways
below, and the table's real `PRIMARY KEY` is a fourth proof. For a SELECT proof, the declaration must
contain every column of one proven set; column order does not matter and it may contain additional columns.
Plain and `FULLTEXT` declarations are not subject to this proof gate. The SELECT proofs are computed while
the definition is planned or replanned, from the SELECT and the source catalog. Computing them sends no query
and reads no rows; nothing is recomputed per event.

| The SELECT | The set it makes unique |
|---|---|
| `GROUP BY`, without `ROLLUP`, a window or `LIMIT`/`FETCH` | the visible outputs of the `GROUP BY` expressions. The written cover and, when the planner can reduce it through source keys, the reduced cover are alternatives; a group expression that is not projected gives no proof for that alternative. |
| top-level `SELECT DISTINCT` | the whole visible output row, when the planner can determine its width; otherwise there is no R2 proof. A part of that row is not an R2 proof, even when it is a source key; a join does not prevent this whole-row proof. |
| a plain SELECT over one base table (after any supported flattening; no join, set operation, `GROUP BY`, `DISTINCT`, window or `LIMIT`/`FETCH`) | every whole key of that table — its primary key or a whole-column `UNIQUE` key over `NOT NULL` columns — when every key column is projected as itself. An alias or a view column list may rename the outputs; an expression such as `id + 0`, a `COLLATE`, or a `VIRTUAL` generated column does not qualify. |

The view table's real `PRIMARY KEY` is a fourth proof: a `UNIQUE` containing all of its columns is accepted.
An exactly matching declaration in the key's order is still reported as `covered_keys`, not created again.
Otherwise, an unproven B-tree `UNIQUE` is refused before its statement is sent to a target. The refusal uses
the existing failed-index rule below: one `ERROR` when the failure is recorded, a `_lazyview_state.failed_indexes`
entry, the view stays `ready`, and the declaration is not retried until it changes. The existing restart rule
can report that recorded failure again, but still sends no build for it. The error names the proven sets. For
example, if the only proven set is (`grp`, `note`), then:

    index `u_grp` of view `alpha_groups` is UNIQUE over (`grp`), which the view's SELECT does not prove unique: a UNIQUE must hold every column of one set the SELECT makes unique: (`grp`, `note`). lazyview builds a UNIQUE only where the query guarantees it; declare it over such a set, or as a plain INDEX

```sql
CREATE VIEW alpha_groups AS SELECT grp, note, COUNT(*) AS n FROM alpha GROUP BY grp, note;
CREATE UNIQUE INDEX u_groups ON alpha_groups (note, grp);   -- accepted: the GROUP BY cover
CREATE UNIQUE INDEX u_grp ON alpha_groups (grp);            -- refused unless another proof covers grp

CREATE VIEW alpha_codes AS SELECT DISTINCT code, note FROM alpha;
CREATE UNIQUE INDEX u_all ON alpha_codes (note, code);      -- accepted: the whole DISTINCT row
CREATE UNIQUE INDEX u_code ON alpha_codes (code);           -- not proved by DISTINCT alone

CREATE VIEW alpha_rows AS SELECT id, code, note FROM alpha; -- alpha: PK(id), UNIQUE(code), code NOT NULL
CREATE UNIQUE INDEX u_code ON alpha_rows (code);            -- accepted: a whole source key (R3)
CREATE UNIQUE INDEX u_note ON alpha_rows (note);            -- refused: no proven set
```

A source key does not narrow a DISTINCT proof. If the view's own real `PRIMARY KEY` is `code`, however, that
separate proof can still accept or cover `u_code`, as described above.

A source key carried through a join is not an R3 proof, even for a one-to-one `JOIN`; use R1 or R2 when the
SELECT itself proves the group or whole output row. Set operations, including `UNION` and `UNION ALL`, have no
proof yet, so their B-tree `UNIQUE` declarations are refused. Declare a plain `INDEX` there instead.

### The three kinds of index on the view's table

A view's table ends up carrying three kinds of index, and only the first two are lazyview's
business ([`src/target/decls.rs`](../src/target/decls.rs), module docs):

1. **Engine indexes** — the keys that keep the view up to date: `PRIMARY` (or `{table}_pkey` on
   PostgreSQL), `_lv_row`, `_lv_unit`, `_lv_a<k>`, `_lv_p<k>`. They are created with the table and
   kept on every path; the reconcile never drops, renames or reports one: they are not a
   declaration, so there is nothing to reconcile and nothing to say about them. The test is
   [`is_engine_key`](../src/target/decls.rs), and on PostgreSQL it matches the exact computed
   `{table}_pkey`, never a suffix — an index you named `orders_pkey_hist` stays yours.
2. **Declared indexes** — the follow-up lines of the definition, in either spelling above. They
   are a *desired state*, never a command: lazyview reconciles accepted declarations so the table converges
   to them; a declaration refused by those checks is recorded rather than built. What it built from a
   declaration is its own record, per view and target: `_lazyview_state.built_indexes`, a JSON list of names
   ([`render_built_indexes`](../src/meta.rs)), also
   shown as `built_indexes` and `built_index_count` by `GET /stats` (`snapshot`, [`src/stats.rs`](../src/stats.rs)).
3. **Hand-made indexes** — anything else on the table: put there by a person or a tool, not
   declared by the view. **Normal.** lazyview leaves them exactly as they are: it never drops one,
   never logs one, and none is ever an error. Its only service to them is to carry one across a
   rebuild, because a rebuild swaps in a NEW table and an index the operator made on the old one
   would otherwise vanish with it (trigger 2 of [when the reconciler
   runs](#when-the-reconciler-runs)). A name the view declares is never one of them, whatever the
   table carries under it: the declaration owns its name, so the rebuild's read of the table it
   replaces leaves out every index the definition declares and every index `built_indexes` says
   lazyview built ([`owned_names`](../src/target/decls.rs), read at [`build_task`](../src/engine/build.rs));
   and a `carry_indexes` entry an older version could leave behind under such a name is not created
   a second time — an accepted declaration's own index is built once and the carry record is cleared behind
   it ([`with_carry`](../src/target/decls.rs), spent at [`fold_converged`](../src/engine/indexes.rs), #624).

The line between what the reconcile drops and what it leaves is its **own record, never a
shape**: an index the table carries that lazyview built from a declaration the definition no
longer declares is kind 2 (the declaration is gone, so the index it built goes with it); anything
else that is not one of the engine's keys is kind 3 — leave it alone ([`src/target/decls.rs`](../src/target/decls.rs), module docs).
A `built_indexes` value that is not its shape — a hand edit — records nothing: with no record the
pass treats every non-engine index as the operator's, so it drops none of them
([`parse_built_indexes`](../src/meta.rs)).

**A view that declares no indexes at all is not a case.** An empty declared set is a state like
any other: the pass comes, finds the table where the definition says it should be, and says
nothing. Silence is what an empty declared set produces, not a skipped pass — the same pass that
stays silent for such a view is what brings back a declared index someone dropped by hand and what
drops an index the definition stopped declaring. `built_index_count` reading `0` is that state,
not a problem (`snapshot`, [`src/stats.rs`](../src/stats.rs)).

### When the reconciler runs

It runs by itself, on four triggers; none of them is a command ([`src/engine/reconcile.rs`](../src/engine/reconcile.rs), module docs):

1. **The declarations change.** Editing the definition arms the pass, which converges the table
   online (`reload_definitions`, [`src/engine/slots.rs`](../src/engine/slots.rs)) — each statement carries the product's own copy-free
   clause explicitly: `ALGORITHM=INPLACE, LOCK=NONE` on MySQL and Percona; `ALGORITHM=NOCOPY,
   LOCK=NONE` on MariaDB, or `ALGORITHM=NOCOPY` alone where the table already carries a
   `FULLTEXT` (which forbids `LOCK=NONE` outright), with the documented plain-`INPLACE` fallback
   for when the server refuses `NOCOPY`; and `CREATE INDEX CONCURRENTLY` on PostgreSQL
   ([`src/target/decls.rs`](../src/target/decls.rs) module docs, `MYSQL_RULES` and the `Algorithm` enum) —
   and that concurrent form belongs to the live table alone: the shadow table of a build takes the
   plain statements, for the reason item 2 gives.
   The clause is an assertion that the server refused to copy the table, not an optimization. The
   two things the family cannot serve online — a `FULLTEXT` missing from a live MySQL-family
   table, and a change of the [declared `PRIMARY KEY`](#the-declared-primary-key) — the pass
   answers itself with the one online rebuild that applies it, said as
   `… cannot be served online; planning the one rebuild that applies it`
   (`idx_finish`,
   [`src/engine/reconcile.rs`](../src/engine/reconcile.rs)).
2. **A rebuild.** Accepted declared indexes and the carried hand-made ones are built on the filled shadow
   table before it is swapped ([`apply_shadow`](../src/target/decls.rs)), which is the only
   place a MySQL-family `FULLTEXT` index may be created. On a PostgreSQL target index names are
   schema-wide while the live table is still there holding them, so a rebuild leaves both kinds to
   the pass that runs immediately after the swap (`finish_serving`, [`src/engine/build.rs`](../src/engine/build.rs)); a first
   build, with no live table to collide with, creates them on the shadow like every other family
   (`Owed`, [`src/target/decls.rs`](../src/target/decls.rs)) — and with the **plain** statements,
   `CREATE [UNIQUE] INDEX` and `DROP INDEX`, not the `CONCURRENTLY` ones item 1 describes. The
   online form is there to protect readers, and a table that has been filled but not swapped in has
   none; `CREATE INDEX CONCURRENTLY` would still wait for every transaction whose snapshot is older
   than it, so a stranger's open transaction on some unrelated table of the target database would
   hold the first build to its `lock_timeout`, the build would fail and be retried into the same
   wait, and the view would sit in `building` serving nothing until that transaction ended
   ([#819](https://github.com/kirmorozov/lazyview/issues/819), `IndexForm`,
   [`src/target/postgres.rs`](../src/target/postgres.rs)). The refusal rule is the same in both
   forms: a declaration the rows refuse is recorded in `failed_indexes` in one `ERROR` line and the
   build goes on without it. Only the concurrent form can leave an `INVALID` index behind for the
   next pass to sweep: a plain `CREATE INDEX` is one transaction that leaves nothing when it fails.

   The hand-made indexes of the table a rebuild replaces are read off it before the swap and
   re-created on the new table. One that cannot be re-created — its column is not in the new
   definition, an index kind lazyview does not render, or a key with an expression in it
   (`((a+b), c)` is refused whole rather than re-created as `(c)` under the operator's name,
   `fold_hand_made`,
   [`src/target/decls.rs`](../src/target/decls.rs)) — costs ONE `ERROR` line naming the index and the reason
   (`rebuild cannot carry the index …`; `prepare_target`,
   [`src/engine/build.rs`](../src/engine/build.rs)): the swap goes on, the view
   goes live, and every other index is carried. On a PostgreSQL target the create is deferred to
   the pass just after the swap (the names are schema-wide there), so the set to carry waits in
   `_lazyview_state.carry_indexes` until that pass has created them
   ([`set_carry_indexes`](../src/meta.rs)): an
   engine that stops between the swap and the pass says one line at the next start about what the
   last run owed (`the last run left … index(es) … to create after a rebuild …`;
   `load_idx_records`,
   [`src/engine/indexes.rs`](../src/engine/indexes.rs)) and the pass puts them on. The record is cleared behind them,
   which is what lets you drop one of those indexes for good: a carried index is the operator's
   from the moment it is on the table, and lazyview never records it as one it built
   (`fold_converged`, [`src/engine/indexes.rs`](../src/engine/indexes.rs)).

   A carried index the target itself refuses — the `CREATE INDEX` comes back with the server's own
   error, because the new table cannot take the key the old one held — is the same case: ONE
   `ERROR` line naming the index, the view, the target and the server's reason (`hand-made index …
   failed on target …; the view operates without it …`, `fold_converged`,
   [`src/engine/indexes.rs`](../src/engine/indexes.rs)), and the carry is forgotten with it: the
   entry leaves `carry_indexes` in that same pass, so the statement the server refused is never
   sent again at a recheck or after a restart. Nothing joins `failed_indexes`, which is keyed by a
   declaration statement a hand-made index never had: the refusal is said, not tracked. The entries
   the pass did not refuse stay in the record and are created by the next pass (#627).
3. **Every start.** A start reads the index set of each table it resumes and records what the
   table lacks in `pending_indexes`. It sends no index statement, on any family
   (`record_owed_at_start`, [`src/engine/indexes.rs`](../src/engine/indexes.rs)): an online build
   takes as long as the table is large, on PostgreSQL `CREATE INDEX CONCURRENTLY` and `DROP INDEX
   CONCURRENTLY` also wait for other sessions' transactions, up to the session's `lock_timeout`
   (60 s) per statement ([`prepare_session`](../src/target/decls.rs)), and a start that waited
   would answer nothing for that long (#782, #806). The statements are the live pass's, whose
   first round runs as soon as the stream does, while the service already serves: an index the
   definition declares and the table does not carry is built when it is accepted; one lazyview built and the
   definition no longer declares is dropped; and the hand-made indexes a rebuild of the previous
   run read off the table it replaced and had not created yet are created from
   `_lazyview_state.carry_indexes`, with the one line above naming them. So after a restart a view
   may serve for a while without an index it declares, and its queries are slower until the build
   ends; its state row and `GET /stats` list the index as pending until then. A declaration the target
   refused is not tried again — its `failed_indexes` record says so — but it is said again: one
   `ERROR` line per broken declaration per target, in the same words the pass used when the
   declaration first appeared, so grepping one phrase finds both
   (`load_idx_records`, [`src/engine/indexes.rs`](../src/engine/indexes.rs)).
4. **While it runs, on a period.** The recheck period (8 s, `RECHECK`,
   [`src/engine/indexes.rs`](../src/engine/indexes.rs)) is what
   brings back a declared index someone drops by hand and drops one the definition stopped
   declaring; a hand-dropped declared index is no error, the next pass simply puts it back. The
   period's read is ONE query per target — the whole index set of the tables lazyview owns there,
   covering every view routed at it — so a view added to a target adds work to that one read and
   no read of its own (`index_sets`, [`src/target/decls.rs`](../src/target/decls.rs), asked by
   `idx_turn`, [`src/engine/reconcile.rs`](../src/engine/reconcile.rs), on the grid of
   `idx_next_due`, [`src/engine/indexes.rs`](../src/engine/indexes.rs)). Every
   live view is asked, an empty declared set included, even while the source is idle: the view's
   own deadline wakes the loop for its index round, because on an idle source nothing else would
   bring the recheck round (`flush_deadline`, [`src/engine/flush.rs`](../src/engine/flush.rs)).

All four make one decision about what a table must lose and gain, with the family's own
statements to do it ([`converge`](../src/target/decls.rs)): there is no second code path for
"the view declares nothing", for "the index came from a rebuild", or for "someone touched the
table".

While the engine runs, each target's index work — its connect, its read and its statements — runs
on a task of its own and never in the binlog loop, and every round trip to the target runs only
while the target answers ([`src/engine/reconcile.rs`](../src/engine/reconcile.rs) module docs,
[`idx_turn`](../src/engine/reconcile.rs)). A target that stops answering costs its own index work and nothing
else: the rows keep reaching every other target, those targets' indexes keep converging, and the
silent target's views are retried on a backoff — one `WARN` per attempt for a view that declares
something (`declared index reconcile got no answer, retrying in …`;
`idx_finish`,
   [`src/engine/reconcile.rs`](../src/engine/reconcile.rs)), nothing at all for a view that declares nothing
(`idx_finish`, [`src/engine/reconcile.rs`](../src/engine/reconcile.rs)).

The view keeps taking writes while one of its indexes is built. Measured on a 1,000,000-row view
table on a loaded host, with one writer that sent each row as soon as the last one had reached the
view: the median write landed after 61 to 66 ms on MySQL 8.4 and MariaDB 11.4, during builds of 24
to 66 s. Single writes took longer, up to 1.3 s on MySQL 8.4 and 5.3 s on MariaDB 11.4. That
includes the MariaDB table that carries a `FULLTEXT`, where the statement cannot say `LOCK=NONE`.

Accepted declared indexes on a **live** PostgreSQL table are built with `CREATE INDEX CONCURRENTLY` and
dropped with `DROP INDEX CONCURRENTLY`, one statement per round trip
([`converge_declarations`](../src/target/postgres.rs)); only the shadow-table path uses a plain
`CREATE INDEX` batch. A concurrent build waits inside its own statement for the sessions whose
locks and snapshots predate it. PostgreSQL's build asks for `SHARE UPDATE EXCLUSIVE`, so neither
writers nor readers queue behind it — unlike MySQL's online-DDL metadata lock, it cannot stall the
target's ingestion. What it can do is hold the target's single index-DDL connection, and the
engine does not cut a statement that is merely slow
([`while_answering`](../src/supervisor.rs)): the only thing between one parked build and the whole
target's index service is the session `lock_timeout` that
[`session_setup`](../src/target/postgres.rs) sets from `lock_wait_s`. A build that gives up that
wait (SQLSTATE 55P03) leaves an `INVALID` index behind, which is not a verdict —
[`is_refusal`](../src/target/decls.rs) excludes 55P03 — so the pass drops the unfinished index at
once when it can, pauses that index, and builds it again after the pause. The case
`idx_pg_index_ddl_lock_wait_does_not_stall_writes` pins that whole arc: a build parked behind
another session's lock leaves on the configured bound while the target's other view still gets its
index and both view tables keep taking writes, and once the lock is free the owed declaration
converges with nothing `INVALID` left.

### What lazyview reads and ignores

A definition is not always written by hand, so it may carry more than lazyview implements. Every
clause and option the parser can read is accepted and costs one `not implemented yet` `WARN` in the
engine log, said once: a reload of the same text repeats nothing, and a definition that gained or
lost such a clause says the new thing. What is read and ignored is not part of the view's index set
— changing it re-creates nothing, records nothing in `_lazyview_state.failed_indexes`, writes
nothing on the view's state row and never moves `/readyz`.

An option lazyview does not implement is left out and an otherwise accepted index is still built from its
name, its kind and its columns. One `WARN` per option, in the shape
`not implemented yet: <option> on index <name> is ignored`:

| You write | The `WARN` names |
|---|---|
| `(total) USING BTREE` / `USING HASH`, before or after the column list | `USING BTREE`, `USING HASH` |
| `(total) COMMENT 'by hand'` | `an index COMMENT` |
| `(total) ALGORITHM=INPLACE`, `LOCK=NONE` | `ALGORITHM=INPLACE`, `LOCK=NONE` |
| `(total) VISIBLE` / `INVISIBLE` | `VISIBLE`, `INVISIBLE` |
| `(total) WITH (fillfactor=70)`, `WITH PARSER p` | `WITH storage options` |
| `(total) KEY_BLOCK_SIZE=16` | `KEY_BLOCK_SIZE` |
| `(total(4))`, a prefix length | `a prefix length total(4)` |
| `(total DESC, owner_id)`, `ASC` too | `a DESC sort order`, `a ASC sort order` |

A prefix length is dropped rather than honoured, so the whole column is keyed: if the whole column
does not fit the target's key budget, that index fails the ordinary way — recorded as failed with
the target's reason, and the view is maintained without it.

Every other clause of an `ALTER TABLE` on the view is read and ignored the same way, one `WARN`
each, naming the view and quoting the clause's own text (collapsed to one line, cut short when
long): `<view>: not implemented yet: <clause kind> (<clause text>) is ignored`.

| You write (one clause of `ALTER TABLE <view> …`) | `clause kind` |
|---|---|
| `ADD [COLUMN] sig INT`, `ADD COLUMN sig VARCHAR(32) AS (…) VIRTUAL`, `ADD (sig INT)` | `ADD COLUMN` |
| `ADD CONSTRAINT fk FOREIGN KEY (…) REFERENCES …` | `ADD FOREIGN KEY` |
| `ADD CONSTRAINT chk CHECK (…)` | `ADD CHECK` |
| `DROP INDEX i` / `DROP KEY i`, `DROP COLUMN c` / `DROP c`, `DROP PRIMARY KEY`, `DROP FOREIGN KEY`, `DROP CHECK …`, `DROP CONSTRAINT …` | `DROP INDEX`, `DROP COLUMN`, `DROP PRIMARY KEY`, `DROP FOREIGN KEY`, `DROP CHECK`, `DROP CONSTRAINT` |
| `MODIFY COLUMN …`, `CHANGE COLUMN …`, `RENAME COLUMN … TO …`, `RENAME TABLE …`, `ALTER COLUMN … SET DEFAULT …` | `MODIFY COLUMN`, `CHANGE COLUMN`, `RENAME COLUMN`, `RENAME TABLE`, `ALTER COLUMN` |
| `ENGINE=InnoDB`, `COMMENT='…'`, `ROW_FORMAT=DYNAMIC`, `ALGORITHM=INPLACE`, `LOCK=NONE`, `DEFAULT CHARSET=utf8mb4`, … | `table option ENGINE`, `table option COMMENT`, `table option ROW_FORMAT`, … |

The table options lazyview recognises as its own to ignore are `ALGORITHM`, `AUTO_INCREMENT`,
`AVG_ROW_LENGTH`, `CHARSET`, `CHECKSUM`, `COLLATE`, `COMPRESSION`, `CONNECTION`,
`DELAY_KEY_WRITE`, `ENCRYPTION`, `ENGINE`, `FORCE`, `INSERT_METHOD`, `KEY_BLOCK_SIZE`, `LOCK`,
`MAX_ROWS`, `MIN_ROWS`, `PACK_KEYS`, `PASSWORD`, `ROW_FORMAT`, `STATS_AUTO_RECALC`,
`STATS_PERSISTENT`, `STATS_SAMPLE_PAGES`, `TABLESPACE`, `UNION`, `COMMENT`, and the two-word
spellings a dump writes (`DEFAULT CHARSET`, `DEFAULT COLLATE`, `CHARACTER SET`, `ENABLE KEYS`,
`DISABLE KEYS`).

The index clauses of such a statement *are* applied:
`ADD INDEX i (a), ADD PRIMARY KEY (id)` creates `i` and declares the view's key, which the engine
answers with nothing, one rebuild, or a refusal
([the declared `PRIMARY KEY`](#the-declared-primary-key)). An ignored clause is never a failure
and never an `ERROR` line.

**A generated column of the view is not a feature yet.** `ADD [COLUMN]` is on that ignore list
until [phase 4 (#470)](https://github.com/kirmorozov/lazyview/issues/470) builds it, so a
definition that adds a generated column and indexes it loses the index: an index over a column the
view does not define is refused by name, exactly as it is without the `ADD COLUMN` clause beside
it. (This is unrelated to a generated column of a *source* table, which the analyzer reads as an
ordinary column of the view.)

**An index lazyview cannot mean is skipped, not built under another meaning.** Three constructs
change *which* index a statement declares, so lazyview builds nothing rather than a different
index than the one you asked for: an expression (functional) part `((UPPER(total)))`, a
partial-index `WHERE total > 0`, or `SPATIAL`. The one index is skipped with one `WARN`
(`not implemented yet: a partial-index WHERE clause on index i_w: the index is skipped`), the
statement is still read to its end, and it is not a failure: no failed record, no `ERROR`, and the
rest of the script is untouched. Same answer on every flavor: the same definition means the same
thing on MySQL, MariaDB and PostgreSQL, even where one server would accept what another rejects.

**A declared index that cannot be built is recorded and forgotten.** Whatever the reason — text
this grammar cannot read at all, a declaration the cross-checks refuse (a table other than the
view, one of the engine's reserved `_lv_*` names, a column the view does not define, an index with
no name, a `FULLTEXT` over a column the product does not index — InnoDB builds one over `CHAR`,
`VARCHAR` and the `TEXT` family only, so a `BLOB` or any binary type is refused by lazyview's own
rule, the same named `ERROR` an `INT` column earns and naming the product that answers it, with no
statement ever sent to the server (#627)), a `UNIQUE` the view's SELECT does not prove
([a UNIQUE the query proves](#a-unique-the-query-proves)), the target refusing it (an over-budget key, an index
kind the target has not got, a
UNIQUE the rows do not satisfy, with the duplicate key the server names), or a later write breaking
a UNIQUE that was built (that index is dropped) — lazyview logs ONE `ERROR` line naming the view,
the target, the index and the reason, records it in `_lazyview_state.failed_indexes`, and keeps
maintaining the view without it. The view stays `ready`; `last_error` is not used for it; nothing
is rebuilt; the declaration is never tried again — not by a later pass, not by a restart — until
it changes. Changing the declaration (its text, or the view's own statement) clears its record and
gives it one new attempt. Fix the data or the statement, then edit the declaration.

**On PostgreSQL, a name another relation holds is refused — and its relation is never touched.**
Index names are schema-wide there, so a declaration whose name the target's schema already carries
— an operator's index on another table, say — is refused with `42P07 … already exists` like any
other refusal: one `ERROR` line, a `failed_indexes` record, the view runs without it
([`hand_made`](../src/target/postgres.rs), #624). A refusal cleanup drops only what the refused statement
itself left: an INVALID index of this very table under that name, and only when the catalog says
there is one — a refusal raised before the build created nothing, and the relation the name then
points at is somebody else's ([`invalid_index_on`](../src/target/postgres.rs)).

**What counts as text the grammar cannot read.** A follow-up statement that is neither spelling
(`DROP TABLE items;` after the view), a `CREATE` with no `INDEX`, an `ON` missing before the table,
a column list that is missing, empty (`()`) or holds a stray comma (`(total,)`), a `(` the
statement never closes, anything after the `)` that closes the list or after the statement itself,
and a clause of `ALTER TABLE` that is none of the clauses above (say `DISCARD TABLESPACE`). It is
that one statement's failure alone — the other accepted indexes in the script are still built —
and nothing of the refused statement is ever sent to a target, so no half of it lands there. One
statement lazyview *can* read but will not build (a `SPATIAL` index, an expression part, a partial
index) is the other outcome: skipped with one `WARN`, and no record at all.

A failed index never stalls the view: the rows the broken UNIQUE refused are applied once the
index is dropped. A view table that carries a declared UNIQUE is therefore written with care,
without a transaction: every statement commits on its own, so the order of a refresh's statements
is what decides whether the index sees a duplicate (`src/mv/order.rs`, #650):

* Of the rows a refresh writes, those whose key the table does not hold yet go as plain `INSERT`s,
  after the upserts — MySQL's `ON DUPLICATE KEY UPDATE` fires on *any* unique index and would
  overwrite the other row, keys included.
* **No row takes a unique value another row still holds.** A changed row that keeps its unique
  value is moved in place by one `UPDATE`, so the value never has two holders and its unit never
  stands empty mid-write: in a view whose rows have no key (a table joined straight on the unit,
  like `orders JOIN order_items ON i.order_id = o.id`) that is any row whose other columns change;
  in a keyed view, a row whose key changes while its values stay — the same source row under a new
  view row key, as when a LEFT JOIN finds, loses or replaces its match. A value that changes rows
  within one batch of changes is freed before it is taken: a deleted row handing its value to a new
  one is deleted first; rows passing values along a chain are written in the order that frees each
  value first. Only a table with a declared UNIQUE pays for this (one statement per moved row, and
  a fresh round of the chunk's statements for each link of a chain that cannot share the round
  before it); every other table is written exactly as before. A refusal costs a second look at the
  chunk's writes, nothing else: the refused statement's rows go one at a time (the statement rolled
  back as a whole), and every write that waits is sent once per round until it lands. A chunk the
  target accepts pays nothing for the possibility — the counter `lazyview_mv_writes_deferred_total`
  counts the writes that waited, and it does not move on a view that converges.
* **The target decides when two values are equal, not lazyview.** The order above compares values
  itself, as far as a client can: lower case, trailing spaces trimmed, and — for a column whose
  collation says so in its name, like MySQL 8's `utf8mb4_0900_ai_ci` and MariaDB 11.4+'s
  `uca1400_ai_ci` — with the marks over the letters dropped, so `'café'` and `'cafe'` are one value
  there too. A collation that makes an equality its name does not state (`utf8mb4_unicode_520_ci`
  and `utf8mb4_polish_ci` fold accents, an expansion like `ä` = `ae` is one collation's and not
  another's, a nondeterministic ICU collation of a PostgreSQL target deems spellings equal that
  differ at all) is outside what any client can read from a catalog. So a hand-over of a value
  between two rows in one batch of changes can still look to lazyview like two unrelated changes and
  be written take-first. The target then refuses it, and that refusal is not the last word: the
  write that was refused waits, the chunk's other statements run (which is where the row that held
  the value gives it up), and the write is sent again — in rounds, until a round writes nothing.
  What the target still refuses after the whole chunk is a value nothing in it frees, and that is
  the swap below. A refusal of a row's OWN key is never a matter of order: that is the
  collation-equal rename below, and the row is upserted in place as before.
* **What no order can apply is a swap**: two rows that exchange their values (or more rows that
  pass them round) within one batch. Without a transaction one of them always takes a value the
  other still holds, so the index is dropped and recorded, and its one `ERROR` line names the
  swap — both rows and both values — instead of the view's rows. It cannot be split across two
  batches either: every refresh reads the source's current state, where the exchange is already
  complete, so there is no state in between to write. The same holds for a row that takes a value
  from a vanishing row of its own unit while that unit keeps its other rows. The same answer covers
  a value the target refuses for a row that is not in the chunk at all: waiting changes nothing
  there, and the refusal the write met first is the one the view answers with.

Declare a UNIQUE on columns whose values the source does not swap between rows in one transaction.
Views without a declared UNIQUE are written exactly as before, and on PostgreSQL targets the upsert
names the row key only, so a collision through a declared index is the server's refusal naming it,
never an overwrite; the order above is the same on both families. A key that changes only to a
spelling its collation deems equal (a `_ci` key `abc` renamed `ABC`) is not a new row: the server
refuses its plain `INSERT` on the row's own key, and the row is upserted in place instead, its
stored key taking the new spelling while the declared index stays (`insert_new_rows` in
`src/mv.rs`). On a PostgreSQL target keys compare by their bytes, so there such a rename is a real
change of key.

A `FULLTEXT` the family will not add to a live table (MySQL refuses it under `LOCK=NONE`) is not
a failure: the view is rebuilt online once, and the shadow table of that rebuild carries the
index.

**A view running without one of its declared indexes says so — as a record, never as a state.** An
index is an optimisation: the rows are right and served with or without it. So what the view's
table does not carry yet is recorded beside the failed record, and an index pass never changes the
view's state: it writes no view state at all (the `building` write it once made is gone, #484),
the record goes to the row in an `UPDATE` that names only `pending_indexes` — never `state`,
`managed` or `refreshed_at` — and `/readyz` never waits for an index. The pass asks the table what
it lacks BEFORE its statement goes to the server: once the statement is on the server, the
engine's own read of the table queues behind its pending exclusive metadata lock, so afterwards the
question has no answer. The record then stands until the pass that finds the set converged clears
it. A target that stops answering while the pass has a statement on it is no verdict either: that
target's record stands, the pass is retried on its backoff, and the other targets go on
([targets](#targets-one-source-many-servers), the `LAZYVIEW_TARGET_TIMEOUT_MS` rule a build follows).
It names every declaration the table does not carry, the `FULLTEXT` and the declared key awaiting
their rebuild included; an index the view no longer declares is not owed (the pass drops an extra
key in silence, and a removed declaration clears its record); and a record survives the restart, so
a run that died with one of its statements in flight still names what it owes after the start. The
record of a start is written before the service serves, so `GET /stats` names an index owed at a
start from the first answer that lists the view.
Three readouts say the same thing:

| Readout | What it says |
|---|---|
| `_lazyview_state.pending_indexes` | a JSON list `[{"index", "since_unix"}]` per view and target, `NULL` when the table carries every declaration. `index` is the name the target knows it under — the declared one, or on PostgreSQL the physical `<view>_<name>`; `since_unix` is when the engine first noticed this one missing, kept while it stays owed, so the row tells how long the view has run without it (a declaration that was converged or removed and comes back starts a new stamp). A value that is not that shape — a hand edit — records nothing: the next pass re-derives it. Unlike `failed_indexes`, it is not a column of `_lazyview_overview`: read the state row or `/stats` |
| `GET /stats` | `pending_indexes` (the same list, with each entry's `target`) and `pending_index_count` ([/stats](operations.md#per-view-update-statistics)) |
| `GET /metrics` | `lazyview_view_pending_indexes{view="<schema>.<view>"}`, the count as a series ([metrics](operations.md#metrics)) |

**On PostgreSQL, a long transaction anywhere in the database can keep an index from being
finished.** `CREATE INDEX CONCURRENTLY` builds the index and then waits until every transaction
with an older snapshot has ended: a `pg_dump`, a long report, a session left `idle in transaction`.
It does not matter whether that transaction reads the view. After 60 s (the session's
`lock_timeout`) the statement gives up and the server has thrown the build away. lazyview drops
the unfinished index at once, so that writes do not pay for it, and tries again later: after 1
minute, then 2, 4, 8, 16 and from there every 30 minutes. The pause belongs to that one index on
that one target. The view's other indexes are not held back, and a changed declaration is tried at
once. A restart tries once and starts over with the short pause. A first build meets none of this:
the table it fills is not the live one yet and takes the plain statements, which wait for no
snapshot ([when the reconciler runs](#when-the-reconciler-runs),
[#819](https://github.com/kirmorozov/lazyview/issues/819)).

The view is served and maintained without the index meanwhile, and the index stays in
`pending_indexes`. The log says it once, at WARN, with what to look at:

```
index `i_total` of view `item_totals` is not built on target pg: its statement gave up after waiting 60s for the
transaction of pid 4711, open for 312 s. The view is maintained without the index. lazyview tries again in 60s and doubles
the pause after every attempt, up to 1800s; this is said once, until the index is built
```

The pid is the transaction with the oldest snapshot in `pg_stat_activity` at that moment. Its age
needs `pg_read_all_stats` when it belongs to another role; without it the line gives the pid alone.
An INFO line says when the index is built. After the transaction has ended that can take up to 30
minutes; a restart of lazyview tries at once ([`IdxWaits`](../src/engine/reconcile.rs),
[`converge_indexes`](../src/target/postgres.rs), #807).

A record whose write did not land (the target was not writable, the instance lost the lock) stays
owed in memory and is written again by the next pass. **A declaration is never in both records at
once: failed wins** (#469's [`idx_failed_named`](../src/engine/mod.rs)). A declaration the target
refused is not something the pass still owes, so it never joins the pending list — neither when it
is written (the names already recorded failed are filtered out) nor afterwards (the pass that
records a new failure takes that index out of the target's pending record on the spot).
`pending_index_count` above `0` for a view that keeps it is worth a look: a `FULLTEXT` still
waiting on its rebuild, or a statement waiting on a reader that never lets go of the table's
metadata lock, or, on PostgreSQL, an index that waits for an old transaction (the WARN above names
its pid).

Appending a declaration to a definition never rebuilds the view: the index set is reconciled
online. This holds when the definition was written with a trailing `;`, and when the append
happens while lazyview is stopped. Changing the view's own statement still builds the new version
online ([changes while running](#changes-while-running)).

### The declared PRIMARY KEY

A definition may declare the view's key once, in the one spelling that means it:

```sql
CREATE VIEW item_totals AS SELECT owner_id, SUM(amount) AS total FROM items GROUP BY owner_id;
ALTER TABLE item_totals ADD CONSTRAINT pk_total PRIMARY KEY (owner_id);
```

The name is optional (`ADD PRIMARY KEY (owner_id)` declares the same key); the key is the table's,
not one index among others, so a second declaration of the definition — in the same statement or
a later one — is that statement's own failure, and the key that stands is the first one written.

The key of a view's table is not free: it is the key lazyview maintains the rows by — the
`GROUP BY` that makes the view one row per group — and the upserts, the deletes and the resume
check are built on it. So the declaration is answered by the shape of its column list, and one of
three things happens:

| You declare | What happens |
|---|---|
| the columns of the view's own key, in that order | nothing at all: no rebuild, no index, no DDL. The name you gave it is recorded, shown in `/stats` (`covered_keys`) and logged once; the key is reported satisfied, not pending |
| the same columns in another order | exactly one rebuild of the view, online, through the same shadow path a `FULLTEXT` uses — the key of a table is its clustering, so no online clause can change it, and lazyview never sends `ALTER … ADD/DROP PRIMARY KEY`. A first build of the definition costs no rebuild: its shadow table is keyed the declared way from the start. Until the swap lands the key stands in the pending record under its declared name; afterwards the key is written the way you wrote it |
| another set of columns | refused at validation, before any DDL: one `ERROR` in the engine log, one record in `_lazyview_state.failed_indexes` naming your constraint (`PRIMARY` when the clause named none), and the view goes on running on the key lazyview derived, maintained as before |

The `ERROR` line quotes both column lists — the one you wrote and the key the view really has —
so the difference is read, not guessed. And another set of columns is not the only refusal: the
declaration is also refused when it names a column the view does not define or names one twice;
when its `CONSTRAINT` name or one of its columns reaches into the engine's reserved `_lv_*`
namespace (and `PRIMARY`, which every MySQL-family table already calls its key); and when the
layout cannot carry the key as a real primary key at all — the view is not unique per that
`GROUP BY` (declare a key only over a `GROUP BY` the view is unique by), a key column is nullable
(a `PRIMARY KEY` cannot hold `NULL`), one is `TEXT`, `BLOB` or `JSON` (the server will not put one
in a key), or the key does not fit the index budget of the view's targets (declare it over fewer
or shorter columns: lazyview never adds a prefix a declaration did not write). Every refusal is
inert like a failed index: one `ERROR`, one record, the view stays `ready` and keeps its rows, and
nothing is retried until the text changes (the clause's own, or the view's statement) — a later
build never re-attempts what the operator was already told no to. The set a declaration has to
name is the **reduced** unit, not the `GROUP BY` as written: a `GROUP BY` the view is unique by can
be wider than the unit the analyzer kept, so over `customers` with `PRIMARY KEY (id)` a view
grouped by `c.id, c.name` accepts `PRIMARY KEY (id)`, while the two-column list is the refusal
above — another set of columns ([`plan_pk`](../src/target/decls.rs); [which view tables get a
`PRIMARY KEY`](#which-view-tables-get-a-primary-key) says how the unit is reduced).

What *changes which key* a clause declares is skipped, not refused, exactly as an index lazyview
cannot mean is: an expression (functional) part, a prefix length `col(4)`, a per-column
`ASC`/`DESC` or a partial-index `WHERE` asks for a key the table cannot carry (the key is the
whole column), so one `WARN` says `… in the declared PRIMARY KEY: no key is declared`, nothing is
recorded, and the view keeps the key lazyview derived. The options an index clause only ignores
are ignored here too — `USING BTREE` / `USING HASH`, `COMMENT`, `KEY_BLOCK_SIZE`, `VISIBLE` /
`INVISIBLE`, `ALGORITHM=`, `LOCK=`, `WITH (…)` — one `WARN` each, and the key is declared
without them.

A declared index — plain or `UNIQUE` — whose column list is **exactly** the table's
`PRIMARY KEY`, in that order, *is* that key and is never created a second time: `/stats` reports
it under `covered_keys` as satisfied. A `UNIQUE` over a *prefix* of the key is not covered by it — it
forbids something the key does not — so it is built only when its columns contain a set the SELECT proves
([a UNIQUE the query proves](#a-unique-the-query-proves)); otherwise it is refused. A `FULLTEXT` over the
same columns is still built, because a key does not search.

Two things to expect:

* On PostgreSQL the constraint keeps lazyview's own physical name — `<view>_pkey`, and after a
  rebuild the renamed engine name, `<view>_lv_new_pkey` — never the name you wrote: that name is
  the engine's to recognise, PostgreSQL index names live schema-wide, and a name the server
  truncates at 63 bytes could never be recognised again. The name you wrote in `ADD CONSTRAINT` is
  what `/stats` and the engine log report; nothing is renamed on the server for it, and no
  `ADD CONSTRAINT <name>` is ever sent. (The rule is the same on every family: the name is
  recorded, never rendered.)
* `DROP PRIMARY KEY` remains a clause lazyview reads and ignores: one `WARN`, and the table's key
  is left exactly as the engine maintains it.

## Metadata tables

The setup run (`lazyview setup`) creates these and adds a column an upgrade needs; the operations
run issues no DDL on them — it checks them and refuses to start (exit `2`) naming the setup run
([the two runs](operations.md#the-two-runs)). The status tables live in `LAZYVIEW_DATABASE`;
`_lazyview` lives there too, or in `LAZYVIEW_DEFINITIONS_DATABASE` when the definitions have a
schema of their own.

`_lazyview`: your definitions. The service only reads this table: the name and the
rebuild request below are written by you (or by your control plane or migration tool), never by
lazyview, so the audit log attributes every definition change to whoever made it.

| column | meaning |
|---|---|
| `id` | auto-increment key |
| `name` | view name, unique. Optional: a `CREATE VIEW` definition names its own view, a bare `SELECT` needs this column. lazyview never writes it, so your value is never overwritten |
| `definition` | a `SELECT` (with `name`) or a complete `CREATE VIEW` statement |
| `statements` | optional follow-up index / declared-`PRIMARY KEY` statements after the view's own statement; lazyview appends them to the definition when loading the row |
| `targets` | comma-separated target names; NULL means `source` |
| `enabled` | `1` (default) or `0` |
| `rebuild` | the rebuild counter, `BIGINT UNSIGNED`: `SET rebuild = rebuild + 1` asks for one rebuild, which lazyview acknowledges in `_lazyview_state.rebuild_served` and never answers by writing this column ([rebuilding a view](#rebuilding-a-view)) |
| `created_at`, `updated_at` | timestamps |

`_lazyview_state`: one row per view and target.

| column | meaning |
|---|---|
| `name`, `target` | primary key |
| `definition_id`, `definition_hash` | which definition the table was built from |
| `mode`, `detail` | `incremental` / `full` / `unknown` (not planned), and the kind or reason (see [above](#incremental-or-full)); a view in `error` keeps those of its plan |
| `route`, `access` | the access plan's route (`dedup`, `viewplan`, `recompute`, `full`; NULL while no plan is known) and its EXPLAIN text, whose header carries the fingerprint (`fp …`) |
| `state` | `building`, `ready`, `waiting` (a chained view whose upstream view is not built yet) or `error` |
| `managed` | `1` once lazyview created the table; only such tables are ever replaced or dropped |
| `rebuild_served` | the `_lazyview.rebuild` value this view and target were last built from, so a request is pending while `rebuild <> rebuild_served` ([rebuilding a view](#rebuilding-a-view)) |
| `last_error` | the error message in state `error` |
| `failed_indexes` | JSON list of the declared indexes this view and target operate without: `[{"index", "fingerprint", "reason", "since_unix"}]`, `NULL` when none. Written once per failure; a restart reads it back, so nothing in it is tried again until its declaration changes. Also shown by `_lazyview_overview` ([declared indexes](#declared-indexes)) |
| `pending_indexes` | JSON list of the declared indexes the online pass still owes this view and target: `[{"index", "since_unix"}]`, `NULL` when the table carries them all. A record, not a state: the pass writes this column and no other, and the view stays `ready` while one waits ([declared indexes](#declared-indexes)) |
| `built_indexes` | JSON list of the indexes lazyview itself built on this view and target from a declaration: `[{"index"}]`, `NULL` when it built nothing there. This record, not a shape, is what tells the reconcile its own indexes from the operator's: one named here that the definition no longer declares is dropped, and anything the table carries that is neither an engine key nor named here is the operator's own and is left alone. Names only on purpose — an unrelated edit of the definition cannot turn an index the engine built into one it would leave on the table forever. Not a column of `_lazyview_overview`: read the state row or `/stats` ([the three kinds of index](#the-three-kinds-of-index-on-the-views-table)) |
| `carry_indexes` | JSON list of the hand-made indexes a rebuild read off the table it replaced and has not created on the new one yet: `[{target, index, columns, parts, unique, fulltext}]` (`target` restates the row's own; `parts` is the prefix length per column, `null` the whole column), `NULL` while nothing is owed. The key lives only here — the catalog read of the old table was its only record, and the swap drops that table — which is what lets a PostgreSQL rebuild, where the create after the swap is the normal path, survive a stop in between: the next start names what the last run owed in one line and the pass puts them on. Cleared behind them, so an index you drop by hand stays dropped ([the three kinds of index](#the-three-kinds-of-index-on-the-views-table)) |
| `resume_at` | MySQL-family optional per-view/target position through which this table is known to hold every logged change; after a same-reads DDL swap it lets a restart resume there instead of replaying that DDL (PostgreSQL does not use this path) |
| `refreshed_at` | last time the table was built or refreshed |
| `updated_at` | last change of this row |

A state row deleted by hand is written back as it was within moments (`refreshed_at` restarts).
The state rows are lazyview's record of which tables it built: do not edit them. The rows of a
definition deleted while lazyview was stopped are removed at the next start (with the table, if
lazyview built one).

`_lazyview_status`: one row per `LAZYVIEW_INSTANCE_ID`.

| column | meaning |
|---|---|
| `instance_id` | the instance whose saved position and fencing epoch this row describes |
| `binlog_file`, `binlog_pos` | the saved resume/freshness position; see [freshness positions and chained waits](#freshness-positions-and-chained-waits) |
| `binlog_cursor` | the complete cursor, including the optional GTID/domain-server state belonging to that position |
| `epoch` | the fencing epoch, which grows each time an instance takes over |
| `server_identity` | the source identity written with the position after a source-server change |
| `updated_at` | last change of this status row |

`_lazyview_overview`: a view that joins definitions and state: `id`, `name`, `target`,
`enabled`, `state`, `mode`, `detail`, `route`, `access`, `last_error`, `failed_indexes`,
`refreshed_at`, `definition_updated_at`, `definition`. It is created by the setup run in the
service's own schema next to the status tables — the operations run does not require it — and it
reads the definitions
table through its schema qualifier (`LAZYVIEW_DEFINITIONS_DATABASE` or `LAZYVIEW_DATABASE`). It is
`SQL SECURITY INVOKER`, so whoever reads it needs `SELECT` on the definitions table as well as on
the overview. A definition that never got a state row shows up with NULL state. `route` is `dedup`,
`viewplan`, `recompute` or `full` (the view's access plan route, or NULL while no plan is known);
`access` is the access plan's EXPLAIN text, whose header carries its fingerprint (`fp …`), so it
names every source table, its read columns, filters and path, and the cascades.

```sql
SELECT * FROM _lazyview_overview;
SELECT name, target, last_error FROM _lazyview_overview WHERE state = 'error';
SELECT name, detail FROM _lazyview_overview WHERE mode = 'full' AND state <> 'error';
SELECT name, route, access FROM _lazyview_overview WHERE route = 'viewplan';
```
