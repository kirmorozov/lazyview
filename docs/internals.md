# How it works

**Overview.** lazyview stores a view definition (a `SELECT`) in a table and keeps a real table current from it. It is a
small Rust service that reads the binlog as a replica, and the table it maintains is an InnoDB table on the
source or another MySQL-family server, or a plain table in a PostgreSQL schema. Reading a view is a plain
table read, and lazyview reads source tables with non-locking `SELECT`s.

* **Units.** Each definition is parsed on the source family's profile
  (`analyze::parse_definition_in`) into its source tables, joins, filters and grouping. The ordinary
  source is MySQL; the development PostgreSQL-source path uses its own profile. It gets a *unit*:
  the key of a group of materialized rows. That is the first table's primary key (or a key reduced
  from it) for select/join views, the GROUP BY key for aggregates, the PARTITION BY key for window
  functions, and a single unit for aggregates without GROUP BY and top-N views (see
  [incremental or full](views.md#incremental-or-full)).
  The plan renderer still synthesizes MySQL-style quoted names: `analyze::vocab::quote_ident`
  quotes with backticks the names the analyzer synthesizes itself — the hidden `_lv_u<i>` unit
  columns of every incremental view, a join plan's lineage columns. A dialect that has to *run* that
  text therefore converts the quoting it is handed: `dialect::postgres::source_select` and its
  labeled build-read form `source_select_labeled` (#57) scan the plan on the MySQL tokenizer and
  answer a backtick-quoted name with this family's double quotes, so the read the build runs is
  PostgreSQL text end to end. They copy each expression as the plan wrote it and refuse what they
  cannot render, rather than answering the plan's own text: that text is the other family's quoting,
  and a read that quietly shipped it would die on the server with a syntax error far from the plan
  that caused it (`tests/pgsrc_source_select.rs` covers accepted and refused unlabeled texts;
  `src/mv.rs` covers the labeled family branch). The labeled form takes output labels from the layout
  and quotes them, and the read maps cells by position; an unquoted alias folded by the server
  therefore cannot change the layout's labels. The engine's own call site, `crate::mv`'s
  `Layout::source_sql`, returns the layout's finished statement; the family branch is
  `Layout::source_sql_family`, which calls the labeled form for the pgsrc build read.
* **One source-change stream, fanned out.** Each MySQL binlog row or development PostgreSQL pgoutput
  row is decoded once and routed to every view that reads the table. Updates that touch no column a
  view uses are dropped. A row maps to its units straight from the row image when the unit is
  reachable through equalities
  (`left_table.parent_id = right_table.id`). Otherwise one `SELECT DISTINCT` lookup per batch finds
  them.
* **One pair of row images, both families.** A pgoutput `Insert`, `Update` or `Delete` decodes to the
  same pair of `datum::RowImage` values (`before`, `after`) that a MySQL-family rows event is read as,
  and the engine feeds a view through one code path for both (`FeedRow`,
  [`src/accumulate.rs`](../src/accumulate.rs)). The relation's oid names the table the way a
  `TABLE_MAP`'s table id does, and the layout the images are read by comes from the relation's owner —
  the counterpart of the map a rows event resolves through `Engine::rows_image`
  ([`src/pgsrc/stream.rs`](../src/pgsrc/stream.rs),
  [`src/engine/stream.rs`](../src/engine/stream.rs), PR #750 of #57). The row-image path is
  implemented, but the PostgreSQL source itself is in development: a normal `postgres://` source
  DSN is refused at startup. PostgreSQL targets are supported separately
  ([server setup](server-setup.md#supported-servers)).
* **Short row images are never applied.** Row values carry no column ids: only the event's
  present-column bitmap says which columns are there, so a column left out *below* a column a feed
  reads shifts every value after it and the feed reads one column as another (`binlog_row_image`
  below `FULL` for the writing session; see
  [server setup](server-setup.md#a-session-that-writes-short-row-images)). Each watched table
  therefore carries, next to its routes, the prefix its feeds read: the highest column any of them
  may read — an alias's referenced and membership columns, its literal image, its unit and partial
  keys; a whole-view route's skip mask; and, for a cascade parent or a mapped child, every stored
  column of the shape, since which columns the derivation reads is cascade code's business
  (`TableNeed`, [`src/engine/mod.rs`](../src/engine/mod.rs)). Every rows event of that table is compared with the prefix once,
  not per row: the two bitmaps are fields of the event header, so a full image costs a pass over the
  bitmap's own bytes (one word for a table of up to 64 columns) and no row decode beyond what the
  event needed anyway. A short one applies nothing: it is counted (`lazyview_short_row_images_total`),
  warned about at most once a minute, and each version reading the table takes the cheapest safe
  answer — the units the event touched, where the images still name the unit columns of all that
  version's routes on the table, and `ViewDirty::mark_all`, one whole-view refresh, otherwise; a
  version whose rows go to the de-duplication core's consumer always takes the whole-view refresh,
  because that consumer is host-neutral shared code (`src/dedup/**`, reached only through its
  target-action hooks) that sees rows as `RowImage` values and cannot tell a compacted image from a
  full one. UNION routes use their branch-local safe answer rather than guessing a unit, and an
  image side that exactly matches a layout this release does not write is refused separately by
  `event_refused` (`src/engine/stream.rs`). A cascade route also records the short image and
  distrusts its map; a later parent change uses the streamed rebuild to reseed it
  (`src/accumulate.rs`). Columns above the prefix are don't-care, which is what keeps an image that
  leaves a trailing VIRTUAL generated column out legal rather than short (the VIRTUAL-column row
  images of
  [server setup](server-setup.md#caveats-per-line), issue #7).
* **Lineage, not the current state, for old rows.** The current state of the sources can be
  ahead of the binlog read so far, so an old row joined with the *current* rows of the other
  tables may find nothing (a parent row and a child row deleted one after the other). Select/join
  views therefore store the primary key (or the whole row) of each looked-up table in hidden
  indexed columns (`_lv_a<i>_pk<j>`): the old rows are found in the materialized table by key,
  the new rows by a key-restricted query on the sources. Grouped views still join images with
  the current state, which is exact for one such table. With several, every
  combination of them is looked up with their images, and each flush's images are remembered
  until the binlog has been read past the server position taken right after its lookups: every
  change those lookups could see is combined with them before they are dropped
  (`src/lookback.rs` has the argument). The lookups run one after another; however many images are
  remembered, they pin the saved position until their window closes rather than causing a rebuild.
* **Visibility fence.** Binlog events arrive before their transaction is visible. Before reading
  the sources lazyview waits for it: `WAIT_FOR_EXECUTED_GTID_SET` on MySQL / Percona with GTIDs,
  or, where the flavor reports a committed consistent-snapshot watermark (MariaDB), that position.
  Otherwise it uses one commit of its own to `_lazyview_fence`: with `binlog_order_commits=ON` the
  server commits in binlog order, so when it returns every transaction read is visible. If that
  cannot prove visibility, `LAZYVIEW_VISIBILITY_DELAY_MS` is the fallback; `OFF` is warned. The
  development PostgreSQL-source path instead checks `pg_current_snapshot()` in
  `src/pgsrc/fence.rs` and does not use the MySQL delay fallback.
* **De-duplication.** Unit keys are buffered for `LAZYVIEW_BATCH_WINDOW_MS` (200 ms), single-column
  integer keys in an IntSet (a foldhash hash set of ids; the Cargo feature `roaring` switches it
  to a roaring bitmap for dense id ranges) and others in foldhash hash sets. Thirty writes to one
  key across three tables become one refresh of that key.
* **Non-blocking reads, diff writes.** MySQL-family sources are read only with plain, non-locking
  `SELECT`s (READ COMMITTED), never with `INSERT … SELECT`; the development PostgreSQL-source build
  uses a `REPEATABLE READ` exported-snapshot cursor (`src/pgsrc/build.rs`). Fresh rows are compared
  with the materialized rows of each unit, and only the units that changed are written, per chunk of
  units and target:
  the chunk's statements each commit on their own (a transaction held every row lock of the chunk
  to its `COMMIT`, so two chunks locking the same rows in different orders deadlocked, #331), and
  every writer runs them in one key order: the order of the target's own index. An upsert takes
  its row locks in the order of its `VALUES`, a delete or an update by key in the order its index
  scan meets the rows, and two writers that disagree on that order cross — ERROR 1213. So a
  chunk's keys go out sorted as the index compares them, not by their bytes
  ([`src/mv/collate.rs`](../src/mv/collate.rs)): text by the column's collation — the UCA
  collations by the DUCET order of the ASCII characters of their UCA version (`_0900_` and
  `uca1400` share one table; the older `unicode_ci` and `unicode_520_ci` weigh the grave accent
  and the circumflex as the accents they are, so those two come before the rest of the
  punctuation), `general` and the other case-insensitive collations by their upper-case fold,
  `_bin` and any case-sensitive collation outside the UCA by code point, a Latin-1 letter with an
  accent as its base letter, and the PAD SPACE collations (every one but the `_0900_` and
  `_nopad_` ones) padding the shorter value with spaces — and DECIMALs and TIMEs by value, an ENUM
  by its position in the column's type and a SET by its bit mask. Floats use `f64::total_cmp`,
  including the signed-zero distinction, so `-0.0` and `0.0` remain distinct. What is left to
  `Datum`'s own order (NULLs first, integers, dates, binary strings) is already the index's, and
  collation-equal text is split by that fallback too, so the order stays total. Concurrent chunks then queue instead of deadlocking. Where
  lazyview does not have the index's order — text beyond Latin-1, which it weighs by its folded
  code point after all ASCII; a case-sensitive collation outside the UCA, which it weighs by code
  point; a PostgreSQL target's text, whose collation is the database's and unknown to lazyview —
  two keys can still cross there; those answered conflicts are eligible for the statement retry on
  either family. MySQL 1205/1213 and PostgreSQL 40P01/40001/55P03 are answered lock conflicts
  (`lock_conflict`, [`src/supervisor.rs`](../src/supervisor.rs)). The retry keeps the same connection
  and its permit rather than taking the zombie fence; a retry that wins logs the INFO line and
  increments `lock_conflicts_retried`, while a write that exhausts its retries uses the failed-write
  WARN. A `lock_not_available` (55P03) rides the same retry: it is a lock-wait answer at the write
  session's bound, not a lost connection. If the retry cannot clear it, #763 keeps that as
  contention — the lag's `lock_waits`, rather than a target-down failure. The PostgreSQL
  deadlock/serialization cases are pinned twice:
  `a_pg_write_answered_40p01_or_40001_is_retried_like_mysql_1213`, in the module's own tests (a real
  driver error per SQLSTATE, including 55P03, the classification and one spent try of
  `Policy::STATEMENTS`), and `targets_pg_write_deadlock_is_retried`
  ([`tests/targets.rs`](../tests/targets.rs)), which arranges a deadlock between its own session and
  the engine's write backend on a PostgreSQL target, judges it by `supervisor_retries` — the counter
  only `next_try` moves — and then compares the whole view with the source. The resume position
  is saved only after a whole chunk succeeded, so a chunk cut in half by a crash is safe: the
  replay re-reads the table and writes exactly what is still missing.
* **Upserts by row key.** Most view tables have a unique row key: the unit (the PRIMARY KEY, or
  the family's row index — `_lv_row` on MySQL-family targets and `<table>_lv_row` on PostgreSQL,
  or `_lv_<definition_hash>_lv_row` when that formatted name exceeds 63 bytes — when the unit can
  be NULL or is hidden) for grouped and single-table views, the unit plus the
  lineage columns (the family's row index) for select/join views whose other tables all carry their
  primary key as lineage. In a changed unit only the rows that differ are written: changed and new
  rows go in as multi-row upserts — `INSERT … ON DUPLICATE KEY UPDATE` on
  MySQL-family targets (row-alias syntax only for non-MariaDB servers reporting 8.0.19 or later;
  `VALUES()` on MariaDB and older MySQL/Percona) and
  `INSERT … ON CONFLICT (<row key>) DO UPDATE` on PostgreSQL (`PgConn::write_tx`,
  [`src/target/postgres.rs`](../src/target/postgres.rs)) — and only then are the rows that vanished
  deleted by key (batched `IN` lists and `BETWEEN` ranges). The vanished-key delete is last; keyed
  `delete_keys` replacements (notably NULL or duplicate keys) can delete before the upsert, so a unit
  can briefly be empty between autocommit statements. A replay from the saved position still finds
  it because the position is saved only after the whole chunk succeeds. A key the server deems equal
  but that differs in bytes (case, trailing spaces) is handled by that upsert, which fires on the row
  the table holds and rewrites its stored key to the new spelling. A key with a NULL never conflicts
  in a unique index, so such rows are deleted and inserted again. Views without a row key (a table
  joined straight on the unit, such as `left_table JOIN right_table ON left_table.parent_id =
  right_table.id`, one without a primary key, unit columns that can only be indexed by a prefix) are
  written as a multiset: the new copies of each row value go in first, then the surplus old copies are
  deleted by their values. The diff and the delete compare DECIMALs by value (so `0` and `0.00` are
  one value), and a float zero as `0` whatever its sign. Each delete is capped at the surplus copies it
  removes (`LIMIT` on MySQL-family targets and a `ctid` subselect on PostgreSQL), so a statement cannot
  remove more than the surplus after the new copies are in. For this keyless form, a unit is never absent
  between the inserts and the deletes. Statements are bounded by `LAZYVIEW_WRITE_BATCH_ROWS`,
  `LAZYVIEW_WRITE_BATCH_BYTES` and 60,000 placeholders. A
  table built by a version without upserts lacks the family's row index and is rebuilt once on
  resume. On a table with a declared UNIQUE the writes of a chunk are ordered so that no statement
  takes a unique value another row of the chunk still holds: frees before takes, and a changed row that
  keeps a unique value moved in place by one `UPDATE`, keyed and keyless chunks alike
  (`src/mv/order.rs`, #650; [views](views.md#declared-indexes) has what that costs a swap). Two
  comparisons live here, deliberately apart: the key order of
  [`src/mv/collate.rs`](../src/mv/collate.rs) above is how the target's index compares values, so
  two writers of one table queue instead of deadlocking, and `order.rs`'s fold decides when two
  values are ONE value for the UNIQUE. That second comparison is the collation's own as far as its
  name states it — case, trailing spaces, and the marks over the
  letters for a name that says accents do not matter (#661). A write the target refuses for a value
  another row of the chunk holds waits for the chunk's remaining statements and runs again after
  them, in rounds that stop when a round writes nothing (`src/mv/defer.rs`): the target is the
  authority on equality, and an equality the name does not state is one the plan learns only from
  the refusal. A refusal of a row's own key (#469) is answered by the upsert, never by waiting.
* **Values as stored.** On MySQL-family sessions, lazyview drops `STRICT_*`, `NO_ZERO_DATE` and
  `NO_ZERO_IN_DATE` from the server's `sql_mode`, and the parser flags `ANSI_QUOTES`, `PIPES_AS_CONCAT`,
  `HIGH_NOT_PRECEDENCE`, `NO_BACKSLASH_ESCAPES` and `IGNORE_SPACE` (definitions are read and SQL
  is written in the default mode; see [server setup](server-setup.md#sql_mode)). Zero dates (`'0000-00-00'`, `'2020-00-00'`) are read, compared
  and written as stored, as MariaDB does in any mode. MySQL in strict mode would group
  `'2020-00-00'` with `'0000-00-00'`. TIMESTAMP columns are read as `UNIX_TIMESTAMP(…)` and
  written in a `+00:00` session, so instants in a DST fall-back hour keep their hour. Other
  expressions keep the server's time zone. BIT values are written as integers. PostgreSQL targets
  use their text codec and UTC session; a zero date is written as NULL and reads back as zero only
  in a NOT NULL date-family column (`date`, `datetime` or `timestamp`). A nullable date-family
  column and every other type keep NULL on read (`src/target/postgres.rs`, `src/datum.rs`, D5).
* **Cascade cache.** On MySQL/MariaDB, changes made by a cascading foreign key are done by the
  storage engine and never reach the binlog ([foreign-key cascades](views.md#foreign-key-cascades));
  the development PostgreSQL-source path logs them as child rows (`src/source/postgres/mod.rs`).
  On MySQL/MariaDB, where the plan cannot trace such a route through the parent's row, and the child
  table has a primary or NOT NULL unique key and the foreign key is compared by equality, the version
  keeps the child rows the view can read — their key, their foreign-key value and the stored columns
  its routes
  take values from, only the rows its aliases' filters keep — in an in-memory cache
  (`src/cascade.rs`, one per version, no table). The cache is seeded from the source when the
  version is built and when lazyview starts, and kept current from the child's own row events;
  while a build seeds, the changes are logged and replayed in binlog order when the seed is
  installed. A parent delete or key update takes the rows kept under the old key and replays
  them as the deletes, or foreign-key updates, the storage engine made, through every route of
  the child table; routes that cannot be mapped at all keep the online rebuild, while a mapped
  route refused only by the byte budget uses the bounded repair described below. After a restart, a
  parent change whose event was logged before the seed can leave a gap window: it is counted
  (`cascade_gaps`) and warned about at most once a minute. The new-side read and the gap fallback
  heal it with a bounded name read or a whole-view refresh (`mark_all_gap`); a distrusted map takes
  the streamed rebuild to reseed instead. Cost: per binlog event, one check of the cascade routes plus,
  for a mapped one, its cache operation (a hash update for a child row, a lookup plus the
  synthesized child events for a parent delete or key update); per flush, nothing; in memory,
  one entry per kept child row, with every view's rows together bounded by ONE process-wide pot
  (`Config::mem.cascade_hold_bytes`, half a hold: `U / 8` of the memory budget; the sizing rule and
  its arithmetic: [performance](performance.md#memory-what-is-bounded-and-by-what), `src/mem.rs`). Each version charges its own counter
  (`ViewDirty::cache_bytes`) to the shared `cascade` gauge
  (`crate::metrics::HeldGauge`, one registry per process), and the keep site
  (`accumulate::cache_child`) refuses the child row the moment the gauge's aggregate — every
  version's bytes at once — plus that row would pass the pot: `others + after <= budget`, where
  `others` is every other version's charge on the same gauge. The bound costs one relaxed atomic
  load per keep (taken only when a row is actually kept with a budget set) and no allocation —
  `accumulate::tests::shared_pot_check_adds_one_atomic_and_no_allocation` bounds it at one atomic
  and zero allocations, and
  `accumulate::tests::the_pot_read_costs_one_load_and_one_row_whatever_the_owners` pins it at one
  aggregate read and one priced row per keep whether 100 live versions charge the pot or 1000 do.
  Nothing is evicted, so the pot sits at its budget plus one entry's overshoot, and the refused
  route latches as a budget gap (`ViewDirty::cascade_budget_gap`, healed by a build's seed): its
  parent changes take the bounded name read of the materialized table or the whole-view refresh,
  never a rebuild — the bound never trades correctness for memory.
* **Full-refresh fallback.** Definitions that cannot be maintained per unit
  ([list](views.md#what-makes-a-view-full)) are rebuilt into a shadow table and swapped in. A
  change marks the view stale; with no rebuild in this run it is eligible immediately, and
  otherwise the next routine rebuild is eligible once `LAZYVIEW_FULL_REFRESH_MS` (60 s) has passed
  since the previous rebuild started. Changes arriving during a running build are marked for another
  rebuild. Between refresh slots, the engine's floor (the saved and the reported position) leaves out
  a maintained full-mode version's own buffer; a build in flight still holds the floor. The view's own
  floor (`/stats` `since`) keeps it. Every start builds a full-mode view from a whole read
  (`load_slots`; `try_resume` is the incremental views' path).
* **Online changes.** New or changed definitions, renames, and source-table `ALTER`, `TRUNCATE` or
  `RENAME` are reconciled into a new version when the plan cannot be swapped in place. The new table
  then replaces the old one with an atomic swap (`RENAME TABLE` on MySQL-family targets and the
  transactional rename on PostgreSQL). Readers never see a missing or half-built table. A PostgreSQL
  source catalog recheck can instead re-plan a moved definition in place; if a table or column is
  gone, it puts the affected views in `error` rather than rebuilding from that source
  (`src/engine/flush.rs`).
* **The catch-up after a build.** For an incremental version, between a build and its swap sit the
  changes the version's buffer collected while the build read the source; they are applied to the
  shadow table before that table goes live. On the supervised, non-UNION, MySQL-family path, the
  apply is a task of its own (`catchup::buffered_task`, `src/engine/catchup.rs`); with the supervisor
  off or for UNION branches, the engine awaits `refresh` inline instead (`src/engine/build.rs:1299-1354`).
  A full-mode rebuild reads the source as the new version instead; full-mode builds can also perform
  the swap inside `build_task` (`src/engine/build.rs:262-267,3281-3337`). On the task path, how long
  one view's backlog takes to apply delays no other view's refresh; the inline fallback does not provide
  that isolation. The task dials its own MySQL source session and its own session per pending target,
  each of them dialled by the first statement that
  needs it: the first materialized read of a lookup that asks that target — the lineage, presence and
  cascade-name reads, the ones that resolve units from the view's own rows (`presence_lookups`,
  `name_lookups` and `lineage_lookup`, [`src/engine/read.rs`](../src/engine/read.rs)) — or the job's own dial, when no
  read asked it (`dial`, [`src/engine/catchup.rs`](../src/engine/catchup.rs)). Its source session is a
  `SourceConn` (`RoleConn<SourceConnection>`), the engine's query connection type; metadata uses
  `RoleConn<MetaStore>` instead (`src/engine/connect.rs:868-902`, `src/engine/mod.rs:1647-1657`). Each
  of its round trips — the lookups' statements and the position read (`BufferedCtx::sq`,
  `BufferedCtx::current_position`, `src/engine/catchup.rs`) — runs under the one liveness rule:
  while the source answers a connect of its own every `LAZYVIEW_TARGET_TIMEOUT_MS`. A silence ends
  the run with a timeout, and its report takes the existing arm of a failed catch-up
  (`finish_next`, `src/engine/build.rs`): the supervisor's own `Timeout` is not by itself a
  connection-healing signal, so it heals none of the engine's own connections, the buffer is merged
  back and the version rebuilds on the replan backoff — no second retry policy (#639). The engine's
  own read dials on demand the same way
  (`Engine::read_materialized`, [`src/engine/read.rs`](../src/engine/read.rs)). A target that does not answer one of
  the run's reads is not asked again by that run's lookups — the next target holds the same rows of
  the shadow — but the job dials it too, and a target that does not answer there either is one the
  run failed on: the round that reads the report takes that target down, its state row carries the
  reason and arms the retry, and the other targets keep their changes (`finish_next`, [`src/engine/build.rs`](../src/engine/build.rs)).
  On the task path, two rules hold because the apply is a task and not the loop; both are written
  where the two paths of a lookup meet — the `Reads` trait, whose two implementations are the loop's `Engine` and
  the run's `BufferedCtx`: the catch-up's own lookup statements do not call `Metrics::beat`, which
  is the binlog loop's liveness and what `/livez` judges
  ([health endpoints](operations.md#health-endpoints)). The loop beats once per statement of its own
  lookups, source and materialized reads each; retry helpers beat on their failed tries as their own
  liveness rule, not as a substitute for the loop's beats. A run counts its own statements instead
  of reading the engine-wide counter the loop and the other runs add to at the same time.
* **What a catch-up holds, and what it gives back.** On the task-based path, a version whose catch-up
  is in flight holds two buffers, each with the replay position of its oldest change: the one handed to the run, whose
  position travels with it and comes back only with the part the run did not apply (`Catch::since`,
  [`src/engine/mod.rs`](../src/engine/mod.rs)), and what arrives for the version while the run lasts, whose position is
  the version's own (`Next::since`, [`src/engine/mod.rs`](../src/engine/mod.rs)). The two are only ever lowered into one
  another (`lower_since`, [`src/engine/lag.rs`](../src/engine/lag.rs)), never replaced: the live version the swap makes
  holds the changes that arrived during the run at *their* position, so its first refresh pins a
  target that fails them there, and `applied()` and the saved position never pass a change some
  target has not written. The images a run remembered for its lookups (the lookup rule above: a
  view with two or more tables whose changed rows are looked up by their images alone,
  [`read::plain_lookups`](../src/engine/read.rs)) stay with the version until the swap is done, and
  the live version takes them over together with the buffer, so a change that arrives during the
  swap is looked up alongside them (`Buffered::recent`, transferred to `Next::recent`
  (`src/engine/mod.rs:1376-1388`, `src/engine/build.rs:1171`)). Only such a view holds the saved position while
  a build runs beside its live version (`Next::images_floor`,
  [`src/engine/mod.rs`](../src/engine/mod.rs)): at the oldest change buffered for the build, from
  the first one until the live version has the images. The live version has read past those changes
  and forgotten their images by then, so a restart from a later position would have them nowhere,
  while the partial build's target is `ready` by then. The reported position (`applied()`) does not
  wait for it — the target's own state row says when it is there. Every other view holds nothing
  more than before: what its build buffered is in the new table before the swap, and the live
  version keeps every change from there on. A run that fails gives back everything it did not
  apply — the buffer and
  the images remembered for its lookups are put back in place before its lookup phase's result is
  even read, so the report's rest is never empty by accident (`prepare`, [`src/engine/catchup.rs`](../src/engine/catchup.rs)) — and the
  version merges them back before it rebuilds. A version abandoned while its run is in flight (the
  run's report never came, or a definition change replaced the version) has its task aborted, the
  supervisor's chunk operations going with it (`start_next`, [`src/engine/build.rs`](../src/engine/build.rs); `next_failed`,
  [`src/engine/refresh.rs`](../src/engine/refresh.rs)); the rebuild that replaces it reads the view from the source, and a
  build drops and re-creates the shadow table before it writes (`create_shadow_marked`,
  [`src/target/mysql.rs`](../src/target/mysql.rs)), so nothing an aborted run had sent lands in the new version.
* **Targets.** A view can also be materialized on other servers (`_lazyview.targets`). A refresh
  reads each chunk's sources once and writes the targets independently, so one that fails is
  skipped from then on and reported while the others keep their changes (`refresh`,
  [`src/engine/refresh.rs`](../src/engine/refresh.rs)). A round that finds every target of the view
  behind hands its units to each target's owed set and keeps everything else in the buffer: the
  keys whose units only a lookup or a computation can tell (`images`, `derive`, `marks`, `holds`,
  `name_pending`), and the records that travel with the buffer (`tally`, `cache`). A round that owes
  a rebuild keeps its whole buffer — the view's own maintenance lives in it
  (`kept_after_no_target_round`, [`src/engine/lag.rs`](../src/engine/lag.rs)).
* **Crash, restart, resume.** The binlog position is saved in `_lazyview_status`. On a fatal error
  lazyview exits non-zero. After a restart it resumes from the saved position and re-applies the
  changes since then, which is safe to do twice. Each `_lazyview_state` row also carries `route`
  (the access plan's route: `dedup`, `viewplan`, `recompute`, `full`) and `access` (the plan's
  EXPLAIN text, its fingerprint in the header), written at every state change;
  `LAZYVIEW_SYNC=false` is deprecated and now runs the setup/validation path (`lazyview setup`);
  that path compares stored access-plan fingerprints and reports changes instead of streaming.
