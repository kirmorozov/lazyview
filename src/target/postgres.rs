//! PostgreSQL as a target: the statements and the connection of a `postgres://` target DSN.
//! The connect level (PR T1) is real: [`PgConn`], its session ([`session_setup`]) and its
//! [`WriteOpts`]; so are the type map and the text codec of PR T2 ([`pg_type`], [`param_text`],
//! [`CellRead`]), which decide what a source column becomes here and how a value crosses.
//! The statement functions below are real from the PR that owns them (T3: the DDL, T4: the
//! upsert, the filter, the diff read and the swap); the ones of the write path are `PgConn`
//! methods, because a PostgreSQL statement never runs on a MySQL connection, and the
//! supervisor reaches them through the write pool of PR T5, which hands each write op its
//! dedicated `PgConn`.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::error::Error;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};
use mysql_async::{Conn, Value};
use sqlparser::ast::{CastKind, DataType, Expr, Value as SqlValue};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_postgres::types::{private::BytesMut, Format, IsNull, ToSql, Type};
use tokio_postgres::GenericClient;

use crate::accumulate::{UnitChunk, UnitKind, UnitSet};
use crate::analyze::{follow, Presence};
use crate::datum::{Datum, Key};
use crate::metrics::{self, Metrics, PoolGauges};
use crate::mv::{Applied, Diff, Layout, MvCol, PageCursor, Upsert, WriteOpts};
// The PostgreSQL text parsers, called from their one home (`src/source/pgtext.rs`) rather than
// kept here: the source's row decode reads the same text and must not grow a second codec (§0.2).
use crate::source::pgtext::{
    bit_cell, bytes, float_cell, int_cell, parse_bytea, parse_date_text, parse_time_text,
};
use crate::target::{
    lineage_indexes, old_name, partial_indexes, row_index, shadow_name, union_unit_indexes,
    unit_index, ColumnInfo, KeyPart, KeyPlan, Kind, MvFilter, RowIndex, TableColumn, MARKER_PREFIX,
    PG_KEY_BYTES,
};

mod connect;

// The two pieces of a target DSN's TLS handling that a caller outside this module needs: the
// `sslmode` rules and the rustls config they select. The integration harness connects to a
// PostgreSQL *target* too (tests/common/pg.rs), and a managed one (Amazon RDS, Aurora) refuses a
// plaintext startup because the matrix's parameter group sets `rds.force_ssl=1` — so the harness
// has to speak TLS, and it has to mean exactly what the engine means by it. One definition, here.
pub use crate::tls::client_config;
pub use connect::{parse_target_dsn, TlsPolicy};

/// One PostgreSQL target connection: the driver's `Client`, the backend `pid` (read once at
/// connect with `SELECT pg_backend_pid()`, so the zombie fence of PR T5 kills exactly this
/// backend), the DSN it came from and the server's version — read once at connect too, the one
/// number the target's version floor is decided on.
pub struct PgConn {
    pub(crate) client: tokio_postgres::Client,
    /// Read once at connect; the write pool (T5.1) hands it to `write_once` and
    /// [`fence_and_wait`] terminates exactly this backend.
    pub(crate) pid: i32,
    pub(crate) dsn: String,
    /// `current_setting('server_version_num')`, read once on the connect that made this backend
    /// (`major * 10000 + minor` from 10 on: `170000` is 17.0, `160016` is 16.16). Its reader is
    /// [`PgConn::connect_target`], which refuses a backend below [`connect::MIN_TARGET_MAJOR`]; a
    /// leg that has to know which major it is writing to reads it here rather than asking again.
    pub(crate) server_version_num: u32,
    /// Whether the SERVER still thinks this session is inside something: an explicit transaction
    /// block ([`PgConn::tx_block`]) or a COPY. The write pool of issue #786 never hands such a
    /// connection to a second write (a backend whose status byte is not `idle` would run the next
    /// write's statements inside the previous one's transaction), and nothing resets the session
    /// behind the pool's back — the same reason the MySQL pool runs `reset_connection(false)` and
    /// the same reason it can: the write path opens no transaction at all (see [`PgConn::write_tx`],
    /// autocommit since #331), so the flag is set by the ONE statement family that does
    /// ([`PgConn::tx_block`]) and by whatever COPY a future path adds.
    pub(crate) session_open: AtomicBool,
    /// The reads this session has prepared when it serves a PostgreSQL SOURCE (#57, E3b): the
    /// statements of [`crate::pgsrc::read`], kept with the backend they were prepared on (a pooled
    /// one keeps them across checkouts) and gone with it. `None`, allocating nothing, until the
    /// session's first source read — so on every session that only writes.
    pub(crate) reads: Option<Box<crate::pgsrc::read::Statements>>,
}

impl PgConn {
    /// The session and its prepared reads, borrowed together: a source read runs on the one and
    /// keeps its statement in the other ([`crate::pgsrc::read::query`]).
    pub(crate) fn reader(
        &mut self,
    ) -> (&tokio_postgres::Client, &mut crate::pgsrc::read::Statements) {
        (&self.client, self.reads.get_or_insert_with(Box::default))
    }

    /// [`WriteOpts`] for a PostgreSQL target (T1.5): no packet limit, so batching is bounded by
    /// rows and bytes only (the MySQL `max_packet/2` cap is skipped — PostgreSQL has no such cap to
    /// honour) and upserts are `ON CONFLICT (row key) DO UPDATE` (rendered by T4).
    ///
    /// Nothing here depends on the server's major, and the floor is what makes that safe: no
    /// backend below [`MIN_TARGET_MAJOR`] ever reaches a write. What this used to do is ask the
    /// server for its version on every call — one `SELECT` per batch for an answer that is a
    /// property of the backend — and [`PgConn::connect`] reads that once now.
    #[allow(clippy::unused_self)] // the engine's dispatch calls this as a method on the connection,
                                  // as it calls `mysql::write_opts`; the version it used to ask for
                                  // arrived at connect, so `self` stays for that shape and nothing else
    pub(crate) async fn write_opts(
        &self,
        kind: crate::target::Kind,
        batch_rows: usize,
        batch_bytes: usize,
    ) -> Result<WriteOpts> {
        Ok(WriteOpts {
            batch_rows: batch_rows.max(1),
            batch_bytes: batch_bytes.max(1024),
            upsert: Upsert::OnConflict,
            kind,
        })
    }

    /// One explicit transaction block (`BEGIN; …; COMMIT;`), sent as a single simple query, with
    /// the pool's view of the session kept truthful while it runs: [`PgConn::session_open`] says
    /// "inside a transaction" for the duration and is cleared only when the whole block answered
    /// `Ok`. A block that failed midway left the server's transaction ABORTED, and that session is
    /// exactly what [`PgPool`] must never hand to another write. The only caller today is
    /// [`PgConn::swap`], on a build connection; the write path itself runs autocommit statements
    /// (#331), which is why a reused write connection meets an idle session.
    pub(crate) async fn tx_block(&self, sql: &str) -> Result<()> {
        self.session_open.store(true, Ordering::SeqCst);
        match self.client.simple_query(sql).await {
            Ok(_) => {
                self.session_open.store(false, Ordering::SeqCst);
                Ok(())
            }
            Err(e) => Err(anyhow::Error::new(e).context("running the transaction block")),
        }
    }
}

// ---------------------------------------------------------------------------
// The write statements (PR T4): the upsert, the unit filter, the diff read, the
// write transaction and the swap. A PostgreSQL statement never runs on a MySQL
// connection, so the `mysql_async::Conn`-typed arms of `crate::target` stay
// unreachable and the real statements are `PgConn` methods; the write pool (T5.1)
// hands each write op its own dedicated `PgConn`.
// ---------------------------------------------------------------------------

/// `INSERT ... ON CONFLICT (<row key>) DO UPDATE` of `n` rows (T4.1), or the plain multi-row
/// `INSERT` of a build when `key` is `None` (`fill` never upserts, T4.7). Placeholders are
/// `$1..$n` in statement order — one row after another, one column after another — which is the
/// order the writer binds its values in.
pub(crate) fn insert_sql(
    schema: &str,
    table: &str,
    layout: &Layout,
    n: usize,
    key: Option<&[usize]>,
) -> String {
    let cols: Vec<String> = layout.cols.iter().map(|c| quote_ident(&c.name)).collect();
    let width = layout.cols.len().max(1);
    let rows: Vec<String> = (0..n)
        .map(|r| {
            format!(
                "({})",
                (0..width)
                    .map(|i| format!("${}", r * width + i + 1))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        })
        .collect();
    let mut sql = format!(
        "INSERT INTO {}.{} ({}) VALUES {}",
        quote_ident(schema),
        quote_ident(table),
        cols.join(","),
        rows.join(",")
    );
    if let Some(key) = key {
        // Every column is in the `DO UPDATE SET` list, the key columns too: a collation-equal key
        // takes the new bytes, the same reason as the MySQL form (src/mv.rs:1236-1244). The
        // conflict target names the row key, the table's only unique key (T3.2 builds its index).
        let set = |i: &usize| {
            let n = quote_ident(&layout.cols[*i].name);
            format!("{n} = EXCLUDED.{n}")
        };
        let mut sets: Vec<String> = layout
            .cols
            .iter()
            .enumerate()
            .filter(|(i, _)| !key.contains(i))
            .map(|(i, _)| set(&i))
            .collect();
        sets.extend(key.iter().map(set));
        let target = key
            .iter()
            .map(|&i| quote_ident(&layout.cols[i].name))
            .collect::<Vec<_>>()
            .join(", ");
        sql.push_str(&format!(
            " ON CONFLICT ({target}) DO UPDATE SET {}",
            sets.join(", ")
        ));
    }
    sql
}

/// The `$n` form of the unit filter (T4.2) with the parameters the dispatcher hands back. No
/// column is named for a position here, so each is the type map's own fallback, `text` (D2); the
/// write path renders its filters with [`filter_bind`] and the real columns, which is what gives a
/// `bytea` key its `\x` form and a zero date its NULL (D5).
pub(crate) fn unit_filter(
    chunk: &UnitChunk,
    cols: &[String],
    kinds: &[UnitKind],
) -> (String, Vec<Value>) {
    let (f, params) = filter_bind(chunk, cols, kinds, &[], 1);
    (
        f,
        params
            .into_iter()
            .map(|p| match p {
                None => Value::NULL,
                Some(s) => Value::Bytes(s.into_bytes()),
            })
            .collect(),
    )
}

/// `(predicate, parameters)` of `chunk` over `cols`: the shape of
/// [`crate::accumulate::UnitChunk::filter_typed`] — every expression parenthesized, integer runs
/// as `BETWEEN` ranges and inline `IN` literals, a key component that binds as NULL as an `IS NULL`
/// literal — with `$n` placeholders numbered from `first` in statement order and **no**
/// `CAST(? AS JSON)`: a jsonb column compares to an untyped parameter by jsonb equality.
///
/// `first` is what lets one statement carry two filters (the unit filter ANDed with the whole-row
/// match of [`delete_rows_exact`]): the second one numbers after the first, because a PostgreSQL
/// parameter is named, not positional, and one number means one type to the server.
///
/// `types[i]` is the target column of position `i`: it decides the text a key is bound as
/// ([`param_text`], T2) and turns the zero date into the NULL the writer stored for it (D5); a
/// position without a column is a `text` one. Neither `UnitKind` changes anything here: JSON
/// compares as jsonb, and a TIMESTAMP is one instant for a `TimeZone = 'UTC'` session (T1.4), so
/// MySQL's `CAST(? AS JSON)` and its DST hour-widening (`src/accumulate.rs:288-300`) are both
/// artifacts of the MySQL session and not of the keys.
fn filter_bind(
    chunk: &UnitChunk,
    cols: &[String],
    kinds: &[UnitKind],
    types: &[&MvCol],
    first: usize,
) -> (String, Vec<Option<String>>) {
    if let UnitChunk::Branch(branch, inner) = chunk {
        let (filter, params) = match inner {
            Some(inner) => filter_bind(inner, cols, kinds, types, first),
            None => ("TRUE".to_string(), Vec::new()),
        };
        return (
            format!("({filter}) AND ({} = {branch})", quote_ident("_lv_branch")),
            params,
        );
    }
    if let UnitChunk::Partial(at, c) = chunk {
        // Only these positions are constrained (`src/accumulate.rs:241-248`); the callers pass one
        // column per position, so the two lists stay parallel here.
        let cols: Vec<String> = at.iter().map(|&u| cols[u].clone()).collect();
        let types: Vec<&MvCol> = at.iter().filter_map(|&u| types.get(u).copied()).collect();
        return filter_bind_keys(c.keys_ref(), &cols, &[], &types, first);
    }
    filter_bind_keys(chunk.keys_ref(), cols, kinds, types, first)
}

fn filter_bind_keys(
    chunk: crate::accumulate::UnitChunkKeysRef<'_>,
    cols: &[String],
    _kinds: &[UnitKind],
    types: &[&MvCol],
    first: usize,
) -> (String, Vec<Option<String>>) {
    if cols.is_empty() {
        // A view with no unit columns - the global aggregate, one unit: the whole table. An empty
        // column list would render `() IN (())`, a syntax error here, so the filter matches every
        // row: the same semantics as the MySQL family's empty-unit arm of `write_tx_mysql`
        // (`src/mv.rs:1122-1125`), whose `TRUE` this is.
        return ("TRUE".to_string(), Vec::new());
    }
    let exprs: Vec<String> = cols.iter().map(|e| format!("({e})")).collect();
    let mut params: Vec<Option<String>> = Vec::new();
    let parts = match chunk {
        crate::accumulate::UnitChunkKeysRef::Ints(v) => {
            let e = &exprs[0];
            let mut singles = Vec::new();
            let mut parts = Vec::new();
            let mut i = 0;
            while i < v.len() {
                let mut j = i;
                while j + 1 < v.len() && v[j + 1] == v[j] + 1 {
                    j += 1;
                }
                if j - i >= 3 {
                    parts.push(format!("{e} BETWEEN {} AND {}", v[i], v[j]));
                } else {
                    singles.extend(v[i..=j].iter().map(|x| x.to_string()));
                }
                i = j + 1;
            }
            if !singles.is_empty() {
                parts.push(format!("{e} IN ({})", singles.join(",")));
            }
            parts // the runs are literals: no parameter, exactly as the MySQL form
        }
        crate::accumulate::UnitChunkKeysRef::Keys(keys) => bind_key_parts(
            keys.iter().map(|k| k.as_ref()),
            &exprs,
            types,
            first,
            &mut params,
        ),
        crate::accumulate::UnitChunkKeysRef::SharedKeys(keys) => bind_key_parts(
            keys.iter().map(|k| k.as_ref()),
            &exprs,
            types,
            first,
            &mut params,
        ),
    };
    (or_join(parts), params)
}

fn bind_key_parts<'a>(
    keys: impl Iterator<Item = &'a [Datum]>,
    exprs: &[String],
    types: &[&MvCol],
    first: usize,
    params: &mut Vec<Option<String>>,
) -> Vec<String> {
    // One key as `((c)) = $n` per column, and one key as the `($1,$2)` row of an `IN` list.
    let conj = |params: &mut Vec<Option<String>>, k: &[Datum]| -> Vec<String> {
        exprs
            .iter()
            .zip(k.iter())
            .enumerate()
            .map(|(i, (e, d))| match bind_key(d, types.get(i).copied()) {
                None => format!("{e} IS NULL"),
                Some(t) => {
                    params.push(Some(t));
                    format!("{e} = ${}", first + params.len() - 1)
                }
            })
            .collect()
    };
    let row = |params: &mut Vec<Option<String>>, k: &[Datum]| -> Vec<String> {
        k.iter()
            .enumerate()
            .map(|(i, d)| {
                params.push(bind_key(d, types.get(i).copied()));
                format!("${}", first + params.len() - 1)
            })
            .collect()
    };
    // A component that binds as NULL cannot sit in a row-value `IN` list (NULL equals
    // nothing there), so those keys go one by one. MySQL's partition adds the TIME and the
    // local-timestamp keys; PostgreSQL needs neither.
    let (null_safe, plain): (Vec<&[Datum]>, Vec<&[Datum]>) = keys.partition(|k| {
        k.iter()
            .enumerate()
            .any(|(i, d)| bind_key(d, types.get(i).copied()).is_none())
    });
    let mut parts: Vec<String> = Vec::new();
    if !plain.is_empty() {
        if plain.len() == 1 {
            parts.push(format!("({})", conj(params, plain[0]).join(" AND ")));
        } else {
            let items: Vec<String> = plain
                .iter()
                .map(|k| format!("({})", row(params, k).join(",")))
                .collect();
            let lhs = if exprs.len() == 1 {
                exprs[0].clone()
            } else {
                format!("({})", exprs.join(", "))
            };
            parts.push(format!("{lhs} IN ({})", items.join(",")));
        }
    }
    for k in &null_safe {
        parts.push(format!("({})", conj(params, k).join(" AND ")));
    }
    parts
}

/// The text one key component is bound as, or `None` when the target stores a NULL for it (the
/// zero date, D5): [`param_text`] of its column, or of a `text` column when the filter does not
/// name one (the type map's own fallback, D2).
fn bind_key(d: &Datum, col: Option<&MvCol>) -> Option<String> {
    let v = d.to_value();
    let rendered = match col {
        Some(c) => param_text(&v, c),
        None => {
            let text = MvCol {
                name: String::new(),
                src_name: String::new(),
                column_type: "text".into(),
                data_type: "text".into(),
                charset: None,
                collation: None,
                nullable: true,
            };
            param_text(&v, &text)
        }
    };
    rendered.map(Cow::into_owned)
}

/// `FALSE` for nothing, the one part for one, the alternatives ORed otherwise (the shape of
/// `crate::accumulate`'s own joiner, which the target module may not call).
fn or_join(parts: Vec<String>) -> String {
    match parts.len() {
        0 => "FALSE".to_string(),
        1 => parts.into_iter().next().unwrap(),
        _ => format!("({})", parts.join(" OR ")),
    }
}

/// The conjunction of a keyset term: the one part unwrapped, the parts ANDed in parentheses
/// (`filter_bind`'s `({})` shape for a key, which every caller here wants).
fn and_join(parts: Vec<String>) -> String {
    match parts.len() {
        0 => "TRUE".to_string(),
        1 => parts.into_iter().next().unwrap(),
        _ => format!("({})", parts.join(" AND ")),
    }
}

/// The resume predicate of a keyset-paginated units read ([`TargetUnitsPg`]): every row that
/// sorts **strictly after** `after` under `ORDER BY <cols> NULLS LAST`.
///
/// This is the ORDER BY's own lexicographic order written out term by term, because a tuple is
/// not comparable with a prefix of itself: one OR term per column, the earlier columns equal to
/// the cursor and this one strictly later. Equal to a NULL cursor value is `IS NULL` — the only
/// comparison a NULL takes part in — and strictly later means what `NULLS LAST` puts after the
/// cursor's value: above a real value that is greater-or-NULL (a NULL row does sort last), above
/// a NULL it is nothing at all, so that term is left out. When the cursor has walked only a
/// prefix of the columns, the tuple whose whole prefix equals the cursor's closes the walk:
/// every such row sorts after it, whatever the rest holds.
///
/// One parameter per non-NULL cursor value ([`bind_key`]'s text, which is the key the cursor
/// itself read — the server's own input form for the column, so the comparison lands on the same
/// value the walk ordered by); the equal and the greater test of a column share its placeholder,
/// numbered from 1 in statement order. The caller has checked [`crate::mv::streamable`], so
/// `after` is no longer than `cols`.
fn keyset_after(
    cols: &[String],
    after: &[Datum],
    types: &[&MvCol],
) -> (String, Vec<Option<String>>) {
    keyset_after_from(cols, after, types, 1)
}

/// As [`keyset_after`], but the first placeholder is `first`: a materialized read already has
/// the lookup filter's parameters before the resume predicate.
fn keyset_after_from(
    cols: &[String],
    after: &[Datum],
    types: &[&MvCol],
    first: usize,
) -> (String, Vec<Option<String>>) {
    let texts: Vec<Option<String>> = after
        .iter()
        .enumerate()
        .map(|(i, d)| bind_key(d, types.get(i).copied()))
        .collect();
    keyset_after_text(cols, &texts, first)
}

/// The same resume predicate over expressions whose values are already text. A materialized
/// read selects `column::text`, so its cursor is the exact text the next statement must compare;
/// decoding it back to a `Datum` first could change the value (notably for numeric text).
fn keyset_after_text(
    exprs: &[String],
    after: &[Option<String>],
    first: usize,
) -> (String, Vec<Option<String>>) {
    // The placeholder of each cursor value: values are introduced by the term that turns on
    // their column, in ascending column order, so numbering them here is numbering them in
    // statement order. A NULL value belongs to no placeholder (its tests are `IS NULL`/absent).
    let mut params: Vec<Option<String>> = Vec::new();
    let mut slot: Vec<usize> = Vec::with_capacity(after.len());
    for text in after {
        match text {
            Some(s) => {
                params.push(Some(s.clone()));
                slot.push(first + params.len() - 1);
            }
            None => slot.push(0),
        }
    }
    let mut terms: Vec<String> = Vec::new();
    let mut prefix: Vec<String> = Vec::new();
    for i in 0..after.len() {
        let Some(col) = exprs.get(i) else { break };
        let expr = format!("({col})");
        // The term that turns on this column: everything so far equal, this one strictly later.
        if after[i].is_some() {
            let mut term = prefix.clone();
            term.push(format!("({expr} > ${} OR {expr} IS NULL)", slot[i]));
            terms.push(and_join(term));
        }
        prefix.push(match after[i] {
            None => format!("{expr} IS NULL"),
            Some(_) => format!("{expr} = ${}", slot[i]),
        });
    }
    if !prefix.is_empty() && prefix.len() < exprs.len() {
        // The cursor is a strict prefix: every row equal on all of it sorts after it.
        terms.push(and_join(prefix));
    }
    (or_join(terms), params)
}

/// The statement of one chunk of [`TargetUnitsPg`]: the distinct units `schema`.`table` holds,
/// `limit` of them, ordered by the unit columns and resumed strictly after `after`. The twin of
/// [`crate::mv::target_units_sql`] for the family whose client buffers a whole result set.
///
/// The units are grouped and ordered by the **raw** columns and projected as text: a raw grouping
/// rides the table's `_lv_unit` index (a text projection would sort the whole table every chunk),
/// the walk resumes on the raw comparison too, and each projected text is decoded by
/// [`CellRead`] — the currency [`PgConn::read_old`] reads the target's rows in, so a chunk this
/// hands out is a chunk the delete path binds and answers for key for key (T2's text currency).
/// `NULLS LAST` on every column makes the order total over NULLable units,
/// the one thing a resume needs to neither repeat nor skip a unit. `after` is the last key the
/// cursor handed out, `None` before the first chunk. The caller has checked
/// [`crate::mv::streamable`], so there is at least one unit column.
fn units_chunk_sql(
    layout: &Layout,
    schema: &str,
    table: &str,
    after: Option<&[Datum]>,
    limit: usize,
) -> (String, Vec<Param>) {
    let (cols, types) = unit_cols(layout, &layout.unit_pos);
    let proj: Vec<String> = cols.iter().map(|c| format!("({c})::text")).collect();
    let order: Vec<String> = cols.iter().map(|c| format!("({c}) NULLS LAST")).collect();
    let (filter, texts) = match after {
        Some(a) if !a.is_empty() => keyset_after(&cols, a, &types),
        _ => ("TRUE".to_string(), Vec::new()),
    };
    let sql = format!(
        "SELECT {} FROM {}.{} WHERE {filter} GROUP BY {} ORDER BY {} LIMIT {limit}",
        proj.join(", "),
        quote_ident(schema),
        quote_ident(table),
        cols.join(", "),
        order.join(", "),
    );
    (sql, texts.into_iter().map(Param).collect())
}

/// The units a PostgreSQL target holds, chunked: the target's twin of [`crate::mv::UnitStream`]
/// for the family with no result set that outlives a query. tokio-postgres reads a statement's
/// whole answer into memory, so the MySQL cursor's open result set has no equivalent, and a
/// server-side `DECLARE CURSOR` would pin a session and a snapshot for the sweep's whole run to
/// buy what the sweep does not need; instead each chunk is its own bounded statement — the units
/// ordered by the unit columns and resumed after the last key handed out ([`units_chunk_sql`],
/// [`keyset_after`]) — so between chunks the cursor holds **no connection at all** and its
/// memory is one chunk of keys.
///
/// The walk is by unit *values*, not by physical position: rows a concurrent write adds or
/// removes between chunks only move units across the chunk lines, and a chunk is an idempotent
/// re-write (lv-super's ruling 5, the same rule that makes a re-started sweep safe). Started
/// once per whole refresh by the sweep's pass T, never per binlog event; its state is engine
/// memory only, so a restart re-runs the pass from the start.
pub(crate) struct TargetUnitsPg<'a> {
    conn: &'a PgConn,
    schema: String,
    table: String,
    layout: &'a Layout,
    metrics: &'a Metrics,
    /// Unit keys per chunk: the caller's `cfg.query_chunk`, clamped to what a chunk filter binds
    /// (the same bound `mv::vanished` and [`PgConn::read_old`] bind under), as in
    /// [`crate::mv::target_units`].
    limit: usize,
    /// The last key handed out; the next statement resumes after it. `None` before the first.
    after: Option<Vec<Datum>>,
    /// The table has no more units for the cursor.
    done: bool,
    /// One decoder per unit column, decided once for the whole walk ([`CellRead`]): a cell then
    /// costs its parse only.
    cells: Vec<CellRead>,
}

impl<'a> TargetUnitsPg<'a> {
    pub(crate) fn new(
        conn: &'a PgConn,
        schema: &str,
        table: &str,
        layout: &'a Layout,
        chunk: usize,
        metrics: &'a Metrics,
    ) -> Self {
        // A unit column holds a NULL only where the unit index is not the primary key (T3.2 — the
        // same reading [`PgConn::read_old`] applies to its rows).
        let primary = matches!(
            unit_index(layout, &KeyPlan::for_layout(layout, Kind::Postgres)),
            Some((true, _))
        );
        Self {
            conn,
            schema: schema.to_string(),
            table: table.to_string(),
            layout,
            metrics,
            limit: crate::mv::chunk_limit(layout.unit_pos.len(), chunk),
            after: None,
            done: false,
            cells: layout
                .unit_pos
                .iter()
                .map(|&pos| CellRead::of(&layout.cols[pos], !primary))
                .collect(),
        }
    }

    /// The next chunk of units, `None` when the table holds no more — the keys
    /// [`crate::mv::UnitStream::next_keys`] hands the MySQL leg of pass T, for the same callers.
    pub(crate) async fn next_keys(&mut self) -> Result<Option<Vec<Key>>> {
        if self.done {
            return Ok(None);
        }
        let (sql, params) = units_chunk_sql(
            self.layout,
            &self.schema,
            &self.table,
            self.after.as_deref(),
            self.limit,
        );
        let binds = refs(&params);
        let rows = self
            .conn
            .client
            .query(sql.as_str(), &binds)
            .await
            .with_context(|| format!("reading the units of {}.{}", self.schema, self.table))?;
        Metrics::add(&self.metrics.mv_queries, 1);
        // Every text is decoded by the unit column's [`CellRead`]: the currency of the target's own
        // rows. That is what makes a key this hands out the key the diff compares and the delete
        // path binds, and for the ordinary column types the key the source itself answers with
        // (`mv::vanished`), which is what keeps that read on its fast path; where the two
        // spellings cannot agree (a `jsonb` unit is the case) the read degrades to
        // `Vanished::Ambiguous` and the chunk is refreshed from the source instead — still one
        // bounded read of one chunk, never the view.
        // Cost per chunk: `rows` is at most `limit` (the statement's `LIMIT`); per row one key of
        // `unit_pos.len()` datums (the output); per cell a `&str` borrowed from the driver's row
        // and [`CellRead::value`]'s parse. No query beyond the one above.
        let mut keys: Vec<Key> = Vec::with_capacity(rows.len());
        for r in &rows {
            let mut k: Vec<Datum> = Vec::with_capacity(self.cells.len());
            for (j, (cell, &pos)) in self.cells.iter().zip(&self.layout.unit_pos).enumerate() {
                let text = r.try_get::<_, Option<&str>>(j).with_context(|| {
                    format!(
                        "decoding unit column {} ({}) of {}.{}",
                        pos, self.layout.cols[pos].name, self.schema, self.table
                    )
                })?;
                k.push(Datum::from_value(cell.value(text)));
            }
            keys.push(k.into_boxed_slice());
        }
        if keys.is_empty() {
            self.done = true;
            return Ok(None);
        }
        if keys.len() < self.limit {
            // The last chunk: the table cannot fill one, so nothing follows it. (The walk could
            // ask once more and learn this from an empty answer; it does not have to.)
            self.done = true;
        }
        self.after = keys.last().map(|k| k.to_vec());
        Ok(Some(keys))
    }
}

/// The owned PostgreSQL target page cursor. Unlike [`TargetUnitsPg`], it retains no connection;
/// B2 can pass a freshly acquired backend for each page. The raw columns are grouped and ordered,
/// and the selected cells are text, exactly as the existing target cursor reads them.
pub struct TargetUnitPagesPg {
    statement: crate::dialect::text::Statement,
    units: Vec<Expr>,
    cursor: PageCursor<Datum>,
    cells: Vec<CellRead>,
    types: Vec<MvCol>,
}

impl TargetUnitPagesPg {
    pub fn new(layout: &Layout, schema: &str, table: &str, chunk: usize) -> Result<Self> {
        if layout
            .unit_pos
            .iter()
            .any(|&p| layout.cols[p].data_type == "json")
        {
            bail!("PostgreSQL JSON units have no keyset ordering; use the bounded fallback")
        }
        let primary = matches!(
            unit_index(layout, &KeyPlan::for_layout(layout, Kind::Postgres)),
            Some((true, _))
        );
        let units: Vec<Expr> = layout
            .unit_pos
            .iter()
            .map(|&p| {
                Expr::Identifier(crate::dialect::qident(
                    crate::dialect::Family::Postgres,
                    &layout.cols[p].name,
                ))
            })
            .collect();
        let projection: Vec<Expr> = units
            .iter()
            .map(|unit| Expr::Cast {
                expr: Box::new(Expr::Nested(Box::new(unit.clone()))),
                kind: CastKind::DoubleColon,
                data_type: DataType::Text,
                format: None,
            })
            .collect();
        let cells = layout
            .unit_pos
            .iter()
            .map(|&p| CellRead::of(&layout.cols[p], !primary))
            .collect();
        let types = layout
            .unit_pos
            .iter()
            .map(|&p| layout.cols[p].clone())
            .collect();
        Ok(Self {
            statement: follow::target_units(
                crate::dialect::Family::Postgres,
                schema,
                table,
                &projection,
                &units,
                true,
            ),
            units,
            cursor: PageCursor::new(layout.unit_pos.len(), chunk),
            cells,
            types,
        })
    }

    pub fn units(&self) -> usize {
        self.cursor.seen()
    }

    pub fn is_exhausted(&self) -> bool {
        self.cursor.is_exhausted()
    }

    fn page_params(&self) -> Result<(String, Vec<Param>)> {
        pg_page(
            &self.statement,
            &self.units,
            self.cursor.after(),
            &self.types,
            self.cursor.limit(),
            None,
        )
    }

    /// Execute one page on `conn`; the cursor retains only its owned last text key.
    pub async fn next_keys(
        &mut self,
        conn: &PgConn,
        metrics: &Metrics,
    ) -> Result<Option<Vec<Key>>> {
        if self.cursor.is_exhausted() {
            return Ok(None);
        }
        let (sql, params) = self.page_params()?;
        let rows = conn
            .client
            .query(sql.as_str(), &refs(&params))
            .await
            .with_context(|| "reading a PostgreSQL unit page")?;
        Metrics::add(&metrics.mv_queries, 1);
        if rows.is_empty() {
            self.cursor.complete(Vec::new(), 0);
            return Ok(None);
        }
        let mut keys = Vec::with_capacity(rows.len());
        let mut last = Vec::with_capacity(self.units.len());
        for row in &rows {
            let mut key = Vec::with_capacity(self.units.len());
            for (j, cell) in self.cells.iter().enumerate() {
                let text = row.try_get::<_, Option<String>>(j).with_context(|| {
                    format!("decoding unit column {j} of a PostgreSQL unit page")
                })?;
                key.push(Datum::from_value(cell.value(text.as_deref())));
            }
            last = key.clone();
            keys.push(key.into_boxed_slice());
        }
        let count = keys.len();
        self.cursor.complete(last, count);
        Ok(Some(keys))
    }

    pub async fn next_chunk(
        &mut self,
        conn: &PgConn,
        metrics: &Metrics,
    ) -> Result<Option<UnitChunk>> {
        Ok(self
            .next_keys(conn, metrics)
            .await?
            .map(|keys| crate::mv::keys_chunk(&keys)))
    }
}

/// The owned PostgreSQL source page cursor. The inner units query is wrapped by the clean-AST
/// output-text reader, and each cell is decoded by the same [`Datum::from_pg_text`] codec as the
/// replication stream. No connection or server-side cursor is retained between pages.
pub struct SourceUnitPagesPg {
    statement: crate::dialect::text::Statement,
    units: Vec<Expr>,
    cursor: PageCursor<Datum>,
}

impl SourceUnitPagesPg {
    pub fn new(plan: &crate::analyze::ViewPlan, layout: &Layout, chunk: usize) -> Result<Self> {
        crate::mv::streamable(plan, layout)?;
        if plan.family != crate::dialect::Family::Postgres {
            bail!("a PostgreSQL source page requires a PostgreSQL plan")
        }
        if layout
            .unit_pos
            .iter()
            .any(|&p| layout.cols[p].data_type == "json")
        {
            bail!(
                "view `{}`: a PostgreSQL JSON unit cannot be proven equivalent to the chunk filter's JSON-value matching; use the bounded fallback",
                plan.name
            );
        }
        let (units, _) = crate::mv::unit_cols(plan, layout);
        Ok(Self {
            statement: follow::units(plan, &units, false),
            units,
            cursor: PageCursor::new(plan.unit_exprs.len(), chunk),
        })
    }

    pub fn units(&self) -> usize {
        self.cursor.seen()
    }

    pub fn is_exhausted(&self) -> bool {
        self.cursor.is_exhausted()
    }

    fn page_params(&self) -> Result<(String, String, Vec<Value>)> {
        let max_resume_params = self
            .units
            .len()
            .saturating_mul(self.units.len().saturating_add(1))
            / 2;
        if max_resume_params > crate::mv::MAX_PARAMS {
            bail!(
                "a PostgreSQL source page with {} unit columns exceeds the {} parameter bound",
                self.units.len(),
                crate::mv::MAX_PARAMS
            );
        }
        let values = self.cursor.after();
        if let Some(values) = values {
            if values.len() != self.units.len() {
                bail!(
                    "a PostgreSQL page cursor holds {} components for {} unit columns",
                    values.len(),
                    self.units.len()
                );
            }
        }
        let indices = values.map(|values| {
            values
                .iter()
                .enumerate()
                .map(|(i, value)| (!value.is_null()).then_some(i))
                .collect::<Vec<_>>()
        });
        let mut slots = vec![None; self.units.len()];
        let mut order = Vec::new();
        let (inner, outer) = follow::page_sql_parts(
            &self.statement,
            &self.units,
            indices.as_deref(),
            self.cursor.limit(),
            follow::NullOrder::Last,
            Some(self.units.len()),
            |i| {
                if slots[i].is_none() {
                    slots[i] = Some(order.len() + 1);
                    order.push(i);
                }
                let n = slots[i].expect("a page parameter slot was assigned");
                Expr::value(SqlValue::Placeholder(format!("${n}")))
            },
        )?;
        let params = match values {
            Some(values) => order.into_iter().map(|i| values[i].to_value()).collect(),
            None => Vec::new(),
        };
        Ok((
            inner,
            outer.expect("a source page has an outer statement"),
            params,
        ))
    }

    /// Execute one source page on `conn`, with the output-text wrapper rendered from the tree.
    pub async fn next_keys(
        &mut self,
        conn: &mut PgConn,
        metrics: &Metrics,
    ) -> Result<Option<Vec<Key>>> {
        if self.cursor.is_exhausted() {
            return Ok(None);
        }
        let (inner, outer, params) = self.page_params()?;
        let (client, reads) = conn.reader();
        let rows = crate::pgsrc::read::query_page(
            client,
            reads,
            &inner,
            &outer,
            self.units.len(),
            &params,
        )
        .await?;
        Metrics::add(&metrics.source_queries, 1);
        self.decode_page(rows)
    }

    fn decode_page(&mut self, rows: Vec<Vec<Value>>) -> Result<Option<Vec<Key>>> {
        if rows.is_empty() {
            self.cursor.complete(Vec::new(), 0);
            return Ok(None);
        }
        let n = self.units.len();
        let mut keys = Vec::with_capacity(rows.len());
        let mut last = Vec::with_capacity(n);
        for row in rows {
            if row.len() < n {
                bail!(
                    "a PostgreSQL source page answered {} columns for {n} unit columns",
                    row.len()
                );
            }
            let key: Key = row[..n].iter().cloned().map(Datum::from_value).collect();
            last = key.to_vec();
            keys.push(key);
        }
        let count = keys.len();
        self.cursor.complete(last, count);
        Ok(Some(keys))
    }

    pub async fn next_chunk(
        &mut self,
        conn: &mut PgConn,
        metrics: &Metrics,
    ) -> Result<Option<UnitChunk>> {
        Ok(self
            .next_keys(conn, metrics)
            .await?
            .map(|keys| crate::mv::keys_chunk(&keys)))
    }
}

/// One parameter of a PostgreSQL statement: the text form [`param_text`] renders, sent to the
/// server in its **text** format whatever type the server infers for the position — the server then
/// runs that type's own input function on the bytes, which is how a value crosses both engines as
/// text (T2, and why no `with-*` type feature is needed). `None` is a SQL NULL.
#[derive(Debug)]
pub(crate) struct Param(pub(crate) Option<String>);

impl ToSql for Param {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn Error + Sync + Send>> {
        match &self.0 {
            None => Ok(IsNull::Yes),
            Some(s) => {
                out.extend_from_slice(s.as_bytes());
                Ok(IsNull::No)
            }
        }
    }

    /// Any type: the text is the server's own input form for whatever it infers here.
    fn accepts(_ty: &Type) -> bool {
        true
    }

    fn to_sql_checked(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn Error + Sync + Send>> {
        self.to_sql(ty, out)
    }

    fn encode_format(&self, _ty: &Type) -> Format {
        Format::Text
    }
}

/// The driver's parameter slice of a statement: one [`Param`] per `$n`, in statement order.
pub(crate) fn refs(params: &[Param]) -> Vec<&(dyn ToSql + Sync)> {
    params.iter().map(|p| p as &(dyn ToSql + Sync)).collect()
}

fn pg_page(
    statement: &crate::dialect::text::Statement,
    units: &[Expr],
    after: Option<&[Datum]>,
    types: &[MvCol],
    limit: usize,
    text_units: Option<usize>,
) -> Result<(String, Vec<Param>)> {
    let max_resume_params = units.len().saturating_mul(units.len().saturating_add(1)) / 2;
    if max_resume_params > crate::mv::MAX_PARAMS {
        bail!(
            "a PostgreSQL page with {} unit columns exceeds the {} parameter bound",
            units.len(),
            crate::mv::MAX_PARAMS
        );
    }
    if units.len() != types.len() {
        bail!(
            "a PostgreSQL page has {} unit expressions for {} column types",
            units.len(),
            types.len()
        );
    }
    if let Some(values) = after {
        if values.len() != types.len() {
            bail!(
                "a PostgreSQL page cursor holds {} components for {} unit columns",
                values.len(),
                types.len()
            );
        }
    }
    let texts = after.map(|values| {
        values
            .iter()
            .enumerate()
            .map(|(i, value)| bind_key(value, types.get(i)))
            .collect::<Vec<_>>()
    });
    let indices = texts.as_ref().map(|texts| {
        texts
            .iter()
            .enumerate()
            .map(|(i, text)| text.is_some().then_some(i))
            .collect::<Vec<_>>()
    });
    let mut slots = vec![None; units.len()];
    let mut params = Vec::new();
    let sql = follow::page_sql(
        statement,
        units,
        indices.as_deref(),
        limit,
        follow::NullOrder::Last,
        text_units,
        |i| {
            if slots[i].is_none() {
                let n = params.len() + 1;
                slots[i] = Some(n);
                let text = texts
                    .as_ref()
                    .and_then(|texts| texts[i].clone())
                    .expect("a non-NULL page component has a text binding");
                params.push(Param(Some(text)));
            }
            let n = slots[i].expect("a page parameter slot was assigned");
            Expr::value(SqlValue::Placeholder(format!("${n}")))
        },
    )?;
    Ok((sql, params))
}

/// The quoted predicate expressions of `pos` and the columns behind them: a filter binds its keys
/// by the target column's type, so the two lists are always built together.
fn unit_cols<'a>(layout: &'a Layout, pos: &[usize]) -> (Vec<String>, Vec<&'a MvCol>) {
    (
        pos.iter()
            .map(|&p| quote_ident(&layout.cols[p].name))
            .collect(),
        pos.iter().map(|&p| &layout.cols[p]).collect(),
    )
}

/// The swap as one statement block (T4.6): the mirror of `src/mv.rs:1071-1098`, and one
/// `simple_query` is one round trip and one transaction (PostgreSQL's DDL is transactional, so a
/// swap that runs into `lock_timeout` aborts whole and the caller retries on its `not_before`
/// timer, as MySQL's deferred swap does — its two off-loop swaps, `src/engine/build.rs:1638`
/// (`swap_task`) and `:1888` (`build_task`)). `live` is the second of the two MySQL edge cases: a
/// table that does not exist yet is a plain rename; the first (a shadow already gone) is answered
/// by [`PgConn::swap`] before any statement.
fn swap_block(
    schema: &str,
    name: &str,
    live: bool,
    renames: &[String],
    lock_wait_s: u64,
) -> String {
    let (s, base) = (quote_ident(schema), quote_ident(name));
    let (shadow, old) = (
        quote_ident(&shadow_name(name)),
        quote_ident(&old_name(name)),
    );
    let mut stmts = vec![
        "BEGIN;".to_string(),
        // The swap's own bounded lock wait (N-01): the operator's `swap_lock_wait_s`, local to
        // this transaction so the session's general `lock_timeout` covers every other statement.
        format!("SET LOCAL lock_timeout = '{}s';", lock_wait_s.max(1)),
    ];
    if live {
        stmts.push(format!("ALTER TABLE {s}.{base} RENAME TO {old};"));
    }
    // Frees the index names the shadow's are about to take (D7) and an interrupted swap's leftovers.
    stmts.push(format!("DROP TABLE IF EXISTS {s}.{old};"));
    stmts.push(format!("ALTER TABLE {s}.{shadow} RENAME TO {base};"));
    stmts.extend(renames.iter().map(|r| format!("{r};")));
    if !live {
        stmts.push(format!("DROP TABLE IF EXISTS {s}.{old};"));
    }
    stmts.push("COMMIT;".to_string());
    stmts.join("\n")
}

/// The shadow's indexes renamed to the base table's names (D7), from the names the catalog reports
/// for the shadow. The index *set* is the layout's decision (T3.2), so a name is always the table's
/// name in front of `lv_row` / `lv_unit` / `lv_a<k>` / `lv_p<k>` — also under the 63-byte
/// `definition_hash` fallback, whose name still ends that way — and the base's own name is the
/// same [`index_name`] the build used.
fn index_renames(schema: &str, name: &str, found: &[String]) -> Vec<String> {
    found
        .iter()
        .filter_map(|n| {
            let (_, rest) = n.rsplit_once("_lv_")?;
            Some(format!(
                "ALTER INDEX {}.{} RENAME TO {}",
                quote_ident(schema),
                quote_ident(n),
                quote_ident(&index_name(name, &format!("lv_{rest}")))
            ))
        })
        .collect()
}

/// The `(quoted names, target columns)` of `names` in `layout.cols`: the columns a lookup's
/// chunk binds against, whose type decides the text a key is bound as ([`param_text`]).
fn named_cols<'a>(layout: &'a Layout, names: &[String]) -> Result<(Vec<String>, Vec<&'a MvCol>)> {
    let mut cols = Vec::with_capacity(names.len());
    let mut types = Vec::with_capacity(names.len());
    for n in names {
        let c = layout
            .cols
            .iter()
            .find(|c| &c.name == n)
            .with_context(|| format!("internal: no materialized column {n}"))?;
        cols.push(quote_ident(n));
        types.push(c);
    }
    Ok((cols, types))
}

/// The predicate of a pinned cascade child's presence column (the PostgreSQL rendering of
/// `crate::analyze::Presence::marks`, which quotes for the MySQL family because `analyze` is the
/// copyable seam): the units whose presence column counts the parent's rows, or carries its key.
fn presence_marks(p: &Presence, value: &Datum) -> String {
    let name = quote_ident(&p.name);
    match p.counts {
        Some(_) => format!("{name} > 0"),
        None => format!("{name} = {}", crate::analyze::int_sql(value)),
    }
}

/// What [`converge_indexes`] asks of the server, as a seam: which statements it sends, and how often,
/// is provable with no server (the shape of `crate::pgsrc::fence::FenceServer`). The product runs it
/// on a [`PgConn`].
pub(crate) trait IndexServer: Sync {
    /// One index statement, on its own: `CONCURRENTLY` cannot run inside a transaction, so this is
    /// the one place that must not use [`PgConn::write_tx`].
    fn index_ddl(&self, sql: &str) -> impl Future<Output = Result<()>> + Send;
    /// Whether `schema`.`table` carries an INVALID index named `name`: the leftover of a `CREATE
    /// INDEX CONCURRENTLY` on this very table that did not finish, and the only index the cleanup
    /// after one may drop. Asked after a build that failed only.
    fn invalid_index_on(
        &self,
        schema: &str,
        table: &str,
        name: &str,
    ) -> impl Future<Output = Result<bool>> + Send;
    /// Whose transaction an index statement on `schema`.`table` that met the lock bound waits for:
    /// `create` says which of the two it was. Asked after such a statement only.
    fn index_wait_holder(
        &self,
        schema: &str,
        table: &str,
        create: bool,
    ) -> impl Future<Output = Result<Option<(i32, Option<i64>)>>> + Send;
    /// The indexes the table carries, read again: what an ADD answered "a thing under this name is
    /// already here" asks for (#809), because only the table says whether the name is OUR finished
    /// build (no verdict) or somebody else's object (the declaration's verdict).
    fn current_index_set(
        &self,
        schema: &str,
        table: &str,
    ) -> impl Future<Output = Result<Vec<crate::target::decls::Actual>>> + Send;
}

impl IndexServer for PgConn {
    async fn index_ddl(&self, sql: &str) -> Result<()> {
        self.client.batch_execute(sql).await.map_err(Into::into)
    }

    async fn invalid_index_on(&self, schema: &str, table: &str, name: &str) -> Result<bool> {
        let found = self
            .client
            .query_opt(
                "SELECT 1 FROM pg_index i \
                 JOIN pg_class c ON c.oid = i.indexrelid \
                 JOIN pg_class t ON t.oid = i.indrelid \
                 JOIN pg_namespace n ON n.oid = t.relnamespace \
                 WHERE n.nspname = $1 AND t.relname = $2 AND c.relname = $3 AND NOT i.indisvalid",
                &[&schema.to_string(), &table.to_string(), &name.to_string()],
            )
            .await
            .with_context(|| format!("reading index `{name}` of {schema}.{table}"))?;
        Ok(found.is_some())
    }

    /// `(pid, seconds its transaction has been open)`. A `CREATE INDEX CONCURRENTLY` waits for the
    /// transactions that write the table and then for every older snapshot in the database, a
    /// vacuum's excepted; a `DROP` waits for whoever holds any lock on the table. The oldest snapshot
    /// is the one waited for longest, and its age in transactions is what every role may read: the
    /// start of another role's transaction is NULL without `pg_read_all_stats`.
    async fn index_wait_holder(
        &self,
        schema: &str,
        table: &str,
        create: bool,
    ) -> Result<Option<(i32, Option<i64>)>> {
        let row = self
            .client
            .query_opt(
                "SELECT a.pid, extract(epoch FROM clock_timestamp() - a.xact_start)::int8 \
                 FROM pg_stat_activity a \
                 WHERE a.datname = current_database() AND a.pid <> pg_backend_pid() \
                   AND (($3 AND a.backend_xmin IS NOT NULL AND NOT EXISTS ( \
                           SELECT 1 FROM pg_stat_progress_vacuum v WHERE v.pid = a.pid)) \
                     OR EXISTS ( \
                           SELECT 1 FROM pg_locks l \
                           JOIN pg_class c ON c.oid = l.relation \
                           JOIN pg_namespace n ON n.oid = c.relnamespace \
                           WHERE l.pid = a.pid AND l.granted AND l.database = a.datid \
                             AND n.nspname = $1 AND c.relname = $2 \
                             AND NOT ($3 AND l.mode IN ('AccessShareLock', 'RowShareLock')))) \
                 ORDER BY age(a.backend_xmin) DESC NULLS LAST, a.xact_start \
                 LIMIT 1",
                &[&schema.to_string(), &table.to_string(), &create],
            )
            .await?;
        row.map(|r| {
            Ok((
                r.try_get(0).context("reading pg_stat_activity.pid")?,
                r.try_get(1)
                    .context("reading pg_stat_activity.xact_start")?,
            ))
        })
        .transpose()
    }

    /// The same read the periodic pass makes of this table ([`PgConn::index_set`]), for the one
    /// question an ADD's duplicate answer raises (#809).
    async fn current_index_set(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Vec<crate::target::decls::Actual>> {
        PgConn::index_set(self, schema, table).await
    }
}

/// How [`converge_indexes`] sends its statements, which is the one thing the two callers of the same
/// convergence differ on (#819):
///
/// * [`IndexForm::Concurrently`] — the LIVE table, where readers are on it: `CREATE [UNIQUE] INDEX
///   CONCURRENTLY` and `DROP INDEX CONCURRENTLY`, each outside a transaction, each paying the wait
///   for every snapshot older than itself (#807) so no reader is cut off.
/// * [`IndexForm::Plain`] — the SHADOW table of a build, which nobody has read yet: the plain
///   statements. `CREATE INDEX CONCURRENTLY` would take the same wait a live table needs for a table
///   that has no readers, and a stranger's transaction that has nothing to do with the table would
///   hold the build to its `lock_timeout` (#819); the plain form takes only a `SHARE` lock on that
///   one table, which the build itself is the only session to hold. A plain build is also atomic: a
///   refused or failed one leaves no INVALID index behind, so the sweep and the pause that go with
///   one belong to the concurrent form alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IndexForm {
    /// The online statements of a table that is serving reads.
    Concurrently,
    /// The plain statements of a table nobody reads yet.
    Plain,
}

/// The drops, then the adds, each statement its own round trip. Never an `IF NOT EXISTS`, which would
/// keep an INVALID index forever: what a failed build leaves behind is dropped before the index is
/// created again.
///
/// A statement of a wanted index that meets the session's lock bound ends the pass with that error
/// under an [`crate::target::decls::IndexWait`] (#807). A build that gave up there is lost, and its
/// INVALID leftover goes at once, because every write to the table pays for it and a UNIQUE one
/// refuses writes; the engine pauses the index before it is built again. Both of those are the
/// concurrent form's: [IndexForm::Plain] meets no stranger's snapshot and leaves no leftover, so it
/// refuses nothing it must sweep and waits for no one it must name.
pub(crate) async fn converge_indexes<S: IndexServer>(
    server: &S,
    schema: &str,
    table: &str,
    drops: &[String],
    adds: &[crate::target::decls::Wanted],
    form: IndexForm,
) -> Result<Vec<crate::target::decls::Refusal>> {
    use crate::target::decls::{is_duplicate_name, is_mdl_wait, is_refusal, IndexWait, Refusal};
    let concurrent = matches!(form, IndexForm::Concurrently);
    let s = format!("{}.{}", quote_ident(schema), quote_ident(table));
    let online = if concurrent { "CONCURRENTLY " } else { "" };
    let drop_sql = |name: &str| {
        format!(
            "DROP INDEX {online}IF EXISTS {}.{}",
            quote_ident(schema),
            quote_ident(name)
        )
    };
    let holder = |create: bool| async move {
        match server.index_wait_holder(schema, table, create).await {
            Ok(Some((pid, Some(age)))) => format!("the transaction of pid {pid}, open for {age} s"),
            Ok(Some((pid, None))) => {
                format!("the transaction of pid {pid}, whose age this role may not see")
            }
            Ok(None) => "a transaction that is no longer there, or not visible here".to_string(),
            Err(e) => format!("a transaction the server could not name ({e:#})"),
        }
    };
    let mut refused = Vec::new();
    for name in drops {
        if let Err(e) = server.index_ddl(&drop_sql(name)).await {
            let e = e.context(format!("dropping index `{name}` of {s}"));
            // The first half of a wanted index's attempt. An index nobody declares any more has no
            // build to lose: its drop is retried promptly, as ever.
            let want = adds.iter().find(|w| w.name.eq_ignore_ascii_case(name));
            return Err(match (concurrent, want) {
                (true, Some(want)) if is_mdl_wait(&e) => e.context(IndexWait {
                    want: want.clone(),
                    holder: holder(false).await,
                    online_log_full: false,
                }),
                _ => e,
            });
        }
    }
    for w in adds {
        let sql = format!(
            "CREATE {}INDEX {online}{} ON {s} ({})",
            if w.unique { "UNIQUE " } else { "" },
            quote_ident(&w.name),
            w.parts,
        );
        let e = match server.index_ddl(&sql).await {
            Ok(()) => continue,
            Err(e) => e.context(format!("creating declared index `{}` of {s}", w.name)),
        };
        if concurrent && is_mdl_wait(&e) {
            let holder = holder(true).await;
            // Best effort: a drop that cannot get through either is the next attempt's first half.
            if let Ok(true) = server.invalid_index_on(schema, table, &w.name).await {
                if let Err(e) = server.index_ddl(&drop_sql(&w.name)).await {
                    tracing::debug!(index = %w.name, "the unfinished index stays for now: {e:#}");
                }
            }
            return Err(e.context(IndexWait {
                want: w.clone(),
                holder,
                online_log_full: false,
            }));
        }
        // #809 — the name is already here: read OUR table again and decide once, the same rule the
        // MySQL family's 1061 answer takes. A build this engine no longer remembers (the statement
        // of an engine killed mid-build, which `CREATE INDEX CONCURRENTLY` leaves on the server as
        // its process dies) finishes there and answers this pass's statement 42P07: the table
        // carrying it, valid, is the whole answer, and the declaration is neither failed nor owed.
        // A name held by another table's object in this schema-wide namespace is NOT in our read,
        // and falls through to the verdict below, which is also what keeps #624's valid index of
        // another table out of the drop.
        if is_duplicate_name(&e) {
            let now = server.current_index_set(schema, table).await?;
            if now.iter().any(|a| a.matches(w)) {
                tracing::info!(
                    view = %table, index = %w.name,
                    "the server already carries this index: {} is the memory of a build this \
                     engine no longer remembers (its process died before it could say so), not a \
                     verdict on the declaration",
                    format!("{e:#}")
                );
                continue;
            }
            tracing::debug!(
                view = %table, index = %w.name,
                "the name is taken and our table does not carry this index: {} is the server's \
                 verdict on this declaration",
                format!("{e:#}")
            );
        }
        if !is_refusal(&e) {
            return Err(e);
        }
        // A refused `CONCURRENTLY` build that got as far as the catalog leaves its INVALID index
        // behind: it goes now, with the declaration it belonged to (the owner's rule: recorded,
        // never retried). Only THAT index, though: a refusal raised before the build (the name
        // is taken (42P07), a column that does not exist) created nothing, and the relation the
        // name then points at is somebody else's in this schema-wide namespace: another table's
        // index, or the valid one an earlier statement of this pass just built (#624). A drop by
        // name alone took it with the refusal. A plain build needs none of this: it is one
        // transaction, so a refused one leaves no INVALID index under its name at all.
        if concurrent && server.invalid_index_on(schema, table, &w.name).await? {
            server
                .index_ddl(&drop_sql(&w.name))
                .await
                .with_context(|| format!("dropping the refused index `{}` of {s}", w.name))?;
        }
        refused.push(Refusal::of_wanted(w, &e));
    }
    Ok(refused)
}

/// Session settings of every PostgreSQL target connection: values are stored and read back in
/// the forms the writer and the reader of this module agree on (`TimeZone='UTC'` so a
/// `timestamptz` text is an exact UTC datetime, like MySQL's `+00:00` session —
/// src/mv.rs:1107; `DateStyle='ISO'` and `bytea_output='hex'` and `extra_float_digits=1` so
/// the text forms are stable even under an `ALTER ROLE ... SET`; `lock_timeout` bounds the
/// general statement's wait for a table lock, the analogue of MySQL's `lock_wait_timeout` —
/// the swap itself waits only its own `swap_lock_wait_s`, `SET LOCAL` inside its block.
/// `row_lock_wait` (#416) is the bound on one row-lock wait of a session that CARRIES TARGET
/// WRITES: PostgreSQL's `lock_timeout` is native milliseconds and covers both lock kinds, so
/// the write session's last `SET` narrows the general one to the (#416) bound — the swap stays
/// unaffected (its `SET LOCAL` runs inside its own block), and a contended write expires at the
/// bound (55P03) to be retried on the lag backoff instead of freezing the flush on the server's
/// unbounded wait. `None` (every non-write session: the fence's own connect, the lock session,
/// the source's catalog) keeps the general bound alone.
pub(crate) fn session_setup(
    lock_wait_s: u64,
    row_lock_wait: Option<std::time::Duration>,
) -> Vec<String> {
    let mut stmts = vec![
        "SET TimeZone = 'UTC'".into(),
        "SET DateStyle = 'ISO'".into(),
        "SET bytea_output = 'hex'".into(),
        "SET extra_float_digits = 1".into(),
        format!("SET lock_timeout = '{}s'", lock_wait_s.max(1)),
    ];
    if let Some(bound) = row_lock_wait {
        stmts.push(format!(
            "SET lock_timeout = '{}ms'",
            bound.as_millis().max(1)
        ));
    }
    stmts
}

/// Applies [`session_setup`] to a fresh connection — the pool's `setup` of PR T5 runs the same
/// statements. The direct connection applies them inside [`PgConn`]::connect. Unreachable in
/// this PR through the MySQL-typed dispatch of `crate::target::init_session`; the dispatch
/// arms that name PostgreSQL go through [`PgConn`] directly instead.
pub(crate) async fn init_session(_conn: &mut Conn, _lock_wait_s: u64) -> Result<()> {
    bail!("PostgreSQL session setup does not run on a MySQL connection; use PgConn::connect")
}

/// [`WriteOpts`] from `server_version_num` (no packet cap, `Upsert::OnConflict`). The engine's
/// connection setup calls the real inherent method on [`PgConn`]; this arm of the MySQL-typed
/// dispatch stays unreachable.
pub(crate) async fn write_opts(
    _conn: &mut Conn,
    _kind: crate::target::Kind,
    _batch_rows: usize,
    _batch_bytes: usize,
) -> Result<WriteOpts> {
    bail!("PostgreSQL write opts are read from PgConn, not from a MySQL connection")
}

// ---------------------------------------------------------------------------
// The write pool and the zombie fence (PR T5; the reuse of issue #786). The pool owns its
// backends: a healthy one goes back after its write and the next write takes it again, and
// `max` is a bound on the backends that EXIST, not on the writes that are in flight. The
// permits, gauges and zombie list stay `Endpoint`'s (`src/supervisor.rs`).
// ---------------------------------------------------------------------------

/// One backend the pool holds and nobody is using: what [`PgPool::conn`] hands out again before
/// it connects a new one, and what [`PgPool::disconnect`] closes.
struct Parked {
    conn: PgConn,
    /// The slot of [`PgPool::slots`] this backend occupies for as long as it exists, parked or
    /// checked out: that is what makes "`max` backends in total" true rather than hopeful.
    slot: OwnedSemaphorePermit,
    /// When it came back, on the runtime's clock. The list is oldest at the front, so the reaper
    /// closes from the front and a checkout takes from the back (the newest: the one most likely
    /// still alive), and the least-used backends are the ones that expire.
    at: tokio::time::Instant,
}

/// A [`PgConn`] checked out of a [`PgPool`] **exclusively**: while a write holds one it is the
/// only owner of that backend, which is what makes [`fence_and_wait`] on its `pid` end exactly
/// one operation — the property decision D10 bought with a new backend per write, and which
/// issue #786 keeps with a *never shared* backend instead of a new one.
///
/// It goes back through [`PgPool::recycle`] and nowhere else. Any other end — the future dropped
/// mid-statement, a `?` that returned early, a cancelled run — leaves the wrapper to `Drop`, which
/// closes the backend and corrects the pool's count: a connection whose fate the pool cannot vouch
/// for is not handed to anyone, and is not left counted as open either.
pub(crate) struct Pooled {
    /// `Some` until the write is over: [`PgPool::recycle`] takes both halves out, and the `Drop`
    /// below finds them gone. (Options rather than plain fields so `Drop` can tell the two ends
    /// apart — a type with a `Drop` impl cannot be destructured.)
    conn: Option<PgConn>,
    slot: Option<OwnedSemaphorePermit>,
    /// The pool's generation when this was checked out: a pool disconnected in between
    /// ([`PgPool::disconnect`]) does not take it back.
    generation: u64,
    /// Only to publish the gauges on the end nobody hands back: `recycle` publishes itself.
    pool: Arc<PgPool>,
}

impl std::ops::Deref for Pooled {
    type Target = PgConn;
    fn deref(&self) -> &PgConn {
        self.conn
            .as_ref()
            .expect("a checked-out backend is live until its write has ended")
    }
}

impl std::ops::DerefMut for Pooled {
    fn deref_mut(&mut self) -> &mut PgConn {
        self.conn
            .as_mut()
            .expect("a checked-out backend is live until its write has ended")
    }
}

impl Drop for Pooled {
    fn drop(&mut self) {
        // The end that never reached `recycle`: the operation was dropped before it finished (its
        // future cancelled, a `?` on the way to `fenced`). Whatever the backend was mid-way
        // through, nobody knows whether it committed, so it closes here — its own `Drop` ends the
        // driver task — and its slot goes with it. Then the pool's numbers follow, so an operation
        // that never reported cannot leave the pool claiming a backend the server no longer has.
        self.conn.take();
        self.slot.take();
        self.pool.publish();
    }
}

/// The PostgreSQL write pool (#786). A write checks a backend out with [`PgPool::conn`]; on a
/// clean end it comes back through [`PgPool::recycle`] and the next write runs on it, so a target
/// at rest costs no connect per write (the issue measured 2461 connects for 2418 writes in 100 s:
/// every one of them a TCP handshake, TLS, password auth, the version read and the session
/// settings). A backend that is NOT healthy never goes back — see [`PgPool::recycle`] — and the
/// one that meets a server which closed it while it sat idle costs a reconnect, never a failed
/// write ([`PgPool::conn`] checks the driver task's own closed flag, so that costs no round trip).
///
/// What it guarantees instead of freshness:
/// * **Exclusive**: the checked-out [`Pooled`] is the only owner while the write runs.
/// * **Bounded**: `max` slots cover the backends that exist, idle and in use together — the
///   `Endpoint`'s semaphore bounds the writes, this bounds the server processes.
/// * **Idle, not forever**: a backend idle for `idle_ttl` is closed, the MySQL pool's
///   [`INACTIVE_TTL`](crate::supervisor::INACTIVE_TTL) rule; [`PgPool::disconnect`] closes them
///   all now.
/// * **Same session**: the session settings and the version floor run once per backend, at
///   connect ([`PgConn::connect_target`]) — the analogue of the MySQL pool's `.setup(setup)` with
///   `reset_connection(false)`, which is the pool this one copies. Nothing else in the write path
///   touches session state (`session_setup`'s five `SET`s are the only ones, and the write path
///   opens no transaction, no temp table, no `PREPARE` and no COPY — see [`PgConn::session_open`]
///   for what is watched anyway).
pub(crate) struct PgPool {
    dsn: String,
    /// A pool of SOURCE sessions (#57, E3b: the supervisor's pooled chunk reads of a PostgreSQL
    /// source): each backend connects as the engine's source session does
    /// ([`crate::pgsrc::read::connect_source`] — in the DSN's schema, no target floor) instead of as
    /// a target. Everything else about the pool is the same.
    source: bool,
    lock_wait_s: u64,
    /// The #416 row-lock bound this pool's backends carry (see
    /// [`session_setup`](super::session_setup)); the write pool of a target always has one.
    row_lock_wait: Option<std::time::Duration>,
    /// `max` permits, one per backend that EXISTS. A checkout takes a parked backend's permit with
    /// it; a fresh connect claims one before it dials, so a backend that failed to connect gives
    /// its slot back by itself.
    slots: Arc<Semaphore>,
    max: usize,
    idle_ttl: std::time::Duration,
    /// Oldest first (see [`Parked::at`]): a `std` mutex, held for a push or a pop and across no
    /// await, as [`Endpoint::writing`](crate::supervisor::Endpoint) is.
    idle: Mutex<VecDeque<Parked>>,
    /// Bumped by [`PgPool::disconnect`], so a backend checked out before it is closed rather than
    /// parked into a pool that was just emptied.
    generation: AtomicU64,
    /// Whether the reaper task of [`PgPool::ensure_reaper`] is alive.
    reaper: AtomicBool,
    metrics: Arc<Metrics>,
    gauges: Arc<PoolGauges>,
}

impl PgPool {
    /// The pool of one write [`Endpoint`](crate::supervisor::Endpoint): `Endpoint::new` hands it
    /// the same `max` it gives `PoolConstraints::new(0, max)` on the MySQL side and the same
    /// [`INACTIVE_TTL`](crate::supervisor::INACTIVE_TTL) it gives `with_inactive_connection_ttl`,
    /// and publishes into the `gauges` it registered. A leg that builds a pool for itself
    /// (`mod live`, the two `pool_*` modules) passes its own numbers to this one constructor.
    pub(crate) fn new(
        dsn: String,
        lock_wait_s: u64,
        row_lock_wait: Option<std::time::Duration>,
        max: usize,
        idle_ttl: std::time::Duration,
        metrics: Arc<Metrics>,
        gauges: Arc<PoolGauges>,
    ) -> Arc<PgPool> {
        let max = max.max(1);
        Arc::new(PgPool {
            dsn,
            source: false,
            lock_wait_s,
            row_lock_wait,
            slots: Arc::new(Semaphore::new(max)),
            max,
            idle_ttl,
            idle: Mutex::new(VecDeque::new()),
            generation: AtomicU64::new(0),
            reaper: AtomicBool::new(false),
            metrics,
            gauges,
        })
    }

    /// [`PgPool::new`] for a PostgreSQL SOURCE (#57, E3b): the supervisor's pool of chunk reads,
    /// whose backends connect as source sessions (the `source` field's doc). No row-lock
    /// bound: a read session takes no row locks of its own.
    pub(crate) fn new_source(
        dsn: String,
        lock_wait_s: u64,
        max: usize,
        idle_ttl: std::time::Duration,
        metrics: Arc<Metrics>,
        gauges: Arc<PoolGauges>,
    ) -> Arc<PgPool> {
        let mut pool = Self::new(dsn, lock_wait_s, None, max, idle_ttl, metrics, gauges);
        Arc::get_mut(&mut pool)
            .expect("a pool no one else holds yet")
            .source = true;
        pool
    }

    /// One backend for a write op: a parked one when the pool has a healthy one, a fresh connect
    /// otherwise. The backend it hands over is the caller's alone ([`Pooled`]), and so is its
    /// `pid` for [`fence_and_wait`]. `Endpoint::conn` wraps this in
    /// [`CONNECT_TIMEOUT`](crate::supervisor::CONNECT_TIMEOUT), as it wraps `get_conn`. This is
    /// the TARGET's connect, so every backend this pool hands out has already passed the
    /// target's version floor, and its session settings ran there — once per backend, not per
    /// write (#786). Takes the `Arc` because the wrapper it returns keeps one: the end nobody hands
    /// back (`Pooled::drop`) still has to correct the pool's numbers.
    pub(crate) async fn conn(self: &Arc<Self>) -> Result<Pooled> {
        let generation = self.generation.load(Ordering::Relaxed);
        // Every pass of this loop takes one backend OFF the list, so it ends: either one is
        // handed over, or the list ran out and the connect below follows.
        while let Some(parked) = self.take_idle() {
            let Parked { conn, slot, .. } = parked;
            if conn.client.is_closed() {
                // The server closed this backend while it waited — a restart,
                // `idle_session_timeout`, someone's `pg_terminate_backend`. The driver task's own
                // closed flag answers that with NO round trip (no ping per checkout), and the
                // write pays a reconnect instead of a failure. If the socket dies one beat later
                // than this read, the first statement says so before anything was sent to commit
                // and the op follows the same retry policy the network edge already has
                // (`supervisor::is_overload`'s `pg_backend_lost` arm).
                Metrics::add(&self.metrics.supervisor_pg_reconnects, 1);
                // `pid` only: `conn.dsn` is the DSN this backend came from, password included, and a
                // debug line is not where that belongs. The pid names the backend in the server's own
                // logs, which is all a reader of this line needs.
                tracing::debug!(
                    pid = conn.pid,
                    "a parked PostgreSQL target backend was closed by the server: reconnecting"
                );
                drop(conn); // ends the driver task; `slot` goes with it
                self.publish();
                continue;
            }
            Metrics::add(&self.metrics.supervisor_pg_reuses, 1);
            self.publish();
            return Ok(Pooled {
                conn: Some(conn),
                slot: Some(slot),
                generation,
                pool: self.clone(),
            });
        }
        // Nothing idle. The slot is what bounds the backends, and the claim is before the dial:
        // a connect that fails returns its slot with it. In practice this never waits — every
        // writer holds an `Endpoint` permit and there are `max` of those, so at most `max - 1`
        // slots can be held by others while we are one of at most `max` writers.
        let slot = self
            .slots
            .clone()
            .acquire_owned()
            .await
            .expect("the pool's slots are never closed");
        let conn = if self.source {
            crate::pgsrc::read::connect_source(&self.dsn, self.lock_wait_s).await?
        } else {
            PgConn::connect_target(
                &self.dsn,
                self.lock_wait_s,
                self.row_lock_wait,
                crate::supervisor::CONNECT_TIMEOUT,
            )
            .await?
        };
        self.publish();
        Ok(Pooled {
            conn: Some(conn),
            slot: Some(slot),
            generation,
            pool: self.clone(),
        })
    }

    /// Hands a backend back. `clean` is the caller's verdict on the operation that owned it, and
    /// means it FINISHED: its statements returned `Ok` inside the write's timeout. Everything the
    /// contract never returns is closed here, and the default is the close:
    ///
    /// * timed out, cancelled or dropped before it finished — those never reach this call (the
    ///   [`Pooled`] is simply dropped, which closes the backend),
    /// * fenced, or ended with a connection-level error — the caller's `clean` is `false` for
    ///   every failed op, and a connection-level error is decided by type, not by message
    ///   (`supervisor::is_conn_lost`),
    /// * inside a transaction or a COPY: [`PgConn::session_open`], which the server's status byte
    ///   is what it says,
    /// * a socket that died while the write ran: `is_closed()`,
    /// * checked out before a [`PgPool::disconnect`]: its generation is the pool's old one.
    pub(crate) fn recycle(self: &Arc<Self>, mut c: Pooled, clean: bool) {
        // The two halves come OUT of the wrapper here: the `Drop` of `Pooled` then finds them gone
        // and does nothing but republish, which is what tells "handed back by an operation that
        // finished" from "abandoned on the way to it".
        let (conn, slot, generation) = (
            c.conn
                .take()
                .expect("a live backend until its write has ended"),
            c.slot
                .take()
                .expect("the slot of a checked-out backend is there until its write has ended"),
            c.generation,
        );
        let pid = conn.pid;
        // Decided here, in one place: anything the pool cannot vouch for is closed, and the
        // question is never asked of an error MESSAGE (`is_closed`, `session_open`, and the
        // caller's verdict — which for a connection-level failure came from
        // `supervisor::is_conn_lost`, a classifier by type).
        let why = if !clean {
            Some("its write did not finish")
        } else if generation != self.generation.load(Ordering::Relaxed) {
            Some("the pool was disconnected while the write ran")
        } else if conn.client.is_closed() {
            Some("its socket died while the write ran")
        } else if conn.session_open.load(Ordering::Relaxed) {
            Some("the session is inside a transaction block or a COPY")
        } else {
            None
        };
        if let Some(why) = why {
            tracing::debug!(
                pid,
                "closed a PostgreSQL target backend instead of reusing it: {why}"
            );
            drop(conn); // the driver task ends, the backend closes; `slot` goes with it
            drop(slot);
            self.publish();
            return;
        }
        // The hot end (the back): the backend most likely still alive, and the one the TTL reaper
        // will therefore reach last.
        metrics::lock(&self.idle).push_back(Parked {
            conn,
            slot,
            at: tokio::time::Instant::now(),
        });
        self.publish();
        self.ensure_reaper();
    }

    /// Closes every backend the pool holds, and makes any backend still checked out close when it
    /// comes back (its generation is the pool's old one). The MySQL pool's `disconnect` is the
    /// same question — "all of them" — and for this pool all of them are a list.
    pub(crate) fn disconnect(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        let left: VecDeque<Parked> = {
            let mut idle = metrics::lock(&self.idle);
            std::mem::take(&mut *idle)
        };
        let n = left.len();
        drop(left); // each one's `Client` drop ends its driver task and closes the backend
        self.publish();
        if n > 0 {
            tracing::debug!("closed {n} idle PostgreSQL target backend(s) with the pool");
        }
    }

    /// Takes the newest parked backend that is still inside `idle_ttl`, closing whatever it finds
    /// expired on the way. The lock is held for the pops and nothing else: no await inside it, no
    /// allocation on a checkout that finds a live backend (the backend and its slot move).
    fn take_idle(&self) -> Option<Parked> {
        let mut expired: Vec<Parked> = Vec::new();
        let hot = {
            let mut idle = metrics::lock(&self.idle);
            loop {
                match idle.pop_back() {
                    None => break None,
                    Some(p) => {
                        if p.at.elapsed() >= self.idle_ttl {
                            expired.push(p);
                            continue;
                        }
                        break Some(p);
                    }
                }
            }
        };
        // Closed outside the lock: dropping a `Client` wakes its driver task, and nothing of that
        // belongs inside the pool's list.
        let n = expired.len();
        drop(expired);
        if n > 0 {
            tracing::debug!(
                "closed {n} PostgreSQL target backend(s) idle past {ttl:?}",
                ttl = self.idle_ttl
            );
            self.publish();
        }
        hot
    }

    /// Closes the backends idle past `idle_ttl`, oldest first. How many it closed.
    fn reap_idle(&self) -> usize {
        let expired: Vec<Parked> = {
            let mut idle = metrics::lock(&self.idle);
            let mut out: Vec<Parked> = Vec::new();
            while matches!(idle.front(), Some(p) if p.at.elapsed() >= self.idle_ttl) {
                out.push(idle.pop_front().expect("just checked"));
            }
            out
        };
        let n = expired.len();
        drop(expired);
        if n > 0 {
            self.publish();
        }
        n
    }

    /// Starts the task that closes the parked backends while the target is quiet (a checkout
    /// sweeps them itself, so this is only for the pool nobody is using). One at a time, and it
    /// holds the pool weakly so it can keep nothing alive: when the last `Arc<PgPool>` goes, the
    /// backends go with it and the task leaves.
    fn ensure_reaper(self: &Arc<Self>) {
        if self.reaper.swap(true, Ordering::AcqRel) {
            return; // one is already running
        }
        let weak = Arc::downgrade(self);
        // The MySQL pool checks its idle list every 5 s (`ttl_check_interval`); a short test TTL
        // ticks with itself, so a leg does not wait a real 5 s for a 100 ms rule.
        let tick = (self.idle_ttl / 4).clamp(
            std::time::Duration::from_millis(20),
            std::time::Duration::from_secs(5),
        );
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(tick).await;
                let Some(pool) = weak.upgrade() else { break };
                pool.reap_idle();
                if !metrics::lock(&pool.idle).is_empty() {
                    continue; // still something to close later
                }
                // Nothing left. Say so, then look again: a `recycle` that saw this task alive and
                // so started no other one is caught here rather than left unwatched.
                pool.reaper.store(false, Ordering::Release);
                if metrics::lock(&pool.idle).is_empty() {
                    break;
                }
                if pool.reaper.swap(true, Ordering::AcqRel) {
                    break; // another reaper owns the list now
                }
            }
        });
    }

    /// Republishes the two gauges this pool owns. Open = the slots that are taken, which is every
    /// backend that exists (parked, checked out, or being connected — a connect in flight holds
    /// its slot, so the number never claims fewer backends than the server has); idle = the list.
    /// In use is the endpoint's own `inflight` gauge: every op in flight holds one backend, and
    /// every backend belongs to an op in flight.
    fn publish(&self) {
        Metrics::set(
            &self.gauges.connections,
            (self.max - self.slots.available_permits()) as u64,
        );
        Metrics::set(&self.gauges.idle, metrics::lock(&self.idle).len() as u64);
    }
}

/// The two statements [`fence_and_wait`] sends, as constants so `fence_statement_forms`
/// pins their shape.
const TERMINATE_SQL: &str = "SELECT pg_terminate_backend($1)";
const LISTED_SQL: &str = "SELECT 1 FROM pg_stat_activity WHERE pid = $1";

/// The zombie fence (T5.2), the shape of `mysql::kill_and_wait`: terminate on a **fresh**
/// connection (the fenced op may still sit in its own statement), then poll
/// `pg_stat_activity` until the backend is gone — same `FENCE_WAIT` bound, same
/// "still listed" error shape, so `settle_zombies` and `write_once`'s `lost && began` rule
/// work unchanged. `id` is the op's [`PgConn::pid`]: with one dedicated backend per write
/// (D10) this kills exactly the fenced op.
pub(crate) async fn fence_and_wait(
    opts: &crate::target::Opts,
    id: u32,
    metrics: &Metrics,
) -> Result<()> {
    let crate::target::Opts::Postgres(dsn) = opts else {
        unreachable!("internal: the PostgreSQL fence with a MySQL DSN")
    };
    let fut = async {
        // The connect and the terminate are repeats (R4.2), the shape of `kill_and_wait`:
        // `pg_terminate_backend` is idempotent (false, not an error, when the backend is already
        // gone), so a reset that lands on the fence's own connect or terminate is retried under
        // the one network-edge policy instead of parking the zombie until the next settle. The
        // `pg_stat_activity` deadline poll below stays a poll.
        let c = crate::supervisor::retrying(
            metrics,
            "fencing a target backend",
            crate::supervisor::Policy::STATEMENTS,
            || async {
                // The two statements take no locks, so this connection needs no session settings
                // beyond what connect applies — `kill_and_wait`'s bare `Conn::new`, the PG form.
                let c = PgConn::connect(dsn, 0, None, crate::supervisor::CONNECT_TIMEOUT).await?;
                let pid = id as i32;
                // false (not an error) when the backend is already gone.
                c.client
                    .execute(TERMINATE_SQL, &[&pid])
                    .await
                    .with_context(|| format!("terminating target backend {id}"))?;
                Ok(c)
            },
        )
        .await?;
        let pid = id as i32;
        let deadline = tokio::time::Instant::now() + crate::supervisor::FENCE_WAIT;
        loop {
            let rows = c.client.query(LISTED_SQL, &[&pid]).await?;
            if rows.is_empty() {
                return Ok(()); // dropping `c` ends the driver task, closing the connection
            }
            if tokio::time::Instant::now() >= deadline {
                bail!(
                    "connection {} still listed {:?} after pg_terminate_backend",
                    id,
                    crate::supervisor::FENCE_WAIT
                );
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    };
    let bound = crate::supervisor::FENCE_WAIT + crate::supervisor::CONNECT_TIMEOUT;
    match tokio::time::timeout(bound, fut).await {
        Ok(r) => r,
        Err(_) => Err(anyhow::Error::new(crate::supervisor::Timeout(bound))),
    }
}

// ---------------------------------------------------------------------------
// The type map and the text codec (PR T2). Pure functions: the source column's
// declared type decides the PostgreSQL type, and a value crosses in both
// directions as the text PostgreSQL prints for it, so the whole cross-engine
// path is analyzable and unit-testable without a server.
// ---------------------------------------------------------------------------

/// The PostgreSQL type of a source column: the table of issue #56, completed against the
/// families [`crate::target::mysql::KeyPart`] knows. Keyed on `data_type` + `column_type` only
/// (never on a column name): the same source type always gives the same target type, for every
/// view. The strings are exactly what `format_type()` reports, so `layout_matches` (T3) can
/// compare them with `pg_attribute` verbatim.
///
/// `tinyint(1)` is 0/1 bytes and not a boolean, unsigned integers go one step wider (D3),
/// `float`/`double` keep a float type and compare by exact bit pattern (D4), TIME is text so the
/// whole MySQL range (±838:59:59) survives (D1), every string type loses its MySQL collation and
/// becomes `text` (D2), and an unknown source type lands in `text` too (the `KeyPart::None`
/// fallback: lazyview stores what the source gives it).
pub(crate) fn pg_type(col: &MvCol) -> String {
    let dt = col.data_type.to_ascii_lowercase();
    let ct = col.column_type.to_ascii_lowercase();
    let u = is_unsigned(&ct);
    match dt.as_str() {
        // `bool`/`boolean` are `tinyint(1)` aliases, `year` is a small integer.
        "tinyint" | "bool" | "boolean" | "year" => "smallint".into(),
        "smallint" => {
            if u {
                "integer".into()
            } else {
                "smallint".into()
            }
        }
        "mediumint" | "int" | "integer" | "middleint" => {
            // `mediumint unsigned` still fits an INT32; `int unsigned` does not.
            if u && dt == "int" {
                "bigint".into()
            } else {
                "integer".into()
            }
        }
        // No PostgreSQL type holds a u64, so `bigint unsigned` becomes the exact decimal.
        "bigint" => {
            if u {
                "numeric(20,0)".into()
            } else {
                "bigint".into()
            }
        }
        "decimal" | "numeric" => numeric_type(&ct),
        "float" => "real".into(),
        "double" | "real" => "double precision".into(),
        // BIT(n) is the integer it holds (issue #56); BIT(1) is the tinyint alias of row two of
        // the map, and more than 63 bits needs the exact decimal.
        "bit" => match paren_number(&ct) {
            Some(n) if n > 63 => "numeric".into(),
            Some(1) => "smallint".into(),
            _ => "bigint".into(),
        },
        "date" => "date".into(),
        // The fraction is carried through: a `datetime(6)`/`timestamp(3)` source keeps its
        // microseconds. `timestamp` becomes timestamptz because the session is UTC (T1.4), which
        // makes its text an exact UTC datetime.
        "datetime" => match paren_number(&ct) {
            Some(n) if n > 0 => format!("timestamp({n})"),
            _ => "timestamp".into(),
        },
        "timestamp" => match paren_number(&ct) {
            Some(n) if n > 0 => format!("timestamp({n}) with time zone"),
            _ => "timestamp with time zone".into(),
        },
        "time" => "text".into(),
        "json" | "jsonb" => "jsonb".into(),
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => "bytea".into(),
        // char, varchar, the four TEXT types, enum, set - and anything lazyview does not know
        // (MariaDB's INET6, UUID, a spatial type): text, collation dropped (D2).
        _ => "text".into(),
    }
}

/// `CREATE TABLE`, one `CREATE INDEX` per index of the layout's set, and the ownership marker:
/// one batch, sent as a single simple query (T3.2). The types come from [`pg_type`]; there is no
/// `ENGINE`, no `CHARACTER SET`/`COLLATE` and no `INVISIBLE` (D6: PostgreSQL has neither invisible
/// columns nor a per-table engine); `NOT NULL` goes exactly where the MySQL DDL puts it (the unit
/// columns of a primary layout); and the index *set* is the layout's own decision, `crate::target`'s
/// planner, never recomputed here. A key part never carries a prefix: what needs one to fit InnoDB
/// does not fit here either (T3.2).
pub(crate) fn create_table_sql(
    layout: &Layout,
    schema: &str,
    table: &str,
    marker: Option<&str>,
) -> String {
    let plan = KeyPlan::for_layout(layout, Kind::Postgres);
    let unit = unit_index(layout, &plan);
    let row = row_index(layout, &plan);
    let primary = matches!(unit, Some((true, _)));
    let mut defs: Vec<String> = layout
        .cols
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let null = if (primary && layout.unit_pos.contains(&i))
                || crate::mv::union_branch_col(layout) == Some(i)
            {
                " NOT NULL"
            } else {
                " NULL"
            };
            format!("{} {}{null}", quote_ident(&c.name), pg_type(c))
        })
        .collect();
    let t = format!("{}.{}", quote_ident(schema), quote_ident(table));
    // The batch: the table, its indexes (the unique row key first), the marker. One round trip
    // (`PgConn::create_shadow` sends it whole); PostgreSQL has no collation to fail on, so unlike
    // the MySQL path there is no second attempt.
    let mut batch: Vec<String> = Vec::new();
    if let Some(RowIndex::Unique(parts)) = &row {
        batch.push(create_index(table, &t, "lv_row", parts, true));
    }
    if crate::mv::union_branch_col(layout).is_some() {
        for (name, parts) in union_unit_indexes(layout, &plan) {
            batch.push(create_index(
                table,
                &t,
                name.trim_start_matches('_'),
                &parts,
                false,
            ));
        }
    } else {
        match &unit {
            Some((true, parts)) => defs.push(format!("PRIMARY KEY ({parts})")),
            Some((false, parts)) => batch.push(create_index(table, &t, "lv_unit", parts, false)),
            None => {}
        }
        for (name, parts) in lineage_indexes(layout, &plan)
            .into_iter()
            .chain(partial_indexes(layout, &plan))
        {
            // The planner names them `_lv_a<k>` / `_lv_p<k>`; here the table's name goes in front,
            // because a PostgreSQL index name is schema-wide (D7).
            batch.push(create_index(
                table,
                &t,
                name.trim_start_matches('_'),
                &parts,
                false,
            ));
        }
    }
    let mut sql = format!("CREATE TABLE {t} (\n  {}\n);", defs.join(",\n  "));
    for statement in batch {
        sql.push('\n');
        sql.push_str(&statement);
    }
    if let Some(m) = marker {
        // `crate::target::marker` percent-encodes everything that would need escaping; doubling
        // the quote is the belt, as in the MySQL form.
        sql.push_str(&format!(
            "\nCOMMENT ON TABLE {t} IS '{}';",
            m.replace('\'', "''")
        ));
    }
    sql
}

/// One `CREATE [UNIQUE] INDEX` of the batch, named `<table>_<suffix>` with the 63-byte cap of
/// [`index_name`] (D7).
fn create_index(table: &str, table_ref: &str, suffix: &str, parts: &str, unique: bool) -> String {
    format!(
        "CREATE {}INDEX {} ON {table_ref} ({parts});",
        if unique { "UNIQUE " } else { "" },
        quote_ident(&index_name(table, suffix)),
    )
}

/// A PostgreSQL identifier: double quotes (the case of an identifier is preserved, unlike an
/// unquoted MySQL one), a doubled `"` inside. The rule is the dialect's
/// ([`crate::dialect::postgres::quote_ident`]), so target DDL and AST rendering quote alike.
pub(crate) fn quote_ident(id: &str) -> String {
    crate::dialect::postgres::quote_ident(id)
}

/// Characters of an unsized `text` / `bytea` column the planner may consider: no key is longer
/// than the budget, so counting further serves no purpose.
const PG_TEXT_CHARS: u64 = PG_KEY_BYTES / 4;

/// How a column can be part of an index *here*: the widths follow [`pg_type`], because a b-tree is
/// sized by the type the value is stored as (a `bigint unsigned` source is a `numeric(20,0)`
/// column and a `time(6)` source is `text` here). Text and bytea have no declared length, so they
/// can never be taken whole - and a PostgreSQL index carries no prefix (T3.2), so not at all;
/// `jsonb` has no b-tree operator class and a type the map does not size cannot be planned.
pub(crate) fn key_part(col: &MvCol) -> KeyPart {
    // The `must_prefix` parts are read by the MySQL family's `fit_key` too: a view that also has
    // a PostgreSQL target is planned with *these* widths for both tables (§0.5), so a prefix they
    // render must be one MySQL accepts - `col(n)` only on its string and binary types (a prefix
    // of an enum or a TIME is ERROR 1089), and never longer than the column itself (`category`
    // is a varchar(32); the old 676-character width of the unsized `text` spelled a shadow table
    // MySQL rejected, which held the whole build of such a view). `paren_number` is the source
    // column's own declared length; what it does not declare stays the unsized cap.
    let declared = || {
        paren_number(&col.column_type.to_ascii_lowercase())
            .map_or(PG_TEXT_CHARS, |n| n.min(PG_TEXT_CHARS))
    };
    match pg_type(col).as_str() {
        "smallint" => KeyPart::Fixed(2),
        "integer" | "real" => KeyPart::Fixed(4),
        "bigint" | "double precision" => KeyPart::Fixed(8),
        "date" => KeyPart::Fixed(4),
        // `timestamp`, `timestamp(3)` and the `with time zone` forms of T2's map: 8 bytes.
        s if s.starts_with("timestamp") => KeyPart::Fixed(8),
        // A numeric's digits travel in the key: 40 characters is the widest the map renders (D3).
        s if s.starts_with("numeric") => KeyPart::Str {
            len: 40,
            per_char: 4,
            must_prefix: false,
        },
        "text"
            if matches!(
                col.data_type.as_str(),
                "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext"
            ) =>
        {
            KeyPart::Str {
                len: declared(),
                per_char: 4,
                must_prefix: true,
            }
        }
        // The bytea types are MySQL's binary and blob family, where a prefix is legal too.
        "bytea" => KeyPart::Str {
            len: declared(),
            per_char: 1,
            must_prefix: true,
        },
        _ => KeyPart::None,
    }
}

/// Whether an existing table's columns are the layout's: the names exactly (PostgreSQL preserves
/// the case of a quoted identifier, which is how lazyview writes them) and the types against the
/// string [`pg_type`] gives for the source column - `format_type` spells `double precision` and
/// `numeric(10,2)` the same way (T3.3), so a mismatch is a real difference and never a spelling.
pub(crate) fn layout_matches<C: ColumnInfo>(layout: &Layout, existing: &[C]) -> bool {
    layout.cols.len() == existing.len()
        && layout.cols.iter().zip(existing).all(|(c, existing)| {
            c.name == existing.name()
                && pg_type(c).eq_ignore_ascii_case(existing.column_type().trim())
        })
}

/// One index of one table as `pg_index` reports it, before it is bucketed by table
/// ([`fold_index_rows`]).
struct IndexRow {
    table: String,
    name: String,
    unique: bool,
    invalid: bool,
    primary: bool,
    cols: Vec<String>,
}

/// Buckets one `pg_index` read of several tables by the name as the CALLER asked for it: every
/// requested name gets an entry, and an empty one means the server reported no index for it.
///
/// The match is EXACT, on purpose, and that is the whole of the difference from the MySQL family's
/// [`crate::target::decls::mysql_index_sets`], which compares case-insensitively. A MySQL server
/// reports a table under a spelling that may differ from ours (`lower_case_table_names`), so folding
/// case there is what makes the caller's own key find its rows. PostgreSQL has no such folding for
/// lazyview's tables: it writes every identifier it creates QUOTED (`quote_ident`), and a quoted
/// identifier is stored character for character, so `relname` is exactly the name the engine asked
/// for — and two views whose `AS` names differ only by case are two DIFFERENT tables there, where the
/// MySQL family would see one. `orders` and `Orders` asked for in one read is exactly where the two
/// rules part: case-folded bucketing (the first shape here matched each row against the requested
/// names and took the first hit, over a `HashMap`) handed the rows of one table to whichever of the
/// two spellings hash iteration happened to visit first and left the other an EMPTY list — which the
/// reconcile of that view reads as "my table carries no indexes", so it tried to build indexes that
/// were there all along and its drift witness saw every one of them vanish. Asking per requested name
/// with `=` is both deterministic and right for a family whose names are case-sensitive; the read's
/// own `t.relname = ANY($2)` is exact too, so nothing is lost by matching the same way.
fn fold_index_rows(
    tables: &[String],
    rows: Vec<IndexRow>,
) -> std::collections::HashMap<String, Vec<crate::target::decls::Actual>> {
    let mut out: std::collections::HashMap<String, Vec<crate::target::decls::Actual>> =
        Default::default();
    for t in tables {
        let mine: Vec<crate::target::decls::Actual> = rows
            .iter()
            .filter(|r| &r.table == t)
            .map(|r| crate::target::decls::Actual {
                name: r.name.clone(),
                unique: r.unique,
                invalid: r.invalid,
                // PostgreSQL has no FULLTEXT index type; E9 refuses the kind.
                fulltext: false,
                cols: r.cols.clone(),
                primary: r.primary,
            })
            .collect();
        out.insert(t.clone(), mine);
    }
    out
}

impl PgConn {
    /// `BASE TABLE` / `VIEW` / `MATERIALIZED VIEW` / None from `relkind` (T3.3): `pg_catalog`
    /// only, never a name pattern (H3). A partitioned table (`p`) is a base table to lazyview.
    /// Reached through `target::Conn::table_kind` (the build's ownership checks, T6).
    pub(crate) async fn table_kind(&self, schema: &str, name: &str) -> Result<Option<String>> {
        let row = self
            .client
            .query_opt(
                "SELECT c.relkind::text FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2",
                &[&schema.to_string(), &name.to_string()],
            )
            .await?;
        Ok(row
            .map(|r| {
                r.try_get::<_, String>(0)
                    .context("reading pg_class.relkind")
            })
            .transpose()?
            .and_then(|k| match k.as_str() {
                "r" | "p" => Some("BASE TABLE".to_string()),
                "v" => Some("VIEW".to_string()),
                "m" => Some("MATERIALIZED VIEW".to_string()),
                // An index, a sequence, a TOAST table: nothing lazyview manages.
                _ => None,
            }))
    }

    /// Visible and hidden columns as [`TableColumn`] values, in order: the strings [`pg_type`]
    /// renders for the source types, so [`layout_matches`] compares them verbatim (T3.3).
    /// Reached through `target::Conn::table_columns` (the engine's resume check, M-02).
    pub(crate) async fn table_columns(&self, schema: &str, name: &str) -> Result<Vec<TableColumn>> {
        let rows = self
            .client
            .query(
                "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a \
                 JOIN pg_class c ON c.oid = a.attrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped \
                 ORDER BY a.attnum",
                &[&schema.to_string(), &name.to_string()],
            )
            .await?;
        rows.iter()
            .map(|r| -> Result<TableColumn> {
                Ok(TableColumn::new(
                    r.try_get::<_, String>(0)
                        .context("reading pg_attribute.attname")?,
                    r.try_get::<_, String>(1)
                        .context("reading format_type(a.atttypid, a.atttypmod)")?,
                ))
            })
            .collect()
    }

    /// Whether `table` has the unique index its rows are upserted by, found by its column list
    /// and not by its name (robust to the renames of the swap, D7); true when the layout has no
    /// row key. Like the MySQL family's `_lv_row` it is a plain unique index, so a key holding a
    /// NULL does not conflict there either - which is why the resume guard asks for this index
    /// instead of assuming one (T3.3). Reached through `target::Conn::has_row_index` (the
    /// engine's resume check, M-02).
    pub(crate) async fn has_row_index(
        &self,
        schema: &str,
        table: &str,
        layout: &Layout,
    ) -> Result<bool> {
        let plan = KeyPlan::for_layout(layout, Kind::Postgres);
        let cols: &Vec<usize> = match row_index(layout, &plan) {
            // Rows are refreshed by deleting whole units then: there is no index to have.
            None => return Ok(true),
            Some(RowIndex::Primary) => &layout.unit_pos,
            Some(RowIndex::Unique(_)) => &layout.identity,
        };
        let names: Vec<String> = cols.iter().map(|&p| layout.cols[p].name.clone()).collect();
        let n = i16::try_from(names.len()).unwrap_or(i16::MAX);
        let found = self
            .client
            .query_opt(
                "SELECT 1 FROM pg_class t JOIN pg_namespace n ON n.oid = t.relnamespace \
                 JOIN pg_index i ON i.indrelid = t.oid \
                 WHERE n.nspname = $1 AND t.relname = $2 AND i.indisunique \
                   AND i.indnkeyatts = $3 \
                   AND (SELECT array_agg(a.attname::text ORDER BY x.ord) \
                          FROM unnest(i.indkey) WITH ORDINALITY x(attnum, ord) \
                          JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = x.attnum) \
                        = $4::text[]",
                &[&schema.to_string(), &table.to_string(), &n, &names],
            )
            .await?;
        Ok(found.is_some())
    }

    /// The whole index set of `table`, in the shape the declared set is compared with
    /// ([`crate::target::decls::Actual`]): name, key columns in key order, uniqueness, kind, and
    /// `pg_index.indisvalid` — an index left `INVALID` by a failed `CREATE INDEX CONCURRENTLY`
    /// must be visible to the reconcile, because `CREATE INDEX CONCURRENTLY IF NOT EXISTS` would
    /// see it and silently skip the rebuild (online-ddl-research.md item 3).
    pub(crate) async fn index_set(
        &self,
        schema: &str,
        table: &str,
    ) -> Result<Vec<crate::target::decls::Actual>> {
        Ok(self
            .index_sets(schema, std::slice::from_ref(&table.to_string()))
            .await?
            .remove(table)
            .unwrap_or_default())
    }

    /// The index sets of SEVERAL tables of one schema in ONE `pg_index` read — the shape the
    /// periodic reconcile of a target needs (owner, 2026-12-04: one catalog read per target per
    /// cycle, whatever number of views it holds). Keyed by the name as the CALLER spells it, so every
    /// requested name has an entry: an empty one means the server reported no index for that table
    /// (no table, or a table with none), which is what the caller can act on.
    pub(crate) async fn index_sets(
        &self,
        schema: &str,
        tables: &[String],
    ) -> Result<std::collections::HashMap<String, Vec<crate::target::decls::Actual>>> {
        if tables.is_empty() {
            return Ok(Default::default());
        }
        Ok(fold_index_rows(
            tables,
            self.index_rows(schema, tables).await?,
        ))
    }

    /// The indexes of `tables` as `pg_index` reports them, one row per index (see
    /// [`fold_index_rows`] for how they are bucketed; kept apart so the bucketing is testable with
    /// no server).
    async fn index_rows(&self, schema: &str, tables: &[String]) -> Result<Vec<IndexRow>> {
        let rows = self
            .client
            .query(
                "SELECT t.relname::text, c.relname::text, i.indisunique, i.indisvalid, am.amname::text, \
                        (SELECT array_agg(a.attname::text ORDER BY x.ord) \
                           FROM unnest(i.indkey) WITH ORDINALITY x(attnum, ord) \
                           JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = x.attnum), \
                        i.indisprimary \
                 FROM pg_index i \
                 JOIN pg_class c ON c.oid = i.indexrelid \
                 JOIN pg_class t ON t.oid = i.indrelid \
                 JOIN pg_namespace n ON n.oid = t.relnamespace \
                 JOIN pg_am am ON am.oid = c.relam \
                 WHERE n.nspname = $1 AND t.relname = ANY($2) \
                 ORDER BY t.relname, c.relname",
                &[&schema.to_string(), &tables.to_vec()],
            )
            .await
            .with_context(|| format!("reading the indexes of {schema}"))?;
        rows.into_iter()
            .map(|r| {
                Ok(IndexRow {
                    table: r.try_get(0).context("reading pg_class.relname (table)")?,
                    name: r.try_get(1).context("reading pg_class.relname (index)")?,
                    unique: r.try_get(2).context("reading pg_index.indisunique")?,
                    invalid: !r
                        .try_get::<_, bool>(3)
                        .context("reading pg_index.indisvalid")?,
                    primary: r.try_get(6).context("reading pg_index.indisprimary")?,
                    cols: r
                        .try_get::<_, Option<Vec<String>>>(5)
                        .context("reading pg_attribute.attname")?
                        .unwrap_or_default(),
                })
            })
            .collect::<Result<Vec<_>>>()
    }

    /// The **hand-made** indexes (kind 3) of one of our tables, for the rebuild that carries them
    /// onto the shadow (see [`crate::target::decls::HandMade`]). Same rule as the MySQL family's
    /// [`crate::target::decls::mysql_hand_made`]: everything the table carries that is neither an
    /// engine key nor one lazyview owns by name (`owned`, [`crate::target::decls::owned_names`]) is
    /// the operator's.
    ///
    /// An index lazyview cannot render back as itself comes with `why` set — a non-`btree` access
    /// method (GIN, GiST, HASH, SPATIAL), a partial index (`indpred`), an index over an expression
    /// (`indkey` carries a 0), one invalidated by a failed `CREATE INDEX CONCURRENTLY`, or a column
    /// the new layout does not have.
    pub(crate) async fn hand_made(
        &self,
        schema: &str,
        table: &str,
        owned: &[String],
        cols: &[String],
    ) -> Result<Vec<crate::target::decls::HandMade>> {
        let stats = self
            .client
            .query(
                "SELECT c.relname::text, i.indisunique, i.indisvalid, am.amname::text, \
                        i.indpred IS NOT NULL, i.indisprimary, i.indkey::text, \
                        (SELECT array_agg(a.attname::text ORDER BY x.ord) \
                           FROM unnest(i.indkey) WITH ORDINALITY x(attnum, ord) \
                           JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = x.attnum) \
                 FROM pg_index i \
                 JOIN pg_class c ON c.oid = i.indexrelid \
                 JOIN pg_class t ON t.oid = i.indrelid \
                 JOIN pg_namespace n ON n.oid = t.relnamespace \
                 JOIN pg_am am ON am.oid = c.relam \
                 WHERE n.nspname = $1 AND t.relname = $2 \
                 ORDER BY c.relname",
                &[&schema.to_string(), &table.to_string()],
            )
            .await
            .with_context(|| format!("reading the indexes of {schema}.{table}"))?;
        let mut rows: Vec<crate::target::decls::CarryRow> = Vec::new();
        for r in stats {
            let name: String = r.try_get(0).context("reading pg_class.relname")?;
            if crate::target::decls::is_engine_key(table, &name)
                || owned.iter().any(|b| b.eq_ignore_ascii_case(&name))
            {
                continue;
            }
            let valid: bool = r.try_get(2).context("reading pg_index.indisvalid")?;
            let am: String = r.try_get(3).context("reading pg_am.amname")?;
            let partial: bool = r.try_get(4).context("reading pg_index.indpred")?;
            let primary: bool = r.try_get(5).context("reading pg_index.indisprimary")?;
            let key: String = r
                .try_get::<_, Option<String>>(6)
                .context("reading pg_index.indkey")?
                .unwrap_or_default();
            let cols_of: Vec<String> = r
                .try_get::<_, Option<Vec<String>>>(7)
                .context("reading pg_attribute.attname")?
                .unwrap_or_default();
            let unique: bool = r.try_get(1).context("reading pg_index.indisunique")?;
            if primary {
                // A key the catalog calls primary is the table's own key whatever name it carries
                // (after a swap it may hold the renamed engine name): never carried, never an error.
                continue;
            }
            // `indkey` carries a `0` for every part that is an expression rather than a column.
            let expr = key.split_whitespace().any(|p| p == "0");
            let why = if !valid {
                Some("it is INVALID, the aftermath of a failed build".to_string())
            } else if partial {
                Some("a partial index (`WHERE …`), which lazyview does not render".to_string())
            } else if expr {
                Some("an index over an expression, not a column".to_string())
            } else {
                // A non-`btree` access method is answered by `fold_hand_made`, from `kind`.
                None
            };
            rows.push(crate::target::decls::CarryRow {
                name,
                cols: cols_of,
                parts: Vec::new(),
                expr,
                unique,
                btree: am == "btree",
                fulltext: false,
                kind: am,
                why,
            });
        }
        Ok(crate::target::decls::fold_hand_made(rows, cols))
    }

    /// Converges the index set of one of our tables to the declared set (#278): [`converge_indexes`]
    /// on this session, in the form the caller's table asks for ([`IndexForm`]).
    pub(crate) async fn converge_declarations(
        &self,
        schema: &str,
        table: &str,
        drops: &[String],
        adds: &[crate::target::decls::Wanted],
        form: IndexForm,
    ) -> Result<Vec<crate::target::decls::Refusal>> {
        converge_indexes(self, schema, table, drops, adds, form).await
    }

    /// The ownership marker (see [`crate::target::marker`]) of an existing table, if its
    /// description is one: [`create_table_sql`] stores it with `COMMENT ON TABLE` (T3.3).
    /// Reached through `target::Conn::table_marker` (T6).
    pub(crate) async fn table_marker(&self, schema: &str, name: &str) -> Result<Option<String>> {
        let row = self
            .client
            .query_opt(
                "SELECT obj_description(c.oid) FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2",
                &[&schema.to_string(), &name.to_string()],
            )
            .await?;
        // No table, and a table without a description, are both None here - and both mean
        // "not ours".
        let comment = match row {
            Some(r) => r
                .try_get::<_, Option<String>>(0)
                .context("reading obj_description")?,
            None => None,
        };
        Ok(comment.filter(|c| c.starts_with(MARKER_PREFIX)))
    }

    /// The same-session ownership check used by shadow creation and the transactional swap.
    async fn ensure_owned(&self, schema: &str, name: &str, marker: &str) -> Result<()> {
        if self.table_kind(schema, name).await?.is_some()
            && self.table_marker(schema, name).await?.as_deref() != Some(marker)
        {
            return Err(crate::target::foreign_table_error(schema, name));
        }
        Ok(())
    }

    /// Marks a pre-marker table after the engine's metadata and layout checks identify it as its
    /// own. PostgreSQL stores the same marker text as a table description.
    pub(crate) async fn mark_table(&self, schema: &str, name: &str, marker: &str) -> Result<()> {
        self.client
            .batch_execute(&format!(
                "COMMENT ON TABLE {}.{} IS '{}'",
                quote_ident(schema),
                quote_ident(name),
                marker.replace('\'', "''")
            ))
            .await?;
        Ok(())
    }

    /// The tables of `schema` whose comment starts with `prefix`: the ones lazyview marked as its
    /// own ([`table_marker`](Self::table_marker) reads one of them).
    pub(crate) async fn marked_tables(&self, schema: &str, prefix: &str) -> Result<Vec<String>> {
        let rows = self
            .client
            .query(
                "SELECT c.relname::text FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') \
                 AND pg_catalog.obj_description(c.oid, 'pg_class') LIKE $2",
                &[&schema.to_string(), &format!("{prefix}%")],
            )
            .await
            .with_context(|| format!("listing the marked tables of `{schema}`"))?;
        rows.iter()
            .map(|r| r.try_get::<_, String>(0).context("pg_class.relname"))
            .collect()
    }

    /// Drops and creates the shadow table of `name`, with the ownership marker as its comment,
    /// and returns its name (T3.4): the whole batch of [`create_table_sql`] - table, indexes,
    /// marker - as one simple query. There is no second attempt with the target's collations:
    /// PostgreSQL has no unknown-collation failure, so that branch stays in `target/mysql.rs`.
    /// Reached through `target::create_shadow_marked` (the build, T6).
    pub(crate) async fn create_shadow(
        &self,
        schema: &str,
        name: &str,
        layout: &Layout,
        marker: &str,
    ) -> Result<String> {
        let shadow = shadow_name(name);
        self.ensure_owned(schema, &shadow, marker).await?;
        let t = format!("{}.{}", quote_ident(schema), quote_ident(&shadow));
        self.client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {t};{}",
                create_table_sql(layout, schema, &shadow, Some(marker))
            ))
            .await?;
        Ok(shadow)
    }

    /// The multi-row `INSERT`s / upserts of `rows` into `table` (T4.1): the same `batches` helper,
    /// the same `MAX_PARAMS` cap and the same metrics as `crate::mv::insert_rows`, one statement
    /// per batch, every value rendered by [`param_text`] for its target column (T2). Reached
    /// through `crate::mv::fill` (the build's plain INSERTs, T6) and PR T5's write pool (upserts).
    #[allow(clippy::too_many_arguments)] // insert_rows: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
    pub(crate) async fn insert_rows(
        &self,
        schema: &str,
        table: &str,
        layout: &Layout,
        rows: &[Vec<Value>],
        w: &WriteOpts,
        upsert: bool,
        metrics: &Metrics,
        gate: crate::mv::Gate<'_>,
    ) -> Result<()> {
        insert_rows_on(
            &self.client,
            schema,
            table,
            layout,
            rows,
            w,
            upsert,
            metrics,
            gate,
        )
        .await
    }

    /// The current rows of the units in `chunk` (all rows when `None`), for a diff (T4.4). Every
    /// column is fetched as `col::text`, the form [`CellRead`] decodes, so the read needs no
    /// `with-*` type feature either. Not `layout.read_list()` / `normalize`: those are the MySQL
    /// family's SQL (`UNIX_TIMESTAMP`, `src/mv.rs:269-282`). Called by `supervisor::write_once`
    /// on the op's [`PgConn`] from the write pool (T5.1).
    /// Cost per call: one query; SQL/filter construction is O(layout.cols) plus O(chunk keys ×
    /// unit columns) for `Some(chunk)`, and one [`CellRead`] per column (O(layout.cols × unit
    /// columns) for the NOT NULL reading, once per call). Let `R_old` be the rows selected by that
    /// filter. The driver rows and rows-plus-output vectors allocate O(R_old × layout.cols)
    /// values; a cell's text is borrowed from its driver row and its `Value` allocates only its
    /// own bytes ([`CellRead`]'s cost line); decoding is O(R_old × layout.cols) parses.
    /// `Some(chunk)` bounds the filter keys and their parameters by the chunk and `MAX_PARAMS`;
    /// `None` uses `WHERE TRUE` for the separate whole-view fallback, where `R_old` is that
    /// fallback's source row count and no chunk bound is claimed. The write retry therefore repeats only this operation's `R_old + R_new` input, not
    /// another chunk or the event stream.
    pub(crate) async fn read_old(
        &self,
        schema: &str,
        table: &str,
        layout: &Layout,
        chunk: Option<&UnitChunk>,
        metrics: &Metrics,
    ) -> Result<Vec<Vec<Value>>> {
        let list = layout
            .cols
            .iter()
            .map(|c| format!("{}::text", quote_ident(&c.name)))
            .collect::<Vec<_>>()
            .join(", ");
        let (filter, bound) = match chunk {
            Some(c) => {
                let (cols, types) = unit_cols(layout, &layout.unit_pos);
                filter_bind(c, &cols, &layout.unit_kinds(), &types, 1)
            }
            None => ("TRUE".to_string(), Vec::new()),
        };
        let sql = format!(
            "SELECT {list} FROM {}.{} WHERE {filter}",
            quote_ident(schema),
            quote_ident(table)
        );
        let params: Vec<Param> = bound.into_iter().map(Param).collect();
        let binds = refs(&params);
        let rows = self.client.query(sql.as_str(), &binds).await?;
        Metrics::add(&metrics.mv_queries, 1);
        // A column is NOT NULL exactly where the build put one (T3.2), which is what tells a NULL
        // that can only be the zero date from one that is a real NULL (D5). Decided once per
        // column of this read ([`CellRead`]), so a cell costs its parse only.
        let primary = matches!(
            unit_index(layout, &KeyPlan::for_layout(layout, Kind::Postgres)),
            Some((true, _))
        );
        let cells: Vec<CellRead> = layout
            .cols
            .iter()
            .enumerate()
            .map(|(i, c)| CellRead::of(c, !(primary && layout.unit_pos.contains(&i))))
            .collect();
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            let mut values = Vec::with_capacity(cells.len());
            for (i, (c, cell)) in layout.cols.iter().zip(&cells).enumerate() {
                let text = r.try_get::<_, Option<&str>>(i).with_context(|| {
                    format!("reading column `{}` of `{schema}.{table}`", c.name)
                })?;
                values.push(cell.value(text));
            }
            out.push(values);
        }
        Ok(out)
    }

    /// Brings `table` in line with a diff in autocommit statements, no transaction (owner
    /// 2026-11-26, #331: a transaction holds every row lock until COMMIT, so parallel chunks with
    /// overlapping keys deadlock). By row key, per group of the diff (one unless a declared UNIQUE
    /// orders the writes, #650 `crate::mv::order`): the old rows of the keys the chunk replaces in
    /// place, then the upsert of inserted and changed rows, then the moves of re-keyed rows, then
    /// the DELETE of the keys that vanished, keys sorted so no two statements lock in opposite
    /// orders. By unit (no row key):
    /// the surplus new copies, then the surplus old copies deleted by their exact values (see
    /// [`crate::mv::row_deletes`]) — a reader may briefly see the old and the new row of a unit
    /// together, accepted. Both shapes keep the #399 invariant: no statement that commits on its
    /// own may leave a unit absent from the view, because the replay from the saved position
    /// resolves the chunk's units through the materialized rows and the source. The caller saves
    /// the resume position only after this returns, and a replay is idempotent (upsert, delete by
    /// key, delete by row value). Same statements as the transaction ran, minus BEGIN/COMMIT.
    /// No `@lv_tz` session dance (§0.10): the session is UTC from connect (T1.4). `began` is set
    /// where `write_diff` sets it. Called by `supervisor::write_once` on the op's own [`PgConn`]
    /// from the write pool (T5.1).
    /// Cost per call: no query for an empty diff; otherwise each diff group is visited once and
    /// its helpers issue only batches of that group. Inserts and deletes use `rows_per_insert`,
    /// `MAX_PARAMS` and the row/byte batch limits; each move and each deferred write is one diff
    /// item. `Parked` holds at most one deferred item per refused diff write. For `P` such items,
    /// `flush_parked` has at most `P` passes and at most `P(P+1)/2` attempts: a pass with no write
    /// returns its error, and every other pass removes at least one item. The allocations are the
    /// layout/SQL strings, the current batch's parameters, and diff-sized sorting/deferred storage:
    /// O(layout.cols + R_new + D) values, where `D` is the resulting diff size. No helper reads
    /// another chunk or collects the target view.
    #[allow(clippy::too_many_arguments)] // write_tx: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
    pub(crate) async fn write_tx(
        &mut self,
        schema: &str,
        table: &str,
        layout: &Layout,
        d: &Diff,
        w: &WriteOpts,
        metrics: &Metrics,
        began: &AtomicBool,
        gate: crate::mv::Gate<'_>,
    ) -> Result<Applied> {
        let out = Applied {
            units_changed: d.changed.len() as u64,
            deleted: d.deleted_rows,
            inserted: d.rows_written(),
            updated: d.updated_rows,
            unchanged: d.unchanged_rows,
        };
        began.store(true, Ordering::SeqCst);
        let c = &self.client;
        // #661 (see `crate::mv::defer`): the writes this chunk was refused for a value another of
        // its rows holds, which run again after the chunk's other statements.
        let mut park = crate::mv::defer::Parked::new(layout, d, Kind::Postgres, metrics);
        if d.by_unit {
            // A keyless unit is written as a multiset and is never absent in between (the #399
            // invariant, owner ruling 2026-11-26, the same order as `crate::mv::write_tx_mysql`):
            // the surplus new copies go in first, then the surplus old copies are deleted by
            // their exact values (see [`crate::mv::row_deletes`]: one statement per unit, and one
            // per value the new state keeps copies of). Deleting the unit first (the shape until
            // #399) lost every unit that only a lineage lookup could reach once the lineage row
            // itself was gone; a reader may briefly see the old and the new row together. With a
            // declared UNIQUE (#650, see `crate::mv::order`) a changed row that keeps a unique
            // value is moved in place between the two, and a value one unit gives up is taken in
            // a later group; without one there is one group and no moves.
            for g in d.groups() {
                write_rows(c, schema, table, layout, d, &g, w, metrics, &mut park, gate)
                    .await
                    .map_err(|e| d.explain(e))?;
            }
            Metrics::add(&metrics.mv_rows_deleted, d.deleted_rows);
        } else {
            // One group after the other (a table without a declared UNIQUE has one group and no
            // moves; #650, see `crate::mv::order`), each in the order of `crate::mv::write_tx_mysql`.
            for g in d.groups() {
                write_group(c, schema, table, layout, &g, w, metrics, &mut park, gate)
                    .await
                    .map_err(|e| d.explain(e))?;
            }
            Metrics::add(&metrics.mv_rows_deleted, d.deleted_rows);
        }
        // #661: the writes the target refused for a value another row of this chunk holds, run
        // again now that every statement that could free such a value has run. What it still
        // refuses is its own answer, with the cycle the plan named attached to it (#650).
        if !park.empty() {
            let key = (!d.by_unit)
                .then(|| layout.row_key_for(Kind::Postgres))
                .flatten();
            flush_parked(c, schema, table, layout, key, w, metrics, &mut park, gate)
                .await
                .map_err(|e| d.explain(e))?;
        }
        Metrics::add(&metrics.units_changed, out.units_changed);
        Ok(out)
    }

    /// The transactional swap (T4.6): the shadow becomes `name` and its indexes take the base
    /// table's names, in one `simple_query`. Both edge cases of the MySQL swap are here: a shadow
    /// that is already gone is `Ok(())` (an interrupted build, nothing to do), and a live table
    /// that does not exist yet is a plain rename. `lock_wait_s` is the swap's own bounded lock
    /// wait (`Config::swap_lock_wait_s`, N-01), applied with `SET LOCAL` inside the block.
    pub(crate) async fn swap(
        &self,
        schema: &str,
        name: &str,
        marker: &str,
        lock_wait_s: u64,
    ) -> Result<()> {
        let shadow = shadow_name(name);
        if self.table_kind(schema, &shadow).await?.is_none() {
            self.ensure_owned(schema, name, marker).await?;
            return Ok(());
        }
        self.ensure_owned(schema, &shadow, marker).await?;
        let live = self.table_kind(schema, name).await?.is_some();
        self.ensure_owned(schema, name, marker).await?;
        self.ensure_owned(schema, &old_name(name), marker).await?;
        // The shadow's own indexes, read from the catalog (`pg_catalog` only, H3): what the build
        // actually created, not what a second copy of the layout's decision would name.
        let found: Vec<String> = self
            .client
            .query(
                "SELECT c.relname FROM pg_index i \
                 JOIN pg_class c ON c.oid = i.indexrelid \
                 JOIN pg_class t ON t.oid = i.indrelid \
                 JOIN pg_namespace n ON n.oid = t.relnamespace \
                 WHERE n.nspname = $1 AND t.relname = $2 ORDER BY c.relname",
                &[&schema.to_string(), &shadow.to_string()],
            )
            .await?
            .iter()
            .map(|r| {
                r.try_get::<_, String>(0)
                    .context("reading pg_class.relname for an index")
            })
            .collect::<Result<Vec<_>>>()?;
        let renames = index_renames(schema, name, &found);
        // The transaction drops the old name as well as renaming both sides. Repeat all three
        // checks on this session immediately before it; a failed catalog read is never a drop
        // permission.
        self.ensure_owned(schema, &shadow, marker).await?;
        self.ensure_owned(schema, name, marker).await?;
        self.ensure_owned(schema, &old_name(name), marker).await?;
        self.tx_block(&swap_block(schema, name, live, &renames, lock_wait_s))
            .await
    }

    /// `DROP TABLE IF EXISTS` (the analogue of `crate::target::mysql::drop_table`). Reached
    /// through `target::Conn::drop_table` (a shadow left by an interrupted build, the table of a
    /// retargeted view, M-02).
    pub(crate) async fn drop_table(&self, schema: &str, name: &str, marker: &str) -> Result<()> {
        self.ensure_owned(schema, name, marker).await?;
        self.client
            .execute(
                &format!(
                    "DROP TABLE IF EXISTS {}.{}",
                    quote_ident(schema),
                    quote_ident(name)
                ),
                &[],
            )
            .await?;
        Ok(())
    }

    /// The lookup paths' read of the materialized table (the PostgreSQL arm of
    /// [`crate::target::Conn::read_materialized`], T6): the DISTINCT unit columns of the rows a
    /// chunk of keys, or a pinned cascade child's presence column, selects. Every column comes
    /// back as `col::text` and [`CellRead`] decodes it, as in [`PgConn::read_old`], so the read
    /// needs no `with-*` type feature and the values are the ones `crate::mv` compares.
    ///
    /// The read is keyset-paginated over those exact text expressions. Each statement has
    /// `ORDER BY <text expressions> NULLS LAST LIMIT per`; the next statement resumes strictly
    /// after the last text cursor, with the lookup filter's parameters first. Thus neither a Keys
    /// nor an uncapped Presence filter can collect the whole DISTINCT result. Cost per batch: one
    /// SELECT, at most `per` driver rows and at most `per` units, one raw cursor row, and the SQL,
    /// binds and batch allocations for that batch; a final empty probe may answer the last full
    /// batch. `per` is the existing `query_chunk` bound clamped to the keyset parameter budget.
    #[allow(clippy::too_many_arguments)] // read_materialized: the batch, metrics and sink are its explicit inputs.
    pub(crate) async fn read_materialized(
        &self,
        schema: &str,
        table: &str,
        layout: &Layout,
        filter: MvFilter<'_>,
        batch: usize,
        metrics: &Metrics,
        sink: &mut crate::target::MaterializedSink<'_>,
    ) -> Result<usize> {
        if layout.unit_pos.is_empty() {
            bail!("a materialized lookup needs at least one unit column");
        }
        let (cols, _) = unit_cols(layout, &layout.unit_pos);
        let list: Vec<String> = cols.iter().map(|c| format!("{c}::text")).collect();
        let projection = list.join(", ");
        let order = list
            .iter()
            .map(|c| format!("({c}) NULLS LAST"))
            .collect::<Vec<_>>()
            .join(", ");
        let (f, bound) = match filter {
            MvFilter::Keys { chunk, cols: names } => {
                let (fc, ft) = named_cols(layout, names)?;
                filter_bind(chunk, &fc, &[], &ft, 1)
            }
            MvFilter::Presence { p, value } => (presence_marks(p, value), Vec::new()),
        };
        let per = crate::mv::chunk_limit(layout.unit_pos.len(), batch).max(1);
        // A unit column is NOT NULL exactly where the build put one (T3.2): what tells a NULL
        // that can only be the zero date from a real one (D5), as in `read_old`. One decoder per
        // unit column for the whole read ([`CellRead`]).
        let primary = matches!(
            unit_index(layout, &KeyPlan::for_layout(layout, Kind::Postgres)),
            Some((true, _))
        );
        let cells: Vec<CellRead> = layout
            .unit_pos
            .iter()
            .map(|&p| CellRead::of(&layout.cols[p], !primary))
            .collect();
        let mut after: Option<Vec<Option<String>>> = None;
        let mut total = 0usize;
        loop {
            let (resume, resume_bound) = match after.as_deref() {
                Some(cursor) if !cursor.is_empty() => {
                    keyset_after_text(&list, cursor, bound.len() + 1)
                }
                _ => (String::new(), Vec::new()),
            };
            let where_clause = if resume.is_empty() {
                f.clone()
            } else {
                format!("({f}) AND {resume}")
            };
            let sql = format!(
                "SELECT DISTINCT {projection} FROM {}.{} WHERE {where_clause} \
                 ORDER BY {order} LIMIT {per}",
                quote_ident(schema),
                quote_ident(table)
            );
            let params: Vec<Param> = bound
                .iter()
                .cloned()
                .map(Param)
                .chain(resume_bound.into_iter().map(Param))
                .collect();
            let binds = refs(&params);
            let rows = self.client.query(sql.as_str(), &binds).await?;
            Metrics::add(&metrics.mv_queries, 1);
            if rows.is_empty() {
                return Ok(total);
            }
            let mut out = UnitSet::default();
            // Per row: one `Vec<Value>` of `unit_pos.len()` (the unit the set keeps); per cell a
            // `&str` borrowed from the driver's row and [`CellRead::value`]'s parse. Decoding is
            // `read_old`'s; the cursor never goes through a lossy Datum round trip.
            for r in &rows {
                let mut values = Vec::with_capacity(cells.len());
                for (i, (cell, &p)) in cells.iter().zip(&layout.unit_pos).enumerate() {
                    let text = r.try_get::<_, Option<&str>>(i).with_context(|| {
                        format!(
                            "reading column `{}` of `{schema}.{table}`",
                            layout.cols[p].name
                        )
                    })?;
                    values.push(cell.value(text));
                }
                crate::target::insert_materialized_row(&mut out, values);
            }
            total += rows.len();
            sink(out)?;
            if rows.len() < per {
                return Ok(total);
            }
            // The next keyset predicate resumes after the last row's raw text: owned once per
            // batch, never per row.
            let last = &rows[rows.len() - 1];
            after = Some(
                (0..layout.unit_pos.len())
                    .map(|i| last.try_get::<_, Option<String>>(i))
                    .collect::<std::result::Result<_, _>>()
                    .with_context(|| format!("reading the cursor row of `{schema}.{table}`"))?,
            );
        }
    }
}

/// One write statement with [`Param`]eters, the PostgreSQL twin of `crate::mv`'s `exec_write`:
/// every statement of [`PgConn::write_tx`] and of the fill's [`PgConn::insert_rows`] goes through it.
/// The leadership gate is asked between the prepare and the execute (#580, see [`crate::mv::Gate`]):
/// `execute` on a text prepares it first, a round trip of its own, and a freeze in it would send the
/// execute out on the wake unasked. The two steps are the ones `execute` took on a text. Cost: the
/// gate's `watch` borrow and clock read per statement, no round trip and nothing per row.
async fn exec<C: GenericClient>(
    c: &C,
    sql: &str,
    bound: Vec<Option<String>>,
    gate: crate::mv::Gate<'_>,
) -> Result<()> {
    let params: Vec<Param> = bound.into_iter().map(Param).collect();
    let binds = refs(&params);
    let stmt = c.prepare(sql).await?;
    gate.check()?;
    c.execute(&stmt, &binds).await?;
    Ok(())
}

/// The statements of one keyless group of [`PgConn::write_tx`] (see `crate::mv::Group`), in the
/// order of `crate::mv::write_tx_mysql`: the surplus new copies, the moves, the surplus old copies.
#[allow(clippy::too_many_arguments)]
async fn write_rows<C: GenericClient>(
    c: &C,
    schema: &str,
    table: &str,
    layout: &Layout,
    d: &crate::mv::Diff,
    g: &crate::mv::Group<'_>,
    w: &WriteOpts,
    metrics: &Metrics,
    park: &mut crate::mv::defer::Parked<'_>,
    gate: crate::mv::Gate<'_>,
) -> Result<()> {
    insert_rows_each_on(
        c,
        schema,
        table,
        layout,
        g.inserts,
        w,
        false,
        metrics,
        Some(park),
        gate,
    )
    .await?;
    move_rows_exact_on(c, schema, table, layout, g.moves, metrics, park, gate).await?;
    if !g.delete_rows.is_empty() {
        let plan = crate::mv::row_deletes(layout, w, g.delete_rows);
        // The cost line per chunk: the row-value deletes are the price of the order.
        tracing::debug!(
            table,
            units = d.changed.len(),
            values = g.delete_rows.len(),
            statements = plan.len(),
            rows = d.deleted_rows,
            "keyless chunk: row-value deletes after the inserts"
        );
        delete_rows_exact(c, schema, table, layout, &plan, metrics, gate).await?;
    }
    Ok(())
}

/// The moves of a keyless group (#650, `crate::mv::Move`, its `from` the old row's values): per
/// row one `UPDATE` that sets every column to the new row's value, its old row picked the way
/// [`delete_rows_exact`] picks a capped surplus copy — by `ctid` in a subselect of the same
/// statement, the unit filter ANDed with the whole-row match, `LIMIT 1` (a PostgreSQL `UPDATE` has
/// no `LIMIT`). One statement per moved row (cost line: changed rows of a keyless table with a
/// declared UNIQUE only, bounded by the chunk; each replaces its row's share of an INSERT and a
/// DELETE).
///
/// #661: a move the target refuses for a value another row holds waits
/// (`crate::mv::defer`); the count is the rows it wrote, which is what tells a pass of the flush
/// whether it progressed.
#[allow(clippy::too_many_arguments)] // move_rows_exact_on: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn move_rows_exact_on<C: GenericClient>(
    c: &C,
    schema: &str,
    table: &str,
    layout: &Layout,
    moves: &[crate::mv::Move],
    metrics: &Metrics,
    park: &mut crate::mv::defer::Parked<'_>,
    gate: crate::mv::Gate<'_>,
) -> Result<usize> {
    let mut wrote = 0;
    if moves.is_empty() {
        return Ok(wrote);
    }
    let mut all_cols: Vec<String> = Vec::with_capacity(layout.cols.len());
    let mut all_types: Vec<&MvCol> = Vec::with_capacity(layout.cols.len());
    for col in &layout.cols {
        all_cols.push(quote_ident(&col.name));
        all_types.push(col);
    }
    let set = layout
        .cols
        .iter()
        .enumerate()
        .map(|(i, col)| format!("{} = ${}", quote_ident(&col.name), i + 1))
        .collect::<Vec<_>>()
        .join(", ");
    for m in moves {
        let mut bound: Vec<Option<String>> = layout
            .cols
            .iter()
            .enumerate()
            .map(|(i, col)| {
                m.row
                    .get(i)
                    .and_then(|v| param_text(v, col).map(Cow::into_owned))
            })
            .collect();
        let assist = if layout.unit_pos.is_empty() {
            "TRUE".to_string()
        } else {
            let (cols, types) = unit_cols(layout, &layout.unit_pos);
            let unit: Key = layout.unit_pos.iter().map(|&p| m.from[p].clone()).collect();
            let (f, fb) = filter_bind(
                &UnitChunk::Keys(vec![unit]),
                &cols,
                &layout.write_kinds(&layout.unit_pos),
                &types,
                bound.len() + 1,
            );
            bound.extend(fb);
            f
        };
        let (e, eb) = filter_bind(
            &UnitChunk::Keys(vec![m.from.clone()]),
            &all_cols,
            &[],
            &all_types,
            bound.len() + 1,
        );
        bound.extend(eb);
        let sql = format!(
            "UPDATE {}.{} SET {set} WHERE ctid IN (SELECT ctid FROM {}.{} WHERE ({assist}) AND \
             ({e}) LIMIT 1)",
            quote_ident(schema),
            quote_ident(table),
            quote_ident(schema),
            quote_ident(table),
        );
        let r = exec(c, &sql, bound, gate).await;
        if let Err(e) = r {
            // #661: the target refused the value, not the row — it goes back to the flush unless
            // it is a write that may not wait. `mv_queries` counts the statements the target
            // answered, as it did before #661; what a refusal cost is `mv_writes_deferred`.
            if let Some(e) = park.wait(layout, crate::mv::defer::Write::Move(m.clone()), e) {
                return Err(e);
            }
            continue;
        }
        Metrics::add(&metrics.mv_queries, 1);
        Metrics::add(&metrics.mv_rows_inserted, 1);
        wrote += 1;
    }
    Ok(wrote)
}

/// The statements of one keyed group of [`PgConn::write_tx`] (see `crate::mv::Group`).
#[allow(clippy::too_many_arguments)] // write_group: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn write_group<C: GenericClient>(
    c: &C,
    schema: &str,
    table: &str,
    layout: &Layout,
    g: &crate::mv::Group<'_>,
    w: &WriteOpts,
    metrics: &Metrics,
    park: &mut crate::mv::defer::Parked<'_>,
    gate: crate::mv::Gate<'_>,
) -> Result<()> {
    // Sorted by row key; the order is only for lock consistency across chunks.
    let sorted_rows;
    let rows: &[Vec<Value>] = match layout.row_key_for(Kind::Postgres) {
        Some(key) => {
            let mut v: Vec<&Vec<Value>> = g.inserts.iter().collect();
            v.sort_by_cached_key(|r| {
                key.iter()
                    .map(|&i| {
                        r.get(i)
                            .cloned()
                            .map(Datum::from_value)
                            .unwrap_or(Datum::Null)
                    })
                    .collect::<Vec<_>>()
            });
            sorted_rows = v.into_iter().cloned().collect::<Vec<_>>();
            &sorted_rows
        }
        None => g.inserts,
    };
    // The keys the chunk replaces in place go first: a key with a NULL never conflicts in the
    // unique index, so its row cannot be upserted — the old row has to go before the new one
    // comes, and a key the table holds twice loses its copies the same way. Their new row carries
    // the same identity, lineage values included, so the source half of a replay lookup still
    // finds the unit. The keys that vanished — no new row carries them — are deleted LAST (#399):
    // a crash between the statements leaves the old row, with its lineage, for the replay to
    // resolve the chunk's units through. Sorted once, the one key order of #331.
    let mut replaced = g.delete_keys.to_vec();
    replaced.sort_unstable();
    delete_keys_on(c, schema, table, layout, &replaced, w, metrics, gate).await?;
    // #661: a statement the target refuses for a value another row holds goes one row at a time
    // and each row it refuses again waits for the rest of the chunk (`crate::mv::defer`). The
    // statements are the same ones while the target accepts them, so an accepted chunk pays
    // nothing for the possibility of a refusal.
    insert_rows_each_on(
        c,
        schema,
        table,
        layout,
        rows,
        w,
        true,
        metrics,
        Some(park),
        gate,
    )
    .await?;
    // #278, #463 (a declared UNIQUE only; empty otherwise, so no statement): the rows whose key is
    // new to the table, which the MySQL family writes as plain INSERTs
    // ([`crate::mv::Diff::inserts_new`], already in row-key order). The upsert serves here: its
    // `ON CONFLICT` names the row key alone, so a collision through a declared index is the
    // server's 23505 naming it, never an overwrite of the other row.
    insert_rows_each_on(
        c,
        schema,
        table,
        layout,
        g.inserts_new,
        w,
        true,
        metrics,
        Some(park),
        gate,
    )
    .await?;
    // #650: a re-keyed row, moved in place after its unit's inserts and before its vanished keys.
    move_rows_on(c, schema, table, layout, g.moves, metrics, park, gate).await?;
    let mut gone = g.delete_vanished.to_vec();
    gone.sort_unstable();
    delete_keys_on(c, schema, table, layout, &gone, w, metrics, gate).await
}

/// The moves of a keyed group (#650, `crate::mv::Move`): per row one `UPDATE` that sets every
/// column to the new row's value, its old row found by the exact row key (PostgreSQL compares
/// keys by their bytes, so no other row can match). One statement per moved row (cost line:
/// re-keyed rows of a table with a declared UNIQUE only, bounded by the chunk).
///
/// #661: a move the target refuses for a value another row holds waits (`crate::mv::defer`, and
/// see its module docs for the one move shape that keeps meeting the refusal); the count is the
/// rows it wrote.
#[allow(clippy::too_many_arguments)] // move_rows_on: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn move_rows_on<C: GenericClient>(
    c: &C,
    schema: &str,
    table: &str,
    layout: &Layout,
    moves: &[crate::mv::Move],
    metrics: &Metrics,
    park: &mut crate::mv::defer::Parked<'_>,
    gate: crate::mv::Gate<'_>,
) -> Result<usize> {
    let mut wrote = 0;
    if moves.is_empty() {
        return Ok(wrote);
    }
    let Some(key) = layout.row_key_for(Kind::Postgres) else {
        bail!("internal: rows of `{table}` have no row key");
    };
    let (cols, types) = unit_cols(layout, key);
    let set = layout
        .cols
        .iter()
        .enumerate()
        .map(|(i, col)| format!("{} = ${}", quote_ident(&col.name), i + 1))
        .collect::<Vec<_>>()
        .join(", ");
    for m in moves {
        let mut bound: Vec<Option<String>> = layout
            .cols
            .iter()
            .enumerate()
            .map(|(i, col)| {
                m.row
                    .get(i)
                    .and_then(|v| param_text(v, col).map(Cow::into_owned))
            })
            .collect();
        let chunk = crate::mv::keys_chunk(std::slice::from_ref(&m.from));
        let (f, fb) = filter_bind(&chunk, &cols, &[], &types, bound.len() + 1);
        bound.extend(fb);
        let sql = format!(
            "UPDATE {}.{} SET {set} WHERE {f}",
            quote_ident(schema),
            quote_ident(table)
        );
        let r = exec(c, &sql, bound, gate).await;
        if let Err(e) = r {
            // #661: the target refused the value, not the row — it goes back to the flush unless
            // it is a write that may not wait. `mv_queries` counts the statements the target
            // answered, as it did before #661; what a refusal cost is `mv_writes_deferred`.
            if let Some(e) = park.wait(layout, crate::mv::defer::Write::Move(m.clone()), e) {
                return Err(e);
            }
            continue;
        }
        Metrics::add(&metrics.mv_queries, 1);
        Metrics::add(&metrics.mv_rows_inserted, 1);
        wrote += 1;
    }
    Ok(wrote)
}

/// One pass over the writes the chunk was refused (#661, see `crate::mv::defer`): every one of
/// them its own statement, in the order the chunk would have written them, and the pass runs again
/// while it still writes a row — each pass is one more set of values freed by the statements that
/// ran since the row was refused. A pass that writes nothing means nothing left in the chunk frees
/// these values: the target's own refusal answers, as it did before #661, and the engine retires
/// the index with the one ERROR (`crate::mv::Diff::explain`).
#[allow(clippy::too_many_arguments)] // flush_parked: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn flush_parked<C: GenericClient>(
    c: &C,
    schema: &str,
    table: &str,
    layout: &Layout,
    key: Option<&[usize]>,
    w: &WriteOpts,
    metrics: &Metrics,
    park: &mut crate::mv::defer::Parked<'_>,
    gate: crate::mv::Gate<'_>,
) -> Result<()> {
    while !park.empty() {
        let mut wrote = 0usize;
        for wt in park.pass() {
            let r = match &wt.write {
                // The write's own statement shape, which is what `insert_rows_on` and the two
                // kinds of move send for it in the chunk.
                crate::mv::defer::Write::Upsert(r) => insert_rows_on(
                    c,
                    schema,
                    table,
                    layout,
                    std::slice::from_ref(r),
                    w,
                    true,
                    metrics,
                    gate,
                )
                .await
                .map(|()| true),
                crate::mv::defer::Write::Insert(r) => insert_rows_on(
                    c,
                    schema,
                    table,
                    layout,
                    std::slice::from_ref(r),
                    w,
                    false,
                    metrics,
                    gate,
                )
                .await
                .map(|()| true),
                crate::mv::defer::Write::Move(m) => match key {
                    // A keyed move finds its row by its row key, a keyless one by its values:
                    // which of the two it is, the flush never needs the key itself.
                    Some(_) => move_rows_on(
                        c,
                        schema,
                        table,
                        layout,
                        std::slice::from_ref(m),
                        metrics,
                        park,
                        gate,
                    )
                    .await
                    .map(|n| n > 0),
                    None => move_rows_exact_on(
                        c,
                        schema,
                        table,
                        layout,
                        std::slice::from_ref(m),
                        metrics,
                        park,
                        gate,
                    )
                    .await
                    .map(|n| n > 0),
                },
            };
            match r {
                Ok(true) => wrote += 1,
                // Put back for the next pass: a move the writer parked, its row still held.
                Ok(false) => {}
                Err(e) => {
                    if let Some(e) = park.wait(layout, wt.write, e) {
                        return Err(e);
                    }
                }
            }
        }
        if wrote == 0 {
            return Err(crate::mv::defer::Parked::first(park.pass()));
        }
    }
    Ok(())
}

/// The batches of one `insert_rows` (T4.1), on the client or inside a flush's transaction: the
/// same [`crate::mv::batches`] limits the MySQL writer pays (`src/mv.rs:1289`), one statement per
/// batch, so the parameters are the rows of that batch in statement order.
#[allow(clippy::too_many_arguments)]
async fn insert_rows_on<C: GenericClient>(
    c: &C,
    schema: &str,
    table: &str,
    layout: &Layout,
    rows: &[Vec<Value>],
    w: &WriteOpts,
    upsert: bool,
    metrics: &Metrics,
    gate: crate::mv::Gate<'_>,
) -> Result<()> {
    insert_rows_each_on(
        c, schema, table, layout, rows, w, upsert, metrics, None, gate,
    )
    .await
}

/// [`insert_rows_on`], with the writes a refused statement answers to (#661, see
/// `crate::mv::defer`). The statements are the same and so is their number while the target
/// accepts them; a statement the target refuses for a value another row holds is written again
/// one row at a time (every PostgreSQL statement is its own transaction, so the refused one left
/// nothing behind and every row of THAT statement goes — and no row of one it had already
/// written, which a keyless chunk has no row key to recognize a duplicate by), and each row it
/// refuses again waits for the chunk's later statements. `None` is the shape of every write that
/// has no declared UNIQUE to refuse it: one statement per batch, the failure returned as it came.
#[allow(clippy::too_many_arguments)]
async fn insert_rows_each_on<C: GenericClient>(
    c: &C,
    schema: &str,
    table: &str,
    layout: &Layout,
    rows: &[Vec<Value>],
    w: &WriteOpts,
    upsert: bool,
    metrics: &Metrics,
    mut park: Option<&mut crate::mv::defer::Parked<'_>>,
    gate: crate::mv::Gate<'_>,
) -> Result<()> {
    let per = crate::mv::rows_per_insert(layout, w.batch_rows);
    let text = 3 + 2 * layout.cols.len();
    let row_bytes = |r: &Vec<Value>| text + r.iter().map(crate::mv::value_bytes).sum::<usize>();
    let key = upsert.then(|| layout.row_key_for(Kind::Postgres)).flatten();
    for chunk in crate::mv::batches(rows, per, w.batch_bytes, row_bytes) {
        let Err(e) =
            insert_batch_on(c, schema, table, layout, chunk, key, upsert, metrics, gate).await
        else {
            continue;
        };
        let Some(park) = park.as_deref_mut() else {
            return Err(e);
        };
        if !park.is_refusal(layout, &e) {
            return Err(e);
        }
        for r in chunk {
            if let Err(e) = insert_batch_on(
                c,
                schema,
                table,
                layout,
                std::slice::from_ref(r),
                key,
                upsert,
                metrics,
                gate,
            )
            .await
            {
                let write = if upsert {
                    crate::mv::defer::Write::Upsert(r.clone())
                } else {
                    crate::mv::defer::Write::Insert(r.clone())
                };
                if let Some(e) = park.wait(layout, write, e) {
                    return Err(e);
                }
            }
        }
    }
    Ok(())
}

/// One multi-row INSERT (upsert with `key`) of [`insert_rows_each_on`]: its statement and its
/// parameters, sent as one autocommit. `upsert` is what the counters call it, as it was before #661
/// refactored this out of `insert_rows_on`: the rows of an upsert-shaped write are counted as
/// upserted whether or not this target had a row key to upsert them by.
#[allow(clippy::too_many_arguments)] // insert_batch_on: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn insert_batch_on<C: GenericClient>(
    c: &C,
    schema: &str,
    table: &str,
    layout: &Layout,
    chunk: &[Vec<Value>],
    key: Option<&[usize]>,
    upsert: bool,
    metrics: &Metrics,
    gate: crate::mv::Gate<'_>,
) -> Result<()> {
    let sql = insert_sql(schema, table, layout, chunk.len(), key);
    let mut bound: Vec<Option<String>> = Vec::with_capacity(chunk.len() * layout.cols.len());
    // `vals`, not `row`: these are the statement's bound parameters (one `Vec<Value>` per row of the
    // batch, in column order), values lazyview made — nothing here reads a row the target returned.
    for vals in chunk {
        for (i, col) in layout.cols.iter().enumerate() {
            bound.push(
                vals.get(i)
                    .and_then(|v| param_text(v, col).map(Cow::into_owned)),
            );
        }
    }
    exec(c, &sql, bound, gate).await?;
    Metrics::add(&metrics.mv_queries, 1);
    Metrics::add(&metrics.mv_rows_inserted, chunk.len() as u64);
    if upsert {
        Metrics::add(&metrics.mv_rows_upserted, chunk.len() as u64);
    }
    Ok(())
}

/// The batches of one `delete_keys` (T4.3), on the client or inside a flush's transaction.
#[allow(clippy::too_many_arguments)] // delete_keys_on: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn delete_keys_on<C: GenericClient>(
    c: &C,
    schema: &str,
    table: &str,
    layout: &Layout,
    keys: &[Key],
    w: &WriteOpts,
    metrics: &Metrics,
    gate: crate::mv::Gate<'_>,
) -> Result<()> {
    let Some(key) = layout.row_key_for(Kind::Postgres) else {
        bail!("internal: rows of `{table}` have no row key");
    };
    let (cols, types) = unit_cols(layout, key);
    let per = crate::mv::MAX_PARAMS / cols.len().max(1);
    let key_bytes = |k: &Key| 4 + k.iter().map(crate::mv::datum_bytes).sum::<usize>();
    for piece in crate::mv::batches(keys, per, w.batch_bytes, key_bytes) {
        let chunk = crate::mv::keys_chunk(piece);
        let (f, bound) = filter_bind(&chunk, &cols, &[], &types, 1);
        let sql = format!(
            "DELETE FROM {}.{} WHERE {f}",
            quote_ident(schema),
            quote_ident(table)
        );
        exec(c, &sql, bound, gate).await?;
        Metrics::add(&metrics.mv_queries, 1);
    }
    Ok(())
}

/// Deletes the surplus old copies of a keyless chunk (see [`PgConn::write_tx`], #399), one
/// statement per [`crate::mv::row_deletes`] step: the unit filter (which takes the row locks in
/// the unit order) ANDed with the whole-row match of the step's values, capped at the copies the
/// step deletes by picking them with `ctid` in a subselect of the same statement (a PostgreSQL
/// `DELETE` has no `LIMIT`, and the subselect runs in the statement's own snapshot). A step whose
/// values the new state keeps none of takes a unit's whole surplus in one DELETE; a value it keeps
/// copies of stands alone. The chunk's new copies are already in the table, and a value of a step
/// that keeps none is one no new row carries as the server compares (the diff compares as it does,
/// `crate::mv`'s `compared`), so the delete reaches only the old ones; the cap bounds it to the
/// surplus all the same. A text column compares under its own collation: unlike the MySQL family
/// (see `crate::mv::exact_conj`) PostgreSQL's default collation is case sensitive, and a value
/// another collation deems equal is the same value to a later diff too (its rows converge).
async fn delete_rows_exact<C: GenericClient>(
    c: &C,
    schema: &str,
    table: &str,
    layout: &Layout,
    plan: &[crate::mv::RowDelete<'_>],
    metrics: &Metrics,
    gate: crate::mv::Gate<'_>,
) -> Result<()> {
    let mut all_cols: Vec<String> = Vec::with_capacity(layout.cols.len());
    let mut all_types: Vec<&MvCol> = Vec::with_capacity(layout.cols.len());
    for col in &layout.cols {
        all_cols.push(quote_ident(&col.name));
        all_types.push(col);
    }
    for step in plan {
        let (assist, mut bound) = if layout.unit_pos.is_empty() {
            ("TRUE".to_string(), Vec::new())
        } else {
            let (cols, types) = unit_cols(layout, &layout.unit_pos);
            filter_bind(
                &UnitChunk::Keys(vec![step.unit.clone()]),
                &cols,
                &layout.write_kinds(&layout.unit_pos),
                &types,
                1,
            )
        };
        // One statement, one numbering: the whole-row matches continue after the unit filter,
        // because one `$n` is one parameter to the server, with one type.
        let mut exact: Vec<String> = Vec::with_capacity(step.rows.len());
        for s in &step.rows {
            let (e, ep) = filter_bind(
                &UnitChunk::Keys(vec![s.row.clone().into_boxed_slice()]),
                &all_cols,
                &[],
                &all_types,
                bound.len() + 1,
            );
            exact.push(format!("({e})"));
            bound.extend(ep);
        }
        let limit = step
            .limit
            .map(|n| format!(" LIMIT {n}"))
            .unwrap_or_default();
        let sql = format!(
            "DELETE FROM {}.{} WHERE ctid IN (SELECT ctid FROM {}.{} WHERE ({assist}) AND ({}){limit})",
            quote_ident(schema),
            quote_ident(table),
            quote_ident(schema),
            quote_ident(table),
            exact.join(" OR ")
        );
        exec(c, &sql, bound, gate).await?;
        Metrics::add(&metrics.mv_queries, 1);
    }
    Ok(())
}

/// The multi-row INSERT's and the diff read's parameter text for one value (`None` = SQL NULL).
/// PostgreSQL sends text-format parameters, so this is what crosses the wire.
///
/// Integers are decimal, floats use Rust's `Display` (the shortest form that round-trips, which
/// `extra_float_digits = 1` makes PostgreSQL agree with bit for bit, D4), `Bytes` goes as itself
/// for `text`/`numeric`/`jsonb` and as `\x`+hex for `bytea` (the session's `bytea_output`), and
/// the zero date is written NULL (D5, see [`CellRead`]).
pub(crate) fn param_text<'a>(v: &'a Value, col: &MvCol) -> Option<Cow<'a, str>> {
    let ty = pg_type(col);
    value_text(v, ty == "bytea", ty == "date")
}

/// [`param_text`] with the two facts of the parameter's type it depends on given directly: `bytea`
/// (bytes go as `\x`+hex) and `date` (a date carries no time). The column-typed writer above asks
/// them of the target column; a PostgreSQL source's read ([`crate::pgsrc::read`], E3b) asks them of
/// the type the server inferred for the statement's parameter. One codec, two ways to know the type.
pub(crate) fn value_text(v: &Value, bytea: bool, date: bool) -> Option<Cow<'_, str>> {
    match v {
        Value::NULL => None,
        Value::Int(i) => Some(Cow::Owned(i.to_string())),
        Value::UInt(u) => Some(Cow::Owned(u.to_string())),
        Value::Float(f) => Some(Cow::Owned(f.to_string())),
        Value::Double(f) => Some(Cow::Owned(f.to_string())),
        Value::Bytes(b) if bytea => Some(Cow::Owned(format!("\\x{}", hex::encode(b)))),
        // A text column's bytes are UTF-8 already (its source column is a character type); a stray
        // non-UTF-8 byte, which MySQL tolerates in TEXT, goes through lossily and PostgreSQL
        // rejects it - the failure strict mode gives on the source.
        Value::Bytes(b) => Some(String::from_utf8_lossy(b)),
        Value::Date(y, m, d, h, i, s, us) => {
            // D5: a target has no zero date, so it is written NULL and read back as one only in
            // a column the layout marks NOT NULL (see [`CellRead`]).
            if *y == 0 || *m == 0 || *d == 0 {
                return None;
            }
            // A MySQL DATE column carries no time, so the target's `date` reads the same text.
            if date {
                return Some(Cow::Owned(format!("{y:04}-{m:02}-{d:02}")));
            }
            // A zero fraction is omitted, as both servers print it for a column without one.
            let frac = if *us == 0 {
                String::new()
            } else {
                format!(".{us:06}")
            };
            Some(Cow::Owned(format!(
                "{y:04}-{m:02}-{d:02} {h:02}:{i:02}:{s:02}{frac}"
            )))
        }
        // D1: TIME is text, `[-]HH:MM:SS.uuuuuu` with `HH = days*24 + hours` - the canonical form
        // of [`crate::datum::time_param`], exact for MySQL's ±838:59:59.
        Value::Time(neg, d, h, i, s, us) => Some(Cow::Owned(format!(
            "{}{}:{i:02}:{s:02}.{us:06}",
            if *neg { "-" } else { "" },
            d * 24 + u32::from(*h)
        ))),
    }
}

/// One cell through a decoder decided for it alone: the tests' shorthand for
/// `CellRead::of(col, nullable).value(text)`. Every read decides its [`CellRead`]s once per column
/// instead, so no row loop runs the type map (the per-cell cost line is [`CellRead`]'s).
#[cfg(test)]
pub(crate) fn cell_value(text: Option<&str>, col: &MvCol, nullable: bool) -> Value {
    CellRead::of(col, nullable).value(text)
}

/// D5: the writer sends NULL for the zero date, so in a NOT NULL date column a NULL can only mean
/// that date; everywhere else (and in a nullable column) it stays NULL.
fn null_cell(col: &MvCol, nullable: bool) -> Value {
    if !nullable && is_date_type(&col.data_type) {
        Value::Date(0, 0, 0, 0, 0, 0, 0)
    } else {
        Value::NULL
    }
}

/// The inverse of [`param_text`]: the decoder of one column's cells, each the `::text` a read cast
/// (the driver yields `None` for a SQL NULL; a `&str` could not tell an empty `text` value from
/// NULL), into the `Value` shape [`crate::mv::Layout::normalize`] produces, so `diff` compares the
/// two engines' rows with no change of its own. A cell that does not parse stays `Bytes` - a
/// surprise stays visible instead of quietly becoming a NULL.
///
/// Decided once per column of a read: every row loop that decodes the target's or a PostgreSQL
/// source's text ([`PgConn::read_old`], [`PgConn::read_materialized`], [`TargetUnitsPg`],
/// `crate::pgsrc::build::BuildRead`) builds one per column before its first row.
///
/// Cost. Once per column per read ([`Self::of`]): [`pg_type`] and the type's lower case, O(type
/// text) with a few `String`s. Per cell ([`Self::value`]): no query and no collection walked; a
/// NULL is a copy of [`Self::null`] (no heap); else one parser of `src/source/pgtext.rs` over the
/// cell's text, O(its bytes) — `Int`/`WideInt`/`Float`/`Bit` and the `Date`/`Time` clocks
/// (fraction included, `micros`) allocate nothing; the one allocation is the output `Value`'s own
/// bytes for `Text` (numeric/text/jsonb), a decoded `Bytea`, or a cell that does not parse. The
/// callers' rows per statement: [`TargetUnitsPg`] at most its `limit` (`LIMIT`, `cfg.query_chunk`
/// clamped by [`crate::mv::chunk_limit`]), `read_materialized` at most `per` (`LIMIT`, the same
/// clamp), `read_old` the rows of one [`UnitChunk`]'s keys (or the whole-view fallback's, `None`),
/// and the build read one `FETCH FORWARD` of the fill's chunk; each holds one output row vector of
/// its column count per row, and a cell's text is borrowed from the driver's row.
#[derive(Debug, Clone)]
pub(crate) struct CellRead {
    form: CellForm,
    /// What a NULL in this column reads as ([`null_cell`]): `Value::NULL` or the zero date, both
    /// without heap data, so handing it out per cell is a copy.
    null: Value,
}

impl CellRead {
    /// Once per column of a read.
    pub(crate) fn of(col: &MvCol, nullable: bool) -> Self {
        Self {
            form: CellForm::of(col),
            null: null_cell(col, nullable),
        }
    }

    /// One cell: the driver's `None` for a SQL NULL, else the text the read cast.
    pub(crate) fn value(&self, text: Option<&str>) -> Value {
        match text {
            None => self.null.clone(),
            Some(text) => self.form.value(text),
        }
    }
}

/// Which parser a column's text goes through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CellForm {
    /// TIME is stored as text (D1): the only case the target type alone cannot tell apart.
    Time,
    /// BIT keeps the `UInt` shape `normalize` gives it (`src/mv.rs`), whatever the map made of the
    /// column: the `numeric` of a BIT wider than 63 bits must still read as `UInt`, so the column's
    /// own type cannot answer this — the parser in `src/source/pgtext.rs` does.
    Bit,
    Int,
    /// `bigint unsigned`: u64, and `Int` where it fits so binlog- and query-sourced keys compare
    /// equal (see [`crate::datum::Datum::uint`]).
    WideInt,
    Float,
    Bytea,
    /// `date` and every `timestamp…`.
    Date,
    /// numeric, text (char, varchar, TEXT, enum, set, the unknown fallback) and jsonb: the bytes as
    /// PostgreSQL printed them, which is what `normalize` compares for those columns.
    Text,
}

impl CellForm {
    fn of(col: &MvCol) -> Self {
        let dt = col.data_type.to_ascii_lowercase();
        if dt == "time" {
            return Self::Time;
        }
        if dt == "bit" {
            return Self::Bit;
        }
        match pg_type(col).as_str() {
            "smallint" | "integer" | "bigint" => Self::Int,
            "numeric(20,0)" => Self::WideInt,
            "real" | "double precision" => Self::Float,
            "bytea" => Self::Bytea,
            "date" => Self::Date,
            s if s.starts_with("timestamp") => Self::Date,
            _ => Self::Text,
        }
    }

    fn value(self, text: &str) -> Value {
        match self {
            Self::Time => parse_time_text(text).unwrap_or_else(|| bytes(text)),
            Self::Bit => bit_cell(text),
            Self::Int => int_cell(text, false),
            Self::WideInt => int_cell(text, true),
            Self::Float => float_cell(text),
            Self::Bytea => parse_bytea(text),
            Self::Date => parse_date_text(text).unwrap_or_else(|| bytes(text)),
            Self::Text => bytes(text),
        }
    }
}

/// The name of one index of `table`: PostgreSQL index names are schema-wide, so they derive from
/// the table (`<table>_lv_row`, `<table>_lv_unit`, `<table>_lv_a<k>`, `<table>_lv_p<k>`) instead
/// of MySQL's inline `_lv_row` (`src/target/mysql.rs`), and the swap renames the shadow's to these
/// in its own transaction (D7). PostgreSQL truncates an identifier at 63 bytes *silently*, so a
/// longer name takes the same `definition_hash` fallback [`crate::target::side_name`] uses - it
/// always fits, because the hash is 16 hex characters and the suffix is a few characters.
pub(crate) fn index_name(table: &str, suffix: &str) -> String {
    let n = format!("{table}_{suffix}");
    if n.len() <= 63 {
        n
    } else {
        format!("_lv_{}_{suffix}", crate::analyze::definition_hash(table))
    }
}

/// `unsigned` / `zerofill` are read outside the parentheses, so an enum or set label that says
/// `unsigned` cannot make an integer column wide.
fn is_unsigned(column_type: &str) -> bool {
    let mut depth = 0usize;
    let mut outside = String::new();
    for c in column_type.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            _ if depth == 0 => outside.push(c),
            _ => {}
        }
    }
    outside.contains("unsigned") || outside.contains("zerofill")
}

/// `decimal(20,4)` → `numeric(20,4)`: the scale is preserved, so the text round-trips. Without a
/// declared precision the target takes an unconstrained `numeric` (the source's default is one).
fn numeric_type(column_type: &str) -> String {
    let inside = paren_inner(column_type).unwrap_or_default();
    let mut parts = inside.split(',').map(str::trim);
    match (parts.next(), parts.next()) {
        (Some(p), Some(s)) if is_number(p) && is_number(s) => format!("numeric({p},{s})"),
        (Some(p), None) if is_number(p) => format!("numeric({p})"),
        _ => "numeric".into(),
    }
}

fn is_number(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

/// `datetime(6)` → `Some(6)`; `datetime`, `enum('a','b')` → `None` / the first number.
fn paren_number(column_type: &str) -> Option<u64> {
    let digits: String = paren_inner(column_type)?
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

fn paren_inner(column_type: &str) -> Option<&str> {
    let open = column_type.find('(')? + 1;
    let close = column_type[open..].rfind(')')?;
    Some(&column_type[open..open + close])
}

/// The date family of the map (the columns D5's zero-date rule speaks of). One definition, in the
/// copy set, shared with [`crate::datum::Datum::from_pg_text`]: the source's row decode reads the
/// same text and must not answer the rule differently.
fn is_date_type(data_type: &str) -> bool {
    crate::datum::is_date_family(data_type)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datum::Datum;
    use crate::target::PG_KEY_BYTES;

    fn col(name: &str, data_type: &str, column_type: &str) -> MvCol {
        MvCol {
            name: name.into(),
            src_name: name.into(),
            column_type: column_type.into(),
            data_type: data_type.into(),
            charset: None,
            collation: None,
            nullable: true,
        }
    }

    /// The whole map, one row per source type the probe can report (issue #56's list plus the
    /// kinds §0.8 found missing: `time`, the signed family, `date`, `float`/`double`, the
    /// unknown-type fallback).
    #[test]
    fn type_map_covers_every_data_type() {
        let cases: &[(&str, &str, &str)] = &[
            ("tinyint", "tinyint(4)", "smallint"),
            ("tinyint", "tinyint(1)", "smallint"),
            ("tinyint", "tinyint unsigned", "smallint"),
            ("tinyint", "tinyint(1) unsigned", "smallint"),
            ("tinyint", "tinyint(1) zerofill", "smallint"),
            ("year", "year(4)", "smallint"),
            ("smallint", "smallint(6)", "smallint"),
            ("smallint", "smallint unsigned", "integer"),
            ("mediumint", "mediumint(9)", "integer"),
            ("mediumint", "mediumint unsigned", "integer"),
            ("int", "int(11)", "integer"),
            ("int", "int unsigned", "bigint"),
            ("bigint", "bigint(20)", "bigint"),
            ("bigint", "bigint unsigned", "numeric(20,0)"),
            ("decimal", "decimal(20,4)", "numeric(20,4)"),
            ("numeric", "numeric(10,2)", "numeric(10,2)"),
            ("decimal", "decimal", "numeric"),
            ("float", "float", "real"),
            ("double", "double", "double precision"),
            ("real", "double", "double precision"),
            ("bit", "bit(1)", "smallint"),
            ("bit", "bit(8)", "bigint"),
            // BIT(64) holds 2^64-1, above any signed bigint, so it is the exact decimal (n > 63).
            ("bit", "bit(64)", "numeric"),
            ("bit", "bit(65)", "numeric"),
            ("date", "date", "date"),
            ("datetime", "datetime", "timestamp"),
            ("datetime", "datetime(6)", "timestamp(6)"),
            ("timestamp", "timestamp", "timestamp with time zone"),
            ("timestamp", "timestamp(3)", "timestamp(3) with time zone"),
            ("time", "time", "text"),
            ("time", "time(6)", "text"),
            ("char", "char(10)", "text"),
            ("varchar", "varchar(255)", "text"),
            ("tinytext", "tinytext", "text"),
            ("text", "text", "text"),
            ("mediumtext", "mediumtext", "text"),
            ("longtext", "longtext", "text"),
            ("enum", "enum('a','b')", "text"),
            ("set", "set('a','b','c')", "text"),
            ("json", "json", "jsonb"),
            ("binary", "binary(4)", "bytea"),
            ("varbinary", "varbinary(16)", "bytea"),
            ("tinyblob", "tinyblob", "bytea"),
            ("blob", "blob", "bytea"),
            ("mediumblob", "mediumblob", "bytea"),
            ("longblob", "longblob", "bytea"),
            // Unknown to lazyview (KeyPart::None): text, like every other string.
            ("geometry", "geometry", "text"),
            ("inet6", "inet6", "text"),
            ("uuid", "uuid", "text"),
            ("", "", "text"),
        ];
        for (dt, ct, want) in cases {
            let t = pg_type(&col("c", dt, ct));
            assert_eq!(&t, want, "{dt} {ct}");
            // What T3 compares against `format_type()`: lowercase, no MySQL spelling left.
            assert!(
                t.chars()
                    .all(|c| c.is_lowercase() || c.is_ascii_digit() || " ,()".contains(c)),
                "{t} is not a format_type() form"
            );
        }
        // An enum label never makes a column wide: `unsigned` counts only outside the parens.
        assert_eq!(pg_type(&col("c", "int", "enum('unsigned')")), "integer");
    }

    /// Every form the writer sends as a text parameter.
    #[test]
    fn param_text_forms() {
        let i = col("c", "int", "int");
        assert_eq!(param_text(&Value::Int(-7), &i).as_deref(), Some("-7"));
        assert_eq!(
            param_text(&Value::UInt(18_446_744_073_709_551_615), &i).as_deref(),
            Some("18446744073709551615")
        );
        assert_eq!(param_text(&Value::NULL, &i), None);
        // Shortest round-trip, which `extra_float_digits = 1` makes PostgreSQL print too (D4).
        let d = col("c", "double", "double");
        assert_eq!(
            param_text(&Value::Double(-2.25), &d).as_deref(),
            Some("-2.25")
        );
        assert_eq!(param_text(&Value::Double(0.1), &d).as_deref(), Some("0.1"));
        assert_eq!(
            param_text(&Value::Float(1.5), &col("c", "float", "float")).as_deref(),
            Some("1.5")
        );
        // decimal, text and jsonb cross as their own bytes; bytea as \x+hex.
        assert_eq!(
            param_text(
                &Value::Bytes(b"-12.50".to_vec()),
                &col("c", "decimal", "decimal(10,2)")
            )
            .as_deref(),
            Some("-12.50")
        );
        assert_eq!(
            param_text(
                &Value::Bytes(b"x y".to_vec()),
                &col("c", "varchar", "varchar(10)")
            )
            .as_deref(),
            Some("x y")
        );
        assert_eq!(
            param_text(
                &Value::Bytes(br#"{"a":1}"#.to_vec()),
                &col("c", "json", "json")
            )
            .as_deref(),
            Some(r#"{"a":1}"#)
        );
        assert_eq!(
            param_text(
                &Value::Bytes(vec![1, 2, 0xff]),
                &col("c", "longblob", "longblob")
            )
            .as_deref(),
            Some("\\x0102ff")
        );
        // Datetimes: the ISO form, a zero fraction omitted, the zero date NULL (D5).
        let dt = col("c", "datetime", "datetime(6)");
        assert_eq!(
            param_text(&Value::Date(2024, 2, 29, 23, 59, 58, 1), &dt).as_deref(),
            Some("2024-02-29 23:59:58.000001")
        );
        assert_eq!(
            param_text(&Value::Date(2024, 2, 29, 23, 59, 58, 0), &dt).as_deref(),
            Some("2024-02-29 23:59:58")
        );
        assert_eq!(
            param_text(
                &Value::Date(2024, 2, 29, 0, 0, 0, 0),
                &col("c", "date", "date")
            )
            .as_deref(),
            Some("2024-02-29")
        );
        // TIME is text with the days folded into the hours (D1), the form `time_param` canonicalises.
        let tm = col("c", "time", "time(6)");
        assert_eq!(
            param_text(&Value::Time(true, 34, 22, 59, 58, 990_000), &tm).as_deref(),
            Some("-838:59:58.990000")
        );
        assert_eq!(
            param_text(&Value::Time(false, 0, 5, 6, 7, 0), &tm).as_deref(),
            Some("5:06:07.000000")
        );
    }

    /// Every form the diff read decodes back, in the shapes `Layout::normalize` produces.
    #[test]
    fn cell_value_forms() {
        assert_eq!(
            cell_value(Some("-7"), &col("c", "int", "int"), true),
            Value::Int(-7)
        );
        assert_eq!(
            cell_value(Some("4294967295"), &col("c", "int", "int unsigned"), true),
            Value::Int(4_294_967_295)
        );
        // numeric(20,0): Int where it fits, UInt above i64::MAX.
        let bu = col("c", "bigint", "bigint unsigned");
        assert_eq!(
            cell_value(Some("9223372036854775807"), &bu, true),
            Value::Int(i64::MAX)
        );
        assert_eq!(
            cell_value(Some("18446744073709551615"), &bu, true),
            Value::UInt(u64::MAX)
        );
        assert_eq!(
            cell_value(Some("-2.25"), &col("c", "double", "double"), true),
            Value::Double(-2.25)
        );
        // BIT comes back as UInt, as normalize leaves it.
        assert_eq!(
            cell_value(Some("2748"), &col("c", "bit", "bit(12)"), true),
            Value::UInt(0x0abc)
        );
        assert_eq!(
            cell_value(Some("-12.50"), &col("c", "decimal", "decimal(10,2)"), true),
            Value::Bytes(b"-12.50".to_vec())
        );
        assert_eq!(
            cell_value(Some("a,b"), &col("c", "set", "set('a','b')"), true),
            Value::Bytes(b"a,b".to_vec())
        );
        assert_eq!(
            cell_value(Some("\\x0102ff"), &col("c", "blob", "blob"), true),
            Value::Bytes(vec![1, 2, 0xff])
        );
        let dt = col("c", "datetime", "datetime(6)");
        assert_eq!(
            cell_value(Some("2024-02-29 23:59:58.000001"), &dt, true),
            Value::Date(2024, 2, 29, 23, 59, 58, 1)
        );
        assert_eq!(
            cell_value(
                Some("2024-02-29 23:59:58"),
                &col("c", "datetime", "datetime"),
                true
            ),
            Value::Date(2024, 2, 29, 23, 59, 58, 0)
        );
        assert_eq!(
            cell_value(Some("2024-02-29"), &col("c", "date", "date"), true),
            Value::Date(2024, 2, 29, 0, 0, 0, 0)
        );
        // timestamptz: the session is UTC, so the +00 suffix carries no information.
        assert_eq!(
            cell_value(
                Some("2024-02-29 23:59:58.000001+00"),
                &col("c", "timestamp", "timestamp(6)"),
                true
            ),
            Value::Date(2024, 2, 29, 23, 59, 58, 1)
        );
        assert_eq!(
            cell_value(
                Some("-838:59:58.990000"),
                &col("c", "time", "time(6)"),
                true
            ),
            Value::Time(true, 34, 22, 59, 58, 990_000)
        );
        // An empty text value is a value, not a NULL.
        assert_eq!(
            cell_value(Some(""), &col("c", "varchar", "varchar(10)"), true),
            Value::Bytes(Vec::new())
        );
        assert_eq!(
            cell_value(None, &col("c", "varchar", "varchar(10)"), true),
            Value::NULL
        );
        // A cell the map did not expect stays bytes: never a silent NULL.
        assert_eq!(
            cell_value(Some("nope"), &col("c", "int", "int"), true),
            Value::Bytes(b"nope".to_vec())
        );
    }

    /// The one rule the shared codec in `src/source/pgtext.rs` exists to keep: the **stream's** row
    /// decode ([`Datum::from_pg_text`], on a cell of a pgoutput tuple) and this file's **diff read**
    /// ([`cell_value`], on a cell of a row the target wrote) answer the same PostgreSQL text with
    /// the same datum. Where they disagree, a row keys one way from the stream and another way from
    /// a build read of the same table, and the view drifts with no error anywhere — so this is not
    /// a courtesy test of two callers, it is the guard against a second codec (issue #57 §0.2).
    ///
    /// The columns are built the way each reader really sees them: the pair
    /// [`crate::pgsrc::catalog::catalog_types`] answers for the PostgreSQL type (the target's map
    /// read backwards, pinned by `pgsrc`'s `pg_type_inverse_matches_the_target_map`) as the source
    /// catalog's `Column` on one side and as this file's `MvCol` on the other.
    #[test]
    fn cell_value_agrees_with_from_pg_text() {
        use crate::pgsrc::catalog::catalog_types;
        // (the PostgreSQL type, a text a publisher prints for it) — one per row of the map, plus the
        // forms the map folds into `text` and the two surprises every parser must fall back on.
        let cases: &[(&str, &str)] = &[
            ("smallint", "-7"),
            ("integer", "2147483647"),
            ("bigint", "-9223372036854775808"),
            ("boolean", "t"),
            ("boolean", "f"),
            ("numeric(10,2)", "-12.50"),
            ("numeric(20,0)", "18446744073709551615"),
            ("real", "1.5"),
            ("double precision", "-2.25"),
            ("date", "2024-02-29"),
            ("timestamp", "2024-02-29 23:59:58.000001"),
            ("timestamp with time zone", "2024-02-29 23:59:58.000001+00"),
            ("time", "-838:59:58.990000"),
            ("time", "01:02:03"),
            ("bytea", "\\x0102ff"),
            ("text", "a b"),
            ("character varying", "a b"),
            ("jsonb", r#"{"a": 1}"#),
            // What the map makes `text`, and what no parser here claims to understand.
            ("uuid", "f47ac10b-58cc-4372-a567-0e02b2c3d479"),
            ("bit", "101"),
            ("interval", "1 day"),
            ("date", "29/02/2024"),
            ("bytea", "not hex"),
            ("integer", "12x"),
            ("text", ""),
        ];
        for (pg, text) in cases {
            let (data_type, column_type) = catalog_types(pg);
            // The text each reader can actually be **handed** for the same value. One row needs it:
            // PostgreSQL prints a `boolean` `t` / `f`, and the target's map stores that column as a
            // `smallint` the loader fills with `1` / `0` — so the stream's `t` and the diff read's
            // `1` are the same value in the two texts the two sessions show. Asking `cell_value`
            // about `t` instead would assert nothing about the row: `t` is text that column's writer
            // never sends, and its answer there is the visible-bytes fallback, not a datum.
            let stored = match (*pg, *text) {
                ("boolean", "t") => "1",
                ("boolean", "f") => "0",
                _ => text,
            };
            let mv = col("c", &data_type, &column_type);
            let src =
                crate::catalog::Column::new("c", &data_type, &column_type, None, None, None, false);
            assert_eq!(
                Datum::from_pg_text(Some(text), &src),
                Datum::from_value(cell_value(Some(stored), &mv, true)),
                "the stream's decode and the diff read disagree about {pg} {text:?} \
                 (data_type {data_type}, column_type {column_type}, read back as {stored:?})",
            );
            // And the NULL, which no text carries: D5's rule, stated once for both readers.
            for nullable in [true, false] {
                let src = crate::catalog::Column {
                    nullable,
                    ..crate::catalog::Column::new(
                        "c",
                        &data_type,
                        &column_type,
                        None,
                        None,
                        None,
                        false,
                    )
                };
                let mv = MvCol {
                    nullable,
                    ..col("c", &data_type, &column_type)
                };
                assert_eq!(
                    Datum::from_pg_text(None, &src),
                    Datum::from_value(cell_value(None, &mv, nullable)),
                    "the two readers disagree about a NULL in a {pg} column \
                     (nullable {nullable}, data_type {data_type})",
                );
            }
        }
    }

    /// D5: the zero date leaves as NULL and returns as the zero date in a NOT NULL date column.
    #[test]
    fn zero_date_is_null_and_comes_back_for_not_null() {
        let dt = col("c", "datetime", "datetime(6)");
        for d in [
            Value::Date(0, 0, 0, 0, 0, 0, 0),
            Value::Date(0, 2, 29, 0, 0, 0, 0),
            Value::Date(2024, 0, 29, 0, 0, 0, 0),
        ] {
            assert_eq!(param_text(&d, &dt), None, "{d:?}");
        }
        let not_null = MvCol {
            nullable: false,
            ..col("c", "datetime", "datetime")
        };
        assert_eq!(
            cell_value(None, &not_null, false),
            Value::Date(0, 0, 0, 0, 0, 0, 0)
        );
        // In a nullable column the same NULL stays NULL, and so does one in a NOT NULL column of
        // any other family: the rule belongs to the date family alone.
        assert_eq!(cell_value(None, &dt, true), Value::NULL);
        let text_not_null = MvCol {
            nullable: false,
            ..col("c", "varchar", "varchar(10)")
        };
        assert_eq!(cell_value(None, &text_not_null, false), Value::NULL);
        // One round of the rule: a real row is unaffected, only the zero date takes it.
        assert_eq!(
            cell_value(
                param_text(&Value::Date(2024, 2, 29, 23, 59, 58, 0), &not_null).as_deref(),
                &not_null,
                false
            ),
            Value::Date(2024, 2, 29, 23, 59, 58, 0)
        );
    }

    /// `Datum -> Value -> param_text -> cell_value -> Value -> Datum` is the identity, for every
    /// kind (the table of values mirrors `src/datum.rs`'s binlog round trip; the zero date is
    /// [zero_date_is_null_and_comes_back_for_not_null]'s, where NULL is the point).
    #[test]
    fn round_trip_every_kind() {
        let cases: Vec<(MvCol, Vec<Datum>)> = vec![
            (col("c", "int", "int"), vec![Datum::Int(-7), Datum::Int(0)]),
            (
                col("c", "bigint", "bigint unsigned"),
                vec![
                    Datum::Int(5),
                    Datum::Int(-1),
                    Datum::uint(i64::MAX as u64 + 1),
                    Datum::uint(u64::MAX),
                ],
            ),
            (
                col("c", "tinyint", "tinyint unsigned"),
                vec![Datum::Int(-1)],
            ),
            (
                col("c", "enum", "enum('a','b','c')"),
                vec![Datum::Bytes(Vec::new()), Datum::Bytes(b"a".to_vec())],
            ),
            (
                col("c", "set", "set('a','b','c')"),
                vec![Datum::Bytes(b"a,c".to_vec())],
            ),
            (
                col("c", "timestamp", "timestamp"),
                vec![Datum::Date(2023, 11, 14, 22, 13, 20, 0)],
            ),
            (
                col("c", "timestamp", "timestamp(3)"),
                vec![Datum::Date(2023, 11, 14, 22, 13, 20, 125_000)],
            ),
            (col("c", "bit", "bit(12)"), vec![Datum::uint(0x0abc)]),
            (col("c", "bit", "bit(64)"), vec![Datum::uint(u64::MAX)]),
            (
                col("c", "binary", "binary(4)"),
                vec![Datum::Bytes(vec![1, 2, 0, 0])],
            ),
            (
                col("c", "varchar", "varchar(10)"),
                vec![Datum::Bytes(b"x y".to_vec()), Datum::Bytes(Vec::new())],
            ),
            (
                col("c", "json", "json"),
                vec![Datum::Bytes(br#"{"a":1}"#.to_vec())],
            ),
            (
                col("c", "float", "float"),
                vec![Datum::Float(1.5f64.to_bits())],
            ),
            (
                col("c", "double", "double"),
                vec![Datum::Float((-2.25f64).to_bits())],
            ),
            (
                col("c", "datetime", "datetime(6)"),
                vec![Datum::Date(2024, 2, 29, 23, 59, 58, 1)],
            ),
            (
                col("c", "date", "date"),
                vec![Datum::Date(2024, 2, 29, 0, 0, 0, 0)],
            ),
            (
                col("c", "time", "time(6)"),
                vec![
                    Datum::Time(true, 34, 22, 59, 58, 990_000),
                    Datum::Time(false, 0, 1, 2, 3, 4),
                ],
            ),
            (
                col("c", "decimal", "decimal(10,2)"),
                vec![Datum::Bytes(b"-12.50".to_vec())],
            ),
            (col("c", "int", "int"), vec![Datum::Null]),
        ];
        for (c, values) in cases {
            for d in values {
                let v = d.to_value();
                let text = param_text(&v, &c).map(|s| s.into_owned());
                let back = cell_value(text.as_deref(), &c, c.nullable);
                assert_eq!(
                    Datum::from_value(back),
                    d,
                    "{} {d:?} went as {text:?} and came back as {v:?}",
                    c.column_type
                );
            }
        }
    }

    /// §0.6: PostgreSQL truncates an identifier at 63 bytes silently, so an index name that
    /// would not fit takes the hash fallback instead of becoming unfindable.
    #[test]
    fn index_name_fits_63_bytes() {
        assert_eq!(index_name("items", "lv_row"), "items_lv_row");
        assert_eq!(index_name("items", "lv_unit"), "items_lv_unit");
        assert_eq!(index_name("items", "lv_a1"), "items_lv_a1");
        assert_eq!(index_name("items", "lv_p2"), "items_lv_p2");
        // The table name itself fits, plus the shortest suffix: still the plain name.
        let exact = "t".repeat(63 - "_lv_row".len());
        assert_eq!(index_name(&exact, "lv_row"), format!("{exact}_lv_row"));
        // One byte over: the hash form, which fits and is stable for the same table.
        let over = "t".repeat(63 - "_lv_row".len() + 1);
        let n = index_name(&over, "lv_row");
        assert!(n.len() <= 63, "{n}");
        assert!(n.starts_with("_lv_") && n.ends_with("_lv_row"), "{n}");
        assert_eq!(n, index_name(&over, "lv_row"));
        // Every suffix T3 uses, on a name far beyond the cap.
        let far = "x".repeat(300);
        for s in ["lv_row", "lv_unit", "lv_a0", "lv_p11", "lv_a10_pk0"] {
            let n = index_name(&far, s);
            assert!(n.len() <= 63, "{s}: {n}");
            assert!(n.ends_with(&format!("_{s}")), "{s}: {n}");
        }
    }

    #[test]
    fn session_setup_lists_the_five_settings() {
        let s = session_setup(30, None);
        assert_eq!(s.len(), 5);
        assert_eq!(s[0], "SET TimeZone = 'UTC'");
        assert_eq!(s[1], "SET DateStyle = 'ISO'");
        assert_eq!(s[2], "SET bytea_output = 'hex'");
        assert_eq!(s[3], "SET extra_float_digits = 1");
        assert_eq!(s[4], "SET lock_timeout = '30s'");
        // The analogue of MySQL's `lock_wait_timeout` never waits zero seconds.
        assert_eq!(session_setup(0, None)[4], "SET lock_timeout = '1s'");
        // #416: the write session's last `SET lock_timeout` is the row-lock bound, in native
        // milliseconds, narrowing the general one for that session alone (the swap's own
        // `SET LOCAL` still wins inside its block).
        let s = session_setup(30, Some(std::time::Duration::from_millis(5_000)));
        assert_eq!(s.len(), 6);
        assert_eq!(s[4], "SET lock_timeout = '30s'");
        assert_eq!(s[5], "SET lock_timeout = '5000ms'");
    }

    fn layout(cols: Vec<MvCol>, n_visible: usize, unit_pos: Vec<usize>, primary: bool) -> Layout {
        let hidden: Vec<usize> = (n_visible..cols.len()).collect();
        Layout {
            cols,
            n_visible,
            hidden,
            unit_pos,
            primary,
            lineage: Vec::new(),
            epoch: Vec::new(),
            reads: Default::default(),
            identity: Vec::new(),
            partial: Vec::new(),
            key_budget: PG_KEY_BYTES,
            declared_unique: Vec::new(),
            unique_proof: Default::default(),
            decl_pk: None,
            union: None,
        }
    }

    #[test]
    fn owned_page_params_use_the_existing_key_binding() {
        let types = vec![
            col("_lv_u0", "bigint", "bigint"),
            col("_lv_u1", "varchar", "varchar(20)"),
            col("_lv_u2", "datetime", "datetime(6)"),
        ];
        let units = types
            .iter()
            .map(|c| {
                Expr::Identifier(crate::dialect::qident(
                    crate::dialect::Family::Postgres,
                    &c.name,
                ))
            })
            .collect::<Vec<_>>();
        let statement = follow::target_units(
            crate::dialect::Family::Postgres,
            "s",
            "items",
            &units,
            &units,
            true,
        );
        let after = vec![Datum::Int(5), Datum::Bytes(b"x".to_vec()), Datum::Null];
        let (sql, params) = pg_page(&statement, &units, Some(&after), &types, 64, None).unwrap();
        assert_eq!(
            params.iter().map(|p| p.0.as_deref()).collect::<Vec<_>>(),
            vec![Some("5"), Some("x")]
        );
        assert!(sql.contains("$1") && sql.contains("$2"), "{sql}");
        assert!(!sql.contains("$3"), "{sql}");

        let zero_date = vec![Datum::Int(5), Datum::Null, Datum::Date(0, 0, 0, 0, 0, 0, 0)];
        let (_, params) = pg_page(&statement, &units, Some(&zero_date), &types, 64, None).unwrap();
        assert_eq!(
            params.len(),
            1,
            "NULL and zero-date components bind as NULL"
        );
        assert!(pg_page(&statement, &units, Some(&after[..2]), &types, 64, None).is_err());
        let (first, empty) = pg_page(&statement, &units, None, &types, 64, None).unwrap();
        assert!(first.contains("LIMIT 64"), "{first}");
        assert!(empty.is_empty());
    }

    /// The units cursor's first statement: the table's distinct units, in the unit columns' own
    /// order, `LIMIT` a chunk, and NOTHING else — no open result set, no cursor on the server.
    /// The projection is `::text` and the grouping and the ordering are the RAW columns, which is
    /// what lets the walk ride the `_lv_unit` index instead of sorting the table as text.
    #[test]
    fn units_chunk_sql_first_chunk() {
        let l = layout(
            vec![
                col("note", "varchar", "varchar(20)"),
                col("_lv_u0", "bigint", "bigint"),
                col("_lv_u1", "varchar", "varchar(20)"),
            ],
            1,
            vec![1, 2],
            false,
        );
        let (sql, params) = units_chunk_sql(&l, "s", "items", None, 64);
        assert_eq!(
            sql,
            "SELECT (\"_lv_u0\")::text, (\"_lv_u1\")::text FROM \"s\".\"items\" WHERE TRUE \
             GROUP BY \"_lv_u0\", \"_lv_u1\" ORDER BY (\"_lv_u0\") NULLS LAST, \
             (\"_lv_u1\") NULLS LAST LIMIT 64"
        );
        assert!(
            params.is_empty(),
            "the first chunk binds nothing: {params:?}"
        );
    }

    /// The resume predicate, in the three shapes the walk takes: a full key (one OR term per
    /// column, the earlier columns equal), a key with a NULL in it (that column's `IS NULL` closes
    /// the prefix and opens no term of its own — nothing sorts after a NULL under `NULLS LAST`),
    /// and a key that is a strict prefix of the columns (every row equal on the whole prefix sorts
    /// after it, so the prefix itself is a term). Placeholders are numbered by first appearance,
    /// and a column's equal and greater tests share one parameter.
    #[test]
    fn keyset_after_closes_the_walk() {
        let l = layout(
            vec![
                col("note", "varchar", "varchar(20)"),
                col("_lv_u0", "bigint", "bigint"),
                col("_lv_u1", "varchar", "varchar(20)"),
            ],
            1,
            vec![1, 2],
            false,
        );
        let (cols, types) = unit_cols(&l, &l.unit_pos);
        let key = |ds: &[Datum]| ds.iter().cloned().collect::<Key>();

        let (f, p) = keyset_after(
            &cols,
            &key(&[Datum::Int(5), Datum::Bytes(b"x".to_vec())]),
            &types,
        );
        assert_eq!(
            f,
            "(((\"_lv_u0\") > $1 OR (\"_lv_u0\") IS NULL) \
             OR ((\"_lv_u0\") = $1 AND ((\"_lv_u1\") > $2 OR (\"_lv_u1\") IS NULL)))"
        );
        assert_eq!(
            p.iter().map(|s| s.as_deref()).collect::<Vec<_>>(),
            vec![Some("5"), Some("x")]
        );

        let (f, p) = keyset_after(
            &cols,
            &key(&[Datum::Null, Datum::Bytes(b"x".to_vec())]),
            &types,
        );
        assert_eq!(
            f,
            "((\"_lv_u0\") IS NULL AND ((\"_lv_u1\") > $1 OR (\"_lv_u1\") IS NULL))"
        );
        assert_eq!(
            p.iter().map(|s| s.as_deref()).collect::<Vec<_>>(),
            vec![Some("x")]
        );

        let (f, p) = keyset_after(&cols, &key(&[Datum::Int(7)]), &types);
        assert_eq!(
            f,
            "(((\"_lv_u0\") > $1 OR (\"_lv_u0\") IS NULL) OR (\"_lv_u0\") = $1)"
        );
        assert_eq!(
            p.iter().map(|s| s.as_deref()).collect::<Vec<_>>(),
            vec![Some("7")]
        );

        // One unit column, the shape of the common `GROUP BY g`: no prefix term (the key is the
        // whole unit), and one parameter for the one column.
        let one = layout(
            vec![
                col("note", "varchar", "varchar(20)"),
                col("_lv_u0", "int", "int"),
            ],
            1,
            vec![1],
            true,
        );
        let (cols, types) = unit_cols(&one, &one.unit_pos);
        let (f, p) = keyset_after(&cols, &key(&[Datum::Int(-3)]), &types);
        assert_eq!(f, "((\"_lv_u0\") > $1 OR (\"_lv_u0\") IS NULL)");
        assert_eq!(
            p.iter().map(|s| s.as_deref()).collect::<Vec<_>>(),
            vec![Some("-3")]
        );
    }

    /// The PostgreSQL DDL of one build (T3.2): the target's own types, `NOT NULL` exactly where
    /// the MySQL DDL puts it, one statement per index of the layout's set named `<table>_lv_*`,
    /// and the marker as its own `COMMENT ON TABLE` - the whole thing one batch.
    #[test]
    fn create_table_sql_pg() {
        let mut l = layout(
            vec![
                col("id", "bigint", "bigint"),
                col("amount", "decimal", "decimal(10,2)"),
                col("_lv_u0", "int", "int"),
            ],
            2,
            vec![2],
            false,
        );
        l.identity = vec![0];
        let expected = [
            "CREATE TABLE \"s\".\"items__lv_new\" (",
            "  \"id\" bigint NULL,",
            "  \"amount\" numeric(10,2) NULL,",
            "  \"_lv_u0\" integer NULL",
            ");",
            "CREATE UNIQUE INDEX \"items__lv_new_lv_row\" ON \"s\".\"items__lv_new\" (\"id\");",
            "CREATE INDEX \"items__lv_new_lv_unit\" ON \"s\".\"items__lv_new\" (\"_lv_u0\");",
            "COMMENT ON TABLE \"s\".\"items__lv_new\" IS 'lazyview:v1 view=items def=7';",
        ]
        .join("\n");
        assert_eq!(
            create_table_sql(
                &l,
                "s",
                "items__lv_new",
                Some(&crate::target::marker("items", 7))
            ),
            expected
        );
        // A primary layout: the NOT NULLs sit on the unit columns, inline as the PRIMARY KEY, and
        // no `_lv_unit` index duplicates it.
        let mut p = layout(
            vec![col("g", "int", "int"), col("n", "bigint", "bigint")],
            2,
            vec![0],
            true,
        );
        p.identity = vec![0];
        let sql = create_table_sql(&p, "s", "t", None);
        assert!(sql.contains("\"g\" integer NOT NULL"), "{sql}");
        assert!(sql.contains("PRIMARY KEY (\"g\")"), "{sql}");
        assert!(
            !sql.contains("_lv_unit") && !sql.contains("COMMENT ON"),
            "{sql}"
        );
        // Nothing MySQL travelled with them.
        for absent in [
            "ENGINE",
            "CHARSET",
            "CHARACTER SET",
            "COLLATE",
            "INVISIBLE",
            "USING BTREE",
        ] {
            assert!(!sql.contains(absent), "{absent}: {sql}");
        }
        // `layout_matches` compares the map's spelling with `format_type`'s, name exactly.
        let existing = vec![
            ("id".to_string(), "bigint".to_string()),
            ("amount".to_string(), "numeric(10,2)".to_string()),
            ("_lv_u0".to_string(), "integer".to_string()),
        ];
        assert!(layout_matches(&l, &existing), "{existing:?}");
        assert!(
            !layout_matches(
                &l,
                &[
                    ("Id".to_string(), "bigint".to_string()),
                    existing[1].clone(),
                    existing[2].clone()
                ]
            ),
            "PG preserves the case of a quoted name"
        );
        assert!(
            !layout_matches(
                &l,
                &[
                    existing[0].clone(),
                    ("amount".to_string(), "numeric".to_string()),
                    existing[2].clone()
                ]
            ),
            "a dropped scale is a real difference"
        );
    }

    /// The same ruling as the MySQL family's `a_declared_key_is_written_in_the_order_it_was_declared`:
    /// the declared order reaches the inline `PRIMARY KEY` of the shadow's `CREATE TABLE`, the NOT
    /// NULLs stay on the key's columns (a SET, not an order), and the name `ADD CONSTRAINT` gave the
    /// key is recorded, never rendered — this family's key keeps the name the server computes for the
    /// table and the swap renames (`{table}_pkey`, then `{view}_lv_new_pkey`), which is what
    /// `is_engine_key` owns and `index_set` reads back by `pg_index.indisprimary`, never by a name.
    #[test]
    fn a_declared_key_is_written_in_the_order_it_was_declared() {
        let mut l = layout(
            vec![col("a", "int", "int"), col("b", "int", "int")],
            2,
            vec![0, 1],
            true,
        );
        l.identity = vec![0, 1];
        assert!(
            create_table_sql(&l, "s", "t", None).contains("PRIMARY KEY (\"a\", \"b\")"),
            "with no declaration the key keeps the unit order"
        );
        l.decl_pk = Some(crate::mv::DeclPk {
            pos: vec![1, 0],
            name: Some("pk_t".to_string()),
        });
        let sql = create_table_sql(&l, "s", "t", None);
        assert!(sql.contains("PRIMARY KEY (\"b\", \"a\")"), "{sql}");
        assert!(!sql.contains("PRIMARY KEY (\"a\", \"b\")"), "{sql}");
        assert!(
            !sql.contains("pk_t") && !sql.contains("CONSTRAINT"),
            "the declared name is recorded for `/stats`, never rendered into the DDL: {sql}"
        );
        for c in ["\"a\" integer NOT NULL", "\"b\" integer NOT NULL"] {
            assert!(sql.contains(c), "{c} of {sql}");
        }
        // One key, one structure: the unit index is the key, and `_lv_row` is not needed beside it.
        assert!(
            !sql.contains("_lv_unit") && !sql.contains("_lv_row"),
            "a reordered key is still the key: {sql}"
        );
        // The `ON CONFLICT` the writers build reads the same key: the identity columns, whichever
        // order the key is written in (PostgreSQL accepts the constraint's columns in any order that
        // covers it — the integration gate proves it on a real server, reordered).
        let r = row_index(&l, &KeyPlan::for_layout(&l, Kind::Postgres));
        assert!(
            matches!(r, Some(RowIndex::Primary)),
            "the row key is the key itself: {r:?}"
        );
    }

    /// The names the DDL emits are the capped ones of [`index_name`], for every suffix a view's
    /// index set uses (`_lv_row`, `_lv_unit`, `_lv_a<k>`, `_lv_p<k>`): PostgreSQL truncates an
    /// identifier at 63 bytes silently, so a name that would not fit takes the hash form.
    #[test]
    fn index_names_and_63_byte_cap() {
        let mut l = layout(
            vec![col("k", "int", "int"), col("u", "int", "int")],
            1,
            vec![0, 1],
            false,
        );
        l.identity = vec![0];
        l.partial = vec![vec![1]];
        let far = "x".repeat(300);
        let sql = create_table_sql(&l, "s", &far, None);
        let mut emitted = 0;
        for line in sql
            .lines()
            .filter(|l| l.starts_with("CREATE INDEX") || l.starts_with("CREATE UNIQUE INDEX"))
        {
            let name = line.split('"').nth(1).unwrap_or_default().to_string();
            assert!(name.len() <= 63, "{name}");
            assert!(name.starts_with("_lv_"), "{name}");
            emitted += 1;
        }
        assert_eq!(emitted, 3, "{sql}");
        // A short table name keeps the readable form: the table in front of the suffix.
        let sql = create_table_sql(&l, "s", "items", None);
        // `_lv_p0` is the k-th partial set of the layout, not its first column.
        for (unique, suffix) in [(true, "lv_row"), (false, "lv_unit"), (false, "lv_p0")] {
            assert!(
                sql.contains(&format!(
                    "CREATE {}INDEX \"items_{suffix}\" ON",
                    if unique { "UNIQUE " } else { "" }
                )),
                "{sql}"
            );
        }
    }

    /// The marker is its own statement, quoted the PostgreSQL way, and a long key never travels
    /// with a MySQL prefix: what needs one to fit InnoDB is not indexed here at all (T3.2).
    #[test]
    fn marker_statement_and_prefix() {
        let l = layout(vec![col("k", "int", "int")], 1, vec![], false);
        let sql = create_table_sql(&l, "s", "t", Some("lazyview:v1 view=a%20b%27c%25 def=1"));
        assert!(
            sql.ends_with("COMMENT ON TABLE \"s\".\"t\" IS 'lazyview:v1 view=a%20b%27c%25 def=1';"),
            "{sql}"
        );
        // A quote in the comment is doubled, as in the MySQL form.
        let sql = create_table_sql(&l, "s", "t", Some("it's"));
        assert!(sql.ends_with("IS 'it''s';"), "{sql}");
        // An unsized string column: the MySQL family indexes it by a prefix, PostgreSQL does not
        // index it, and no `(n)` appears in its DDL.
        let mut l = layout(
            vec![col("s", "varchar", "varchar(4000)")],
            1,
            vec![0],
            false,
        );
        l.identity = vec![0];
        let mysql = crate::target::create_table_sql(Kind::Mysql, &l, "s", "t", None);
        assert!(mysql.contains("`s`("), "{mysql}");
        let sql = create_table_sql(&l, "s", "t", None);
        assert!(!sql.contains("_lv_"), "{sql}");
        assert!(!sql.contains("(4000)"), "{sql}");
    }

    /// One `pg_index` row of `table`, for the bucketing tests. `primary` is what the catalog's
    /// `indisprimary` says, so a test that cares about it says so rather than letting a name decide.
    fn row(table: &str, name: &str, cols: &[&str]) -> IndexRow {
        IndexRow {
            table: table.into(),
            name: name.into(),
            unique: false,
            invalid: false,
            primary: false,
            cols: cols.iter().map(|c| c.to_string()).collect(),
        }
    }

    /// The same for a row the catalog reports as the table's key.
    fn prow(table: &str, name: &str, cols: &[&str]) -> IndexRow {
        IndexRow {
            primary: true,
            ..row(table, name, cols)
        }
    }

    /// Two views of one target whose `AS` names differ only by ASCII case ask for their tables in
    /// ONE read. The read itself is exact (`t.relname = ANY($2)`), so both tables come back; how the
    /// fold buckets them decides what each view's reconcile believes. Bucketing case-insensitively
    /// (the first shape of this code) picked the bucket by `HashMap` iteration order, so one of the
    /// two views got the OTHER table's indexes and its own list stayed empty — and an empty list is
    /// read as "my table carries no indexes", which sends the pass to build indexes that are there
    /// already and makes the drift witness see every one of them gone. `orders` and `Orders` are two
    /// DIFFERENT tables in this family, which quotes every identifier it creates: each list must hold
    /// exactly its own.
    #[test]
    fn names_differing_only_by_case_are_two_tables() {
        let rows = vec![
            prow("orders", "orders_pkey", &["id"]),
            row("orders", "hm_total", &["total"]),
            prow("Orders", "Orders_pkey", &["id"]),
            row("Orders", "hm_n", &["n"]),
        ];
        let got = fold_index_rows(&["orders".to_string(), "Orders".to_string()], rows);
        let mut keys: Vec<&str> = got.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec!["Orders", "orders"],
            "every name the caller asked for has an entry"
        );
        for (spelling, own, other) in [
            ("orders", vec!["orders_pkey", "hm_total"], "hm_n"),
            ("Orders", vec!["Orders_pkey", "hm_n"], "hm_total"),
        ] {
            let mine = &got[spelling];
            assert_eq!(
                mine.iter().map(|a| a.name.as_str()).collect::<Vec<_>>(),
                own,
                "{spelling} must carry its OWN indexes and nobody else's"
            );
            assert!(
                !mine.iter().any(|a| a.name == other),
                "{spelling} was given the index {other} of the table that differs from it by case \
                 alone: {mine:?}"
            );
        }
        // The key of the mixed-case table is its own, read from `pg_index` and not from a name test:
        // `{table}_pkey` of a table named `Orders` is exactly the shape an operator's index could
        // have, and this family has to tell them apart by the catalog's `indisprimary`.
        assert!(
            got["Orders"]
                .iter()
                .any(|a| a.name == "Orders_pkey" && a.primary),
            "{:?}",
            got["Orders"]
        );
    }

    /// A table nobody asked for contributes nothing, and a requested table the server does not report
    /// keeps an EMPTY entry — the caller reads that as "no indexes there" and converges it, which is
    /// what the periodic pass of a whole target depends on.
    #[test]
    fn the_fold_answers_only_what_was_asked_for() {
        let got = fold_index_rows(
            &["a".to_string(), "b".to_string()],
            vec![row("a", "a_pkey", &["id"]), row("c", "hm_x", &["x"])],
        );
        assert_eq!(got["a"].len(), 1);
        assert!(
            got["b"].is_empty(),
            "a requested table the server does not report has an entry, and it is empty: {:?}",
            got["b"]
        );
        assert_eq!(
            got.keys().collect::<Vec<_>>().len(),
            2,
            "the table nobody asked for brings no bucket: {got:?}"
        );
    }

    /// The map's spelling is `format_type`'s for every kind the planner sizes (T3.3): a pair that
    /// disagrees is a bug in the map, not in the comparison.
    #[test]
    fn format_type_agrees_with_the_map() {
        for (data_type, column_type, ty) in [
            ("tinyint", "tinyint(1)", "smallint"),
            ("smallint", "smallint unsigned", "integer"),
            ("int", "int unsigned", "bigint"),
            ("bigint", "bigint unsigned", "numeric(20,0)"),
            ("decimal", "decimal(10,2)", "numeric(10,2)"),
            ("float", "float", "real"),
            ("double", "double", "double precision"),
            ("date", "date", "date"),
            ("datetime", "datetime(6)", "timestamp(6)"),
            ("timestamp", "timestamp(3)", "timestamp(3) with time zone"),
            ("time", "time(6)", "text"),
            ("json", "json", "jsonb"),
            ("blob", "blob", "bytea"),
            ("varchar", "varchar(64)", "text"),
        ] {
            let c = col("c", data_type, column_type);
            assert_eq!(pg_type(&c), ty, "{column_type}");
            assert!(
                layout_matches(
                    &layout(vec![c.clone()], 1, vec![], false),
                    &[(c.name.clone(), ty.to_string())]
                ),
                "{column_type} does not match its own type"
            );
        }
    }

    /// The upsert names the row key as its conflict target and sets every column, the key columns
    /// too (T4.1); with no row key the same statement is the plain INSERT of a build (T4.7).
    #[test]
    fn upsert_pg_names_the_row_key() {
        let mut l = layout(
            vec![
                col("id", "bigint", "bigint"),
                col("amount", "decimal", "decimal(10,2)"),
                col("_lv_u0", "int", "int"),
            ],
            2,
            vec![2],
            false,
        );
        l.identity = vec![0];
        assert_eq!(l.row_key_for(Kind::Postgres), Some(&[0][..]));
        assert_eq!(
            insert_sql("s", "items", &l, 2, Some(&[0][..])),
            "INSERT INTO \"s\".\"items\" (\"id\",\"amount\",\"_lv_u0\") \
             VALUES ($1,$2,$3),($4,$5,$6) \
             ON CONFLICT (\"id\") DO UPDATE SET \"amount\" = EXCLUDED.\"amount\", \
             \"_lv_u0\" = EXCLUDED.\"_lv_u0\", \"id\" = EXCLUDED.\"id\""
        );
        // No row key: the plain multi-row INSERT of `fill`, no `ON CONFLICT` at all.
        let plain = insert_sql("s", "items", &l, 1, None);
        assert!(!plain.contains("ON CONFLICT"), "{plain}");
        assert_eq!(
            plain,
            "INSERT INTO \"s\".\"items\" (\"id\",\"amount\",\"_lv_u0\") VALUES ($1,$2,$3)"
        );
        // A two-column row key is the conflict target and is set column by column; the `$n` run
        // continues across rows, which is the order the writer binds its values in.
        let two = insert_sql("s", "items", &l, 2, Some(&[0, 1][..]));
        assert!(
            two.contains("ON CONFLICT (\"id\", \"amount\")")
                && two.contains("\"id\" = EXCLUDED.\"id\", \"amount\" = EXCLUDED.\"amount\"")
                && two.contains("VALUES ($1,$2,$3),($4,$5,$6) ON CONFLICT"),
            "{two}"
        );
    }

    /// The swap is one block (T4.6): `BEGIN`, its own `lock_timeout`, the live table renamed away
    /// only when it exists, the shadow's indexes renamed to the base table's names in the same
    /// transaction (D7), and the `DROP TABLE IF EXISTS` of both MySQL edge cases.
    #[test]
    fn swap_statement_block() {
        let renames = vec![
            "ALTER INDEX \"s\".\"items__lv_new_lv_row\" RENAME TO \"items_lv_row\"".to_string(),
            "ALTER INDEX \"s\".\"items__lv_new_lv_unit\" RENAME TO \"items_lv_unit\"".to_string(),
        ];
        let expected = [
            "BEGIN;",
            "SET LOCAL lock_timeout = '5s';",
            "ALTER TABLE \"s\".\"items\" RENAME TO \"items__lv_old\";",
            "DROP TABLE IF EXISTS \"s\".\"items__lv_old\";",
            "ALTER TABLE \"s\".\"items__lv_new\" RENAME TO \"items\";",
            "ALTER INDEX \"s\".\"items__lv_new_lv_row\" RENAME TO \"items_lv_row\";",
            "ALTER INDEX \"s\".\"items__lv_new_lv_unit\" RENAME TO \"items_lv_unit\";",
            "COMMIT;",
        ]
        .join("\n");
        assert_eq!(swap_block("s", "items", true, &renames, 5), expected);
        // A first build has no live table to rename away, and its `__lv_old` was never there.
        let first = swap_block("s", "items", false, &[], 5);
        assert!(!first.contains("RENAME TO \"items__lv_old\""), "{first}");
        assert_eq!(first.matches("DROP TABLE IF EXISTS").count(), 2, "{first}");
        assert!(
            first.starts_with("BEGIN;") && first.ends_with("COMMIT;"),
            "{first}"
        );
        // The lock wait is the caller's setting, not a second hardcoded 5 s (N-01).
        assert!(
            swap_block("s", "items", true, &[], 1).contains("SET LOCAL lock_timeout = '1s';"),
            "swap_block must use the caller's lock wait"
        );
        // The catalog's names become the base table's, under the 63-byte cap and under its
        // `definition_hash` fallback alike; a name that is not the view's is left alone.
        let found = vec![
            "items_lv_row".to_string(),
            "_lv_0123456789abcdef_lv_a0".to_string(),
            "other".to_string(),
        ];
        let r = index_renames("s", "items", &found);
        assert_eq!(r.len(), 2, "{r:?}");
        assert_eq!(
            r[0],
            "ALTER INDEX \"s\".\"items_lv_row\" RENAME TO \"items_lv_row\""
        );
        assert_eq!(
            r[1],
            "ALTER INDEX \"s\".\"_lv_0123456789abcdef_lv_a0\" RENAME TO \"items_lv_a0\""
        );
    }

    /// The `$n` filter of T4.2: integer runs as `BETWEEN` / `IN` literals with no parameter at all,
    /// several keys as one row-value `IN` list numbered in statement order, one key as
    /// `((expr)) = $n`, and a component that binds as NULL - a SQL NULL or the zero date (D5) - as
    /// an `IS NULL` literal, never as a `= NULL` that could match nothing.
    #[test]
    fn unit_filter_pg_forms() {
        let cols: Vec<String> = vec!["\"_lv_u0\"".into(), "\"_lv_u1\"".into()];
        let id = col("_lv_u0", "bigint", "bigint");
        let day = col("_lv_u1", "date", "date");
        let ts = col("_lv_u1", "datetime", "datetime(6)");
        let types: Vec<&MvCol> = vec![&id, &day];
        let ints = UnitChunk::Ints(vec![1, 2, 3, 4, 9, 10]);
        let (f, p) = filter_bind(&ints, &cols, &[], &types, 1);
        assert_eq!(
            f,
            "((\"_lv_u0\") BETWEEN 1 AND 4 OR (\"_lv_u0\") IN (9,10))"
        );
        assert!(p.is_empty(), "{p:?}");

        let keys = UnitChunk::Keys(vec![
            vec![Datum::Int(1), Datum::Date(2024, 2, 29, 0, 0, 0, 0)].into_boxed_slice(),
            vec![Datum::Int(2), Datum::Date(2024, 2, 29, 0, 0, 0, 0)].into_boxed_slice(),
        ]);
        let (f, p) = filter_bind(&keys, &cols, &[], &types, 1);
        assert_eq!(f, "((\"_lv_u0\"), (\"_lv_u1\")) IN (($1,$2),($3,$4))");
        assert_eq!(
            p,
            vec![
                Some("1".into()),
                Some("2024-02-29".into()),
                Some("2".into()),
                Some("2024-02-29".into())
            ]
        );

        let types: Vec<&MvCol> = vec![&id, &ts];
        let one = UnitChunk::Keys(vec![vec![
            Datum::Int(7),
            Datum::Date(2020, 1, 2, 3, 4, 5, 6),
        ]
        .into_boxed_slice()]);
        let (f, p) = filter_bind(&one, &cols, &[], &types, 1);
        assert_eq!(f, "((\"_lv_u0\") = $1 AND (\"_lv_u1\") = $2)");
        assert_eq!(
            p,
            vec![Some("7".into()), Some("2020-01-02 03:04:05.000006".into())]
        );

        // A NULL component and a zero date both bind as the NULL the target stores: `IS NULL`.
        let nulls = UnitChunk::Keys(vec![
            vec![Datum::Null, Datum::Date(0, 0, 0, 0, 0, 0, 0)].into_boxed_slice()
        ]);
        let (f, p) = filter_bind(&nulls, &cols, &[], &types, 1);
        assert_eq!(f, "((\"_lv_u0\") IS NULL AND (\"_lv_u1\") IS NULL)");
        assert!(p.is_empty(), "{p:?}");

        // A partial unit key constrains only its own positions.
        let part = UnitChunk::partial(
            vec![0],
            UnitChunk::Keys(vec![vec![Datum::Int(5)].into_boxed_slice()]),
        );
        let (f, p) = filter_bind(&part, &cols, &[], &types, 1);
        assert_eq!(f, "((\"_lv_u0\") = $1)");
        assert_eq!(p, vec![Some("5".into())]);

        // The dispatcher's arm names no columns, so every position is the map's `text` fallback
        // (D2) and the parameters are its text forms.
        let (f, p) = unit_filter(&one, &cols, &[]);
        assert_eq!(f, "((\"_lv_u0\") = $1 AND (\"_lv_u1\") = $2)");
        assert_eq!(
            p,
            vec![
                Value::Bytes(b"7".to_vec()),
                Value::Bytes(b"2020-01-02 03:04:05.000006".to_vec())
            ]
        );
    }

    /// The keyless delete of #399 puts the unit filter AND the whole-row match of two values in
    /// one statement, so the second filter has to number after the first: one `$n` is one
    /// parameter to the server, with one type, and reusing a number is the
    /// `operator does not exist: bigint = text` that left a chunk retrying forever.
    #[test]
    fn composed_filters_number_their_parameters_once() {
        let unit = col("_lv_u0", "text", "text");
        let n = col("n", "bigint", "bigint");
        let s = col("s", "varchar", "varchar(10)");
        let unit_cols: Vec<String> = vec!["\"_lv_u0\"".into()];
        let all_cols: Vec<String> = vec!["\"n\"".into(), "\"s\"".into(), "\"_lv_u0\"".into()];
        let types: Vec<&MvCol> = vec![&n, &s, &unit];
        let (assist, mut bound) = filter_bind(
            &UnitChunk::Keys(vec![vec![Datum::Bytes(b"a".to_vec())].into_boxed_slice()]),
            &unit_cols,
            &[],
            &[&unit],
            1,
        );
        assert_eq!(assist, "((\"_lv_u0\") = $1)");
        let mut parts: Vec<String> = Vec::new();
        for i in 1..=2i64 {
            let (e, ep) = filter_bind(
                &UnitChunk::Keys(vec![vec![
                    Datum::Int(i),
                    Datum::Bytes(b"x".to_vec()),
                    Datum::Bytes(b"a".to_vec()),
                ]
                .into_boxed_slice()]),
                &all_cols,
                &[],
                &types,
                bound.len() + 1,
            );
            parts.push(format!("({e})"));
            bound.extend(ep);
        }
        assert_eq!(
            parts.join(" OR "),
            "(((\"n\") = $2 AND (\"s\") = $3 AND (\"_lv_u0\") = $4)) OR \
             (((\"n\") = $5 AND (\"s\") = $6 AND (\"_lv_u0\") = $7))"
        );
        assert_eq!(bound.len(), 7, "one parameter per value and column, once");
    }

    /// The keyless move of #650 finds the row to rewrite the way [`delete_rows_exact`] finds a
    /// surplus copy: the unit filter ANDed with the whole-row match, one `$n` per value, numbered
    /// after the first filter. For the shapes a declared UNIQUE can sit on: a NULL component is the
    /// `IS NULL` literal (a NULL bound as a parameter matches nothing, and the old row would stay
    /// while its new copy is inserted beside it), and a jsonb column compares to an untyped
    /// parameter by jsonb equality — the `CAST(? AS JSON)` the MySQL family's session needs has no
    /// place here.
    #[test]
    fn a_keyless_move_matches_a_null_and_a_json_row() {
        let unit = col("_lv_u0", "bigint", "bigint");
        let code = col("code", "varchar", "varchar(16)");
        let part = col("part", "int", "int");
        let note = col("note", "text", "text");
        let meta = col("meta", "json", "json");
        let unit_cols: Vec<String> = vec!["\"_lv_u0\"".into()];
        let (assist, mut bound) = filter_bind(
            &UnitChunk::Keys(vec![vec![Datum::Int(1)].into_boxed_slice()]),
            &unit_cols,
            &[],
            &[&unit],
            1,
        );
        assert_eq!(assist, "((\"_lv_u0\") = $1)", "the unit filter of #331");
        let all_cols: Vec<String> = ["\"code\"", "\"part\"", "\"note\"", "\"meta\""]
            .iter()
            .map(|c| c.to_string())
            .collect();
        let types: Vec<&MvCol> = vec![&code, &part, &note, &meta];
        let (e, ep) = filter_bind(
            &UnitChunk::Keys(vec![vec![
                Datum::Bytes(b"c1".to_vec()),
                Datum::Int(1),
                Datum::Null,
                Datum::Bytes(br#"{"a":1,"b":[2,3]}"#.to_vec()),
            ]
            .into_boxed_slice()]),
            &all_cols,
            &[],
            &types,
            bound.len() + 1,
        );
        assert_eq!(
            e,
            "((\"code\") = $2 AND (\"part\") = $3 AND (\"note\") IS NULL AND (\"meta\") = $4)"
        );
        assert_eq!(
            ep,
            vec![
                Some("c1".into()),
                Some("1".into()),
                Some(r#"{"a":1,"b":[2,3]}"#.into())
            ],
            "one parameter per value, none for the NULL"
        );
        bound.extend(ep);
        assert_eq!(
            bound.len(),
            4,
            "the whole-row match numbers after the unit filter, once"
        );
        assert!(!e.contains("CAST("), "jsonb compares untyped: {e}");
    }

    #[test]
    fn fence_statement_forms() {
        // T5.2: the fence sends the MySQL pair in PG dress — terminate on a fresh
        // connection, then poll `pg_stat_activity` until the backend is gone, with the
        // same "still listed" error shape as `kill_and_wait` so `settle_zombies` and the
        // `lost && began` rule read it unchanged.
        assert_eq!(super::TERMINATE_SQL, "SELECT pg_terminate_backend($1)");
        assert_eq!(
            super::LISTED_SQL,
            "SELECT 1 FROM pg_stat_activity WHERE pid = $1"
        );
        let msg = format!(
            "connection {} still listed {:?} after pg_terminate_backend",
            4242,
            crate::supervisor::FENCE_WAIT
        );
        assert_eq!(
            msg,
            "connection 4242 still listed 5s after pg_terminate_backend"
        );
    }

    /// The width / prefix rule of [`key_part`], one column per family the type map can land a key
    /// column in. The positive side: a declared string or binary column keeps its OWN declared
    /// length (the cap is the budget, reached only by an unsized `text`/`bytea`), a numeric travels
    /// its 40 digits unprefixed, and the fixed types are taken whole. The negative side, which is
    /// the rule's point: the types MySQL forbids a `col(n)` prefix on - `enum`, `set`, `TIME`, and
    /// a type lazyview does not know - are no key part at all, so they can neither be prefixed on
    /// the MySQL shadow table (ERROR 1089) nor indexed here (T3.2 stores no prefix).
    /// [`KeyPart::full_bytes`] is the question the planner asks of each part: `None` is what leaves
    /// a layout with no unique row key.
    #[test]
    fn key_part_families_and_the_prefix_rule() {
        let cases: &[(&str, &str, &str, KeyPart)] = &[
            // The string family: `len` is the column's own declared length, capped at the budget.
            (
                "c_varchar32",
                "varchar",
                "varchar(32)",
                KeyPart::Str {
                    len: 32,
                    per_char: 4,
                    must_prefix: true,
                },
            ),
            (
                "c_varchar_wide",
                "varchar",
                "varchar(4000)",
                KeyPart::Str {
                    len: PG_TEXT_CHARS,
                    per_char: 4,
                    must_prefix: true,
                },
            ),
            (
                "c_text_unsized",
                "text",
                "text",
                KeyPart::Str {
                    len: PG_TEXT_CHARS,
                    per_char: 4,
                    must_prefix: true,
                },
            ),
            // The binary family: one byte per character, the same cap and the same prefix rule.
            (
                "c_varbinary16",
                "varbinary",
                "varbinary(16)",
                KeyPart::Str {
                    len: 16,
                    per_char: 1,
                    must_prefix: true,
                },
            ),
            (
                "c_blob",
                "blob",
                "blob",
                KeyPart::Str {
                    len: PG_TEXT_CHARS,
                    per_char: 1,
                    must_prefix: true,
                },
            ),
            // Whole parts: the group keys a row key is built from.
            ("c_int", "int", "int(11)", KeyPart::Fixed(4)),
            ("c_bigint", "bigint", "bigint(20)", KeyPart::Fixed(8)),
            ("c_date", "date", "date", KeyPart::Fixed(4)),
            ("c_datetime6", "datetime", "datetime(6)", KeyPart::Fixed(8)),
            (
                "c_decimal",
                "decimal",
                "decimal(20,4)",
                KeyPart::Str {
                    len: 40,
                    per_char: 4,
                    must_prefix: false,
                },
            ),
            // No key part: `text` here, but a prefix of these is ERROR 1089 in MySQL and a
            // PostgreSQL b-tree holds no prefix, so the column cannot be a key at all.
            ("c_enum", "enum", "enum('a','b')", KeyPart::None),
            ("c_set", "set", "set('a','b','c')", KeyPart::None),
            ("c_time", "time", "time(6)", KeyPart::None),
            ("c_unknown", "geometry", "geometry", KeyPart::None),
        ];
        for (name, dt, ct, want) in cases {
            let got = key_part(&col(name, dt, ct));
            assert_eq!(&got, want, "{name}: {dt} {ct}");
            assert_eq!(
                got.full_bytes().is_some(),
                matches!(
                    want,
                    KeyPart::Fixed(_)
                        | KeyPart::Str {
                            must_prefix: false,
                            ..
                        }
                ),
                "{name}: {dt} {ct} indexable whole"
            );
        }
    }

    /// The two forms of [`converge_indexes`] (#819), pinned with no server: the statements each one
    /// sends, in what order, and what a statement that met its lock bound costs it. The concurrent
    /// form is the LIVE table's, where readers are the reason for the wait; the plain form is the
    /// SHADOW table's, which has no readers and pays for none of it. The statement text is the whole
    /// fix, so it is pinned here rather than only in an engine suite: a rewrite that quietly puts
    /// `CONCURRENTLY` back on a first build — or takes it off the live table — dies in this test.
    #[tokio::test]
    async fn the_two_index_forms_send_their_own_statements() {
        use crate::target::decls::IndexWait;

        fn want(name: &str, parts: &str, unique: bool) -> crate::target::decls::Wanted {
            crate::target::decls::Wanted {
                name: name.into(),
                declared: name.into(),
                stmts: vec![],
                cols: vec![name.into()],
                parts: parts.into(),
                unique,
                fulltext: false,
            }
        }

        /// Every statement the pass sent, and the wait it meets: `parked` makes each `CREATE` die at
        /// the session's lock bound — the error `is_mdl_wait` reads as the server's 55P03 — which is
        /// what a stranger's older snapshot does to a `CREATE INDEX CONCURRENTLY`.
        #[derive(Default)]
        struct Sent {
            ddl: std::sync::Mutex<Vec<String>>,
            parked: bool,
        }

        impl IndexServer for Sent {
            async fn index_ddl(&self, sql: &str) -> Result<()> {
                self.ddl.lock().unwrap().push(sql.to_string());
                if self.parked && sql.starts_with("CREATE ") {
                    return Err(crate::target::SwapLockWait {
                        per_try_s: 1,
                        tries: 1,
                    }
                    .into());
                }
                Ok(())
            }

            /// A `CREATE … CONCURRENTLY` that was sent and gave up left its INVALID index behind; a
            /// plain build that failed left nothing at all.
            async fn invalid_index_on(&self, _: &str, _: &str, name: &str) -> Result<bool> {
                Ok(self
                    .ddl
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| s.starts_with("CREATE ") && s.contains(&format!("\"{name}\" ON"))))
            }

            async fn index_wait_holder(
                &self,
                _: &str,
                _: &str,
                _: bool,
            ) -> Result<Option<(i32, Option<i64>)>> {
                Ok(Some((4711, Some(120))))
            }

            /// The table carries what this fake accepted: every `CREATE` it was sent, by name — the
            /// answer a duplicate ADD re-reads when the server says the name is already here (#809).
            async fn current_index_set(
                &self,
                _: &str,
                _: &str,
            ) -> Result<Vec<crate::target::decls::Actual>> {
                Ok(self
                    .ddl
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|s| {
                        let start = s.find('"')? + 1;
                        let end = start + s[start..].find('"')?;
                        Some(crate::target::decls::Actual {
                            name: s[start..end].to_string(),
                            cols: Vec::new(),
                            unique: s.starts_with("CREATE UNIQUE "),
                            fulltext: false,
                            invalid: false,
                            primary: false,
                        })
                    })
                    .collect())
            }
        }

        let adds = vec![
            want("i_total", "\"total\"", false),
            want("u_dup", "\"n\"", true),
        ];
        let drops = vec!["i_gone".to_string()];

        // (a) the live table: every statement online, and nothing left unswept when one gives up.
        let s = Sent::default();
        converge_indexes(
            &s,
            "sc",
            "item_totals",
            &drops,
            &adds,
            IndexForm::Concurrently,
        )
        .await
        .unwrap();
        assert_eq!(
            &*s.ddl.lock().unwrap(),
            &[
                "DROP INDEX CONCURRENTLY IF EXISTS \"sc\".\"i_gone\"".to_string(),
                "CREATE INDEX CONCURRENTLY \"i_total\" ON \"sc\".\"item_totals\" (\"total\")"
                    .to_string(),
                "CREATE UNIQUE INDEX CONCURRENTLY \"u_dup\" ON \"sc\".\"item_totals\" (\"n\")"
                    .to_string(),
            ],
            "the live table's statements: drops then adds, each one CONCURRENTLY"
        );

        let s = Sent {
            parked: true,
            ..Default::default()
        };
        let e = converge_indexes(&s, "sc", "item_totals", &[], &adds, IndexForm::Concurrently)
            .await
            .unwrap_err();
        assert!(
            e.downcast_ref::<IndexWait>().is_some(),
            "a concurrent build that met its lock bound must carry its `IndexWait`, the pass's cue \
             to pause this index and name what it waited for: {e:#}"
        );
        assert!(
            s.ddl
                .lock()
                .unwrap()
                .iter()
                .any(|d| d == "DROP INDEX CONCURRENTLY IF EXISTS \"sc\".\"i_total\""),
            "the INVALID index the abandoned concurrent build left goes at once: {:?}",
            s.ddl.lock().unwrap()
        );

        // (b) the shadow table of a build: the same plan in the plain words, and a bound it meets is
        // the BUILD's failure (the engine retries it), not an index the engine pauses.
        let s = Sent::default();
        let refused = converge_indexes(&s, "sc", "item_totals", &drops, &adds, IndexForm::Plain)
            .await
            .unwrap();
        assert!(refused.is_empty(), "nothing was refused: {refused:?}");
        assert_eq!(
            &*s.ddl.lock().unwrap(),
            &[
                "DROP INDEX IF EXISTS \"sc\".\"i_gone\"".to_string(),
                "CREATE INDEX \"i_total\" ON \"sc\".\"item_totals\" (\"total\")".to_string(),
                "CREATE UNIQUE INDEX \"u_dup\" ON \"sc\".\"item_totals\" (\"n\")".to_string(),
            ],
            "the shadow table's statements: the same names, the same order, no CONCURRENTLY \
             anywhere (#819: a table nobody has read yet waits for no stranger's snapshot)"
        );

        let s = Sent {
            parked: true,
            ..Default::default()
        };
        let e = converge_indexes(&s, "sc", "item_totals", &[], &adds, IndexForm::Plain)
            .await
            .unwrap_err();
        assert!(
            e.downcast_ref::<IndexWait>().is_none(),
            "the plain form waits for no snapshot and so names no one to wait for: {e:#}"
        );
        assert_eq!(
            &*s.ddl.lock().unwrap(),
            &["CREATE INDEX \"i_total\" ON \"sc\".\"item_totals\" (\"total\")".to_string()],
            "a plain build that met its bound is one statement and an error: no `IndexWait` for the \
             engine to pause on, and no sweep of a leftover a plain build never leaves"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// The SQL audit (task_e8ea84d243ab, 2026-12-10): live legs for the statements of this module.
// The unit tests above prove the rendered SQL; the engine legs (`targets_pg_*`, the PG legs of
// `tests/indexes.rs`, the chaos target resets) prove the paths the engine drives. These legs
// close the rest — the statements no engine leg reaches today (the index reconcile and its
// INVALID sweep, `hand_made`, the ownership marker, the materialized read's two filters, the
// keyless surplus delete, the fence) — and pin the engine-driven ones directly against a
// server, one statement family per leg, so a rewrite that breaks a statement on one supported
// major fails where it is owned instead of surfacing in an engine suite ten minutes later.
//
// They live here (not in `tests/`) because every statement they run is private to this module,
// exactly like the TLS legs of `connect` — and they share its gating: the servers of
// `LAZYVIEW_TEST_PG_DSNS` (CI `integration-pg`), skip-quietly without them, panic with
// `LAZYVIEW_TEST_REQUIRE_PG=1` (`crate::livetest`). Teardown runs BEFORE the assertions (the
// pgsrc convention: a red leaves no objects on a shared server).
// The issue #786 proof, in two files apart from `mod live`: the legs a build of `origin/main` can
// run too (so the backend count is genuinely red there — see their headers) and the legs only a
// build that keeps its backends has. Same gating, same harness, same servers.
#[cfg(all(test, feature = "service"))]
mod pool_live;
#[cfg(all(test, feature = "service"))]
mod pool_red;

// ---------------------------------------------------------------------------------------------
#[cfg(all(test, feature = "service"))]
mod live {
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use super::*;
    use crate::livetest::{servers, Db, Server};

    fn mvc(name: &str, data_type: &str, column_type: &str) -> MvCol {
        MvCol {
            name: name.into(),
            src_name: name.into(),
            column_type: column_type.into(),
            data_type: data_type.into(),
            charset: None,
            collation: None,
            nullable: true,
        }
    }

    /// [`mvc`] with `NOT NULL`: what a row-key column must be — its unique index implies it
    /// (the live identity probe of the pgsrc legs read the same implication).
    fn mvc_nn(name: &str, data_type: &str, column_type: &str) -> MvCol {
        MvCol {
            nullable: false,
            ..mvc(name, data_type, column_type)
        }
    }

    /// The unit-keyed layout of the build/swap leg: `id`/`v` plus one hidden lineage column and
    /// a partial unit set, so the table carries named secondary indexes for the swap to rename.
    /// The identity is the integer `id`: a whole `text` column does not fit a PostgreSQL key
    /// (`KeyPart::full_bytes` is `None` for it), and an identity that cannot be keyed plans NO
    /// row index at all — which `has_row_index` answers `true` for ("rows are refreshed by
    /// deleting whole units"), so an unkeyable identity would pin nothing. The integer identity
    /// gives the built table a real unique row index (the `true` branch), the keyless variant
    /// below pins the `None`-arm `true`, and the plain table the searched-and-not-found `false`.
    fn layout_full() -> Layout {
        Layout {
            cols: vec![
                mvc_nn("id", "integer", "int"),
                mvc("v", "text", "text"),
                mvc("_lv_a1_pk0", "integer", "int"),
            ],
            n_visible: 2,
            hidden: vec![2],
            unit_pos: vec![0],
            primary: false,
            lineage: vec![vec![2]],
            epoch: vec![],
            reads: Default::default(),
            identity: vec![0],
            partial: vec![vec![0]],
            key_budget: PG_KEY_BYTES,
            declared_unique: Vec::new(),
            unique_proof: Default::default(),
            decl_pk: None,
            union: None,
        }
    }

    fn txt(v: &Value) -> String {
        match v {
            Value::NULL => "NULL".to_string(),
            Value::Int(i) => i.to_string(),
            Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
            other => format!("{other:?}"),
        }
    }

    fn k(datums: impl IntoIterator<Item = Datum>) -> Key {
        datums.into_iter().collect()
    }

    fn wanted(
        name: &str,
        parts: &str,
        unique: bool,
        cols: &[&str],
    ) -> crate::target::decls::Wanted {
        crate::target::decls::Wanted {
            name: name.into(),
            declared: name.into(),
            stmts: vec![],
            cols: cols.iter().map(|c| c.to_string()).collect(),
            parts: parts.into(),
            unique,
            fulltext: false,
        }
    }

    /// A fresh [`PgConn`] on the leg's DSN (the write pool's own connect: session settings,
    /// `pg_backend_pid()`, the server's version and the target floor included, T1.4).
    async fn conn(server: &Server) -> PgConn {
        PgConn::connect_target(&server.dsn, 0, None, Duration::from_secs(30))
            .await
            .unwrap()
    }

    /// Collect the bounded batches for a live assertion without making the target return one
    /// uncapped result. The production callers use the same batch sink.
    async fn read_all(
        c: &PgConn,
        schema: &str,
        table: &str,
        layout: &Layout,
        filter: MvFilter<'_>,
        batch: usize,
        metrics: &Metrics,
    ) -> Result<UnitSet> {
        let mut out = UnitSet::default();
        let mut sink = |batch: UnitSet| {
            out.extend(batch);
            Ok::<(), anyhow::Error>(())
        };
        c.read_materialized(schema, table, layout, filter, batch, metrics, &mut sink)
            .await?;
        Ok(out)
    }

    struct CountedRead {
        units: UnitSet,
        peak: usize,
        batches: usize,
        rows: usize,
        statements: u64,
    }

    /// The counted two-size proof: the sink sees each batch before it is folded into the result,
    /// so `peak` is the target read's own held-unit bound, not the caller's final set size.
    async fn read_counted(
        c: &PgConn,
        schema: &str,
        table: &str,
        layout: &Layout,
        filter: MvFilter<'_>,
        batch: usize,
        metrics: &Metrics,
    ) -> Result<CountedRead> {
        let mut out = UnitSet::default();
        let mut peak = 0usize;
        let mut batches = 0usize;
        let mut sink = |batch: UnitSet| {
            peak = peak.max(batch.len());
            batches += 1;
            out.extend(batch);
            Ok::<(), anyhow::Error>(())
        };
        let before = Metrics::get(&metrics.mv_queries);
        let rows = c
            .read_materialized(schema, table, layout, filter, batch, metrics, &mut sink)
            .await?;
        let statements = Metrics::get(&metrics.mv_queries) - before;
        Ok(CountedRead {
            units: out,
            peak,
            batches,
            rows,
            statements,
        })
    }

    /// A write pool for a leg: `Endpoint::new`'s shape with the two numbers a leg has no reason to
    /// argue with — 4 backends (no leg here holds more than two at once) and the MySQL pool's own
    /// [`INACTIVE_TTL`](crate::supervisor::INACTIVE_TTL), 30 s. The gauges are the leg's own: these
    /// legs prove sessions and pids, not `/metrics`.
    fn pool_for(server: &Server, row_lock_wait: Option<Duration>) -> Arc<PgPool> {
        PgPool::new(
            server.dsn.clone(),
            0,
            row_lock_wait,
            4,
            Duration::from_secs(30),
            Arc::new(Metrics::default()),
            Arc::new(PoolGauges::new("write", "postgres").owns_connections()),
        )
    }

    /// Every dedicated backend the pool hands out really carries the session of
    /// [`session_setup`] and its own `pg_backend_pid()` (T1.4/T5.1): the settings answer from
    /// the backend itself, and the pid names exactly that backend in `pg_stat_activity`.
    #[tokio::test]
    async fn pool_backends_carry_the_session_and_their_pid() {
        let Some(servers) =
            servers("target::postgres::live::pool_backends_carry_the_session_and_their_pid")
        else {
            return;
        };
        for server in &servers {
            let pool = pool_for(server, None);
            let p = pool.conn().await.unwrap();
            let tz: String = p
                .client
                .query_one("SELECT current_setting('TimeZone')", &[])
                .await
                .unwrap()
                .try_get::<_, String>(0)
                .context("reading TimeZone")
                .unwrap();
            let bytea: String = p
                .client
                .query_one("SELECT current_setting('bytea_output')", &[])
                .await
                .unwrap()
                .try_get::<_, String>(0)
                .context("reading bytea_output")
                .unwrap();
            let lock: String = p
                .client
                .query_one("SELECT current_setting('lock_timeout')", &[])
                .await
                .unwrap()
                .try_get::<_, String>(0)
                .context("reading lock_timeout")
                .unwrap();
            let admin = Db::new(server, "tgt_sess").await.unwrap();
            // The fence's existence probe for exactly this pid (`LISTED_SQL`'s shape), and the
            // pool's `disconnect` under a live checkout: it closes what is parked and moves the
            // generation, so THIS backend — still held by the leg, not parked — is closed when the
            // leg ends instead of being taken back for the next write (#786).
            let listed = admin
                .rows(&format!(
                    "SELECT 'x' FROM pg_stat_activity WHERE pid = {}",
                    p.pid
                ))
                .await
                .unwrap();
            pool.disconnect();
            admin.cleanup().await;
            let f = &server.flavor;
            assert_eq!(tz, "UTC", "{f}: TimeZone");
            assert_eq!(bytea, "hex", "{f}: bytea_output");
            assert_eq!(
                lock, "1s",
                "{f}: lock_timeout (the `max(1)` of `session_setup`)"
            );
            assert!(p.pid > 0, "{f}: pg_backend_pid() read at connect");
            assert_eq!(listed.len(), 1, "{f}: the backend is listed while it lives");
            // #416: the write pool that carries the row-lock bound really carries it — the
            // backend's own answer, read from `pg_settings` in the GUC's base unit (ms), so the
            // server's display formatting cannot move the assertion. `lock_wait_s` was 0 here, so
            // without the second `SET` of `session_setup` this session would answer 1000 ms (the
            // `max(1)` seconds bound above): the row-lock bound has to WIN for this session.
            let bound_pool = pool_for(server, Some(Duration::from_millis(5_000)));
            let bound_conn = bound_pool.conn().await.unwrap();
            let row = bound_conn
                .client
                .query_one(
                    "SELECT setting, unit FROM pg_settings WHERE name = 'lock_timeout'",
                    &[],
                )
                .await
                .unwrap();
            // Read as the guard's PGR rule asks — `try_get` into an `Option<String>`, so a column
            // that is not the text this test expects, or a NULL `unit`, is an Err the assertion
            // prints instead of a panic (#667's two panics were exactly this read).
            let got = (
                row.try_get::<_, Option<String>>(0)
                    .map_err(|e| format!("{f}: pg_settings.setting: {e}")),
                row.try_get::<_, Option<String>>(1)
                    .map_err(|e| format!("{f}: pg_settings.unit: {e}")),
            );
            drop(row);
            bound_pool.disconnect();
            assert_eq!(
                got,
                (Ok(Some("5000".to_string())), Ok(Some("ms".to_string()))),
                "{f}: the #416 row-lock bound of the write session, as `pg_settings` answers it"
            );
        }
    }

    /// What the #416 bound DOES, on the family whose server bounds a row-lock wait at nothing
    /// (PostgreSQL has no `innodb_lock_wait_timeout`): a write of the session that carries
    /// `row_lock_wait` meets a row a foreign transaction holds and the SERVER refuses it at the
    /// bound — SQLSTATE 55P03 — and [`crate::target::is_lock_wait_timeout`] calls that contention,
    /// which is exactly what keeps the write out of `Lag::failures`
    /// (`engine::lag::met_row_lock_bound`) instead of marching a busy target to a down
    /// report, its state row's `error` and its exclusion from the refresh's targets.
    ///
    /// The assertion is the ANSWER itself: with the session's second `SET lock_timeout` gone, the
    /// statement would not return at all and this test would not finish (which is the frozen flush
    /// of #416, quoted in `reg_one_lag_retry_per_target_at_a_time`). The bound is 1 s, so the 30 s
    /// table-lock bound of [`session_setup`] cannot explain the answer either.
    #[tokio::test]
    async fn a_held_row_answers_the_write_at_the_bound() {
        let Some(servers) =
            servers("target::postgres::live::a_held_row_answers_the_write_at_the_bound")
        else {
            return;
        };
        for server in &servers {
            let f = &server.flavor;
            let db = Db::new(server, "tgt_lwb").await.unwrap();
            let s = db.schema.clone();
            // Schema-qualified, like every table of this module: `Db::new` creates the schema the
            // run cleans up, it does not point the session's search_path at it.
            db.exec(&[
                &format!("CREATE TABLE {s}.gated (id integer PRIMARY KEY, v text)"),
                &format!("INSERT INTO {s}.gated VALUES (1, 'x')"),
            ])
            .await
            .unwrap();
            // The holder: a real transaction that has the row locked and stays open — the premise
            // the MySQL leg of `reg_one_lag_retry_per_target_at_a_time` sets the same way.
            let holders = pool_for(server, None);
            let h = holders.conn().await.unwrap();
            // Two statements, never one: a simple query of several statements commits its implicit
            // transaction when it ends, which would release the row before the write arrives.
            h.client.batch_execute("BEGIN").await.unwrap();
            h.client
                .batch_execute(&format!("UPDATE {s}.gated SET v = 'held' WHERE id = 1"))
                .await
                .unwrap();
            // The writer: a backend of the pool that carries the bound.
            let pool = pool_for(server, Some(Duration::from_millis(1_000)));
            let w = pool.conn().await.unwrap();
            let r = w
                .client
                .execute(
                    &format!("UPDATE {s}.gated SET v = 'written' WHERE id = 1"),
                    &[],
                )
                .await;
            // Everything released before the assertions (and before `cleanup`): a red here must not
            // leave a row locked or a schema held on a server the next flavor shares.
            drop(w);
            pool.disconnect();
            drop(h);
            holders.disconnect();
            db.cleanup().await;
            let e = anyhow::Error::new(r.expect_err(&format!(
                "{f}: a write whose row another transaction holds must ANSWER at the \
                     bound, not wait it out"
            )));
            assert!(
                crate::target::is_lock_wait_timeout(&e),
                "{f}: the refused write is the server answering at the row-lock bound (55P03), \
                 the contention the engine retries and never counts against its target: {e:#}"
            );
        }
    }

    /// The catalog probes of the build and the resume check, against a table the module's own
    /// DDL built: [`create_shadow`] (the whole [`create_table_sql`] batch), [`PgConn::table_marker`],
    /// [`PgConn::table_kind`], [`PgConn::table_columns`], [`PgConn::has_row_index`], the index
    /// names the swap renames ([`index_renames`] through [`PgConn::swap`]), and [`PgConn::drop_table`].
    #[tokio::test]
    async fn catalog_probes_read_a_built_table() {
        let Some(servers) = servers("target::postgres::live::catalog_probes_read_a_built_table")
        else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "tgt_probe").await.unwrap();
            let s = db.schema.clone();
            let c = conn(server).await;
            let layout = layout_full();
            let marker = format!("{MARKER_PREFIX}audit-probe");
            // The build's own statements: shadow, then swap (the no-live-table arm first).
            let shadow = c
                .create_shadow(&s, "aud_m", &layout, &marker)
                .await
                .unwrap();
            assert_eq!(shadow, "aud_m__lv_new");
            let marker_shadow = c.table_marker(&s, &shadow).await.unwrap();
            let kinds_shadow = c.table_kind(&s, &shadow).await.unwrap();
            let before: Vec<String> = c
                .index_set(&s, &shadow)
                .await
                .unwrap()
                .into_iter()
                .map(|a| a.name)
                .collect();
            // A swap with no shadow at all is `Ok(())` (the interrupted-build arm).
            c.swap(&s, "aud_absent", &marker, 1).await.unwrap();
            c.swap(&s, "aud_m", &marker, 5).await.unwrap();
            // And a second build over the live table (the `live` arm: rename-replace + renames).
            c.create_shadow(&s, "aud_m", &layout, &marker)
                .await
                .unwrap();
            c.swap(&s, "aud_m", &marker, 5).await.unwrap();
            let kinds = c.table_kind(&s, "aud_m").await.unwrap();
            let marker_live = c.table_marker(&s, "aud_m").await.unwrap();
            let after: Vec<String> = c
                .index_set(&s, "aud_m")
                .await
                .unwrap()
                .into_iter()
                .map(|a| a.name)
                .collect();
            let columns = c.table_columns(&s, "aud_m").await.unwrap();
            let row_index = c.has_row_index(&s, "aud_m", &layout).await.unwrap();
            let keyless_layout = Layout {
                identity: vec![],
                ..layout_full()
            };
            let no_index_needed = c.has_row_index(&s, "aud_m", &keyless_layout).await.unwrap();
            // The other relkind arms + the columns of a hand table (dropped and added columns).
            // The view and the materialized view sit on their OWN base table: `aud_m` must be
            // droppable by `drop_table` (no `CASCADE` — that is the statement under test), so no
            // object of the leg may depend on it.
            db.exec(&[
                &format!("CREATE TABLE {s}.aud_vs (id integer)"),
                &format!("CREATE VIEW {s}.aud_v AS SELECT id FROM {s}.aud_vs"),
                &format!("CREATE MATERIALIZED VIEW {s}.aud_mv AS SELECT id FROM {s}.aud_vs"),
                &format!("CREATE TABLE {s}.aud_plain (id integer, w text, gone text)"),
                &format!("CREATE INDEX aud_plain_w ON {s}.aud_plain (w)"),
            ])
            .await
            .unwrap();
            let view_kind = c.table_kind(&s, "aud_v").await.unwrap();
            let matview_kind = c.table_kind(&s, "aud_mv").await.unwrap();
            let index_kind = c.table_kind(&s, "aud_plain_w").await.unwrap();
            let missing_kind = c.table_kind(&s, "aud_nope").await.unwrap();
            let plain_columns = c.table_columns(&s, "aud_plain").await.unwrap();
            db.exec(&[
                &format!("ALTER TABLE {s}.aud_plain DROP COLUMN gone"),
                &format!("ALTER TABLE {s}.aud_plain ADD COLUMN added double precision"),
            ])
            .await
            .unwrap();
            let plain_after = c.table_columns(&s, "aud_plain").await.unwrap();
            let no_row_index = c.has_row_index(&s, "aud_plain", &layout).await.unwrap();
            // Teardown, then assert.
            c.drop_table(&s, "aud_m", &marker).await.unwrap();
            let dropped = c.table_kind(&s, "aud_m").await.unwrap();
            c.drop_table(&s, "aud_m", &marker).await.unwrap(); // idempotent (`IF EXISTS`)
            drop(c);
            db.cleanup().await;
            let f = &server.flavor;
            assert_eq!(
                kinds_shadow.as_deref(),
                Some("BASE TABLE"),
                "{f}: shadow kind"
            );
            assert_eq!(
                marker_shadow.as_deref(),
                Some(marker.as_str()),
                "{f}: shadow marker"
            );
            assert_eq!(kinds.as_deref(), Some("BASE TABLE"), "{f}: live kind");
            assert_eq!(
                marker_live.as_deref(),
                Some(marker.as_str()),
                "{f}: marker survives the rename"
            );
            assert!(!before.is_empty(), "{f}: the batch built named indexes");
            assert!(
                before.iter().all(|n| n.starts_with("aud_m__lv_new_lv_")),
                "{f}: shadow indexes are named `<shadow>_lv_*`, got {before:?}"
            );
            // The swap renamed them all (D7): same set, base table in front, none shadow-prefixed.
            let expected: Vec<String> = before
                .iter()
                .map(|n| n.replacen("aud_m__lv_new_", "aud_m_", 1))
                .collect();
            assert_eq!(after, expected, "{f}: index names after the swap");
            assert_eq!(
                columns,
                vec![
                    ("id".to_string(), "integer".to_string()),
                    ("v".to_string(), "text".to_string()),
                    ("_lv_a1_pk0".to_string(), "integer".to_string()),
                ],
                "{f}: table_columns (visible and hidden, in attnum order)"
            );
            assert!(row_index, "{f}: the built table has its unique row index");
            assert!(no_index_needed, "{f}: a keyless layout needs no index");
            assert!(!no_row_index, "{f}: a plain table has no row index to find");
            assert_eq!(view_kind.as_deref(), Some("VIEW"), "{f}: relkind v");
            assert_eq!(
                matview_kind.as_deref(),
                Some("MATERIALIZED VIEW"),
                "{f}: relkind m"
            );
            assert_eq!(
                index_kind, None,
                "{f}: an index is nothing lazyview manages"
            );
            assert_eq!(missing_kind, None, "{f}: no table is not a table");
            assert_eq!(
                plain_columns,
                vec![
                    ("id".to_string(), "integer".to_string()),
                    ("w".to_string(), "text".to_string()),
                    ("gone".to_string(), "text".to_string()),
                ],
                "{f}: format_type of every column"
            );
            assert_eq!(
                plain_after,
                vec![
                    ("id".to_string(), "integer".to_string()),
                    ("w".to_string(), "text".to_string()),
                    ("added".to_string(), "double precision".to_string()),
                ],
                "{f}: the dropped column is out (attisdropped), the added one in"
            );
            assert_eq!(dropped, None, "{f}: drop_table removed the table");
        }
    }

    /// #661 on a PostgreSQL target: the hand-over of a value the write layer cannot see, on the
    /// only table that can show it. A target table lazyview creates itself carries the database's
    /// default (deterministic) collation, so `'cafe'` and `'café'` are two values there and the
    /// chunk never meets a refusal — the leg belongs here, where the table is hand-made: `code`
    /// under a NONDETERMINISTIC ICU collation (`und-u-ks-level1`: `'café'`, `'cafe'` and `'CAFE'`
    /// are one value), a UNIQUE index over it, and the UNIQUE index the rows are upserted by.
    ///
    /// Two rows change in one chunk and the taker is written first, which is what no order the
    /// client computes can prevent: an accent-insensitive equality is not one it can see. The
    /// seam is `crate::metrics::Metrics::mv_writes_deferred` beside `mv_queries`: the chunk the
    /// target accepts is ONE statement and costs no deferral at all; the refused one completes in
    /// TWO statements (the accepted row of the refused batch, then the flush's re-send of the row
    /// that waited) and parks ONE write; a value nothing in the chunk frees answers with the
    /// server's own refusal and writes nothing. RED before #661: the 23505 of the first leg is the
    /// chunk's error, its table keeps the old rows, and the second leg counts a deferral that
    /// could not exist.
    #[tokio::test]
    async fn write_tx_defers_a_23505_and_keeps_the_chunk() {
        let Some(servers) =
            servers("target::postgres::live::write_tx_defers_a_23505_and_keeps_the_chunk")
        else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "tgt_d").await.unwrap();
            let s = db.schema.clone();
            let f = &server.flavor;
            // The collation of the issue's PostgreSQL side. A server that cannot make one has no
            // shape left for this leg (its UNIQUE would never refuse an accent-only change), and
            // the leg says so instead of passing on nothing.
            let nd = db
                .exec(&[&format!(
                    "CREATE COLLATION {s}.nd (provider = icu, locale = 'und-u-ks-level1', \
                     deterministic = false)"
                )])
                .await;
            if let Err(e) = nd {
                // The harness shape of a skip (`SKIP <full test name>: <why>`, what `servers` above
                // writes for a missing server): the CI step that runs this leg by name refuses that
                // line, so a server without a nondeterministic collation is a RED leg and never a
                // green that ran no statement (.github/workflows/ci.yml, "target-side live SQL leg").
                println!(
                    "SKIP target::postgres::live::write_tx_defers_a_23505_and_keeps_the_chunk: \
                     {f} — no nondeterministic collation on this server: {e:#}"
                );
                db.cleanup().await;
                continue;
            }
            let mut c = conn(server).await;
            let w = c.write_opts(Kind::Postgres, 1000, 1 << 20).await.unwrap();
            let keyed = Layout {
                cols: vec![
                    mvc_nn("id", "integer", "int"),
                    mvc_nn("code", "text", "text"),
                ],
                n_visible: 2,
                hidden: vec![],
                unit_pos: vec![0],
                primary: false,
                lineage: vec![],
                epoch: vec![],
                reads: Default::default(),
                identity: vec![0],
                partial: vec![],
                key_budget: PG_KEY_BYTES,
                // The declared UNIQUE, as `diff` and the writers see it: the row whose value moves
                // is written by the upsert, and the refusal names this index.
                declared_unique: vec![crate::mv::UniqueCols {
                    name: "wd_u_code".into(),
                    pos: vec![1],
                }],
                unique_proof: Default::default(),
                decl_pk: None,
                union: None,
            };
            for t in ["wd", "we"] {
                db.exec(&[
                    &format!(
                        "CREATE TABLE {s}.{t} (id integer NOT NULL, code text COLLATE {s}.nd NOT \
                         NULL)"
                    ),
                    &format!("CREATE UNIQUE INDEX {t}_pkey ON {s}.{t} (id)"),
                    &format!("CREATE UNIQUE INDEX {t}_u_code ON {s}.{t} (code)"),
                ])
                .await
                .unwrap();
            }
            db.exec(&[
                &format!("INSERT INTO {s}.wd VALUES (1,'x'),(2,'caf\u{e9}')"),
                &format!("INSERT INTO {s}.we VALUES (1,'x'),(2,'zulu')"),
            ])
            .await
            .unwrap();

            // One chunk, two changed rows, the taker first: row 1 takes `'cafe'`, the value row 2
            // gives up for `'tea'`. The plan writes them in this order because its own comparison
            // of `'caf\u{e9}'` and `'cafe'` says they are different values.
            let hand_over = || Diff {
                changed: vec![k([Datum::Int(1)]), k([Datum::Int(2)])],
                by_unit: false,
                delete_keys: vec![],
                delete_vanished: vec![],
                delete_rows: vec![],
                deleted_rows: 0,
                updated_rows: 0,
                unchanged_rows: 0,
                inserts: vec![
                    vec![Value::Int(1), Value::Bytes(b"cafe".to_vec())],
                    vec![Value::Int(2), Value::Bytes(b"tea".to_vec())],
                ],
                inserts_new: vec![],
                ..Default::default()
            };

            // (a) the refused chunk: it converges, and it costs one write that waited.
            let m = Metrics::default();
            let began = AtomicBool::new(false);
            let d0 = m.snapshot();
            let applied = c
                .write_tx(
                    &s,
                    "wd",
                    &keyed,
                    &hand_over(),
                    &w,
                    &m,
                    &began,
                    crate::mv::Gate::OPEN,
                )
                .await
                .unwrap();
            assert_eq!(
                applied.inserted, 2,
                "{f}: the chunk reports the rows it declares written — the table's own rows below \
                 are the proof that both of them were"
            );
            let d = m.snapshot().since(&d0);
            assert_eq!(
                d.mv_writes_deferred, 1,
                "{f}: exactly the row the target refused waited, once"
            );
            assert_eq!(
                d.mv_queries, 2,
                "{f}: the accepted row of the refused batch and the flush's re-send of the row \
                 that waited; the refused statements are not counted"
            );
            assert_eq!(
                view_rows(&db, &s, "wd").await.unwrap(),
                vec![
                    vec!["1".to_string(), "cafe".to_string()],
                    vec!["2".to_string(), "tea".to_string()],
                ],
                "{f}: the accent-equal value moved from row 2 to row 1",
            );

            // (b) the same chunk where nothing is equal but bytes: the target accepts the batch,
            // and the deferral is not in the bill at all (owner rule: nothing per row).
            let m = Metrics::default();
            let d0 = m.snapshot();
            c.write_tx(
                &s,
                "we",
                &keyed,
                &hand_over(),
                &w,
                &m,
                &began,
                crate::mv::Gate::OPEN,
            )
            .await
            .unwrap();
            let d = m.snapshot().since(&d0);
            assert_eq!(
                d.mv_queries, 1,
                "{f}: one upsert statement for the accepted chunk"
            );
            assert_eq!(
                d.mv_writes_deferred, 0,
                "{f}: a chunk the target accepts pays nothing for the possibility of a refusal"
            );
            assert_eq!(
                view_rows(&db, &s, "we").await.unwrap(),
                vec![
                    vec!["1".to_string(), "cafe".to_string()],
                    vec!["2".to_string(), "tea".to_string()],
                ],
                "{f}: the accepted chunk wrote both rows",
            );

            // (c) a value NOTHING in the chunk frees: the write waits, the flush writes nothing,
            // and the target's own refusal answers, as it did before #661 (the engine retires the
            // index with the one ERROR; `Diff::explain` attaches the cycle the plan named).
            db.exec(&[
                &format!("TRUNCATE {s}.wd"),
                &format!("INSERT INTO {s}.wd VALUES (1,'x'),(2,'caf\u{e9}')"),
            ])
            .await
            .unwrap();
            let m = Metrics::default();
            let d0 = m.snapshot();
            let takes_only = Diff {
                inserts: vec![vec![Value::Int(1), Value::Bytes(b"cafe".to_vec())]],
                changed: vec![k([Datum::Int(1)])],
                ..Default::default()
            };
            let e = c
                .write_tx(
                    &s,
                    "wd",
                    &keyed,
                    &takes_only,
                    &w,
                    &m,
                    &began,
                    crate::mv::Gate::OPEN,
                )
                .await
                .expect_err("the server must keep refusing a value no write frees");
            let e = format!("{e:#}");
            assert!(
                e.contains("wd_u_code") && e.contains("duplicate key"),
                "{f}: the chunk must answer with the target's own refusal, it says {e}"
            );
            let d = m.snapshot().since(&d0);
            assert_eq!(
                d.mv_queries, 0,
                "{f}: no statement of the refused chunk completed"
            );
            assert_eq!(
                d.mv_writes_deferred, 2,
                "{f}: the write waited once in the chunk and once in the pass that gave up"
            );
            assert_eq!(
                view_rows(&db, &s, "wd").await.unwrap(),
                vec![
                    vec!["1".to_string(), "x".to_string()],
                    vec!["2".to_string(), "caf\u{e9}".to_string()],
                ],
                "{f}: the chunk that failed wrote nothing (each PostgreSQL statement is its own \
                 transaction)",
            );
            drop(c);
            db.cleanup().await;
        }
    }

    /// The table's rows as text, by `id` — read through the harness's own connection, so a wrong
    /// column type is an assertion line and never a panic.
    async fn view_rows(db: &Db, schema: &str, table: &str) -> Result<Vec<Vec<String>>> {
        let rows = db
            .client
            .query(
                &format!("SELECT id::text, code FROM {schema}.{table} ORDER BY id"),
                &[],
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            let mut values = Vec::with_capacity(2);
            for (i, column) in ["id", "code"].iter().enumerate() {
                let value = r
                    .try_get::<_, Option<String>>(i)
                    .with_context(|| format!("reading `{column}` of `{schema}.{table}`"))?;
                values.push(value.unwrap_or_default());
            }
            out.push(values);
        }
        Ok(out)
    }

    /// The rebuild's carry read ([`PgConn::hand_made`]): everything on the table that is neither
    /// an engine key nor owned by lazyview is the operator's, and every shape lazyview cannot
    /// render back carries its `why` (INVALID, hash, partial, expression, a column the new
    /// layout lacks).
    #[tokio::test]
    async fn hand_made_indexes_are_classified() {
        let Some(servers) = servers("target::postgres::live::hand_made_indexes_are_classified")
        else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "tgt_hand").await.unwrap();
            let s = db.schema.clone();
            db.exec(&[
                &format!("CREATE TABLE {s}.hm (id integer PRIMARY KEY, v text, w text)"),
                &format!("CREATE INDEX hm_btree ON {s}.hm (v)"),
                &format!("CREATE UNIQUE INDEX hm_uni ON {s}.hm (id, w)"),
                &format!("CREATE INDEX hm_hash ON {s}.hm USING hash (w)"),
                &format!("CREATE INDEX hm_part ON {s}.hm (v) WHERE v IS NOT NULL"),
                &format!("CREATE INDEX hm_expr ON {s}.hm ((id + 1))"),
                // An engine-key name on a table this layout does not own: skipped like the real one.
                &format!("CREATE INDEX hm_lv_row ON {s}.hm (w)"),
            ])
            .await
            .unwrap();
            let c = conn(server).await;
            let cols: Vec<String> = ["id", "v", "w"].iter().map(|c| c.to_string()).collect();
            let all = c.hand_made(&s, "hm", &[], &cols).await.unwrap();
            let owned: Vec<String> = vec!["hm_uni".to_string()];
            let with_owned = c.hand_made(&s, "hm", &owned, &cols).await.unwrap();
            let narrow = c
                .hand_made(&s, "hm", &[], &["id".to_string()])
                .await
                .unwrap();
            drop(c);
            db.cleanup().await;
            let f = &server.flavor;
            let by = |n: &str| all.iter().find(|h| h.name == n).cloned();
            assert!(
                !all.iter().any(|h| h.name == "hm_lv_row"),
                "{f}: an engine key is never carried"
            );
            assert_eq!(
                by("hm_btree").unwrap().why,
                None,
                "{f}: a plain b-tree carries"
            );
            let uni = by("hm_uni").unwrap();
            assert!(
                uni.unique && uni.cols == ["id", "w"],
                "{f}: unique carried with its columns"
            );
            assert_eq!(
                by("hm_hash").unwrap().why.as_deref(),
                Some("hash index"),
                "{f}: hash cannot render back"
            );
            assert!(
                by("hm_part")
                    .unwrap()
                    .why
                    .as_deref()
                    .unwrap()
                    .contains("partial"),
                "{f}: a partial index is refused by name"
            );
            assert!(
                by("hm_expr")
                    .unwrap()
                    .why
                    .as_deref()
                    .unwrap()
                    .contains("expression"),
                "{f}: an expression index is refused by name"
            );
            assert!(
                !with_owned.iter().any(|h| h.name == "hm_uni"),
                "{f}: an owned name is skipped"
            );
            assert!(
                narrow
                    .iter()
                    .find(|h| h.name == "hm_btree")
                    .unwrap()
                    .why
                    .as_deref()
                    .unwrap()
                    .contains("does not exist"),
                "{f}: a column the new layout lacks names itself"
            );
        }
    }

    /// The declared-index reconcile ([`PgConn::converge_declarations`] with
    /// `CREATE/DROP INDEX CONCURRENTLY`): a refused `UNIQUE` build (23505 on duplicated data)
    /// records its [`crate::target::decls::Refusal`] and leaves NO INVALID leftover behind
    /// ([`PgConn::invalid_index_on`] is the sweep guard), and an INVALID index — the aftermath
    /// of a failed concurrent build — is visible to [`PgConn::index_set`] and droppable.
    #[tokio::test]
    async fn declared_indexes_converge_and_invalid_ones_are_swept() {
        let Some(servers) =
            servers("target::postgres::live::declared_indexes_converge_and_invalid_ones_are_swept")
        else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "tgt_conv").await.unwrap();
            let s = db.schema.clone();
            db.exec(&[
                &format!("CREATE TABLE {s}.cv (id integer, v text)"),
                &format!("INSERT INTO {s}.cv VALUES (7, 'dup'), (8, 'dup')"),
            ])
            .await
            .unwrap();
            let c = conn(server).await;
            let adds = vec![
                wanted("cv_ok", "\"id\"", false, &["id"]),
                wanted("cv_bad", "\"v\"", true, &["v"]), // `dup` twice: the build is refused
            ];
            let refused = c
                .converge_declarations(
                    &s,
                    "cv",
                    &["cv_gone".to_string()],
                    &adds,
                    IndexForm::Concurrently,
                )
                .await
                .unwrap();
            let bad_left = c.invalid_index_on(&s, "cv", "cv_bad").await.unwrap();
            let set: Vec<(String, bool, bool)> = c
                .index_set(&s, "cv")
                .await
                .unwrap()
                .into_iter()
                .map(|a| (a.name, a.unique, a.invalid))
                .collect();
            // The direct aftermath of a failed concurrent build: INVALID, visible, droppable.
            let failed = db
                .client
                .batch_execute(&format!(
                    "CREATE UNIQUE INDEX CONCURRENTLY cv_inv ON {s}.cv (v)"
                ))
                .await
                .is_err();
            let inv_visible = c.invalid_index_on(&s, "cv", "cv_inv").await.unwrap();
            let refused_again = c
                .converge_declarations(
                    &s,
                    "cv",
                    &[],
                    &[wanted("cv_inv", "\"v\"", true, &["v"])],
                    IndexForm::Concurrently,
                )
                .await
                .unwrap();
            let inv_swept = c.invalid_index_on(&s, "cv", "cv_inv").await.unwrap();
            drop(c);
            db.cleanup().await;
            let f = &server.flavor;
            assert_eq!(refused.len(), 1, "{f}: one refusal, got {refused:?}");
            assert_eq!(
                refused[0].name, "cv_bad",
                "{f}: the refusal names the declaration"
            );
            assert!(
                !bad_left,
                "{f}: the refused build's INVALID leftover was dropped"
            );
            assert!(
                set.iter().any(|(n, u, v)| n == "cv_ok" && !u && !v),
                "{f}: cv_ok valid: {set:?}"
            );
            assert!(
                !set.iter().any(|(n, _, _)| n == "cv_bad"),
                "{f}: cv_bad is gone"
            );
            assert!(failed, "{f}: the duplicate-key concurrent build failed");
            assert!(
                inv_visible,
                "{f}: the INVALID leftover is visible to the reconcile"
            );
            assert_eq!(
                refused_again.len(),
                1,
                "{f}: the retry is refused the same way"
            );
            assert!(!inv_swept, "{f}: the sweep dropped the INVALID index");
        }
    }

    /// The write statements on a real table: the multi-row `INSERT`/upsert of
    /// [`PgConn::insert_rows`] (both [`insert_sql`] arms), [`PgConn::write_tx`]'s by-key path
    /// ([`delete_keys_on`] for vanished keys and NULL row keys — the `IS NULL` arm of
    /// [`filter_bind`]), its keyless path ([`delete_rows_exact`]'s whole-value and `ctid`-capped
    /// statements through [`crate::mv::row_deletes`]), [`PgConn::read_old`] (its `BETWEEN`/`IN`
    /// chunk shapes) and both [`read_materialized`] filters ([`presence_marks`]' two arms).
    #[tokio::test]
    async fn write_statements_update_and_read_a_live_table() {
        let Some(servers) =
            servers("target::postgres::live::write_statements_update_and_read_a_live_table")
        else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "tgt_w").await.unwrap();
            let s = db.schema.clone();
            let mut c = conn(server).await;
            let w = c.write_opts(Kind::Postgres, 1000, 1 << 20).await.unwrap();
            let m = Metrics::default();

            // -- the keyed table: upsert, delete-by-key, the chunk read --------------------
            // The row key is the NOT NULL `id`: a PostgreSQL row key lives in a UNIQUE index (or
            // the PK), and those imply NOT NULL — the live `delete_keys_on` needs a layout whose
            // `row_key_for` answers (a nullable identity has no row index and it bails).
            let keyed = Layout {
                cols: vec![mvc_nn("id", "integer", "int"), mvc_nn("v", "text", "text")],
                n_visible: 2,
                hidden: vec![],
                unit_pos: vec![0],
                primary: false,
                lineage: vec![],
                epoch: vec![],
                reads: Default::default(),
                identity: vec![0],
                partial: vec![],
                key_budget: PG_KEY_BYTES,
                declared_unique: Vec::new(),
                unique_proof: Default::default(),
                decl_pk: None,
                union: None,
            };
            db.exec(&[&create_table_sql(&keyed, &s, "wk", None)])
                .await
                .unwrap();
            c.insert_rows(
                &s,
                "wk",
                &keyed,
                &[
                    vec![Value::Int(5), Value::Bytes(b"x".to_vec())],
                    vec![Value::Int(6), Value::Bytes(b"gone".to_vec())],
                ],
                &w,
                false,
                &m,
                crate::mv::Gate::OPEN,
            )
            .await
            .unwrap();
            // The upsert arm: the existing key 5 takes the new bytes through DO UPDATE.
            c.insert_rows(
                &s,
                "wk",
                &keyed,
                &[vec![Value::Int(5), Value::Bytes(b"fixed".to_vec())]],
                &w,
                true,
                &m,
                crate::mv::Gate::OPEN,
            )
            .await
            .unwrap();
            let d = Diff {
                changed: vec![k([Datum::Int(7)])],
                by_unit: false,
                // Both `delete_keys_on` shapes of `filter_bind` in one statement: the plain key
                // goes into the row-value list, the NULL key goes `IS NULL` (its own conj arm —
                // a row key can never BE null, but the filter renders it like any key).
                delete_keys: vec![k([Datum::Int(6)]), k([Datum::Null])],
                // The vanished key: no row carries it, the statement still runs.
                delete_vanished: vec![k([Datum::Int(9)])],
                delete_rows: vec![],
                deleted_rows: 1,
                updated_rows: 0,
                unchanged_rows: 0,
                inserts: vec![vec![Value::Int(7), Value::Bytes(b"new".to_vec())]],
                inserts_new: vec![],
                // No declared UNIQUE on `keyed`: the #650 order fields (`moves`, `later`,
                // `cycle`) are empty, the path `write_tx` takes for such a layout.
                ..Default::default()
            };
            let began = AtomicBool::new(false);
            let applied = c
                .write_tx(&s, "wk", &keyed, &d, &w, &m, &began, crate::mv::Gate::OPEN)
                .await
                .unwrap();
            let all = c.read_old(&s, "wk", &keyed, None, &m).await.unwrap();
            // The chunk exercises both `UnitChunk::Ints` arms: the four-value run becomes one
            // `BETWEEN`, the singles one `IN`. Only 5 and 7 exist — the read must answer for them
            // alone.
            let chunk = UnitChunk::Ints(vec![5, 7, 10, 11, 12, 13, 15]);
            let read_chunked = c
                .read_old(&s, "wk", &keyed, Some(&chunk), &m)
                .await
                .unwrap();

            // -- the keyless table: the multiset order and both delete arms -----------------
            // Nullable columns (the multiset values may be NULL): the NULL row drives the
            // `IS NULL` arm of the row-match half of `delete_rows_exact`.
            let keyless = Layout {
                cols: vec![mvc("id", "integer", "int"), mvc("v", "text", "text")],
                identity: vec![],
                ..keyed.clone()
            };
            db.exec(&[&create_table_sql(&keyless, &s, "wn", None)])
                .await
                .unwrap();
            c.insert_rows(
                &s,
                "wn",
                &keyless,
                &[
                    vec![Value::Int(5), Value::Bytes(b"x".to_vec())],
                    vec![Value::Int(5), Value::Bytes(b"x".to_vec())],
                    vec![Value::Int(5), Value::Bytes(b"gone".to_vec())],
                    vec![Value::Int(5), Value::NULL],
                ],
                &w,
                false,
                &m,
                crate::mv::Gate::OPEN,
            )
            .await
            .unwrap();
            let d = Diff {
                changed: vec![k([Datum::Int(5)])],
                by_unit: true,
                delete_keys: vec![],
                delete_vanished: vec![],
                delete_rows: vec![
                    // A value the new state keeps a copy of: capped by `ctid` (`copies` says how
                    // many of this value go, `keeps` that a new row carries it too).
                    crate::mv::Surplus {
                        row: vec![Datum::Int(5), Datum::Bytes(b"x".to_vec())],
                        copies: 2,
                        keeps: 1,
                    },
                    // A value no new row carries: one uncapped statement.
                    crate::mv::Surplus {
                        row: vec![Datum::Int(5), Datum::Bytes(b"gone".to_vec())],
                        copies: 1,
                        keeps: 0,
                    },
                    // The same shape with a NULL component: the row-match half of the statement
                    // renders `(v) IS NULL`, the value no `IN` list can ever match.
                    crate::mv::Surplus {
                        row: vec![Datum::Int(5), Datum::Null],
                        copies: 1,
                        keeps: 0,
                    },
                ],
                deleted_rows: 4,
                updated_rows: 0,
                unchanged_rows: 0,
                inserts: vec![vec![Value::Int(5), Value::Bytes(b"x".to_vec())]],
                inserts_new: vec![],
                // Keyless and no declared UNIQUE: the #650 order fields (`moves`, `later`,
                // `cycle`) are empty, as `diff` leaves them for such a layout.
                ..Default::default()
            };
            let began = AtomicBool::new(false);
            let applied_keyless = c
                .write_tx(
                    &s,
                    "wn",
                    &keyless,
                    &d,
                    &w,
                    &m,
                    &began,
                    crate::mv::Gate::OPEN,
                )
                .await
                .unwrap();
            let keyless_rows = c.read_old(&s, "wn", &keyless, None, &m).await.unwrap();

            // -- the materialized read: the keyset filter and the presence filter -----------
            let read = Layout {
                cols: vec![mvc("id", "integer", "int"), mvc("_lv_c1", "integer", "int")],
                n_visible: 2,
                hidden: vec![],
                unit_pos: vec![0],
                primary: true,
                lineage: vec![],
                epoch: vec![],
                reads: Default::default(),
                identity: vec![0],
                partial: vec![],
                key_budget: PG_KEY_BYTES,
                declared_unique: Vec::new(),
                unique_proof: Default::default(),
                decl_pk: None,
                union: None,
            };
            db.exec(&[
                &create_table_sql(&read, &s, "wr", None),
                &format!("INSERT INTO {s}.wr VALUES (1, 42), (2, 7), (3, 42), (4, 0)"),
            ])
            .await
            .unwrap();
            let names = vec!["id".to_string()];
            let kc = UnitChunk::Keys(vec![
                k([Datum::Int(1)]),
                k([Datum::Int(2)]),
                k([Datum::Int(2)]),
            ]);
            let by_keys = read_all(
                &c,
                &s,
                "wr",
                &read,
                MvFilter::Keys {
                    chunk: &kc,
                    cols: &names,
                },
                1,
                &m,
            )
            .await
            .unwrap();
            let pinned = Presence {
                name: "_lv_c1".into(),
                expr: sqlparser::ast::Expr::value(sqlparser::ast::Value::Null),
                fk: String::new(),
                counts: None,
            };
            let by_presence = read_all(
                &c,
                &s,
                "wr",
                &read,
                MvFilter::Presence {
                    p: &pinned,
                    value: &Datum::Int(42),
                },
                1,
                &m,
            )
            .await
            .unwrap();
            let counted = Presence {
                counts: Some(Datum::Int(42)),
                ..pinned.clone()
            };
            let by_count = read_all(
                &c,
                &s,
                "wr",
                &read,
                MvFilter::Presence {
                    p: &counted,
                    value: &Datum::Int(42),
                },
                1,
                &m,
            )
            .await
            .unwrap();
            // Counted bounded-read proof at 1x and 10x the batch. The small Keys read is two
            // rows with batch=2; the Presence read is twenty rows with the same batch. Each is
            // compared with a one-statement, large-batch read, and the sink's peak is two.
            let values = (1..=20)
                .map(|id| format!("({id}, 1)"))
                .collect::<Vec<_>>()
                .join(", ");
            db.exec(&[
                &create_table_sql(&read, &s, "wb", None),
                &format!("INSERT INTO {s}.wb VALUES {values}"),
            ])
            .await
            .unwrap();
            let small_chunk = UnitChunk::Ints(vec![1, 2]);
            let small = read_counted(
                &c,
                &s,
                "wb",
                &read,
                MvFilter::Keys {
                    chunk: &small_chunk,
                    cols: &names,
                },
                2,
                &m,
            )
            .await
            .unwrap();
            let small_ref = read_all(
                &c,
                &s,
                "wb",
                &read,
                MvFilter::Keys {
                    chunk: &small_chunk,
                    cols: &names,
                },
                1000,
                &m,
            )
            .await
            .unwrap();
            let all_presence = Presence {
                name: "_lv_c1".into(),
                expr: sqlparser::ast::Expr::value(sqlparser::ast::Value::Null),
                fk: String::new(),
                counts: Some(Datum::Int(1)),
            };
            let all_value = Datum::Int(1);
            let many = read_counted(
                &c,
                &s,
                "wb",
                &read,
                MvFilter::Presence {
                    p: &all_presence,
                    value: &all_value,
                },
                2,
                &m,
            )
            .await
            .unwrap();
            let many_ref = read_all(
                &c,
                &s,
                "wb",
                &read,
                MvFilter::Presence {
                    p: &all_presence,
                    value: &all_value,
                },
                1000,
                &m,
            )
            .await
            .unwrap();
            let f = &server.flavor;
            assert_eq!(small.rows, 2, "{f}: the 1x result row count");
            assert_eq!(small.units.len(), 2, "{f}: the 1x distinct units");
            assert_eq!(
                (small.peak, small.batches, small.statements),
                (2, 1, 2),
                "{f}: the 1x batch, peak and statements (the full batch has an empty probe)"
            );
            assert_eq!(small.units.len(), small_ref.len(), "{f}: 1x reference size");
            for id in [1i64, 2] {
                let key = [Datum::Int(id)];
                assert!(small.units.contains(&key), "{f}: 1x unit {id}");
                assert!(small_ref.contains(&key), "{f}: 1x reference unit {id}");
            }
            assert_eq!(many.rows, 20, "{f}: the 10x result row count");
            assert_eq!(many.units.len(), 20, "{f}: the 10x distinct units");
            assert_eq!(
                (many.peak, many.batches, many.statements),
                (2, 10, 11),
                "{f}: the 10x batch, peak and statements (ten full batches and an empty probe)"
            );
            assert_eq!(many.units.len(), many_ref.len(), "{f}: 10x reference size");
            for id in 1..=20i64 {
                let key = [Datum::Int(id)];
                assert!(many.units.contains(&key), "{f}: 10x unit {id}");
                assert!(many_ref.contains(&key), "{f}: 10x reference unit {id}");
            }
            drop(c);
            db.cleanup().await;
            assert_eq!(applied.units_changed, 1, "{f}: the diff's units");
            // NULL keys deleted (both copies), the vanished key gone, the upsert moved `x` to
            // id 6 and the delete took it with it, `fixed` inserted: the surviving rows.
            let mut rows: Vec<Vec<String>> =
                all.iter().map(|r| r.iter().map(txt).collect()).collect();
            rows.sort();
            assert_eq!(
                rows,
                vec![
                    vec!["5".to_string(), "fixed".to_string()],
                    vec!["7".to_string(), "new".to_string()],
                ],
                "{f}: the keyed chunk's final rows (the upsert rewrote 5, delete_keys took 6, \
                 the diff's insert added 7, the vanished key deleted nothing)"
            );
            let mut ids: Vec<String> = read_chunked.iter().map(|r| txt(&r[0])).collect();
            ids.sort();
            assert_eq!(
                ids,
                ["5", "7"].map(str::to_string).to_vec(),
                "{f}: the BETWEEN run 10..13 matched nothing, the IN list carried the only \
                 existing units 5 and 7 (and the unmatched 15)"
            );
            assert_eq!(applied_keyless.deleted, 4, "{f}: the surplus deletes");
            assert_eq!(
                keyless_rows
                    .iter()
                    .map(|r| r.iter().map(txt).collect::<Vec<_>>())
                    .collect::<Vec<_>>(),
                vec![vec!["5".to_string(), "x".to_string()]],
                "{f}: the multiset converged to the one kept copy"
            );
            let un = |rows: &UnitSet, ids: &[i64]| {
                rows.len() == ids.len() && ids.iter().all(|id| rows.contains(&[Datum::Int(*id)]))
            };
            assert!(
                un(&by_keys, &[1, 2]),
                "{f}: DISTINCT units of the key chunk"
            );
            assert!(
                un(&by_presence, &[1, 3]),
                "{f}: the presence column equals the key"
            );
            assert!(
                un(&by_count, &[1, 2, 3]),
                "{f}: a counting presence marks `> 0`"
            );
        }
    }

    /// The zombie fence ([`fence_and_wait`], T5.2): `pg_terminate_backend` on a fresh connection
    /// kills exactly the fenced backend — here one sitting in `pg_sleep` mid-op, the chaos
    /// reset's shape — and the `pg_stat_activity` poll returns when it is gone; fencing an
    /// already-dead pid is the idempotent `false`, not an error.
    #[tokio::test]
    async fn fence_terminates_the_fenced_backend() {
        let Some(servers) = servers("target::postgres::live::fence_terminates_the_fenced_backend")
        else {
            return;
        };
        for server in &servers {
            let victim = conn(server).await;
            let pid = victim.pid;
            let admin = Db::new(server, "tgt_fence").await.unwrap();
            let listed = admin
                .rows(&format!(
                    "SELECT 'x' FROM pg_stat_activity WHERE pid = {pid} \
                     AND backend_type = 'client backend'"
                ))
                .await
                .unwrap();
            // The op: a statement that would run 30 s until the fence terminates it.
            let op =
                tokio::spawn(async move { victim.client.query("SELECT pg_sleep(30)", &[]).await });
            // Give the statement a moment to be the backend's active query (bounded, not a
            // fixed nap: poll until `pg_stat_activity` reports the backend active).
            let mut active = false;
            for _ in 0..100 {
                let a = admin
                    .rows(&format!(
                        "SELECT 'x' FROM pg_stat_activity WHERE pid = {pid} AND state = 'active' \
                         AND query LIKE '%pg_sleep%'"
                    ))
                    .await
                    .unwrap();
                if !a.is_empty() {
                    active = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let opts = crate::target::Opts::Postgres(server.dsn.clone());
            let fenced = fence_and_wait(&opts, pid as u32, &Metrics::default()).await;
            let op_result = op.await.unwrap();
            // The idempotent second shape: a pid that is already gone.
            let dead = conn(server).await;
            let dead_pid = dead.pid;
            drop(dead);
            let fenced_dead = fence_and_wait(&opts, dead_pid as u32, &Metrics::default()).await;
            let gone = admin
                .rows(&format!(
                    "SELECT 'x' FROM pg_stat_activity WHERE pid = {pid}"
                ))
                .await
                .unwrap();
            admin.cleanup().await;
            let f = &server.flavor;
            assert_eq!(
                listed.len(),
                1,
                "{f}: the fenced backend is a listed client backend before the fence"
            );
            assert!(active, "{f}: the fenced backend was running its statement");
            fenced.unwrap();
            assert!(
                op_result.is_err(),
                "{f}: the fenced statement dies, it does not finish"
            );
            fenced_dead.unwrap();
            assert!(
                gone.is_empty(),
                "{f}: the fenced backend is gone from pg_stat_activity"
            );
        }
    }
}

#[cfg(all(test, feature = "service"))]
mod unit_pages_live {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use anyhow::Result;

    use super::*;
    use crate::catalog::Column;
    use crate::livetest::{servers, Db};

    type PageParity = (Vec<Key>, Vec<Key>, Vec<Key>, Vec<Key>);

    fn decoders(layout: &Layout) -> Vec<Column> {
        layout
            .unit_pos
            .iter()
            .map(|&p| {
                let c = &layout.cols[p];
                Column::new(
                    &c.name,
                    &c.data_type,
                    &c.column_type,
                    c.charset.as_deref(),
                    c.collation.as_deref(),
                    None,
                    crate::pgsrc::preflight::pg_caps(),
                )
            })
            .collect()
    }

    async fn source_oracle(db: &Db, layout: &Layout) -> Result<Vec<Key>> {
        let rows = db
            .client
            .query(
                "SELECT CASE WHEN a IS NULL THEN NULL ELSE pg_catalog.format('%s', a) END, \
                 CASE WHEN b IS NULL THEN NULL ELSE pg_catalog.format('%s', b) END, \
                 CASE WHEN ts IS NULL THEN NULL ELSE pg_catalog.format('%s', ts) END, \
                 CASE WHEN d IS NULL THEN NULL ELSE pg_catalog.format('%s', d) END, \
                 CASE WHEN by IS NULL THEN NULL ELSE pg_catalog.format('%s', by) END, \
                 CASE WHEN num IS NULL THEN NULL ELSE pg_catalog.format('%s', num) END \
                 FROM items GROUP BY a, b, ts, d, by, num \
                 ORDER BY a NULLS LAST, b NULLS LAST, ts NULLS LAST, d NULLS LAST, \
                 by NULLS LAST, num NULLS LAST",
                &[],
            )
            .await?;
        let decoders = decoders(layout);
        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            let mut key = Vec::with_capacity(decoders.len());
            for (j, decoder) in decoders.iter().enumerate() {
                let text = row.try_get::<_, Option<String>>(j)?;
                key.push(Datum::from_pg_text(text.as_deref(), decoder));
            }
            out.push(key.into_boxed_slice());
        }
        Ok(out)
    }

    #[tokio::test]
    async fn unit_pages_match_postgresql_cursors_and_source_oracle() {
        let Some(servers) = servers("target::postgres::unit_pages_live::unit_pages_match_postgresql_cursors_and_source_oracle")
        else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "unit_pages").await.unwrap();
            let result: Result<PageParity> = async {
                db.client
                    .batch_execute(&format!(
                        "SET search_path TO {}; SET TimeZone='UTC'; SET DateStyle='ISO'",
                        quote_ident(&db.schema)
                    ))
                    .await?;
                db.exec(&[
                    "CREATE TABLE items (id int PRIMARY KEY, a int NULL, b text NULL, \
                     ts timestamp NULL, d date NULL, by bytea NULL, num numeric(20,0) NULL)",
                    "INSERT INTO items VALUES \
                     (1, NULL, NULL, NULL, NULL, NULL, NULL), \
                     (2, 1, 'Alpha', '2024-01-01 00:00:00+00', '2024-01-01', '\\x0001ff', 18446744073709551615), \
                     (3, 1, 'alpha', '2024-01-02 00:00:00+00', '2024-01-02', '\\x0001ff', 18446744073709551615), \
                     (4, 2, NULL, '2024-01-03 00:00:00+00', NULL, NULL, NULL), \
                     (5, 3, 'Beta', NULL, '2024-01-04', '\\x00', 0)",
                ])
                .await?;
                let info = crate::pgsrc::load_table(&db.client, &db.schema, "items").await?;
                let tables = HashMap::from([(
                    (db.schema.clone(), "items".to_string()),
                    Arc::new(info),
                )]);
                let def = crate::analyze::parse_definition_in(
                    crate::dialect::Family::Postgres,
                    "CREATE VIEW v AS SELECT a, b, ts, d, by, num, COUNT(*) AS n \
                     FROM items GROUP BY a, b, ts, d, by, num",
                )?;
                let plan = crate::analyze::plan(&def, &db.schema, &tables)?;
                let layout = crate::mv::probe_pg(&db.client, &plan).await?;
                let target = "page_target";
                db.client
                    .batch_execute(&layout.create_sql(Kind::Postgres, &db.schema, target))
                    .await?;
                db.client
                    .batch_execute(&format!(
                        "INSERT INTO {}.{} SELECT a, b, ts, d, by, num, COUNT(*) \
                         FROM items GROUP BY a, b, ts, d, by, num",
                        quote_ident(&db.schema),
                        quote_ident(target)
                    ))
                    .await?;
                let target_conn = PgConn::connect_target(
                    &server.dsn,
                    0,
                    None,
                    Duration::from_secs(30),
                )
                .await?;
                let mut source_conn = PgConn::connect(
                    &server.dsn,
                    0,
                    None,
                    Duration::from_secs(30),
                )
                .await?;
                source_conn
                    .client
                    .batch_execute(&format!(
                        "SET search_path TO {}",
                        quote_ident(&db.schema)
                    ))
                    .await?;
                let metrics = Metrics::default();
                let mut old = TargetUnitsPg::new(
                    &target_conn,
                    &db.schema,
                    target,
                    &layout,
                    2,
                    &metrics,
                );
                let mut old_keys = Vec::new();
                while let Some(keys) = old.next_keys().await? {
                    old_keys.extend(keys);
                }
                let mut pages = TargetUnitPagesPg::new(&layout, &db.schema, target, 2)?;
                let mut paged = Vec::new();
                while let Some(keys) = pages.next_keys(&target_conn, &metrics).await? {
                    paged.extend(keys);
                }
                let mut source_pages = SourceUnitPagesPg::new(&plan, &layout, 2)?;
                let mut source_keys = Vec::new();
                while let Some(keys) = source_pages.next_keys(&mut source_conn, &metrics).await? {
                    source_keys.extend(keys);
                }
                let oracle = source_oracle(&db, &layout).await?;
                Ok((old_keys, paged, source_keys, oracle))
            }
            .await;
            db.cleanup().await;
            let (old, paged, source, oracle) = result.unwrap();
            assert_eq!(paged, old, "{}: target page/cursor parity", server.flavor);
            assert_eq!(
                source, oracle,
                "{}: source page/oracle parity",
                server.flavor
            );
        }
    }

    #[test]
    fn source_pages_enforce_the_resume_parameter_bound() {
        let n = (1usize..)
            .find(|n| n.saturating_mul(n + 1) / 2 > crate::mv::MAX_PARAMS)
            .unwrap();
        let units = vec![
            Expr::Identifier(crate::dialect::qident(
                crate::dialect::Family::Postgres,
                "a",
            ));
            n
        ];
        let mut pages = SourceUnitPagesPg {
            statement: follow::target_units(
                crate::dialect::Family::Postgres,
                "s",
                "t",
                &units,
                &units,
                false,
            ),
            units: units.clone(),
            cursor: crate::mv::PageCursor::new(n, 1),
        };
        assert!(pages.page_params().is_err());
    }

    #[tokio::test]
    async fn postgresql_json_units_are_refused_for_the_bounded_fallback() {
        let Some(servers) = servers("target::postgres::unit_pages_live::postgresql_json_units_are_refused_for_the_bounded_fallback")
        else {
            return;
        };
        for server in &servers {
            let db = Db::new(server, "unit_pages_json").await.unwrap();
            let result: Result<()> = async {
                db.client
                    .batch_execute(&format!("SET search_path TO {}", quote_ident(&db.schema)))
                    .await?;
                db.exec(&[
                    "CREATE TABLE json_items (doc jsonb)",
                    "INSERT INTO json_items VALUES ('{\"a\": 1}'), ('{\"a\": 1.0}')",
                ])
                .await?;
                let info = crate::pgsrc::load_table(&db.client, &db.schema, "json_items").await?;
                let tables = HashMap::from([(
                    (db.schema.clone(), "json_items".to_string()),
                    Arc::new(info),
                )]);
                let def = crate::analyze::parse_definition_in(
                    crate::dialect::Family::Postgres,
                    "CREATE VIEW v AS SELECT doc, COUNT(*) AS n FROM json_items GROUP BY doc",
                )?;
                let plan = crate::analyze::plan(&def, &db.schema, &tables)?;
                let layout = crate::mv::probe_pg(&db.client, &plan).await?;
                assert!(SourceUnitPagesPg::new(&plan, &layout, 2).is_err());
                assert!(TargetUnitPagesPg::new(&layout, &db.schema, "json_target", 2).is_err());
                Ok(())
            }
            .await;
            db.cleanup().await;
            result.unwrap();
        }
    }
}
