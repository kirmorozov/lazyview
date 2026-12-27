//! The MariaDB side of the source seam: what MariaDB probes at preflight, asks for on the
//! connect handshake, and puts on the wire where the generic side must not know the flavor —
//! its raw event codes, `Partial_rows` fragment reassembly (>= 12.3), the `domain-server-seq`
//! GTID with XA flags, and the `log_pos = 0` advance-by-size position rule (>= 11.4).
//!
//! The generic side reaches this file through the `(flavor, code)` dispatch arms in
//! [`crate::binlog::stream`] and [`crate::source::position_rule`]; `rotate_target`/`crc32`
//! deliberately stay generic (they self-detect, no flavor branch).

use std::collections::btree_map::Entry as BtreeEntry;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use anyhow::{bail, Context, Result};
use mysql_async::binlog::events::{BinlogEventHeader, Event};
use mysql_async::prelude::Queryable;
use mysql_async::Conn;

use crate::catalog::TableInfo;
use crate::source::{mysql, DecodeRefusal, DecodeRefusalKind, Position, SourceCaps, Step};

/// MariaDB `GTID_EVENT`: `domain-server-seq`, with the XA flags [`gtid`] reads.
pub const MARIA_GTID: u8 = 162;
/// MariaDB `Query_compressed_event` .. `Delete_rows_compressed_event`: written while
/// `log_bin_compress=ON`; this reader rejects them ([`compressed_event_error`], and preflight
/// demands the variable be OFF).
pub const MARIA_QUERY_COMPRESSED: u8 = 165;
pub const MARIA_DELETE_ROWS_COMPRESSED: u8 = 171;
/// MariaDB `Partial_rows_event` (>= 12.3): a rows event above
/// `binlog_row_event_fragment_threshold` split into fragments; [`partial_rows`] reassembles.
pub const MARIA_PARTIAL_ROWS: u8 = 172;

/// The connect handshake MariaDB needs before a binlog stream:
/// `MARIA_SLAVE_CAPABILITY_GTID` — we understand GTID / GTID_LIST / BINLOG_CHECKPOINT
/// events (otherwise the server rewrites them into dummy events).
pub(crate) async fn prepare_connection(conn: &mut Conn) -> Result<()> {
    conn.query_drop("SET @mariadb_slave_capability = 4")
        .await
        .context("SET @mariadb_slave_capability")
}

/// MariaDB's preflight probes, as `(log_bin_compress, binlog_storage_engine)`: compression
/// would put events on the wire this reader cannot decode, and a binlog kept in the storage
/// engine is only served to replicas that start from a GTID (this one starts by file and
/// offset). The violated-requirement messages stay with the shared preflight in `binlog`.
/// Variables missing on older servers (binlog_storage_engine before 12.3) come back `None`:
/// nothing to check. A probe that only failed is an error, never "absent".
pub(crate) async fn probes(conn: &mut Conn) -> Result<(Option<String>, Option<String>)> {
    let compress = crate::binlog::probe_var_retry(conn, "log_bin_compress").await?;
    let storage_engine = crate::binlog::probe_var_retry(conn, "binlog_storage_engine").await?;
    Ok((compress, storage_engine))
}

/// A rows event being reassembled from MariaDB `Partial_rows` fragments.
#[derive(Debug)]
pub(crate) struct Partial {
    total: u32,
    /// Sequence number of the next fragment (they start at 1).
    next: u32,
    /// Length of the whole rows event, from the first fragment.
    len: u64,
    buf: Vec<u8>,
}

/// Adds a MariaDB `Partial_rows` fragment (type 172, MariaDB >= 12.3) to `partial`; returns the
/// rows event once its last fragment is in. `Tracker`'s `(flavor, code)` arm calls this.
///
/// Body: fragment count u32, sequence number u32 (from 1), flags u8; the first fragment then
/// has the length of the whole rows event u64. The fragments follow each other and their
/// payloads concatenate to the rows event (header and body, without its checksum, although
/// its header counts one).
pub(crate) fn partial_rows(
    partial: &mut Option<Partial>,
    ev: &Event,
    at: &Position,
) -> Result<Option<Event>> {
    let data = ev.data();
    let bad = || {
        DecodeRefusal::from_kind(
            DecodeRefusalKind::MariaDbPartialRowsMalformed { bytes: data.len() },
            None,
        )
    };
    let u32_at = |i: usize| {
        data.get(i..i + 4)
            .map(|b| u32::from_le_bytes(b.try_into().expect("4 bytes")))
    };
    let total = u32_at(0).ok_or_else(bad)?;
    let seq = u32_at(4).ok_or_else(bad)?;
    let mut payload = data.get(9..).ok_or_else(bad)?;
    if seq == 1 {
        let len = payload
            .get(..8)
            .map(|b| u64::from_le_bytes(b.try_into().expect("8 bytes")))
            .ok_or_else(bad)?;
        payload = &payload[8..];
        *partial = Some(Partial {
            total,
            next: 1,
            len,
            buf: Vec::new(),
        });
    }
    let Some(p) = partial
        .as_mut()
        .filter(|p| p.next == seq && p.total == total)
    else {
        return Err(DecodeRefusal::from_kind(
            DecodeRefusalKind::MariaDbPartialRowsSequence {
                sequence: seq,
                total,
            },
            None,
        )
        .into());
    };
    p.buf.extend_from_slice(payload);
    p.next += 1;
    if seq < total {
        return Ok(None);
    }
    let Partial { len, mut buf, .. } = partial.take().expect("checked above");
    if buf.len() as u64 != len || buf.len() < 19 {
        return Err(DecodeRefusal::from_kind(
            DecodeRefusalKind::MariaDbPartialRowsLength {
                actual: buf.len(),
                expected: len,
            },
            None,
        )
        .into());
    }
    let bytes = buf.len();
    let size = u32::try_from(bytes).map_err(|_| {
        DecodeRefusal::from_kind(DecodeRefusalKind::MariaDbRowsTooLarge { bytes }, None)
    })?;
    buf[9..13].copy_from_slice(&size.to_le_bytes());
    let mut footer = ev.fde().footer();
    footer.set_checksum_enabled(false);
    let fde = ev.fde().clone().with_footer(footer);
    let rows = Event::read(&fde, &buf[..])
        .with_context(|| format!("reading the rows event reassembled at {at}"))?;
    Ok(Some(rows))
}

/// The error for a compressed MariaDB binlog event (types 165–171): preflight demanded
/// `log_bin_compress=OFF`, but events written while it was ON cannot be read. `Tracker`'s
/// other `(flavor, code)` arm reports it.
pub(crate) fn compressed_event_error(et: u8, _at: &Position) -> anyhow::Error {
    DecodeRefusal::from_kind(
        DecodeRefusalKind::CompressedEvent { event_type: et },
        Some(
            "set log_bin_compress=OFF on the server (events already written compressed cannot be read)",
        ),
    )
    .into()
}

/// MariaDB GTID_EVENT body (little endian): seq_no u64, domain_id u32, flags2 u8,
/// [commit_id u64 if FL_GROUP_COMMIT_ID], [formatID u32, gtrid_len u8, bqual_len u8, ids if
/// FL_PREPARED_XA / FL_COMPLETED_XA], …. Returns the GTID (`domain-server-seq`) and, for the
/// GTID that opens a prepared XA transaction, its xid.
pub(crate) fn gtid(server_id: u32, data: &[u8]) -> Result<(String, Option<String>)> {
    const FL_GROUP_COMMIT_ID: u8 = 0x02;
    const FL_PREPARED_XA: u8 = 0x40;
    const FL_COMPLETED_XA: u8 = 0x80;
    if data.len() < 12 {
        return Err(DecodeRefusal::from_kind(
            DecodeRefusalKind::MariaDbGtidTooShort { bytes: data.len() },
            None,
        )
        .into());
    }
    let seq = u64::from_le_bytes(data[0..8].try_into().expect("8 bytes"));
    let domain = u32::from_le_bytes(data[8..12].try_into().expect("4 bytes"));
    let gtid = format!("{domain}-{server_id}-{seq}");
    let flags = data.get(12).copied().unwrap_or(0);
    if flags & (FL_PREPARED_XA | FL_COMPLETED_XA) == 0 {
        return Ok((gtid, None));
    }
    let mut i = 13
        + if flags & FL_GROUP_COMMIT_ID != 0 {
            8
        } else {
            0
        };
    let bad = || {
        DecodeRefusal::from_kind(
            DecodeRefusalKind::MariaDbXaIdMalformed {
                domain,
                server_id,
                sequence: seq,
            },
            None,
        )
    };
    let format_id = data.get(i..i + 4).ok_or_else(bad)?;
    let format_id = i32::from_le_bytes(format_id.try_into().expect("4 bytes"));
    let (g, q) = (
        *data.get(i + 4).ok_or_else(bad)? as usize,
        *data.get(i + 5).ok_or_else(bad)? as usize,
    );
    i += 6;
    let ids = data.get(i..i + g + q).ok_or_else(bad)?;
    let xid = crate::binlog::xid_string(i64::from(format_id), &ids[..g], &ids[g..]);
    // Only the prepare opens the transaction; the completing GTID precedes XA COMMIT/ROLLBACK.
    Ok((gtid, (flags & FL_PREPARED_XA != 0).then_some(xid)))
}

/// The MariaDB arm of [`crate::source::position_rule`]: MariaDB >= 11.4
/// (`binlog_legacy_event_pos=OFF`) writes `log_pos = 0` for the events inside a transaction;
/// they are contiguous in the file, so the position advances by the event size. The offset is
/// trusted only until the first TABLE_MAP: the server omits ANNOTATE_ROWS events (holes in the
/// offsets) before it for replicas with GTID capability, so from there on `pos` may lag the
/// real offset until the next event with a real `log_pos`.
pub(crate) fn position_rule(header: BinlogEventHeader) -> Step {
    // The generic event code, as MariaDB numbers it too (`binlog`'s `ty::TABLE_MAP`).
    const TABLE_MAP: u8 = 0x13;
    Step::Advance {
        size: u64::from(header.event_size()),
        exact: header.event_type_raw() != TABLE_MAP,
    }
}

// Issue #7 is fixed: MariaDB >= 11.4 leaves VIRTUAL generated columns out of the UPDATE and
// DELETE row images (and STORED ones too on the releases in [`crate::source::MEASURED_BASE_ONLY`]),
// and this family used to find columns by table position, so a REAL column after a VIRTUAL one
// was read from the wrong place and such plans were refused. They are not refused any more: the
// row reader maps an image of any logged width by name (`binlog::ImageMap`, C-01), and
// the planner inlines a VIRTUAL column to the exact CAST/CONVERT/COLLATE form of its declared
// type (`crate::analyze::columns::virtual_conversion`), so the inlined expression and the value
// the server itself reports agree. What is still refused is only what no image of any layout this
// server logs can answer — named at the places that decide it: [`crate::exec::Dedup::map_refusal`]
// (a cascade map keyed or valued on a column no layout carries) and
// [`crate::accumulate::derive_refusal`] (a STORED column no image carries and no refresh computes).

// ---- The catalog loader (F6): MariaDB's answer to the five `information_schema` reads. The
// reads themselves are shared with `mysql.rs` (called into, never copied); MariaDB's own are
// how the rows are answered: plain-SQL generation expressions, and the default collation of a
// charset under `character_set_collations`.

/// The MariaDB table metadata: the shared `information_schema` reads, with
/// [`unescape_generation_expression`] as the generated-expression spelling and
/// [`default_collation`] as the collation probe.
/// MariaDB's answer to `Flavor::snapshot_position_is_watermark`: `true`. The pair names the point
/// of the binlog stream the snapshot reads as of, so everything at or before it is committed and
/// readable by that snapshot — waiting for it to reach the position already read from the binlog
/// is an exact fence (`visibility_snapshot_fence_exact` proves it under the widened commit
/// window). The MySQL family reports the raw write position instead, which is no watermark
/// (`mysql::snapshot_position_is_watermark`).
pub(crate) fn snapshot_position_is_watermark() -> bool {
    true
}

/// The position the source session's consistent snapshot includes: one transaction read at
/// REPEATABLE READ, committed whatever the status read did. `fail_first`/`try_no` are the
/// engine's snapshot-failure test hook (decision 4): a transient, non-connection failure.
/// MariaDB's capabilities, as its own server code answers them (issue #57), stated here the way
/// [`mysql::caps`] states the MySQL family's. Most answers are MySQL's — the same binlog layout,
/// the same storage-engine behaviour for a cascade, the same DDL and `TRUNCATE` statements — and
/// each one is repeated rather than read from there because it is this server's code that does
/// it: an answer that stops being MySQL's changes this function alone.
pub(crate) fn caps() -> SourceCaps {
    SourceCaps {
        // Its prepared-statement cache keeps answering from the old plan after a DDL, so a read
        // is prepared for this execution instead.
        fresh_snapshot: true,
        // No JSON cast type to cast a parameter to.
        json_cast: false,
        // `GENERATION_EXPRESSION` comes back as the plain SQL it stands for.
        sql_generation_expressions: true,
        // Binlog files are purged here too.
        cursor_purgeable: true,
        // FULL is what its preflight demands, and a FULL UPDATE or DELETE image carries the
        // whole old row (the generated columns of some releases aside, which is
        // `generated_in_image`'s question, not this one).
        old_image: true,
        // Same storage engine, same answer: a cascade writes no rows for the parent.
        cascades_logged: false,
        // `TRUNCATE TABLE` is a DDL statement in its binlog as well.
        truncate_logged: true,
        // Every DDL is a QUERY event.
        ddl_in_stream: true,
        // Its binlog logs a transaction as prepared too: `Item::XaStart` comes from its GTID event
        // flagged as a prepared XA (stream.rs's `MARIA_GTID` arm) and [`crate::source::mysql`]
        // reads the `XA_PREPARE_LOG_EVENT` MariaDB writes for `XA PREPARE`, so an unresolved
        // prepared transaction holds the saved position back here exactly as it does on MySQL.
        two_phase: true,
        // Its FULL images are not a guarantee for the table's generated columns: the releases
        // [`crate::source::MEASURED_BASE_ONLY`] measures leave every one of them out, STORED
        // included, and a VIRTUAL column is never in an image at all.
        generated_in_image: false,
        // Its CTE lookup compares names case-insensitively whatever `lower_case_table_names` says
        // (measured on 10.6, 10.11 and 11.4 with lower_case_table_names=0, #980).
        cte_names_fold_case: true,
        // Set by the connect probe, never here.
        gtid: false,
    }
}

/// The fence of the flavors whose `Flavor::snapshot_position_is_watermark` answers `true`
/// (MariaDB, [`snapshot_position_is_watermark`] below); `Ok(None)`: the server reports no
/// position, so it rules itself out (e.g. MySQL Community).
pub(crate) async fn snapshot_position(
    conn: &mut Conn,
    fail_first: Option<usize>,
    try_no: usize,
) -> Result<Option<Position>> {
    if fail_first.is_some_and(|n| try_no <= n) {
        bail!("injected snapshot fence failure");
    }
    // The one transaction lazyview keeps on a source (lv-super ruling 2026-11-26): read-only, no
    // row locks, and the only way MariaDB exposes the position readers can see
    // (`binlog_snapshot_*`). This is a visibility wait before reads, not a replay anchor, so a
    // plain position read (the raw write position passes commits in flight) would allow stale
    // rows nothing later corrects: `tests/visibility.rs` `visibility_snapshot_fence_exact`.
    // The session reads with READ COMMITTED; the snapshot needs REPEATABLE READ.
    conn.query_drop("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await?;
    conn.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")
        .await?;
    // The commit must run whatever the status read did: an open snapshot would poison the session.
    let read = snapshot_status(conn).await;
    let committed = conn.query_drop("COMMIT").await;
    let pos = read?;
    committed.context("committing the snapshot fence transaction")?;
    Ok(pos)
}

/// The binlog coordinates the session's consistent-snapshot transaction includes, as the two
/// `binlog_snapshot_%` status variables report them: `None` when the server reports no position
/// (an empty file counts as none). The caller owns the transaction: this reads, it does not
/// open or close one. (Also the position read of the engine's cascade seed, which owns its own
/// transaction.)
pub(crate) async fn snapshot_status(conn: &mut Conn) -> Result<Option<Position>> {
    let rows: Vec<(String, String)> = conn
        .query("SHOW SESSION STATUS LIKE 'binlog_snapshot_%'")
        .await
        .context("reading the binlog snapshot position")?;
    let mut file = None;
    let mut pos = None;
    for (k, v) in rows {
        match k.to_ascii_lowercase().as_str() {
            "binlog_snapshot_file" => file = Some(v),
            "binlog_snapshot_position" => pos = v.trim().parse::<u64>().ok(),
            _ => {}
        }
    }
    Ok(match (file, pos) {
        (Some(file), Some(pos)) if !file.is_empty() => Some(Position { file, pos }),
        _ => None,
    })
}

pub(crate) async fn load_table(
    conn: &mut Conn,
    schema: &str,
    name: &str,
    caps: SourceCaps,
    default_collations: &mut HashMap<String, Option<String>>,
) -> Result<Option<TableInfo>> {
    let Some(rows) = mysql::read_columns(conn, schema, name).await? else {
        return Ok(None);
    };
    for (_, _, _, cs, ..) in &rows {
        if let Some(cs) = cs.as_deref().map(str::to_ascii_lowercase) {
            if let Entry::Vacant(e) = default_collations.entry(cs) {
                let co = default_collation(conn, e.key()).await?;
                e.insert(co);
            }
        }
    }
    let columns = mysql::columns_from_rows(
        rows,
        caps,
        default_collations,
        unescape_generation_expression,
    );
    Ok(Some(
        mysql::finish_table(conn, schema, name, columns).await?,
    ))
}

/// MariaDB prints `GENERATION_EXPRESSION` as plain SQL, not string-escaped the way MySQL /
/// Percona print it: the text it gets is the SQL text it stands for (the identity that undoes
/// [`mysql::unescape_generation_expression`]).
pub(crate) fn unescape_generation_expression(text: &str) -> String {
    text.to_string()
}

/// How a JSON value binds as a parameter on MariaDB: it has no JSON cast type, so the JSON
/// text binds as a plain string (the MySQL family's answer, the cast, is in `mysql.rs`).
pub(crate) fn json_param() -> String {
    "?".to_string()
}

/// The collation `CAST(... AS CHAR CHARACTER SET charset)` yields on a MariaDB server: its
/// `character_set_collations` variable (a charset -> collation map) overrides the charset
/// default, and asking the server carries that override into the answer. None if unknown. Asked in
/// the shape [`crate::catalog::TEXT_PARAM_PREFIX`] binds a string in, so the answer is the collation
/// a bound value of this charset really carries.
pub(crate) async fn default_collation(conn: &mut Conn, charset: &str) -> Result<Option<String>> {
    if charset.is_empty()
        || !charset
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Ok(None);
    }
    let v = conn
        .query_first::<Option<String>, _>(format!(
            "SELECT CAST(COLLATION(CAST(UNHEX('') AS CHAR CHARACTER SET {charset})) AS CHAR)"
        ))
        .await
        .with_context(|| format!("default collation of character set {charset}"))?;
    Ok(v.flatten().map(|c| c.to_ascii_lowercase()))
}

// --- the cursor's rules: MariaDB's own ordering, the shared MySQL spelling ------------------

/// MariaDB orders cursors by the file's place in the index, then the offset inside it: `pos` is
/// a byte offset that restarts at every file (the stream's own [`position_rule`] moves it as
/// events fill the file), so it cannot order two files, while the file number grows with the
/// LSN. The rule is the MySQL family's one, reached through `mysql.rs`, never a copy.
pub(crate) fn cursor_key(p: &crate::source::Position) -> (u64, u64) {
    crate::source::mysql::position_key(p)
}

/// The text is the MySQL family's (`file:pos` and the optional `[g=…]`): a call into `mysql.rs`
/// for the split, never a copy. The set inside `[g=…]` is returned verbatim and read back by
/// MariaDB's own [`parse_gtid_set`].
pub(crate) fn parse(text: &str) -> Option<(crate::source::Position, Option<String>)> {
    crate::source::mysql::parse(text)
}

/// One token of the MariaDB GTID-list grammar as `(domain-server, lo, hi)`.
///
/// `parse_gtid_set` and the linear `dump_state_unnamed` scan both use this
/// parser, so whitespace, malformed tokens and window handling cannot drift
/// apart. The interval itself is not merged here.
fn parse_gtid_token(tok: &str) -> Option<(String, u64, u64)> {
    let tok = tok.trim();
    if tok.is_empty() {
        return None;
    }
    let mut f = tok.split('-');
    let (Some(dom), Some(server), Some(seq)) = (f.next(), f.next(), f.next()) else {
        return None;
    };
    let (Ok(d), Ok(s)) = (dom.trim().parse::<u32>(), server.trim().parse::<u32>()) else {
        return None;
    };
    let (lo, hi) = match (
        seq.trim().parse::<u64>(),
        f.next().map(|r| r.trim().parse::<u64>()),
    ) {
        // a single `seq` is the high-water mark: transactions 1..=seq.
        (Ok(a), None) => (1, a),
        // `seq1-seq2` is the explicit window seq1..=seq2.
        (Ok(a), Some(Ok(b))) => (a, b),
        _ => return None,
    };
    Some((format!("{d}-{s}"), lo, hi))
}

/// MariaDB's gtid-list grammar: comma-separated `domain-server-seq` (a high-water mark: every
/// transaction `1..=seq` for that `domain-server` pair, because MariaDB numbers them sequentially
/// per pair and `gtid_binlog_state` reports the last one written) or `domain-server-seq1-seq2` (an
/// explicit window `seq1..=seq2`, the shape `mariadb-binlog -j` / `SET @slave_connect_state` take).
/// The key is the `domain-server` pair. A token that is not a well-formed list entry is dropped,
/// never guessed. This is MariaDB's quirk: the MySQL family reads a bare number as one gno
/// ([`mysql::parse_gtid_set`]), MariaDB reads it as a prefix from 1.
pub(crate) fn parse_gtid_set(text: &str) -> mysql::GtidSet {
    let mut set = mysql::GtidSet::new();
    for tok in text.split(',') {
        let Some((pair, lo, hi)) = parse_gtid_token(tok) else {
            continue;
        };
        match set.entry(pair) {
            BtreeEntry::Occupied(mut entry) => {
                mysql::merge_interval(entry.get_mut(), lo, hi);
                if entry.get().is_empty() {
                    entry.remove();
                }
            }
            BtreeEntry::Vacant(entry) => {
                let mut intervals = Vec::new();
                mysql::merge_interval(&mut intervals, lo, hi);
                if !intervals.is_empty() {
                    entry.insert(intervals);
                }
            }
        }
    }
    set
}

/// MariaDB's merge of one transaction's GTID (`domain-server-seq`, the text
/// [`gtid`] renders from the stream's event) into the consumed set: the engine's call once per
/// committed transaction. The key is the `domain-server` pair, the value one number. Cost for a
/// known pair with I intervals: O(log K) borrowed lookup + O(log I) search + O(1) merge
/// (`mysql::merge_interval`; the sequential case skips the search). The tail moves in place, O(I),
/// only when the interval count changes: a new gap (`Vec::insert`, no allocation apart from
/// capacity growth) or a closed gap (the number bridges its two neighbours). A known pair allocates
/// no key `String`. A vacant pair explicitly allocates one owned key `String` and its first interval
/// `Vec` buffer (capacity 1); `BTreeMap` insertion can additionally allocate a node on growth. Its
/// ONE-interval normalization is O(1) and allocation-free. That vacant arm runs only for a new pair,
/// not for each later transaction once the pair exists. The pair is formatted into a 21-byte stack
/// buffer, whose capacity is two `u32` decimal strings and one dash. A token that is not a
/// well-formed `digits-digits-digits` returns `false` and changes nothing (dropped, never guessed).
pub(crate) fn merge_gtid(set: &mut mysql::GtidSet, gtid: &str) -> bool {
    let mut f = gtid.trim().split('-');
    let (Some(dom), Some(server), Some(seq), None) = (f.next(), f.next(), f.next(), f.next())
    else {
        return false;
    };
    let (Ok(d), Ok(s), Ok(n)) = (
        dom.trim().parse::<u32>(),
        server.trim().parse::<u32>(),
        seq.trim().parse::<u64>(),
    ) else {
        return false;
    };
    let mut key = super::StackKey::<21>::new();
    if write!(&mut key, "{d}-{s}").is_err() {
        return false;
    }
    let key = key.as_str();
    if let Some(ivals) = set.get_mut(key) {
        mysql::merge_interval(ivals, n, n);
        if ivals.is_empty() {
            set.remove(key);
        }
        return true;
    }

    // The borrowed stack key missed: this is the one place a key String is allocated.
    let key = key.to_owned();
    let mut ivals = Vec::with_capacity(1);
    mysql::merge_interval(&mut ivals, n, n);
    if !ivals.is_empty() {
        set.insert(key, ivals);
    }
    true
}

/// The consumed set as MariaDB gtid-list text: each interval its explicit window
/// `domain-server-lo-hi` (a bare `domain-server-n` would mean the high-water mark `1..=n`,
/// and the engine's intervals need not start at 1 when the reader joined mid-stream).
/// The shape [`parse_gtid_set`] and `SET @slave_connect_state` both read. std only.
/// This counted render is used by the adopted-cursor refusal path. The counter is stack-only; the
/// work is at most once per stream session: the event `Some(Err)` always ends the session
/// (`src/engine/stream.rs:1004`); a refused connect waits `Policy::CONNECT.cap` before the next
/// attempt (`src/engine/stream.rs:788`); so at most one handler run per `CONNECT.cap`. The session
/// start renders once only when the set changed and clones once; the handler reuses that text.
/// Never per event or row. The `GtidSet` invariant makes every visited entry a real interval
/// entry; there is no empty-entry skip or speculative charge in this render.
pub(super) fn render_list_counted(set: &mysql::GtidSet, work: &mut super::RenderWork) -> String {
    let mut out = String::new();
    for (pair, ivals) in set {
        debug_assert!(!ivals.is_empty(), "GtidSet values are non-empty");
        work.entries_rendered += 1;
        for (lo, hi) in ivals {
            work.tokens_rendered += 1;
            if !out.is_empty() {
                out.push(',');
            }
            out.push_str(pair);
            out.push('-');
            out.push_str(&lo.to_string());
            out.push('-');
            out.push_str(&hi.to_string());
        }
    }
    work.bytes_rendered = out.len();
    out
}

fn render_list_len_bounded_impl<'a>(
    entries: impl Iterator<Item = (&'a String, &'a Vec<(u64, u64)>)>,
    limit: usize,
    visits: Option<&mut usize>,
) -> Option<usize> {
    mysql::render_len_bounded_impl(
        entries,
        limit,
        |lo, hi| mysql::decimal_len(lo) + 1 + mysql::decimal_len(hi),
        visits,
    )
}

/// The byte length of [`render_list_counted`] without building its string. `None` means the
/// rendered length exceeds `limit`; the walk stops there and allocates nothing. The shared
/// `GtidSet` invariant means every visited entry has a real interval and pays only output bytes.
pub(super) fn render_list_len_bounded(set: &mysql::GtidSet, limit: usize) -> Option<usize> {
    render_list_len_bounded_impl(set.iter(), limit, None)
}

#[cfg(test)]
pub(super) fn render_list_len_bounded_counted(
    set: &mysql::GtidSet,
    limit: usize,
    visits: &mut usize,
) -> Option<usize> {
    render_list_len_bounded_impl(set.iter(), limit, Some(visits))
}

/// MariaDB's GTID dump: the `domain-server-seq` list of the start cursor's `[g=…]` text, in the
/// shape `SET @slave_connect_state` (and `mariadb-binlog -j`) take.
///
/// MariaDB has no GTID payload on the dump request — that is MySQL's `COM_BINLOG_DUMP_GTID`. A
/// replica asks for a GTID start by setting the two session variables [`prepare_dump`] sends and
/// then requesting an ordinary dump with **no file name**; the server starts the stream after the
/// list. So the request itself needs nothing flavor-shaped (no raw-stream access), and only this
/// list and those statements are MariaDB's.
///
/// The list carries one high-water mark per `domain-server` pair, which is what the server reads
/// from it (the same shape `@@GLOBAL.gtid_binlog_state` prints): `[g=…]` was parsed by
/// [`parse_gtid_set`], so a pair's transactions are `1..=seq` and the dump begins after `seq`.
///
/// A text with no usable transaction is an `Err`, never an empty list: an empty list asks the
/// server for the start of its oldest binlog, which is never what a resume meant (the safety bar:
/// never a silent wrong resume). The caller reports this as a cursor problem.
///
/// Cost note (owner rule): called once per binlog connection, where the start is decided; the
/// event path gains no byte, no allocation, no branch. std only — the copy set must not need a
/// GTID crate for one render.
pub(crate) fn dump_gtid_list(text: &str) -> Result<String> {
    let out = high_water(&parse_gtid_set(text));
    if out.is_empty() {
        bail!("the saved GTID list {text:?} leaves no transaction to resume after");
    }
    Ok(out)
}

/// One `domain-server-hi` line per pair of `set`, the shape MariaDB's own list syntax is
/// (`@@GLOBAL.gtid_binlog_state` prints exactly this). [`render_list_counted`]'s interval form
/// (`domain-server-lo-hi`) is what a cursor's `[g=…]` text carries, and it is **not** what a
/// server-side function reads: `MASTER_GTID_WAIT` answers `ERROR 1941 (HY000): Could not parse
/// GTID list` for it, so a wait handed that text never learns anything about the reader. Both
/// the dump's `SET @slave_connect_state` and the timed wait want this shape; the cursor keeps the
/// intervals because a resume must be able to say which transactions it consumed.
///
/// Collapsing a pair to its highest seq is the safe direction for a wait: waiting for the high
/// water mark waits for everything below it, so it can over-wait, never under-wait.
pub(crate) fn high_water(set: &mysql::GtidSet) -> String {
    high_water_counted_bounded(set, &mut super::RenderWork::default(), usize::MAX)
        .expect("usize::MAX cannot be exceeded")
}

/// The high-water render in one bounded walk. `cursor_bytes` charges the interval-form token that
/// the same entry would occupy in [`render_list_counted`], so the walk stops at the cursor byte
/// bound even before the shorter high-water text is built. `None` is the over-bound answer.
pub(super) fn high_water_counted_bounded(
    set: &mysql::GtidSet,
    work: &mut super::RenderWork,
    limit: usize,
) -> Option<String> {
    let mut out = String::new();
    let mut cursor_bytes = 0usize;
    let mut first = true;
    for (pair, ranges) in set {
        debug_assert!(!ranges.is_empty(), "GtidSet values are non-empty");
        work.entries_rendered += 1;
        let mut high = 0;
        for &(lo, hi) in ranges {
            work.tokens_rendered += 1;
            let separator = usize::from(!first);
            let token_len = pair
                .len()
                .checked_add(1)
                .and_then(|n| n.checked_add(mysql::decimal_len(lo)))
                .and_then(|n| n.checked_add(1 + mysql::decimal_len(hi)))
                .and_then(|n| n.checked_add(separator));
            let Some(token_len) = token_len else {
                work.bytes_rendered = out.len();
                return None;
            };
            cursor_bytes = match cursor_bytes.checked_add(token_len) {
                Some(n) if n <= limit => n,
                _ => {
                    work.bytes_rendered = out.len();
                    return None;
                }
            };
            first = false;
            high = high.max(hi);
        }
        if high == 0 {
            continue; // seq 0 names no transaction
        }
        let separator = usize::from(!out.is_empty());
        let line_len = pair
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_add(mysql::decimal_len(high)))
            .and_then(|n| n.checked_add(separator));
        let Some(line_len) = line_len else {
            work.bytes_rendered = out.len();
            return None;
        };
        if out.len().checked_add(line_len).is_none_or(|n| n > limit) {
            work.bytes_rendered = out.len();
            return None;
        }
        if separator != 0 {
            out.push(',');
        }
        out.push_str(pair);
        out.push('-');
        out.push_str(&high.to_string());
    }
    work.bytes_rendered = out.len();
    Some(out)
}

/// The GTID list of the batch wait (see [`high_water`]): what `MASTER_GTID_WAIT` can parse.
pub(crate) fn wait_list(set: &mysql::GtidSet) -> String {
    high_water(set)
}

/// Whether MariaDB can locate a binlog dump on this cursor's set at all.
///
/// `SET @slave_connect_state` is not a set the server filters events out of: it is the state the
/// dump starts *after*, and MariaDB answers it only for a state that names **every**
/// `domain-server` pair the node has written. In `contains_all_slave_gtid` (`sql/sql_repl.cc`), a
/// pair that a binlog file's `Gtid_list_log_event` carries but the requested state does not name
/// means "this slave needs that domain from its very first transaction", so the server searches
/// ever-older files; when none of the files it still has begins that domain, the dump dies with
/// `Could not find GTID state requested by slave in any binlog files. Probably the slave state is
/// too old and required binlog files have been purged` — and `@slave_gtid_strict_mode` never gets
/// a say, because the request dies while the file is being chosen.
///
/// So a reader whose set does not name a pair this node has written cannot anchor on GTIDs at all
/// — a writer with its own `gtid_domain_id`, a restored or multi-source history, a node whose
/// `gtid_binlog_state` was reloaded by hand. The reader of this set is the one that has to know:
/// a state the node cannot locate keeps the dump on its file/pos anchor, because the position asks
/// for nothing the server has to recognize, so the resume still happens. `node_state` is
/// `@@GLOBAL.gtid_binlog_state` and `saved` the cursor's `[g=…]` text; a node that has written
/// nothing has no pair to name, so it answers true.
pub fn dump_state_covers(node_state: &str, saved: &str) -> bool {
    dump_state_unnamed(node_state, saved).is_none()
}

/// Stack-only work counters for the counted two-size test. The public entry point supplies a dummy
/// counter; production has no test-only branch and no counter allocation.
#[derive(Default)]
pub(crate) struct DumpStateWork {
    pub(crate) tokens_parsed: usize,
    pub(crate) set_inserts: usize,
    pub(crate) lookups: usize,
    pub(crate) saved_pairs: usize,
}

/// The implementation behind [`dump_state_unnamed`], shared with the crate's counted refusal-path
/// test. The counter is stack-only; production supplies a dummy through the public wrapper.
/// Cost (guard R3): every call scans every saved token and every node-state token once,
/// O(T_saved + D_node). `node_state` has one token per GTID domain-server pair reported by the
/// server, a server-configuration bound rather than a data/row bound. The engine callers refuse
/// `saved.len() > MAX_CURSOR_BYTES` before this walk. The scan allocates one `String` per
/// successfully parsed domain token plus the saved `HashSet` and its storage; duplicate tokens can
/// allocate transient strings. `Engine::set_refused` calls it once per missing-binlog refusal,
/// event-driven rather than per event or row; the ordinary stream connect precheck calls it once
/// per that connect.
pub(crate) fn dump_state_unnamed_counted(
    node_state: &str,
    saved: &str,
    work: &mut DumpStateWork,
) -> Option<String> {
    let mut saved_pairs: HashSet<String, foldhash::fast::RandomState> = HashSet::default();

    for tok in saved.split(',') {
        work.tokens_parsed += 1;
        let Some((pair, lo, hi)) = parse_gtid_token(tok) else {
            continue;
        };
        // `merge_interval` drops a reversed window; only a positive high end names a pair.
        if lo > hi || hi == 0 {
            continue;
        }
        work.set_inserts += 1;
        saved_pairs.insert(pair);
    }
    work.saved_pairs = saved_pairs.len();

    let mut missing: Option<String> = None;
    for tok in node_state.split(',') {
        work.tokens_parsed += 1;
        let Some((pair, lo, hi)) = parse_gtid_token(tok) else {
            continue;
        };
        if lo > hi || hi == 0 {
            continue;
        }
        work.lookups += 1;
        if saved_pairs.contains(&pair)
            || missing
                .as_ref()
                .is_some_and(|current| pair.as_str() >= current.as_str())
        {
            continue;
        }
        missing = Some(pair);
    }
    missing
}

/// The pair [`dump_state_covers`] would refuse a dump over: the first `domain-server` pair this
/// node's state carries that `saved` does not name, or `None` when the state can anchor a dump.
///
/// The engine logs it when one of its conditions holds a run back to the file/pos anchor, so an
/// operator — and a test that has to say which rule fired — reads the pair out of the line instead
/// of guessing from `set_bytes=0`. It is what `SHOW BINLOG EVENTS`' `Gtid_list` row names for that
/// domain. Public because the rule is the engine's own: a test that expects one anchor or the other
/// asks the product, rather than reading `sql_repl.cc` and writing its own copy of the check.
///
/// Cost when called by `Engine::set_refused` (guard R3): once per missing-binlog refusal,
/// event-driven rather than per event or row. Each call scans both inputs once, O(T_saved + D_node),
/// where `node_state` has one token per GTID domain-server pair reported by the server (a
/// server-configuration bound, not a data bound). It allocates one `String` per successfully
/// parsed domain token plus the saved `HashSet` and its storage; duplicate tokens can allocate
/// transient strings. There is no interval merging, vector, or sort. The saved cursor column is
/// `MEDIUMTEXT` (`src/meta.rs:275`), and `save_position` refuses above `MAX_CURSOR_BYTES =
/// 16,252,927` (`src/meta.rs:100-126,1914-1916`) — the stricter cursor sibling of #600's
/// `state_text` guard (`src/meta.rs:205-220`). The shortest accepted positive MariaDB token is
/// `0-0-1` (5 bytes, `src/source/maria.rs:409-431`), so `saved_pairs <= 16,252,927 / 5 =
/// 3,250,585`; commas and cursor overhead only reduce it. Engine callers refuse an oversized
/// in-memory set before this scan (`src/engine/startup.rs`, `src/engine/stream.rs`), so the saved
/// walk is bounded by that schema limit. The ordinary stream connect precheck also calls this once
/// per connect.
pub fn dump_state_unnamed(node_state: &str, saved: &str) -> Option<String> {
    let mut work = DumpStateWork::default();
    dump_state_unnamed_counted(node_state, saved, &mut work)
}

/// MariaDB's answer to `Flavor::dump_anchor_gap`: the pair its server would refuse a dump over, or
/// `None` when the state can anchor one. This is the flavor's rule and nobody else's — the engine
/// asks [`crate::source::Flavor::dump_anchor_gap`] and reaches it here (S4f), which is why
/// [`dump_state_unnamed`] stays the one definition of the check.
pub(crate) fn dump_anchor_gap(node_state: &str, saved: &str) -> Option<String> {
    dump_state_unnamed(node_state, saved)
}

/// MariaDB's answer to `Flavor::dump_anchor_needs_state`: `true` — the rule compares the saved set
/// against what this node has written, so the question is about the server and its state has to be
/// read (one status read per connect attempt, on the connect path; the event path gains nothing).
pub(crate) const DUMP_ANCHOR_NEEDS_STATE: bool = true;

/// MariaDB's statement of *which server* it is: its `server_id` with the GTID domain its events are
/// numbered in, the pair a saved position is only meaningful beside. The engine asks one question of
/// the flavor ([`crate::source::Flavor::identity_sql`]) and this file answers with the variables
/// that hold the answer on these servers, where the MySQL family names a uuid
/// (`mysql::IDENTITY_SQL`): a MariaDB server of the same uuid is a different writer.
pub(crate) const IDENTITY_SQL: &str =
    "SELECT CAST(CONCAT(@@server_id, ':', @@gtid_domain_id) AS CHAR)";

/// The two session statements that make MariaDB answer the ordinary `COM_BINLOG_DUMP` of
/// [`crate::binlog::stream`] (no file name, the minimum position) from a GTID position:
/// `@slave_connect_state` is the list to resume after, and `@slave_gtid_strict_mode = 1` makes the
/// server refuse a list whose transactions its binlog held and no longer has — a purged resume
/// point becomes the typed position-gone error instead of a dump from the oldest binlog (the same
/// reason a real GTID replica sets it). What strict mode does *not* refuse is a `domain-server`
/// pair the node has never written: that question is answered before the request, by
/// [`crate::source::gtid_covers`], never by trusting the packet. The third statement a real
/// replica sends, `@slave_gtid_ignore_duplicates`, decides what a *replica* applies and is
/// not read by the dump thread, so it stays at its default here.
///
/// Cost note: two statements per binlog connection, on the connect path only.
pub(crate) async fn prepare_dump(conn: &mut Conn, list: &str) -> Result<()> {
    conn.query_drop(format!("SET @slave_connect_state = '{list}'"))
        .await
        .with_context(|| format!("SET @slave_connect_state = '{list}'"))?;
    conn.query_drop("SET @slave_gtid_strict_mode = 1")
        .await
        .context("SET @slave_gtid_strict_mode = 1")
}

/// The MariaDB subset question for [`crate::source::gtid_covers`]: does this node's
/// `@@GLOBAL.gtid_binlog_state` include `saved`? Compared in flavor code over the parsed lists
/// (MariaDB has no server-side subset function to hand the question to), reusing the shared
/// interval rule through `mysql.rs`. A cursor with no set covers trivially.
/// MariaDB's GTID visibility wait (read-endpoint plan PR G, sibling of
/// [`mysql::gtid_wait`]): `MASTER_GTID_WAIT(<domain-server-seq list>, <ceil_s>)` — the wait is
/// one statement per read batch, timed by the server itself, never a client loop. `Ok(Some(Some(0)))`:
/// visible; anything else means "not approved", the caller owns the meaning (fail-closed).
pub(crate) async fn gtid_wait(
    conn: &mut Conn,
    list: &str,
    ceil_s: u64,
) -> Result<Option<Option<i64>>> {
    Ok(conn
        .exec_first("SELECT MASTER_GTID_WAIT(?, ?)", (list, ceil_s as i64))
        .await?)
}

/// The read-endpoint pre-flight of MariaDB (PR G §6), on the read connection, asked only when
/// the host's read-endpoint setting is set (`setting` below). Refuses, never warns: an
/// unfenceable reader would serve stale rows with no signal.
pub(crate) async fn read_preflight(conn: &mut Conn, _ceil_s: u64, setting: &str) -> Result<()> {
    // Galera first, because its member is fenced by something else entirely (§6.4): a member has no
    // replica applier, so the wait below is a question it cannot answer for a position its own
    // history holds. Asking it here would refuse the one configuration the plan supports (the lane
    // runs `wsrep_gtid_mode=ON` on every member), and asking it per batch refused 152 reads of a
    // position the member reported in `gtid_binlog_state`. What a member IS fenced by is the
    // provider's session-causal guard plus a coverage check of its own state, so those two are what
    // the pre-flight proves.
    if mysql::is_wsrep_node(conn).await? {
        if mysql::var_opt(conn, "SELECT CAST(@@GLOBAL.wsrep_sync_wait AS CHAR)")
            .await?
            .is_none()
        {
            bail!(
                "the read endpoint is refused: a Galera node without wsrep_sync_wait cannot \
                 give session-causal reads — unset {setting}"
            );
        }
        // The statement the fence asks per batch, proven here with the wait proven for a replica:
        // grants and the GTID state answer in the server's own words. `wsrep_gtid_mode` is not
        // asked, whatever the MySQL family's pre-flight asks, for the reason in the note below.
        let state: Option<Option<String>> = conn
            .exec_first("SELECT CAST(@@GLOBAL.gtid_binlog_state AS CHAR)", ())
            .await
            .with_context(|| {
                format!(
                    "the read endpoint cannot read @@GLOBAL.gtid_binlog_state (GTIDs? grants?) — \
                     a member whose own GTID state cannot be read cannot be fenced exactly; \
                     unset {setting}"
                )
            })?;
        if state.flatten().is_none() {
            bail!(
                "the read endpoint is refused: @@GLOBAL.gtid_binlog_state answered NULL (GTIDs \
                 off?) — a member that keeps no GTID state cannot be checked for the position a \
                 read needs; unset {setting}"
            );
        }
        // Deliberately no `wsrep_gtid_mode` check, whatever the MySQL family's pre-flight asks: the
        // Galera lane runs the mode ON on every member (docker-compose.test.yml sets it with
        // `wsrep_gtid_domain_id`, and the lane asserts it per member), so a member's set *is*
        // cluster-continuous and a refusal on that variable would turn away the configuration the
        // plan supports.
        return Ok(());
    }
    // Strict mode on: with `gtid_strict_mode = OFF` MariaDB lets the node take direct
    // non-transactional writes that carry no GTID, so a satisfied `MASTER_GTID_WAIT` can still
    // miss rows — a silent-divergence hazard. The MySQL family's pre-flight refuses `gtid_mode
    // != ON` with the same consequence (one ERROR line, the run stops); this is its MariaDB
    // sibling, in the wait refusals' own words.
    let strict = mysql::var_opt(conn, "SELECT CAST(@@GLOBAL.gtid_strict_mode AS CHAR)").await?;
    if strict.as_deref() != Some("ON") {
        bail!(
            "the read endpoint is refused: gtid_strict_mode is {} (must be ON) — a replica \
             without strict GTID mode cannot be fenced exactly; unset {setting} or enable \
             gtid_strict_mode on the reader",
            strict.as_deref().unwrap_or("<absent>")
        );
    }
    // The wait itself, with timeout 0 (§6.3): function existence, grants and the GTID state all
    // answer through it in the server's own words. `0-0-0` in the node's own domain id is
    // trivially executed, so a healthy node answers 0.
    let r: Option<Option<i64>> = conn
        .exec_first(
            "SELECT MASTER_GTID_WAIT(CONCAT(@@server_id, '-0-0'), 0)",
            (),
        )
        .await
        .with_context(|| {
            format!(
                "the read endpoint cannot run MASTER_GTID_WAIT (grants? GTIDs? gtid_strict_mode?) \
                 — a reader whose wait does not run cannot be fenced exactly; unset {setting}"
            )
        })?;
    match r {
        Some(Some(0)) => {}
        Some(Some(n)) => bail!(
            "the read endpoint is refused: MASTER_GTID_WAIT answered {n} for a position it \
             should already have — unset {setting}"
        ),
        Some(None) | None => bail!(
            "the read endpoint is refused: MASTER_GTID_WAIT answered NULL (GTID state unreadable) \
             — a replica without GTIDs cannot be fenced exactly; unset {setting}"
        ),
    }
    Ok(())
}

/// Prepares the read connection (PR G §3, Galera row): `wsrep_sync_wait=1` gives every read on
/// it session-causal (monotonic) reads, server-side. The read connection carries nothing but
/// read batches (PR G §2), so asking it once per connection is exactly the plan's "for the
/// duration of one read batch" — zero statements per batch, zero per event. The provider's own
/// bound is asked of `wsrep_sync_wait_timeout`; where the server does not know that variable the
/// provider default stays (the batch's GTID wait above remains the freshness bound — a stalled
/// applier hangs the read, it never answers stale).
///
/// Answers whether this is a wsrep node, which is what the engine remembers on the read role to
/// decide how a batch fences (the read role's wait, `read_wait_on` of the engine's read path): a
/// member has no applier to wait for, so it is fenced by this guard plus a coverage check of its
/// own GTID state, not by `MASTER_GTID_WAIT`.
pub(crate) async fn init_read_session(conn: &mut Conn, ceil_s: u64) -> Result<bool> {
    let wsrep = mysql::is_wsrep_node(conn).await?;
    if wsrep {
        conn.query_drop("SET SESSION wsrep_sync_wait = 1").await?;
        // The bound is asked, not demanded: an older provider without the variable keeps its
        // own default (see the doc line above).
        let _ = conn
            .query_drop(format!("SET SESSION wsrep_sync_wait_timeout = {ceil_s}"))
            .await;
    }
    Ok(wsrep)
}

pub(crate) async fn gtid_covers(conn: &mut Conn, saved: Option<&str>) -> Result<bool> {
    let Some(saved) = saved.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(true);
    };
    let saved = parse_gtid_set(saved);
    let st = crate::binlog::gtid_state(conn).await?;
    let state = st.binlog_state.unwrap_or_default();
    Ok(mysql::gtid_subset(&saved, &parse_gtid_set(&state)))
}

/// The 4-byte header floor is the shared one too.
pub(crate) fn normalize(p: &crate::source::Position) -> crate::source::Position {
    crate::source::mysql::normalize(p)
}

/// MariaDB answers `SHOW BINARY LOGS` the same way, so it asks through `mysql.rs`.
pub(crate) async fn can_resume(
    conn: &mut mysql_async::Conn,
    at: &crate::source::Position,
) -> anyhow::Result<bool> {
    crate::source::mysql::can_resume(conn, at).await
}

#[cfg(test)]
mod tests {
    use super::{dump_state_unnamed, dump_state_unnamed_counted, parse_gtid_token, DumpStateWork};

    /// Two saved tokens per distinct pair make the distinction between insert attempts and the
    /// distinct-pair set visible; node tokens are distinct and missing from the saved set.
    fn states(pairs: usize) -> (String, String) {
        let mut saved = String::new();
        let mut node = String::new();
        for i in 0..pairs {
            for _ in 0..2 {
                if !saved.is_empty() {
                    saved.push(',');
                }
                saved.push_str(&format!("{}-1-1", i + 1));
            }
            if !node.is_empty() {
                node.push(',');
            }
            node.push_str(&format!("{}-1-1", pairs + i + 1));
        }
        (node, saved)
    }

    #[test]
    fn dump_state_unnamed_work_is_linear_at_two_sizes() {
        let small_pairs = 4;
        let large_pairs = small_pairs * 10;
        let (small_node, small_saved) = states(small_pairs);
        let (large_node, large_saved) = states(large_pairs);

        let mut small_work = DumpStateWork::default();
        let small = dump_state_unnamed_counted(&small_node, &small_saved, &mut small_work);
        let mut large_work = DumpStateWork::default();
        let large = dump_state_unnamed_counted(&large_node, &large_saved, &mut large_work);
        assert!(small.is_some(), "the small input must find a missing pair");
        assert!(large.is_some(), "the large input must find a missing pair");
        assert_eq!(
            dump_state_unnamed(&small_node, &small_saved).as_deref(),
            small.as_deref(),
            "the public dummy-counter path must run the same implementation"
        );

        // The counts are deliberately non-zero and include duplicate saved tokens: the set has
        // only `pairs` entries while the work still scans every token and attempts every insert.
        let small_counts = [
            small_work.tokens_parsed,
            small_work.set_inserts,
            small_work.lookups,
            small_work.saved_pairs,
        ];
        let large_counts = [
            large_work.tokens_parsed,
            large_work.set_inserts,
            large_work.lookups,
            large_work.saved_pairs,
        ];
        assert_eq!(small_counts, [12, 8, 4, 4]);
        assert_eq!(large_counts, [120, 80, 40, 40]);
        for (small, large) in small_counts.into_iter().zip(large_counts) {
            assert_eq!(large, small * 10, "work did not scale linearly at 1x/10x");
        }
    }

    /// The schema bound is arithmetic on the real saved-cursor limit, not a topology estimate.
    /// `0-0-1` is the shortest accepted token with a positive high end (five bytes); commas and
    /// the cursor's file/position wrapper can only make the pair count smaller.
    #[test]
    fn saved_pair_cap_uses_the_shortest_accepted_token() {
        let (pair, lo, hi) = parse_gtid_token("0-0-1").expect("the shortest positive token parses");
        assert_eq!((pair.as_str(), lo, hi), ("0-0", 1, 1));
        assert_eq!("0-0-1".len(), 5);
        // `meta` is a service module, so the library shape cannot name it. Keep the
        // schema-bound assertion behind the same feature gate as the module; the
        // parser and token-width checks above still run in both shapes.
        #[cfg(feature = "service")]
        {
            assert_eq!(crate::meta::MAX_CURSOR_BYTES, 16_252_927);
            assert_eq!(
                crate::meta::MAX_CURSOR_BYTES / "0-0-1".len(),
                3_250_585,
                "16,252,927 saved bytes / 5 bytes per token"
            );
        }
    }
}
