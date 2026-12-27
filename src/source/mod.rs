//! The flavor-neutral side of a replication source: where it is (`Position`), what it is
//! (`Flavor`, `SourceCaps`, `ServerInfo`), what its stream yielded (`Item`, `RowsKind`) and what
//! an error from it means (`MissingBinlog`, `is_missing_binlog`, `is_access_denied`,
//! `is_duplicate_server_id`).
//!
//! These types name the source, not the wire protocol, so they live here rather than in
//! [`crate::binlog`]: the reader, the engine and the catalog all speak them, and only `binlog`
//! talks `mysql_async`. Flavor-specific code joins them in this module as it leaves `binlog`.
//!
//! Host-neutral by design (the generic guard's H2 module rule, `.claude/agents/generic-guard.md`):
//! these types describe a source, not a host — no `crate::` host module, per-flavor behaviour
//! stays in the flavor modules.
//!
//! Host code stays out of this directory by design (decision D5): host-side PostgreSQL source
//! code lives in `pgsrc`, declared from `src/lib.rs`.

/// The MySQL-family side (MySQL and Percona run the same server): preflight, the status
/// statement spelling, GTID text, transaction payloads, the QUERY/XA classifications and the
/// rows decode twin. MariaDB reaches what it shares through it, never by copy, and
/// Percona reaches all of it through `percona.rs`.
pub mod mysql;

/// The dead-stream detector from the #669 fix, public for any host that reads a replication
/// stream (lwf-super's request of 2026-12-15). It lives here rather than in `engine` because
/// `engine` is gated on `service` and lazy-wire-fire builds with `default-features = false`, so
/// `pub` inside `engine` would not reach it; this module is in the library shape it really builds.
/// It is host-neutral like the rest of the shared modules — std and `tokio`'s coop budget only, no
/// host type — and the engine reaches it from here. See [`liveness`] for how a host drives it.
pub mod liveness;

use std::cmp::Ordering;

use mysql_async::binlog::events::{BinlogEventHeader, Event};

pub(crate) mod maria;
pub(crate) mod percona;

/// The PostgreSQL text codec: the parsers that turn a value PostgreSQL *printed* (a diff read of
/// the target's own rows, or one cell of a pgoutput tuple) into a `Value`. The source's row decode
/// and the target's diff read call the same ones — one codec, one home (issue #57 §0.2).
pub(crate) mod pgtext;

/// The PostgreSQL flavor's host-neutral rules (D5): the LSN text, the numeric order and the carried
/// cluster identity of a [`Cursor`], plus the family's capability answers — the siblings of what
/// `mysql.rs` and `maria.rs` hold for the MySQL family. Everything that reaches the PostgreSQL
/// server is host code and lives in [`crate::pgsrc`], declared from `src/lib.rs`; this module
/// shares nothing with it but the text of an LSN, which is what keeps this module host-neutral.
pub(crate) mod postgres;

/// The MariaDB anchor rule, public because it is the product's own: a run whose saved set does not
/// name every pair the node's state carries anchors on file and position, not on the set (see
/// [`maria::dump_state_covers`]). A test that has to say which anchor it expects asks here instead
/// of keeping a second copy of what `sql/sql_repl.cc`'s `contains_all_slave_gtid` does.
pub use maria::{dump_state_covers, dump_state_unnamed};

/// The binlog coordinate a stream read hands back: `pos` is the offset of the next event to read.
/// It is the *wire* shape, known inside the source layer and to whoever opens the stream; what
/// the engine and the metadata tables hold is [`Cursor`], which says nothing about files.
///
/// Embedder seam: the fields, `Ord` and `Display` are read from outside this crate.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Position {
    pub file: String,
    pub pos: u64,
}

/// `clone_from` reuses the file name's buffer: the boundaries a reader and the dedup core move
/// forward once per transaction then allocate nothing (a derived `Clone` would allocate a new
/// `String` every time).
impl Clone for Position {
    fn clone(&self) -> Self {
        Position {
            file: self.file.clone(),
            pos: self.pos,
        }
    }

    fn clone_from(&mut self, source: &Self) {
        self.file.clone_from(&source.file);
        self.pos = source.pos;
    }
}

impl PartialOrd for Position {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Position {
    fn cmp(&self, other: &Self) -> Ordering {
        // Embedder seam: the binlog-side ordering, by the MySQL-family file-sequence rule that
        // [`mysql::position_key`] owns. The generic side orders [`Cursor`]s, whose rule is the
        // flavor's.
        mysql::position_key(self).cmp(&mysql::position_key(other))
    }
}

impl std::fmt::Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.file, self.pos)
    }
}

/// Where the source has got to, as everything outside the flavor modules knows it: an **opaque,
/// ordered piece of text**. The engine compares, logs and persists this; the metadata tables
/// store the [`Display`] text. What is behind it — a binlog file and offset for the MySQL family,
/// the same pair for MariaDB too (its offset restarts at every file, so its rule orders by the
/// file's place in the index as well), an LSN for PostgreSQL — is the flavor's
/// business: [`mysql::cursor_key`] and [`maria::cursor_key`] hold the ordering rules,
/// [`postgres::cursor::cursor_key`] the numeric one behind the `0/1C298628` text,
/// [`mysql::parse`] the spelling, and the 4-byte file-header floor that made a raw offset of a
/// fresh file meaningless (`pos.max(4)`) is [`mysql::floor_offset`]. The generic side gets
/// ordering, equality, `Display` and a parse — never a file name or an offset.
///
/// A cursor can also carry the GTID state of the source it came from ([`Cursor::gtid`]): the
/// canonical set text the flavor module has consumed, appended to the text as `[g=…]` (§ the
/// resume-by-GTID plan). It is *carried*, never ordered or compared — the ordering coordinate
/// stays `file:pos` — so the `[g=…]` part is what lets a resume request be answered on another
/// server whose `file:pos` means nothing here. It is `None` on every cursor a non-GTID source
/// produces, so the text is byte-for-byte the pre-GTID `file:pos`.
#[derive(Debug, Clone)]
pub struct Cursor {
    flavor: Flavor,
    at: Position,
    gtid: Option<String>,
}

impl Cursor {
    /// The cursor of a binlog coordinate, under `flavor`'s rules (a real file never starts
    /// before its 4-byte header).
    pub fn from_position(flavor: Flavor, at: &Position) -> Cursor {
        Cursor {
            flavor,
            at: match flavor {
                Flavor::MySql | Flavor::Percona => mysql::normalize(at),
                Flavor::MariaDb => maria::normalize(at),
                // The LSN text is stored canonical with its number beside it; a text that is not
                // one becomes no position (the safe direction, in `postgres::cursor::normalize`).
                Flavor::Postgres => postgres::cursor::normalize(at),
            },
            gtid: None,
        }
    }

    /// The cursor of a file and offset read from the source's own words (a status variable, a
    /// row of the metadata tables).
    pub fn from_parts(flavor: Flavor, file: String, pos: u64) -> Cursor {
        Cursor::from_position(flavor, &Position { file, pos })
    }

    /// No position yet: the source was never read (an empty file is the one spelling of it).
    pub fn none(flavor: Flavor) -> Cursor {
        Cursor::from_parts(flavor, String::new(), 0)
    }

    /// Whether this is a position at all — the shape `!file.is_empty()` had before the cursor.
    pub fn is_some(&self) -> bool {
        !self.at.file.is_empty()
    }

    /// The binlog coordinate to open a stream from / to answer the server's own questions with.
    pub fn to_position(&self) -> Position {
        self.at.clone()
    }

    /// Whether this cursor stands exactly at `at`: [`Self::to_position`] compared, without the copy.
    pub(crate) fn is_at(&self, at: &Position) -> bool {
        self.at == *at
    }

    /// The flavor whose rules spell this cursor's text — what `binlog_cursor` is stored and read
    /// under.
    pub fn flavor(&self) -> Flavor {
        self.flavor
    }

    /// The GTID state this cursor carries, as the flavor's canonical set text (MySQL/Percona:
    /// `uuid:interval,…`; MariaDB: a `domain-server-seq` list) — the transactions the reader has
    /// consumed, which is what a resume on another server is checked against. `None` on a cursor
    /// from a source that reports no GTIDs, and on every cursor built before a GTID source put
    /// one here. Ordering and equality ignore it (see [`Cursor`]).
    ///
    /// The PostgreSQL flavor carries the same container with a different payload: not a set but
    /// the cluster identity — `system_identifier:database:timeline=N`, the failover plan §3 — that
    /// `pgsrc::resume::verdict` compares before a saved position is trusted. The timeline IS in it
    /// (PR H3 wired the check, and the check needs the fact): a saved position on an older
    /// timeline is the one case that separates "this standby inherited that WAL" from "this
    /// standby never had it", and a newer timeline is no stop by itself — the verdict judges it by
    /// the branch point in the server's history file, so a promote that inherited the position
    /// goes on. Ordered never, carried always, exactly the contract this field already kept for
    /// GTIDs: [`Cursor`]'s `Ord`, `Eq` and `Hash` do not look at this text at all.
    pub fn gtid(&self) -> Option<&str> {
        self.gtid.as_deref()
    }

    /// The same cursor now carrying `gtid` — the set a GTID dump request starts from. Additive
    /// API (PR A); the set is the flavor's to canonicalize and the engine's to keep
    /// merged (it never reaches the per-event path, only the cursor a stream is opened from and
    /// the status row it is saved to).
    pub fn with_gtid(mut self, gtid: Option<String>) -> Cursor {
        self.gtid = gtid;
        self
    }
}

impl PartialOrd for Cursor {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Cursor {
    fn cmp(&self, other: &Self) -> Ordering {
        // One engine has one source, so the flavors match in practice; the flavor first and the
        // pair last keep `Ord` total and consistent with `Eq` when they do not.
        let key = |c: &Cursor| match c.flavor {
            Flavor::MySql | Flavor::Percona => mysql::cursor_key(&c.at),
            Flavor::MariaDb => maria::cursor_key(&c.at),
            // The numeric LSN, the server's own order — never the text (`0/10` sorts before
            // `0/9` as text, after it as LSNs); the rule lives with the flavor.
            Flavor::Postgres => postgres::cursor::cursor_key(&c.at),
        };
        (self.flavor as u8, key(self), &self.at.file, self.at.pos).cmp(&(
            other.flavor as u8,
            key(other),
            &other.at.file,
            other.at.pos,
        ))
    }
}

impl PartialEq for Cursor {
    fn eq(&self, other: &Self) -> bool {
        self.flavor == other.flavor && self.at == other.at
    }
}

impl Eq for Cursor {}

impl std::hash::Hash for Cursor {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (self.flavor as u8, &self.at.file, self.at.pos).hash(state);
    }
}

impl std::fmt::Display for Cursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The text the metadata tables hold; identical in shape to the position it replaces, so
        // logs and the saved position read the same across the format bump. The optional `[g=…]`
        // part carries the GTID state where the source has it (flavor-owned grammar, parsed back
        // by the flavor's `parse`); its absence is byte-for-byte the pre-GTID text.
        match self.flavor {
            // The PostgreSQL text is the LSN as the server prints it (`0/1C298628`) — never a
            // `file:pos` — and the `[g=…]` container carries the cluster identity H3 compares
            // (never orders; see [`Cursor::gtid`]).
            Flavor::Postgres => postgres::cursor::fmt_text(
                &self.at,
                self.gtid.as_deref().filter(|g| !g.is_empty()),
                f,
            ),
            Flavor::MySql | Flavor::MariaDb | Flavor::Percona => {
                match self.gtid.as_deref().filter(|g| !g.is_empty()) {
                    Some(g) => write!(f, "{}:{}[g={}]", self.at.file, self.at.pos, g),
                    None => write!(f, "{}:{}", self.at.file, self.at.pos),
                }
            }
        }
    }
}

/// Whether the source still serves `cursor` — the question `binlog_exists(file)` asked when the
/// policy was keyed on a file name. Per flavor: the MySQL family asks its own log index, MariaDB
/// reaches the same code through `mysql.rs` (never a copy). A cursor the source no longer serves
/// is a lost slot: the caller's `on_missing_binlog` policy applies to it, and
/// [`SourceCaps::cursor_purgeable`] says whether losing one this way is something the source does
/// on its own. A failed question is an error, never a `false`.
pub async fn can_resume(conn: &mut mysql_async::Conn, cursor: &Cursor) -> anyhow::Result<bool> {
    let at = cursor.to_position();
    match cursor.flavor {
        Flavor::MySql | Flavor::Percona => mysql::can_resume(conn, &at).await,
        Flavor::MariaDb => maria::can_resume(conn, &at).await,
        // The explicit refusal is the point: `SHOW BINARY LOGS` has nothing to say about a
        // PostgreSQL slot, and guessing from the cursor text is the silent gap the failover plan
        // (ha §3) was written against. The slot row answers instead — `pgsrc::resume::verdict`.
        Flavor::Postgres => postgres::cursor::resume_bails("can_resume", cursor),
    }
}

/// Identity of the server `conn` reached: a binlog position, and every position a run holds, means
/// something only on the server whose binlog it names. The *statement* is the flavor's
/// ([`Flavor::identity_sql`], S4f), so this holds no table of per-product SQL either. Asked once per
/// connection, never on the event path: by the start (the identity a saved cursor is attributed to)
/// and by a binlog connection before its dump is requested
/// ([`crate::binlog::BinlogReader::connect_on`], #684).
pub(crate) async fn server_identity(
    conn: &mut mysql_async::Conn,
    flavor: Flavor,
) -> anyhow::Result<String> {
    use mysql_async::prelude::Queryable;
    let sql = flavor.identity_sql()?;
    let v: Option<Option<String>> = conn.query_first(sql).await?;
    Ok(v.flatten().unwrap_or_default())
}

/// Whether the source on `conn` has executed **every** transaction named by `saved`'s GTID set —
/// the subset question a resume on another server asks before it trusts a cursor whose `file:pos`
/// is meaningless there (`saved ⊆ source.gtid_executed`, the safety bar of the resume-by-GTID
/// plan). A saved cursor with no GTID set is the upgrade case and covers trivially: there is
/// nothing to check, so the file/pos and identity rules answer for it. Per flavor the read is the
/// server's own words and the grammar is the flavor's: MySQL/Percona compare against
/// `@@GLOBAL.gtid_executed`, MariaDB against `@@GLOBAL.gtid_binlog_state`; the interval math is
/// shared (MariaDB reaches it through `mysql.rs`, never a copy). A failed question is an error,
/// never a silent `false`.
pub async fn gtid_covers(conn: &mut mysql_async::Conn, saved: &Cursor) -> anyhow::Result<bool> {
    match saved.flavor {
        Flavor::MySql | Flavor::Percona => mysql::gtid_covers(conn, saved.gtid.as_deref()).await,
        Flavor::MariaDb => maria::gtid_covers(conn, saved.gtid.as_deref()).await,
        // A PostgreSQL cursor's carried field is a cluster identity, not a set — `@@GLOBAL.gtid_executed`
        // is not a question it can be checked against. The identity comparison belongs to the same
        // verdict as the slot row: `pgsrc::resume::verdict` (ha §3.2), which is also where the
        // timeline-is-never-identity rule lives.
        Flavor::Postgres => postgres::cursor::resume_bails("gtid_covers", saved),
    }
}

/// One flavor's set text into the shared interval shape ([`mysql::GtidSet`]): the grammar is
/// the flavor's (`mysql.rs` and `maria.rs` each own their `parse_gtid_set`), the shape is
/// shared so the engine's comparisons need no branch.
pub fn parse_set(flavor: Flavor, text: &str) -> mysql::GtidSet {
    match flavor {
        Flavor::MySql | Flavor::Percona => mysql::parse_gtid_set(text),
        Flavor::MariaDb => maria::parse_gtid_set(text),
        // The flavor has no set grammar: its `[g=…]` carries a cluster identity, never intervals.
        // The empty set is the safe answer — nothing is claimed covered, and `gtid_covers`
        // refuses this flavor anyway, so nothing can read the claim.
        Flavor::Postgres => mysql::GtidSet::new(),
    }
}

/// Merge one stream GTID (`uuid:gno` / `uuid:tag:gno`, or `domain-server-seq`) into the
/// consumed set — the engine's per-committed-transaction call. The grammar is the flavor's;
/// a known key costs O(log K) borrowed lookup + O(log I) search + O(1) merge, with no key `String`
/// allocation (I = that key's intervals). The tail moves in place, O(I), only when the interval
/// count changes: a new gap (`Vec::insert`, no allocation apart from capacity growth) or a closed
/// gap. A vacant key explicitly allocates one owned `String` and its first interval `Vec` buffer
/// (capacity 1); `BTreeMap` insertion can additionally allocate a node on growth. Its ONE-interval
/// normalization is O(1) and allocation-free. That vacant arm runs only for a new source id, not
/// for each later transaction once the key exists.
/// `false` = not this flavor's grammar: the set is left untouched.
pub fn merge_gtid(flavor: Flavor, set: &mut mysql::GtidSet, gtid: &str) -> bool {
    match flavor {
        Flavor::MySql | Flavor::Percona => mysql::merge_gtid(set, gtid),
        Flavor::MariaDb => maria::merge_gtid(set, gtid),
        // Not this flavor's grammar — exactly what `false` means (the set stays untouched). A
        // PostgreSQL stream yields no GTIDs to merge; its stream's identity concern is the slot
        // row and `pgsrc::resume::verdict`, not this path.
        Flavor::Postgres => false,
    }
}

/// The consumed set in the shape the flavor's **timed wait** parses. Not [`render_set`]: the
/// cursor's `[g=…]` text and the argument of `MASTER_GTID_WAIT` /
/// `WAIT_FOR_EXECUTED_GTID_SET` are different grammars, and only the MySQL family's two agree.
/// MariaDB's function reads one high-water mark per `domain-server` pair and refuses the
/// interval form outright (`ERROR 1941 Could not parse GTID list`), so handing it the cursor's
/// text made every read-endpoint wait fail without ever asking the reader anything.
pub(crate) fn render_wait(flavor: Flavor, set: &mysql::GtidSet) -> String {
    match flavor {
        Flavor::MySql | Flavor::Percona => mysql::render_set(set),
        Flavor::MariaDb => maria::wait_list(set),
        // Nothing renders a wait for this flavor: it has no `MASTER_GTID_WAIT` and no
        // `WAIT_FOR_EXECUTED_GTID_SET`, its caps say `gtid: false`, and the empty text is what an
        // empty set renders to here as it does in [`render_set`]. Nothing asks either: the read
        // path's own PostgreSQL arm (`engine::read::wait_for_read_position`) refuses before any
        // statement is issued, so an empty text here can never become a wait that answers
        // "executed" and lets a lagging batch read stale.
        Flavor::Postgres => String::new(),
    }
}

/// The wait render with a byte/work bound and stack-only work counters. The bounded
/// implementations are the same walks as the ordinary renderers, not a second interval
/// representation: MySQL stops at the rendered byte limit, and MariaDB charges each interval's
/// cursor-form token while finding its high water mark. The unlimited compatibility path keeps
/// the original renderer; the dirty-cache path always supplies the finite schema bound.
pub(crate) fn render_wait_bounded(
    flavor: Flavor,
    set: &mysql::GtidSet,
    work: &mut RenderWork,
    limit: usize,
) -> Option<String> {
    if limit == usize::MAX {
        return Some(render_wait(flavor, set));
    }
    match flavor {
        Flavor::MySql | Flavor::Percona => mysql::render_set_counted_bounded(set, work, limit),
        Flavor::MariaDb => maria::high_water_counted_bounded(set, work, limit),
        Flavor::Postgres => Some(String::new()),
    }
}

/// The set this server has written to its binlog, in the field the flavor fills:
/// `@@GLOBAL.gtid_executed` for the MySQL family, `@@GLOBAL.gtid_binlog_state` for MariaDB, where
/// the former is NULL. Every question of the form "what does this server have" — the seed of the
/// consumed set, the adoption check's `saved ⊆ executed` — has to ask the one its flavor answers:
/// asking only the MySQL one left MariaDB runs claiming they had consumed nothing, and a run that
/// has consumed nothing asks its reader no wait at all.
pub(crate) fn consumed_state(flavor: Flavor, st: &GtidState) -> Option<&str> {
    match flavor {
        Flavor::MySql | Flavor::Percona => st.executed.as_deref(),
        Flavor::MariaDb => st.binlog_state.as_deref(),
        // The flavor fills neither field: no `@@GLOBAL.gtid_executed`, no
        // `@@GLOBAL.gtid_binlog_state`. Its "what does this server have" is the cluster identity
        // the cursor carries, answered by `pgsrc::resume::verdict` and never by a set here, so the
        // honest answer is the same one a MySQL server with no GTID variables gives: `None`, the
        // absence — never an empty text that would silence a reader's wait.
        Flavor::Postgres => None,
    }
}

/// A fixed-capacity ASCII buffer for a GTID map key. Formatting into this buffer keeps the
/// per-transaction lookup allocation-free; an owned `String` is made only after a vacant lookup.
pub(crate) struct StackKey<const N: usize> {
    bytes: [u8; N],
    len: usize,
}

impl<const N: usize> StackKey<N> {
    pub(crate) fn new() -> Self {
        Self {
            bytes: [0; N],
            len: 0,
        }
    }

    pub(crate) fn push_byte(&mut self, byte: u8) -> bool {
        if !byte.is_ascii() || self.len == N {
            return false;
        }
        self.bytes[self.len] = byte;
        self.len += 1;
        true
    }

    pub(crate) fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("GTID keys are ASCII")
    }
}

impl<const N: usize> std::fmt::Write for StackKey<N> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let end = self.len.checked_add(s.len()).ok_or(std::fmt::Error)?;
        if end > N || !s.is_ascii() {
            return Err(std::fmt::Error);
        }
        self.bytes[self.len..end].copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

/// Stack-only counters for the adopted-cursor refusal render/cache path. The public render entry
/// point supplies a dummy counter; the counted inner functions are shared with the crate's tests.
#[derive(Default)]
pub(crate) struct RenderWork {
    pub(crate) entries_rendered: usize,
    pub(crate) tokens_rendered: usize,
    pub(crate) bytes_rendered: usize,
    pub(crate) bytes_cloned: usize,
}

/// The consumed set in the flavor's own set grammar — the `[g=…]` text a cursor carries.
/// On the adopted-cursor refusal path this runs at most once per stream session: the event
/// `Some(Err)` always ends the session (`src/engine/stream.rs:1004`); a refused connect waits
/// `Policy::CONNECT.cap` before the next attempt (`src/engine/stream.rs:788`); so at most one
/// handler run per `CONNECT.cap`. The session start renders once only when the set changed and
/// clones once; the handler reuses that text. `GtidSet` values are non-empty by construction, so
/// the counted render visits only real entries. Never per event or row.
pub fn render_set(flavor: Flavor, set: &mysql::GtidSet) -> String {
    let mut work = RenderWork::default();
    render_set_counted(flavor, set, &mut work)
}

/// The counted implementation behind [`render_set`]. Both flavor renderers account for their real
/// map entries, tokens and output bytes here; the engine's cache wrapper accounts for the returned
/// `String` clone. The dirty-save call uses this same bounded-by-real-entries walk.
pub(crate) fn render_set_counted(
    flavor: Flavor,
    set: &mysql::GtidSet,
    work: &mut RenderWork,
) -> String {
    match flavor {
        Flavor::MySql | Flavor::Percona => mysql::render_set_counted(set, work),
        Flavor::MariaDb => maria::render_list_counted(set, work),
        // The flavor renders no set: its `[g=…]` is an identity, written by the reader that owns
        // the slot, never rendered from this shape. An empty text is what an empty set renders
        // to, and the engine's GTID path never asks this flavor (its caps say `gtid: false`).
        Flavor::Postgres => String::new(),
    }
}

/// The byte length of [`render_set`] without building its string. `None` means the rendered length
/// exceeds `limit`; the walk stops there and allocates nothing, so an over-bound set is rejected
/// before a render or a cache clone. The `GtidSet` invariant makes every visited entry real, so
/// there is no empty-entry charge. The token spellings are the ones in `render_set_counted`.
pub(crate) fn render_set_len_bounded(
    flavor: Flavor,
    set: &mysql::GtidSet,
    limit: usize,
) -> Option<usize> {
    match flavor {
        Flavor::MySql | Flavor::Percona => mysql::render_set_len_bounded(set, limit),
        Flavor::MariaDb => maria::render_list_len_bounded(set, limit),
        Flavor::Postgres => Some(0),
    }
}

/// The GTID state a source reports about itself, read once at connect (the network edge, in
/// [`crate::binlog`]) and interpreted by the flavor modules. `None` means the server has no such
/// variable, not that it is empty: MariaDB has no `gtid_mode`, MySQL/Percona no
/// `gtid_binlog_state`; `gtid_purged` exists on both. `executed` (MySQL) and `binlog_state`
/// (MariaDB) are what a resume's [`gtid_covers`] compares against; `purged` is the pre-check that
/// a server has not thrown away the transactions the saved cursor still wants, and `mode` says
/// whether GTIDs are on at all (`gtid_covers` on a `gtid_mode=OFF` MySQL sees an empty
/// `executed` and answers `false`, the clean stop).
#[derive(Debug, Clone, Default)]
pub struct GtidState {
    /// `@@GLOBAL.gtid_mode` (MySQL/Percona): `ON` / `OFF` / `ON_PERMISSIVE` …; `None` on MariaDB.
    pub mode: Option<String>,
    /// `@@GLOBAL.gtid_executed` (MySQL/Percona): the canonical `uuid:interval,…` set consumed.
    pub executed: Option<String>,
    /// `@@GLOBAL.gtid_purged`: the set the server no longer has in its binlog (both flavors).
    pub purged: Option<String>,
    /// `@@GLOBAL.gtid_binlog_state` (MariaDB): the `domain-server-seq` list written to the binlog.
    pub binlog_state: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavor {
    MySql,
    MariaDb,
    /// Percona Server: the MySQL server's code, so every answer here is MySQL's and
    /// `percona.rs` only forwards to [`mysql`]. It is its own flavor so that the product name and
    /// whatever Percona starts doing differently have a file of their own (D1 row 1).
    Percona,
    /// PostgreSQL as a SOURCE (issue #57, the failover plan's H1): a different position grammar
    /// (an LSN, ordered numerically — `postgres::cursor`), a different capability family
    /// (`postgres::caps`), and a resume question no cursor text can answer (`can_resume` and
    /// `gtid_covers` refuse it toward `pgsrc::resume::verdict`). Nothing constructs it yet: the
    /// config still refuses a `postgres://` source and `Reader::arm_of` refuses the family, so
    /// the arms added with this variant are the honest floor the S-series wires up, not live
    /// paths. The source floor is 17+ (owner, 2026-12-03); the version probe that enforces it is
    /// `crate::pgsrc::transport`.
    Postgres,
}

/// The read-endpoint pre-flight (read-endpoint plan PR G §6), on the read connection, asked
/// only when the host turned the read endpoint on. Refuses (never warns) a reader that cannot be
/// fenced exactly: GTIDs plus the flavor's own timed GTID wait, the Galera extras where the node
/// runs Galera, the group membership where it runs Group Replication. The rules are the flavor's;
/// the engine asks this once at connect, never on the event path.
///
/// `setting` is the operator's setting that turns the read endpoint on, named in every refusal so
/// the text tells the operator what to unset. The copied flavor files never name a setting of
/// their own: the host hands the name in, so a copy of these files names its own setting.
pub(crate) async fn read_preflight(
    conn: &mut mysql_async::Conn,
    flavor: Flavor,
    ceil_s: u64,
    setting: &str,
) -> anyhow::Result<()> {
    match flavor {
        Flavor::MySql => mysql::read_preflight(conn, ceil_s, setting).await,
        Flavor::Percona => percona::read_preflight(conn, ceil_s, setting).await,
        Flavor::MariaDb => maria::read_preflight(conn, ceil_s, setting).await,
        // The read endpoint is the MySQL family's until PR G (read-endpoint plan) says otherwise
        // for PostgreSQL: its standby check will be the fail-closed per-batch
        // `pg_last_wal_replay_lsn() >= needed_lsn` on the read connection (ha plan §4), never a
        // MySQL-shaped wait — so there is no honest answer to give here yet, and none is faked.
        Flavor::Postgres => Err(anyhow::anyhow!(
            "PostgreSQL read endpoints are not supported yet (read-endpoint plan PR G)"
        )),
    }
}

/// Prepares a read connection (PR G §3): the flavor's session guard for its topology (GR's
/// `group_replication_consistency='BEFORE'`, Galera's `wsrep_sync_wait=1`), asked once per
/// connection. The read connection carries read-only statements; the writes (the probe view,
/// the fence row) stay on the writer connection.
pub(crate) async fn init_read_session(
    conn: &mut mysql_async::Conn,
    flavor: Flavor,
    ceil_s: u64,
) -> anyhow::Result<bool> {
    match flavor {
        // The MySQL family's guard is the transaction's own consistency, not a provider's: there
        // is no wsrep node on these two, so nothing to remember for the fence.
        Flavor::MySql => mysql::init_read_session(conn, ceil_s).await.map(|()| false),
        Flavor::Percona => percona::init_read_session(conn, ceil_s)
            .await
            .map(|()| false),
        Flavor::MariaDb => maria::init_read_session(conn, ceil_s).await,
        // Paired with the refusal above: no session is prepared for a topology this flavor does
        // not serve yet (PR G, ha plan §4).
        Flavor::Postgres => Err(anyhow::anyhow!(
            "PostgreSQL read endpoints are not supported yet (read-endpoint plan PR G)"
        )),
    }
}

/// The read endpoint's GTID wait (PR G §3), in the flavor's own statement: the MySQL family asks
/// `WAIT_FOR_EXECUTED_GTID_SET` with the operator's cap, MariaDB asks its own
/// (`maria::gtid_wait`, whose answer the connector reads out of a set comparison rather than a
/// return code), and Percona takes MySQL's through `percona.rs`. The engine's read loop asks *this*
/// one question per batch (S4f: no per-product statement table outside the flavor modules); the
/// meaning of the answer — visible, timed out, unreadable — stays with the caller, which owns the
/// lag error. Service-gated because the read loop is the only caller and it is host code.
///
/// `ceil_s` is `LAZYVIEW_READ_MAX_LAG_MS` in whole seconds, asked of the server: one statement per
/// read batch, never a client-side loop.
#[cfg(feature = "service")]
pub(crate) async fn gtid_wait(
    conn: &mut mysql_async::Conn,
    flavor: Flavor,
    target: &str,
    ceil_s: u64,
) -> anyhow::Result<Option<Option<i64>>> {
    match flavor {
        Flavor::MySql => mysql::gtid_wait_timeout(conn, target, ceil_s).await,
        Flavor::Percona => percona::gtid_wait(conn, target, ceil_s).await,
        Flavor::MariaDb => maria::gtid_wait(conn, target, ceil_s).await,
        // A PostgreSQL read endpoint has no GTID set to wait on: its fence is the fail-closed
        // `pg_last_wal_replay_lsn() >= needed_lsn` on the read connection (read-endpoint plan PR G,
        // ha plan §4), which no MySQL wait can stand in for — so the honest answer is the refusal,
        // never an `Ok` that lets the batch read stale.
        Flavor::Postgres => Err(anyhow::anyhow!(
            "PostgreSQL read endpoints are not supported yet (read-endpoint plan PR G): the fence \
             for this flavor is pg_last_wal_replay_lsn() >= needed_lsn, never a MySQL GTID wait"
        )),
    }
}

impl Flavor {
    /// The statement that answers *which server wrote this binlog*: a saved position means something
    /// only on the server that wrote it, so the engine asks one question and the flavor states the
    /// variable that holds the answer on its servers (`mysql::IDENTITY_SQL` names the uuid every
    /// event of the MySQL family's binlog carries, `maria::IDENTITY_SQL` the `server_id` with the
    /// GTID domain a MariaDB server numbers its events in — two MariaDB servers sharing a uuid are
    /// still different writers, which is why the statement is the flavor's and not the engine's).
    ///
    /// PostgreSQL has no such session variable: its identity is the cluster identity of the slot
    /// row's server (`pg_control_system`'s `system_identifier` with the database name, ha plan
    /// §3.2), carried on the cursor and compared by `pgsrc::resume::verdict`. Asking it for
    /// `@@server_uuid` would be the MySQL-shaped lie the explicit arm refuses; nothing reaches this
    /// arm anyway (the config refuses a `postgres://` source and [`Reader::arm_of`] refuses the
    /// family until the S-series wires it).
    ///
    /// [`Reader::arm_of`]: Reader::arm_of
    pub fn identity_sql(self) -> anyhow::Result<&'static str> {
        match self {
            Flavor::MySql => Ok(mysql::IDENTITY_SQL),
            Flavor::Percona => Ok(percona::IDENTITY_SQL),
            Flavor::MariaDb => Ok(maria::IDENTITY_SQL),
            Flavor::Postgres => Err(anyhow::anyhow!(
                "PostgreSQL sources are not supported yet: this family's identity is not a session \
                 variable but the cluster identity of the slot row's server (pg_control_system), \
                 carried on the cursor and compared by pgsrc::resume::verdict"
            )),
        }
    }

    /// The `domain-server` pair this flavor's server would refuse to anchor a dump on: `Some(pair)`
    /// when the saved set never saw a pair the server has written, `None` when the set can anchor
    /// one. The rule is MariaDB's alone — its server can only *locate* a dump on a state that names
    /// every pair it has written, so a set that never saw one is not a slower path but a dead connect
    /// (`Could not find GTID state requested by slave in any binlog files`), and the file/pos dump,
    /// which asks for nothing the server has to recognize, is the resume that stands. The MySQL
    /// family has no such state to be recognised in (`mysql::dump_anchor_gap`), so it never holds a
    /// run back; PostgreSQL answers the gap because its cursor's `[g=…]` field carries the cluster
    /// identity (H1) and names no position at all, so nothing on that side could anchor a dump.
    ///
    /// The engine reads `@@GLOBAL.gtid_binlog_state` itself (`crate::binlog::gtid_state`: the status
    /// read is the network edge and stays in the host) and hands the text here; a state that could
    /// not be read is `""` from the caller, which every arm reads as no answer to anchor on. Ask
    /// [`Self::dump_anchor_needs_state`] first: it is the flavor's answer to whether the read is
    /// worth paying for at all.
    pub fn dump_anchor_gap(self, node_state: &str, saved: &str) -> Option<String> {
        match self {
            Flavor::MySql => mysql::dump_anchor_gap(),
            Flavor::Percona => percona::dump_anchor_gap(),
            Flavor::MariaDb => maria::dump_anchor_gap(node_state, saved),
            Flavor::Postgres => postgres::dump_anchor_gap(),
        }
    }

    /// Whether this flavor's answer to [`Self::dump_anchor_gap`] is a question about the server's
    /// *current* state, and so worth the `crate::binlog::gtid_state` read the caller would pay for.
    /// MariaDB's is (the set is compared against `@@GLOBAL.gtid_binlog_state`); the other three
    /// answer from the flavor alone, so a run on them never sends the statement. The engine asks this
    /// before the read, which is why the pair of questions is on the flavor and not a product test at
    /// the call site (S4f, §1.8).
    pub fn dump_anchor_needs_state(self) -> bool {
        match self {
            Flavor::MySql => mysql::DUMP_ANCHOR_NEEDS_STATE,
            Flavor::Percona => percona::DUMP_ANCHOR_NEEDS_STATE,
            Flavor::MariaDb => maria::DUMP_ANCHOR_NEEDS_STATE,
            Flavor::Postgres => postgres::DUMP_ANCHOR_NEEDS_STATE,
        }
    }

    /// Flavor from a `VERSION()` string (`10.11.14-MariaDB-log` → MariaDB). Percona's
    /// `VERSION()` is indistinguishable from MySQL's, so it takes [`from_version_comment`].
    ///
    /// [`from_version_comment`]: Flavor::from_version_comment
    pub fn from_version(version: &str) -> Flavor {
        if version.to_ascii_lowercase().contains("mariadb") {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        }
    }

    /// Flavor from `VERSION()` plus `@@GLOBAL.version_comment`: the same answer as
    /// [`from_version`], except that a MySQL-looking server whose comment names Percona
    /// (`Percona Server (GPL), Release …`) is [`Flavor::Percona`] — read by that flavor itself
    /// (`percona::is_this`). A caller that has no comment passes `""`.
    ///
    /// [`from_version`]: Flavor::from_version
    pub fn from_version_comment(version: &str, version_comment: &str) -> Flavor {
        let flavor = Self::from_version(version);
        if flavor == Flavor::MySql && percona::is_this(version_comment) {
            Flavor::Percona
        } else {
            flavor
        }
    }

    /// Whether this flavor runs the MySQL server's code, so the MySQL-family answers in
    /// [`mysql`] (and `crate::fence`, which only it calls) are its answers too.
    pub fn is_mysql_family(self) -> bool {
        matches!(self, Flavor::MySql | Flavor::Percona)
    }

    /// Whether the binlog position this flavor reports for a consistent snapshot
    /// (`maria::snapshot_position`) is a watermark of *committed* transactions: waiting for it to
    /// reach the position the engine read from the binlog then proves every transaction up to
    /// there is visible to a new reader. The flavor answers, because that is what its server code
    /// does with the position; the engine asks it instead of branching on product names.
    ///
    /// MariaDB's pair is a watermark. The MySQL family's is not: what its `binlog_snapshot_%`
    /// status variables report is the raw binlog write position, which has already passed
    /// transactions still in flight, and the snapshot taken in the same moment cannot read them
    /// (measured on Percona Server 8.4: `Binlog_snapshot_position` had advanced past an in-flight
    /// update whose row that snapshot still showed as the old value). Waiting on such a position
    /// approves the read of stale rows, so a flavor that answers `false` is fenced by the GTID
    /// wait when it has GTIDs and otherwise by the commit-order row (`mysql::commit_order`).
    /// Oracle Community answers `false` and reports no pair at all, which rules the snapshot read
    /// out by itself.
    pub fn snapshot_position_is_watermark(self) -> bool {
        match self {
            Flavor::MariaDb => maria::snapshot_position_is_watermark(),
            Flavor::MySql => mysql::snapshot_position_is_watermark(),
            Flavor::Percona => percona::snapshot_position_is_watermark(),
            // `false` is the safe reading of this question for PostgreSQL: its consistent
            // snapshot comes from the exported replication slot transaction (S3b), not from a
            // position variable a waiter could trust, and the MySQL-family fences a `false`
            // triggers are exactly what must never be trusted over a PostgreSQL snapshot. The
            // engine refuses the PostgreSQL family before it asks (S1c `Reader::arm_of`, and the
            // config below the lift), so this arm keeps the answer honest without inventing one.
            Flavor::Postgres => false,
        }
    }

    /// The capabilities of this flavor, detected once at connect: callers read a flag here
    /// instead of matching on the flavor or threading a `mariadb` bool through the call chain.
    /// Each flavor states its own answers in its own module ([`mysql::caps`], [`maria::caps`],
    /// [`percona::caps`]), which is where who-does-what belongs and what keeps a server name out
    /// of a behaviour branch (issue #57); `source_caps_are_the_only_behaviour_switch` audits it.
    pub fn detect(self) -> SourceCaps {
        let mut caps = match self {
            Flavor::MariaDb => maria::caps(),
            Flavor::MySql => mysql::caps(),
            Flavor::Percona => percona::caps(),
            // The family's own answers, stated in the flavor's host-neutral module (the same shape
            // as the three above: the module answers for the family, which keeps server names out
            // of behaviour branches). S2e's preflight (#668) landed the OTHER copy — the one the
            // probes fill and `pgsrc::catalog` builds a `Column` from — and this module may not
            // read the host (D5), so the two are kept equal by
            // `pgsrc::preflight::tests::the_copy_set_and_the_preflight_agree_on_one_caps`.
            Flavor::Postgres => postgres::caps(),
        };
        // Never assumed from the flavor: a source has GTIDs only once the connect probe
        // (`crate::binlog::gtid_state`) reports the server runs with them, at which point the
        // caller sets this to `true`. Default `false` is the safe reading — nothing resumes by
        // GTID on evidence the server never gave (the plan's safety bar), and no flavor answers
        // it for the server.
        caps.gtid = false;
        caps
    }

    /// The cursor of the text the metadata tables hold (`file:pos`), or `None` when it is not a
    /// cursor of this flavor. The one way back from text: a cursor that does not parse is an
    /// error the caller raises, not a position to try.
    pub fn parse_cursor(self, text: &str) -> Option<Cursor> {
        let (at, gtid) = match self {
            Flavor::MySql | Flavor::Percona => mysql::parse(text)?,
            Flavor::MariaDb => maria::parse(text)?,
            // The LSN spelling with the optional `[g=…]` carried identity: the one way back from
            // the text the metadata tables hold for a PostgreSQL source, refusing (not guessing)
            // anything that is not an LSN — most loudly a `file:pos` written by another family.
            Flavor::Postgres => postgres::cursor::parse(text)?,
        };
        Some(Cursor::from_position(self, &at).with_gtid(gtid))
    }
}

/// What this source can do, chosen from its [`Flavor`] once at connect. A `Copy` value the
/// engine holds beside the flavor, so no per-call flavor compare reaches the hot path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceCaps {
    /// Source reads must be prepared for this execution instead of reused from the
    /// prepared-statement cache: MariaDB's cache keeps answering from the old plan after a DDL.
    pub fresh_snapshot: bool,
    /// The server accepts `CAST(? AS JSON)` as a parameter cast (MariaDB has no JSON cast type).
    pub json_cast: bool,
    /// `GENERATION_EXPRESSION` comes back as plain SQL (MariaDB) rather than string-escaped
    /// the way MySQL / Percona print it.
    pub sql_generation_expressions: bool,
    /// The source can drop a resume point on its own (the MySQL family purges binlog files, a
    /// PostgreSQL slot loses WAL past its retain window), so a cursor [`can_resume`] no longer
    /// answers for is an expected event, not a broken cursor: `Config::on_missing_binlog` is
    /// what decides what a lost slot costs.
    pub cursor_purgeable: bool,
    /// The source runs with GTIDs, so [`gtid_covers`] is the resume question and a cursor may
    /// carry a `[g=…]` set. Set from the connect probe ([`crate::binlog::gtid_state`], which
    /// reads `gtid_mode` on the MySQL family and `gtid_binlog_state` on MariaDB), not from the
    /// flavor: `gtid_mode=OFF` keeps the single-server file/pos mode (the plan's Q-O2 default).
    pub gtid: bool,
    /// The source logs the whole old row of an UPDATE and a DELETE, so a rows event's
    /// before-image carries every column the event names (`binlog_row_image=FULL`, which
    /// [`mysql::preflight`] demands). Where this is `false` no route of a table reads an
    /// `Alias` feed's unit keys from an image: the engine leaves the table's per-route unit
    /// columns empty and answers such a change with the whole-view refresh instead. A PostgreSQL
    /// source reads this off `pg_class.relreplident` at connect (`crate::pgsrc::preflight`): a
    /// streamed table that is not `REPLICA IDENTITY FULL` is refused there, never degraded, so
    /// the answer of a source that connected is `true` — the refusal is what keeps the
    /// whole-view-refresh path out of a PostgreSQL source.
    pub old_image: bool,
    /// A foreign-key cascade reaches a child table as rows of its own in the stream, so nothing
    /// has to know the parent's layout to follow the change. The MySQL family answers `false`:
    /// InnoDB applies a cascade inside the storage engine and logs no rows for the parent, so
    /// the engine pre-loads every cascade parent's catalog entry and traces the cascade itself.
    pub cascades_logged: bool,
    /// `TRUNCATE TABLE` reaches this source's stream as a **statement** the reader hands over, so
    /// the emptying of a view's table is found where the statement is read. This is the flag's one
    /// meaning, and it has one reader: the engine's statement arm, which asks the query its first
    /// keyword and, on `TRUNCATE`, rebuilds the views whose own table that statement emptied
    /// (the `Item::Statement` arm of the host's stream loop). `false` means a statement never says it,
    /// so asking the keyword could only ever find nothing — a source that reports an emptied table
    /// some other way is found where that message is handled, keyed on the message itself. The
    /// MySQL family logs a `TRUNCATE` as a `QUERY` event and answers `true`; a PostgreSQL source
    /// answers `false`: `pgoutput` sends a `Truncate` record
    /// ([`crate::pgsrc::stream::PgItem::Truncate`]), never a statement. Whether that record
    /// arrives at all is a fact of the publication (`pg_publication.pubtruncate`) and nothing to
    /// do with this flag: a publication whose `publish` list leaves `truncate` out is a pre-flight
    /// finding, refused at connect by `crate::pgsrc::preflight::check_publication` with the
    /// `ALTER PUBLICATION` that adds it, because such a view goes stale with nothing in the stream
    /// to say so (never degrade silently, D2 #6).
    pub truncate_logged: bool,
    /// DDL reaches this source's stream as statements, so a layout reconciled against the old
    /// catalog is dropped at the statement that changed it (the engine's statement arm: its
    /// image maps and its plan re-check hang on this flag). `false` means the only place a
    /// change of shape is noticed is a re-read of the catalog, which is what the per-flush DDL
    /// re-check of such a source is for.
    pub ddl_in_stream: bool,
    /// The source logs a transaction as prepared before it logs its commit, so a prepared body
    /// the run is holding in memory holds the saved position back until it resolves (the
    /// engine's save floor waits on it, for as long as its pin lasts). A source that logs no
    /// transaction as prepared answers `false`: no prepared transaction can be open there, so the
    /// saved position waits for nothing of the kind. Every MySQL-family flavor logs one (MariaDB's
    /// GTID event carries the prepared-XA flag and it writes `XA_PREPARE_LOG_EVENT` too); a
    /// PostgreSQL slot created without `two_phase` does not, which is its answer (D2.9).
    pub two_phase: bool,
    /// Generated columns come back inside the row image, so the full-catalog layout is the only
    /// one a rows event of this source can arrive in: the reader's image map, the per-table
    /// omittable mask and the refused-layout guard have nothing to reconcile. `false` is the
    /// MySQL family, whose images leave generated columns out on the releases
    /// [`MEASURED_BASE_ONLY`] measures, and a PostgreSQL source too: pgoutput published no
    /// generated column before 18, and after 18 (which made `VIRTUAL` the default) only `STORED`
    /// ones on request, so its images carry none (`crate::pgsrc::preflight`).
    pub generated_in_image: bool,
    /// A single-part FROM name matches a CTE name whatever its case, even on a server whose table
    /// names and aliases are case-sensitive (`lower_case_table_names=0`): measured on MariaDB
    /// 10.6 / 10.11 / 11.4, where `WITH Orders AS (…) SELECT id FROM orders` reads the CTE. The
    /// MySQL family answers `false` (MySQL 8.4 / 9.7 read the base table `orders` there: CTE
    /// names follow the aliases' rule), and so does PostgreSQL, which compares names after
    /// folding. The analyzer's name rule ([`crate::dialect::NameCase`]) is built from this and
    /// the server's `lower_case_table_names` once at connect.
    pub cte_names_fold_case: bool,
}

impl From<bool> for SourceCaps {
    /// The legacy `mariadb: bool` spelling (`true`: MariaDB), kept so callers built before
    /// [`SourceCaps`] still compile; new callers pass the caps chosen at connect.
    fn from(mariadb: bool) -> SourceCaps {
        (if mariadb {
            Flavor::MariaDb
        } else {
            Flavor::MySql
        })
        .detect()
    }
}

/// What one event whose header carries `log_pos = 0` does to the tracked file offset: the
/// value [`crate::binlog::stream`]'s `Tracker::advance` gets from [`position_rule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// The event is not part of the file layout: the position does not move.
    Keep,
    /// The event is contiguous in the file: add `size` to the position; `exact` = false means
    /// the offset stops being trustworthy as a resume point inside a transaction from here on
    /// (an event with a real `log_pos` trusts it again).
    Advance { size: u64, exact: bool },
}

/// Where a server's row-event images put each catalog column, as the binlog
/// reader's `binlog::ImageMap` needs it (issue #7 / C-01).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Skip {
    /// Identity: every catalog column is in the image.
    None,
    /// Columns with `generated.is_some() && !stored` are missing.
    NonVirtual,
    /// Every generated column is missing, stored included.
    Base,
}

impl Skip {
    /// Whether this layout leaves catalog column `c` out of a row image.
    pub(crate) fn omits(self, c: &crate::catalog::Column) -> bool {
        match self {
            Skip::None => false,
            Skip::NonVirtual => c.generated.as_ref().is_some_and(|g| !g.stored),
            Skip::Base => c.generated.is_some(),
        }
    }
}

/// C-01 (#7), a known server quirk, MEASURED per release: whether a MariaDB release writes its
/// FULL UPDATE and DELETE row images base-only — every generated column left out, STORED
/// included, and the present-bits of those columns cleared (INSERT images keep the full
/// catalog). One row per measured release: `(major, minor, patch)`, base-only. Measured with
/// the repository's `tests/generated_facts.rs` on the pinned images (`binlog_row_image=FULL`):
/// - 11.4.13: `tmp/out/lvs-virtual/pr1/facts.md` (PR-1, `facts-mariadb114/`), 2026-11-20;
/// - 11.4.14: `tmp/out/lv-worker-virtual-image-map/r3b/facts114/`, 2026-12-01;
/// - 11.8.10, 12.3.4, 13.0.2, 13.1.2: `tmp/out/lv-worker-virtual-image-map/r3b/facts-more/`;
/// - 13.2.1 (release candidate): `tmp/out/lv-worker-virtual-image-map/r3b/facts-pre/`.
///
/// Under MINIMAL, every measured release from 11.4 on writes its INSERT images without the
/// VIRTUAL columns only; main's short-image guards answer those, as before #7. The MySQL family
/// writes the full catalog in every FULL image (PR-1, `facts-mysql84/`): it has no row here.
/// A release that is not here is treated as not base-only; one that sends a base-only image
/// anyway is refused at the event ([`refused_layout`]), never read by position.
const MEASURED_BASE_ONLY: [((u32, u32, u32), bool); 7] = [
    ((11, 4, 13), true),
    ((11, 4, 14), false),
    ((11, 8, 10), false),
    ((12, 3, 4), false),
    ((13, 0, 2), true),
    ((13, 1, 2), false),
    ((13, 2, 1), false),
];

/// Whether `version` (`VERSION()`, e.g. `13.0.2-MariaDB-ubu2604-log`; the `5.5.5-` replication
/// prefix is skipped) is a release [`MEASURED_BASE_ONLY`] measured to write base-only images.
fn measured_base_only(version: &str) -> bool {
    let v = version.strip_prefix("5.5.5-").unwrap_or(version);
    let mut parts = v
        .split(|c: char| !c.is_ascii_digit())
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<u32>().unwrap_or(0));
    let release = (
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
    );
    MEASURED_BASE_ONLY
        .iter()
        .any(|&(r, base_only)| base_only && r == release)
}

/// The releases [`MEASURED_BASE_ONLY`] measured to write base-only images, in table order, as
/// `"11.4.13"`: so the setup refusal of a STORED generated column names them without a second
/// copy of the versions in its text (accumulate's `derive_refusal`, the known limitation of
/// issue #462). std only (this module's rule, H2).
pub(crate) fn measured_base_only_releases() -> Vec<String> {
    MEASURED_BASE_ONLY
        .iter()
        .filter(|&&(_, base_only)| base_only)
        .map(|&(r, _)| format!("{}.{}.{}", r.0, r.1, r.2))
        .collect()
}

/// The layouts this server puts a row image into — one entry per layout a TABLE_MAP-reconciled
/// candidate may take — from the measured table above: the base-only layout (and with it the
/// non-virtual one, which those releases write too) only for a MariaDB release measured to
/// write it; the full catalog for every other server, so nothing about a view changes there
/// (no reconciliation, no setup refusal). The MySQL family never leaves generated columns out of
/// a FULL image, whatever a stale `binlog_row_virtual_table_info` claim on the connection says.
pub(crate) fn image_layouts(flavor: Flavor, version: &str) -> &'static [Skip] {
    match flavor {
        Flavor::MariaDb if measured_base_only(version) => {
            &[Skip::None, Skip::NonVirtual, Skip::Base]
        }
        Flavor::MySql | Flavor::Percona | Flavor::MariaDb => &[Skip::None],
        // The layouts a PostgreSQL stream writes its row images in. The rule is the protocol's, not
        // a release's: pgoutput publishes a relation's columns *except its generated ones* — probed
        // live on 17.12 (`tmp/out/lv-worker-pgsrc-s2j/gen-col-probe.txt`: a STORED `GENERATED` column
        // is in `pg_attribute` and in the catalog and in neither the `Relation` message nor the
        // tuples), and `pgsrc::relation::image_read` turns that published list into the
        // [`crate::binlog::ImageMap`] that reads such an image. So a table with no generated column is
        // the identity layout and a table with one is the base-only layout, exactly the two the core's
        // consumer and the image map already distinguish (`Skip::Base::omits` is `generated.is_some()`,
        // the same test pgoutput applies). Naming both is what keeps a plan that reads past an omitted
        // column off the core — `Dedup::layout_refusal` and `Dedup::map_refusal` decide on this slice,
        // so such a view runs on the viewplan executor, which maps its images; naming only `None` would
        // hand the core a compacted image to index by catalog position.
        Flavor::Postgres => &[Skip::None, Skip::Base],
    }
}

/// The layout a server of this family can write but this release is not measured to: the
/// base-only one on every MariaDB release outside the measured set (`None` elsewhere). An image
/// side in it — its absent columns exactly the generated ones, a STORED one among them — is
/// refused when it arrives (the engine's image-refusal latch: one ERROR per table and shape, the
/// readers re-read once), never read by position and never answered per event.
pub(crate) fn refused_layout(flavor: Flavor, version: &str) -> Option<Skip> {
    match flavor {
        Flavor::MariaDb if !measured_base_only(version) => Some(Skip::Base),
        Flavor::MySql | Flavor::Percona | Flavor::MariaDb => None,
        // Nothing is a layout this flavor "can write but we are not measured to": pgoutput's rule is
        // the protocol's, and the two layouts above are its whole answer (a generated column is never
        // in an image, on any version), so a base-only image of this family is believed, never refused.
        // The family's stream is refused at config level (outside the test hook) until S5d-2 anyway.
        Flavor::Postgres => None,
    }
}

/// The one place the per-flavor `log_pos = 0` position rule lives: `Tracker::advance` calls
/// this for such an event, after excluding the FORMAT_DESCRIPTION re-send and ROTATE (whose
/// zero `log_pos` never means "inside a transaction"). The MySQL family's arm is trivial — its
/// `log_pos = 0` events are the decompressed inner events of a `TRANSACTION_PAYLOAD`, which
/// `advance` consumes before the hook. MariaDB's rule lives in
/// [`maria::position_rule`](maria::position_rule).
pub(crate) fn position_rule(flavor: Flavor, header: BinlogEventHeader) -> Step {
    match flavor {
        Flavor::MySql | Flavor::Percona => Step::Keep,
        Flavor::MariaDb => maria::position_rule(header),
        // A `log_pos = 0` binlog event is a MySQL-family fact; this flavor's stream carries no
        // binlog events for the `Tracker` to advance on (S1c `Reader::arm_of` refuses the
        // family, so nothing calls this), and the trivial keep says nothing about a position a
        // PostgreSQL cursor could ever take — an LSN advances by its own number, in
        // `postgres::cursor::cursor_key`, never by a `log_pos` rule.
        Flavor::Postgres => Step::Keep,
    }
}

/// The verdict of a visibility-fence wait (the engine's `fence`, per flavor). Binlog events ship before the
/// committing transaction ends, so the engine must not read the sources until the transactions
/// it read from the binlog are visible.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FenceVerdict {
    /// Every transaction read up to the boundary is visible: read the sources now.
    Exact,
    /// The wait timed out: the last transaction is not visible yet, read the binlog again.
    NotYet,
    /// No fence is available on this server: the caller waits its fallback delay, which is
    /// not exact under load.
    #[default]
    Unknown,
}

/// The caches the commit-order seam reads and updates. The engine owns them (they lived there before the
/// source seam); the source only asks the server what a cache has not settled yet.
#[derive(Debug, Clone, Default)]
pub(crate) struct FenceState {
    /// `Some(true)`: the server reports the binlog position of a consistent snapshot;
    /// `Some(false)`: it does not (the wait is skipped); `None`: not tried on this connection.
    pub(crate) snapshot: Option<bool>,
    /// `Some(true)`: the server commits in binlog order and the fence table exists;
    /// `Some(false)`: the commit-order fence is ruled out; `None`: not probed on this connection.
    pub(crate) commit_order: Option<bool>,
    /// The boundary the last successful commit-order fence write covered: no new event since,
    /// no new write.
    pub(crate) committed: Option<Position>,
}

/// What the commit-order seam ([`mysql::commit_order`]) reports for the engine to log (the
/// this module logs nothing) once per process.
#[derive(Debug, Default)]
pub(crate) struct FenceReport {
    /// A WARN to log once per process (the fence ruled out; the engine's `warn_fence`).
    pub(crate) fence_warn: Option<String>,
    /// The fence probe's own error (the fence ruled out): host-neutral, so the engine words it and
    /// adds its own fix before it logs it.
    pub(crate) probe_failed: Option<anyhow::Error>,
}

/// Transient: this connection, or the server, is going away — repeat an idempotent call.
/// Classification is by server error code and `io::ErrorKind` only. The one documented exception
/// is the TLS pre-handshake case, which has no code and stays in `engine::connect::is_tls_error`.
/// Cost: at most two finite chain passes: `server_errors` for the fixed 14-code list, then one
/// chain walk for the five transient IO kinds and the closed-driver arm. Each link is inspected
/// with fixed-size downcasts/comparisons; classification allocates nothing.
pub fn is_transient(e: &anyhow::Error) -> bool {
    const TRANSIENT_CODES: [u16; 14] = [
        1040, 1053, 1203, 1205, 1213, 1290, 1317, 1927, 1969, 2006, 2013, 3024, 3169, 4031,
    ];
    fn transient_io(io: &std::io::Error) -> bool {
        matches!(
            io.kind(),
            std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::UnexpectedEof
        )
    }
    server_errors(e).any(|se| TRANSIENT_CODES.contains(&se.code))
        || e.chain().any(|c| {
            (match c.downcast_ref::<mysql_async::Error>() {
                Some(mysql_async::Error::Io(mysql_async::IoError::Io(io))) => transient_io(io),
                Some(mysql_async::Error::Driver(mysql_async::DriverError::ConnectionClosed)) => {
                    true
                }
                _ => false,
            }) || c.downcast_ref::<std::io::Error>().is_some_and(transient_io)
        })
}

/// A decode refusal authored by lazyview, rather than by a decoder dependency.
///
/// The reason and the optional remediation are fixed text. Event-specific values are numeric
/// metadata, never an error's `Display` or `Debug`: `Undecodable` can therefore retain an
/// operator-actionable reason without admitting row values, SQL literals, JSON, or server text.
/// Use [`DecodeRefusal::new`] for a host's own fixed refusal; the binlog reader uses the typed
/// variants internally so their metadata stays structured.
#[derive(Debug)]
pub struct DecodeRefusal {
    kind: DecodeRefusalKind,
    action: Option<&'static str>,
}

#[derive(Debug)]
pub(crate) enum DecodeRefusalKind {
    Message(&'static str),
    UnsupportedPreGaRows {
        event_type: u8,
    },
    MissingTableMap {
        table_id: u64,
    },
    #[cfg(any(test, feature = "testkit"))]
    ImageColumnOutOfRange {
        columns: usize,
        column: usize,
    },
    #[cfg(any(test, feature = "testkit"))]
    ImageOrdinalsNotAscending {
        previous: usize,
        column: usize,
    },
    #[cfg(any(test, feature = "testkit"))]
    ImageColumnOrdinalTooLarge {
        column: usize,
    },
    NotRowsEvent {
        event_type: u8,
    },
    RowsEventDidNotParse {
        event_type: u8,
    },
    RowsTableMismatch {
        actual: u64,
        expected: u64,
    },
    PayloadNotExpanded {
        remaining: u64,
    },
    RotateTooShort {
        bytes: usize,
    },
    RotateFileNameNotUtf8 {
        source: std::str::Utf8Error,
    },
    RotateMissingFileName,
    CompressedEvent {
        event_type: u8,
    },
    MalformedXaPrepare {
        bytes: usize,
    },
    ColumnCountTooLarge {
        columns: u64,
    },
    DecodeTwinUnavailable {
        columns: usize,
    },
    TableMapTooManyColumns {
        columns: u64,
    },
    #[cfg(any(test, feature = "testkit"))]
    TableMapNoColumns,
    #[cfg(any(test, feature = "testkit"))]
    TableMapNameTooLong {
        length: usize,
    },
    MariaDbPartialRowsMalformed {
        bytes: usize,
    },
    MariaDbPartialRowsSequence {
        sequence: u32,
        total: u32,
    },
    MariaDbPartialRowsLength {
        actual: usize,
        expected: u64,
    },
    MariaDbRowsTooLarge {
        bytes: usize,
    },
    MariaDbGtidTooShort {
        bytes: usize,
    },
    MariaDbXaIdMalformed {
        domain: u32,
        server_id: u32,
        sequence: u64,
    },
}

impl DecodeRefusal {
    /// Build a refusal from fixed reason and remediation text. No error text is accepted here:
    /// callers must pass metadata they have structured themselves, not format an arbitrary error.
    pub fn new(reason: &'static str, action: Option<&'static str>) -> Self {
        Self {
            kind: DecodeRefusalKind::Message(reason),
            action,
        }
    }

    pub(crate) fn from_kind(kind: DecodeRefusalKind, action: Option<&'static str>) -> Self {
        Self { kind, action }
    }

    /// The fixed remediation, when lazyview knows what the operator should do.
    pub fn action(&self) -> Option<&'static str> {
        self.action
    }
}

impl std::fmt::Display for DecodeRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.kind {
            DecodeRefusalKind::Message(reason) => f.write_str(reason)?,
            DecodeRefusalKind::UnsupportedPreGaRows { event_type } => {
                write!(f, "unsupported pre-GA rows event (type {event_type})")?
            }
            DecodeRefusalKind::MissingTableMap { table_id } => {
                write!(f, "no TABLE_MAP seen for table id {table_id}")?
            }
            #[cfg(any(test, feature = "testkit"))]
            DecodeRefusalKind::ImageColumnOutOfRange { columns, column } => write!(
                f,
                "an image of a {columns}-column table names column {column}"
            )?,
            #[cfg(any(test, feature = "testkit"))]
            DecodeRefusalKind::ImageOrdinalsNotAscending { previous, column } => {
                write!(
                    f,
                    "an image's ordinals ascend ({previous} then {column}): the present-columns \
                     bitmap's ones are the rank of each value, not a set"
                )?;
            }
            #[cfg(any(test, feature = "testkit"))]
            DecodeRefusalKind::ImageColumnOrdinalTooLarge { column } => write!(
                f,
                "column {column} is past the last column an image can name"
            )?,
            DecodeRefusalKind::NotRowsEvent { event_type } => {
                write!(f, "event type {event_type} is not a rows event")?
            }
            DecodeRefusalKind::RowsEventDidNotParse { event_type } => {
                write!(f, "event type {event_type} did not parse as a rows event")?
            }
            DecodeRefusalKind::RowsTableMismatch { actual, expected } => {
                write!(f, "rows event is for table id {actual}, not {expected}")?
            }
            DecodeRefusalKind::PayloadNotExpanded { remaining } => {
                write!(
                    f,
                    "transaction payload was not expanded ({remaining} bytes of inner events missing)"
                )?;
            }
            DecodeRefusalKind::RotateTooShort { bytes } => {
                write!(f, "ROTATE event too short ({bytes} bytes)")?
            }
            DecodeRefusalKind::RotateFileNameNotUtf8 { .. } => {
                f.write_str("ROTATE event with a non-UTF-8 file name")?
            }
            DecodeRefusalKind::RotateMissingFileName => {
                f.write_str("ROTATE event without a file name")?
            }
            DecodeRefusalKind::CompressedEvent { event_type } => {
                write!(
                    f,
                    "MariaDB compressed binlog event (type {event_type}) is not supported"
                )?;
            }
            DecodeRefusalKind::MalformedXaPrepare { bytes } => {
                write!(f, "malformed XA_PREPARE event ({bytes} bytes)")?
            }
            DecodeRefusalKind::ColumnCountTooLarge { columns } => {
                write!(
                    f,
                    "the table map's column count ({columns}) does not fit this platform; its \
                     TIME(1)/TIME(2) columns cannot be decoded"
                )?;
            }
            DecodeRefusalKind::DecodeTwinUnavailable { columns } => {
                write!(
                    f,
                    "cannot build the TIME(1)/TIME(2) decode twin for {columns} columns; negative \
                     values with a fraction would be misread"
                )?;
            }
            DecodeRefusalKind::TableMapTooManyColumns { columns } => {
                write!(
                    f,
                    "TABLE_MAP declares more columns than a table holds ({columns} columns)"
                )?;
            }
            #[cfg(any(test, feature = "testkit"))]
            DecodeRefusalKind::TableMapNoColumns => {
                f.write_str("a table map of no columns maps no table")?
            }
            #[cfg(any(test, feature = "testkit"))]
            DecodeRefusalKind::TableMapNameTooLong { length } => {
                write!(
                    f,
                    "a TABLE_MAP name is longer than one length byte can carry ({length} bytes)"
                )?;
            }
            DecodeRefusalKind::MariaDbPartialRowsMalformed { bytes } => {
                write!(f, "malformed MariaDB Partial_rows event ({bytes} bytes)")?
            }
            DecodeRefusalKind::MariaDbPartialRowsSequence { sequence, total } => {
                write!(
                    f,
                    "MariaDB Partial_rows fragment {sequence} of {total} does not continue a rows event"
                )?;
            }
            DecodeRefusalKind::MariaDbPartialRowsLength { actual, expected } => {
                write!(
                    f,
                    "MariaDB Partial_rows fragments hold {actual} bytes, the rows event has {expected}"
                )?;
            }
            DecodeRefusalKind::MariaDbRowsTooLarge { bytes } => {
                write!(f, "reassembled rows event over 4 GiB ({bytes} bytes)")?
            }
            DecodeRefusalKind::MariaDbGtidTooShort { bytes } => {
                write!(f, "MariaDB GTID event too short ({bytes} bytes)")?
            }
            DecodeRefusalKind::MariaDbXaIdMalformed {
                domain,
                server_id,
                sequence,
            } => {
                write!(
                    f,
                    "malformed XA id in MariaDB GTID event {domain}-{server_id}-{sequence}"
                )?;
            }
        }
        if let Some(action) = self.action {
            write!(f, "; {action}")?;
        }
        Ok(())
    }
}

impl std::error::Error for DecodeRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.kind {
            DecodeRefusalKind::RotateFileNameNotUtf8 { source } => Some(source),
            _ => None,
        }
    }
}

/// Typed event metadata that is safe to include in an [`Undecodable`]'s detail.
///
/// An error's `Display` can contain row values, SQL literals, JSON, or server-provided text. These
/// fields are deliberately numeric: the caller supplies what the event header and table map already
/// know, rather than asking the error to describe itself.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct UndecodableMetadata {
    /// The raw event type code, when the event header supplied it.
    pub event_type: Option<u8>,
    /// The numeric table id, when one is known.
    pub table_id: Option<u64>,
    /// The total event size in bytes, when the header supplied it.
    pub event_size: Option<u64>,
}

impl UndecodableMetadata {
    fn detail(self) -> Option<String> {
        let mut fields = Vec::new();
        if let Some(event_type) = self.event_type {
            fields.push(format!("event type {event_type}"));
        }
        if let Some(table_id) = self.table_id {
            fields.push(format!("table id {table_id}"));
        }
        if let Some(event_size) = self.event_size {
            fields.push(format!("event size {event_size} bytes"));
        }
        if fields.is_empty() {
            None
        } else {
            Some(fields.join("; "))
        }
    }
}

/// A binlog event this build cannot map (review A-02): the bytes arrived and the decoder refused
/// them, so reading again from the saved position fails on the same bytes until a fixed build
/// runs. That is the difference from a source that is unreachable or has lost the file
/// ([`MissingBinlog`]) — one waits for the source, the other waits for a deploy, and only the
/// first is a network fault. The owner's ruling (2026-11-16) keeps a decode failure that exits
/// the process fatal, so the fields below are what the operator line has to name: kind, table,
/// position, typed event metadata and, for a lazyview refusal, its reason and remediation.
#[derive(Debug)]
pub struct Undecodable {
    /// The event kind with its raw code, e.g. `rows(UPDATE_ROWS_V1)(31)` or `TABLE_MAP(19)`.
    pub kind: String,
    /// The table the event names when one is known: `schema.table` when a TABLE_MAP was seen for
    /// the id, `table id <n>` when it was not — the second is the commonest reason a rows event
    /// cannot be decoded. `None` for a failure to map the event itself, where no table is named
    /// by the bytes at all.
    pub table: Option<String>,
    /// Where the event sits in the binlog file: the position the reader keeps coming back to.
    pub position: Position,
    /// Typed event metadata and, for a [`DecodeRefusal`], its fixed reason and remediation.
    /// Never an arbitrary error's `Display` or `Debug`.
    detail: String,
}

impl Undecodable {
    /// Tags an error of the mapper with what the event was. Called only where an event failed,
    /// never on the hot path. A [`DecodeRefusal`] in the chain contributes its fixed reason and
    /// action; every other error is deliberately not formatted or retained because its message can
    /// contain row data. Use [`Undecodable::tag_with_metadata`] for additional typed metadata.
    pub fn tag(
        e: anyhow::Error,
        kind: String,
        table: Option<String>,
        at: &Position,
    ) -> anyhow::Error {
        Self::tag_with_metadata(e, kind, table, at, UndecodableMetadata::default())
    }

    /// Tags an error with caller-supplied typed metadata. The original error is dropped rather
    /// than copied into `detail`; a full chain can be logged at DEBUG by the caller before tagging.
    /// Only a typed [`DecodeRefusal`] is recognized, by downcasting the chain, so dependency and
    /// I/O error text remains metadata-only.
    pub fn tag_with_metadata(
        e: anyhow::Error,
        kind: String,
        table: Option<String>,
        at: &Position,
        metadata: UndecodableMetadata,
    ) -> anyhow::Error {
        let reason = e
            .chain()
            .find_map(|c| c.downcast_ref::<DecodeRefusal>())
            .map(|r| r.to_string());
        let detail = match (metadata.detail(), reason) {
            (Some(metadata), Some(reason)) => format!("{metadata}; {reason}"),
            (Some(metadata), None) => metadata,
            (None, Some(reason)) => reason,
            (None, None) => "no additional metadata".to_owned(),
        };
        anyhow::Error::new(Self {
            kind,
            table,
            position: at.clone(),
            detail,
        })
    }
}

impl std::fmt::Display for Undecodable {
    /// The one line an operator of a crashing instance gets (the owner's ruling of 2026-11-16
    /// keeps a decode failure fatal): kind, position, table when the bytes name one, typed event
    /// metadata, and a lazyview refusal's reason and remediation when present. The engine logs it
    /// as it is, so no prefix of its own repeats these words.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.table {
            Some(t) => write!(
                f,
                "cannot decode {} at {}: table {}, {}",
                self.kind, self.position, t, self.detail
            ),
            None => write!(
                f,
                "cannot decode {} at {}: {}",
                self.kind, self.position, self.detail
            ),
        }
    }
}

impl std::error::Error for Undecodable {}

/// True when the stream failed because an event cannot be decoded rather than because the source
/// went away (A-02), so the caller backs off instead of reconnecting on the network schedule.
/// Two sources, both the decoder's own: an error the mapper tagged with [`Undecodable`], and a
/// dump packet that is not a readable event at all — the reader reports those as an `io::Error`
/// of the invalid-data class. A truncated read arrives as `UnexpectedEof`, which [`is_transient`]
/// owns: a cut connection is not a decoder bug.
pub fn is_undecodable(e: &anyhow::Error) -> bool {
    fn undecodable_io(io: &std::io::Error) -> bool {
        matches!(
            io.kind(),
            std::io::ErrorKind::InvalidData
                | std::io::ErrorKind::InvalidInput
                | std::io::ErrorKind::Unsupported
        )
    }
    e.chain().any(|c| {
        c.downcast_ref::<Undecodable>().is_some()
            || match c.downcast_ref::<mysql_async::Error>() {
                Some(mysql_async::Error::Io(mysql_async::IoError::Io(io))) => undecodable_io(io),
                _ => false,
            }
            || c.downcast_ref::<std::io::Error>()
                .is_some_and(undecodable_io)
    })
}

#[derive(Debug, Clone)]
pub struct ServerInfo {
    pub flavor: Flavor,
    pub version: String,
    /// `@@lower_case_table_names` (0: table names and aliases are case-sensitive), which decides
    /// with the flavor's caps how the analyzer matches FROM names ([`crate::dialect::NameCase`]).
    pub lower_case_table_names: u32,
}

/// One decoded stream item. Row data stays undecoded until
/// [`BinlogReader::decoded_rows`](crate::binlog::BinlogReader::decoded_rows) is called, so
/// events for unwatched tables cost nothing beyond framing.
#[derive(Debug, Clone)]
pub enum Item {
    TableMap {
        table_id: u64,
        schema: String,
        table: String,
        columns: u64,
    },
    Rows {
        table_id: u64,
        kind: RowsKind,
        event: Event,
    },
    /// Transaction committed (XID or COMMIT query). `pos` is where to resume after it.
    ///
    /// Also ends a one-phase XA transaction (`XA COMMIT … ONE PHASE`); on MySQL/Percona that
    /// transaction starts with [`Item::XaStart`], on MariaDB it is logged as a plain one.
    Commit {
        pos: Position,
    },
    /// An XA transaction begins; its rows follow, and it ends with [`Item::XaPrepare`] (or
    /// `Commit` for one-phase commits). MySQL: `XA START` query; MariaDB: GTID event flagged
    /// as prepared XA (emitted right after its [`Item::Gtid`]).
    XaStart {
        xid: String,
    },
    /// `XA PREPARE`: the XA transaction's rows are durable but **not visible** until the
    /// matching [`Item::XaEnd`], which may come much later (other transactions in between).
    /// A resumable boundary like `Commit`.
    XaPrepare {
        xid: String,
        pos: Position,
    },
    /// `XA COMMIT xid` (`commit = true`) or `XA ROLLBACK xid` of a prepared XA transaction. A
    /// resumable boundary; carries no rows.
    XaEnd {
        xid: String,
        commit: bool,
        pos: Position,
    },
    /// Any non-transactional statement (DDL etc.), already committed. `pos` as above.
    ///
    /// Exception: `CREATE TABLE … SELECT` is logged as this statement followed by the new
    /// table's row events and a `Commit` in the same transaction; `pos` (right after the
    /// statement) then lies inside that transaction, and resuming there yields those rows and
    /// the `Commit`. When the exact end of a statement inside a transaction is unknown
    /// (MariaDB 11.4+, after a TABLE_MAP), `pos` is the previous boundary instead (`Commit`
    /// likewise), so resuming replays that transaction.
    Statement {
        schema: String,
        query: String,
        pos: Position,
    },
    /// GTID of the transaction (or statement) whose items follow. MySQL/Percona:
    /// `uuid:gno` (`uuid:tag:gno` for tagged GTIDs); MariaDB: `domain-server-seq`.
    Gtid {
        gtid: String,
    },
    /// The source reports lost changes (an `INCIDENT` event: it could not log the rows of a
    /// statement, e.g. one on a non-transactional table that outgrew
    /// `max_binlog_stmt_cache_size`) and does not say of which table. This module only reads it;
    /// the caller answers it. A resumable boundary like `Commit`: the event is a group of its own
    /// that no commit event follows. MySQL/Percona write it right after its [`Item::Gtid`] (the
    /// statement's cache is replaced by this one event), MariaDB without a GTID.
    Incident {
        pos: Position,
    },
    Heartbeat,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowsKind {
    Insert,
    Update,
    Delete,
}

/// Which arm of [`Reader`] a stream runs on: the `Copy` tag of the choice [`Reader::connect`]
/// made once, so the choice is assertable without holding a reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReaderArm {
    /// A MySQL-family stream, read by [`crate::binlog::BinlogReader`].
    Mysql,
    /// A PostgreSQL stream, read by `crate::pgsrc::stream::PgReader` (PR S2g).
    ///
    /// A plain tag: it names no host type, which is why it is the one part of the arm that is not
    /// gated. The reader it stands for is host code behind `service`, so
    /// `Reader::Postgres` and every arm that matches it are `#[cfg(feature = "service")]`, and this
    /// build (the host-neutral one, without `service`) answers "that family has an arm; the reader that
    /// fills it is not in this build" — `Reader::connect` says so by name.
    Postgres,
}

/// The reader of one stream: one arm per source family, opened once by [`Reader::connect`] and
/// never re-chosen while the stream lives. The PostgreSQL arm arrives with the pgoutput reader
/// (`S2g`), which is what this shape exists for.
///
/// No trait object, on purpose: every method below matches, so adding a family makes the
/// compiler name every question its reader must answer, and an item costs one tag read. The
/// engine holds a `Reader` and a [`SourceItem`] and never the driver's pair, so a reader and an
/// item of another family cannot be handed to each other.
///
/// Host-neutral (H2): it forwards to [`crate::binlog::BinlogReader`] (a shared library module) and
/// names no host type. The binlog reader's telemetry parents are that reader's own spans, so the caller
/// that stamps them takes the arm through [`Reader::mysql`] rather than this enum naming them.
/// The PostgreSQL arm is `#[cfg(feature = "service")]` for exactly that rule: its reader lives in
/// `pgsrc`, which is host code (decision D5), so under `--no-default-features` — the build the
/// copy set is judged by — the variant, its `use` and every arm that names it are not compiled.
/// The `nodefault` CI leg is what proves this enum stays copyable.
///
/// The size lint is answered here rather than by a pointer, for a reason worth keeping: both arms
/// are **session handles held once per run** (a binlog dump connection with its prefetch buffers; a
/// walsender with its catalog session and relation cache), not values that move per item — the
/// per-item value is [`SourceItem`], whose arms are words and a `Bytes`. Boxing either arm would buy
/// nothing and cost something: boxing the MySQL one puts a pointer hop in front of every call the
/// stream loop and the flush make on the reader, for the life of the process, and boxing the
/// PostgreSQL one shrinks a size nobody ever pays for. Before this arm the enum had a single
/// variant, so the lint had nothing to compare against; the two arms are the same kind of thing,
/// held the same way.
#[allow(clippy::large_enum_variant)] // one Reader per run, never copied: see the note above
pub enum Reader {
    /// A MySQL-family stream (MySQL, MariaDB, Percona).
    Mysql(crate::binlog::BinlogReader),
    /// A PostgreSQL stream (PR S2g): the walsender session, the ordinary session beside it that
    /// answers the catalog, and the relation cache — all owned by
    /// [`crate::pgsrc::stream::PgReader`], which is where that design is documented.
    #[cfg(feature = "service")]
    Postgres(crate::pgsrc::stream::PgReader),
}

/// One item of a stream, from the reader chosen at connect: the same rule as [`Reader`], one arm
/// per family, matched once per item.
#[derive(Debug, Clone)]
pub enum SourceItem {
    /// An [`Item`] the MySQL-family reader yielded.
    Mysql(Item),
    /// A [`crate::pgsrc::stream::PgItem`] the PostgreSQL reader yielded (PR S2g): the transaction
    /// boundaries with the transaction's rows between them, a truncate, a beat, and a record this
    /// build has no handling for. Same rule as [`Reader`]'s arm: gated on `service`, because the
    /// item type belongs to the host module the reader belongs to.
    #[cfg(feature = "service")]
    Postgres(crate::pgsrc::stream::PgItem),
}

/// The stream loop's `Send` requirement: an embedder spawns the loop that holds a `Reader`, so
/// the enum is pinned to the auto traits its arm already has (the twin of the assertion beside
/// `Tracker` in `binlog/stream.rs`).
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Reader>();
};

impl Reader {
    /// The arm this reader was built with — the tag of the choice [`Self::arm_of`] made.
    pub fn arm(&self) -> ReaderArm {
        match self {
            Self::Mysql(_) => ReaderArm::Mysql,
            #[cfg(feature = "service")]
            Self::Postgres(_) => ReaderArm::Postgres,
        }
    }

    /// The arm [`Self::connect`] opens for `family`: the one place a stream's reader is chosen,
    /// once and from the family alone. A family with no reader yet is refused by name, never
    /// served by another family's arm (the rule `dialect`'s parse profile keeps too).
    fn arm_of(family: crate::dialect::Family) -> anyhow::Result<ReaderArm> {
        match family {
            crate::dialect::Family::Mysql => Ok(ReaderArm::Mysql),
            crate::dialect::Family::Postgres => {
                // The reader exists (PR S2g), so the family selects its arm — but only where the
                // host module that holds it is compiled. Without `service` there is no PostgreSQL
                // reader to choose, and the family is refused by name as it was before: the choice
                // is made here alone either way, so the two builds cannot drift apart.
                #[cfg(feature = "service")]
                {
                    Ok(ReaderArm::Postgres)
                }
                #[cfg(not(feature = "service"))]
                {
                    Err(anyhow::anyhow!("PostgreSQL sources are not supported yet"))
                }
            }
        }
    }

    /// Opens a stream from `from` as replica `server_id`, on the reader of `family`: the same
    /// call the arm's own reader makes ([`crate::binlog::BinlogReader::connect_session`] for the
    /// MySQL family, with its GTID start, its heartbeat, its server check and its connect-time
    /// session settings), so this adds no request, no allocation and no cost — only the choice,
    /// made here and nowhere else.
    ///
    /// `server` is the identity of the server whose binlog `from` and `gtid` belong to (#684):
    /// the connection asks the server it reached who it is before it requests anything, and
    /// another server is refused with [`ServerChanged`]. `None` asks nothing.
    ///
    /// `settings` are the session variables to put on the replication connection before the dump is
    /// requested (empty is every connect as it was): what the server has to hold a blocked dump
    /// write open for is the caller's question, so it comes from the caller and this seam only
    /// carries it — see [`crate::binlog::SessionVar`].
    #[allow(clippy::too_many_arguments)] // the arm's own connect, plus the server it must reach
    pub async fn connect(
        family: crate::dialect::Family,
        opts: mysql_async::Opts,
        server_id: u32,
        flavor: Flavor,
        from: &Position,
        gtid: Option<&str>,
        heartbeat: std::time::Duration,
        server: Option<&str>,
        settings: &[crate::binlog::SessionVar],
    ) -> anyhow::Result<Reader> {
        match Self::arm_of(family)? {
            ReaderArm::Mysql => Ok(Reader::Mysql(
                crate::binlog::BinlogReader::connect_session(
                    opts, server_id, flavor, from, gtid, heartbeat, server, settings,
                )
                .await?,
            )),
            // Refused rather than opened, and named: this call takes a binlog position and
            // `mysql_async`'s Opts, which a PostgreSQL session answers nothing about. The family's
            // own call is [`Self::connect_postgres`], which exists only where `pgsrc` is compiled
            // (`service`); in the build without it, [`Self::arm_of`] has already refused the family
            // by name, so this arm is reached only where the other call is available.
            ReaderArm::Postgres => Err(anyhow::anyhow!(
                "a PostgreSQL stream is opened by Reader::connect_postgres, which takes the DSN, \
                 the instance id and the publication; this call takes a binlog position and \
                 mysql_async's Opts, which a PostgreSQL session answers nothing about"
            )),
        }
    }

    /// Opens the PostgreSQL stream (PR S2g): the slot's session, the walsender session and
    /// `START_REPLICATION`, through [`crate::pgsrc::stream::PgReader::connect`].
    ///
    /// The sibling of [`Self::connect`], not a branch of it: what a stream is opened on is a
    /// different question per family (a binlog position and `mysql_async`'s Opts versus a DSN, an
    /// instance id and a publication), and forcing both through one signature would make this call
    /// lie about half of its arguments. The *choice* stays in one place: [`Self::arm_of`] is still
    /// the only answer to "which reader does this family get", and the test
    /// `the_postgresql_family_selects_the_postgresql_arm` pins that this function's arm is it.
    ///
    /// The engine's stream loop calls this for a PostgreSQL source (`Engine::open_reader`, pgsrc E2),
    /// which `Config::from_lookup` admits only behind the test hook `LAZYVIEW_TEST_PG_SOURCE` until
    /// PR S5d-2 lifts the `postgres://` source refusal.
    #[cfg(feature = "service")]
    pub async fn connect_postgres(cfg: crate::pgsrc::stream::Config<'_>) -> anyhow::Result<Reader> {
        let reader = Reader::Postgres(crate::pgsrc::stream::PgReader::connect(&cfg).await?);
        debug_assert_eq!(reader.arm(), ReaderArm::Postgres);
        Ok(reader)
    }

    /// The stream's single poll point: the next item, as the neutral [`SourceItem`] of the reader
    /// this stream opened with; `Ok(None)` when the server closed the stream. Cancel-safe, as the
    /// arm's own `next` is. Cost: one tag read, no allocation (the item is moved, not copied).
    pub async fn next(&mut self) -> anyhow::Result<Option<SourceItem>> {
        match self {
            Self::Mysql(r) => r.next().await.map(|i| i.map(SourceItem::Mysql)),
            #[cfg(feature = "service")]
            Self::Postgres(r) => r.next_item().await.map(|i| i.map(SourceItem::Postgres)),
        }
    }

    /// Decodes the rows of a `Rows` item, plus the table ordinal of every
    /// image value and the rows' own column map, and without column names (the arm's
    /// [`crate::binlog::BinlogReader::decoded_rows`]). This is the path the engine reads.
    /// Cost: one tag read on top of
    /// the arm's call. A family added later answers this on its own arm.
    pub fn decoded_rows(
        &self,
        table_id: u64,
        event: &Event,
    ) -> anyhow::Result<crate::binlog::DecodedRows> {
        match self {
            Self::Mysql(r) => r.decoded_rows(table_id, event),
            #[cfg(feature = "service")]
            Self::Postgres(_) => Err(anyhow::anyhow!(
                "this is the engine's binlog row path: it decodes mysql_async's Event into table \
                 ordinals. A PostgreSQL row's values are decoded by `PgReader::decoded_row` (PR \
                 S2h's from_pg_text), and asking the \
                 binlog decoder for them would answer with the wrong table's columns"
            )),
        }
    }

    /// What `rel_id` is: the relation this stream's `Relation` message described, as `pg_catalog`
    /// named it (PR S3e). This is where a `SourceItem::Postgres` item that names relations — a
    /// `PgItem::Truncate`, which carries OIDs and nothing else — gets the names the engine's plans
    /// are keyed by: the arm's `PgReader::table`, which answers from that cache alone.
    ///
    /// `Err` for an OID no `Relation` message described. That is not a broken stream: pgoutput
    /// describes a relation with its first *row change* and never inside a `Truncate` record, so a
    /// statement can name a relation this session has seen no row of. The caller says what that
    /// costs it (`Engine::on_postgres_truncate` marks on the safe side); this refuses rather than
    /// guess a name, as every other question about an unreconciled relation is answered here.
    ///
    /// `unused_variables` is allowed with `service` off for the same reason the arm's `dead_code`
    /// is (lib.rs): the arm that consumes the OID is the `Postgres` one, and that arm is what the
    /// library shape leaves out, so in that shape the parameter has nothing left to name.
    #[cfg_attr(not(feature = "service"), allow(unused_variables))]
    pub fn relation(&self, rel_id: u32) -> anyhow::Result<&crate::catalog::TableInfo> {
        match self {
            // No OIDs to name: this family's items carry a table id and the TABLE_MAP already named
            // it, and the engine reads that name from the item itself.
            Self::Mysql(_) => Err(anyhow::anyhow!(
                "the binlog arm names no relation by OID: its rows arrive with a TABLE_MAP that \
                 carries the schema and table name; this question is the PostgreSQL arm's"
            )),
            #[cfg(feature = "service")]
            Self::Postgres(r) => r.table(rel_id),
        }
    }

    /// The two images of one [`PgItem::Row`], decoded against the relation's cached description:
    /// the arm's [`crate::pgsrc::stream::PgReader::decoded_row`], which is this family's counterpart
    /// of [`Self::decoded_rows`] — one record at a time, because a pgoutput record is one row where a
    /// binlog rows event is a batch of them.
    ///
    /// This is the only place the engine's stream loop turns a row item into the images the feeds
    /// read (PR S2j), and the reason it is a `Reader` method rather than a call on the arm: the
    /// loop holds a `Reader` and an item and never the arm's type, exactly as it does for
    /// [`Self::decoded_rows`] and [`Self::relation`]. A record the cache cannot read comes back as
    /// [`crate::pgsrc::stream::DecodedRow::Fenced`] with the reason — not an error, not a skip — so
    /// a caller cannot apply the half of a row it happens to look at.
    ///
    /// The binlog arm refuses: its rows are `mysql_async`'s event bytes behind a table id, and
    /// asking this of it would answer with the wrong family's cells.
    ///
    /// `unused_variables` is allowed with `service` off for the same reason [`Self::relation`]'s is;
    /// the whole method is gated, because unlike [`Self::relation`] its signature names the arm's
    /// own types (`PgItem`, `DecodedRow`), and those are host code under `service` — which is also
    /// the only build with a stream loop to ask.
    #[cfg(feature = "service")]
    pub fn decoded_row<'a>(
        &'a self,
        item: &'a crate::pgsrc::stream::PgItem,
    ) -> anyhow::Result<crate::pgsrc::stream::DecodedRow<'a>> {
        match self {
            Self::Mysql(_) => Err(anyhow::anyhow!(
                "this is the binlog arm: its rows are the event bytes behind a table id, decoded by \
                 `decoded_rows`. A PostgreSQL row is the pgoutput record a `SourceItem::Postgres` \
                 row item carries; this question is the PostgreSQL arm's"
            )),
            #[cfg(feature = "service")]
            Self::Postgres(r) => r.decoded_row(item),
        }
    }

    /// The event after the last one read: the position a flush persists as its resume point.
    pub fn position(&self) -> &Position {
        match self {
            Self::Mysql(r) => r.position(),
            #[cfg(feature = "service")]
            Self::Postgres(r) => r.position(),
        }
    }

    /// The identity of the server this stream reads, as its connection read it before the dump
    /// (#684); `None` when the connect was not asked to check one. A PostgreSQL stream carries its
    /// cluster identity on the cursor instead (`pgsrc::resume::verdict`).
    pub fn server_identity(&self) -> Option<&str> {
        match self {
            Self::Mysql(r) => r.server_identity(),
            #[cfg(feature = "service")]
            Self::Postgres(_) => None,
        }
    }

    /// Ends the read batch; the consumer calls it when it flushes (the batch is the unit a flush
    /// applies), exactly as it calls the arm's own reader today.
    pub fn end_read_batch(&mut self) {
        match self {
            Self::Mysql(r) => r.end_read_batch(),
            // Nothing to release: this reader buffers no event of its own (it holds one at a time,
            // see its module doc), and the batch's real end is the ack the flush owes the slot —
            // `PgReader::acknowledge`, which PR S3c wires to the applied cursor.
            #[cfg(feature = "service")]
            Self::Postgres(_) => {}
        }
    }

    /// What this stream's replication slot looks like from inside the session that reads it
    /// (PR S2i): the position last reported to the server as durable, and how far that position
    /// trails the server's own WAL position. Both come from the walsender session's own atomics, so
    /// this costs two relaxed loads and no round trip, and it is also where the gap is compared with
    /// the server's `max_slot_wal_keep_size` (one log line per crossing of it, never one per call).
    ///
    /// `None` for a stream that has no slot: the MySQL arm publishes nothing here, and its reader
    /// answers nothing about `confirmed_flush_lsn`. The caller is the host's flush step, once per
    /// flush next to [`Self::end_read_batch`] — never per event.
    #[cfg(feature = "service")]
    pub fn slot_lag(&mut self) -> Option<crate::pgsrc::stream::SlotLag> {
        match self {
            Self::Mysql(_) => None,
            Self::Postgres(r) => Some(r.observe_slot()),
        }
    }

    /// What the stream's own session still holds for this reader: the bytes queued behind the next
    /// item and the bound they are held to (PR S2i) — the `Client::pending`-shaped question the
    /// upstream replication client asks itself, in bytes because this session's queue is bounded by
    /// bytes (#482's guard note). `None` for the MySQL arm, whose read-ahead is `mysql_async`'s.
    ///
    /// Nothing in lazyview waits on the answer: what brakes a slow consumer is the host's own drain
    /// queue and, behind it, TCP flow control. This is the number
    /// that says *why* [`Self::slot_lag`] sits where it does — a queue at its bound names a consumer
    /// that cannot keep up, an empty one names the network or the server.
    #[cfg(feature = "service")]
    pub fn pending(&self) -> Option<crate::pgsrc::transport::Pending> {
        match self {
            Self::Mysql(_) => None,
            Self::Postgres(r) => Some(r.pending()),
        }
    }

    /// The per-flush catalog re-check of PR S3d: has any relation this stream decodes rows of
    /// changed definition since the last flush. The answer is what the engine acts on
    /// (`Engine::ddl_recheck`, `src/engine/flush.rs`); nothing is decided here.
    ///
    /// One arm asks and one does not, exactly as [`SourceCaps::ddl_in_stream`] says
    /// ([`crate::pgsrc::catalog`]'s PostgreSQL answers, set by S1a): a MySQL-family source logs its
    /// `ALTER TABLE` in the stream itself, so `on_tables_changed` (`src/engine/routes.rs`) already
    /// knows about the change and asking the server again would be a statement per flush for nothing.
    /// The PostgreSQL arm's answer is `pg_catalog`'s, once.
    ///
    /// Cost on the MySQL path: one tag read and one empty verdict, no allocation beyond the two empty
    /// vectors — and per event, nothing at all on either arm.
    #[cfg(feature = "service")]
    pub async fn ddl_recheck(&mut self) -> anyhow::Result<crate::pgsrc::ddl_check::Verdict> {
        match self {
            Self::Mysql(_) => Ok(crate::pgsrc::ddl_check::Verdict::default()),
            Self::Postgres(r) => r.recheck_catalog().await,
        }
    }

    /// Closes the stream. Consumes the reader, as the arm's `close` does.
    pub async fn close(self) -> anyhow::Result<()> {
        match self {
            Self::Mysql(r) => r.close().await,
            #[cfg(feature = "service")]
            Self::Postgres(r) => r.close().await,
        }
    }

    // The image-map memo hooks (C-01, #7): the engine reads and reconciles the arm's memo at the
    // TABLE_MAP and DDL boundaries and reads it per rows event. Delegated, not re-implemented:
    // the memo lives in the reader that decodes the rows, and one match per call keeps it there.

    /// See [`crate::binlog::BinlogReader::image_map`].
    pub(crate) fn image_map(
        &self,
        table: &crate::catalog::TableRef,
        width: usize,
    ) -> crate::binlog::ImageRead {
        match self {
            Self::Mysql(r) => r.image_map(table, width),
            // The memo answers "how do I read an image of this table's width"; the PostgreSQL
            // answer is the one this enum already has for a table it could not reconcile: refuse,
            // never guess. (Nothing asks it yet: the engine's PostgreSQL row arm refuses the change
            // before reading an image, and PR S2j's feed is what will ask it: a PostgreSQL
            // relation's layout comes from `crate::pgsrc::relation`, never from this memo.)
            #[cfg(feature = "service")]
            Self::Postgres(_) => crate::binlog::ImageRead::Refused,
        }
    }

    /// See [`crate::binlog::BinlogReader::set_image_maps`].
    pub(crate) fn set_image_maps(
        &mut self,
        table: crate::catalog::TableRef,
        info: &crate::catalog::TableInfo,
        table_map_columns: u64,
        cands: &[Skip],
    ) -> Result<(), String> {
        match self {
            Self::Mysql(r) => r.set_image_maps(table, info, table_map_columns, cands),
            // No memo to set: a PostgreSQL relation's layout comes from the `Relation` message
            // against the catalog (`crate::pgsrc::relation`), not from a binlog TABLE_MAP. Loud
            // rather than silent, because a caller here would mean the engine grew a PostgreSQL
            // TABLE_MAP path without growing the feed that reads it.
            #[cfg(feature = "service")]
            Self::Postgres(_) => Err(format!(
                "the PostgreSQL arm has no image memo: a relation is described by its Relation \
                 message, not by a TABLE_MAP of `{}`.`{}` (PR S2j's feed is what will read it)",
                table.0, table.1
            )),
        }
    }

    /// See [`crate::binlog::BinlogReader::poison_image_maps`].
    pub(crate) fn poison_image_maps(&mut self, table: crate::catalog::TableRef) {
        match self {
            Self::Mysql(r) => r.poison_image_maps(table),
            // nothing to poison: no memo holds a layout of it.
            #[cfg(feature = "service")]
            Self::Postgres(_) => {}
        }
    }

    /// See [`crate::binlog::BinlogReader::forget_image_maps`].
    pub(crate) fn forget_image_maps(&mut self, table: &crate::catalog::TableRef) {
        match self {
            Self::Mysql(r) => r.forget_image_maps(table),
            // nothing to forget: no memo holds a layout of it.
            #[cfg(feature = "service")]
            Self::Postgres(_) => {}
        }
    }

    /// See [`crate::binlog::BinlogReader::forget_all_image_maps`].
    pub(crate) fn forget_all_image_maps(&mut self) {
        match self {
            Self::Mysql(r) => r.forget_all_image_maps(),
            // nothing to forget: the memo is the MySQL family's. A PostgreSQL relation's layout
            // lives in `crate::pgsrc::relation`, and `PgReader::decoded_row` reads it per row.
            #[cfg(feature = "service")]
            Self::Postgres(_) => {}
        }
    }

    /// See [`crate::binlog::BinlogReader::image_maps_reconciled`].
    pub(crate) fn image_maps_reconciled(
        &self,
        table: &crate::catalog::TableRef,
        columns: u64,
    ) -> bool {
        match self {
            Self::Mysql(r) => r.image_maps_reconciled(table, columns),
            // Never reconciled: nothing was reconciled, because a PostgreSQL relation is
            // described by its `Relation` message into `crate::pgsrc::relation`, not into this
            // memo. `false` is the conservative answer — a caller's fallback for a table it has
            // not reconciled is to reconcile it or refuse its rows, never to guess a layout.
            #[cfg(feature = "service")]
            Self::Postgres(_) => false,
        }
    }

    /// See [`crate::binlog::BinlogReader::image_map_shape`].
    pub(crate) fn image_map_shape(&self, table: &crate::catalog::TableRef) -> (u64, u64) {
        match self {
            Self::Mysql(r) => r.image_map_shape(table),
            // No memo, so no shape: the width pair of a layout that was never recorded, which
            // matches no table's column count — the same conservative answer as
            // [`Self::image_maps_reconciled`]'s `false`.
            #[cfg(feature = "service")]
            Self::Postgres(_) => (0, 0),
        }
    }

    /// The MySQL arm's own reader: for the two places that stamp a span with the batch's and the
    /// transaction's telemetry parent, which are the binlog reader's own ([`Reader`]'s doc says
    /// why this enum does not name them). It takes no event and holds nothing across an
    /// `await`, so the loop's `Send` shape is unchanged.
    pub fn mysql(&self) -> &crate::binlog::BinlogReader {
        match self {
            Self::Mysql(r) => r,
            // Not a question a PostgreSQL stream asks: the two callers stamp the binlog reader's
            // own batch and transaction spans, and this arm has no equivalent of them (a pgoutput
            // transaction's span arrives with PR S3c's fence over the open transaction). Loud
            // rather than a fake reader, because there is no answer to return: a PostgreSQL run is
            // refused before it can reach here, by the config's own refusal (pinned by
            // `engine::stream::tests::the_postgresql_stream_is_refused_before_it_reaches_the_engine`).
            #[cfg(feature = "service")]
            Self::Postgres(_) => panic!(
                "the binlog reader's telemetry parents belong to the MySQL arm: a PostgreSQL \
                 stream has no binlog batch or transaction span to stamp (PR S2g)"
            ),
        }
    }
}

/// The requested binlog file/position is not (or no longer) available on the server
/// (typically purged by `binlog_expire_logs_seconds` / `PURGE BINARY LOGS`).
#[derive(Debug, thiserror::Error)]
#[error("binlog {from} is not available on the server (purged?): {message}")]
pub struct MissingBinlog {
    pub from: Position,
    pub message: String,
}

/// A binlog connection reached a server other than the one whose binlog the stream's positions
/// name (#684): the server behind the source endpoint changed under a running stream (a VIP or DNS
/// failover, a proxy that moved its backend). The connection asked this server for nothing: no
/// dump was requested, so no position or set of the other server reached it.
#[derive(Debug, thiserror::Error)]
#[error(
    "the source endpoint now reaches server {found}, but the stream's positions belong to server \
     {expected}"
)]
pub struct ServerChanged {
    /// The server the positions belong to.
    pub expected: String,
    /// The server the connection reached.
    pub found: String,
}

/// The [`ServerChanged`] in `err`'s chain, if there is one.
pub fn server_changed(err: &anyhow::Error) -> Option<&ServerChanged> {
    err.chain().find_map(|e| e.downcast_ref::<ServerChanged>())
}

/// ER_MASTER_FATAL_ERROR_READING_BINLOG; also used for unrelated fatal dump errors, hence the
/// message check in [`missing_binlog_message`].
const ER_SOURCE_FATAL_ERROR_READING_BINLOG: u16 = 1236;

pub(crate) fn missing_binlog_message(e: &mysql_async::ServerError) -> bool {
    if e.code != ER_SOURCE_FATAL_ERROR_READING_BINLOG {
        return false;
    }
    let m = e.message.to_ascii_lowercase();
    // MySQL / Percona / MariaDB wordings for "file not in the index" / "file gone from disk" /
    // "GTIDs purged".
    [
        "could not find first log file",
        "could not open log file",
        "not found (errcode",
        "no such file",
        "purged",
    ]
    .iter()
    .any(|p| m.contains(p))
}

/// Whether `err` (anywhere in its chain) means the requested binlog was purged / does not exist.
pub fn is_missing_binlog(err: &anyhow::Error) -> bool {
    err.chain().any(|e| {
        e.downcast_ref::<MissingBinlog>().is_some()
            || matches!(e.downcast_ref::<mysql_async::Error>(), Some(mysql_async::Error::Server(se)) if missing_binlog_message(se))
            || e.downcast_ref::<mysql_async::ServerError>().is_some_and(missing_binlog_message)
    })
}

/// Server error codes meaning "not allowed": ER_DBACCESS_DENIED_ERROR (1044),
/// ER_ACCESS_DENIED_ERROR (1045; also what COM_REGISTER_SLAVE answers without REPLICATION SLAVE),
/// ER_TABLEACCESS_DENIED_ERROR (1142), ER_SPECIFIC_ACCESS_DENIED_ERROR (1227),
/// ER_PROCACCESS_DENIED_ERROR (1370).
pub(crate) const ACCESS_DENIED_CODES: [u16; 5] = [1044, 1045, 1142, 1227, 1370];

pub(crate) fn server_errors(
    err: &anyhow::Error,
) -> impl Iterator<Item = &mysql_async::ServerError> {
    err.chain()
        .filter_map(|e| match e.downcast_ref::<mysql_async::Error>() {
            Some(mysql_async::Error::Server(se)) => Some(se),
            _ => e.downcast_ref::<mysql_async::ServerError>(),
        })
}

/// Whether `err` is a privilege problem (wrong credentials, or a missing grant such as
/// REPLICATION SLAVE / REPLICATION CLIENT / BINLOG MONITOR).
pub fn is_access_denied(err: &anyhow::Error) -> bool {
    server_errors(err).any(|se| ACCESS_DENIED_CODES.contains(&se.code))
        || err
            .chain()
            .any(|e| e.to_string().contains("REPLICATION SLAVE privilege"))
}

/// Whether `err` means another replica connected with the same server_id (the server then drops
/// the older connection): MySQL/Percona 1236 "A replica with the same server_uuid/server_id …",
/// MariaDB 4052 (ER_SLAVE_SAME_ID) "A slave with the same server_uuid/server_id …".
pub fn is_duplicate_server_id(err: &anyhow::Error) -> bool {
    server_errors(err).any(is_duplicate_server_id_error)
}

pub(crate) fn is_duplicate_server_id_error(se: &mysql_async::ServerError) -> bool {
    // MariaDB's ER_SLAVE_SAME_ID (4052) is unambiguous by code; 1236 is also used for unrelated
    // fatal dump errors, so only there the message has to say "same server_id" (and
    // `missing_binlog_message` owns the other half of 1236).
    if se.code == 4052 {
        return true;
    }
    let m = se.message.to_ascii_lowercase();
    se.code == ER_SOURCE_FATAL_ERROR_READING_BINLOG
        && (m.contains("same server_uuid/server_id") || m.contains("same server_id"))
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{
        maria, mysql, Cursor, Flavor, Position, Reader, ReaderArm, Undecodable, UndecodableMetadata,
    };

    /// parse → cursor → `Display`: the text the metadata tables would hold again.
    fn round_trip(flavor: Flavor, text: &str) -> String {
        flavor.parse_cursor(text).expect("parses").to_string()
    }

    #[test]
    fn undecodable_detail_is_metadata_only() {
        use std::io::Write;
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct LogLines(Arc<Mutex<String>>);

        impl Write for LogLines {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_str(&String::from_utf8_lossy(buf));
                Ok(buf.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        const SECRET: &str = "SECRET-ROW-VALUE";
        let at = Position {
            file: "mysql-bin.000002".to_owned(),
            pos: 194,
        };
        let tagged = Undecodable::tag_with_metadata(
            anyhow::Error::new(std::io::Error::other(SECRET)),
            "rows(UPDATE_ROWS_V1)(31)".to_owned(),
            Some("shop.items".to_owned()),
            &at,
            UndecodableMetadata {
                event_type: Some(31),
                table_id: Some(7),
                event_size: Some(128),
            },
        );
        let detail = tagged
            .downcast_ref::<Undecodable>()
            .expect("the tag is an Undecodable")
            .detail
            .clone();
        assert!(!detail.contains(SECRET), "{detail}");
        assert!(detail.contains("event type 31"), "{detail}");
        assert!(detail.contains("table id 7"), "{detail}");
        assert!(detail.contains("event size 128 bytes"), "{detail}");
        assert!(!format!("{tagged:?}").contains(SECRET));

        // The original public entry point remains safe for lazywf as well.
        let compatible = Undecodable::tag(
            anyhow::Error::new(std::io::Error::other(SECRET)),
            "XID(16)".to_owned(),
            None,
            &at,
        );
        assert!(!format!("{compatible:#}").contains(SECRET));
        assert!(!format!("{compatible:?}").contains(SECRET));

        let cap = LogLines::default();
        let subscriber = tracing_subscriber::fmt::Subscriber::builder()
            .with_ansi(false)
            .with_writer({
                let cap = cap.clone();
                move || cap.clone()
            })
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!("binlog reader: {tagged:#}");
            tracing::warn!("compatible reader: {compatible:#}");
        });
        let log = cap.0.lock().unwrap_or_else(|e| e.into_inner()).clone();
        assert!(!log.contains(SECRET), "{log}");
        assert!(log.contains("cannot decode"), "{log}");
    }

    /// What a server may be called, lower-cased: the check runs against lower-cased text.
    const SERVER_NAMES: [&str; 4] = ["mariadb", "mysql", "percona", "oracle"];

    /// What makes a line decide behaviour rather than describe: a comparison or a name test
    /// against something the server said.
    const DECISIONS: [&str; 5] = ["==", "!=", ".contains(", "starts_with(", "ends_with("];

    /// The one job allowed to read a server's own name: the detection that turns `VERSION()` and
    /// `@@GLOBAL.version_comment` into a [`Flavor`]. The network edge hands it the server's words.
    const NAME_READERS: [&str; 3] = ["fn from_version", "fn from_version_comment", "fn is_this"];

    /// The six flags of #57, and the two flavor modules that must state them (Percona forwards
    /// MySQL's answers, which is what `percona.rs` is for).
    const CAP_FLAGS: [&str; 6] = [
        "old_image",
        "cascades_logged",
        "truncate_logged",
        "ddl_in_stream",
        "two_phase",
        "generated_in_image",
    ];

    /// The line with its `//` comment removed — prose, doc comments included, is not a behaviour
    /// branch. A `//` inside a string literal is not a comment.
    fn code_of(line: &str) -> String {
        let b: Vec<char> = line.chars().collect();
        let mut out = String::new();
        let (mut in_str, mut esc, mut i) = (false, false, 0);
        while i < b.len() {
            let c = b[i];
            if in_str {
                out.push(c);
                if esc {
                    esc = false;
                } else if c == '\\' {
                    esc = true;
                } else if c == '"' {
                    in_str = false;
                }
            } else if c == '"' {
                in_str = true;
                out.push(c);
            } else if c == '/' && b.get(i + 1) == Some(&'/') {
                break;
            } else {
                out.push(c);
            }
            i += 1;
        }
        out
    }

    /// Splits a comment-free line into its code with the string literals blanked, and the
    /// literals themselves: a name may sit in a message (the server's own protocol, or an error
    /// that names what it is) and must not sit in a comparison.
    fn split_strings(line: &str) -> (String, Vec<String>) {
        let mut code = String::new();
        let mut lits = Vec::new();
        let mut cur = String::new();
        let (mut in_str, mut esc) = (false, false);
        for c in line.chars() {
            if in_str {
                if esc {
                    cur.push(c);
                    esc = false;
                } else if c == '\\' {
                    cur.push(c);
                    esc = true;
                } else if c == '"' {
                    in_str = false;
                    code.push(' ');
                    lits.push(std::mem::take(&mut cur));
                } else {
                    cur.push(c);
                }
            } else if c == '"' {
                in_str = true;
                code.push(' ');
            } else {
                code.push(c);
            }
        }
        (code, lits)
    }

    /// The name of the `fn` a line belongs to (`None` before the first one), found on code text so
    /// a comment cannot name a function.
    fn fn_of(code: &str) -> Option<String> {
        let b = code.as_bytes();
        let mut i = 0;
        while i + 3 <= b.len() {
            if &b[i..i + 3] == b"fn " {
                let start = i + 3;
                let mut j = start;
                while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == b'_') {
                    j += 1;
                }
                return Some(format!("fn {}", &code[start..j]));
            }
            i += 1;
        }
        None
    }

    /// The reader a stream runs on is decided at connect, from the family alone: the same family
    /// twice is the same arm twice (the `Copy` tag answers without a connection), and the family
    /// with no reader in this build is refused by name instead of being served by the MySQL arm.
    /// That single choice is what lets the engine hold a `Reader` and a [`SourceItem`] rather than a
    /// driver's pair.
    ///
    /// The PostgreSQL family's answer is the one that depends on the build, and this test is in the
    /// build-independent half of the truth: with `pgsrc` compiled (`service`) the family selects its
    /// own arm; without it there is no reader to choose, so the family is refused by name — never
    /// served by the MySQL arm. Which arm the PostgreSQL reader is built with, and that the two
    /// families never get the same one, is pinned beside the reader itself, in
    /// `the_postgresql_family_selects_the_postgresql_arm`.
    #[test]
    fn reader_choice_is_made_once() {
        use crate::dialect::Family;

        let first = Reader::arm_of(Family::Mysql).expect("the MySQL family has a reader");
        let again = Reader::arm_of(Family::Mysql).expect("the choice is stable, once per stream");
        assert_eq!(first, again);
        assert_eq!(first, ReaderArm::Mysql);

        #[cfg(feature = "service")]
        Reader::arm_of(Family::Postgres)
            .expect("the host build has the pgoutput reader, so the family selects its arm");
        #[cfg(not(feature = "service"))]
        {
            let refused = Reader::arm_of(Family::Postgres)
                .expect_err("without `service` there is no PostgreSQL reader to choose");
            assert!(
                format!("{refused:#}").contains("PostgreSQL"),
                "the refusal names the family: {refused:#}"
            );
        }
    }

    /// [`SourceCaps`] is the only behaviour switch of the source seam: none of these files chooses
    /// what to do by a server's name. The host-neutral rule of these modules (H2/S3: no host
    /// module, one shape for every server) makes that more than style: a product name in a
    /// behaviour position is a rule
    /// about one server sitting inside code that has to hold for all of them, and the first thing a
    /// new family would fall through. So a server name may appear in prose, in a message the
    /// server's own protocol needs, in an error that names what it is, and in the flavor detection
    /// that reads the server's `VERSION()` — never where a decision is made. The wider naming
    /// cleanup has
    /// its own audit PR; these are the files whose answers decide the stream.
    #[test]
    fn source_caps_are_the_only_behaviour_switch() {
        let files = [
            ("src/source/mod.rs", include_str!("mod.rs")),
            ("src/source/mysql.rs", include_str!("mysql.rs")),
            ("src/source/maria.rs", include_str!("maria.rs")),
            ("src/source/percona.rs", include_str!("percona.rs")),
        ];
        let mut offenders = Vec::new();
        for (file, text) in files {
            let mut current = String::new();
            for (no, raw) in text.lines().enumerate() {
                let (code, lits) = split_strings(&code_of(raw));
                if let Some(f) = fn_of(&code) {
                    current = f;
                }
                if !DECISIONS.iter().any(|t| code.contains(t)) {
                    continue;
                }
                for lit in lits {
                    let low = lit.to_ascii_lowercase();
                    let named = SERVER_NAMES.iter().any(|n| low.contains(n));
                    let allowed = NAME_READERS.iter().any(|f| current.starts_with(f));
                    if named && !allowed {
                        offenders.push(format!("{file}:{} in `{current}`: {}", no + 1, raw.trim()));
                    }
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "a server name decides behaviour in the source copy set:\n{}",
            offenders.join("\n")
        );

        // And the flags are the switch: `SourceCaps` carries every one of the six, and each of the
        // two modules that answers for a flavor of its own states its answer to all six. The third
        // is the one that forwards MySQL's whole `caps` — that forwarding is what its file is for.
        let answers = [files[0], files[1], files[2]];
        for flag in CAP_FLAGS {
            let needle = format!("{flag}:");
            for (file, text) in answers {
                assert!(text.contains(&needle), "`{flag}` is not answered in {file}");
            }
        }
    }

    /// What a server may be called, including the name that lives on this side of the source
    /// seam: `postgres` joins the four MySQL-family ones because the audit's file set reaches the
    /// host-side code that reads it (a name still only ever in a message or a refusal there,
    /// which the check below is what proves).
    const AUDIT_NAMES: [&str; 5] = ["mariadb", "mysql", "percona", "oracle", "postgres"];

    /// The jobs outside the source seam allowed to read a server's own words: the flavor
    /// detections and the family detection that turns a DSN scheme into a
    /// [`crate::dialect::Family`]. The same allowance as [`source_caps_are_the_only_behaviour_switch`]
    /// makes inside `src/source/`, widened for the files that own those detections.
    const AUDIT_READERS: [&str; 6] = [
        "fn from_version",
        "fn from_version_comment",
        "fn is_this",
        "fn from_dsn",
        "fn scheme_of",
        "fn detect",
    ];

    /// The line outside `src/source/` the heuristic still fires on and the tree keeps, named here
    /// so the exemption is one visible decision rather than a silenced failure: `tests/common/mod.rs`'s
    /// `is_mariadb` reads the *lane label* the harness was handed (`Server::flavor` is the compose
    /// service's name, e.g. `mariadb114` — a harness selector, not the server's self-report). A
    /// test that asks what the server *is* asks the server: `reader_is_mariadb`
    /// (`tests/read_endpoint.rs`) and `myf_is_mariadb` (`tests/indexes.rs`) are that pattern (#480).
    const AUDIT_EXEMPT: [&str; 1] = ["fn is_mariadb"];

    /// Every `.rs` under `dir`, name-sorted, skipping `tests` subdirectories — their files assert
    /// on names on purpose (see
    /// [`no_server_name_decides_behaviour_in_the_copy_set`]).
    fn audit_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        let Ok(entries) = std::fs::read_dir(dir) else {
            return out;
        };
        let mut paths: Vec<_> = entries.flatten().map(|e| e.path()).collect();
        paths.sort();
        for p in paths {
            if p.is_dir() {
                if p.file_name().is_some_and(|n| n == "tests") {
                    continue;
                }
                out.extend(audit_files(&p));
            } else if p.extension().is_some_and(|e| e == "rs") {
                out.push(p);
            }
        }
        out
    }

    /// Whether `first` occurs in `line` and `then` occurs after it — the shape of the audit's
    /// greps `if .*flavor ==` and `match .*flavor {`, without a regex dependency.
    fn ordered(line: &str, first: &str, then: &str) -> bool {
        line.find(first)
            .is_some_and(|i| line[i + first.len()..].contains(then))
    }

    /// The net brace change of a comment-free, string-blanked line. Character and byte literals
    /// (`'{'`, `b'}'`) are blanked too: only the *count* matters here, and one of these inside a
    /// test module would otherwise open or close the region walk early.
    fn brace_delta(code: &str) -> i32 {
        let b: Vec<char> = code.chars().collect();
        let (mut d, mut i) = (0i32, 0usize);
        while i < b.len() {
            let q = if b[i] == '\'' {
                Some(i)
            } else if b[i] == 'b' && b.get(i + 1) == Some(&'\'') {
                Some(i + 1)
            } else {
                None
            };
            if let Some(q) = q {
                // A literal is quote, one char or one escape, quote; anything else (a lifetime)
                // holds no brace and passes through.
                let j = q + 1;
                let k = if b.get(j) == Some(&'\\') {
                    j + 2
                } else {
                    j + 1
                };
                if b.get(k) == Some(&'\'') {
                    i = k + 1;
                    continue;
                }
            }
            d += match b[i] {
                '{' => 1,
                '}' => -1,
                _ => 0,
            };
            i += 1;
        }
        d
    }

    /// The other half of #57's audit, as a rule the tree holds itself (PR S4f): the files outside
    /// `src/source/` that decide what the stream, the dedup core and the planner do — the dialect
    /// seam, the analyzers, the engine and the suite harness — may not decide behaviour by a
    /// server's name either. The rule is the source seam's ([`source_caps_are_the_only_behaviour_switch`],
    /// whose own files this test therefore does not need to re-read): a name may sit in prose, in
    /// a message the protocol needs, in an error that names what it is, and in the detections that
    /// read the server's own words — never in a comparison. Plus the two greps the audit ran by
    /// hand before this test existed:
    ///
    /// * `if …flavor ==` and `match …flavor {` in `src/dedup` and `src/dialect`: those modules take
    ///   their answers from capability flags and from [`crate::dialect::Family`]'s seam, so a
    ///   flavor test back there is one product's rule re-entering code that must hold for all of
    ///   them (§1.8);
    /// * `crate::fence` in `src/source/postgres`: the source seam never reaches back into the
    ///   host's fence module (decision D5 — an embedder copies these files and compiles them
    ///   without the host).
    ///
    /// What the heuristic does not read, and why:
    ///
    /// * `#[cfg(test)]` items: test code *asserts* on names on purpose — a refusal message has to
    ///   name what it refuses — so the region of each such attribute, through the braces of the
    ///   `mod` or `fn` it annotates, is outside the audit. This tree always puts the attribute
    ///   alone on its line and never stacks a second attribute on it, which is what makes the
    ///   brace walk sound;
    /// * files whose whole module is test-only (an inner `#![cfg(test)]`, the `#[path]`-included
    ///   `src/analyzer/rename.rs` and friends) and `src/**/tests/` files, for the same reason:
    ///   they compile into no server-facing build at all — which is also why the renaming's
    ///   `SYSTEM_SCHEMAS` table stayed in `rename.rs` when S4f moved the rest: a test-only list
    ///   decides nothing a server can observe, so #57's rule does not reach it;
    /// * [`AUDIT_EXEMPT`] names the one line the exemption keeps, with its reason.
    #[test]
    fn no_server_name_decides_behaviour_in_the_copy_set() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let rel = |p: &std::path::Path| p.strip_prefix(root).unwrap_or(p).display().to_string();
        let lines_of = |p: &std::path::Path| -> Vec<String> {
            std::fs::read_to_string(p)
                .unwrap_or_else(|e| panic!("{}: {e}", rel(p)))
                .lines()
                .map(str::to_string)
                .collect()
        };

        // The greps, on raw lines exactly as the audit ran them (prose included: the grep fired
        // on a comment too, and a `match flavor {` written in prose is a rule someone will copy).
        let mut flavor_tests = Vec::new();
        for dir in ["src/dedup", "src/dialect"] {
            for file in audit_files(&root.join(dir)) {
                for (no, line) in lines_of(&file).iter().enumerate() {
                    if ordered(line, "if ", "flavor ==") || ordered(line, "match ", "flavor {") {
                        flavor_tests.push(format!("{}:{}: {}", rel(&file), no + 1, line.trim()));
                    }
                }
            }
        }
        assert!(
            flavor_tests.is_empty(),
            "a flavor test decides behaviour in src/dedup / src/dialect (§1.8: ask the capability \
             flag or the Family seam):\n{}",
            flavor_tests.join("\n")
        );

        let mut fences = Vec::new();
        for file in audit_files(&root.join("src/source/postgres")) {
            for (no, line) in lines_of(&file).iter().enumerate() {
                if line.contains("crate::fence") {
                    fences.push(format!("{}:{}: {}", rel(&file), no + 1, line.trim()));
                }
            }
        }
        assert!(
            fences.is_empty(),
            "the source seam reaches back into the host's fence module (D5: an embedder compiles \
             these files without the host):\n{}",
            fences.join("\n")
        );

        // The name heuristic, over the files `source_caps_are_the_only_behaviour_switch` does not
        // cover: `src/source/` is its set, this set is the rest of the S4f scope.
        let mut files = Vec::new();
        for dir in ["src/dialect", "src/analyze", "src/analyzer", "src/engine"] {
            files.extend(audit_files(&root.join(dir)));
        }
        for rel_file in ["src/engine.rs", "tests/common/mod.rs"] {
            let p = root.join(rel_file);
            if p.is_file() {
                files.push(p);
            }
        }
        let mut offenders = Vec::new();
        for file in files {
            let text =
                std::fs::read_to_string(&file).unwrap_or_else(|e| panic!("{}: {e}", rel(&file)));
            // A module that is test-only whole — an inner `#![cfg(test)]`, the shape of the
            // `#[path]`-included files (`src/analyzer/rename.rs`, `src/analyzer/tests_rename.rs`):
            // it compiles into no server-facing build at all, the same class as a `tests/` file.
            if text
                .lines()
                .map(code_of)
                .any(|c| c.trim().starts_with("#![cfg(test)]"))
            {
                continue;
            }
            let mut current = String::new();
            let mut depth: i32 = 0;
            let mut pending = false; // saw `#[cfg(test)]`, waiting for the item it annotates
            let mut region: Option<i32> = None; // depth the test-only item opened at
            for (no, raw) in text.lines().enumerate() {
                let (code, lits) = split_strings(&code_of(raw));
                let delta = brace_delta(&code);
                if let Some(entry) = region {
                    depth += delta;
                    if depth <= entry {
                        region = None;
                    }
                    continue;
                }
                if pending {
                    // Between the attribute and its item: only blank or attribute lines.
                    if code.trim().is_empty() || code.trim().starts_with('#') {
                        continue;
                    }
                    let entry = depth;
                    depth += delta;
                    if depth > entry {
                        region = Some(entry);
                    }
                    pending = false;
                    continue;
                }
                if code.contains("#[cfg(test)]") {
                    pending = true;
                    continue;
                }
                if let Some(f) = fn_of(&code) {
                    current = f;
                }
                if !DECISIONS.iter().any(|t| code.contains(t)) {
                    depth += delta;
                    continue;
                }
                for lit in lits {
                    let low = lit.trim().to_ascii_lowercase();
                    if low.len() < 4 {
                        continue;
                    }
                    let named = AUDIT_NAMES.iter().any(|n| low.contains(n))
                        || AUDIT_NAMES.iter().any(|n| n.contains(&low));
                    let allowed = AUDIT_READERS.iter().any(|f| current.starts_with(f))
                        || AUDIT_EXEMPT.iter().any(|f| current.starts_with(f));
                    if named && !allowed {
                        offenders.push(format!(
                            "{}:{} in `{current}`: {}",
                            rel(&file),
                            no + 1,
                            raw.trim()
                        ));
                    }
                }
                depth += delta;
            }
        }
        assert!(
            offenders.is_empty(),
            "a server name decides behaviour outside the source seam (the flags and the Family \
             seam are the switch):\n{}",
            offenders.join("\n")
        );
    }

    /// `truncate_logged` has ONE meaning and one reader: the engine's statement arm asks a query its
    /// first keyword, so the flag answers "does a **statement** of this source's stream ever name
    /// `TRUNCATE`, so that the emptying of a view's table is found where the statement is read".
    /// Each flavor answers for its own stream, and the two answers are what that arm needs: the
    /// MySQL family logs a `TRUNCATE` as a `QUERY` event, so the keyword is there to ask; a
    /// PostgreSQL source has no statement that ever says it (`pgoutput` sends a `Truncate` record,
    /// `crate::pgsrc::stream::PgItem::Truncate`, and the engine reads that message instead), so it
    /// answers `false`. It is NOT the other reading the field once carried — "the publication
    /// publishes `TRUNCATE`" — which is a pre-flight fact of `pg_publication.pubtruncate` that
    /// `crate::pgsrc::preflight`'s publication check refuses rather than degrades (lv-super's ruling
    /// of 2026-12-11, #668's follow-up): one field cannot mean both, and its only reader decides.
    #[test]
    fn the_truncate_flag_answers_the_statement_for_each_flavor() {
        for flavor in [Flavor::MySql, Flavor::Percona, Flavor::MariaDb] {
            assert!(
                flavor.detect().truncate_logged,
                "{flavor:?} logs a TRUNCATE as a QUERY event, so its statements carry the keyword \
                 the engine's statement arm reads"
            );
        }
        assert!(
            !Flavor::Postgres.detect().truncate_logged,
            "a PostgreSQL TRUNCATE is a message of the stream (PgItem::Truncate), never a \
             statement: a source whose publication publishes TRUNCATE still answers `false`, \
             because `true` would have the engine ask a keyword no statement of this family says"
        );
    }

    #[test]
    fn cursor_text_round_trips_pre_gtid() {
        // Every pre-GTID `file:pos` text is byte-for-byte unchanged through parse + Display.
        assert_eq!(
            round_trip(Flavor::MySql, "binlog.000012:1234"),
            "binlog.000012:1234"
        );
        assert_eq!(
            round_trip(Flavor::Percona, "binlog.000003:4"),
            "binlog.000003:4"
        );
        assert_eq!(
            round_trip(Flavor::MariaDb, "mariadb-bin.000003:42"),
            "mariadb-bin.000003:42"
        );
    }

    #[test]
    fn cursor_text_round_trips_with_gtid() {
        // The bracketed set survives verbatim — its own colons (uuid:1-5) never disturb the
        // file:pos split that precedes it.
        let mysql = "binlog.000012:1234[g=3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5:10,c80aa942-1111-2222-3333-c80aa9429562:3]";
        assert_eq!(round_trip(Flavor::MySql, mysql), mysql);
        let maria = "mariadb-bin.000003:42[g=0-1-100,1-2-50-60]";
        assert_eq!(round_trip(Flavor::MariaDb, maria), maria);
    }

    #[test]
    fn cursor_carries_gtid_apart_from_ordering() {
        // The set is carried, not ordered: two cursors at the same file:pos are equal and tie,
        // whatever set one of them carries (the ordering coordinate stays file:pos).
        let a = Cursor::from_parts(Flavor::MySql, "binlog.000001".into(), 100);
        let b = a.clone().with_gtid(Some("u:1-5".into()));
        assert_eq!(a, b);
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(a.gtid(), None);
        assert_eq!(b.gtid(), Some("u:1-5"));
        assert_eq!(b.to_string(), "binlog.000001:100[g=u:1-5]");
        // An empty set is not written: the bare `file:pos` is kept.
        assert_eq!(
            a.clone().with_gtid(Some(String::new())).to_string(),
            "binlog.000001:100"
        );
    }

    #[test]
    fn gtid_subset_table() {
        let s = |t: &str| mysql::parse_gtid_set(t);
        // empty saved set is a subset of anything
        assert!(mysql::gtid_subset(&s(""), &s("u:1-5")));
        // range within a range
        assert!(mysql::gtid_subset(&s("u:1-5"), &s("u:1-10")));
        // a gap (4,5) the source does not cover
        assert!(!mysql::gtid_subset(&s("u:1-5"), &s("u:1-3:6-9")));
        // two adjacent intervals cover the range
        assert!(mysql::gtid_subset(&s("u:1-5"), &s("u:1-3:4-6")));
        // single-number interval equals itself
        assert!(mysql::gtid_subset(&s("u:7"), &s("u:7")));
        assert!(!mysql::gtid_subset(&s("u:8"), &s("u:7")));
        // multi-sid: a missing sid breaks it, an extra sid in the source does not
        assert!(!mysql::gtid_subset(&s("u1:1-5,u2:1-2"), &s("u1:1-10")));
        assert!(mysql::gtid_subset(
            &s("u1:1-5,u2:1-2"),
            &s("u1:1-10,u2:1-3")
        ));
        assert!(mysql::gtid_subset(&s("u1:1-5"), &s("u1:1-10,u9:1")));
        // sid is matched case-insensitively (the server prints uuids in upper case)
        assert!(mysql::gtid_subset(&s("U:1-5"), &s("u:1-5")));
        // the same uuid recurring across groups merges its intervals
        assert!(mysql::gtid_subset(&s("u:4-5"), &s("u:1-2,u:3-4,u:5")));
    }

    #[test]
    fn gtid_subset_mariadb_lists() {
        let s = maria::parse_gtid_set;
        // per (domain, server) coverage of a `domain-server-seq` list
        assert!(mysql::gtid_subset(&s("0-1-100"), &s("0-1-100")));
        assert!(mysql::gtid_subset(&s("0-1-50"), &s("0-1-100")));
        assert!(!mysql::gtid_subset(&s("0-1-101"), &s("0-1-100")));
        // An explicit window `d-s-lo-hi` is covered by a high-water mark at or past its end; the
        // single-seq form is a high-water mark (transactions 1..=seq), not a bare point.
        assert!(mysql::gtid_subset(&s("0-1-40-60"), &s("0-1-100")));
        assert!(!mysql::gtid_subset(&s("0-1-40-110"), &s("0-1-100")));
        // a different server is a different key
        assert!(!mysql::gtid_subset(&s("0-2-50"), &s("0-1-100")));
        // multiple domains must each be covered
        assert!(mysql::gtid_subset(
            &s("0-1-50,1-2-10"),
            &s("0-1-100,1-2-10")
        ));
        assert!(!mysql::gtid_subset(
            &s("0-1-50,1-2-11"),
            &s("0-1-100,1-2-10")
        ));
        // empty saved set
        assert!(mysql::gtid_subset(&s(""), &s("0-1-100")));
    }

    /// The read endpoint's wait asks in the shape `MASTER_GTID_WAIT` parses, and that shape is not
    /// the cursor's: a set the engine consumed as a window (`0-1-40-60`) goes out as one
    /// high-water mark, and no token of it may carry four fields — the server's parser answers
    /// `ERROR 1941 Could not parse GTID list` for those, which is what #556's MariaDB lanes
    /// measured. The MySQL family's wait keeps the set grammar (its function reads intervals).
    #[test]
    fn the_read_wait_asks_in_the_shape_the_server_parses() {
        use super::{parse_set, render_wait};
        let maria = |t: &str| render_wait(Flavor::MariaDb, &parse_set(Flavor::MariaDb, t));
        assert_eq!(maria("0-1-100"), "0-1-100");
        assert_eq!(
            maria("0-1-40-60"),
            "0-1-60",
            "a window asks its high-water mark"
        );
        assert_eq!(maria("0-1-3,0-1-10-12"), "0-1-12");
        assert_eq!(maria("1-2-5,0-7-9,0-10-1"), "0-10-1,0-7-9,1-2-5");
        for token in maria("0-33414-109,0-33414-110-121").split(',') {
            assert_eq!(
                token.split('-').count(),
                3,
                "{token:?} is the cursor's shape, which MASTER_GTID_WAIT refuses (1941)"
            );
        }
        // The empty set asks for nothing (the caller asks nothing); never a four-field token.
        assert_eq!(maria(""), "");
        // The MySQL family's wait is its set grammar, intervals and all.
        assert_eq!(
            render_wait(Flavor::MySql, &parse_set(Flavor::MySql, "u:1-5,u:9")),
            "u:1-5,u:9"
        );
    }

    /// The set a run consumes is the field the flavor fills. `@@GLOBAL.gtid_executed` is MySQL's
    /// — on MariaDB it is NULL and the written set is `@@GLOBAL.gtid_binlog_state` — so a seed
    /// that read only the MySQL field left MariaDB runs with an empty consumed set, and an empty
    /// set asks no wait at all: the first build of a run read the reader's rows before its
    /// applier had them (#556's MariaDB lanes: `mv_rows_inserted` 36 of the source's 40, the four
    /// missing transactions already consumed from the stream, no wait asked, no refusal given).
    #[test]
    fn the_consumed_set_is_the_field_the_flavor_fills() {
        let st = |executed: Option<&str>, binlog: Option<&str>| super::GtidState {
            mode: None,
            executed: executed.map(str::to_string),
            purged: None,
            binlog_state: binlog.map(str::to_string),
        };
        assert_eq!(
            super::consumed_state(Flavor::MariaDb, &st(None, Some("0-1-40"))),
            Some("0-1-40"),
            "MariaDB's written set is gtid_binlog_state"
        );
        assert_eq!(
            super::consumed_state(Flavor::MariaDb, &st(Some("u:1-9"), Some("0-1-40"))),
            Some("0-1-40"),
            "a gtid_executed a server happens to report is not MariaDB's answer"
        );
        assert_eq!(
            super::consumed_state(Flavor::MySql, &st(Some("u:1-9"), None)),
            Some("u:1-9")
        );
        // The MySQL family has no second field to fall back to: binlog_state is MariaDB's.
        assert_eq!(
            super::consumed_state(Flavor::MySql, &st(None, Some("0-1-40"))),
            None
        );
        assert_eq!(
            super::consumed_state(Flavor::Percona, &st(None, None)),
            None
        );
    }

    /// PR C: the `[g=…]` text → the list `SET @slave_connect_state` takes. One high-water mark
    /// per `domain-server` pair (what the server reads from a list), intervals merged first, and
    /// nothing usable is an error — never an empty list, which the server would answer with a
    /// dump from its oldest binlog.
    #[test]
    fn maria_dump_gtid_list() {
        let list = |t: &str| maria::dump_gtid_list(t).unwrap();
        assert_eq!(list("0-1-100"), "0-1-100");
        // an explicit window goes out as its end: the server's list is a high-water mark too
        assert_eq!(list("0-1-40-60"), "0-1-60");
        // two entries of one pair merge to their highest seq, and pairs keep a stable order
        assert_eq!(list("0-1-3,0-1-10-12"), "0-1-12");
        assert_eq!(list("1-2-5,0-7-9,0-10-1"), "0-10-1,0-7-9,1-2-5");
        // whitespace and a repeated pair are tolerated (the text comes from a saved cursor)
        assert_eq!(list(" 0-1-4 , 0-1-2 "), "0-1-4");
        // Nothing usable: refused, with words that name the GTID list.
        for bad in ["", "   ", "not-a-list", "0-1", "0-1-x", "0-1-0", "0-1-5-3"] {
            let e = match maria::dump_gtid_list(bad) {
                Ok(list) => panic!("{bad:?} accepted as {list:?}"),
                Err(e) => e,
            };
            assert!(
                format!("{e:#}").contains("GTID list"),
                "{bad:?} refused with the wrong words: {e:#}"
            );
        }
    }

    /// The CI red of run 45446296665 (all 15 MariaDB legs): the dump is anchored on a state that
    /// names only the pairs the reader consumed, while the node has written others, and MariaDB
    /// answers such a request by searching for the first transaction of the pair the state omits —
    /// `Could not find GTID state requested by slave in any binlog files`, before strict mode has
    /// any say. So the question the engine asks before anchoring is *coverage of the node's pairs*,
    /// and it is asked in MariaDB's terms: a `domain-server` pair with a transaction in it.
    #[test]
    fn maria_dump_state_covers_every_pair_the_node_wrote() {
        // The cursor the failing legs saved: one window, joined mid-stream, no holes in it.
        let saved = "0-33114-486898-486924";
        // The node wrote only that pair, in either of the two spellings its state prints.
        assert!(maria::dump_state_covers("0-33114-486924", saved));
        assert!(maria::dump_state_covers("0-33114-1-486924", saved));
        // A node that has written nothing has no pair to name; seq 0 names no transaction.
        assert!(maria::dump_state_covers("", saved));
        assert!(maria::dump_state_covers("0-33114-0", saved));
        // A second domain the reader never saw — a writer with its own `gtid_domain_id`, which is
        // what the lifecycle suite's own injector leaves on a server every later job reuses: the
        // request would name only `0-33114`, and the dump would die choosing the binlog file.
        assert!(!maria::dump_state_covers(
            "0-33114-486924,4000000000-33114-7",
            saved
        ));
        // A second server id within the same domain is a second pair, and missing just the same.
        assert!(!maria::dump_state_covers("0-33114-486924,0-33115-2", saved));
        // Name the pair and the anchor is locatable again — the whole-set leg's own shape, which
        // is why that test passes on these same servers: its set grew to include what it injected.
        assert!(maria::dump_state_covers(
            "0-33114-486924,4000000000-33114-7",
            &format!("{saved},4000000000-33114-7")
        ));
        // The bar is the pair, not its height: the node having run ahead of the saved set is what
        // a resume *means*, and the server answers that (the dump starts after the named state).
        assert!(maria::dump_state_covers("0-33114-999999", saved));
    }

    /// The previous map/interval/sort implementation, kept as the test oracle for the linear scan.
    fn reference_dump_state_unnamed(node_state: &str, saved: &str) -> Option<String> {
        let want = maria::parse_gtid_set(saved);
        let named = |pair: &str| {
            want.get(pair)
                .is_some_and(|ivals| ivals.iter().any(|&(_, hi)| hi > 0))
        };
        let mut missing: Vec<String> = maria::parse_gtid_set(node_state)
            .into_iter()
            .filter(|(pair, ivals)| ivals.iter().any(|&(_, hi)| hi > 0) && !named(pair))
            .map(|(pair, _)| pair)
            .collect();
        missing.sort();
        missing.into_iter().next()
    }

    /// The refusal says which pair it refused over: the engine logs this, and a test that expects
    /// one anchor rather than the other reads the same answer. Naming the pair is the difference
    /// between `set_bytes=0` and an operator being able to tell a foreign `gtid_domain_id` from a
    /// set that was never saved at all.
    #[test]
    fn maria_says_which_pair_a_dump_state_does_not_name() {
        let saved = "0-33114-486898-486924";
        assert_eq!(maria::dump_state_unnamed("0-33114-486924", saved), None);
        assert_eq!(maria::dump_state_unnamed("", saved), None);
        assert_eq!(maria::dump_state_unnamed("0-33114-0", saved), None);
        assert_eq!(
            maria::dump_state_unnamed("0-33114-486924,4000000000-33114-7", saved).as_deref(),
            Some("4000000000-33114"),
            "the foreign domain is what the dump thread dies on, so it is what the line names"
        );
        assert_eq!(
            maria::dump_state_unnamed("0-33114-486924,0-33115-2", saved).as_deref(),
            Some("0-33115")
        );
        // A pair the set names but only at seq 0 does not count as named: it claims no
        // transaction, which is the same thing as being absent.
        assert_eq!(
            maria::dump_state_unnamed("0-33114-486924,7-9-3", "0-33114-486924,7-9-0").as_deref(),
            Some("7-9")
        );
    }

    #[test]
    fn maria_dump_state_unnamed_linear_matches_reference() {
        let cases = [
            ("", "", None),
            ("", "0-1-1", None),
            ("0-1-1", "", Some("0-1")),
            ("0-1-1", "0-1-1", None),
            ("0-1-1,0-2-1", "0-1-1", Some("0-2")),
            ("2-1-1,10-1-1,0-1-1", "", Some("0-1")),
            ("2-1-1,10-1-1", "", Some("10-1")),
            ("0-1-15,1-1-2", "0-1-10-20", Some("1-1")),
            ("0-1-15", "0-1-10-20", None),
            ("0-1-100,1-1-1", "0-1-10-20,0-1-1-2,0-1-5-6", Some("1-1")),
            ("0-1-1", "0-1-20-10", Some("0-1")),
            ("0-1-20-10", "", None),
            ("0-1-1,bad,2-1-nope,3-1,4-1-2-x,5-1-0", "", Some("0-1")),
            ("0-1-1", "0-1-nope,0-1,0-1-2-x", Some("0-1")),
        ];
        for (node_state, saved, expected) in cases {
            let actual = maria::dump_state_unnamed(node_state, saved);
            let reference = reference_dump_state_unnamed(node_state, saved);
            assert_eq!(
                actual.as_deref(),
                reference.as_deref(),
                "linear scan differs from the old implementation for node_state={node_state:?}, saved={saved:?}"
            );
            assert_eq!(
                actual.as_deref(),
                expected,
                "wrong pair for node_state={node_state:?}, saved={saved:?}"
            );
        }
    }

    /// The same cursor the failing legs stored reads back through the flavor's own grammar
    /// unchanged, and what the resume query *sends* is one `domain-server-seq` per pair: the
    /// interval form is the engine's storage spelling only, never the packet.
    #[test]
    fn maria_cursor_round_trips_and_the_dump_asks_in_mariadb_syntax() {
        use super::{parse_set, render_set};
        let text = "0-33114-486898-486924";
        assert_eq!(
            render_set(Flavor::MariaDb, &parse_set(Flavor::MariaDb, text)),
            text,
            "the window form does not survive a parse/render round trip"
        );
        let list = maria::dump_gtid_list(text).expect("the saved set renders as a dump list");
        assert_eq!(list, "0-33114-486924");
        // Every entry is `digits-digits-digits`, the only shape the dump thread's parser reads, and
        // the window's low end is gone from the request (it claimed contiguity the server must find).
        for tok in list.split(',') {
            let fields: Vec<&str> = tok.split('-').collect();
            assert_eq!(fields.len(), 3, "{list:?} is not a MariaDB gtid list");
            for f in fields {
                assert!(
                    !f.is_empty() && f.chars().all(|c| c.is_ascii_digit()),
                    "{tok:?} is not a MariaDB gtid list"
                );
            }
        }
        // A set with two pairs keeps two entries, each in that shape.
        let two = maria::dump_gtid_list("0-33114-1-40,4000000000-33114-7-9").unwrap();
        assert_eq!(two, "0-33114-40,4000000000-33114-9");
    }

    /// PR D: the engine's per-transaction merge (`source::merge_gtid`) and the render back to
    /// cursor text (`source::render_set`), per flavor. The merge accepts exactly the stream
    /// event's spellings and refuses anything else without touching the set (the safe
    /// under-claim); the render must round-trip through the same flavor's parse.
    #[test]
    fn gtid_merge_and_render_round_trip() {
        use super::{merge_gtid, render_set};
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        // MySQL family: sequential gnos extend in place, a repeat is a no-op, a tagged event
        // merges under its uuid, two intervals render as MySQL prints them.
        let mut set = mysql::GtidSet::new();
        for g in [
            format!("{u}:1"),
            format!("{u}:2"),
            format!("{u}:2"),
            format!("{u}:3:7"), // tagged: uuid:tag:gno
            u.to_uppercase().to_string() + ":9",
        ] {
            assert!(merge_gtid(Flavor::MySql, &mut set, &g), "{g}");
        }
        let junk = [format!("{u}:x"), format!("{u}:")];
        for bad in [
            "".to_string(),
            "u:1".into(),
            "nonsense".into(),
            junk[0].clone(),
            junk[1].clone(),
        ] {
            assert!(
                !merge_gtid(Flavor::MySql, &mut set, &bad),
                "{bad:?} accepted"
            );
        }
        let text = render_set(Flavor::MySql, &set);
        assert_eq!(text, format!("{u}:1-2,{u}:7,{u}:9"));
        // Render → parse is the identity on the intervals.
        assert_eq!(mysql::parse_gtid_set(&text), set);
        // MariaDB: the `domain-server-seq` event text merges densely per pair; the render is
        // the explicit-window form the parse (and `SET @slave_connect_state`) reads back.
        let mut set = mysql::GtidSet::new();
        for g in ["0-1-1", "0-1-2", "0-1-3", "1-2-5"] {
            assert!(merge_gtid(Flavor::MariaDb, &mut set, g), "{g}");
        }
        for bad in ["", "0-1", "0-1-x", "0-1-2-3", "a-b-c"] {
            assert!(
                !merge_gtid(Flavor::MariaDb, &mut set, bad),
                "{bad:?} accepted"
            );
        }
        assert_eq!(render_set(Flavor::MariaDb, &set), "0-1-1-3,1-2-5-5");
        assert_eq!(
            maria::parse_gtid_set(&render_set(Flavor::MariaDb, &set)),
            set
        );
        // A reader that joined mid-stream keeps a window that does not start at 1: the render
        // says exactly that (no high-water over-claim).
        let mut set = mysql::GtidSet::new();
        assert!(merge_gtid(Flavor::MariaDb, &mut set, "0-1-57"));
        assert_eq!(render_set(Flavor::MariaDb, &set), "0-1-57-57");
    }

    #[test]
    fn known_gtid_keys_allocate_no_strings_during_transaction_merges() {
        use std::hint::black_box;

        const N: usize = 64;
        let uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let mut mysql_set = mysql::GtidSet::new();
        mysql_set.insert(uuid.to_string(), vec![(1, 1)]);
        let mysql_gtids = (2..=(N as u64 + 1))
            .map(|n| format!("{uuid}:{n}"))
            .collect::<Vec<_>>();
        // Warm the lookup and decoder outside the counted window, repeating an existing gno.
        assert!(mysql::merge_gtid(&mut mysql_set, &format!("{uuid}:1")));
        let ((), mysql_allocations) = crate::alloc_measure::count(|| {
            for gtid in &mysql_gtids {
                assert!(black_box(mysql::merge_gtid(
                    &mut mysql_set,
                    black_box(gtid.as_str()),
                )));
            }
        });
        assert_eq!(
            mysql_allocations, 0,
            "{N} transactions on a known MySQL key must not allocate"
        );
        assert_eq!(
            mysql_set.get(uuid).map(Vec::as_slice),
            Some(&[(1, N as u64 + 1)][..])
        );

        let mut maria_set = mysql::GtidSet::new();
        maria_set.insert("0-1".to_string(), vec![(1, 1)]);
        let maria_gtids = (2..=(N as u64 + 1))
            .map(|n| format!("0-1-{n}"))
            .collect::<Vec<_>>();
        assert!(maria::merge_gtid(&mut maria_set, "0-1-1"));
        let ((), maria_allocations) = crate::alloc_measure::count(|| {
            for gtid in &maria_gtids {
                assert!(black_box(maria::merge_gtid(
                    &mut maria_set,
                    black_box(gtid.as_str()),
                )));
            }
        });
        assert_eq!(
            maria_allocations, 0,
            "{N} transactions on a known MariaDB key must not allocate"
        );
        assert_eq!(
            maria_set.get("0-1").map(Vec::as_slice),
            Some(&[(1, N as u64 + 1)][..])
        );

        // A vacant-key control proves that the counter still observes real insertion work.
        let mut new_mysql_set = mysql_set.clone();
        let new_uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429563";
        let new_gtid = format!("{new_uuid}:1");
        let (_, new_mysql_allocations) = crate::alloc_measure::count(|| {
            assert!(mysql::merge_gtid(&mut new_mysql_set, &new_gtid));
        });
        assert!(
            new_mysql_allocations > 0,
            "the vacant-key control must allocate a key and its map entry"
        );
    }

    #[test]
    fn merge_interval_binary_search_handles_gaps_and_coalescing() {
        type Case<'a> = (&'a [(u64, u64)], u64, u64, &'a [(u64, u64)]);
        let cases: &[Case<'_>] = &[
            (&[], 5, 5, &[(5, 5)]),
            (&[(1, 1), (5, 5)], 3, 3, &[(1, 1), (3, 3), (5, 5)]),
            (&[(1, 1), (5, 5)], 2, 2, &[(1, 2), (5, 5)]),
            (&[(1, 1), (5, 5)], 4, 4, &[(1, 1), (4, 5)]),
            (&[(1, 1), (3, 3), (7, 7)], 2, 2, &[(1, 3), (7, 7)]),
            (&[(1, 1), (3, 3), (7, 7)], 2, 6, &[(1, 7)]),
            (&[(1, 5), (10, 15)], 7, 8, &[(1, 5), (7, 8), (10, 15)]),
            (&[(1, 5), (10, 15)], 6, 9, &[(1, 15)]),
            (
                &[(u64::MAX - 1, u64::MAX)],
                u64::MAX,
                u64::MAX,
                &[(u64::MAX - 1, u64::MAX)],
            ),
        ];
        for &(initial, lo, hi, expected) in cases {
            let mut actual = initial.to_vec();
            mysql::merge_interval(&mut actual, lo, hi);
            assert_eq!(
                actual.as_slice(),
                expected,
                "merge [{lo}, {hi}] into {initial:?}"
            );
        }
    }

    #[test]
    fn non_sequential_merge_work_and_allocations_are_constant_at_two_sizes() {
        use std::hint::black_box;

        fn gaps(count: usize) -> Vec<(u64, u64)> {
            (0..count)
                .map(|i| {
                    let n = 1 + 3 * i as u64;
                    (n, n)
                })
                .collect()
        }

        let uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let mut observations = Vec::new();
        for count in [10usize, 100] {
            let index = count / 2;
            let n = 1 + 3 * index as u64;
            let mut intervals = gaps(count);
            intervals.reserve(1);
            let mut search_steps = 0;
            let merged =
                mysql::merge_interval_counted(&mut intervals, n + 1, n + 1, &mut search_steps);
            assert_eq!(merged, 1, "one neighbour, not a walk of {count} intervals");
            assert_eq!(intervals[index], (n, n + 1));
            // Both `partition_point` calls search all `count` intervals. std's binary search halves
            // `size` (size -= size / 2) while size > 1, one probe per halving, then probes once
            // more: ceil(log2 count) + 1 probes per search at every split point (10: 5, 100: 8).
            let probes_per_search = count.next_power_of_two().trailing_zeros() as usize + 1;
            let search_bound = 2 * probes_per_search;
            assert!(
                search_steps <= search_bound,
                "binary searches used {search_steps} probes, bound {search_bound}"
            );

            let mut measured = gaps(count);
            measured.reserve(1);
            let ((), core_allocations) = crate::alloc_measure::count(|| {
                mysql::merge_interval(black_box(&mut measured), black_box(n + 1), black_box(n + 1));
            });
            assert_eq!(core_allocations, 0);

            // A closed gap: n + 2 bridges (n, n + 1) and (n + 3, n + 3), so one interval is
            // drained in place (an O(I) tail shift, no allocation).
            let mut closed_steps = 0;
            let (closed, closed_allocations) = crate::alloc_measure::count(|| {
                mysql::merge_interval_counted(
                    black_box(&mut measured),
                    n + 2,
                    n + 2,
                    &mut closed_steps,
                )
            });
            assert_eq!(closed, 2);
            assert_eq!(measured.len(), count - 1);
            assert_eq!(measured[index], (n, n + 3));
            assert_eq!(closed_allocations, 0);
            assert!(closed_steps <= search_bound);

            // A new gap: m + 2 touches neither (m, m) nor (m + 4, m + 4), so `Vec::insert` shifts
            // the tail into the reserved slot (an O(I) tail shift, no allocation). It returns after
            // the first search.
            let mut spaced: Vec<(u64, u64)> = (0..count)
                .map(|i| {
                    let m = 1 + 4 * i as u64;
                    (m, m)
                })
                .collect();
            spaced.reserve(1);
            let m = 1 + 4 * index as u64;
            let mut gap_steps = 0;
            let (opened, gap_allocations) = crate::alloc_measure::count(|| {
                mysql::merge_interval_counted(black_box(&mut spaced), m + 2, m + 2, &mut gap_steps)
            });
            assert_eq!(opened, 0);
            assert_eq!(spaced.len(), count + 1);
            assert_eq!(spaced[index + 1], (m + 2, m + 2));
            assert_eq!(gap_allocations, 0);
            assert!(gap_steps <= probes_per_search);

            let mut mysql_set = mysql::GtidSet::new();
            mysql_set.insert(uuid.to_string(), gaps(count));
            let mysql_gtid = format!("{uuid}:{}", n + 1);
            let ((), mysql_allocations) = crate::alloc_measure::count(|| {
                assert!(black_box(mysql::merge_gtid(
                    black_box(&mut mysql_set),
                    black_box(mysql_gtid.as_str()),
                )));
            });
            assert_eq!(mysql_allocations, 0);
            assert_eq!(mysql_set.get(uuid).unwrap()[index], (n, n + 1));

            let mut maria_set = mysql::GtidSet::new();
            maria_set.insert("0-1".to_string(), gaps(count));
            let maria_gtid = format!("0-1-{}", n + 1);
            let ((), maria_allocations) = crate::alloc_measure::count(|| {
                assert!(black_box(maria::merge_gtid(
                    black_box(&mut maria_set),
                    black_box(maria_gtid.as_str()),
                )));
            });
            assert_eq!(maria_allocations, 0);
            assert_eq!(maria_set.get("0-1").unwrap()[index], (n, n + 1));

            println!(
                "I={count}: search_steps={search_steps} (bound {search_bound}), merged={merged}, core_allocations={core_allocations}, mysql_allocations={mysql_allocations}, maria_allocations={maria_allocations}; closed_gap: steps={closed_steps}, merged={closed}, allocations={closed_allocations}; new_gap: steps={gap_steps} (bound {probes_per_search}), merged={opened}, allocations={gap_allocations}"
            );
            observations.push((
                merged,
                core_allocations,
                mysql_allocations,
                maria_allocations,
                (closed, closed_allocations),
                (opened, gap_allocations),
            ));
        }
        // Only the O(log I) probe counts differ between the sizes; the merge work (intervals
        // touched) and the allocations are identical.
        assert_eq!(observations[0], observations[1]);
    }

    #[test]
    fn vacant_key_insert_work_and_allocations_are_constant_at_two_sizes() {
        use std::hint::black_box;

        const MYSQL_KEY: &str = "ffffffff-ffff-ffff-ffff-ffffffffffff";
        const MARIA_KEY: &str = "9999-9999";
        for (flavor, new_key) in [(Flavor::MySql, MYSQL_KEY), (Flavor::MariaDb, MARIA_KEY)] {
            // This is the insertion called by the vacant arm of both `merge_gtid` functions. Measure
            // that insertion itself, not merge_interval after the setup inserts.
            let mut warm = mysql::GtidSet::new();
            let mut warm_work = mysql::NormalizationWork::default();
            warm.insert_counted(new_key.to_string(), vec![(1, 1)], &mut warm_work);

            let mut observations = Vec::new();
            for existing in [10usize, 100] {
                let mut set = mysql::GtidSet::new();
                for i in 0..existing {
                    let key = match flavor {
                        Flavor::MySql => format!("00000000-0000-0000-0000-{i:012}"),
                        Flavor::MariaDb => format!("{}-1", 1000 + i),
                        _ => unreachable!(),
                    };
                    set.insert(key, vec![(1, 1)]);
                }
                assert_eq!(set.len(), existing);
                assert!(!set.contains_key(new_key));

                let mut work = mysql::NormalizationWork::default();
                let (previous, allocations) = crate::alloc_measure::count(|| {
                    set.insert_counted(
                        black_box(new_key.to_string()),
                        black_box(vec![(1, 1)]),
                        &mut work,
                    )
                });
                assert!(previous.is_none(), "the probe key must be vacant");
                assert_eq!(set.len(), existing + 1);
                assert_eq!(set.get(new_key).map(Vec::as_slice), Some(&[(1, 1)][..]));
                assert!(work.visits > 0 && work.comparisons > 0);
                println!(
                    "{flavor:?}, K={existing}: normalization_visits={}, normalization_comparisons={}, allocations={allocations}",
                    work.visits, work.comparisons
                );
                observations.push((work.visits, work.comparisons, allocations));
            }
            // K changes only the BTreeMap's O(log K) key search. The one-interval normalization
            // walk, its comparisons, and the measured allocations are identical at the two sizes.
            assert_eq!(
                observations[0], observations[1],
                "vacant-key one-interval insertion must not walk the existing keys"
            );
        }
    }

    #[test]
    fn gtid_sets_omit_empty_interval_lists() {
        let mysql = mysql::parse_gtid_set("bare:,bad:not-a-number,reversed:9-4,valid:1-2,valid:4");
        assert!(mysql.values().all(|ivals| !ivals.is_empty()));
        assert!(!mysql.contains_key("bare"));
        assert!(!mysql.contains_key("bad"));
        assert!(!mysql.contains_key("reversed"));
        assert_eq!(
            mysql.get("valid").map(Vec::as_slice),
            Some(&[(1, 2), (4, 4)][..])
        );

        let maria = maria::parse_gtid_set("0-1-9-4,1-2-0,2-3,3-4-5-5");
        assert!(maria.values().all(|ivals| !ivals.is_empty()));
        assert_eq!(maria.len(), 1);
        assert_eq!(maria.get("3-4").map(Vec::as_slice), Some(&[(5, 5)][..]));

        // A host-built empty value is dropped by the type's public insert path, so it cannot
        // reach either operation as a map entry.
        let mut empty = mysql::GtidSet::new();
        empty.insert("empty".into(), Vec::new());
        assert!(empty.is_empty());
        assert!(!empty.contains_key("empty"));
        assert!(mysql::gtid_missing(&empty, &mysql::GtidSet::new()).is_empty());
        assert!(mysql::gtid_subset(&empty, &mysql::GtidSet::new()));
    }

    fn empty_interval_input(flavor: Flavor, count: usize) -> String {
        (0..count)
            .map(|i| match flavor {
                Flavor::MySql => format!("00000000-0000-0000-0000-{i:012}:"),
                Flavor::MariaDb => format!("{}-1-5-3", 1000 + i),
                _ => unreachable!("only the two binlog flavors have interval sets"),
            })
            .collect::<Vec<_>>()
            .join(",")
    }

    fn counted_length_visits(
        flavor: Flavor,
        set: &mysql::GtidSet,
        limit: usize,
    ) -> (Option<usize>, usize) {
        let mut visits = 0;
        let length = match flavor {
            Flavor::MySql | Flavor::Percona => {
                mysql::render_set_len_bounded_counted(set, limit, &mut visits)
            }
            Flavor::MariaDb => maria::render_list_len_bounded_counted(set, limit, &mut visits),
            Flavor::Postgres => unreachable!("PostgreSQL has no interval set"),
        };
        (length, visits)
    }

    #[test]
    fn empty_interval_input_does_not_add_bounded_length_visits() {
        for flavor in [Flavor::MySql, Flavor::MariaDb] {
            let small_input = empty_interval_input(flavor, 4);
            let large_input = empty_interval_input(flavor, 40);
            assert_eq!(small_input.split(',').count(), 4);
            assert_eq!(large_input.split(',').count(), 40);
            let small = super::parse_set(flavor, &small_input);
            let large = super::parse_set(flavor, &large_input);
            assert!(small.is_empty() && large.is_empty());

            let (small_len, small_visits) = counted_length_visits(flavor, &small, usize::MAX);
            let (large_len, large_visits) = counted_length_visits(flavor, &large, usize::MAX);
            assert_eq!(small_len, Some(0));
            assert_eq!(large_len, Some(0));
            assert_eq!(small_visits, 0, "empty input keys must not be walked");
            assert_eq!(large_visits, 0, "empty input keys must not be walked");
            assert_eq!(super::render_set(flavor, &small), "");
            assert_eq!(super::render_set(flavor, &large), "");
        }
    }

    fn host_key(flavor: Flavor, i: usize) -> String {
        match flavor {
            Flavor::MySql => format!("00000000-0000-0000-0000-{i:012}"),
            Flavor::MariaDb => format!("{}-1", 1000 + i),
            _ => unreachable!("only the two binlog flavors have interval sets"),
        }
    }

    fn host_empty_interval_set(flavor: Flavor, count: usize) -> mysql::GtidSet {
        let mut set = mysql::GtidSet::new();
        for i in 0..count {
            // This is the public host construction path, not a parser bypass. The type drops the
            // empty value instead of retaining a map entry for a later walk to visit.
            set.insert(host_key(flavor, i), Vec::new());
        }
        set
    }

    fn host_set_with_empty_attempts(flavor: Flavor, count: usize) -> mysql::GtidSet {
        let mut set = mysql::GtidSet::new();
        let real_key = match flavor {
            Flavor::MySql => "ffffffff-ffff-ffff-ffff-ffffffffffff",
            Flavor::MariaDb => "9999-1",
            _ => unreachable!("only the two binlog flavors have interval sets"),
        };
        set.insert(real_key.to_string(), vec![(1, 1)]);
        for i in 0..count {
            set.insert(host_key(flavor, i), Vec::new());
        }
        set
    }

    #[test]
    fn host_empty_interval_entries_are_dropped_by_public_insert() {
        for flavor in [Flavor::MySql, Flavor::MariaDb] {
            let small = host_empty_interval_set(flavor, 4);
            let large = host_empty_interval_set(flavor, 40);
            assert!(small.is_empty() && large.is_empty());
            for set in [&small, &large] {
                let (length, visits) = counted_length_visits(flavor, set, usize::MAX);
                assert_eq!(length, Some(0));
                assert_eq!(visits, 0);
                let mut work = super::RenderWork::default();
                assert_eq!(super::render_set_counted(flavor, set, &mut work), "");
                assert_eq!(work.entries_rendered, 0);
                assert_eq!(work.tokens_rendered, 0);
                assert_eq!(work.bytes_rendered, 0);
            }
        }
    }

    #[test]
    fn host_empty_attempts_do_not_change_render_visits_at_1x_10x() {
        for flavor in [Flavor::MySql, Flavor::MariaDb] {
            let small = host_set_with_empty_attempts(flavor, 4);
            let large = host_set_with_empty_attempts(flavor, 40);
            assert_eq!(small.len(), 1);
            assert_eq!(large.len(), 1);
            assert!(small.values().all(|ivals| !ivals.is_empty()));
            assert!(large.values().all(|ivals| !ivals.is_empty()));

            let mut small_work = super::RenderWork::default();
            let mut large_work = super::RenderWork::default();
            let small_text = super::render_set_counted(flavor, &small, &mut small_work);
            let large_text = super::render_set_counted(flavor, &large, &mut large_work);
            assert_eq!(small_text, large_text);
            assert_eq!(small_work.entries_rendered, 1);
            assert_eq!(large_work.entries_rendered, small_work.entries_rendered);
            assert_eq!(small_work.tokens_rendered, 1);
            assert_eq!(large_work.tokens_rendered, small_work.tokens_rendered);
            assert_eq!(small_work.bytes_rendered, small_text.len());
            assert_eq!(large_work.bytes_rendered, large_text.len());

            let (small_len, small_visits) = counted_length_visits(flavor, &small, usize::MAX);
            let (large_len, large_visits) = counted_length_visits(flavor, &large, usize::MAX);
            assert_eq!(small_len, Some(small_text.len()));
            assert_eq!(large_len, Some(large_text.len()));
            assert_eq!(small_visits, 1);
            assert_eq!(large_visits, small_visits);
            println!(
                "{flavor:?}: render_entries={}/{}, length_visits={}/{}",
                small_work.entries_rendered,
                large_work.entries_rendered,
                small_visits,
                large_visits
            );
        }
    }

    #[test]
    fn bounded_render_length_matches_and_rejects_before_allocating() {
        use super::{parse_set, render_set, render_set_len_bounded};

        let cases = [
            (
                Flavor::MySql,
                parse_set(
                    Flavor::MySql,
                    "00000000-0000-0000-0000-000000000001:1-5:10,00000000-0000-0000-0000-000000000002:7",
                ),
            ),
            (
                Flavor::MariaDb,
                parse_set(Flavor::MariaDb, "0-1-1-3,1-2-5-5"),
            ),
        ];
        for (flavor, set) in cases {
            let text = render_set(flavor, &set);
            assert_eq!(
                render_set_len_bounded(flavor, &set, usize::MAX),
                Some(text.len()),
                "{flavor:?}"
            );
            assert_eq!(
                render_set_len_bounded(flavor, &set, text.len()),
                Some(text.len())
            );
            assert_eq!(render_set_len_bounded(flavor, &set, text.len() - 1), None);
            assert_eq!(render_set_len_bounded(flavor, &set, 0), None);
        }
    }
}
