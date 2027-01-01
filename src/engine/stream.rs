//! the binlog loop: read events, decide what each one means, feed the buffers, age the clocks.
use crate::accumulate::{
    feed_cascade_with_image, feed_map_with_image, feed_with_image, Fed, RebuildReason,
    RebuildTable, ViewDirty,
};
pub(super) use crate::accumulate::{INT_KEY_BYTES, KEY_BYTES};
use crate::analyze::{Mode, ViewPlan};
use crate::binlog::{self, Flavor, ImageMap, ImageRead, Item, Position};
use crate::catalog::TableRef;
use crate::config::MissingBinlog;
use crate::datum::{Datum, Key};
use crate::engine::build::{first_keyword, statement_target_table};
use crate::engine::connect::{server_code, BINLOG_CONNECT_TIMEOUT};
use crate::engine::lag::{lag_retry_due, source_was_away};
use crate::engine::plan::columns_changed;
use crate::engine::routes::{agree, answer_refusal, plan_reads_table, route_scan};
use crate::engine::state::{LAST_UNKNOWN, OTEL_CORE, STATS_PUBLISH_INTERVAL};
use crate::engine::*;
use crate::engine::{
    Drained, ImageRefusal, ImageRefusals, LeaderState, Read, RouteKind, RouteT, SourceClock,
    StreamEnd, StreamingGauge, TableNeed, XaTxn,
};
use crate::meta;
use crate::metrics::Metrics;
use crate::pgsrc::stream::PgItem;
use crate::source::liveness::Liveness;
use crate::source::{self, mysql, Cursor, Reader, SourceItem};
use crate::supervisor;
use anyhow::{anyhow, bail, Result};
use mysql_async::binlog::events::{Event, EventData};
use mysql_async::binlog::row::BinlogRow;
use std::collections::VecDeque;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{debug, error, info, warn, Level};

impl NeedAcc {
    /// C-01 (#7): records which columns of the table (as one plan's catalog read describes it) a
    /// layout of this server leaves out, and which the layout it refuses (`refused`,
    /// `source::refused_layout`) would. Plans that disagree on the shape keep none.
    pub(super) fn omits(
        &mut self,
        columns: &[crate::catalog::Column],
        layouts: &[source::Skip],
        refused: Option<source::Skip>,
    ) {
        if layouts.iter().any(|&s| s != source::Skip::None) {
            let mask: Box<[bool]> = columns
                .iter()
                .map(|c| layouts.iter().any(|s| s.omits(c)))
                .collect();
            agree(&mut self.omittable, mask);
        }
        if let Some(r) = refused {
            let mask: Box<[bool]> = columns.iter().map(|c| r.omits(c)).collect();
            let stored = columns
                .iter()
                .any(|c| r.omits(c) && c.generated.as_ref().is_some_and(|g| g.stored));
            agree(&mut self.refused, (mask, stored));
        }
    }

    /// Widens the read prefix to `c`: an image that stops below it cannot be read by position.
    pub(super) fn read(&mut self, c: usize) {
        self.reads = Some(self.reads.map_or(c, |r| r.max(c)));
    }

    /// The highest column one alias of `plan` may read: anywhere in its statement, its unit and
    /// membership columns, its literal image and its partial keys.
    pub(super) fn read_alias(&mut self, plan: &ViewPlan, ai: usize) {
        let a = &plan.aliases[ai];
        let hi = a
            .referenced
            .iter()
            .enumerate()
            .filter(|(_, b)| **b)
            .map(|(c, _)| c)
            .chain(
                a.membership
                    .iter()
                    .enumerate()
                    .filter(|(_, b)| **b)
                    .map(|(c, _)| c),
            )
            .chain(a.image_cols.iter().copied())
            .chain(a.direct_unit.iter().flatten().copied())
            .chain(
                plan.partial_of(ai)
                    .into_iter()
                    .flat_map(|(_, p)| p.iter().copied()),
            )
            .max();
        if let Some(c) = hi {
            self.read(c);
        }
    }

    /// Up to the last stored column of a shape (a cascade parent, a mapped child: which columns
    /// the derivation reads is cascade code's business, so every stored one is asked for; a
    /// generated one above them all is don't-care, a generated one below is needed for the
    /// positions of the others).
    pub(super) fn read_shape(&mut self, columns: &[crate::catalog::Column]) {
        if let Some(c) = columns.iter().rposition(|c| c.generated.is_none()) {
            self.read(c);
        }
    }

    /// A whole-view plan's column mask: `feed_rows` skips the refresh when none of these
    /// columns changed, so a value misread there would leave the view stale.
    pub(super) fn read_mask(&mut self, mask: &[bool]) {
        if let Some(c) = mask.iter().rposition(|b| *b) {
            self.read(c);
        }
    }
}

/// Whether an image side's absent columns (`zeros`, its present-bitmap's clear bits in order) are
/// exactly the ones `mask` marks: the side is in the layout the mask describes.
pub(super) fn absent_exactly(zeros: impl Iterator<Item = usize>, mask: &[bool]) -> bool {
    zeros.eq(mask
        .iter()
        .enumerate()
        .filter(|(_, &out)| out)
        .map(|(i, _)| i))
}

/// The log name of a rows event's kind.
pub(super) fn rows_kind_name(kind: binlog::RowsKind) -> &'static str {
    match kind {
        binlog::RowsKind::Insert => "insert",
        binlog::RowsKind::Update => "update",
        binlog::RowsKind::Delete => "delete",
    }
}

impl ImageRefusals {
    /// Whether refusing `key`'s images under `shape` is a question this run has already
    /// answered and is still owed the answer for: the versions that read the table were
    /// marked for their re-read and none has taken it yet. `true` means the caller drops this
    /// event's rows and decides, counts and logs nothing (R1).
    pub(super) fn holds(&self, key: &TableRef, shape: (u64, u64)) -> bool {
        self.decided
            .get(key)
            .is_some_and(|r| r.shape == Some(shape))
    }

    /// Records that `key`'s refusal under `shape` has been answered, keeping the WARN clock an
    /// earlier answer of this table left behind. An entry under another `shape` is a new
    /// disagreement — a DDL reconciled the table against another catalog, or a catalog that
    /// answered again un-poisoned it — and this is where it replaces the old one.
    pub(super) fn latch(&mut self, key: &TableRef, shape: (u64, u64)) {
        match self.decided.get_mut(key) {
            Some(r) => r.shape = Some(shape),
            None => {
                self.decided.insert(
                    key.clone(),
                    ImageRefusal {
                        shape: Some(shape),
                        warned: AtomicU64::new(0),
                    },
                );
            }
        }
    }

    /// The refused-image line of one table, at most one a minute on its own clock. A refused
    /// table that keeps streaming is one line, not one per rows event. `level`: WARN for the
    /// bounded windows (a DDL in flight, a catalog behind the stream), ERROR for a layout the
    /// release is not measured to write (`source::refused_layout`), which only the operator ends.
    pub(super) fn report(&self, key: &TableRef, why: &str, level: Level) {
        if let Some(r) = self.decided.get(key) {
            crate::accumulate::warn_throttled(&r.warned, || {
                let table = format!("{}.`{}`", key.0, key.1);
                if level == Level::ERROR {
                    error!(
                        table = %table,
                        "row images refused: {why}; the views that read the table re-read their source"
                    );
                } else {
                    warn!(
                        table = %table,
                        "row images refused: {why}; the views that read the table re-read their source"
                    );
                }
            });
        }
    }

    /// Opens the latch of every table `plan` reads: the version that began its round IS the
    /// re-read those refusals were answered with, so the next refused event of such a table is
    /// a new decision — its rows are changes that fresh read did not see. Only the answer is
    /// cleared, never the entry: the WARN clock stays, so a table that keeps being refused
    /// stays at one line a minute. Called from the two sites that take a version's dirty
    /// buffer (`live_begin`, `finish_next`); free while nothing is latched.
    pub(super) fn release(&mut self, plan: &ViewPlan) {
        if self.decided.is_empty() {
            return;
        }
        for (t, r) in self.decided.iter_mut() {
            if plan_reads_table(plan, t) {
                r.shape = None;
            }
        }
    }

    /// The latch of one table, for the unit test that pins one decision per stream: `None` =
    /// nothing latched (no entry, or released and waiting for the next refused event).
    #[cfg(test)]
    pub(super) fn latched(&self, key: &TableRef) -> Option<(u64, u64)> {
        self.decided.get(key).and_then(|r| r.shape)
    }

    /// The time of `key`'s last refused-image WARN, `0` where none has been logged: one
    /// advance is one line (the test's way of counting the throttled WARN).
    #[cfg(test)]
    pub(super) fn warned_at(&self, key: &TableRef) -> u64 {
        self.decided
            .get(key)
            .map_or(0, |r| r.warned.load(std::sync::atomic::Ordering::Relaxed))
    }
}

/// The wait before the next reconnect, by why the last round ended (review A-02). It runs once
/// per reconnect, never per event. `streak` counts the consecutive rounds that ended on the same
/// undecodable position, so a stuck event follows the shared connect shape — 1 s doubling to 30 s
/// with jitter (`supervisor::Policy::CONNECT`) — and the reader is reading the next event again
/// within a second of a fixed build replacing this one. Every other reason keeps the pause it had
/// before A-02: a round that delivered something reconnects after 200 ms, one that died at the
/// door waits a connect cap. The reader drops nothing on any path: a reconnect re-reads from the
/// saved boundary.
pub(super) fn stream_pause(end: Option<StreamEnd>, delivered: bool, streak: u32) -> Duration {
    match end {
        Some(StreamEnd::Undecodable) => supervisor::backoff(
            streak.max(1),
            supervisor::Policy::CONNECT.base,
            supervisor::Policy::CONNECT.cap,
            supervisor::Policy::CONNECT.jitter,
        ),
        _ if delivered => Duration::from_millis(200),
        _ => supervisor::Policy::CONNECT.cap,
    }
}

impl Drop for StreamingGauge {
    fn drop(&mut self) {
        Metrics::set(&self.0.gauges.streaming, 0);
    }
}

/// Minimum time between WARN lines for the same table in [`Engine::note_statement_dml`]: a bulk
/// job in statement format is one event per statement, so one line per table per interval
/// carries the count of the rest (review C-03, condition 2).
pub(super) const STMT_DML_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// While the binlog stream keeps delivering (a backlog), a due flush waits at most this long.
pub(super) const CATCH_UP_BATCH: Duration = Duration::from_millis(100);

/// Binlog read ahead while a flush runs (see `Engine::flush_draining`): at most this many
/// events, and at most `Config::mem.drain_max_bytes`, are queued; beyond that the stream waits
/// (backpressure). The event bound is a constant; the byte bound is a value of `Config`, derived
/// at startup from the memory the process was given (the total and the rule in [`crate::mem`],
/// review R-01 / N-06), so the buffers of the engine cannot outgrow the container. A process
/// with no limit gets the constants the engine carried before: 32 MiB for this queue and 256 MiB
/// for each of the three holds below (`Config::mem.build_hold_bytes`, `.xa_hold_bytes`,
/// `.lag_hold_bytes`, documented where they act: `hold_for_builds`, the unrouted rows of a
/// prepared XA in `on_rows`, and the keys kept for targets that are behind, bounded per target
/// by the executor hook `exec::Dedup::lag_overflow` (the arm `Config::lag_over_budget` names).
pub(super) const DRAIN_MAX_EVENTS: usize = 100_000;

/// Queue slots kept once a drained queue is empty again (a larger queue is shrunk to this).
pub(super) const DRAIN_KEEP_SLOTS: usize = 1024;

impl SourceClock {
    /// The source's clock, right now: the local clock shifted by the measured offset (so a
    /// source whose clock differs from the host's by minutes is still measured against itself).
    pub(super) fn now(&self) -> u64 {
        (crate::metrics::unix_now() as i64 + self.offset).max(0) as u64
    }

    /// The newest change the view has applied, on the source's clock: its own stamp; else the
    /// oldest change this connection has read (see [`Self::gap_ts`]); else the last heartbeat —
    /// a view that has read nothing this connection ages from when the server last said its
    /// dump was empty, never from the epoch.
    pub(super) fn applied(&self, applied_ts: u64) -> u64 {
        if applied_ts != 0 {
            applied_ts
        } else if self.gap_ts != 0 {
            self.gap_ts
        } else {
            self.head_ts
        }
    }

    /// Seconds `applied_ts` is behind the source, saturating:
    ///
    /// * `0` while the stream is at its head (a heartbeat proved it after the last change a view
    ///   reads, see [`SourceClock::at_head`]), the reader is reading, and the view is settled:
    ///   it has applied every change read and has no work, build, error or wait of its own. An
    ///   idle source, however long idle, is 0 seconds behind, which is what the old "position
    ///   age" gauge could not say. Nothing in this branch is a clock reading, so nothing in it
    ///   can round up (#522);
    /// * otherwise the age of the newest applied change on the source's clock, so a backlog
    ///   after an outage, a reader held by a build's budget, a reconnecting stream and a view
    ///   whose refresh keeps failing all show a number that grows with the time the source has
    ///   been ahead. An unsettled view rounds that whole-second age up to at least 1: a pending
    ///   change stamped in the last applied change's second must not read as zero merely because
    ///   a heartbeat proved the source position (#561).
    pub(super) fn lag(&self, applied_ts: u64, settled: bool) -> u64 {
        let applied = self.applied(applied_ts);
        if settled && self.at_head && self.reading && applied >= self.fed_ts {
            return 0;
        }
        self.lag_at(applied_ts, self.now(), settled)
    }

    fn lag_at(&self, applied_ts: u64, now: u64, settled: bool) -> u64 {
        let applied = self.applied(applied_ts);
        if settled && self.at_head && self.reading && applied >= self.fed_ts {
            0
        } else {
            let lag = now.saturating_sub(applied);
            if settled {
                lag
            } else {
                lag.max(1)
            }
        }
    }
}

#[cfg(test)]
pub(super) mod clock_tests {

    use crate::engine::*;

    /// Ruling 1, "idle: 0": a stream at its head with a view that has applied everything reads
    /// 0 seconds behind the source — and stays 0 under a host/source clock skew, because the
    /// figure is source-clock minus source-clock (the offset never enters the zero branch).
    #[test]
    pub(crate) fn idle_is_zero_even_under_clock_skew() {
        let caught = SourceClock {
            fed_ts: 2000,
            gap_ts: 2000,
            head_ts: 0,
            at_head: true,
            reading: true,
            offset: 3600, // the source's clock runs an hour ahead of the host's
        };
        assert_eq!(caught.lag(2000, true), 0, "caught up, at head: 0");
        assert_eq!(
            caught.lag(0, true),
            0,
            "nothing applied yet, measured against the gap head: 0"
        );
    }

    /// Ruling 1, "backlog: the real age": a view that has applied only up to `applied_ts` while
    /// the source has advanced shows the age of its newest applied change on the source clock.
    #[test]
    pub(crate) fn backlog_is_the_real_age() {
        let now = crate::metrics::unix_now();
        let applied = now - 30;
        let c = SourceClock {
            fed_ts: now,
            gap_ts: applied,
            head_ts: 0,
            at_head: true,
            reading: true,
            offset: 0,
        };
        let lag = c.lag(applied, false);
        assert!(
            (29..=32).contains(&lag),
            "backlog lag {lag} is not ~30s of real age"
        );
    }

    /// Ruling 1, "restarted over a gap: about the gap's length": a view that has applied nothing
    /// since the process started (`applied_ts` 0) is measured against the oldest change this
    /// connection has read (`gap_ts`), so a backlog that opened while the engine was down reads
    /// as the gap's length rather than the age of the epoch.
    #[test]
    pub(crate) fn restarted_over_a_gap_reports_the_gap() {
        let now = crate::metrics::unix_now();
        let gap_start = now - 40;
        let c = SourceClock {
            fed_ts: now,
            gap_ts: gap_start,
            head_ts: 0,
            at_head: true,
            reading: true,
            offset: 0,
        };
        let lag = c.lag(0, false);
        assert!(
            (38..=44).contains(&lag),
            "gap lag {lag} is not ~40s (the length of the gap)"
        );
    }

    /// Ruling 1, "paused reader: grows": a view caught up on content reads 0 while the reader
    /// runs, but the same view shows a growing number the moment binlog reading is held — the
    /// source keeps writing changes nobody is reading.
    #[test]
    pub(crate) fn paused_reader_grows() {
        let now = crate::metrics::unix_now();
        let applied = now - 5;
        let caught = SourceClock {
            fed_ts: applied,
            gap_ts: applied,
            head_ts: 0,
            at_head: true,
            reading: true,
            offset: 0,
        };
        assert_eq!(caught.lag(applied, true), 0, "caught up while reading: 0");
        let held = SourceClock {
            reading: false,
            ..caught
        };
        let lag = held.lag(applied, true);
        assert!(
            (4..=8).contains(&lag),
            "held-reader lag {lag} is not ~5s and growing"
        );
    }

    /// Ruling 1's epoch guard: a connection proven behind (a heartbeat whose position was not
    /// the applied one) before it read a single routed change has no `gap_ts` to age against —
    /// it ages from the last heartbeat, not from 1970.
    #[test]
    pub(crate) fn proven_behind_before_the_first_read_ages_from_the_heartbeat() {
        let now = crate::metrics::unix_now();
        let c = SourceClock {
            fed_ts: 0,
            gap_ts: 0,
            head_ts: now - 7,
            at_head: false,
            reading: true,
            offset: 0,
        };
        let lag = c.lag(0, false);
        assert!(
            (5..=10).contains(&lag),
            "lag {lag} is not ~7s of age since the heartbeat (and never the age of the epoch)"
        );
        assert!(
            lag < 60,
            "lag {lag} reads the epoch, not the last heartbeat"
        );
    }

    /// #561: a pending change stamped in the last applied change's second must not read as
    /// caught up merely because the heartbeat proved the source position. The explicit clock
    /// keeps the whole-second boundary deterministic; a settled view keeps the idle zero.
    #[test]
    pub(crate) fn pending_same_second_is_not_zero() {
        let stamp = 2_000;
        let c = SourceClock {
            fed_ts: stamp,
            gap_ts: stamp,
            head_ts: stamp,
            at_head: true,
            reading: true,
            offset: 0,
        };
        assert_eq!(
            c.lag_at(stamp, stamp, false),
            1,
            "a pending change in the applied change's second rounds up, never down to zero"
        );
        assert_eq!(
            c.lag_at(stamp, stamp, true),
            0,
            "a settled view at the head keeps the idle-source zero"
        );
    }
}

impl Drained {
    /// An empty queue bounded by `max_bytes` (see `Config::mem`).
    pub(super) fn new(max_bytes: usize) -> Self {
        Self {
            queue: VecDeque::new(),
            bytes: 0,
            file: None,
            max_bytes,
        }
    }

    /// Queues `r`, read from binlog file `file`. Heartbeats are dropped: they carry nothing, and
    /// one taken from the queue would move the position to the reader's, past the events queued
    /// behind it (see `Engine::on_item`); the next one read while idle does that instead.
    pub(super) fn push(&mut self, r: Read, file: &str) -> usize {
        let b = match &r {
            Ok(Some(SourceItem::Mysql(Item::Rows { event, .. }))) => 64 + event.data().len(),
            Ok(Some(SourceItem::Mysql(Item::Heartbeat))) => return 0,
            // S2g, the same two rules on the PostgreSQL arm: a row is charged the bytes of the
            // pgoutput record it carries (the transport already bounded them against the #482
            // budget; this is the queue's own accounting of the same bytes), and a beat is dropped
            // for the same reason the binlog beat is — it carries nothing, and taking one from the
            // queue would move the position to the reader's, past the events behind it.
            Ok(Some(SourceItem::Postgres(PgItem::Row { data, .. }))) => 64 + data.len(),
            Ok(Some(SourceItem::Postgres(PgItem::Heartbeat { .. }))) => return 0,
            _ => 64,
        };
        if self.queue.is_empty() {
            self.file = Some(file.to_string());
        }
        self.bytes += b;
        self.queue.push_back((r, b));
        b
    }

    pub(super) fn pop(&mut self) -> Option<Read> {
        let (r, b) = self.queue.pop_front()?;
        self.bytes -= b;
        if self.queue.is_empty() {
            self.file = None;
            if self.queue.capacity() > DRAIN_KEEP_SLOTS {
                self.queue.shrink_to(DRAIN_KEEP_SLOTS);
            }
        }
        Some(r)
    }

    /// Below both bounds, and not ended by an error or the end of the stream.
    pub(super) fn open(&self) -> bool {
        self.queue.len() < DRAIN_MAX_EVENTS
            && self.bytes < self.max_bytes
            && !matches!(self.queue.back(), Some((Ok(None) | Err(_), _)))
    }

    pub(super) fn full(&self) -> bool {
        self.queue.len() >= DRAIN_MAX_EVENTS || self.bytes >= self.max_bytes
    }
}

/// The relations one pgoutput `Truncate` emptied, resolved to the names the plans are keyed by
/// ([`Engine::on_postgres_truncate`], PR S3e).
struct Truncated {
    /// `(schema, table)` of each relation the stream could name.
    relations: Vec<TableRef>,
    /// How many of the record's OIDs no `Relation` message ever described, so no name could be
    /// had for them: pgoutput describes a relation with its first row change and never inside a
    /// `Truncate` record, and [`Reader::relation`] refuses such an OID.
    unnamed: usize,
}

/// The session settings this run puts on its replication connection before it asks for the dump
/// (#567): empty unless the operator asked for a value with
/// [`Config::net_write_timeout`](crate::config::Config::net_write_timeout), which is the case where
/// the connect is exactly what it always was. One place builds them because two readers of the same
/// run — the binlog loop and the read that locates an adopted cursor — must not differ in what the
/// server holds their dump open for.
pub(super) fn binlog_session(cfg: &crate::config::Config) -> Vec<binlog::SessionVar> {
    let Some(d) = cfg.net_write_timeout else {
        return Vec::new();
    };
    // The name is this crate's own constant and the value is whole seconds from a Duration, so the
    // only way the check can fail is a future edit to the name: the test that pins the name is
    // `binlog::tests::the_engines_own_setting_name_is_a_setting`. Seconds are rounded **up**: the
    // server's unit is the second, and the direction that can hurt is the short one.
    let secs = d.as_millis().saturating_add(999) / 1_000;
    vec![binlog::SessionVar::new(
        "net_write_timeout",
        i64::try_from(secs.max(1)).unwrap_or(i64::MAX),
    )
    .expect("net_write_timeout is a session variable name the reader accepts")]
}

impl Engine {
    // ---------------------------------------------------------------- streaming

    /// Test hook `LAZYVIEW_TEST_UNDECODABLE_ROWS=<n>` (review A-02): the first `n` rows events the
    /// reader delivers are handled as undecodable. A server gives no reason to fail to decode an
    /// event it has just written, so this is how the stuck reader is tested on real servers; the
    /// handling itself is the real one (`StreamEnd::Undecodable`), so the classification, the
    /// counters, the backoff ladder and the pinned position all run for real. Cost when unset,
    /// which is every production run: one `u32` load and a predictable branch per rows event; no
    /// allocation, no syscall. It keeps no state of its own — the count it compares against is
    /// the `events_undecodable` counter itself. Only the rows of tables a view reads count: the
    /// engine's own writes (state, definitions, the fence, the materialized views) come back on
    /// the same stream and would otherwise spend the budget at arbitrary points.
    pub(super) fn test_undecodable(&self, item: &SourceItem) -> bool {
        let n = self.cfg.test_undecodable_rows;
        if n == 0 {
            return false;
        }
        match item {
            SourceItem::Mysql(Item::Rows { table_id, .. }) => {
                let read = self
                    .table_ids
                    .get(table_id)
                    .is_some_and(|(_, _, route, src, _)| route.is_some() || src.is_some());
                read && Metrics::get(&self.metrics.events_undecodable) < u64::from(n)
            }
            // S2g: the hook counts rows the reader *decodes*, and the PostgreSQL arm has no
            // decoder to fail until PR S2h's `from_pg_text` — the items it refuses never reach a
            // decode. Naming the arm keeps this match the list of every item the classification
            // knows about, which is what makes "the hook cannot reach the PostgreSQL family" a
            // statement the compiler checked rather than one in a comment.
            SourceItem::Postgres(_) => false,
            _ => false,
        }
    }

    pub(super) async fn stream(
        &mut self,
        start: Position,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let mut build_rx = self.build_rx.take().expect("stream runs once");
        let mut pos = start;
        // Not a byte from the server for this long, not even a heartbeat: the connection is dead
        // (half-open). Bytes, not items (#669): one event can take longer than this to arrive.
        let silence = super::stream_silence(self.cfg.heartbeat);
        let mut live = Liveness::new();
        // The place the reader is stuck on, and how many rounds in a row it has stopped there
        // (A-02): the position is what makes "log it once" and "grow the backoff" the same state.
        // It is the round's resume boundary, never the reader's read position — see the round-end
        // report, where both are named and only the boundary is the key.
        let mut stuck_at: Option<Position> = None;
        let mut stuck_streak: u32 = 0;
        // #684: a binlog connection that reached another server than this run's (`stream_server`)
        // ends the run with this error, after the shutdown path below.
        let mut switched: Option<anyhow::Error> = None;
        // A gate of the PostgreSQL stream refused a reconnect's boundary: the run ends with that
        // error too, but through the whole shutdown path below. Unlike `switched`, the server the
        // endpoint reaches now is the same cluster, so the final flush and the final save are this
        // run's own: the row then holds where the views are, and the next start asks the gate the
        // question this run was refused on instead of one about an older save.
        let mut refused: Option<anyhow::Error> = None;
        // Since when there is no stream, for the targets that are behind (`lag::source_was_away`).
        let mut away: Option<Instant> = None;
        'reconnect: loop {
            // The core's boundary is where reading starts: on the first connect the resume
            // position, on a reconnect the last boundary. Buffered ids then pin real positions,
            // never the empty one that `pending_floor` ignores.
            self.dedup.core.rewound(pos.clone());
            self.metrics.beat();
            // The dump is anchored on the consumed GTID set whenever the reader has one: the
            // server starts after the set lazyview proved it applied-read, which survives a
            // rotation, a lost file and (with the start of `run`) a promoted node. Without a
            // set (GTIDs off, pre-GTID cursor) this is the file/pos dump, exactly as before.
            // Two conditions hold the anchor back to file/pos, because a wrong set is the one
            // outcome the resume bar forbids: an unattributable XA COMMIT (`XaEnd`'s gap), and
            // a MySQL-family set that does not yet contain everything this server has PURGED —
            // such a dump the server refuses outright ("the source purged required binary
            // logs"); the file/pos request fails instead with the error the `on_missing_binlog`
            // policy was written to speak. (Cost note: one status read per connect attempt,
            // on the connect path; the event path gains nothing.) A third condition holds the
            // anchor back: a seeding read whose high-water mark the stream has not consumed
            // through yet — that set claims transactions after `pos` it has not applied, and a
            // dump anchored on it would skip exactly those.
            // Which of them held the run back, when a set existed to offer: `set_bytes=0` alone
            // cannot tell an operator (or a test log) whether the server would refuse this state,
            // whether the set is not proven yet, or whether there is no set at all. The branch was
            // taken anyway, so naming it costs a `&'static str`.
            let mut held_back: Option<&'static str> = None;
            let mut held_back_pair: Option<String> = None;
            // The schema bound is checked before rendering or cloning; the refusal handler reuses
            // the text rendered here for this session.
            let mut gtid = if self.gtid_seed_hiw.is_some() {
                held_back = Some("the seeding read's high-water mark is not consumed through yet");
                None
            } else {
                match self.executed_gtid_text_for_stream() {
                    Ok(text) => text,
                    Err(why) => {
                        held_back = Some(why);
                        None
                    }
                }
            };
            if gtid.is_none() && held_back.is_none() {
                held_back = if self.gtid_seed_unproven {
                    Some("the seed's over-claim can never be proven for this run")
                } else {
                    Some("no consumed set: GTIDs off, nothing consumed, or no set in the cursor")
                };
            }
            if gtid.is_some() && !self.xa_gap_no_gtid_dump && self.flavor.is_mysql_family() {
                let read = self.stream_role().gtid_state().await;
                let read_ok = read.is_ok();
                let purged_ok = match read {
                    Ok(st) => {
                        let purged =
                            source::parse_set(self.flavor, st.purged.as_deref().unwrap_or(""));
                        mysql::gtid_subset(&purged, &self.executed)
                    }
                    Err(e) if self.stream_is_postgres() => return Err(e),
                    // Cannot ask, cannot anchor: a set checked against nothing is no check.
                    Err(_) => false,
                };
                if !purged_ok {
                    let why = if read_ok {
                        "the server has purged a transaction the set does not name"
                    } else {
                        "the server's purged set could not be read"
                    };
                    // Known, not guessed: the same end as a refused dump, reached without asking.
                    if read_ok && !self.foreign_start {
                        let set = gtid.as_deref().unwrap_or_default();
                        if let Err(e) = self.leave_set_for_position(why, set).await {
                            debug!("the consumed set could not be read again yet: {e:#}");
                        }
                    }
                    held_back = Some(why);
                    gtid = None;
                }
            } else if gtid.is_some() && self.xa_gap_no_gtid_dump {
                held_back = Some("an XA commit arrived without its prepared transaction");
                gtid = None;
            }
            // A fourth condition, one flavor's own ([`crate::source::maria::dump_state_covers`]):
            // that server can only *locate* a dump on a state that names every `domain-server` pair
            // it has written, so a set that never saw such a pair — a writer with its own
            // `gtid_domain_id`, a restored or multi-source history — cannot anchor a dump at all,
            // whatever its intervals look like. Asking anyway is not a
            // slower path but a dead connect (`Could not find GTID state requested by slave in any
            // binlog files`), which the run reports as a lost position; the file/pos dump asks for
            // nothing the server has to recognize, so that is the resume that stands. Which flavor
            // has that rule, and what it says about this state, is the flavor's answer
            // ([`Flavor::dump_anchor_needs_state`], [`Flavor::dump_anchor_gap`], S4f): the engine
            // asks the two questions and holds no product test of its own. (Cost note:
            // the same one status read per connect attempt as the purged check above, on the
            // connect path only, and only for the flavor whose answer needs it.)
            // Not for an adopted cursor (`foreign_start`, #568): its file and position name a place
            // in another server's binlog, so here the file/pos dump is no resume at all (a file
            // this server lacks, or an offset that is no event boundary in its own: `ERROR 1236`).
            // The set is the only anchor such a cursor has; a refusal of it is the clean stop of
            // `on_missing_binlog`, naming the pair.
            if gtid.is_some() && !self.foreign_start && self.flavor.dump_anchor_needs_state() {
                let unnamed = match self.stream_role().gtid_state().await {
                    Ok(st) => self.flavor.dump_anchor_gap(
                        st.binlog_state.as_deref().unwrap_or(""),
                        gtid.as_deref().unwrap_or(""),
                    ),
                    Err(e) if self.stream_is_postgres() => return Err(e),
                    // Cannot ask, cannot anchor: a state checked against nothing is no check.
                    Err(_) => Some("<gtid_binlog_state unreadable>".to_string()),
                };
                if let Some(pair) = unnamed {
                    held_back = Some("the server's state carries a domain this set never saw");
                    held_back_pair = Some(pair);
                    gtid = None;
                }
            }
            self.stream_by_gtid = gtid.is_some();
            // Which of the two anchors this round got, and when the run had a set to offer and did
            // not use it, which rule said so: the four conditions above can each hold a run back to
            // file/pos for the whole run, and the difference shows up to the operator only as a
            // resume that takes longer or rebuilds more than it should. It costs one line per
            // connect (and is what a resume-by-GTID test can assert on).
            info!(
                position = %pos,
                set_bytes = gtid.as_deref().map_or(0, str::len),
                held_back = held_back,
                held_back_pair = held_back_pair.as_deref(),
                "binlog dump anchored on the {}",
                if gtid.is_some() { "consumed GTID set" } else { "file and position" }
            );
            // A connect is a repeat (the reader resumes from `boundary`, and delete-before-
            // insert tolerates re-applied events): the one helper with Policy::CONNECT, and no
            // nested retry inside `Reader::connect` — which is also where this run's reader is
            // chosen, once, from the source's family (`Config::source_family`).
            //
            // The session settings of the replication connection (#567): what the server has to
            // keep a blocked dump write open for belongs to the caller, and the connect is where
            // the server still reads it. Nothing when the operator set no value, so the connect
            // stays byte for byte what it was. Cost: one statement per connect, at most.
            let session = binlog_session(&self.cfg);
            let connected = supervisor::retrying(
                &self.metrics,
                "connecting the binlog stream",
                supervisor::Policy::CONNECT,
                || async {
                    tokio::time::timeout(
                        BINLOG_CONNECT_TIMEOUT,
                        self.open_reader(&pos, gtid.as_deref(), &session),
                    )
                    .await
                    .unwrap_or_else(|_| Err(anyhow!("timed out after {BINLOG_CONNECT_TIMEOUT:?}")))
                },
            )
            .await;
            self.metrics.beat();
            let mut reader = match connected {
                Ok(r) => {
                    // The start could not read the identity (a fresh start, nothing to check
                    // against): this connection's answer is the run's from here on.
                    if self.stream_server.is_empty() {
                        if let Some(id) = r.server_identity() {
                            self.stream_server = id.to_string();
                        }
                    }
                    // Every position this stream confirms is saved with its session's identity.
                    if let Reader::Postgres(p) = &r {
                        self.pg_identity = Some(p.identity().carried());
                        self.pg_acked = 0;
                        // A save the old session never read back may not be on the node this one
                        // reaches: its ack is given up, the next save brings the next one.
                        self.pg_ack_hold.clear();
                        self.pg_ack_recheck = None;
                    }
                    r
                }
                Err(e) => {
                    // A gate of the PostgreSQL stream refused the position: asking again asks the
                    // same question, so the run stops with the gate's line. The boundary it was
                    // refused on can be past the last periodic save (up to one persist interval),
                    // so the run leaves through the shutdown path: its forced save writes the
                    // applied floor, and a restart is refused on that position, not admitted on
                    // an older one that lies before a promoted node's branch point.
                    if crate::pgsrc::stream::resume_stop(&e).is_some() {
                        refused = Some(e);
                        break 'reconnect;
                    }
                    // #684: the endpoint reaches another server now (a VIP or DNS failover under a
                    // running stream). Every position this run holds names a place in the binlog
                    // of the server it started on, and none of them means anything on this one, so
                    // the run ends here, before this server was asked for anything: the boundary,
                    // the pins and the saved pair stay one server's. The next start attributes the
                    // saved cursor to the new server by the adoption rules (#576): it moves into
                    // that server's coordinates by the GTID set, or refuses when the set cannot
                    // prove the new server holds what the views consumed. The connect path only:
                    // the check is the one identity read `Reader::connect` makes.
                    if source::server_changed(&e).is_some() {
                        switched = Some(e);
                        break 'reconnect;
                    }
                    if Self::binlog_unusable(&e) {
                        self.on_missing_binlog(&e, gtid.as_deref().unwrap_or_default())
                            .await?;
                        pos = self.boundary.to_position();
                        // A refused connect is a new session, not a tight retry loop: use the same
                        // connect-cap wait as the other failed connects before the next attempt.
                        tokio::select! {
                            _ = tokio::time::sleep(supervisor::Policy::CONNECT.cap) => {}
                            _ = shutdown.changed() => if *shutdown.borrow() { break 'reconnect; },
                        }
                        continue 'reconnect;
                    }
                    if binlog::is_duplicate_server_id(&e) && self.reroll_server_id() {
                        continue 'reconnect;
                    }
                    warn!("binlog connect failed: {e:#}; retrying with the shared policy");
                    // Still unreachable after a whole policy run: wait one cap, shutdown-aware.
                    tokio::select! {
                        _ = tokio::time::sleep(supervisor::Policy::CONNECT.cap) => {}
                        _ = shutdown.changed() => if *shutdown.borrow() { break 'reconnect; },
                    }
                    continue 'reconnect;
                }
            };
            // The failover verdict of the node this stream reached: one line per stream start,
            // never a stop or a retry. A promoted node that still names its old standby holds the
            // stream, and this line is where an operator reads that and its fix.
            if let Reader::Postgres(p) = &reader {
                let verdict = tokio::time::timeout(
                    BINLOG_CONNECT_TIMEOUT,
                    p.failover_readiness(&self.cfg.publication),
                )
                .await
                .unwrap_or_else(|_| Err(anyhow!("timed out after {BINLOG_CONNECT_TIMEOUT:?}")));
                crate::pgsrc::ha::log_at_connect(&verdict, p.slot_name());
            }
            // The gauge is published BEFORE the line, as its twin at the round end is (#437): this
            // line is what a scenario or an operator waits for to learn the dump is open, and the
            // `SELECT UNIX_TIMESTAMP()` below is a whole round trip to the source — long enough on
            // a loaded runner for `/metrics` to answer `streaming = 0` to someone who has just
            // read the line saying it is streaming. Nothing between here and there changes the
            // fact: the dump is open from the moment `get_binlog_stream` answered.
            //
            // `starting` goes to 0 here too, and FIRST (#455): it means "the binlog stream has not
            // been connected yet", so it is false from the same instant. Lowered after that round
            // trip, it left `/metrics` saying `streaming 1` and `starting 1` at once for a whole
            // source round trip, and `/readyz` refusing an engine that was streaming. Lowered
            // first, a reading that sees `streaming = 1` sees `starting = 0` with it
            // ([`Metrics::set_and_report`] publishes, the health tracker reads `streaming` first).
            Metrics::set(&self.metrics.gauges.starting, 0);
            let _streamed = StreamingGauge(self.metrics.clone());
            Metrics::set_and_report(
                &self.metrics.gauges.streaming,
                1,
                || info!(position = %pos, "streaming binlog"),
            );
            // Freshness (review O-01, ruling 1): a connection knows nothing of the source's
            // clock until it asks, and has read nothing; the timestamps are per connection, so a
            // reconnect that re-reads from the boundary starts afresh instead of keeping a head
            // this connection never saw. It starts believed at the head (the first heartbeat
            // proves it either way within a heartbeat period) and ages from the connect
            // instant, never from the epoch.
            let head_ts = self.clock.now();
            self.clock = SourceClock {
                offset: self.clock.offset,
                reading: true,
                at_head: true,
                head_ts,
                ..Default::default()
            };
            if let Some(since) = away.take() {
                source_was_away(&mut self.slots, since.elapsed(), Instant::now());
            }
            self.refresh_source_clock().await;
            live.proved();
            let mut delivered = false;
            // Why this round ends, once it breaks (A-02); `None` is a round that ended because the
            // process is shutting down or the source told the reader to start over.
            let mut end = None;
            // What the reader said when it ended the round on an undecodable event: the decoder's
            // own words, which tell the operator what to do about it (an unreadable compressed
            // event names the server switch to turn off). Carried to the one line below, which is
            // where a stream error is reported — logging it here too would print it every round.
            let mut end_detail: Option<String> = None;
            // Read while the last flush ran: processed first, in order (see `flush_draining`).
            let mut drained = Drained::new(self.cfg.mem.drain_max_bytes);
            loop {
                Metrics::set(
                    &self.metrics.gauges.heartbeat_unix,
                    crate::metrics::unix_now(),
                );
                let deadline = self.flush_deadline();
                // A lag entry's `retry_at` also wakes the loop: the claim and the folding of
                // a finished detached retry run at their scheduled time, not at the slot's
                // next due flush (#214 — an entry armed by a just-failed swap would else
                // wait a whole interval and its target's catch-up could miss a verify).
                // A definitions change can arrive *during* this round, after `deadline` was
                // computed above; the sleep branch below is then disabled for the whole round and
                // the re-read would wait for a binlog event that may never come. Ask the trigger
                // itself, which is what the deadline was built from.
                let defs_due = self.defs_dirty.then(Instant::now);
                // A reconcile turn out on a target is looked at on its own poll step (the turn runs
                // off this loop; only its report is folded here).
                let wake = [
                    deadline,
                    self.lag_any().then(|| self.lag_wake()),
                    defs_due,
                    self.idx_wake(),
                ]
                .into_iter()
                .flatten()
                .min();
                let mut idle = false;
                // Freshness (#522): what the queue still holds is the socket's read-ahead, decided
                // where it is handed over, in order (`on_item`): a routed change takes the stream
                // off the head there, and nothing else does (see `SourceClock::at_head`).
                let mut read = drained.pop();
                if read.is_some() && *shutdown.borrow() {
                    break 'reconnect;
                }
                if read.is_none() {
                    let sleep_fut = tokio::time::sleep_until(
                        wake.unwrap_or_else(|| Instant::now() + Duration::from_secs(3600))
                            .into(),
                    );
                    let silent_at = live.deadline(silence);
                    tokio::select! {
                        biased;
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                break 'reconnect;
                            }
                        }
                        Some(report) = build_rx.recv() => self.on_report(report),
                        item = live.read(reader.next()) => {
                            live.proved();
                            read = Some(item);
                        }
                        // A target's own retry ended: folded by the `lag_service` of this round,
                        // so a target that answered is back in the flush at once and not at the
                        // next poll of `lag_wake` (#785). After the reader on purpose: while the
                        // stream delivers this arm is not even polled, and each of those rounds
                        // drains the channel through `lag_service` anyway.
                        Some(m) = self.lag_rx.recv() => self.lag_held.push_back(m),
                        // Polled last: fires only while the stream has nothing to deliver.
                        _ = sleep_fut, if wake.is_some() && !self.in_txn => idle = true,
                        _ = tokio::time::sleep_until(silent_at.into()) => {
                            if live.receiving() {
                                // #669: no whole item for a bound, but the socket received bytes:
                                // one event larger than the link carries in that time is still
                                // arriving (the server sends no heartbeat in the middle of an
                                // event). Re-armed from now; once per bound, never per event.
                                info!(
                                    "no complete binlog event for {silence:?}, but the binlog \
                                     socket is still receiving: one large event is arriving \
                                     over a slow link; reading on"
                                );
                            } else {
                                // The gauge goes to 0 BEFORE the line (#437): this line is the
                                // witness the chaos scenario waits on, and `/metrics` must already
                                // agree with it when the line can be read — see
                                // [`Metrics::set_and_report`].
                                Metrics::set_and_report(&self.metrics.gauges.streaming, 0, || {
                                    warn!("no binlog event or heartbeat for {silence:?}; reconnecting")
                                });
                                end = Some(StreamEnd::Silence);
                                break;
                            }
                        }
                    }
                }
                match read {
                    None => {}
                    Some(Ok(Some(item))) => {
                        if !delivered {
                            delivered = true;
                        }
                        Metrics::add(&self.metrics.events, 1);
                        if self.test_undecodable(&item) {
                            // Test hook: the same handling as a real mapping failure, so the
                            // stuck reader of A-02 is testable on a server.
                            end = Some(StreamEnd::Undecodable);
                            break;
                        }
                        if let Err(e) = self.on_item(&mut reader, item).await {
                            if source::is_undecodable(&e) {
                                // A-02, the owner's ruling: an event the decoder cannot map is a
                                // bug and the process exits rather than skip it, so this line is
                                // the whole record the operator needs — kind, table, position and
                                // typed metadata, plus lazyview's own refusal reason and remediation
                                // when it has one — and the restart loop is what the alert of the
                                // observability plan reads.
                                Metrics::add(&self.metrics.events_undecodable, 1);
                                error!("binlog reader: {e:#}");
                            } else {
                                error!("processing binlog event: {e:#}");
                            }
                            return Err(e);
                        }
                        if self.xa_orphan_reconnect {
                            // The orphan XA COMMIT answered: re-read from the saved position,
                            // where the transaction's PREPARE is (a connect is a repeat the
                            // delete-before-insert application tolerates).
                            self.xa_orphan_reconnect = false;
                            end = Some(StreamEnd::Transient);
                            break;
                        }
                    }
                    Some(Ok(None)) => {
                        Metrics::set_and_report(&self.metrics.gauges.streaming, 0, || {
                            warn!("binlog stream closed by server; reconnecting")
                        });
                        end = Some(StreamEnd::Closed);
                        break;
                    }
                    Some(Err(e)) => {
                        if Self::binlog_unusable(&e) {
                            self.on_missing_binlog(&e, gtid.as_deref().unwrap_or_default())
                                .await?;
                        } else if binlog::is_duplicate_server_id(&e) {
                            self.reroll_server_id();
                        } else if source::is_undecodable(&e) {
                            // A-02: not a network fault, so not the network's schedule. The
                            // reader stays on this event; the round-end report names the position
                            // once and the pause backs off like a failed connect. The liveness
                            // beat below stays: the process *is* alive, the counter is what shows
                            // the view is not advancing. The message itself goes to that report:
                            // a `warn!` here would repeat it every round of the backoff.
                            end = Some(StreamEnd::Undecodable);
                            end_detail = Some(format!("{e:#}"));
                        } else {
                            Metrics::set_and_report(&self.metrics.gauges.streaming, 0, || {
                                warn!("binlog stream error: {e:#}; reconnecting")
                            });
                            end = Some(StreamEnd::Transient);
                        }
                        break;
                    }
                }
                // A report that arrived while this round was working the queue is applied by THIS
                // round's flush. The channel is otherwise read only in the idle select above and in
                // `hold_for_builds`, so a round that keeps finding work to do — which is exactly
                // what a black-holed target produces, with every flush spending its connect timeout
                // — never asks, and a build that finished in the meantime is not applied: the slot
                // keeps its `next`, `live_begin` defers every later rebuild to it, and the targets
                // that answer every write freeze at the rows of the last swap (#214).
                while let Ok(report) = build_rx.try_recv() {
                    self.on_report(report);
                }
                // A due flush runs once the stream is drained. While a backlog keeps delivering
                // (catch-up), it runs only every CATCH_UP_BATCH past its deadline (or at
                // LAZYVIEW_BATCH_MAX_KEYS), so a backlog is applied in batches rather than one
                // flush per transaction.
                let flush = if idle {
                    self.flush_due()
                } else {
                    // `defs_dirty` is asked directly, not through the window. `flush_deadline`
                    // re-arms the definitions trigger at `now` on every call, so the windowed
                    // question below — "is the deadline at least CATCH_UP_BATCH in the past?" — is
                    // false for a trigger pinned to the present, and a stream that keeps delivering
                    // (heartbeats, another view's rows) postpones the re-read of `_lazyview` for as
                    // long as it keeps delivering: a declaration appended to a live view went
                    // unnoticed forever (H5, E4, E6, E1). The other triggers keep the window, so a
                    // backlog is still applied in batches.
                    self.defs_dirty || self.flush_due_within(CATCH_UP_BATCH)
                };
                if !self.in_txn && flush {
                    self.flush_draining(&mut reader, &mut drained, &mut live)
                        .await?;
                    // Once per flush: the PostgreSQL flush's request to re-open the stream at the
                    // saved cursor (`ack_saved`). A MySQL stream never sets it.
                    if std::mem::take(&mut self.pg_reopen) {
                        end = Some(StreamEnd::Transient);
                        break;
                    }
                    // Once per flush, never per event: the builds a view will be served from, over
                    // their budget, hold the reader until one is applied — a lagging target's
                    // whole-view catch-up is dropped past its own budget instead, so one starved
                    // target never pauses the reader the other views read through (lv-super
                    // ruling 2026-11-27). This is the ONLY hold left in the engine, and it is
                    // main's: the per-target lag bound never holds the reader for anything, not even
                    // for the last maintained target of a view (lv-super ruling 2026-11-29, issue
                    // #335) — the bound sheds that target's keys into a streamed catch-up instead
                    // (`exec::Dedup::lag_overflow`, guard S4).
                    let (dropped, held) = self.build_budget_action();
                    if !dropped.is_empty() {
                        self.drop_catch_up_builds(&dropped).await;
                    }
                    if held.is_some()
                        && !self
                            .hold_for_builds(
                                &mut reader,
                                &mut drained,
                                &mut live,
                                &mut build_rx,
                                shutdown,
                            )
                            .await?
                    {
                        break 'reconnect;
                    }
                }
                if !self.in_txn {
                    if self.lag_any() {
                        // Claims and folds at their scheduled time (see `lag_wake`), even
                        // when no slot is due; when one is, the flush already did this.
                        Box::pin(self.lag_service()).await;
                    }
                    if self.idx_busy() {
                        // The reconcile turns' reports and the jobs that waited for a target's
                        // turn: folded and sent on the poll step, never waited for.
                        self.idx_tick().await;
                    }
                    self.housekeeping().await?;
                }
            }
            // The round is over, so this instance has no stream: the gauge goes to 0 here, ahead of
            // the report below that names the reason — the same rule `Metrics::set_and_report`
            // carries (#437): a record of a dead stream must never run while `/metrics` still
            // answers `streaming`. The three arms that logged their own verdict published this
            // first; this is the fallback for the ends whose line is the report below (an
            // undecodable event) and for the ends that need no line at all (a shutdown).
            // Idempotent, and off the event path: once per round, never per event.
            Metrics::set(&self.metrics.gauges.streaming, 0);
            // The slot's two gauges go to 0 with it, for the same reason and by the same rule (#437):
            // a record of a stream that is over must not be published as if it were still streaming.
            // A lag left standing here would be read as a slot that is still falling behind, when the
            // session that measured it is closed and the next round measures its own numbers from
            // zero — its first flush publishes both again (`crate::engine::flush`). Zero is also the
            // honest value for a MySQL instance, which has no slot to be behind.
            Metrics::set(&self.metrics.gauges.pg_flush_lsn, 0);
            Metrics::set(&self.metrics.gauges.pg_slot_lag_bytes, 0);
            // Why the round ended (A-02): one counter per reason, so `/metrics` separates a
            // source that keeps cutting the stream from a reader stuck on one event; the stuck
            // position named once rather than once per retry; and the backoff for a reader that
            // would otherwise spin on one undecodable event. Counted per round, never per event.
            // Where the next round reads from, taken here — once per round, never per event — so
            // that the report below keys the stuck place on the one position this round and the
            // next agree on (it goes to `pos` a few lines down, see there why that is the key).
            let resume = self.boundary.to_position();
            let streak = match end {
                Some(StreamEnd::Undecodable) => {
                    Metrics::add(&self.metrics.events_undecodable, 1);
                    Metrics::add(&self.metrics.stream_reconnect_undecodable, 1);
                    // The round's resume boundary, not `reader.position()`: that one is "after the
                    // last event read", and a flush that ran while this round worked the queue read
                    // ahead past the refused event into `drained` (see `flush_draining`) — the
                    // position-persist flush does exactly this whenever the reconnect before it was
                    // slow enough to land inside a round. Naming it made one stuck place two
                    // positions: the round with such a flush printed the line again and restarted
                    // the ladder, so a reader stuck on one event was visible only when the machine
                    // was slow (#449's shard-B red). The boundary cannot drift while the reader is
                    // stuck: the refused transaction never commits, so every round that comes back
                    // to it ends at the same boundary. And a real undecodable event never needs the
                    // guard at all — its `Err` closes the read-ahead (`Drained::open`), so the
                    // reader stops at the bad event and the two positions cannot part; only the
                    // test hook, which refuses an item as it is *popped*, can leave the queue full
                    // past it.
                    if stuck_at.as_ref() == Some(&resume) {
                        stuck_streak = stuck_streak.saturating_add(1);
                    } else {
                        // Named once per position: another round at the same place says nothing
                        // new, and the counter is what grows. Typed event metadata and, when
                        // lazyview authored the refusal, its reason and remediation ride along:
                        // the position alone does not tell an operator what to do, and what the
                        // refused event says (a server switch to turn off, a build to replace) is
                        // said once here instead of once per round of the backoff. `read_to` keeps
                        // the reader's own position for the operator: how far it got before
                        // refusing, which on a stuck queue is ahead of where it will resume.
                        let total = Metrics::get(&self.metrics.stream_reconnect_undecodable);
                        let detail = end_detail
                            .as_deref()
                            .unwrap_or("the reader refused the event it read");
                        error!(
                            position = %resume,
                            read_to = %reader.position(),
                            "binlog event cannot be decoded; the reader stays here and backs off \
                             like a failed connect ({total} reconnects at this position so far): \
                             {detail}"
                        );
                        stuck_at = Some(resume.clone());
                        stuck_streak = 1;
                    }
                    stuck_streak
                }
                Some(StreamEnd::Transient) => {
                    Metrics::add(&self.metrics.stream_reconnect_transient, 1);
                    0
                }
                Some(StreamEnd::Closed) => {
                    Metrics::add(&self.metrics.stream_reconnect_closed, 1);
                    0
                }
                Some(StreamEnd::Silence) => {
                    Metrics::add(&self.metrics.stream_reconnect_silence, 1);
                    0
                }
                None => 0,
            };
            if streak == 0 {
                // Any other round, or another event, starts the ladder again.
                stuck_at = None;
                stuck_streak = 0;
            }
            // Nothing is being read until the next connection is up: a view keeps its last
            // applied timestamp, so its lag grows from here (review O-01) rather than sticking at
            // the last published value.
            self.clock.reading = false;
            self.clock.at_head = false;
            away = Some(Instant::now());
            let _ = reader.close().await;
            // Changes of a partially read transaction are kept: re-applying them is harmless.
            // Its TABLE_MAPs and XA rows are read again from the boundary.
            self.in_txn = false;
            self.table_ids.clear();
            self.xa_current = None;
            self.txn_foreign = false;
            self.txn_view_seen = false;
            // Its GTID is read again with it, and no commit of this round proved it: kept, it
            // would join the consumed set at the next boundary of any kind, and that need not be
            // the transaction's own commit. #925: MariaDB's GTID dump sends an INCIDENT from
            // earlier in the file, which has no GTID of its own, before it comes back to the
            // transaction; the INCIDENT's boundary merged the stuck transaction's number, and the
            // next dump, anchored on that set, started past a transaction that was never read.
            self.pending_gtid = None;
            self.in_xa_txn = false;
            // The same value the report above keyed on: the next round reads from here, so a
            // reader stuck on one event names one position, round after round.
            pos = resume;
            // A stream that fails right after connecting backs off like a failed connect; a
            // reader stuck on one event follows the same ladder (A-02, see `stream_pause`).
            let pause = stream_pause(end, delivered, streak);
            self.metrics.beat();
            tokio::select! {
                _ = tokio::time::sleep(pause) => {}
                _ = shutdown.changed() => if *shutdown.borrow() { break 'reconnect; },
            }
        }
        // A run that ended on a server change (#684) writes nothing more, neither the final flush
        // nor the final save below: the endpoint now resolves to another server, and with lazyview's
        // tables on the source (the simple setup) the save would put this server's position and set
        // into the other server's row, next to view tables that hold that server's rows. Nothing is
        // lost: what the flush would apply is pinned by the floor, the row keeps the last save, and
        // the next start re-reads from there.
        if !self.in_txn && switched.is_none() {
            if let Err(e) = on_heap(|| self.flush()).await {
                debug!("final flush at shutdown: {e:#}");
            }
        }
        // The row's last word, and it has to be the WHOLE cursor. Every save the loop takes is
        // priced: rewriting a `binlog_cursor` whose set has grown to tens of kilobytes may wait for
        // a cheaper moment, because it is a statement the data path waits on and every view pays
        // for it. At this point there is no data path left to protect — the reader is closed, the
        // reconnect loop is over, the final flush has landed — while the next process to start under
        // this instance id builds its resume out of exactly this row. A set the run knew and did not
        // write here is a restart that anchors on file/pos over transactions this run consumed, and
        // the rule that forbids publishing a position ahead of its set (`pair_publishes_the_rows_set`,
        // #347) leaves no cheaper answer: the set goes, or the whole cursor waits.
        // CI's mysql97 leg is the case this is for: `bytes=75114 cost_ms=84868 budget_ms=60000
        // bound_ms=6000` priced one rewrite out of a 220 ms run (the sample the price extrapolated
        // from was a 21-byte cursor written in 23 ms), the bound that is supposed to end a hold could
        // not fire inside the run, and the row was left without its `[g=…]` —
        // `lifecycle_setup_refuses_and_migrates_a_narrow_cursor_column` red. The startup save is
        // already forced for the same reason (`persist_position(true)` in the start path); this is
        // its other end. `persist_position` keeps its own leadership gate, so a fenced instance
        // still writes nothing, and it saves at `save_floor_of`, so nothing ahead of pending work
        // is published.
        if switched.is_none() {
            if let Err(e) = self.persist_position(true).await {
                warn!("the cursor save at shutdown failed: {e:#}");
            }
        }
        if let Some(sup) = &self.sup {
            // A write the last flushes lost and parked is fenced before the lock goes (#785): the next
            // instance writes the same rows, and ours must not land after them.
            sup.fence_parked_writes().await;
            sup.disconnect().await;
        }
        for s in &self.slots {
            if let Some(n) = &s.next {
                n.task.abort();
            }
        }
        // The loop is over: stop beating and close the lock session, so the named lock goes here
        // and now rather than making whoever starts the next instance wait for our lease. A lease
        // row is given back by the task as it ends, so the process waits for it (bounded).
        self.lock_task.stop_and_wait().await;
        info!("stopped");
        match switched.or(refused) {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// ER 1236 from the dump thread (except a duplicate server id): the position cannot be
    /// read on this server (purged, past the end of a file, inside an event after a failover
    /// or RESET MASTER). Handled like a purged binlog (LAZYVIEW_ON_MISSING_BINLOG).
    pub(super) fn binlog_unusable(e: &anyhow::Error) -> bool {
        binlog::is_missing_binlog(e)
            || (server_code(e) == Some(1236) && !binlog::is_duplicate_server_id(e))
    }

    /// Whether the saved cursor (where the next start resumes) is verifiably no longer served
    /// by the source: a lost slot. A failed question counts as not lost.
    pub(super) async fn saved_cursor_gone(&mut self) -> Result<bool> {
        let (instance, flavor) = (&self.cfg.instance_id, self.flavor);
        let saved = match self
            .meta
            .run(async |c| meta::load_position(c, instance, flavor).await)
            .await
        {
            Ok(Some(saved)) => saved,
            Ok(None) => return Ok(false),
            Err(e) if self.meta.is_postgres() => return Err(e),
            Err(_) => return Ok(false),
        };
        match self.stream_role().can_resume(&saved).await {
            Ok(false) => Ok(true),
            Ok(true) => Ok(false),
            Err(e) if self.stream_is_postgres() => Err(e),
            Err(_) => Ok(false),
        }
    }

    /// The set a re-anchor at the snapshot seeds the consumed state from: this server's **consumed**
    /// set in the field its flavor actually fills — [`source::consumed_state`], the one helper the
    /// start seeding uses — never `executed_log_pos`'s MySQL-only `executed`. On a MariaDB replica
    /// that field is NULL, and a NULL seed is not a harmless nothing-to-seed: the run then believes
    /// it has consumed nothing, so its reads ask the reader no wait at all and answer from whatever
    /// the replica happens to hold (#578's class, the runtime twin of the start seeding in
    /// `startup.rs`). An absent or empty answer seeds nothing, as at the start: the file/pos and
    /// identity rules answer alone.
    ///
    /// Pure, and an associated function that touches no state of an `Engine`, so that the rule the
    /// arm leans on has a test of its own: the arm needs a live stream session, which no lib test can
    /// hand it (the site's own live proof is the follow-up the PR body names).
    fn rebuild_seed(flavor: Flavor, st: &source::GtidState) -> Option<mysql::GtidSet> {
        source::consumed_state(flavor, st)
            .filter(|g| !g.is_empty())
            .map(|g| source::parse_set(flavor, g))
    }

    /// Replaces the consumed set by this server's own, as a start without a saved set does: read
    /// now, so it claims more than the stream has delivered, and held off saves and dumps by its
    /// high-water mark until the stream has caught up with it. Read first, replaced after: a server
    /// that does not answer leaves the run as it was.
    async fn reseed_executed(&mut self) -> Result<()> {
        let st = self.stream_role().gtid_state().await?;
        let seed = Self::rebuild_seed(self.flavor, &st);
        let hiw = match seed {
            Some(_) => Some(self.stream_role().current_position().await?),
            None => None,
        };
        self.executed = seed.unwrap_or_else(source::mysql::GtidSet::new);
        self.executed_renders.reset();
        self.gtid_seed_hiw = hiw;
        // The old set's verdicts go with it: the new one is judged by its own mark.
        self.gtid_seed_unproven = false;
        self.xa_gap_no_gtid_dump = false;
        self.row_set_void = true;
        Ok(())
    }

    /// The server no longer has the binlogs the consumed set needs (#844). The boundary is a resume
    /// point of its own on the server that wrote it, so the stream goes on from there. The set does
    /// not: between what it names and the boundary it has a hole that nothing fills any more, every
    /// later dump anchored on it would be refused again, and so would a resume on another server.
    /// `set` is the text already rendered for this session; the cache is not asked again.
    async fn leave_set_for_position(&mut self, why: &str, set: &str) -> Result<()> {
        self.reseed_executed().await?;
        self.boundary = Cursor::from_position(self.flavor, &self.boundary.to_position());
        warn!(
            %set, position = %self.boundary,
            "the server no longer has the binlogs the saved GTID set needs ({why}): the stream goes \
             on from the saved file position, and the set is read from the server again"
        );
        // The row still names the old set.
        self.set_pending = true;
        Ok(())
    }

    /// The resume point the stream asked for is no longer served: a lost slot. On a source
    /// that drops them on its own ([`SourceCaps::cursor_purgeable`]) this is an expected event and
    /// `LAZYVIEW_ON_MISSING_BINLOG` decides what it costs; on one that does not, nothing policy-wise
    /// explains it and only a fail is honest.
    ///
    /// Cost (guard R3), adopted-cursor arm: once per missing-binlog refusal, event-driven rather
    /// than per event or row. On this refusal path the session start renders once only when the set
    /// changed and clones once; `session_set` reuses that text, so the handler adds zero renders
    /// and zero clones. An allocation-free length check rejects an over-bound set before either.
    /// Tokens rendered and bytes cloned are counted at 1x/10x. `set_refused` then calls
    /// `dump_state_unnamed`, which scans every saved token and every node-state token once,
    /// O(T_saved + D_node). `node_state` has one token per GTID domain-server pair reported by the
    /// server, a server-configuration bound rather than a data bound. The scan allocates one
    /// `String` per successfully parsed domain token plus the saved `HashSet` and its storage;
    /// duplicate tokens can allocate transient strings. The saved cursor is schema-bounded by
    /// `MAX_CURSOR_BYTES`; oversized in-memory sets are refused before this scan. There is no
    /// interval merging, vector, or sort.
    pub(super) async fn on_missing_binlog(
        &mut self,
        e: &anyhow::Error,
        session_set: &str,
    ) -> Result<()> {
        if !self.caps.cursor_purgeable {
            bail!(
                "resume point {} is no longer served by a source that does not lose them: {e:#}",
                self.boundary
            );
        }
        // What the server refused was the set, if the dump was anchored on one: the position gets its
        // one try, on the server whose coordinates it is in. The next dump is not anchored on a set
        // (the seed's mark), so a position that is gone too comes back here and meets the policy.
        if self.stream_by_gtid && !self.foreign_start {
            return self
                .leave_set_for_position(&format!("{e:#}"), session_set)
                .await;
        }
        // #568: an adopted cursor's dump was anchored on its set, the only anchor it has here (its
        // file and position name a place in another server's binlog), and this server refused it.
        // The stop names the pair the server's state carries and the set never saw. Nothing is
        // marked unusable: the saved file was never this server's to lose, and the right server
        // back resumes — the start's own refusal (`Adopted::Refused`), met by the stream.
        let refused = if self.stream_by_gtid && self.foreign_start {
            Some(self.set_refused(session_set, e).await)
        } else {
            None
        };
        match self.cfg.on_missing_binlog {
            MissingBinlog::Fail => {
                if let Some(refused) = refused {
                    bail!(
                        "binlog position {} was written by another server: {refused}; set \
                         LAZYVIEW_ON_MISSING_BINLOG=rebuild or LAZYVIEW_START_MODE=rebuild",
                        self.boundary
                    );
                }
                let msg = format!(
                    "binlog position {} is no longer available: {e:#}",
                    self.boundary
                );
                // 1236 also carries dump errors that leave the position readable: only a saved
                // file that is verifiably gone marks the views; otherwise the next start resumes.
                if self.saved_cursor_gone().await? {
                    self.mark_unusable(&msg).await;
                }
                Err(anyhow!(msg))
            }
            MissingBinlog::Rebuild => {
                match &refused {
                    Some(refused) => warn!(
                        "binlog position {} was written by another server: {refused}; rebuilding \
                         all views",
                        self.boundary
                    ),
                    None => warn!(
                        "binlog position {} purged; rebuilding all views",
                        self.boundary
                    ),
                }
                // #577, the runtime twin of the start arm (`startup.rs`'s `MissingBinlog::Rebuild`):
                // the boundary is the coordinate the dump is opened at, so it belongs to the server
                // the dump runs on and is asked there. `src` is the query role, which
                // `LAZYVIEW_READ_DSN` moves to the reader — a copy of the source with its own files
                // and its own coordinates — so this read handed the re-anchor the *reader's*
                // `file:pos`; the next connect asked the writer for a position in a file that is
                // only on the reader, and the run died with the same 1236 this arm exists to
                // survive, through the rebuild instead of through the start.
                self.boundary = Cursor::from_position(
                    self.flavor,
                    &self.stream_role().current_position().await?,
                );
                // The boundary is this server's own position now: nothing adopted is left (#568).
                self.foreign_start = false;
                // A rebuild anchors at the snapshot: the consumed set restarts from there
                // (resuming by an older set would claim transactions the rebuild covers). The
                // seed is the state this server reports now — read after the new boundary —
                // held off saves and dumps by its high-water mark until the stream delivers
                // everything it over-claims (same race, same gate as the start seeding). It is
                // the server's *consumed* set through [`Engine::rebuild_seed`], not
                // `executed_log_pos`'s executed set: on MariaDB a replica's `executed` is NULL,
                // so the old read left the re-anchored stream resuming by file/pos from the
                // snapshot on a replica where GTID resume was available (a #578-class defect the
                // read endpoint exposes). The
                // XA gap that barred the dump belonged to the old anchor: the snapshot covers
                // that transaction too, so the bar goes away with the re-anchor.
                self.reseed_executed().await?;
                // The row still names the purged cursor and the set that went with it: owed until a
                // save writes the re-anchored pair (`persist_position` no longer reopens for a set
                // that merely changed, #587), and this arms the save's deadline as well.
                self.set_pending = true;
                let ids: Vec<u64> = self.slots.iter().map(|s| s.def_id).collect();
                for id in ids {
                    self.schedule_replan(id, false, false, RebuildReason::BinlogPurged);
                }
                Ok(())
            }
        }
    }

    /// Opens this run's stream at `pos` on the reader of the source's family. A PostgreSQL stream
    /// is asked for `pos` as a position of the cluster the run is reading, which its two gates
    /// check before it streams.
    async fn open_reader(
        &self,
        pos: &Position,
        gtid: Option<&str>,
        session: &[binlog::SessionVar],
    ) -> Result<Reader> {
        match &self.binlog_opts {
            crate::target::Opts::Mysql(opts) => {
                Reader::connect(
                    self.cfg.source_family,
                    opts.clone(),
                    self.cfg.server_id,
                    self.flavor,
                    pos,
                    gtid,
                    self.cfg.heartbeat,
                    Some(&self.stream_server),
                    session,
                )
                .await
            }
            crate::target::Opts::Postgres(_) => {
                let identity = self.pg_identity.clone().ok_or_else(|| {
                    anyhow!("a PostgreSQL stream is opened only after the start's admission")
                })?;
                let cursor = Cursor::from_position(self.flavor, pos).with_gtid(Some(identity));
                let saved = crate::pgsrc::resume::saved(&cursor).ok_or_else(|| {
                    anyhow!("the stream position {pos} is no PostgreSQL position")
                })?;
                Reader::connect_postgres(
                    self.pg_stream_config(crate::pgsrc::stream::ResumeFrom::Saved(saved)),
                )
                .await
            }
        }
    }

    /// The PostgreSQL stream's settings, from the run's: the stream role's DSN, the slot of
    /// `LAZYVIEW_INSTANCE_ID`, the publication, the engine's connect bound and its heartbeat as
    /// the cadence of the status updates.
    pub(super) fn pg_stream_config(
        &self,
        resume_from: crate::pgsrc::stream::ResumeFrom,
    ) -> crate::pgsrc::stream::Config<'_> {
        let dsn = match &self.binlog_opts {
            crate::target::Opts::Postgres(dsn) => dsn.as_str(),
            crate::target::Opts::Mysql(_) => self.cfg.dsn.as_str(),
        };
        crate::pgsrc::stream::Config {
            dsn,
            instance_id: &self.cfg.instance_id,
            publication: &self.cfg.publication,
            connect_timeout: supervisor::CONNECT_TIMEOUT,
            status_interval: self.cfg.heartbeat,
            resume_from,
        }
    }

    /// What a PostgreSQL start is (E3a), from this instance's own metadata store: the saved cursor
    /// `stored`, whether a definition waits, and whether a view applied changes (a state row reads
    /// `ready`) — [`crate::pgsrc::resume::start_admission`]'s three facts. Answers the definitions it
    /// read too, which the start then builds from. Once per start: two reads of the store.
    pub(super) async fn pg_start_admission(
        &mut self,
        stored: Option<&Cursor>,
    ) -> Result<(Vec<meta::DefRow>, crate::pgsrc::resume::StartAdmission)> {
        let defs = self
            .meta
            .run(async |c| meta::load_definitions(c, &self.defs_schema).await)
            .await?;
        let states = self.meta.run(async |c| meta::load_state(c).await).await?;
        let prior = crate::pgsrc::resume::Prior {
            cursor: stored,
            defined: defs.iter().any(|d| d.enabled),
            applied: states.values().any(|r| r.state == "ready"),
        };
        let admission = crate::pgsrc::resume::start_admission(self.cfg.start_mode, &prior);
        info!(?admission, "PostgreSQL start");
        Ok((defs, admission))
    }

    /// The first build wave's slot and snapshot (E3a): [`super::build::FirstBuild::export`] on the
    /// stream role's endpoint, with this instance's slot and publication and the stream's own connect
    /// bound — the session is configured exactly as the stream's.
    pub(super) async fn pg_export(&self) -> Result<super::build::FirstBuild> {
        let cfg = self.pg_stream_config(crate::pgsrc::stream::ResumeFrom::FirstStream);
        let slot = crate::pgsrc::slot::slot_name(cfg.instance_id);
        let options = crate::pgsrc::transport::Options {
            connect_timeout: cfg.connect_timeout,
            status_interval: cfg.status_interval,
        };
        let first =
            super::build::FirstBuild::export(cfg.dsn, &slot, cfg.publication, &options).await?;
        info!(
            slot = %slot,
            consistent_point = %crate::pgsrc::slot::cursor_text(first.snapshot.consistent_point),
            "the first build's slot is created with its snapshot: every view of this start is built \
             from it, and the stream starts at its point"
        );
        Ok(first)
    }

    /// The start's admission of a PostgreSQL stream: the reader's own gates on a walsender session
    /// that is never started. `claim` is the saved cursor; `None` makes the slot when the server
    /// has none and takes the one there otherwise. Answers the cursor the stream starts from, with
    /// the cluster identity it carries, and the cluster's system identifier. A gate's refusal is a
    /// [`crate::pgsrc::stream::ResumeStop`] in the error.
    pub(super) async fn pg_admit(&mut self, claim: Option<&Cursor>) -> Result<(Cursor, String)> {
        use crate::pgsrc::stream::{PgReader, ResumeFrom};
        let resume_from = match claim {
            Some(c) => ResumeFrom::Saved(
                crate::pgsrc::resume::saved(c)
                    .ok_or_else(|| anyhow!("the saved cursor {c} names no position"))?,
            ),
            None => ResumeFrom::FirstStream,
        };
        let cfg = self.pg_stream_config(resume_from);
        let admitted = supervisor::retrying(
            &self.metrics,
            "admitting the PostgreSQL stream",
            supervisor::Policy::CONNECT,
            || PgReader::admit(&cfg),
        )
        .await?;
        let identity = admitted.identity();
        let at = admitted.start_at();
        let carried = identity.carried();
        let start = Cursor::from_position(
            self.flavor,
            &Position {
                file: crate::pgsrc::slot::cursor_text(at),
                pos: at,
            },
        )
        .with_gtid(Some(carried.clone()));
        info!(
            slot = %crate::pgsrc::slot::slot_name(&self.cfg.instance_id),
            publication = %self.cfg.publication,
            start = %start,
            "PostgreSQL stream admitted"
        );
        self.pg_identity = Some(carried);
        Ok((start, identity.system_identifier))
    }

    /// The engine's answer to a PostgreSQL item while the family's values are unreadable (PR S2g;
    /// lv-super's ruling of 2026-12-10, option (b)).
    ///
    /// The arm is real — the reader, the items and their live proof on pg17/18/19 exist — and PR
    /// S2h landed the reading of a record's cells (`Datum::from_pg_text`, `RowImage`'s PostgreSQL
    /// arm, [`crate::pgsrc::stream::PgReader::decoded_row`]). What is still missing is the feed that
    /// carries such an image into the de-duplication core: `feed_rows` is the MySQL family's shape,
    /// and the PostgreSQL one is PR S2j's. Until that lands there is nothing honest to do with a
    /// change: applying nothing while the saved cursor moves produces a view that reports itself
    /// fresh and is wrong, and skipping the row produces one that stays wrong. So every item that
    /// would change a view answers one message, naming what is missing and the reason nobody can
    /// reach it in production. A `Begin`/`Commit` pair goes with the rows rather than driving
    /// `in_txn` and the cursor: saving a position over rows this build was never given is exactly
    /// the wrong view above, and it is the same rule [`crate::pgsrc::stream::PgItem::from_event`]
    /// states from the reader's side when a commit arrives with no begin.
    ///
    /// A `Heartbeat` and an `Other` are accepted, because they carry no change and the answer to a
    /// liveness signal cannot be an error: a stream that died on its first idle beat could never be
    /// observed at all. An `Other` moves nothing; a `Heartbeat` moves the boundary only to where the
    /// reader itself moved on it ([`Engine::on_heartbeat`]), between transactions, past nothing that
    /// was not handed over.
    ///
    /// Unreachable in production until PR S5d-2 lifts the config's `postgres://` source refusal
    /// (`Config::from_lookup` → [`crate::target::Kind::from_source_dsn`]), pinned by
    /// [`Engine::the_postgresql_stream_is_refused_before_it_reaches_the_engine`] — so this is
    /// provably a dead path outside its own tests, not a silent one.
    ///
    /// A `Truncate` is the one change item this build answers, and `on_item` routes it to
    /// [`Engine::on_postgres_truncate`] before this classifier sees it (PR S3e). The arm below stays
    /// as the refusal it would otherwise be: an item that reaches the classifier has not been
    /// answered by anything, and the honest answer to that is the message, never a quiet drop.
    pub(super) async fn on_postgres_item(
        &mut self,
        reader: &mut Reader,
        item: PgItem,
    ) -> Result<()> {
        match item {
            PgItem::Row { .. } => {
                // #853: every change a publication carries is a table the views of this stream
                // were subscribed for, so a transaction with a row of it is one the position save
                // is owed (see the arm of `PgItem::Commit` and `Engine::txn_view_seen`).
                self.txn_view_seen = true;
                self.postgres_row_feed(reader, item).await
            }
            PgItem::Begin { xid, final_lsn } => {
                // Opens the transaction exactly as `Item::Gtid` does, with the two differences this
                // family's facts ask for: there is no server id to compare (so nothing to reset in
                // `seen_events`, whose whole question is which server wrote an event), and every
                // change in it is foreign (`txn_foreign`, as `Query` sets for a non-transactional
                // table) because another server wrote all of them.
                self.in_txn = true;
                self.txn_foreign = true;
                self.txn_view_seen = false;
                // One clock read per transaction, which every row of it stamps the head with. A
                // pgoutput record carries no timestamp (`SourceClock::lag` says so), and `Begin`
                // gives no time either, so the engine's clock is the only honest source of "when the
                // stream handed this over" — see `SourceClock`'s doc's last paragraph.
                self.pg_txn_ts = self.clock.now();
                debug!(
                    xid,
                    final_lsn, "PostgreSQL: a transaction's changes begin to arrive"
                );
                Ok(())
            }
            PgItem::Commit { end, cursor } => {
                debug!(end, %cursor, "PostgreSQL: a transaction is applied");
                // The item's own position, moved rather than copied: the number and the text the
                // reader's `Commit` arm advanced itself to, so the engine's boundary and the reader's
                // resume point cannot disagree about what has been applied. The MySQL arm's own tail,
                // so GTID bookkeeping and the XA hold are the inert pieces of it for this family
                // (`Begin` never sets them).
                self.end_txn(Position {
                    file: cursor,
                    pos: end,
                });
                // The transaction's stamp is spent: a row of the next one reads the clock afresh at
                // its `Begin`, and a row that somehow arrives with no `Begin` asks per row (0).
                self.pg_txn_ts = 0;
                self.persist_needed |= {
                    let foreign = std::mem::take(&mut self.txn_foreign);
                    let seen = std::mem::take(&mut self.txn_view_seen);
                    // E3a: from the first delivered change, a source read needs the xid fence.
                    self.pg_delivered |= seen;
                    foreign && seen
                };
                self.after_boundary();
                Ok(())
            }
            PgItem::Heartbeat { .. } => {
                self.on_heartbeat(reader);
                Ok(())
            }
            PgItem::Other => Ok(()),
            PgItem::Truncate { rel_ids } => Err(Self::postgres_unrouted(&rel_ids)),
        }
    }

    /// The error for a pgoutput `Truncate` that reached [`Engine::on_postgres_item`] instead of
    /// [`Engine::on_postgres_truncate`] (S3e routes it there from `on_item`). A free function, so the
    /// lib test can read the message without an engine: what it has to say is the whole of it — an
    /// item that reached the classifier was answered by nothing, and the honest answer to that stops
    /// the stream rather than dropping a change a view would then never see.
    fn postgres_unrouted(rel_ids: &[u32]) -> anyhow::Error {
        anyhow::anyhow!(
            "a TRUNCATE of {rel_ids:?} reached the classifier: `on_item` routes it to \
             `Engine::on_postgres_truncate`, so arriving here means it was answered by nothing"
        )
    }

    /// The cache hit of [`Engine::postgres_row_feed`], split out so its allocation count is pinned
    /// (the seam `crate::alloc_measure` exists for, and the style its pins use): a row of a relation
    /// this transaction already resolved reads its two shared handles and its width out of the entry
    /// and **allocates nothing** — no copy of the table's name, no catalog question, no clock, and no
    /// copy of the core's [`crate::dedup::Source`] (whose three mismatch lists would be up to three
    /// `Vec` allocations; the entry holds it behind an `Arc` for exactly that reason). `None` is the
    /// miss, and the miss is the caller's because it asks [`Engine::check_shapes`], which is `async`
    /// (the same reason the record is decoded after it: #492 keeps no borrow of the reader across a
    /// suspension). Pinned by `a_row_of_a_relation_the_transaction_resolved_allocates_nothing`.
    ///
    /// The two handles come back owned because that is the minimum that is legal, not because a copy
    /// was cheap: the feeds take the engine by `&mut self`, so no borrow of `self.table_ids` can
    /// outlive this read (the borrow checker's answer, not a style choice), and the two alternatives
    /// are both worse — raw pointers into the entry would dangle the moment a re-plan or a boundary
    /// clears the map under the feed ([`Engine::end_txn`] does, and `check_shapes` re-plans), while
    /// `mem::take`ing the entry for the row's lifetime costs two hash lookups and a move of the whole
    /// entry per row to save two refcount bumps. So: two `Arc` increments per row, both on data this
    /// transaction's rows reuse, which is what the binlog rows arm already paid before this PR — it
    /// cloned the entire entry, its two `String`s and its `Source`'s vectors included.
    #[allow(clippy::type_complexity)] // cached_row_entry: the hit returns width plus shared route/source handles without cloning them.
    pub(crate) fn cached_row_entry(
        table_ids: &HashMap<u64, TableEntry>,
        id: u64,
    ) -> Option<(
        u64,
        Option<Arc<Vec<RouteT>>>,
        Option<Arc<crate::dedup::Source>>,
    )> {
        let (_, width, routes, src, _) = table_ids.get(&id)?;
        Some((*width, routes.clone(), src.clone()))
    }

    /// What [`Engine::on_item`] does with one PostgreSQL row: the relation's oid becomes a route, the
    /// record becomes two row images, and the pair goes to [`Engine::feed_rows`] — the feed a binlog
    /// row goes to, with the same short-image ladder behind it.
    ///
    /// **Cost** (the hot-path rule: nothing per row that a binlog row does not also pay). The row
    /// branch below is measured by the allocation pin
    /// `a_row_of_a_relation_the_transaction_resolved_allocates_nothing`, which counts the arm's cache
    /// read ([`Engine::cached_row_entry`]) at **zero allocations** with a `Source` that really carries
    /// mismatch lists (an empty one would clone for free and prove nothing).
    /// - Per **row**, on the cache hit every row after a relation's first takes: one `table_ids`
    ///   probe (a `HashMap::get` on the oid), one `u64` read, and **two `Arc` increments** — the
    ///   route list and the core's `Source`. Those two increments are two atomic read-modify-writes,
    ///   the only atomics on this path, and they are the minimum that is legal rather than a shortcut:
    ///   the feeds take the engine by `&mut self`, so a borrow of the entry cannot span them, and the
    ///   alternatives are worse (raw pointers dangle when a re-plan or [`Engine::end_txn`] clears the
    ///   map; `mem::take`ing the entry costs two hash lookups and a whole-entry move per row). Owning
    ///   them is also what keeps the row's path free of *allocations*: the `Source` is in the entry
    ///   behind an `Arc` because copying it is up to three `Vec<usize>`s, and the binlog rows arm
    ///   cloned that entry, vectors and the key's two `String`s included, per event before this PR.
    ///   No clone of the table's name, no catalog question, no `format!`, no clock read: the name
    ///   lives in the cached entry, and only the branches that must name the table to the operator
    ///   take it from there. Then the record's decode into the two images
    ///   (`Reader::decoded_row`, whose one allocation is the record's own cell vector, pinned in
    ///   `crate::pgsrc::stream`), the layout answer ([`crate::pgsrc::stream::RowImages::image`], a
    ///   tag read), and the feeds: [`Engine::mark_any`]'s filter over the route list and
    ///   [`Engine::feed_rows`]' per-route match. `mark_any` is per row because **a pgoutput event is
    ///   one row**: the MySQL arm calls it once per rows event, which may hold a thousand rows, so one
    ///   walk of this table's route list per event is the same call at the same granularity for both
    ///   families — a filter over this table's route list with one `version_of` read per element,
    ///   bounded by the views reading that table and rebuilt with the routes on definition/plan
    ///   changes, allocating nothing. Hoisting it to once per transaction
    ///   would be a rule the binlog family does not have, so it stays where the events are.
    /// - Once per **transaction**, at its first row of a relation (the cache miss): one
    ///   `Reader::relation` lookup — a `HashMap` probe in the reader's relation cache — and the two
    ///   `String`s of the plan key, then [`Engine::check_shapes`], one `Dedup::core.source` (its
    ///   `Vec`s are built here and only here, then shared), one `Arc` for it and one [`TableNeed`]
    ///   clone, then the insert. This is the binlog family's TABLE_MAP cost, paid per
    ///   transaction rather than per event because a `Relation` message is rarer than a row and the
    ///   cache is what bridges the two.
    /// - Once per **transaction** at `Begin`: two bools and one clock read, whose answer every row of
    ///   the transaction stamps `clock.fed_ts` with — so the row branch reads no clock.
    /// - The only strings this path builds are the terminal one that stops the stream (a row of a
    ///   relation no `Relation` message ever described) and a refusal's: a fenced record is one
    ///   decision per `(oid, catalog width)`, and its key clone happens there, not per row.
    ///
    /// **Layout invalidation**: [`Engine::end_txn`] clears `table_ids` at every boundary, so a cached
    /// route, `Source` and [`TableNeed`] live at most one transaction. The binlog family has the same
    /// property because its TABLE_MAPs are re-sent after a gap; here the re-read is this function's
    /// cache-miss `Reader::relation` call, and the layout a row is read by comes from the same cache
    /// a mid-stream `Relation` message replaces ([`crate::pgsrc::relation::RelationMaps`]). A route,
    /// a `Source` width or a `TableNeed` cannot therefore survive a column change.
    ///
    /// **The one place the two families are not the same code, and it is a capability rather than a
    /// branch**: the de-duplication core's consumer indexes an image by **catalog position** (its
    /// occurrence reads slot `c` for column `c`, with no map), so a relation whose images leave a
    /// column out must not be handed to it unless the view reads only the positional prefix before
    /// that column. That is decided once per plan, by [`crate::exec::Dedup::layout_refusal`] over the
    /// layouts this source writes (`source::image_layouts` names the base-only one for this family,
    /// because pgoutput omits a STORED `GENERATED` column from its `Relation` message and its tuples —
    /// probed live on 17.12): such a plan keeps the viewplan executor, which reads its images through
    /// the map this function passes on ([`crate::pgsrc::stream::RowImages::image`]). So the feed below
    /// asks the core for its `Source` and feeds what it hands back, exactly as the MySQL rows arm does,
    /// and never decides a layout question itself.
    async fn postgres_row_feed(&mut self, reader: &Reader, item: PgItem) -> Result<()> {
        let PgItem::Row { rel_id, op, .. } = &item else {
            return Ok(());
        };
        // What a refusal of this relation's rows is keyed on, and what the cached entry is keyed by:
        // the pair a binlog rows event keys on, `(the id the stream names the table by, the column
        // count the reader's catalog has for it)`. The count comes from the entry on a hit, so a row
        // that the cache knows asks nothing of the catalog — see the cost note above.
        let id = u64::from(*rel_id);
        // The route and the core's view of the table. **The hit path allocates nothing**: two refcount
        // bumps and one integer read, because the table's name lives in the entry and a row has no
        // need of it — the feeds are keyed by the route and the `Source`, not by the name. Only the
        // branch that must name the table to the operator (the fenced record below) takes it out.
        let (width, routes, src) = match Self::cached_row_entry(&self.table_ids, id) {
            Some((width, routes, src)) => (width, routes, src),
            None => {
                // Once per transaction, at its first row of this relation — the binlog family pays
                // this at its TABLE_MAP, which a `Relation` message is rarer than. The relation's name
                // as the plans know it, and the column count the reader's catalog holds for it —
                // **not** the width the `Relation` message published, which is the image's width and
                // can be smaller. Every plan for this table was built against the catalog (the build
                // read it from `crate::catalog`), and a MySQL rows event's count is the TABLE_MAP's
                // full column count for the same reason: a compacted image is reconciled by the layout
                // map, never by the shape. So a table with a generated column is not mistaken for a
                // layout change (it runs on the executor, which maps), and a table that really did
                // gain a column is one, on the rebuild path.
                let (key, width) = match reader.relation(*rel_id) {
                    Ok(t) => ((t.schema.clone(), t.name.clone()), t.columns.len() as u64),
                    Err(e) => bail!(
                        "a {op:?} of relation {rel_id} is unreadable: {e:#}. The relation's \
                         description is what names the view to feed, so a row of a relation this \
                         stream never saw a `Relation` message for cannot be applied to anything; \
                         the stream stops rather than drop a change",
                    ),
                };
                // The borrow of the reader above ended with its answer, owned; nothing spans the
                // `await` below (#492), which is why the record is decoded after it.
                let routes = match self.routes.get(&key).cloned() {
                    Some(r) => Some(self.check_shapes(&key, r, width).await?),
                    None => None,
                };
                // `Some(width)`: an occurrence planned for another column count re-plans its view, as
                // `check_shapes` does for a route's plan. The catalog count, per the note above. The
                // `Arc` is the row's guarantee, not the core's: a `Source` copy is up to three
                // `Vec<usize>`s, and this is the one place per transaction that pays for it.
                let src = self
                    .dedup
                    .core
                    .source(&key, Some(width as usize))
                    .map(Arc::new);
                let need = self.route_need.get(&key).cloned();
                self.table_ids
                    .insert(id, (key, width, routes.clone(), src.clone(), need));
                (width, routes, src)
            }
        };
        if routes.as_ref().is_none_or(|r| r.is_empty()) && src.is_none() {
            // No view reads this relation: not a change any view is behind on, so the clock stays put
            // (the MySQL arm's same early return, above its head stamp).
            return Ok(());
        }
        let imgs = match reader.decoded_row(&item)? {
            crate::pgsrc::stream::DecodedRow::Images(imgs) => imgs,
            crate::pgsrc::stream::DecodedRow::Fenced { op, why } => {
                // The same answer a binlog image outside every layout gets: this row is dropped, never
                // read by guessed positions, and the views that read the table are marked for the one
                // re-read that can answer it — one decision per (table, shape), counted on
                // `image_refusals`, warned throttled. Never a value read from the wrong column. The
                // name is taken from the entry here and only here: a refusal is one decision per
                // shape, so its key clone is not a per-row cost.
                let Some((key, _, _, _, _)) = self.table_ids.get(&id) else {
                    return Ok(());
                };
                let key = key.clone();
                let since = self.boundary.to_position();
                self.answer_unreadable(
                    &key,
                    (id, width),
                    &format!("a {op:?} record of this relation is not readable: {why}"),
                    tracing::Level::WARN,
                    &since,
                );
                return Ok(());
            }
        };
        let (before, after) = (imgs.before(), imgs.after());
        // Freshness, the rows arm's own answer (review O-01, ruling 1): this is the newest change a
        // view reads, and once the oldest this connection has read. A pgoutput record carries no
        // timestamp, so the source's clock is asked once per transaction at `Begin` and every row of
        // it is stamped with that answer — one clock read per transaction, none per row.
        if self.clock.fed_ts == 0 {
            self.clock.gap_ts = self.clock.now();
        }
        self.clock.fed_ts = if self.pg_txn_ts != 0 {
            self.pg_txn_ts
        } else {
            self.clock.now()
        };
        self.clock.at_head = false;
        let since = self.boundary.to_position();
        if let Some(routes) = &routes {
            self.mark_any(routes, &since);
            // The layout the images are read by, from the relation's owner — the counterpart of the
            // TABLE_MAP's map a binlog rows event resolves through `Self::rows_image`.
            self.feed_rows(routes, [(before, after)], imgs.image(), &since);
        }
        if let Some(s) = &src {
            self.feed_core(s, [(before, after)], None, routes.is_none());
        }
        Ok(())
    }

    /// The engine's answer to a pgoutput `Truncate` (PR S3e): every view that reads one of the
    /// relations it names takes the whole-view ask of a **refresh** — every maintained version of
    /// it, the live one and the version being built alike (#856: the build's read ran at the
    /// build's snapshot and cannot have seen this record, so its swap would install rows the
    /// source removed; the ask is what takes them away again, see
    /// [`Engine::postgres_truncate_mark`]).
    ///
    /// This is deliberately NOT the MySQL `Statement` arm's answer to a `TRUNCATE` statement
    /// ([`Engine::on_view_table_lost`] → a replan from the catalog and a `Replace` build): that arm
    /// reads a `QUERY` event whose statement may be an `ALTER` or a `DROP`, so the layout the plan
    /// was built against may be gone and re-planning from the catalog is what the change costs.
    /// pgoutput's record names relations and nothing else — the rows are gone with no delete per row
    /// to follow, and every column is where it was. Re-planning would be a catalog read and a build
    /// for nothing, and the owner rule bars an incremental view from falling back to a rebuild at
    /// all: what this fact asks for is [`ViewDirty::mark_all`], which the flush answers with the
    /// bounded sweep (the `dirty.all` arm of [`Engine::live_begin`]'s refresh) and which never sets
    /// `ViewDirty::rebuild`. `full_rebuilds` does not move on this path — pinned by the lib test
    /// `a_truncate_marks_the_views_that_read_the_relation_and_no_other`.
    ///
    /// One list answers "does this view read it" for both halves of a view: `ViewPlan::tables` is
    /// every table the statement reads, a cascade's child among them (`analyze`'s `cascade_routes`
    /// derives every route from the plan's own table list).
    ///
    /// The cost, stated: one `Reader::relation` lookup and one name comparison per live view, per
    /// `TRUNCATE` **statement** — never per row, and never per transaction.
    fn on_postgres_truncate(&mut self, rel_ids: &[u32], reader: &Reader) {
        // The names, once per statement: the plans are keyed by `(schema, table)`, and the OIDs are
        // only what the record carries.
        let mut truncated = Truncated {
            relations: Vec::with_capacity(rel_ids.len()),
            unnamed: 0,
        };
        // The record's position: the mark carries it into each version's `since` (#856), the one
        // rule the rows arm's [`Engine::mark_any`] keeps — the saved position never passes a change
        // a version still owes — and without which a crash before the owed read loses the record.
        let at = self.boundary.to_position();
        for &id in rel_ids {
            match reader.relation(id) {
                Ok(t) => truncated.relations.push((t.schema.clone(), t.name.clone())),
                Err(e) => {
                    // Loud on purpose: this is the one case that makes the answer over-wide. It is
                    // not a publication left without `truncate` — the connect pre-flight refuses
                    // such a publication before a run starts (`pgsrc::preflight::check_publication`)
                    // — it is a relation this session has simply never seen a row of.
                    warn!(
                        relation = id,
                        "a TRUNCATE named a relation this stream never saw a row of: {e:#}"
                    );
                    truncated.unnamed += 1;
                }
            }
        }
        let marked = Self::postgres_truncate_mark(&mut self.slots, &truncated, &at);
        // E3a: a delivered change, as a row is ([`Engine::pg_delivered`]).
        self.pg_delivered = true;
        if marked.is_empty() {
            debug!(
                relations = ?truncated.relations,
                unnamed = truncated.unnamed,
                "TRUNCATE: no live view reads the emptied relations"
            );
        } else {
            debug!(
                relations = ?truncated.relations,
                unnamed = truncated.unnamed,
                views = ?marked,
                "TRUNCATE: the views that read the emptied relations owe a whole-view refresh"
            );
        }
    }

    /// [`Engine::on_postgres_truncate`]'s decision over the slots, plain over them so the routing is
    /// testable without a server or a stream, the way [`Engine::view_table_hits`] and
    /// [`Engine::apply_build_report`] are. Marks the whole view of every maintained version that
    /// reads one of the emptied relations — the live version and the version being built alike
    /// (#856) — or of every one of them when a relation could not be named, which is the safe side
    /// of "something was emptied and I cannot say what": an extra refresh costs one read, a view
    /// that still believes the emptied rows are there is wrong until something else notices.
    /// `at`, the record's position, goes into each marked version's `since` the way
    /// [`Engine::mark_any`] puts a row's position there: the saved position does not pass what a
    /// version still owes, so a restart before the owed read replays the record instead of losing
    /// it. Answers the marked views' names for the log line — one per slot, whichever of its
    /// versions the record reached.
    fn postgres_truncate_mark(
        slots: &mut [Slot],
        truncated: &Truncated,
        at: &Position,
    ) -> Vec<String> {
        let mut marked = Vec::new();
        for s in slots.iter_mut() {
            let reads = |plan: &ViewPlan| {
                truncated.unnamed > 0
                    || plan
                        .tables
                        .iter()
                        .any(|t| truncated.relations.iter().any(|r| r == t))
            };
            let mut name: Option<String> = None;
            // A frozen version is not maintained (its schema changed under it, and the replan that
            // freeze scheduled replaces it); the ask would sit on a buffer no flush ever reads.
            // The replacement that freeze scheduled is the slot's `next` below, and it is marked
            // like every other build.
            if let Some(l) = s.live.as_mut().filter(|l| !l.frozen && reads(&l.plan)) {
                l.dirty.mark_all(&l.plan);
                l.since.get_or_insert_with(|| at.clone());
                name = Some(l.name.clone());
            }
            // #856: the version being built takes the same ask, because the swap would otherwise
            // install what its read saw and nothing would ask again: the build's read ran at the
            // exported snapshot, where the emptied rows were still committed, and pgoutput gives a
            // `TRUNCATE` no per-row deletes that the rows feed could have buffered for it. The ask
            // is read — it is not like the frozen version's: the N-03 catch-up answers a whole
            // buffer on the shadow table before the swap (the `all` arm of
            // [`crate::engine::catchup::BufferedCtx::prepare`], the whole-view cursor run), and a
            // mark that arrives after the catch-up took the buffer rides back in `Buffered::rest`,
            // is merged by [`Engine::finish_next`], and becomes the first flush's sweep after the
            // swap. Either way the removed rows are gone once the swap is through.
            if let Some(n) = s.next.as_mut().filter(|n| reads(&n.plan)) {
                n.dirty.mark_all(&n.plan);
                n.since.get_or_insert_with(|| at.clone());
                name.get_or_insert_with(|| n.name.clone());
            }
            if let Some(name) = name {
                marked.push(name);
            }
        }
        marked
    }

    /// Handles one item the reader produced. The item is the [`SourceItem`] of the [`Reader`] this
    /// run chose at connect: the one match per item is the first line below, and everything after
    /// it is that arm's own handling.
    ///
    /// `&mut reader` (#492): the TABLE_MAP and DDL arms reconcile and drop the reader's image
    /// memo, and they are its only writers. Each asks the catalog first and applies the answer,
    /// so no borrow of the reader spans an `await` and this future stays `Send` for an embedder
    /// that spawns it; the reads a rows event makes (`rows`, `image_map`, `image_map_shape`) are
    /// still `&self`, so nothing on that path gained a borrow flag or an atomic.
    pub(super) async fn on_item(&mut self, reader: &mut Reader, item: SourceItem) -> Result<()> {
        // The one match per item: the reader was chosen at connect from the source's family, so
        // this only opens the arm the run is on — no trait object, no per-item dispatch beyond a
        // tag read, and an item of another family cannot be handed to this reader at all.
        //
        // S2g adds the second arm and S2j feeds it: see [`Engine::on_postgres_item`] for the one
        // question this family answers differently from the binlog one (the layouts its images come
        // in) and for the door that keeps the arm unreachable in production until S5d-2. S3e takes the
        // one item of this family that has an answer of its own out of that arm and routes it here: a
        // `Truncate` names relations, not a shape, so it dirties the views that read them and nothing
        // else.
        let item = match item {
            SourceItem::Mysql(item) => item,
            SourceItem::Postgres(PgItem::Truncate { rel_ids }) => {
                self.on_postgres_truncate(&rel_ids, reader);
                return Ok(());
            }
            SourceItem::Postgres(item) => return self.on_postgres_item(reader, item).await,
        };
        // Freshness (review O-01): the head moves only on rows of a table a view reads (stamped
        // in the `Rows` arm below, where the routing lookup already happened): the views chase
        // changes to the tables they read, so everything else — the engine's own pen (its meta
        // tables, and the materialized tables it writes, which no view reads unless it is
        // chained and then routes) and the events that only carry shape or boundaries (query,
        // gtid, commit, XA) — is like the artificial events that open a stream and leaves the
        // head where the last change a view cares about put it. Stamping every item instead let
        // the engine's own per-flush `persist_position` put the head at "now": a view caught up
        // over a stale backlog read 0 (ruling 1 broken during a backlog), and an idle engine
        // flickered 1 s between its own write and the next heartbeat (acceptance criterion 1
        // broken). Only a heartbeat calls the stream at the head (the `Heartbeat` arm, after it
        // moved the boundary on). Cost (owner rule): two integer stores, and only on rows events
        // of tables a view reads — strictly fewer than before, no new lookup.
        match item {
            Item::Gtid { gtid } => {
                // Once per transaction (the GTID event opens every one). The set is not
                // touched here — the number joins it only when the transaction's commit event
                // proves it fully read (`end_txn`, ruling 6's cost note: no merge, no render,
                // no set-string rebuild on this path; the one new cost per transaction is a
                // ~50-byte String clone because both `last_gtid` and the pending slot need
                // the text).
                self.pending_gtid = Some(gtid.clone());
                self.last_gtid = Some(gtid);
                self.in_txn = true;
            }
            Item::TableMap {
                table_id,
                schema,
                table,
                columns,
            } => {
                self.in_txn = true;
                let key = (schema, table);
                if !self.readahead.is_empty() {
                    if let Some(seen) = self.readahead.get_mut(&key) {
                        *seen = true;
                    }
                }
                // Our own tables: the commit fence's rows are not a foreign change, and no view
                // reads them. The definitions table counts as ours for this even where the
                // service may only read it (the schema follows `LAZYVIEW_DEFINITIONS_DATABASE`).
                // R3 cost (guard #320, finding 3): one shared decision from the two comparisons
                // this branch chain already made — a foreign table's map pays the two
                // short-circuiting `key.0` compares the chain did before the definitions split
                // (each of the two `if`s made one), and the pair `(defs_schema, DEFS)`, which
                // the remembered-without-a-route test below already compared, is compared once
                // here and reused, not twice per event. No comparison is added on this path.
                let on_schema = key.0 == self.schema;
                let own_defs = key == self.own_defs;
                if !(own_defs
                    || (on_schema
                        && (key.1 == meta::STATUS
                            || key.1 == meta::STATE
                            || key.1 == mysql::table())))
                {
                    self.txn_foreign = true;
                }
                // The definitions table and the commit fence's table are ours: no view reads
                // them, both are remembered without a route.
                if own_defs || (on_schema && key.1 == mysql::table()) {
                    self.table_ids
                        .insert(table_id, (key, columns, None, None, None));
                    return Ok(());
                }
                let route = match self.routes.get(&key).cloned() {
                    Some(r) => Some(self.check_shapes(&key, r, columns).await?),
                    None => None,
                };
                // What a row image of this table must carry for its feeds (review C-02), fixed
                // for this TABLE_MAP together with the route: never recomputed per event.
                let need = self.route_need.get(&key).cloned();
                // Core targets: this table as the core's consumer sees it; an occurrence
                // planned for another column count re-plans its view (as `check_shapes` does
                // for outdated plans on routes).
                let probe = self.dedup.core.source(&key, Some(columns as usize));
                let mut src = probe.clone();
                if let Some(s) = &probe {
                    let mut keep_a = false;
                    let mut delivered = false;
                    for t in self.dedup.core.mismatched(s) {
                        let Some(id) = self.dedup.def_of(t) else {
                            continue;
                        };
                        let p = self
                            .slots
                            .iter()
                            .find(|sl| sl.def_id == id)
                            .and_then(|sl| sl.live.as_ref())
                            .filter(|l| !l.frozen)
                            .map(|l| l.plan.clone());
                        let Some(p) = p else {
                            continue;
                        };
                        let want = p
                            .aliases
                            .iter()
                            .find(|a| a.table.schema == key.0 && a.table.name == key.1)
                            .map(|a| a.table.columns.len())
                            .or_else(|| {
                                p.cascades
                                    .iter()
                                    .find(|c| c.parent.schema == key.0 && c.parent.name == key.1)
                                    .map(|c| c.parent.columns.len())
                            })
                            .or_else(|| {
                                p.cascades
                                    .iter()
                                    .find(|c| c.child == key)
                                    .map(|c| c.child_table.columns.len())
                            })
                            .or_else(|| {
                                p.tables
                                    .iter()
                                    .position(|t| *t == key)
                                    .and_then(|ti| p.table_columns[ti].as_ref().map(Vec::len))
                            });
                        let current = self.current_columns(&key, columns).await?;
                        if want.is_some_and(|n| Some(n) != current)
                            && !self.replan.contains_key(&id)
                        {
                            warn!(table = %key.1, "table definition differs from the view's plan; re-planning");
                            self.schedule_replan(
                                id,
                                true,
                                false,
                                RebuildReason::SourceSchemaChange,
                            );
                        }
                        if self.dedup.replacing(id) {
                            let prefix = self.core_hold_prefix(id);
                            if prefix {
                                // A held equal-shape replace whose registered occurrences,
                                // cascades and maps all read a positional prefix of the live
                                // layout (columns added or dropped outside the reads): the old
                                // registered reads still land on the same columns of this map's
                                // rows, so (a) keeps the view - fed through a source with no
                                // column-count skip (`None`: any shape).
                                keep_a = true;
                            } else if self.in_txn {
                                // Mid-transaction the queue may hold this transaction's own
                                // items: only a fenced flush may apply them. The (b) cache
                                // takes the view over until the shape settles, and it is
                                // rebuilt from the source.
                                if self.dedup.mark_shape_stale(id) {
                                    self.core_shape_routes = true;
                                    if let Some(l) = self
                                        .slots
                                        .iter_mut()
                                        .find(|sl| sl.def_id == id)
                                        .and_then(|sl| sl.live.as_mut())
                                        .filter(|l| !l.frozen)
                                    {
                                        // Cost (guard R3): the enclosing TABLE_MAP path has its
                                        // cached/current-column check (at most one catalog query on
                                        // a miss), an O(V) plan-time slot search, and prefix checks
                                        // bounded by the registered plan lists. This arm adds O(1)
                                        // reason marking (Copy enum + u64 bit OR), with no allocation,
                                        // query, or collection walk for the sidecar; at most one
                                        // Position clone is made when `since` is first set.
                                        l.dirty.mark_rebuild(RebuildReason::ShapeStaleReplacement);
                                        if l.since.is_none() {
                                            let b = self.boundary.to_position();
                                            l.since = Some(b);
                                        }
                                    }
                                }
                            } else {
                                // Never taken today: this arm sets `in_txn` first, and only
                                // `end_txn` and a reconnect clear it, neither of which runs inside
                                // it. Whoever makes it reachable must fence before the drain
                                // (`flush_dedup`'s contract, as `swap_in_place` does).
                                //
                                // The registered reads would index moved columns: this map's
                                // rows must not go to the core until the replace is delivered.
                                // The queue holds only rows fed before the DDL - applicable
                                // under the old plan - so run the jobs and deliver now (the
                                // drain loop feeds no rows meanwhile), then this map's rows
                                // flow to the core under the new registration. Nothing is
                                // lost, so no rebuild.
                                // One heap future for the whole due-job loop, not one Box per job.
                                on_heap(|| self.flush_dedup()).await;
                                let mut synced = self.dedup.advance_replacements();
                                self.restore_lost_caches(&mut synced);
                                self.move_core_caches(&synced);
                                delivered = !synced.replaced.is_empty();
                                if self.dedup.replacing(id) {
                                    // Jobs in retry hold keep the queue: the rows would skip
                                    // both writers - (b) takes the view over and it is rebuilt
                                    // from the source.
                                    if self.dedup.mark_shape_stale(id) {
                                        self.core_shape_routes = true;
                                        if let Some(l) = self
                                            .slots
                                            .iter_mut()
                                            .find(|sl| sl.def_id == id)
                                            .and_then(|sl| sl.live.as_mut())
                                            .filter(|l| !l.frozen)
                                        {
                                            // Cost (guard R3): the enclosing TABLE_MAP path has its
                                            // cached/current-column check (at most one catalog query
                                            // on a miss), an O(V) plan-time slot search, and prefix
                                            // checks bounded by the registered plan lists. This arm
                                            // adds O(1) reason marking (Copy enum + u64 bit OR), with
                                            // no allocation, query, or collection walk for the sidecar;
                                            // at most one Position clone is made when `since` is set.
                                            l.dirty
                                                .mark_rebuild(RebuildReason::ShapeStaleReplacement);
                                            if l.since.is_none() {
                                                let b = self.boundary.to_position();
                                                l.since = Some(b);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if keep_a {
                        src = self.dedup.core.source(&key, None);
                    } else if delivered {
                        // The replace landed: this map's count is the registered one now.
                        src = self.dedup.core.source(&key, Some(columns as usize));
                    }
                }
                // C-01 (#7): reconcile this table's image layouts against the
                // catalog — cold path, once per (table, layout): the reader turns
                // image slots into catalog ordinals for every slot-indexed reader
                // (`accumulate::value_at` and friends). The TABLE_MAP of every
                // later transaction of an unchanged table hits the reader's memo
                // and passes here without the catalog lookup or a rebuild (R3):
                // only a DDL (which drops the entry) or a new table-map shape
                // reaches the catalog again. A table no view reads gets no
                // map (identity), and the core never reads one it cannot index:
                // `Dedup::layout_refusal` keeps a plan that reads past a generated
                // column on the viewplan executor, which maps its images.
                // Only a server measured to compact an image owes a reconciliation:
                // where every layout is the catalog (the MySQL family, and every
                // MariaDB release not measured to write base-only images,
                // `source::image_layouts`) the reader stays main's positional reader —
                // no catalog lookup, no memo — and a short image is the C-02 guard's
                // and #321's question, as it always was, except the base-only layout
                // such a release is not measured to write, which the guard refuses
                // (`Self::event_refused`). One slice test of at most three entries.
                if (route.is_some() || src.is_some())
                    && self.image_layouts.iter().any(|&s| s != source::Skip::None)
                    && !reader.image_maps_reconciled(&key, columns)
                {
                    // #492: the catalog question is asked and answered with no borrow of the
                    // reader held, and only its answer is applied below, through `&mut reader`
                    // at this boundary. The reader borrow therefore never spans an `await` — the
                    // shape an embedder needs: lazy-wire-fire spawns `engine::run`, and that
                    // future is `Send` only while the reader is `Sync` and nothing is held
                    // mutably across a suspension point (see the assertion in `binlog::stream`).
                    // A plain memo field has no other way to be written, and the per-event reads
                    // — `image_map`, and the fast-path check just above — stay `&self`.
                    let cands = self.image_layouts;
                    // #498: a table with no catalog and a catalog that failed to answer are two
                    // answers here — both refuse the table's rows rather than guess them — but
                    // only the second is a fault that owes the operator a reason. The
                    // reconciliation sits at the TABLE_MAP boundary, and a poisoned table re-asks
                    // the catalog at every TABLE_MAP of the table (its sentinel shape keeps it out
                    // of `image_maps_reconciled`, so its rows keep arriving and re-enter here): an
                    // Err logged on sight would emit one line per transaction. The WARN is
                    // therefore latched once per (table, error kind) by [`CatalogFailures`], never
                    // per event, and a ROWS event pays nothing for it — the rows path never asks
                    // the catalog, it reads the reader's memo, which answers a poisoned table
                    // `Refused` and is refused once per (table, shape) by `Self::drop_unreadable`.
                    match self.table_info(&key).await {
                        Ok(info) => {
                            // The catalog answered — the table is there, or is genuinely gone — so
                            // a later outage of this table is a fresh question: re-arm its latch.
                            self.catalog_failures.answered(&key);
                            match info {
                                Some(info) => {
                                    if let Err(e) =
                                        reader.set_image_maps(key.clone(), &info, columns, cands)
                                    {
                                        warn!(
                                            "row image map for `{}`.`{}` refused: {e} (issue #7): its rows \
                                           events are refused until the table reconciles",
                                            key.0, key.1
                                        );
                                    }
                                }
                                None => reader.poison_image_maps(key.clone()),
                            }
                        }
                        // The catalog itself failed to answer (a connection reset, a permission
                        // denial, a timeout). Name the reason once per (table, error kind), then
                        // poison as the plain absent-table case always did — no retry change, and
                        // the refusal is unconditional: the rows are refused whether or not this
                        // kind has been named before.
                        Err(e) => {
                            self.catalog_failures.report(&key, &format!("{e:#}"));
                            reader.poison_image_maps(key.clone());
                        }
                    }
                }
                self.table_ids
                    .insert(table_id, (key, columns, route, src.map(Arc::new), need));
            }
            Item::Rows {
                table_id,
                kind,
                event,
            } => {
                self.in_txn = true;
                let Some((key, _, route, src, need)) = self.table_ids.get(&table_id).cloned()
                else {
                    return Ok(());
                };
                // The table id was resolved once by its TABLE_MAP (which decided ours-ness
                // against the same precomputed pair); one tuple compare on this path, the same
                // the rows branch made before the definitions split (R3, guard #320).
                if key == self.own_defs {
                    self.defs_dirty = true;
                    self.first_dirty.get_or_insert_with(Instant::now);
                    return Ok(());
                }
                if key.0 == self.schema && key.1 == meta::STATE {
                    // A state row deleted by hand is written back (see `restore_state_rows`).
                    if kind == binlog::RowsKind::Delete {
                        self.state_check = true;
                        self.first_dirty.get_or_insert_with(Instant::now);
                    }
                    return Ok(());
                }
                let own =
                    key.0 == self.schema && (key.1 == meta::STATUS || key.1 == mysql::table());
                // What the transaction being read grows its kept rows by if this event's images
                // are kept: the event's own logged size, the same number the position advances by
                // (`crate::binlog`: "The position advances by event size"). It is the honest proxy
                // for the image bytes the kept rows occupy — the `rows.len() × KEY_BYTES` estimate
                // it replaces counted wide images low (review R-01, fact 6). Cost: one header field
                // read per rows event, no allocation, on a path that frames the event anyway; the
                // XA hold is the only thing that reads it.
                let xa_size = event.header().event_size() as usize;
                // One budget for everything an unresolved XA transaction keeps (`Config::mem.xa_hold_bytes`,
                // a share of the total of [`crate::mem`]): the rows of a table no view reads yet
                // (kept only so a view defined while the transaction is prepared does not have to be
                // rebuilt) and the rows of a table a view DOES read (its own changes, fed again at
                // `XA COMMIT`). Until this bound existed only the first kind was limited at all, and
                // the second was kept without any limit: giving them up used to cost every view that
                // reads the table a rebuild, which the owner rule forbids. `Engine::xa_committed`
                // now answers a shed table with ONE whole-view refresh, so the budget can apply — and
                // the buffer can no longer pass the memory the process was given, whatever a stuck
                // `XA PREPARE` does.
                //
                // The gate is asked ONCE per rows event OF THE XA TRANSACTION BEING READ, by the arm
                // this event actually takes: this arm asks for an unrouted one, the routed arm below
                // for a routed one, and an event takes exactly one of the two; an event outside an
                // XA transaction asks neither (`xa_keep_rows` is not a pure compare — at a
                // full pot it gives up an aged prepared transaction's rows for good, so asking it
                // twice would pay that shed pass twice and could evict a victim whose rows the
                // answer nobody used had already refused).
                if route.is_none() && src.is_none() {
                    // No view reads it now; one defined while this transaction is prepared may.
                    // Keep its rows so `xa_committed` can feed that view instead of rebuilding it
                    // (owner rule), up to one prepared transaction's budget of kept rows.
                    // Review C-02: an image that is not full is never kept. Its values are
                    // positional and which columns that future view would read is not known yet,
                    // so it must not be fed compacted ones later: the table joins the rows-dropped
                    // path and `xa_committed` refreshes a view defined on it from the source.
                    // This event's one ask of the budget — and ONLY an event of the XA transaction
                    // being read asks, the same condition the routed arm below asks under: an
                    // autocommit change, or one of an ordinary transaction, has nothing to keep
                    // whether or not another transaction is prepared, and `own` tables keep
                    // nothing either. PR #588 round 5: this arm asked for every unrouted event, so
                    // with no XA transaction at all the answer was the gate's `true` and every
                    // event of a table no view reads paid `image_full`'s decode of its rows (and
                    // counted a short image for a non-full one: a `short_row_images` and a WARN about
                    // views nobody has), and with a prepared transaction holding a full pot each
                    // such event counted a refusal on `decisions{kind="xa"}` (the engine's own writes
                    // to its views among them) and ran the aged-shed pass for an answer nobody uses.
                    // Cost for an event outside an XA transaction: one `is_some`, as on main.
                    let keep_xa_rows =
                        !own && self.xa_current.is_some() && self.xa_keep_rows(xa_size);
                    let short = keep_xa_rows && !Self::image_full(&event);
                    if short {
                        let at = self.boundary.to_position();
                        Self::count_short_image(&self.metrics, &key, kind, &at);
                    }
                    if let Some((_, xa)) = self.xa_current.as_mut() {
                        if keep_xa_rows && !short {
                            let rows = reader.decoded_rows(table_id, &event)?.rows;
                            xa.bytes.add(xa_size as u64);
                            xa.rows
                                .extend(rows.into_iter().map(|(b, a)| (key.clone(), kind, b, a)));
                        } else {
                            xa.other_tables.insert(key);
                        }
                    }
                    return Ok(());
                }
                // Freshness (review O-01, ruling 1): rows of a table a view reads — as a route
                // or as the core's consumer, the two `None` arms above returned every other
                // table. This is the newest change handed to the views and (once) the oldest
                // this connection has read; the non-zero branch of `lag` ages both against the
                // source's clock, and only a heartbeat may call the stream at the head again.
                // #853: this is the one place that knows a transaction carries a change a view
                // reads (the two unrouted arms above returned every other table), so it is the
                // one place that arms the position save's `txn_view_seen`. Cost: one bool store
                // per rows event of a table a view reads — strictly fewer than the flag reads
                // the old `txn_foreign`-only arm paid per commit.
                self.txn_view_seen = true;
                let ts = u64::from(event.header().timestamp());
                if ts != 0 {
                    if self.clock.fed_ts == 0 {
                        self.clock.gap_ts = ts;
                    }
                    self.clock.fed_ts = ts;
                }
                self.clock.at_head = false;
                // Telemetry (agreement §3): the source transaction this row event was read under,
                // remembered per view it marks; those become the span LINKS of the view's refresh
                // span (N transactions merge into one delivery, so links and never parents). The
                // core's own consumers have no slot to name here — the engine would need a lookup
                // the event path does not do — so their transactions are linked by the batch, from
                // the flush span (`CORE_SLOT`). Off, `tx_parent()` is `None` and this is the whole
                // cost: no map entry, no `Vec`, nothing per entry (`tests/otel_off_free.rs`).
                if let Some(p) = reader.mysql().tx_parent() {
                    if let Some(route) = &route {
                        for r in route.iter() {
                            self.otel_note_link(r.slot, p);
                        }
                    }
                    if src.is_some() {
                        self.otel_note_link(OTEL_CORE, p);
                    }
                }
                let since = self.boundary.to_position();
                if let Some(route) = &route {
                    self.mark_any(route, &since);
                }
                let need_rows = self.xa_current.is_some()
                    || src.is_some()
                    || route
                        .as_ref()
                        .is_some_and(|rt| rt.iter().any(|r| r.kind != RouteKind::Any));
                if !need_rows {
                    return Ok(());
                }
                // Review C-02: the event's present-column bitmaps against the set this table's
                // feeds read — precomputed at route build, tested once per event (one pass of
                // the two bitmaps, no row decode; the common full image passes without a
                // marking). A needed real column left out means every positional read of the
                // image would land on another column's value: nothing of this event is applied.
                if let Some(nd) = &need {
                    if Self::event_short(&event, nd) {
                        if Self::event_refused(&event, nd) {
                            // C-01 (#7): the base-only layout of a release not measured to write
                            // it (`source::refused_layout`): the image map's refusal, once per
                            // table and shape — never a positional read, never the per-event
                            // whole-view refresh below.
                            let why = format!(
                                "a {} image leaves out the table's generated columns (STORED \
                                 included), a layout this server ({}) is not measured to write \
                                 (issue #7, `source::image_layouts`)",
                                rows_kind_name(kind),
                                self.server_version
                            );
                            self.drop_unreadable(reader, &key, &why, Level::ERROR, &since);
                        } else {
                            self.note_short_image(
                                reader,
                                table_id,
                                &event,
                                kind,
                                &key,
                                nd,
                                route.as_ref().map(|r| r.as_slice()),
                                &since,
                            )?;
                        }
                        if let Some((_, xa)) = self.xa_current.as_mut() {
                            // The compacted rows must not be re-fed at COMMIT either (above).
                            xa.other_tables.insert(key);
                        }
                        return Ok(());
                    }
                }
                let rows = reader.decoded_rows(table_id, &event)?.rows;
                // C-01 (#7): resolve the image layout once per rows event; an image of a
                // width no layout the server can log has is never read by guessed positions
                // — by either executor, since both would be wrong — and the views that read
                // the table re-read their source rather than lose the change: once per
                // (table, reconciled shape), not once per event (see `Self::drop_unreadable`).
                let image = if route.is_some() || src.is_some() {
                    match Self::rows_image(reader, &key, &rows) {
                        Ok(m) => m,
                        Err(e) => {
                            self.drop_unreadable(reader, &key, &e.to_string(), Level::WARN, &since);
                            if let Some((_, xa)) = self.xa_current.as_mut() {
                                // The buffered rows must not be re-fed at COMMIT either.
                                xa.other_tables.insert(key.clone());
                            }
                            return Ok(());
                        }
                    }
                } else {
                    None
                };
                if let Some(route) = &route {
                    self.feed_rows(
                        route,
                        rows.iter().map(|(b, a)| (b.as_ref(), a.as_ref())),
                        image.as_ref(),
                        &since,
                    );
                }
                if let Some(s) = &src {
                    self.feed_core(
                        s,
                        rows.iter().map(|(b, a)| (b.as_ref(), a.as_ref())),
                        None,
                        route.is_none(),
                    );
                }
                if self.xa_current.is_some() {
                    // The bound that was missing (the review's table: "XA rows on tables that
                    // views read | none"). Refusing here is what bounds the buffer — nothing above
                    // the budget is ever kept, so an unresolved prepared transaction cannot push it
                    // further than one rows event over it. This is the event's ONE ask of the gate
                    // (the unrouted arm above asks for the events that never reach here). Cost on
                    // the path that fits: one load of the pot, one compare and the `bytes` add, no
                    // pass and no allocation; at a full pot the ask adds ONE prepared transaction
                    // looked at and one compare against `Config::xa_hold_wait`
                    // (`xa_keep_rows`, `XaPending::aged_victim` — never a pass over the prepared
                    // set, guard R3 of PR #588 round 8), and it is this arm's rows that are refused
                    // then — they were decoded for the feeds above anyway, so refusing them saves
                    // the retain alone.
                    if self.xa_keep_rows(xa_size) {
                        if let Some((_, xa)) = self.xa_current.as_mut() {
                            xa.bytes.add(xa_size as u64);
                            xa.rows
                                .extend(rows.into_iter().map(|(b, a)| (key.clone(), kind, b, a)));
                        }
                    } else {
                        let dropped = rows.len() as u64;
                        self.xa_shed_table(&key, dropped);
                    }
                }
            }
            Item::XaStart { xid } => {
                self.in_txn = true;
                self.in_xa_txn = true;
                // Cost (guard R3, S6.4(b), PR #588 round 8 — see [`XaTxn::begin`]): four empty
                // collections that allocate nothing, one clock read, one cursor clone and one atomic
                // read of the cached `xa` pot's gauge. No registry lock and no scan of the kinds,
                // which is what this arm paid until now for the kind the same file already caches,
                // and nothing here walks a collection: an `XA START` is an event of the read loop,
                // and a workload of short XA transactions runs it once after another.
                self.xa_current = Some((
                    xid,
                    XaTxn::begin(self.boundary.clone(), self.pending_gtid.take()),
                ));
            }
            Item::XaPrepare { xid, pos } => {
                // Prepared rows become visible only at XA COMMIT: keep them to feed again then.
                self.end_txn(pos);
                if let Some((x, mut xa)) = self.xa_current.take() {
                    let key = if x == xid { x } else { xid };
                    xa.prepared_at = Instant::now();
                    self.xa_pending.insert(key, xa);
                }
                self.persist_needed |= {
                    let foreign = std::mem::take(&mut self.txn_foreign);
                    let seen = std::mem::take(&mut self.txn_view_seen);
                    foreign && seen
                };
                self.after_boundary();
            }
            Item::XaEnd { xid, commit, pos } => {
                // The XA COMMIT / XA ROLLBACK is a transaction of its own: its GTID event opened
                // it and this event ends it, so `end_txn` merges that number like any commit's
                // (#319). Kept out, the set the visibility fence waits on (`fence`, the MySQL
                // family's `WAIT_FOR_EXECUTED_GTID_SET`) lacked it: the server logs an XA COMMIT
                // before InnoDB makes it visible, the wait returned at once, and a flush that
                // ended on the commit read its rows as they were before it.
                match self.xa_pending.remove(&xid) {
                    Some(mut xa) => {
                        // The prepared body is resolved either way, so its number joins the set
                        // too, a rollback's as well. Left out, a GTID dump re-sends that body
                        // without the rollback that resolved it, and the re-read prepare holds
                        // every later save back as an open XA transaction.
                        if let Some(g) = xa.gtid.take() {
                            self.consume_gtid(&g);
                        }
                        if commit {
                            // Fed before this commit's boundary (`end_txn` below): the dedup core
                            // releases what a transaction touched when it ends. Fed after it, the
                            // rows waited for the next transaction to end, which an idle source
                            // never sends: the view never showed the commit and the position it
                            // reports stayed pinned at the transaction's start (#319).
                            self.xa_committed(reader, &xid, xa)?;
                        }
                        self.end_txn(pos);
                    }
                    None if commit => {
                        let before = self.end_txn(pos).to_position();
                        // Its prepared body is one the consumed set cannot name (this run never
                        // read it): the stream anchors on file and position from here (a GTID
                        // dump on that set would re-send the body on every connect).
                        self.xa_gap_no_gtid_dump = true;
                        if self.stream_by_gtid && self.xa_orphan_rollback {
                            // The dump's own artifact, not a failover: the server does not
                            // redeliver the body of a transaction it logged prepared before
                            // this connect, so over a GTID dump the COMMIT alone can reach a
                            // run that never saw the PREPARE. Answer with a position re-read,
                            // not with rebuilds: the saved position never passes an open XA
                            // PREPARE (the pins hold it), so from there the PREPARE comes back
                            // and this commit is attributed — no view is rebuilt, the rows are
                            // fed as the transaction's own. The sticky flag above keeps the set
                            // off every later save and dump. (Cost note: one extra reconnect,
                            // once per run; the second orphan keeps the rebuild rule.)
                            info!(%xid, "an XA COMMIT arrived without its prepared transaction over a GTID dump; re-reading the stream by position");
                            self.xa_orphan_rollback = false;
                            self.boundary = self.persisted.clone();
                            self.xa_orphan_reconnect = true;
                            return Ok(());
                        }
                        // Prepared before the position we resumed from (positions are never
                        // saved past an open XA PREPARE unless it stayed unresolved for longer
                        // than XA_PIN_MAX): its rows are unknown here. They became visible to
                        // a read only at this commit — after the run's start snapshot — so
                        // the same whole-view refresh `accumulate::mark_all` gives the #167
                        // gap window is exact: `refresh` reads the source once and applies it
                        // in place (the Global and the unit branches). An incremental view
                        // never falls back to a rebuild here; a `Mode::Full` view still
                        // rebuilds, which is what a full mode is by definition.
                        // Cold path (one unknown commit): nothing added per binlog event, no
                        // allocation on the hot path; one counter add per view per commit.
                        warn!(%xid, "XA COMMIT for a transaction prepared before this run; refreshing all views");
                        for s in self.slots.iter_mut() {
                            for (d, since) in s
                                .live
                                .iter_mut()
                                .map(|l| (&mut l.dirty, &mut l.since))
                                .chain(s.next.iter_mut().map(|n| (&mut n.dirty, &mut n.since)))
                            {
                                d.all = true;
                                since.get_or_insert_with(|| before.clone());
                            }
                            // Once per commit for this view (the tally folds into /stats at
                            // the next flush), not per live+next buffer, never per event.
                            if let Some(l) = s.live.as_mut() {
                                l.dirty.tally.xa_unknown_commits += 1;
                            }
                        }
                        self.first_dirty.get_or_insert_with(Instant::now);
                    }
                    None => {
                        self.end_txn(pos);
                    }
                }
                self.persist_needed = true;
                self.after_boundary();
            }
            Item::Commit { pos } => {
                self.end_txn(pos);
                // One-phase XA commits like a normal transaction; its number moved into the
                // `XaTxn` at XA START, so it joins the consumed set here (#319: dropped with the
                // `XaTxn`, the fence did not wait for this commit either).
                if let Some((_, xa)) = self.xa_current.take() {
                    if let Some(g) = xa.gtid {
                        self.consume_gtid(&g);
                    }
                }
                // #853: the save is armed by a transaction that carries something a view can
                // see, not by every transaction that is not our own bookkeeping: with several
                // instances on one server the other's status-row save is foreign to us (its
                // schema is not ours), and arming on it alone made each instance answer the
                // other's save with a save of its own, one transaction per interval and
                // instance, forever. A transaction that moved the position over nothing a view
                // reads is saved by the idle cadence of `Engine::idle_save_interval` instead.
                self.persist_needed |= {
                    let foreign = std::mem::take(&mut self.txn_foreign);
                    let seen = std::mem::take(&mut self.txn_view_seen);
                    foreign && seen
                };
                self.after_boundary();
            }
            Item::Statement { schema, query, pos } => {
                self.note_statement_dml(&schema, &query, &pos);
                let before = self.end_txn(pos).to_position();
                self.txn_foreign = false;
                self.txn_view_seen = false;
                let effects = crate::ddl::statement_effects(&query, &schema);
                let tables = effects.tables;
                // Two of the six flags decide what a statement means here. A source that logs no
                // DDL in its stream (`SourceCaps::ddl_in_stream`) has nothing to reconcile a
                // layout against — its per-flush catalog re-check is where a change of shape is
                // found — and one whose emptied table arrives as a message of its own
                // (`SourceCaps::truncate_logged`) is never asked the keyword, because its
                // statements never name it. This family logs both as QUERY events, so both flags
                // read `true` and the arm runs exactly as it did; neither is read per row event.
                // (This is the flag's only reader, and its one meaning: the statement question. The
                // PostgreSQL family answers `false` because its `TRUNCATE` is a pgoutput message —
                // `PgItem::Truncate`, which that family's arm reads — and whether the message
                // arrives at all is the publication's fact, refused at connect by the pre-flight's
                // publication check, never something this flag carries.)
                if !tables.is_empty() && self.caps.ddl_in_stream {
                    tracing::trace!(%query, "statement affects tables {tables:?}");
                    // C-01 (#7): a DDL boundary — a layout reconciled against the
                    // old catalog must never be applied to the new one; the next
                    // TABLE_MAP reconciles against the new catalog. A `(db, "*")`
                    // effect (a dropped or unanalysable database) drops the memo
                    // entirely, the way `on_tables_changed` clears the catalog.
                    for t in &tables {
                        if t.1 == "*" {
                            reader.forget_all_image_maps();
                            break;
                        }
                        reader.forget_image_maps(t);
                    }
                    on_heap(|| self.on_tables_changed(&tables, effects.rows_kept, &before)).await?;
                    if self.caps.truncate_logged
                        && first_keyword(&query).eq_ignore_ascii_case("TRUNCATE")
                    {
                        self.on_view_table_lost(&tables, &before, "truncated");
                    } else if !effects.dropped.is_empty() {
                        // Only removed tables: `DROP INDEX … ON t` names `t` but leaves it.
                        self.on_view_table_lost(&effects.dropped, &before, "dropped");
                    }
                }
                // #853 (#901's design), #982: a statement arms the position save only when its
                // re-plan reaches a view. `on_tables_changed` raises `txn_view_seen` exactly when
                // its `todo` is non-empty (a live, building or wanted view reads a table the
                // statement names), so the save's arm and the rebuild's trigger are one decision.
                // A statement over nothing a view reads arms nothing: on a shared server that is
                // every neighbor's setup, its view builds' CREATE / RENAME / DROP and its DROP
                // DATABASE, and the unconditional arm made an idle engine save once per persist
                // interval for as long as they ran (#982). The two reasons that arm gave:
                //
                // 1. "A correct resume needs the position saved past every DDL." Not past one no
                //    view reads. A restart resumes from the saved cursor and reads the statement
                //    again through this same arm: `note_statement_dml` passes over it (not DML),
                //    `forget_image_maps` and `on_tables_changed` only drop caches of the tables
                //    it names (image maps, catalog entries, read-ahead marks, shapes), `todo` is
                //    empty again, so nothing is re-planned and nothing armed, and
                //    `on_view_table_lost` finds no view's table among them. The re-read changes
                //    nothing; the row passes the statement with the next save a view's change
                //    arms, or with the idle backstop (`idle_save_interval`).
                //    `idle::reg_idle_neighbor_ddl_resume_is_idempotent` kills an engine that
                //    has not saved past such a statement and checks the restart: it re-reads it,
                //    saves for none, leaves the view as it was and logs no WARN or ERROR.
                // 2. "The visibility fence tests wait to be saved past DDL markers." Their markers
                //    are rows of `t`, which their view reads (`marker`, `save_past_marker` in
                //    tests/visibility.rs), and the held saves of tests/chaos_recovery.rs are armed
                //    by a one-row burst on a table every view reads; each wait logs how long its
                //    save took. A statement over a table a view reads still arms the save and
                //    re-plans as before (the ALTER on `t` of `visibility_ddl_drain_is_fenced`).
                //
                // Cost (per DDL Item::Statement/QUERY event, never per row). K = tables.len(),
                // M = raw parsed names before dedup (bounded by the tokens produced, including
                // executable comments), A = readahead.len(), and
                // V = slots.len(). For slot v, W_v = wanted.len(); T_v/C_v bound either its live
                // or next plan's tables/cascades. The common prefix is note_statement_dml
                // (stream.rs:2800; DDL only borrows the first keyword), end_txn (stream.rs:2832;
                // Cursor::from_position, dedup::Core::commit/Stage::commit and to_position at
                // source/mod.rs:133,164, dedup/mod.rs:788 and dedup/stage.rs:200 clone file-name
                // Strings; GTID or expired-prepare handling can allocate), and
                // statement_effects (ddl.rs:54,129). The last tokenizes the text (and executable
                // comments recursively, depth <=4; word Strings move into Tok), scans once, and
                // dedups in O(M^2); it allocates token/Tok and parser/result Vecs, one uppercase
                // keyword per sub-statement and two Strings per parsed name (dedup moves those
                // Strings). fallback (ddl.rs:172) allocates its keyword/schema/"*" Strings;
                // statement-format DML additionally allocates in
                // note_statement_dml (keyword/table/schema Strings and its map entry).
                //
                // Empty tables or !ddl_in_stream skips the image-map/on_tables_changed/lost-table
                // blocks. Otherwise on_heap (engine/mod.rs:80) allocates one boxed future; the
                // image-map loop (binlog/stream.rs:897,905) does <=K removes or one clear.
                // on_tables_changed (routes.rs:427) clears shapes/catalog in O(S+Cat) (their
                // capacities), dropping entries without a query or new allocation, then:
                //   * readahead filter/retain (routes.rs:451-457): O(A*K); clean <=A, one Vec
                //     allocation and two String clones per clean entry (owned keys outlive retain).
                //   * slots/wanted/plans (routes.rs:467-497): at most
                //     O(K * sum_v(2*W_v + 2*(T_v+C_v))) comparisons, because every hit scans K
                //     statement tables, wanted is scanned at most twice per slot (the error/waiting
                //     fast path and the affected test), and each live/next plan scans its tables
                //     and cascades. The own_defs check adds one K. todo allocates one Vec with
                //     <=V entries.
                //     For an affected view, tables.iter().all is nested in slots.iter().any;
                //     with R_o=o.retired.len(), slot_uses (startup.rs:1835) also scans that list,
                //     so the added worst case is O(Affected*K*(V+sum_o R_o)), Affected <=V
                //     (<=O(V*K*V*(1+R)), R=max R_o). base_name (target/mod.rs:571) borrows.
                //     hit_parts borrows the cascade parent fields: zero cascade-parent String
                //     clones (the old temporary TableRef's two Strings are removed).
                //
                // The scan bound ends at todo. For each entry (<=V), the existing affected-view
                // branch is additional: swap_in_place (build.rs:356) may scan V slots in idx_of
                // (startup.rs:1319), clone held TableRef keys and deep TableInfo values
                // (build.rs:387-398), and may flush (flush_dedup, flush.rs:968; due jobs can
                // issue source/target SQL), fence (fence.rs:752), parse_and_plan (plan.rs:93;
                // catalog queries on misses), and catalog_head (plan.rs:489; current_position
                // query), then rebuild_routes (routes.rs:116), which rebuilds
                // route/need/core_reads maps over all V slots per call. Otherwise stale_from
                // (build.rs:476) scans H_v=table_heads.len() and clones its initial Position plus a table-head Position
                // for each improvement; schedule_replan_at (plan.rs:457) may find the slot in V,
                // clone one since Position and allocate a replan entry. DROP/TRUNCATE may call
                // on_view_table_lost even with empty todo (build.rs:497): view_table_hits
                // (build.rs:531) scans V slots, each live target list G_v=targets.len() and K
                // tables, and allocates a result Vec, one name String and optionally one Position
                // String per hit. Swap/replan calls are per todo entry; lost-table hits are per
                // statement, so a view can occur in both paths. The SQL is the existing flush,
                // catalog and fence work just named, never work added by the unchanged arm.
                // after_boundary (lag.rs:1208-1226) is not DDL-only. Its direct callers are
                // MySQL Item::Commit (XID/COMMIT and one-phase XA) at stream.rs:2561,
                // Item::XaPrepare at :2451, Item::XaEnd at :2537, Item::Statement at :2732,
                // Item::Incident at :2745 and a moved heartbeat at :2784; PostgreSQL
                // PgItem::Commit at :1518; and flush.rs:942. Begin/Gtid/XaStart/Rows do not
                // call it directly, but COMMIT/XID does, so these walks can run once per
                // transaction as well as on statement, incident, heartbeat and flush boundaries.
                //
                // Let V = slots.len(). The first pass visits each live version once. For live
                // version v, A_v = dirty.images.len() (one set per alias, sized by
                // ViewDirty::for_aliases at accumulate.rs:428-435, so plan-bounded):
                // dirty.images.iter().all (lag.rs:1213) checks at most A_v sets with O(1)
                // is_empty calls, short-circuits, never visits pending keys, and allocates and
                // queries nothing. If recent is nonempty and all sets are empty, recent.prune
                // expires X heap entries and E images in O(X log H + E) local work at one Lookback.
                // Each nonzero totals adjustment adds O(1) local work + O(D) ancestor updates for
                // D = the view's plan-fixed UNION nesting depth, with no allocation. A UNION root's
                // unexpired prune instead makes at most B O(1) frontier checks, where B is the
                // synthetic root plus its plan-fixed UNION arms (nested arms included), not H_v.
                // Prune allocates nothing and issues no query; expired entries drop their owned
                // image keys (each entry dropped once).
                //
                // Unless defs_dirty, pending_floors_of(.., false) clones the boundary and
                // floor_pins_of walks the V slots, one flag per pin and one flag and one mode-tag
                // compare per live version saying whether the engine's floor counts its buffer
                // (engine_floor_skips; the views' floor is the same walk's other minimum, a
                // borrowed Cow, no copy). With held =
                // false the two lookback pins (lag.rs:575,602) are skipped, so no
                // recent.floor walk runs. For each non-error live version, the l.lag loop
                // (lag.rs:584-600) visits L_v = lag.len() entries; lag is a BTreeMap keyed by
                // target name (mod.rs:164), so L_v <= G_v, the view's configured targets
                // (config-bounded, shed entries included), and no entry's key sets are walked.
                // The other pins add at most four per slot (stale_since, since, building_floor
                // and dedup.pinned: one map get, exec.rs:975-979, then an O(1) slot lookup,
                // dedup/mod.rs:472-476,1142-1150). There is no SQL query. With P pin visits
                // (P <= 4V + sum_v G_v), the walk makes O(V + sum_v G_v) Position compares.
                // pending_floors_of copies the boundary once into its result and lower_pos lowers
                // into that existing Position with clone_from, so an improving pin does not make a
                // fresh Position or file-name allocation once the result has sufficient capacity
                // (a first value or a longer file name can allocate). At most V owned positions can
                // also come from dedup.pinned; read, the initial floor and applied() are three fixed
                // copies. views_applied's raise copies into the position it holds
                // (Position::clone_from reuses the buffer: no allocation once it holds one). No
                // collection is allocated; the final bool take/OR has no query or allocation. Thus an unaffected DDL pays the text/dedup/cache work, the
                // O(K*(1+A+sum_v(...))) scan, the optional lost-table scan and this boundary
                // work; an affected DDL adds the nested product and the per-todo work above.
                // Per transaction (COMMIT/XID) the boundary work is O(sum_v (A_v + G_v + 4))
                // plan/config-bounded plus data-sized expired-entry lookback work and plan-bounded
                // UNION frontier and ancestor-propagation work; that prune is reported for its own
                // issue, not redesigned here.
                self.persist_needed |= std::mem::take(&mut self.txn_view_seen);
                self.after_boundary();
            }
            Item::Heartbeat => {
                self.on_heartbeat(reader);
            }
            Item::Incident { pos } => {
                // The event is a group of its own and no commit event follows it (`Item::Incident`),
                // so it ends the transaction its GTID opened. Left open, no flush would run until
                // another transaction arrives, and the rebuilds scheduled here would wait with it.
                let before = self.end_txn(pos.clone()).to_position();
                self.txn_foreign = false;
                self.persist_needed = true;
                self.on_incident(&before, &pos);
                self.after_boundary();
            }
            Item::Other => {}
        }
        Ok(())
    }

    /// What an idle-source heartbeat does to the engine, in either family.
    ///
    /// The server sends heartbeats only while it has nothing else to send. Between transactions,
    /// one moves the boundary to the reader's position: on an idle source the applied and saved
    /// position would stay in the previous file after a binlog rotation (also a server restart).
    /// Pending changes still hold the saved position back (`pending_floor`). Heartbeats are never
    /// queued (`Drained::push`), so the reader has read nothing past this one — and that is true
    /// of this family's beats too, which is why [PR S2j] hands them here rather than refusing them:
    /// the answer to a liveness signal cannot be an error, and the position this one proves is the
    /// reader's own, whichever stream it came from.
    ///
    /// Freshness (#522): the head is proven by position, after the move above. The server sent
    /// this heartbeat after every event it sent before it, and the engine handles it only once each
    /// of those was handed over (see `SourceClock::at_head`), so outside a transaction a boundary
    /// at the reader's position means the views were handed everything the source had. Asked before
    /// the move, a rotation (or any other event outside a transaction that leaves the boundary
    /// behind the reader) failed the proof for a heartbeat period, and the figure read the age of
    /// this heartbeat instead of 0: 1 s whenever a second boundary fell in between. Either way this
    /// is the last moment the server was known empty: a view with nothing read yet ages from here,
    /// not from the epoch. Cost: one position compare and one clock read per heartbeat, and nothing
    /// per event. A cursor is built only when the reader is somewhere else than the boundary: a
    /// PostgreSQL server sends a beat for every stretch of WAL it skips for this stream, so a beat
    /// that moved nothing has to cost nothing (`crate::pgsrc::stream`, `follow`, is where that
    /// family's reader decides whether one moves it).
    pub(super) fn on_heartbeat(&mut self, reader: &Reader) {
        let p = reader.position();
        if !self.boundary.is_at(p) && !self.in_txn && self.xa_current.is_none() {
            let read = Cursor::from_position(self.flavor, p);
            if read > self.boundary {
                self.boundary = read;
                self.dedup.boundary(p.clone(), Instant::now());
                self.persist_needed = true;
                self.after_boundary();
            }
        }
        self.clock.at_head = !self.in_txn && self.boundary.is_at(p);
        self.clock.head_ts = self.clock.now();
    }

    /// Review C-03: with `binlog_format=ROW` a QUERY event carries DDL and administrative
    /// statements only; a DML statement here was logged in statement format, because the
    /// executing session twisted its `binlog_format` (not our problem that server or user does
    /// twisting of session — owner). Its rows are not in the stream, so the views reading the
    /// table stay wrong and `ready` until they are rebuilt: the WARN is what tells the operator.
    /// One line per table per [`STMT_DML_LOG_INTERVAL`] with the count of the rest, and never
    /// the statement text — in statement format it carries the row values (F2 S-08). Row events
    /// never reach the caller's arm, so they pay nothing for this check; the rare statement
    /// event pays a keyword scan and a map entry.
    pub(super) fn note_statement_dml(&mut self, schema: &str, query: &str, pos: &Position) {
        let kw = first_keyword(query);
        if !["INSERT", "REPLACE", "UPDATE", "DELETE"]
            .iter()
            .any(|k| kw.eq_ignore_ascii_case(k))
        {
            return;
        }
        let kind = kw.to_ascii_uppercase();
        let table = statement_target_table(query).unwrap_or_else(|| "*".to_owned());
        Metrics::add(&self.metrics.statement_events_ignored, 1);
        let now = Instant::now();
        let e = self
            .stmt_dml_last
            .entry((schema.to_owned(), table))
            .or_insert((None, 0));
        let Some(count) = stmt_dml_gate(e, now) else {
            return; // folded into the next line for this table
        };
        warn!(
            kind = %kind,
            schema = %schema,
            at = %pos,
            count,
            "DML logged in statement format: its rows never reach the stream, the views \
             reading the table stay stale until they are rebuilt"
        );
    }

    /// A transaction boundary at `pos`; returns the previous one (a cursor: the commit arm drops
    /// it, so no position is copied out for nothing). TABLE_MAP ids are re-sent for every
    /// transaction, so they are forgotten here.
    pub(super) fn end_txn(&mut self, pos: Position) -> Cursor {
        self.in_txn = false;
        // The commit arrived: the whole transaction was read (the stream is sequential), so
        // its number joins the consumed set — once per transaction. A known source id costs
        // O(log K) borrowed lookup + O(log I) search + O(1) merge in `mysql::merge_interval`; the
        // tail moves in place, O(I), only when a gap opens (`Vec::insert`) or closes. Only a vacant
        // id allocates its key and first interval vector, apart from capacity growth (ruling 6).
        // An XA transaction's prepared body waits in its `XaTxn` until it is resolved instead.
        if let Some(g) = self.pending_gtid.take() {
            if self.in_xa_txn {
                if let Some((_, xa)) = self.xa_current.as_mut() {
                    if xa.gtid.is_none() {
                        xa.gtid = Some(g);
                    }
                }
            } else {
                self.consume_gtid(&g);
            }
        }
        self.in_xa_txn = false;
        self.table_ids.clear();
        let next = Cursor::from_position(self.flavor, &pos);
        self.dedup.boundary(pos, Instant::now());
        std::mem::replace(&mut self.boundary, next)
    }

    /// `g` joins the consumed set. A known key costs O(log K) borrowed lookup + O(log I) search +
    /// O(1) merge; the tail moves in place, O(I), only when a gap opens (`Vec::insert`) or closes.
    /// No vector rebuild or key allocation; only a vacant key allocates, apart from capacity growth
    /// (ruling 6).
    pub(super) fn consume_gtid(&mut self, g: &str) {
        // The set grows and both render caches go stale (flags only — the render itself waits for
        // a save or a fence to ask, never the event path; see [`ExecutedRenders::merge`]).
        self.executed_renders
            .merge(self.flavor, &mut self.executed, g);
    }

    /// C-01 (#7): a rows event whose image cannot be read at all (its width matches no
    /// layout this server logs, or its table's map was refused): the rows are not applied
    /// by guessed positions, so the views that read the table have lost that change and
    /// re-read their source instead — the whole-view refresh an unreadable image earns
    /// elsewhere. #321's [`crate::cascade::provable_omission`] answers the *provable* half
    /// of the same fact (an image omitting exactly the VIRTUAL columns) on the identity
    /// path: a counted `ViewDirty::short_image` plus `Cache::distrust`, throttled WARN;
    /// this is the unreadable half, where no layout explains the image at all (the two
    /// reasonings are follow-up #445), and the base-only image of a release not measured to
    /// write it (`source::refused_layout`, [`Self::event_refused`]; logged as ERROR, `level`).
    ///
    /// What it triggers, and what it does not: one decision per `(table, reconciled shape)`
    /// — a counted `image_refusals`, one throttled WARN, and the versions that read the
    /// table marked `rebuild`/`all` for their one re-read. The rows of every later refused
    /// event are still dropped (an image is never read by guessed positions), and that one
    /// re-read covers them: it reads the source as of the round that takes it, which already
    /// holds every change the dropped events carried. So a stream of short images of one
    /// table costs ONE decision, not one per rows event (R1, the owner's rules: nothing added
    /// per binlog event, an incremental view never falls back to a rebuild per event,
    /// warnings throttled). The latch is the reader's own — [`ImageRefusals`], keyed on the
    /// same `shape` the `TableMaps` memo carries — and [`ImageRefusals::release`] clears it
    /// when the round that owed the re-read begins, so a table *still* refusing after its
    /// views were re-read earns one more decision instead of being silently believed.
    ///
    /// The cases this path is for are the bounded ones: a DDL in flight, or rows replayed
    /// from before the catalog was read, put an image of the *other* side of the change next
    /// to a catalog that has moved; the next TABLE_MAP of the table reconciles it (the
    /// reader's `image_maps_reconciled` fast path) and the table leaves this path. A table
    /// permanently outside every layout is refused at plan time (`Dedup::layout_refusal`,
    /// [`crate::exec::Dedup::map_refusal`]) — that keeps such a plan off the path that reads
    /// images at all; it is not what bounds this path, because the refused table's rows
    /// events keep arriving whatever any plan decided, and any *other* view reading the same
    /// table would otherwise pay a WARN and a marking for each of them.
    pub(super) fn drop_unreadable(
        &mut self,
        reader: &Reader,
        key: &TableRef,
        why: &str,
        level: Level,
        since: &Position,
    ) {
        self.answer_unreadable(key, reader.image_map_shape(key), why, level, since);
    }

    /// [`Engine::drop_unreadable`] with the shape given, for the family whose rows are not named by a
    /// table id the reader's `TableMaps` memo knows: a pgoutput record is named by its relation's oid
    /// and its width is the catalog's ([`Engine::postgres_row_feed`]), so the latch's key comes from
    /// the item, not from the reader. One decision per `(table, shape)` either way — the answer, the
    /// throttled warning and the one marking of the readers that owe a re-read are the same code, and
    /// both families' unreadable images are refused, never read by guessed positions.
    pub(super) fn answer_unreadable(
        &mut self,
        key: &TableRef,
        shape: (u64, u64),
        why: &str,
        level: Level,
        since: &Position,
    ) {
        answer_refusal(
            &mut self.image_refusals,
            &mut self.slots,
            &self.metrics,
            &mut self.first_dirty,
            key,
            shape,
            why,
            level,
            since,
        );
    }

    /// C-01 (#7): the image layout of one rows event — the slot map of `key`'s table for this
    /// image's width, or `None` when the image is read by plain positions
    /// ([`ImageRead::Positional`]: the server never compacts the table's images, or this one
    /// is as wide as the catalog). `None` is main's path, #321's `carries` and counted short
    /// image included; a map is handed out only for an image the server compacted. An error —
    /// never a guess — when the width matches no layout a compacting server logs.
    pub(super) fn rows_image(
        reader: &Reader,
        key: &TableRef,
        rows: &[(Option<BinlogRow>, Option<BinlogRow>)],
    ) -> Result<Option<ImageMap>> {
        if rows.is_empty() {
            return Ok(None);
        }
        let width = rows
            .first()
            .and_then(|(b, a)| a.as_ref().or(b.as_ref()))
            .map_or(0, |r| r.len());
        match reader.image_map(key, width) {
            ImageRead::Positional => Ok(None),
            ImageRead::Mapped(m) => Ok(Some(m)),
            ImageRead::Refused => Err(anyhow!(
                "row images of `{}`.`{}` ({} columns) match no image layout this server logs \
                 (issue #7): refusing to read them by guessed positions; the catalog and the \
                 table's generated columns disagree — the view retries once they reconcile",
                key.0,
                key.1,
                width
            )),
        }
    }

    /// Asks the source its own time (`SELECT UNIX_TIMESTAMP()`), once, and keeps the difference
    /// to the local clock (review O-01, ruling 1): a view's lag is then source clock minus
    /// source clock, so an engine whose host clock is off by minutes still reports 0 for a view
    /// that is caught up, and a view that is behind shows the real distance. One statement per
    /// (re)connect and per housekeeping tick — never per event, and no new write anywhere. A
    /// failed question keeps the last offset: the figures ride the previous measurement until
    /// the next tick, which is what an idle source (lag 0 by construction) and a brief source
    /// hiccup both allow.
    pub(super) async fn refresh_source_clock(&mut self) {
        match self.src.source_clock().await {
            Ok(Some(src_now)) if src_now > 0 => {
                self.clock.offset = src_now - crate::metrics::unix_now() as i64;
                self.last_clock = Instant::now();
            }
            Ok(_) => {
                debug!("SELECT UNIX_TIMESTAMP() gave no answer; keeping the source clock offset")
            }
            Err(e) => {
                debug!("asking the source its clock failed: {e:#}; keeping the source clock offset")
            }
        }
    }

    /// Everything the XA transactions read but not resolved keep in memory: the open one plus every
    /// prepared one, loaded from the shared `xa` gauge's OWN atomic at this moment
    /// ([`crate::metrics::xa_held_gauge`], review R-7.2 / issue #599).
    ///
    /// This is deliberately not a pass over `xa_current` and `xa_pending` summing their `bytes`
    /// fields. Those records are each owner's share of the pot (and what returns the bytes at their
    /// `Drop`); the pot itself is the gauge, maintained by deltas on the charge and release paths.
    /// A second number computed from the first and *stored* somewhere is the shape #599 was filed
    /// against — one whose last writer can be the thread whose value went stale first, publishing
    /// bytes no transaction holds. There is no such store here: one atomic, one way in, one way out.
    /// Cost: one relaxed load. Callers are [`Self::xa_holds_more`] (through [`Self::xa_keep_rows`],
    /// once per rows event at most) and [`Self::shed_aged_xa_rows`].
    pub(super) fn xa_held(&self) -> u64 {
        crate::metrics::xa_held_gauge().held()
    }

    /// Whether one more rows event's images may be kept for the transaction being read: the pot plus
    /// this event's logged size, inside `Config::mem.xa_hold_bytes`.
    pub(super) fn xa_holds_more(&self, size: usize) -> bool {
        self.xa_held().saturating_add(size as u64) <= self.cfg.mem.xa_hold_bytes as u64
    }

    /// The keep gate of the XA hold ([`Self::on_item`], once per rows event: the unrouted arm or the
    /// routed one, never both). When the pot is full it asks for room the honest way first — a
    /// prepared transaction past `Config::xa_hold_wait` gives its kept rows up — and only then
    /// refuses, so a stuck `XA PREPARE` costs whole-view refreshes for its own tables and not for
    /// every table written while it stays unresolved.
    ///
    /// Asked only for a rows event of the XA transaction being read (`xa_current` is `Some`): both
    /// callers check that first, because an event outside one has nothing to keep — and an ask is
    /// not free of effects, it counts a refusal and may give an aged transaction's rows up, so an
    /// answer nobody uses must never be asked for (PR #588 round 5: the unrouted arm asked for every
    /// event, see its comment). Cost: one load of the pot per ask and, at a full pot, ONE prepared
    /// transaction looked at and one compare against `Config::xa_hold_wait`
    /// ([`XaPending::aged_victim`]) — never a pass over the prepared set, whose length nothing bounds
    /// (guard R3, PR #588 round 8) — and at most one transaction is given up per call (see
    /// [`Self::shed_aged_xa_rows`], which the housekeeping tick asks the same way for the
    /// source-gone-quiet case).
    pub(super) fn xa_keep_rows(&mut self, size: usize) -> bool {
        debug_assert!(
            self.xa_current.is_some(),
            "the XA keep gate is asked only for an event of the open XA transaction"
        );
        if self.xa_holds_more(size) {
            return true;
        }
        if self.shed_aged_xa_rows(true) == 0 {
            // The budget decision: this rows event's images were not kept. The kind's `decisions`
            // is the operator's number for "the pot is full and something is being refused"; the
            // per-unit tallies (`xa_rows_dropped`, `xa_txn_shed`) stay counters beside it.
            crate::metrics::xa_held_gauge().decide_n(1);
            return false;
        }
        self.xa_holds_more(size)
    }

    /// The XA hold's release (review R-01): the prepared transaction that has waited longest gives
    /// up its rows and the number of row images given up is returned, or `0` when nobody is given
    /// up. `for_new_event` says who asks: the keep gate of a rows event (`true`, which has just found
    /// there is no room and must be answered whether or not the hold reads as full — the gate stops
    /// the hold *at* the budget, so waiting for it to read exactly full would never shed anything), or
    /// the housekeeping tick (`false`, which acts only while at least half the budget is held, so a
    /// two-phase commit that simply takes its time keeps its rows and pays nothing at the commit). This is what takes the buffer back down when a
    /// transaction stays prepared: the keep gate stopped it growing, this empties the part of it
    /// that a party which may never return owns, and `Config::xa_hold_wait` is the deadline that
    /// makes the hold a bound and not a wait — the saved position still waits for the transaction
    /// (`save_floor_of`), so a crash replays it and its rows are fed properly then.
    ///
    /// Why the binlog reader does NOT wait for a prepared transaction, which this PR's plan allowed
    /// for up to `Config::xa_hold_wait`: pausing the reader cannot resolve one — its `XA COMMIT`
    /// reaches this run over the very stream that was just paused — so such a wait is a stall whose
    /// only end is its own timeout, and #265 made holding the shared reader for one party's backlog
    /// illegal (`never wait for the lagging target`, lv-super ruling 2026-11-29). The bound needs
    /// no stall to be a bound: nothing is kept past the budget at all, and what a stuck prepared
    /// transaction pays after its deadline is the same either way — one whole-view refresh per view
    /// that reads its tables.
    ///
    /// Cost (guard R3, PR #588 round 8, which found the shape this replaced): the two `0` conjuncts
    /// above are one field read and, on the tick's path only, one load of the pot. The decision
    /// itself is ONE prepared transaction looked at and one compare against
    /// `Config::xa_hold_wait`, whatever the prepared set holds ([`XaPending::aged_victim`]) — the
    /// age order is kept where its entries come and go, not recomputed here. What it costs to give
    /// somebody up is the pass over that one transaction's rows ([`XaPending::shed_victim`]),
    /// reached only when somebody is. The case that used to be the expensive one — nobody is old
    /// enough, which every rows event of the transaction being read met at a full pot — is now the
    /// cheapest: the set's first entry answers it and the call returns.
    pub(super) fn shed_aged_xa_rows(&mut self, for_new_event: bool) -> u64 {
        if self.xa_pending.is_empty()
            || (!for_new_event
                && self.xa_held().saturating_mul(2) < self.cfg.mem.xa_hold_bytes as u64)
        {
            return 0;
        }
        let Some((at, xid)) = self
            .xa_pending
            .aged_victim(Instant::now(), self.cfg.xa_hold_wait)
        else {
            return 0;
        };
        // The victim's name is copied on the path that gives something up (one `String`, once per
        // shed) and not on the one that gives up nothing, which returned above.
        let xid = xid.to_string();
        Metrics::add(&self.metrics.xa_txn_shed, 1);
        self.xa_pending.shed_victim(&self.metrics, at, &xid)
    }

    /// The rows of `key` were refused for the transaction being read: the XA hold had no room for
    /// them ([`Self::xa_keep_rows`]). Records the table for [`Engine::xa_committed`] and counts the
    /// images the bound cost. Cost: one counter add per refused rows event and one `HashSet` insert
    /// per (transaction, table), on the refused path only; one WARN per (transaction, table), so a
    /// transaction that keeps being refused for the same table says it once.
    fn xa_shed_table(&mut self, key: &TableRef, rows: u64) {
        let Some((xid, xa)) = self.xa_current.as_mut() else {
            return;
        };
        Metrics::add(&self.metrics.xa_rows_dropped, rows);
        crate::metrics::xa_held_gauge().decide_n(1);
        if xa.shed.insert(key.clone()) {
            warn!(%xid, schema = %key.0, table = %key.1, kept_bytes = xa.bytes.get(),
                budget = self.cfg.mem.xa_hold_bytes, wait = ?self.cfg.xa_hold_wait,
                "the rows the unresolved XA transactions keep are at their budget; this transaction's \
                 rows of the table are not kept, so every view that reads it takes one whole-view \
                 refresh at the commit (never a rebuild)");
        }
    }

    /// Periodic one-line activity summary, the keepalives of the connections the loop owns, the
    /// `lag_bytes_held` gauge, and the tick that gives a behind target's hold its END (see
    /// [`lag_retry_due`]: the bound is asked on this tick, not only when a flush happens to run for
    /// that view) and the same for a prepared transaction's kept XA rows (see
    /// [`Engine::shed_aged_xa_rows`], which is also what the keep gate of a rows event asks; the
    /// `xa` pot itself is never published from here — see the shared gauge at its call below).
    /// Leadership is not checked here any more (review A-06): the lock's own task beats
    /// its own session and this reads, for free, what that task published.
    pub(super) async fn housekeeping(&mut self) -> Result<()> {
        if self.last_stats.0.elapsed() >= Duration::from_secs(60) {
            let now = self.metrics.snapshot();
            let d = now.since(&self.last_stats.1);
            if d.events > 0 {
                debug!(
                    "last 60s: {} binlog events, {} rows ({} irrelevant), {} units refreshed ({} changed), +{}/-{} rows written, {} flushes",
                    d.events, d.rows_seen, d.rows_skipped, d.units_refreshed, d.units_changed, d.mv_rows_inserted, d.mv_rows_deleted, d.flushes
                );
            }
            self.last_stats = (Instant::now(), now);
        }
        // The query connection's ping, and its reconnect: due every `SRC_PING`, and at once when a
        // round trip gave the connection up after a silence (#542), so the loop replaces it on its
        // next turn. The same one clock read per turn as before.
        if self.src.ping_due() && self.src.ping().await.is_err() {
            self.heal_src().await;
        }
        // Freshness (review O-01): re-measure the source's clock on this cadence (one statement
        // per tick, next to the ping above, never per event), and hand the per-view counters to
        // the aggregator even when no flush has run — a view that stops advancing is exactly the
        // case that has nothing to flush, and its lag has to move (ruling 1: a held reader and a
        // stuck view show a growing number, not a stale-but-green one).
        if self.last_clock.elapsed() >= Duration::from_secs(30) {
            self.refresh_source_clock().await;
        }
        if self.last_publish.elapsed() >= Duration::from_secs(STATS_PUBLISH_INTERVAL) {
            self.last_publish = Instant::now();
            self.publish_stats();
        }
        // The leadership lock is no longer checked from here (review A-06): the lock's own task
        // beats its own session and publishes what it found, and this is the cheap read of that.
        // Once per housekeeping tick, never a round-trip on the metadata connection this loop
        // shares with the catalog and the position writes — and a replaced instance now learns it
        // within one beat instead of one minute, whether or not the metadata connection answers.
        if let LeaderState::Fenced(why) = &*self.leader_state.borrow() {
            bail!("fenced: {why}");
        }
        // What the targets that are behind are owed in total is REPORTED here (review R-01): the
        // gauge, the `lag_over_budget` counter and one warn per crossing. What acts on them is per
        // target, at the site that consumes one target's keys (`lag_end`, the executor hook
        // `exec::Dedup::lag_overflow`) — never a pause of the shared reader, which one behind
        // target may not cause. Cost (guard R3): one pass over the slots' lag entries per tick,
        // never per event, and it is this pass that publishes `lag_bytes_held`.
        //
        // The same tick is what gives the hold its END in the one maintenance mode that has no
        // other driver for it. `retry_lag` is reached from `refresh_live`, i.e. only while a flush
        // runs for that view, so in the sequential mode (`LAZYVIEW_SUPERVISOR=off`) a view that goes
        // quiet while one of its targets is unreachable never asks the bound again: the kept keys
        // stay, the floor goes on holding the saved position at them, and the bound that must not be
        // "a wait on a party that may never return" becomes one. Measured on `232c834`: the last
        // target of `chaos_tgt_lag_never_returns_sheds_one_target` was still undecided at the
        // scenario's timeout (`due=None ticks=0`) with 7232 B held. The supervised mode is NOT
        // driven from here: its retries are claimed by `lag_service`, which is what keeps the one
        // retry per (view, target) that #391 restored, and a second driver starting `retry_lag`
        // beside a claim is exactly the double retry that fix removed. Only entries whose own retry
        // time has come drive it, so `retry_at` stays the throttle, and a healthy instance runs no
        // round-trip here at all. The decisions still come only from `lag_end`, after that target's
        // own catch-up was attempted and failed (never before).
        if self.sup.is_none() {
            for i in lag_retry_due(Instant::now(), &self.slots) {
                self.retry_lag(i).await;
            }
        }
        // The gauge says HOW MUCH a behind target is owed; this says WHO. The two are the same rows
        // (`lag_holder_rows`), so a residual is attributable by construction: one debug line per
        // holder on this tick's cadence (the same one the activity summary uses), never per event and
        // never per flush, and nothing at all on an instance with nobody behind. Three families print,
        // because the gauge counts three: an entry in its version's lag map, the group a DETACHED
        // catch-up took out of that map (`held_at=Claim` — the family that made run 3 of issue #335
        // read "10 432 B held, 8 288 B named"), and a finished claim waiting for its fold. Each line
        // also says what the bound already said about that entry (`shed`) and whether what it owes is
        // the whole view (`owed_whole_view`), which is the difference between "a retry driver stopped
        // driving it" and "the fill cannot land". Measured: the residual that cost a run to diagnose by
        // hand is one grep for this line.
        // A prepared transaction past `Config::xa_hold_wait` with the pot full gives its rows up here
        // — one of the two places that takes the pot back down (the other is the keep gate of a rows
        // event). The same ONE question the rows event asks, once per tick and never per binlog
        // event (review R-01, the XA bound; guard R3 of PR #588 round 8 made it one question rather
        // than a pass over the prepared set). The tick is also what ends the hold when the source
        // goes quiet: with no rows events arriving there is no keep gate to ask, and a stuck
        // `XA PREPARE` would otherwise sit on its rows for the rest of the run. What the pot holds is
        // NOT published from here: the `xa` kind's
        // `held` is its own atomic, loaded by the endpoint as it renders (review R-7.2 / #599), so this
        // tick has no gauge to keep up to date and no chance to publish a stale one.
        self.shed_aged_xa_rows(false);
        let holders = self.lag_holder_rows();
        let held: usize = holders.iter().map(|h| h.bytes).sum();
        Metrics::set(&self.metrics.gauges.lag_bytes_held, held as u64);
        let (logged_n, logged_sum, logged_at) = self.lag_holders_logged;
        let due = holders.len() != logged_n
            || held != logged_sum
            || logged_at.elapsed() >= Duration::from_secs(1);
        if due {
            for h in &holders {
                debug!(view = %h.view, target = %h.target, held_bytes = h.bytes,
                    held_at = ?h.at, behind_for = ?h.behind_for,
                    budget = self.cfg.mem.lag_target_bytes, hold_max = ?self.cfg.lag_hold_max,
                    shed = h.shed, owed_whole_view = h.owed_whole_view,
                    "lag hold: this behind target still keeps keys");
            }
            self.lag_holders_logged = (holders.len(), held, Instant::now());
        }
        match self.lag_over_budget() {
            Some(held) if !self.lag_budget_warned => self.report_lag_over_budget(held),
            Some(_) => {}
            None => self.lag_budget_warned = false,
        }
        // And when the position itself has stopped, what stopped it (the one pass per second this
        // is gated to, never per tick).
        self.report_floor_stall();
        Ok(())
    }

    /// What a row event of the routed table means before any row is read: an `Any` route marks
    /// its version stale, and a route of a table a kept hop answer depends on (`RouteT::hops`)
    /// tells that version's answers they are stale (#330). Called once per rows event, ahead of
    /// every way its rows may go (fed, staged for XA, refused as unreadable or short): a version
    /// without hops pays one flag test per route.
    ///
    /// Cost (guard R3): one scan of this table's `route` slice per rows event, bounded by the
    /// views reading that table (O(routes of this table)). The slice is the `TableRef` entry of
    /// `Engine::routes`, rebuilt in `routes.rs` when definitions or plans change; it contains no
    /// views on other tables. Each `Any` or hop route does one version lookup (`version_parts`, one
    /// slot index and Option read) and, for a UNION, at most one branch-buffer grow per analyzer
    /// branch. A hop route pays O(1) to mark its version's answers stale. Ordinary incremental
    /// routes use O(1) reason marking (Copy enum + u64 bit OR). No row collection is walked or
    /// allocated here; `first_dirty` reads the clock only while it is unset. `since.clone()`
    /// allocates only when that version has no position yet, at most one Position per visited
    /// route; no SQL is issued here.
    pub(super) fn mark_any(&mut self, route: &[RouteT], since: &Position) {
        for (_, r) in route_scan(route) {
            if !r.hops && r.kind != RouteKind::Any {
                continue;
            }
            if let Some((plan, d, s, recent)) = self.version_parts(*r) {
                if r.hops {
                    recent.chain_changed();
                }
                if r.kind != RouteKind::Any {
                    continue;
                }
                if let Some(branches) = &plan.branches {
                    // UNION routes are branch-scoped at construction. This defensive arm is only
                    // for a non-row event with no branch coordinate: answer it with branch-local
                    // refreshes, never by setting the synthetic plan's whole-view rebuild flag.
                    for (b, bp) in branches.plans.iter().enumerate() {
                        let bd = d.branch_mut(b, bp.aliases.len());
                        if bp.is_incremental() || matches!(bp.mode, Mode::Global) {
                            bd.mark_all_with_reason(
                                RebuildReason::UntracedChange,
                                Self::rebuild_table_for_route(r.kind, r.table),
                            );
                        } else {
                            bd.all = true;
                        }
                    }
                } else if plan.is_incremental() {
                    // Cost (guard R3): reason and fixed-size table coordinate are O(1) (Copy
                    // values + one bit OR), with zero allocation, query, or collection walk.
                    d.mark_rebuild_at(
                        RebuildReason::UntracedChange,
                        Self::rebuild_table_for_route(r.kind, r.table),
                    );
                } else {
                    d.all = true;
                }
                s.get_or_insert_with(|| since.clone());
            }
        }
        self.first_dirty.get_or_insert_with(Instant::now);
    }

    /// The source coordinate carried by a route, without looking up table names or scanning the
    /// plan. Cost: O(1), one fixed-size enum value and no allocation.
    fn rebuild_table_for_route(kind: RouteKind, table: u16) -> RebuildTable {
        let index = |i: usize| u16::try_from(i).unwrap_or(u16::MAX);
        match kind {
            RouteKind::Alias(ai) => RebuildTable::Alias(index(ai)),
            RouteKind::UnionAlias(_, ai) | RouteKind::UnionGlobal(_, ai) => {
                RebuildTable::Alias(index(ai))
            }
            RouteKind::Cascade(ci) => RebuildTable::CascadeParent(index(ci)),
            RouteKind::UnionCascade(_, ci) => RebuildTable::CascadeParent(index(ci)),
            RouteKind::MapChild(ci) => RebuildTable::CascadeChild(index(ci)),
            RouteKind::UnionMapChild(_, ci) => RebuildTable::CascadeChild(index(ci)),
            RouteKind::Any if table != u16::MAX => RebuildTable::Plan(table),
            RouteKind::All(ti) => RebuildTable::Plan(index(ti)),
            RouteKind::UnionFull(_, ti) => RebuildTable::Plan(index(ti)),
            _ => RebuildTable::Unknown,
        }
    }

    /// Hot path: one decoded row fans out to every routed (view, version, alias). `since` is
    /// where a replay re-reads the row (the start of its transaction).
    ///
    /// Cost (guard R3): one scan of this table's `route` slice per rows event to classify the blind
    /// routes (two map lookups per cascade/map route) into a reused scratch vector, so no allocation
    /// once the longest route was seen, then O(rows × routes of this table) feed work: one version
    /// lookup and one feed per (row, route). The slice is the `TableRef` entry of `Engine::routes`,
    /// rebuilt in `routes.rs` when definitions or plans change; views on other tables are not in it.
    /// No source-row-sized vector is built. Dirty-set growth is limited to the branches actually
    /// fed, and each feed's key insertion is counted at its mutation site. Feed-specific work and
    /// row/key allocations are bounded by the accumulate cost notes. No SQL query is issued here;
    /// a position clone allocates only when a version first records a change, and no scheduled-replan
    /// or other buffered collection is walked by this wrapper.
    pub(super) fn feed_rows<'a, R: crate::accumulate::FeedRow<'a>>(
        &mut self,
        route: &[RouteT],
        rows: impl IntoIterator<Item = (Option<R>, Option<R>)>,
        image: Option<&ImageMap>,
        since: &Position,
    ) {
        let (mut seen, mut skipped) = (0u64, 0u64);
        // A live version whose cascade cache went into a core target it does not run (a re-plan
        // `sync` holds back, or a refusal still draining, see `rebuild_routes`): its kept child
        // rows are gone, so a cascaded or mapped child row cannot be resolved from the parent -
        // such a change marks the view for a rebuild instead (the rebuild reads the source and
        // seeds the map afresh) rather than being applied blind.
        let mut blind = std::mem::take(&mut self.feed_blind);
        blind.clear();
        blind.extend(route_scan(route).map(|(_, r)| {
            matches!(
                r.kind,
                RouteKind::Cascade(_)
                    | RouteKind::MapChild(_)
                    | RouteKind::UnionCascade(..)
                    | RouteKind::UnionMapChild(..)
            ) && self.cache_with_core(r.slot, r.next)
        }));
        for (before, after) in rows {
            // One wrap per side, at the top of the loop: from here the feeds see the row as the
            // core's image, whichever family it came from (`crate::accumulate::FeedRow`).
            let (before, after) = (before.map(|r| r.image()), after.map(|r| r.image()));
            seen += 1;
            for (ri, r) in route_scan(route) {
                let Some((plan, dirty, ver_since)) = self.version_of(*r) else {
                    continue;
                };
                let fed = match r.kind {
                    RouteKind::Alias(a) => feed_with_image(plan, a, dirty, before, after, image),
                    RouteKind::Cascade(c) => {
                        if let Some(gap_until) = dirty.cache.gap_until.clone() {
                            let gap = since < &gap_until;
                            dirty.cache.gap = gap;
                            if !gap {
                                dirty.cache.gap_until = None;
                            }
                        }
                        if !blind[ri] {
                            feed_cascade_with_image(plan, c, dirty, before, after, image)
                        } else {
                            // Cost (guard R3): reason and fixed-size table coordinate are O(1)
                            // (Copy values + one bit OR), with zero allocation or collection walk.
                            dirty.mark_rebuild_at(
                                RebuildReason::BlindCascadeRoute,
                                Self::rebuild_table_for_route(r.kind, r.table),
                            );
                            ver_since.get_or_insert_with(|| since.clone());
                            Fed::Recorded
                        }
                    }
                    RouteKind::MapChild(c) => {
                        if !blind[ri] {
                            feed_map_with_image(plan, c, dirty, before, after, image)
                        } else {
                            // Cost (guard R3): reason and fixed-size table coordinate are O(1)
                            // (Copy values + one bit OR), with zero allocation or collection walk.
                            dirty.mark_rebuild_at(
                                RebuildReason::BlindCascadeRoute,
                                Self::rebuild_table_for_route(r.kind, r.table),
                            );
                            ver_since.get_or_insert_with(|| since.clone());
                            Fed::Recorded
                        }
                    }
                    RouteKind::All(ti) => match (before, after, &plan.table_columns[ti]) {
                        (Some(b), Some(a), Some(cols)) if !columns_changed(b, a, cols, image) => {
                            Fed::Skipped
                        }
                        _ => {
                            dirty.all = true;
                            Fed::Recorded
                        }
                    },
                    RouteKind::UnionAlias(b, a) => {
                        let bp = &plan
                            .branches
                            .as_ref()
                            .expect("UNION route without branches")
                            .plans[b];
                        feed_with_image(
                            bp,
                            a,
                            dirty.branch_mut(b, bp.aliases.len()),
                            before,
                            after,
                            image,
                        )
                    }
                    RouteKind::UnionFull(b, ti) => {
                        let bp = &plan
                            .branches
                            .as_ref()
                            .expect("UNION route without branches")
                            .plans[b];
                        match (before, after, &bp.table_columns[ti]) {
                            (Some(b), Some(a), Some(cols))
                                if !columns_changed(b, a, cols, image) =>
                            {
                                Fed::Skipped
                            }
                            _ => {
                                dirty.branch_mut(b, 0).all = true;
                                Fed::Recorded
                            }
                        }
                    }
                    RouteKind::UnionGlobal(b, a) => {
                        let bp = &plan
                            .branches
                            .as_ref()
                            .expect("UNION route without branches")
                            .plans[b];
                        feed_with_image(
                            bp,
                            a,
                            dirty.branch_mut(b, bp.aliases.len()),
                            before,
                            after,
                            image,
                        )
                    }
                    RouteKind::UnionCascade(b, ci) => {
                        let bp = &plan
                            .branches
                            .as_ref()
                            .expect("UNION route without branches")
                            .plans[b];
                        let bd = dirty.branch_mut(b, bp.aliases.len());
                        if blind[ri] {
                            // The branch cache is missing, so this branch owes a fresh read of
                            // itself. It is not a reason to rebuild every UNION branch.
                            bd.mark_all_with_reason(
                                RebuildReason::BlindCascadeRoute,
                                Self::rebuild_table_for_route(r.kind, r.table),
                            );
                            ver_since.get_or_insert_with(|| since.clone());
                            Fed::Recorded
                        } else {
                            feed_cascade_with_image(bp, ci, bd, before, after, image)
                        }
                    }
                    RouteKind::UnionMapChild(b, ci) => {
                        let bp = &plan
                            .branches
                            .as_ref()
                            .expect("UNION route without branches")
                            .plans[b];
                        let bd = dirty.branch_mut(b, bp.aliases.len());
                        if blind[ri] {
                            bd.mark_all_with_reason(
                                RebuildReason::BlindCascadeRoute,
                                Self::rebuild_table_for_route(r.kind, r.table),
                            );
                            ver_since.get_or_insert_with(|| since.clone());
                            Fed::Recorded
                        } else {
                            feed_map_with_image(bp, ci, bd, before, after, image)
                        }
                    }
                    RouteKind::Any => continue,
                };
                dirty.tally.row(fed == Fed::Skipped);
                match fed {
                    Fed::Skipped => skipped += 1,
                    Fed::Recorded => {
                        ver_since.get_or_insert_with(|| since.clone());
                    }
                }
            }
        }
        self.feed_blind = blind;
        self.first_dirty.get_or_insert_with(Instant::now);
        Metrics::add(&self.metrics.rows_seen, seen);
        Metrics::add(&self.metrics.rows_skipped, skipped);
    }

    /// Hot path (review C-02): the event's own present-column bitmaps against the prefix this
    /// table's feeds read — a set precomputed with the routes, never with the event. Once per
    /// rows event, never per row, and no row decode: the two bitmaps are fields of the event
    /// header and the rows are not touched here (nor decoded more than they were). A full image
    /// — every column the event names is present, which is what `binlog_row_image=FULL` writes —
    /// costs the length compare plus one popcount of the bitmap's own bytes (one word for a
    /// table of up to 64 columns) per image side, and marks nothing. A non-rows event reads as
    /// covered; `reader.rows` has the saying there.
    pub(super) fn event_short(event: &Event, need: &TableNeed) -> bool {
        let Some(hi) = need.reads else {
            return false;
        };
        match event.read_data() {
            Ok(Some(EventData::RowsEvent(re))) => {
                let sides = [re.columns_before_image(), re.columns_after_image()];
                // Short when an image side the event writes does not carry the whole prefix. A
                // side it does not write (an insert has no before-image) is covered, and so is
                // one that carries every column up to the last one the feeds read.
                // C-01 (#7): a side whose absent columns are all ones a layout of this server
                // leaves out (generated columns) is that layout, which the reader's image map
                // reconciles: the feeds read it through the map, never by position. Asked only
                // of a side that misses part of the prefix, so a full image pays nothing more.
                sides.into_iter().any(|bits| {
                    bits.is_some_and(|b| {
                        !b.get(..=hi).is_some_and(|s| s.all())
                            && !need
                                .omittable
                                .as_ref()
                                .is_some_and(|om| b.iter_zeros().all(|i| om.get(i) == Some(&true)))
                    })
                })
            }
            _ => false,
        }
    }

    /// C-01 (#7): whether a short rows event ([`Self::event_short`]) is in the layout this
    /// release is not measured to write ([`TableNeed::refused`], `source::refused_layout`): an
    /// image side whose absent columns are exactly the ones that layout leaves out. Asked only of
    /// an event the guard already found short, so a full image pays nothing; one pass over the
    /// two bitmaps, no row decode.
    pub(super) fn event_refused(event: &Event, need: &TableNeed) -> bool {
        let Some(mask) = &need.refused else {
            return false;
        };
        match event.read_data() {
            Ok(Some(EventData::RowsEvent(re))) => {
                let sides = [re.columns_before_image(), re.columns_after_image()];
                sides
                    .into_iter()
                    .flatten()
                    .any(|b| absent_exactly(b.iter_zeros(), mask))
            }
            _ => false,
        }
    }

    /// Whether both images of a rows event carry every column the event names (review C-02).
    /// The rule for a table no view reads yet, where the prefix its feeds would need is not
    /// known: rows of anything less than a full image are not kept for a view defined inside an
    /// XA window, because a view of that table would read the compacted values by position.
    pub(super) fn image_full(event: &Event) -> bool {
        match event.read_data() {
            Ok(Some(EventData::RowsEvent(re))) => {
                let sides = [re.columns_before_image(), re.columns_after_image()];
                sides.into_iter().all(|bits| bits.is_none_or(|b| b.all()))
            }
            _ => true,
        }
    }

    /// Counted the short row event and warned (once per interval): review S-08 — kind, schema,
    /// table and binlog position only, never a row value. Takes the metrics rather than `&self`
    /// so the XA hold can count while it holds `xa_current` mutably.
    pub(super) fn count_short_image(
        metrics: &Metrics,
        key: &TableRef,
        kind: binlog::RowsKind,
        at: &Position,
    ) {
        Metrics::add(&metrics.short_row_images, 1);
        static LAST: AtomicU64 = AtomicU64::new(0);
        crate::accumulate::warn_throttled(&LAST, || {
            warn!(
                kind = rows_kind_name(kind),
                schema = %key.0,
                table = %key.1,
                at = %at,
                "a row image left out a column the reader needs by position \
                 (binlog_row_image is not FULL for the writing session, or the global value \
                 moved after start): such values are never applied; the views that read the \
                 table are refreshed from the source"
            );
        });
    }

    /// Review C-02: a rows event that left out a real column this table's feeds read. Its
    /// values are never applied (a compacted image is positional: the missing column shifts
    /// every value after it). Each version reading the table is answered the cheapest safe
    /// way: when the event names the unit keys of all its routes on this table — the unit
    /// columns present in both images — exactly those units are marked and the refresh reads
    /// their current rows from the source; otherwise the view is marked for one whole-view
    /// refresh (`accumulate::mark_all`, the #167 path: a refresh, not a rebuild). A version
    /// that follows a cascade route on this table is charged what the cascade feed charges an
    /// image it cannot read — the counted `ViewDirty::short_image()` and `Cache::distrust`, the
    /// #58 sites in accumulate.rs — because the guard above consumes the event and the feed
    /// never classifies the row itself. (The feed answers such an image with its streamed
    /// rebuild; the guard keeps its own #167 whole-view answer, main's.) Versions whose rows
    /// the dedup core's consumer takes always take the whole-view refresh: the consumer is
    /// copy-set code and cannot tell the compacted image from a full one.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn note_short_image(
        &mut self,
        reader: &Reader,
        table_id: u64,
        event: &Event,
        kind: binlog::RowsKind,
        key: &TableRef,
        need: &TableNeed,
        route: Option<&[RouteT]>,
        since: &Position,
    ) -> Result<()> {
        Self::count_short_image(&self.metrics, key, kind, since);
        if let Some(route) = route {
            // This table's route slice is fixed when routes are rebuilt. Short images are rare, but
            // even that rare path gets an explicit bound: no unbounded walk over routed views.
            const MAX_SHORT_IMAGE_ROUTES: usize = 4096;
            if route.len() > MAX_SHORT_IMAGE_ROUTES {
                bail!(
                    "short image has {} routes, over the plan-time bound {MAX_SHORT_IMAGE_ROUTES}",
                    route.len()
                );
            }
            let is_union = route
                .iter()
                .any(|r| self.plan_of(*r).is_some_and(|p| p.branches.is_some()));
            if is_union {
                // A short image cannot be decoded positionally for a branch plan. Mark only the
                // affected branch for a fresh branch read; a cascade or mapped child keeps its
                // own distrust fact as well. Never guess which unit the missing columns belonged
                // to and never turn this into a synthetic whole-UNION rebuild.
                for r in route {
                    let Some((plan, dirty, ver_since)) = self.version_of(*r) else {
                        continue;
                    };
                    let Some(branches) = &plan.branches else {
                        continue;
                    };
                    match r.kind {
                        RouteKind::UnionAlias(b, ai) | RouteKind::UnionGlobal(b, ai) => {
                            let bp = &branches.plans[b];
                            let bd = dirty.branch_mut(b, bp.aliases.len());
                            if bp.is_incremental() || matches!(bp.mode, Mode::Global) {
                                bd.mark_all_plan_with_reason(
                                    bp,
                                    RebuildReason::ShortImage,
                                    Self::rebuild_table_for_route(r.kind, r.table),
                                );
                            } else {
                                bd.mark_all(bp);
                            }
                        }
                        RouteKind::UnionFull(b, _) => {
                            dirty.branch_mut(b, 0).all = true;
                        }
                        RouteKind::UnionCascade(b, _) | RouteKind::UnionMapChild(b, _) => {
                            let bp = &branches.plans[b];
                            let bd = dirty.branch_mut(b, bp.aliases.len());
                            bd.short_image();
                            bd.cache.distrust = true;
                            if bp.is_incremental() || matches!(bp.mode, Mode::Global) {
                                bd.mark_all_with_reason(
                                    RebuildReason::ShortImage,
                                    Self::rebuild_table_for_route(r.kind, r.table),
                                );
                            } else {
                                bd.all = true;
                            }
                        }
                        _ => {
                            // No UNION route should reach this arm. If an old route does, keep
                            // the debt branch-local rather than rebuilding the synthetic plan.
                            for (b, bp) in branches.plans.iter().enumerate() {
                                let bd = dirty.branch_mut(b, bp.aliases.len());
                                if bp.is_incremental() || matches!(bp.mode, Mode::Global) {
                                    bd.mark_all_with_reason(
                                        RebuildReason::ShortImage,
                                        Self::rebuild_table_for_route(r.kind, r.table),
                                    );
                                } else {
                                    bd.all = true;
                                }
                            }
                        }
                    }
                    ver_since.get_or_insert_with(|| since.clone());
                }
                self.first_dirty.get_or_insert_with(Instant::now);
                return Ok(());
            }
        }
        // The event's own present-column bitmaps, copied out (the parse of the event does not
        // outlive the arm that reads it) with whether it writes that side at all. Rare path: an
        // image short of FULL only.
        let (sides, has_b, has_a) = match event.read_data() {
            Ok(Some(EventData::RowsEvent(re))) => (
                [
                    re.columns_before_image().map(|b| b.to_bitvec()),
                    re.columns_after_image().map(|b| b.to_bitvec()),
                ],
                matches!(kind, binlog::RowsKind::Update | binlog::RowsKind::Delete),
                matches!(kind, binlog::RowsKind::Update | binlog::RowsKind::Insert),
            ),
            _ => ([None, None], false, false),
        };
        let bits = |i: usize| sides[i].as_ref().map(|b| b.as_bitslice());
        // Whether every column of `cols` stands in each image side the event writes.
        let cols_ok = |cols: &[u16]| -> bool {
            [0, 1].into_iter().zip([has_b, has_a]).all(|(i, want)| {
                !want
                    || bits(i).is_some_and(|b| {
                        cols.iter().all(|&c| {
                            (c as usize) < b.len() && b.get(c as usize).is_some_and(|x| *x)
                        })
                    })
            })
        };
        // Marks the units one row change of the `Alias` feed touches, reading a unit column at
        // its place among the values the image carries (the caller proved those columns
        // arrived). Both sides of the row are always marked — refreshing a unit that did not
        // move costs one lookup the refresh makes anyway, missing one that did leaves the view
        // wrong — through the same three buckets as `accumulate::feed_with_image` (direct unit, partial
        // set, literal image) and in its order, without its change checks: a compacted image
        // cannot be trusted to say what changed.
        let mark_units = |plan: &ViewPlan,
                          ai: usize,
                          dirty: &mut ViewDirty,
                          cols: &[u16],
                          before: Option<&BinlogRow>,
                          after: Option<&BinlogRow>| {
            let a = &plan.aliases[ai];
            // Which bucket `feed` would mark for this alias, sized for the write here.
            enum Bucket {
                Units,
                Partial(usize),
                Images,
            }
            let bucket = if a.direct_unit.is_some() {
                Bucket::Units
            } else if let Some((set, _)) = plan.partial_of(ai) {
                Bucket::Partial(set)
            } else {
                Bucket::Images
            };
            for (row, side, want) in [(before, bits(0), has_b), (after, bits(1), has_a)] {
                let (Some(row), Some(side), true) = (row, side, want) else {
                    continue;
                };
                // A column's place among the values a compacted image carries: the number of
                // present columns below it.
                let key: Key = cols
                    .iter()
                    .map(|&c| {
                        let c = c as usize;
                        let at = side.get(..c).map_or(0, |s| s.count_ones());
                        Datum::from_binlog(row.as_ref(at), &a.table.columns[c])
                    })
                    .collect();
                match bucket {
                    Bucket::Units => dirty.mark(key),
                    Bucket::Partial(set) => {
                        let fresh = dirty.insert_partial(set, key);
                        dirty.tally.id(fresh);
                    }
                    Bucket::Images => {
                        let fresh = dirty.insert_image(ai, key);
                        dirty.tally.image(fresh);
                    }
                }
            }
        };
        if let Some(route) = route {
            let mut rows: Option<Vec<(Option<BinlogRow>, Option<BinlogRow>)>> = None;
            let mut done: Vec<(usize, bool)> = Vec::new();
            for r in route.iter() {
                if done.contains(&(r.slot, r.next)) {
                    continue;
                }
                done.push((r.slot, r.next));
                // Unit-wise when every route of this version on this table yields its unit
                // keys from the images; whole-view otherwise.
                let mut al: Vec<(usize, &[u16])> = Vec::new();
                let mut unitwise = true;
                // Whether this version answers this table through a cascade route: the parent
                // of a cascading FK, or a child whose rows the cascade map keeps. The caller
                // consumed the event here (`feed_rows` never runs for it), so the cascade feed
                // never gets to decide on this image — the whole-view refresh below is the
                // answer its own unreadable-image sites would have given it (the three
                // `ViewDirty::short_image` sites in accumulate.rs). That answer is owed here,
                // charge included. Computed before the scan below, which stops at the first
                // route that rules out unit-wise marking.
                let cascade = route.iter().any(|x| {
                    x.slot == r.slot
                        && x.next == r.next
                        && matches!(x.kind, RouteKind::Cascade(_) | RouteKind::MapChild(_))
                });
                for (i, x) in route.iter().enumerate() {
                    if x.slot != r.slot || x.next != r.next {
                        continue;
                    }
                    match x.kind {
                        RouteKind::Any => {}
                        RouteKind::Alias(ai) => {
                            let Some(cols) = need.units.get(i).and_then(|u| u.as_deref()) else {
                                unitwise = false;
                                break;
                            };
                            if !cols_ok(cols) {
                                unitwise = false;
                                break;
                            }
                            al.push((ai, cols));
                        }
                        _ => {
                            unitwise = false;
                            break;
                        }
                    }
                }
                let Some((plan, dirty, ver_since)) = self.version_of(*r) else {
                    continue;
                };
                if unitwise && plan.is_incremental() {
                    if rows.is_none() {
                        rows = Some(reader.decoded_rows(table_id, event)?.rows);
                    }
                    for (b, a) in rows.as_ref().expect("decoded once") {
                        for (ai, cols) in &al {
                            mark_units(plan, *ai, dirty, cols, b.as_ref(), a.as_ref());
                        }
                    }
                } else {
                    if plan.is_incremental() || matches!(plan.mode, Mode::Global) {
                        dirty.mark_all_plan_with_reason(
                            plan,
                            RebuildReason::ShortImage,
                            Self::rebuild_table_for_route(r.kind, r.table),
                        );
                    } else {
                        dirty.mark_all(plan);
                    }
                    if cascade {
                        // The map never classified this row either: same one count per view
                        // per flush and the same distrust the feed path charges a short image
                        // with (its answer is the streamed rebuild), so /stats tells the
                        // operator why the view keeps being answered as a whole.
                        dirty.short_image();
                        dirty.cache.distrust = true;
                    }
                }
                ver_since.get_or_insert_with(|| since.clone());
            }
        }
        for (slot, next, alias) in self.core_reads.get(key).cloned().unwrap_or_default() {
            // The core's consumer reads the image by position and cannot skip a short one:
            // the whole-view refresh for every version it runs.
            let Some((plan, dirty, ver_since)) = self.version_of(RouteT {
                slot,
                next,
                kind: RouteKind::Any,
                table: u16::MAX,
                hops: false,
            }) else {
                continue;
            };
            if plan.is_incremental() || matches!(plan.mode, Mode::Global) {
                dirty.mark_all_plan_with_reason(
                    plan,
                    RebuildReason::ShortImage,
                    RebuildTable::Alias(alias),
                );
            } else {
                dirty.mark_all(plan);
            }
            ver_since.get_or_insert_with(|| since.clone());
        }
        self.first_dirty.get_or_insert_with(Instant::now);
        Ok(())
    }

    /// Hot path, executor (a): the rows of a source table to the dedup core, whose consumer replaces the
    /// `RouteT` fan-out of live Dedup-route versions (same per-row work, no image kept). `origin`: the replay
    /// position of rows kept until now (an XA transaction's, at its XA COMMIT); `count`: no `RouteT` counted
    /// them in `rows_seen`.
    ///
    /// Cost (guard R3): per row, one core `row`/`row_at` call and one counter increment; the core's
    /// own row/kept collections are bounded by its target plan and pending-row budget, not by this
    /// wrapper. `core_events` runs once per feed call over the events that core produced, with O(1)
    /// definition/slot lookups per Unknown event and the reason marking below. No SQL query is
    /// issued by `feed_core` itself, and no scheduled-replan collection is walked.
    pub(super) fn feed_core<'a, R: crate::accumulate::FeedRow<'a>>(
        &mut self,
        s: &crate::dedup::Source,
        rows: impl IntoIterator<Item = (Option<R>, Option<R>)>,
        origin: Option<&Position>,
        count: bool,
    ) {
        let mut n = 0usize;
        for (b, a) in rows {
            let (b, a) = (b.map(|r| r.image()), a.map(|r| r.image()));
            match origin {
                Some(o) => self.dedup.core.row_at(o, s, b, a),
                None => self.dedup.core.row(s, b, a),
            }
            n += 1;
        }
        if count {
            Metrics::add(&self.metrics.rows_seen, n as u64);
        }
        self.dedup.note_rows(n);
        self.first_dirty.get_or_insert_with(Instant::now);
        self.core_events();
    }

    /// Exactly one authority writes a view: executor (a) while its live version runs with the
    /// plan its core target was registered under - including while a replace of equal shape
    /// waits for the queue to drain (`Dedup::plan_matches`: the running target reads the same
    /// way, unless its registered source reads another column layout, which drops the rows it
    /// skips). A refused plan, and a refused target still draining, leave the view to executor
    /// (b), which has their `RouteT`s.
    /// (b) hot path: `cache_with_core` asks this once per row event for each cascaded/mapped
    /// route, so the def's slot goes through the existing def→slot index (`idx_of`).
    pub(super) fn on_core(&self, def_id: u64) -> bool {
        let Some(i) = self.idx_of(def_id) else {
            return false;
        };
        match self.slots[i].live.as_ref().filter(|l| !l.frozen) {
            Some(l) => {
                l.plan.branches.is_none()
                    && !self.dedup.is_refused(def_id)
                    && self.dedup.plan_matches(def_id, &l.plan)
            }
            None => false,
        }
    }

    /// A held equal-shape replace (`Dedup::replacing`) may keep executor (a) while the table
    /// already logs another column count: true when every shape the core registered for
    /// `def_id` - each alias table, cascade parent and map child - is a positional prefix of
    /// the live plan's shape of the same table (an ALTER added columns after the reads, or
    /// dropped unread ones), so the registered positional reads still name the same columns
    /// of the new layout and the rows may be fed without the consumer's column-count skip.
    /// Anything else (a column moved or dropped inside a read) returns false: the caller
    /// marks the version shape-stale, executor (b) takes the rows and the view is rebuilt.
    pub(super) fn core_hold_prefix(&self, def_id: u64) -> bool {
        let (Some(e), Some(l)) = (
            self.dedup.entry(def_id),
            self.slots
                .iter()
                .find(|s| s.def_id == def_id)
                .and_then(|s| s.live.as_ref())
                .filter(|l| !l.frozen),
        ) else {
            return false;
        };
        if e.plan.table_columns != l.plan.table_columns
            || e.plan.aliases.len() != l.plan.aliases.len()
            || e.plan.cascades.len() != l.plan.cascades.len()
        {
            return false;
        }
        let prefix = |a: &[crate::catalog::Column], b: &[crate::catalog::Column]| -> bool {
            a.len() <= b.len() && a.iter().zip(b).all(|(x, y)| Self::same_column(x, y))
        };
        e.plan
            .aliases
            .iter()
            .zip(&l.plan.aliases)
            .all(|(x, y)| prefix(&x.table.columns, &y.table.columns))
            && e.plan.cascades.iter().zip(&l.plan.cascades).all(|(x, y)| {
                x.parent.schema == y.parent.schema
                    && x.parent.name == y.parent.name
                    && prefix(&x.parent.columns, &y.parent.columns)
                    && x.child_table.schema == y.child_table.schema
                    && x.child_table.name == y.child_table.name
                    && prefix(&x.child_table.columns, &y.child_table.columns)
            })
    }

    /// `true`: the live version of `slot` does not run the core target that holds its cascade
    /// cache (a refusal still drains the target), so executor (b) must not resolve cascaded or
    /// mapped child rows from a cache it no longer has.
    pub(super) fn cache_with_core(&self, slot: usize, next: bool) -> bool {
        if next {
            return false;
        }
        let Some(s) = self.slots.get(slot) else {
            return false;
        };
        match s.live.as_ref().filter(|l| !l.frozen) {
            Some(_) => self.dedup.entry(s.def_id).is_some() && !self.on_core(s.def_id),
            None => false,
        }
    }

    /// What the dedup core reported: changes with unknown ids take the documented safety net of their
    /// version (a rebuild, warned at most once a minute, guard R1 c). A cascade-cache gap cannot
    /// be reported yet: no cascade plan reaches the core (D-6T-cascades), the host's
    /// `CoreEvent::CascadeGap` handling lives in `tmp/out/lvs-step6/6t/cg-core-partial.patch`
    /// until cascade-gap-core moves map cascades onto the core.
    ///
    /// Cost (guard R3): once per feed call, one pass over the core's event list; D is the registered-definition
    /// count and V the slot count; per Unknown event: one O(D) def_of scan, at most two O(V) idx_of scans (the branch and on_core), at most one String clone - all pre-existing on main
    /// The changed reason marking itself is O(1) (Copy enum + u64 bit OR), with no allocation, query, or
    /// additional collection walk for the sidecar. The event bound is the core events produced by
    /// that feed, not the number of scheduled re-plans.
    pub(super) fn core_events(&mut self) {
        for ev in self.dedup.core.events() {
            // lazyview does not stage XA in the core (F7); other events have no host action.
            if let crate::dedup::CoreEvent::Unknown { target, why } = ev {
                let Some(i) = self.dedup.def_of(target).and_then(|id| self.idx_of(id)) else {
                    continue;
                };
                if !self.on_core(self.slots[i].def_id) {
                    // (b) is the authority: its own apply path reports unknown rows.
                    continue;
                }
                let Some(name) = self
                    .slots
                    .get(i)
                    .filter(|s| s.live.as_ref().is_some_and(|l| !l.frozen))
                    .map(|s| s.name.clone())
                else {
                    continue;
                };
                if let Some(l) = self.slots[i].live.as_mut().filter(|l| !l.frozen) {
                    // Cost (guard R3): this site is O(1) for the reason itself (Copy enum + u64
                    // bit OR), with zero allocation, query, or collection walk; the Unknown-event
                    // lookup/name bounds in the function cost note apply unchanged.
                    l.dirty.mark_rebuild(RebuildReason::CoreUnknown);
                    if l.since.is_none() {
                        let b = self.boundary.to_position();
                        l.since = Some(b);
                    }
                }
                crate::accumulate::warn_throttled(
                    &LAST_UNKNOWN,
                    || warn!(view = %name, why, "ids unknown, rebuilding the view"),
                );
            }
        }
    }
}

/// Placeholders per statement (the server limit is 65535).
pub(super) const MAX_FILTER_PARAMS: usize = 60_000;

/// The per-chunk key count of the bounded name read (see [`Engine::name_lookups`]): `query_chunk`
/// keys, but no more than the statement can carry — `MAX_FILTER_PARAMS` placeholders divided by the
/// columns per key (`cols`), so a `cols == 2` read chunks at `MAX_FILTER_PARAMS / 2` (not 2 × the
/// single-column limit), keeping one chunked `IN` per (view, route) per flush within the server cap.
/// `cols` of 0 (a route with no FK) or a `query_chunk` of 0 still yields at least 1.
pub(super) fn name_chunk_per(query_chunk: usize, cols: usize) -> usize {
    query_chunk.min(MAX_FILTER_PARAMS / cols.max(1)).max(1)
}

/// The rate limit of [`Engine::note_statement_dml`] for one (schema, table) entry: `Some(count)`
/// when a line is due, `count` being the events it reports (this one plus those folded since the
/// last line, which the entry forgets as it reports them), and `None` when the event is folded
/// into the next line for that table. `None` for the time of the last line means "none logged
/// yet", so the first event always logs and no arithmetic on the clock is needed to say so:
/// `now - STMT_DML_LOG_INTERVAL` panics when the result would fall before the monotonic clock's
/// origin — on Linux the boot, so a host up for less than the interval panicked on its first
/// statement-format DML (review C-03). Split out of the method so the unit test can drive it
/// without a live engine.
pub(super) fn stmt_dml_gate(slot: &mut (Option<Instant>, u64), now: Instant) -> Option<u64> {
    if let Some(last) = slot.0 {
        if now.duration_since(last) < STMT_DML_LOG_INTERVAL {
            slot.1 += 1; // folded into the next line for this table
            return None;
        }
    }
    let count = slot.1 + 1;
    slot.0 = Some(now);
    slot.1 = 0;
    Some(count)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::engine::build::tests::*;
    use crate::engine::slots::tests::*;
    use crate::engine::*;

    /// The drain queue keeps its byte total and the file of its oldest events in step with
    /// pushes and pops, stops at its bounds and at the end of the stream, and gives back its
    /// capacity once empty.
    #[test]
    pub(crate) fn drained_queue_accounting() {
        let mut d = Drained::new(crate::mem::MemoryBudget::fallback().drain_max_bytes);
        assert!(d.open() && !d.full() && d.file.is_none() && d.pop().is_none());
        d.push(
            Ok(Some(SourceItem::Mysql(Item::Heartbeat))),
            "binlog.000001",
        );
        assert!(
            d.file.is_none() && d.bytes == 0 && d.pop().is_none(),
            "heartbeats are not queued"
        );
        d.push(Ok(Some(SourceItem::Mysql(Item::Other))), "binlog.000001");
        d.push(Ok(Some(SourceItem::Mysql(Item::Other))), "binlog.000002");
        assert_eq!(
            d.file.as_deref(),
            Some("binlog.000001"),
            "the oldest event's file"
        );
        assert_eq!(d.bytes, 128);
        assert!(matches!(
            d.pop(),
            Some(Ok(Some(SourceItem::Mysql(Item::Other))))
        ));
        assert_eq!((d.bytes, d.file.as_deref()), (64, Some("binlog.000001")));
        assert!(d.pop().is_some());
        assert_eq!((d.bytes, d.file.as_deref()), (0, None));
        d.push(Ok(None), "binlog.000002");
        assert!(!d.open(), "nothing is read past the end of the stream");
        d.pop();
        for _ in 0..DRAIN_MAX_EVENTS {
            d.push(Ok(Some(SourceItem::Mysql(Item::Other))), "binlog.000003");
        }
        assert!(d.full() && !d.open());
        while d.pop().is_some() {}
        assert!(d.queue.capacity() <= DRAIN_KEEP_SLOTS && d.bytes == 0);
        // The byte bound acts on its own, and it is the value the queue was built with: past
        // 200 bytes this queue is full with four events (a test makes a budget any size).
        let mut d = Drained::new(200);
        for _ in 0..3 {
            d.push(Ok(Some(SourceItem::Mysql(Item::Other))), "binlog.000004");
        }
        assert!(d.open() && !d.full(), "192 of 200 bytes");
        d.push(Ok(Some(SourceItem::Mysql(Item::Other))), "binlog.000004");
        assert!(d.full() && !d.open(), "256 bytes is over the budget");
    }

    #[test]
    pub(crate) fn statement_keywords() {
        assert_eq!(first_keyword("  TRUNCATE t"), "TRUNCATE");
        assert_eq!(first_keyword("/* x */ drop table t"), "drop");
        assert_eq!(first_keyword("-- c\nDROP TABLE t"), "DROP");
        assert_eq!(first_keyword("/*!40000 DROP */"), "");
    }

    /// The statement-format DML warning is rate limited per (schema, table): the first event for
    /// a table logs at once — an entry that has never logged has no time to compare against,
    /// which is what keeps the clock off the path where subtracting the interval from `now` would
    /// panic below the clock's origin, a host up for less than the interval (review C-03) — and
    /// an event inside the interval folds into the line that follows it.
    #[test]
    pub(crate) fn the_first_statement_dml_line_logs_at_once() {
        let t0 = Instant::now();
        let mut slot = (None, 0u64); // a table never warned about
        assert_eq!(
            stmt_dml_gate(&mut slot, t0),
            Some(1),
            "the first event logs at once, whatever the host's uptime"
        );
        assert_eq!(slot, (Some(t0), 0), "the line stamps its table");
        assert_eq!(
            stmt_dml_gate(&mut slot, t0 + Duration::from_secs(59)),
            None,
            "an event inside the interval folds instead of logging"
        );
        assert_eq!(
            slot,
            (Some(t0), 1),
            "the folded event waits for the next line"
        );
        assert_eq!(
            stmt_dml_gate(&mut slot, t0 + STMT_DML_LOG_INTERVAL),
            Some(2),
            "the line that follows carries the folded event too"
        );
        assert_eq!(slot, (Some(t0 + STMT_DML_LOG_INTERVAL), 0));
        assert_eq!(
            stmt_dml_gate(&mut slot, t0 + STMT_DML_LOG_INTERVAL * 2),
            Some(1),
            "a quiet interval reports one event"
        );
    }

    /// C-01 (#7), guard R1: the answer to a refused row image is latched per
    /// `(table, reconciled shape)` — the engine's mirror of the reader's `TableMaps` memo. A
    /// stream of refused rows events of one table is ONE decision: one `image_refusals` count,
    /// one latch entry, one WARN line (its clock advances once), and the versions that read the
    /// table — as a source or as a cascade parent, live or building — marked for their one
    /// re-read. A view that does not read the table is not touched at all. The latch is not a
    /// way to stop owing the re-read: when the round that takes it begins (`release`), the next
    /// refused event is a new decision again, because the rows it drops are changes that fresh
    /// read did not see.
    #[test]
    pub(crate) fn a_stream_of_refused_row_images_is_one_decision_one_count_and_one_line() {
        use crate::analyze::CascadeRoute;
        use crate::catalog::{test_catalog::table, FkAction};
        use crate::metrics::unix_now;

        // The refused table, the view that reads it as a cascade parent's table, and a view of
        // another table entirely. Generic names, as everywhere here (guard H1).
        let items: TableRef = ("db".into(), "items".to_string());
        let (_, items_info) = table("items", &[("id", "int"), ("kind_id", "int")], &[0]);
        let (_, kinds_info) = table("kinds", &[("id", "int"), ("name", "varchar")], &[0]);
        let reads_items = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut parent_of_a_cascade = plan("CREATE VIEW w AS SELECT k.id FROM kinds k");
        parent_of_a_cascade.cascades.push(CascadeRoute {
            parent: items_info,
            parent_cols: vec![0],
            on_delete: FkAction::Cascade,
            on_update: FkAction::Cascade,
            unit_from_parent: None,
            child: ("db".into(), "kinds".to_string()),
            child_cols: vec![1],
            traced: false,
            untraced: None,
            derived: false,
            partial_from_parent: vec![],
            pinned: vec![],
            reach: None,
            child_table: kinds_info,
            map: None,
            name_cols: None,
        });
        let parent_of_a_cascade = Arc::new(parent_of_a_cascade);
        let unrelated = Arc::new(plan("CREATE VIEW u AS SELECT o.id FROM owners o"));
        let mut slots = vec![
            slot(
                Some(live(&reads_items, false, None)),
                Some(next(&reads_items, pos("binlog.000001", 100), None)),
            ),
            slot(Some(live(&parent_of_a_cascade, false, None)), None),
            slot(Some(live(&unrelated, false, None)), None),
        ];

        let m = Metrics::default();
        let mut refusals = ImageRefusals::default();
        let mut first_dirty = None;
        let since = pos("binlog.000001", 4242);
        // What the reader reconciled this table's layouts from (TABLE_MAP width, catalog
        // fingerprint) — fixed, which is the permanent-disagreement case the finding was about.
        let shape = (7u64, 99u64);
        let why = "row images of `db`.`items` (4 columns) match no image layout this server logs";
        let ask = |r: &mut ImageRefusals,
                   slots: &mut [Slot],
                   first_dirty: &mut Option<Instant>,
                   shape: (u64, u64)| {
            answer_refusal(
                r,
                slots,
                &m,
                first_dirty,
                &items,
                shape,
                why,
                Level::WARN,
                &since,
            )
        };

        let asked: Vec<bool> = (0..200)
            .map(|_| ask(&mut refusals, &mut slots, &mut first_dirty, shape))
            .collect();
        assert_eq!(
            asked.iter().filter(|a| **a).count(),
            1,
            "200 refused rows events of one table under one shape ask ONE question"
        );
        assert_eq!(
            m.snapshot().image_refusals,
            1,
            "the decision is counted once, never per binlog event"
        );
        assert_eq!(
            refusals.decided.len(),
            1,
            "one entry, for the refused table"
        );
        assert_eq!(
            refusals.latched(&items),
            Some(shape),
            "latched under the reader's own shape, so the memo deciding again re-opens it"
        );
        let line = refusals.warned_at(&items);
        assert!(line > 0, "the one line logged its table and its reason");
        assert!(
            first_dirty.is_some(),
            "the re-read the decision owed is a flush owed"
        );
        for (i, s) in slots.iter().enumerate() {
            let l = s.live.as_ref().unwrap();
            if i < 2 {
                assert!(
                    l.dirty.all && l.dirty.rebuild,
                    "the view that reads the table as {} owes the whole-source re-read",
                    if i == 0 {
                        "its source"
                    } else {
                        "a cascade parent"
                    }
                );
                assert_eq!(
                    l.since,
                    Some(since.clone()),
                    "from the refused event's position"
                );
            } else {
                assert!(
                    l.dirty.is_empty() && l.since.is_none(),
                    "a view that reads nothing of the table is not touched"
                );
            }
            if let Some(n) = s.next.as_ref() {
                assert!(
                    n.dirty.all && n.dirty.rebuild,
                    "the building version is owed the re-read too"
                );
            }
        }

        // The same stream again, with the latch closed: nothing is decided, counted, marked or
        // logged. The refused rows are still dropped (the caller's `return`), which is all the
        // event costs now.
        for _ in 0..50 {
            assert!(
                !ask(&mut refusals, &mut slots, &mut first_dirty, shape),
                "an event of an already-answered disagreement decides nothing"
            );
        }
        assert_eq!(m.snapshot().image_refusals, 1, "and costs no second count");
        assert_eq!(refusals.warned_at(&items), line, "nor a second line");

        // The round that owed the re-read begins: the latch opens again.
        refusals.release(&reads_items);
        assert!(
            ask(&mut refusals, &mut slots, &mut first_dirty, shape),
            "a table still refusing after its view was re-read earns a new decision, \
             not silence: these rows are changes the fresh read never saw"
        );
        assert_eq!(m.snapshot().image_refusals, 2);
        assert_eq!(refusals.latched(&items), Some(shape));
        assert_eq!(
            refusals.warned_at(&items),
            line,
            "under a minute has passed ({} s), so the stream still costs one line",
            unix_now().saturating_sub(line)
        );
        assert!(unix_now().saturating_sub(line) < 60);

        // A round of a view that does not read the table does not open it; the table's own
        // shape moving (a DDL reconciled it against another catalog) does.
        refusals.release(&unrelated);
        assert_eq!(
            refusals.latched(&items),
            Some(shape),
            "the re-read of an unrelated view answers nothing"
        );
        assert!(
            ask(&mut refusals, &mut slots, &mut first_dirty, (7, 100)),
            "the same table outside a new shape is a new disagreement"
        );
        assert_eq!(m.snapshot().image_refusals, 3);
        assert_eq!(refusals.latched(&items), Some((7, 100)));
    }

    /// #498: a catalog lookup that fails to answer at the TABLE_MAP boundary poisons the table —
    /// its rows are refused (the `Err` arm of [`Engine::on_item`], and the poisoned memo answering
    /// `Refused` is the reader's own, pinned by its tests) — and the reason must reach the
    /// operator. A poisoned table re-asks the catalog at every TABLE_MAP (the poison shape keeps it
    /// out of `image_maps_reconciled`), so the WARN is latched once per (table, error kind): the
    /// first failure of a kind names the table and the error in one line; repeats of that kind are
    /// silent; a different kind for the same table is a new line; a different table is its own
    /// question; and once the catalog answers the table again the same kind is a fresh line. The
    /// latch never gates the refusal — the caller poisons whatever this returns.
    #[test]
    pub(crate) fn a_failing_catalog_lookup_names_the_table_once_per_error_kind() {
        use tracing_subscriber::layer::SubscriberExt;

        let items: TableRef = ("db".into(), "items".to_string());
        let other: TableRef = ("db".into(), "orders".to_string());
        let reset = "connection reset by peer (os error 104)";
        let timeout = "catalog read timed out";

        // Runs `f` under the soak's WARN judge and returns the WARN lines it wrote.
        let capture = |f: &mut dyn FnMut()| {
            let warns = Warned::default();
            tracing::subscriber::with_default(
                tracing_subscriber::registry::Registry::default().with(warns.clone()),
                f,
            );
            warns.lines()
        };

        let mut l = CatalogFailures::default();

        // The first failure of a table is one line, naming both the table and the error.
        let lines = capture(&mut || {
            assert!(l.report(&items, reset), "the first failure is named");
        });
        assert_eq!(lines.len(), 1, "one line for one new failure");
        assert!(
            lines[0].contains("`db`.`items`"),
            "the line names the table: {:?}",
            lines[0]
        );
        assert!(
            lines[0].contains(reset),
            "the line names the error: {:?}",
            lines[0]
        );

        // The poisoned table re-asks the catalog at every TABLE_MAP of it: 200 re-asks of the SAME
        // kind cost no further line (their rows are refused regardless, by the caller).
        let lines = capture(&mut || {
            for _ in 0..200 {
                assert!(!l.report(&items, reset));
            }
        });
        assert!(
            lines.is_empty(),
            "a repeat of a named kind is silent: {lines:?}"
        );

        // A different kind for the same table is a new question — named, once, then silent.
        let lines = capture(&mut || {
            assert!(l.report(&items, timeout), "a new kind is a new question");
            assert!(!l.report(&items, timeout));
        });
        assert_eq!(lines.len(), 1, "a new kind earns one line");
        assert!(lines[0].contains(timeout), "and names it: {:?}", lines[0]);

        // A different table is its own question, even under a kind named for another.
        let lines = capture(&mut || {
            assert!(l.report(&other, reset));
        });
        assert_eq!(lines.len(), 1);
        assert!(
            lines[0].contains("`db`.`orders`"),
            "by its own table: {:?}",
            lines[0]
        );

        // The catalog answers the table again: its latch is dropped, so a later outage of the very
        // same kind is a fresh line, not silence.
        l.answered(&items);
        let lines = capture(&mut || {
            assert!(
                l.report(&items, reset),
                "re-armed once the catalog answered"
            );
        });
        assert_eq!(lines.len(), 1);

        // The latch is bounded: a source minting a fresh message every re-ask is named up to the
        // cap, then silent. The refusal never depended on this, so the rows are still refused.
        let mut big = CatalogFailures::default();
        let named = (0..(MAX_CATALOG_WARN_KINDS + 50))
            .filter(|i| big.report(&items, &format!("catalog fault {i}")))
            .count();
        assert_eq!(
            named, MAX_CATALOG_WARN_KINDS,
            "at most the cap are named for one table, however many distinct kinds arrive"
        );
    }

    // ---------------------------------------------------------------------------------------------
    // The XA hold's prepared set (guard R3, PR #588 round 8). These drive [`XaPending`] — the state
    // and the age order — and the two calls `Engine::shed_aged_xa_rows` makes of it, which is the
    // keep gate of a rows event at a full pot (`Engine::xa_keep_rows` → `shed_aged_xa_rows` →
    // `XaPending::aged_victim`, then `XaPending::shed_victim` for the one it gives up). The clock is
    // the test's, not the host's: the ask takes `now`, so nothing sleeps and no run depends on how
    // long this box took to get here.

    /// A prepared transaction of these tests: `rows` row images of one table, prepared at `at` and
    /// unresolved. Its [`XaTxn::bytes`] record is charged to no kind
    /// ([`crate::accumulate::KeptBytes::default`]), because these tests read whom the gate names and
    /// what the counters say, and the process's one `xa` pot belongs to the tests that assert on it.
    fn prepared_holding(rows: usize, at: Instant) -> XaTxn {
        let table: TableRef = ("db".into(), "items".to_string());
        let rows: Vec<XaRow> = (0..rows)
            .map(|_| (table.clone(), crate::binlog::RowsKind::Insert, None, None))
            .collect();
        XaTxn {
            start: Cursor::none(Flavor::MySql),
            rows,
            bytes: crate::accumulate::KeptBytes::default(),
            other_tables: std::collections::HashSet::new(),
            shed: std::collections::HashSet::new(),
            prepared_at: at,
            unpinned: false,
            gtid: None,
        }
    }

    /// The same question answered the slow way, for the test below to check the record against: the
    /// oldest prepared transaction that still keeps rows and has been prepared for at least `wait`,
    /// by passing over every entry of the map — the code this all replaces, and the oracle for what
    /// "the same answer" means.
    fn walked(pending: &XaPending, now: Instant, wait: Duration) -> Option<(Instant, String)> {
        pending
            .txns
            .iter()
            .filter(|(_, xa)| {
                !xa.rows.is_empty()
                    && now
                        .checked_duration_since(xa.prepared_at)
                        .is_some_and(|behind| behind >= wait)
            })
            .map(|(xid, xa)| (xa.prepared_at, xid.clone()))
            .min()
    }

    /// Guard R3, PR #588 round 8, on the XA keep path — #607's counted work, not a timer: the ONE
    /// question the keep gate asks at a full pot, per rows event, costs the same at 10 unresolved
    /// prepared transactions as at 1000. The state is the one the finding named: the pot is at its
    /// budget (which is what makes `Engine::xa_keep_rows` reach the shed at all), the transaction
    /// being read is still reading, and the rows events keep coming. BOTH answers the ask can give
    /// are measured at both sizes, because both were paid per event on the path that reads a busy
    /// table: nobody is old enough (nothing is ever given up, so every event asks again) and somebody
    /// is (the gate gives it up, and the next event asks again).
    ///
    /// Red on `7d1ad13`, where the ask was a pass over the whole prepared map — `all(...)` to answer
    /// the "nobody is old enough" conjunct, a second pass to name the victim. Measured there with
    /// `tmp/lv-worker-mem-xa-bound-r8-red.sh` (that body swapped back into `XaPending::aged_victim`,
    /// nothing else moved, `tmp/out/lv-worker-mem-xa-bound/r8-red/red-lib.log`): ONE rows event
    /// looked at **10** prepared transactions at the small set and **1 000** at the large one when
    /// nobody was old enough, and **16** / **1 396** when somebody was — one event paying for every
    /// unresolved transaction of the run. Green now at **ONE** prepared transaction per event at all
    /// four, because the age order is kept where its entries come and go instead of being recomputed
    /// per event.
    #[test]
    fn the_keep_gate_asks_one_prepared_transaction_whatever_the_prepared_set_holds() {
        const EVENTS: u64 = 50;
        const WAIT: Duration = Duration::from_secs(60);
        let mut asks = Vec::new();
        for (shape, aged) in [
            ("nobody is old enough", false),
            ("the oldest one is past its deadline", true),
        ] {
            for size in [10usize, 1000] {
                // `size` unresolved prepared transactions, each keeping row images, every one of them
                // prepared in the PAST of the clock the ask is given (10 µs apart, oldest first): a
                // fixture prepared *after* `now` would measure `checked_duration_since` answering
                // `None`, which is the clock, not the age order. `aged` puts the oldest past its
                // deadline; the rest stay inside it.
                let now = Instant::now();
                let mut pending = XaPending::default();
                for i in 0..size {
                    let at = now - Duration::from_micros(((size - i) * 10) as u64);
                    let at = if aged && i == 0 { now - WAIT * 2 } else { at };
                    pending.insert(format!("branch-{i}"), prepared_holding(4, at));
                }
                assert!(!pending.is_empty());
                crate::metrics::work::take_prepared_asks();
                for event in 0..EVENTS {
                    let victim = pending.aged_victim(now, WAIT);
                    if aged {
                        assert_eq!(
                            victim.map(|(_, x)| x),
                            Some("branch-0"),
                            "event {event}: the oldest prepared transaction that keeps rows and is \
                             past the deadline is the one to give up, and every event of this shape \
                             has one (nothing is shed here: this counts the ASK, and the giving-up \
                             is `the_age_order_agrees_with_the_walk_it_replaced`)"
                        );
                    } else {
                        assert!(
                            victim.is_none(),
                            "event {event} of the transaction being read found someone old enough \
                             in a set of {size} transactions all prepared inside the deadline: the \
                             fixture would be measuring a shed instead of the ask that finds nobody"
                        );
                    }
                }
                let counted = crate::metrics::work::take_prepared_asks();
                asks.push((
                    format!("{shape}, {size} unresolved prepared transactions"),
                    counted,
                ));
            }
        }
        // ONE assertion for all four measurements, so a red run names what the ask cost at every
        // size in one message instead of stopping at the first.
        let read: Vec<String> = asks
            .iter()
            .map(|(what, n)| format!("{what}: {EVENTS} asks looked at {n}"))
            .collect();
        let per_event: Vec<String> = asks.iter().map(|(_, n)| (n / EVENTS).to_string()).collect();
        assert!(
            asks.iter().all(|(_, n)| *n == EVENTS),
            "the keep gate's ask is one comparison against the age order's ONE oldest entry, so one \
             rows event must look at ONE prepared transaction whatever the prepared set holds; it \
             looked at {per_event:?} per event ({}). A pass over the set moves this number with the \
             set's size, and that is the per-event work the owner's rule forbids — the #311 shape: \
             work bounded by pending work rather than by a plan-time or config bound. See \
             `the_age_order_agrees_with_the_walk_it_replaced` for what the same ask must ANSWER.",
            read.join("; ")
        );
    }

    /// The record the keep gate's one compare stands on answers what a pass over the map answers,
    /// through the whole life of its entries. This is the correctness half of replacing the walk: the
    /// two conjuncts a `BTreeSet` of `(prepared_at, xid)` cannot get from the clock alone — only
    /// transactions that STILL keep rows are candidates, and the OLDEST of those is the one given up
    /// — plus the three sites that keep it true. A record left behind by a shed, a resolution or a
    /// re-prepare is the failure mode of a hand-kept minimum: it shadows the next candidate, and the
    /// pot then stays full while a transaction that could be given up is never named.
    #[test]
    fn the_age_order_agrees_with_the_walk_it_replaced() {
        const WAIT: Duration = Duration::from_secs(60);
        let base = Instant::now();
        // The clock the ask is given: one hour on from the fixture's prepare times, so the entries
        // prepared near `base` are past the deadline and the one prepared just before `now` is not.
        let now = base + Duration::from_secs(3600);
        let at = |secs: u64| base + Duration::from_secs(secs);
        let m = Metrics::default();
        let mut pending = XaPending::default();
        // Five unresolved transactions: `kept-a` and `kept-c` keep rows and are past the deadline
        // (`kept-a` the oldest of them), `young` keeps rows but was prepared 5 s ago, `empty-old` is
        // the oldest entry of the map and keeps nothing (the entry the record must not carry), and
        // `no-rows` keeps nothing either.
        for (xid, secs, rows) in [
            ("empty-old", 0u64, 0usize),
            ("kept-a", 1, 3),
            ("no-rows", 2, 0),
            ("kept-c", 3, 5),
            ("young", 3595, 2),
        ] {
            pending.insert(xid.to_string(), prepared_holding(rows, at(secs)));
        }
        // The answer is `kept-a`: the OLDEST of the transactions that still keep rows and are past
        // the deadline — never the oldest entry of the map, which is `empty-old`, and never `young`,
        // which keeps rows but is not old enough.
        let ask = |p: &XaPending| p.aged_victim(now, WAIT).map(|(a, x)| (a, x.to_string()));
        assert_eq!(
            ask(&pending),
            walked(&pending, now, WAIT),
            "the one-compare ask and the pass over the map disagree on who gives up rows"
        );
        assert_eq!(
            ask(&pending).map(|(_, x)| x),
            Some("kept-a".to_string()),
            "the fixture is not the shape the gate is about: the oldest transaction that still \
             keeps rows, past the deadline"
        );

        // Give it up, exactly as the keep gate does, and the record follows: its rows, its bytes,
        // its tables, the two counters, and the next name the ask reads.
        let (victim_at, victim) = ask(&pending).unwrap();
        let rows = pending.shed_victim(&m, victim_at, &victim);
        assert_eq!(rows, 3, "one transaction's row images, and only its own");
        assert_eq!(Metrics::get(&m.xa_rows_dropped), 3);
        assert_eq!(
            Metrics::get(&m.xa_txn_shed),
            0,
            "the record of what the bound GAVE UP is the shed's to move and the count of \
             transactions given up is the gate's (`Engine::shed_aged_xa_rows`), not this call's"
        );
        let xa = pending
            .txns
            .get("kept-a")
            .expect("a shed transaction stays resolved-later");
        assert!(xa.rows.is_empty(), "its rows are gone");
        assert_eq!(xa.bytes.get(), 0, "and so are its bytes");
        assert!(
            xa.shed.contains(&("db".into(), "items".to_string())),
            "every table they came from is recorded for the one refresh at the commit"
        );
        assert_eq!(
            ask(&pending),
            walked(&pending, now, WAIT),
            "after a shed the record and the walk still agree"
        );
        assert_eq!(
            ask(&pending).map(|(_, x)| x),
            Some("kept-c".to_string()),
            "the next oldest that still keeps rows is named, not the shed one and not the young one"
        );

        // The resolution of the named one takes it out of the record too; nothing is left to shadow
        // the next candidate.
        let (at_c, name_c) = ask(&pending).unwrap();
        assert_eq!(name_c, "kept-c");
        let resolved = pending.remove("kept-c").expect("it is prepared");
        assert_eq!(resolved.prepared_at, at_c);
        assert_eq!(
            ask(&pending),
            walked(&pending, now, WAIT),
            "a resolved transaction leaves no entry behind"
        );
        assert!(
            ask(&pending).is_none(),
            "nothing is left that both keeps rows and is old enough: `young` is not, `empty-old` \
             and `no-rows` keep nothing"
        );

        // `XA PREPARE` again for an xid this run already holds (the stream read that body twice):
        // the record follows the entry, so the old clock is not left in front of the new one.
        pending.insert("young".to_string(), prepared_holding(6, at(0)));
        assert_eq!(
            ask(&pending),
            walked(&pending, now, WAIT),
            "a re-prepare leaves the clock it replaced out of the order"
        );
        assert_eq!(
            ask(&pending).map(|(_, x)| x),
            Some("young".to_string()),
            "re-prepared at the oldest clock and keeping rows, it is the one to give up"
        );
        // And the same xid prepared with nothing to keep is no candidate at all.
        pending.insert("young".to_string(), prepared_holding(0, at(0)));
        assert_eq!(ask(&pending), walked(&pending, now, WAIT));
        assert!(ask(&pending).is_none(), "it keeps no rows now");
        // An empty set asks nothing (and, per the counted test, costs nothing).
        let empty = XaPending::default();
        assert!(empty.aged_victim(now, WAIT).is_none());
        assert!(empty.is_empty());
    }

    /// Guard R3, PR #588 round 8 (the second finding): the `Item::XaStart` arm's [`XaTxn`] comes from
    /// [`XaTxn::begin`], which charges the shared `xa` pot through the gauge the metrics module
    /// already caches ([`crate::metrics::xa_held_gauge`]) — so a workload of many short XA
    /// transactions reads one atomic per `XA START` on the binlog reader's path instead of taking
    /// the registry's mutex and scanning the registered kinds for a number that never changes
    /// (review R-7.2's own reason for caching it, which the charge path of every kept row image
    /// already follows and this arm did not). Counted at the registry itself
    /// ([`crate::metrics::work::registry_lock`]), so this pins the code rather than a timer, and
    /// pinned in both directions: `KeptBytes::in_kind`, the shape the arm used, does move the count.
    #[test]
    fn xa_start_charges_the_cached_pot_and_locks_nothing() {
        // The kind's registration is the process's ONE trip through the registry for `xa` (the
        // engine's startup resolves it, `sweep::install_xa_bound`), and after that
        // `xa_held_gauge` is a `OnceLock` read: warm it the way the process has it warm before the
        // counted run, so what is counted is the arm, not the registration.
        let pot = crate::metrics::xa_held_gauge();
        assert_eq!(pot.kind(), crate::metrics::XA_HELD_KIND);
        crate::metrics::work::take_registry_locks();
        let txns: Vec<XaTxn> = (0..200)
            .map(|_| XaTxn::begin(Cursor::none(Flavor::MySql), Some("gtid-1".into())))
            .collect();
        let visited = crate::metrics::work::take_registry_locks();
        assert_eq!(
            visited,
            0,
            "200 `XA START`s visited the metrics registry {visited} times: the arm reads the cached `xa` \
             gauge, it does not resolve the kind by name (the registry's mutex and its linear scan \
             belong once per process, not once per XA transaction on the read loop)"
        );
        for (i, xa) in txns.iter().enumerate() {
            assert!(
                std::ptr::eq(xa.bytes.gauge(), pot),
                "the record of transaction {i} charges another counter than the process's `xa` pot: \
                 the bound and what it measures would be two different numbers"
            );
            assert_eq!(
                xa.bytes.get(),
                0,
                "nothing is kept before the first rows event"
            );
            assert!(xa.rows.is_empty() && xa.shed.is_empty() && xa.other_tables.is_empty());
            assert_eq!(xa.gtid.as_deref(), Some("gtid-1"));
        }
        // The counter is live: the shape this replaced does move it, so the zero above is a check.
        let by_name = crate::accumulate::KeptBytes::in_kind("r8-xa-start-registry-is-counted");
        assert_eq!(
            crate::metrics::work::take_registry_locks(),
            1,
            "`KeptBytes::in_kind` did not visit the registry: the count above counted nothing, so \
             it proved nothing (the kind is resolved by name there, which is what the arm no \
             longer does)"
        );
        drop(by_name);
    }

    /// The runtime `MissingBinlog::Rebuild` arm seeds the consumed set from the field the flavor
    /// fills, not from `executed_log_pos`'s MySQL-only `executed` (#578's class, the runtime twin of
    /// the start seeding): on a MariaDB replica `gtid_executed` is NULL, so the old read seeded
    /// *nothing* at the re-anchor — and a run that has consumed nothing asks its reader no wait at
    /// all, so the read endpoint answers from whatever the replica happens to hold. The arm itself
    /// needs a live stream session, which no lib test can hand it, so the rule it leans on is pinned
    /// here on [`Engine::rebuild_seed`]; the PR body records this failing with that helper's body put
    /// back to the old `st.executed` read.
    #[test]
    pub(crate) fn the_rebuild_seeds_from_the_field_the_flavor_fills() {
        let st = |executed: Option<&str>, binlog: Option<&str>| source::GtidState {
            mode: None,
            executed: executed.map(str::to_string),
            purged: None,
            binlog_state: binlog.map(str::to_string),
        };
        // Compared as the engine compares — one set short of another, in both directions — and not
        // by rendered text: each flavor has two grammars (the cursor's and its wait's) and this is a
        // question about the set, not about how it is written.
        let seeds_exactly = |f: Flavor, e: Option<&str>, b: Option<&str>, text: &str| {
            let seed = Engine::rebuild_seed(f, &st(e, b));
            match &seed {
                Some(s) => {
                    let want = source::parse_set(f, text);
                    assert!(
                        mysql::gtid_missing(&want, s).is_empty()
                            && mysql::gtid_missing(s, &want).is_empty(),
                        "{text:?} is not what the seed holds: {seed:?}"
                    );
                }
                None => panic!("nothing seeded from executed={e:?} binlog_state={b:?}"),
            }
        };
        seeds_exactly(Flavor::MariaDb, None, Some("0-1-40"), "0-1-40");
        seeds_exactly(Flavor::MariaDb, Some("u:1-9"), Some("0-1-40"), "0-1-40");
        seeds_exactly(Flavor::MySql, Some("u:1-9"), None, "u:1-9");
        seeds_exactly(Flavor::MySql, Some("u:1-9"), Some("0-1-40"), "u:1-9");
        // No answer, or an empty one, seeds nothing on either flavor: as at the start, the file/pos
        // and identity rules answer alone (GTIDs off, a pre-GTID cursor, a fresh server).
        assert!(
            Engine::rebuild_seed(Flavor::MySql, &st(None, None)).is_none(),
            "a server that reports neither field seeds nothing"
        );
        assert!(
            Engine::rebuild_seed(Flavor::MariaDb, &st(None, None)).is_none(),
            "a server that reports neither field seeds nothing"
        );
        assert!(
            Engine::rebuild_seed(Flavor::MariaDb, &st(Some(""), Some(""))).is_none(),
            "an empty set is no seed either: it would ask the reader no wait, which is the #578 \
             failure in a different costume"
        );
    }

    /// What the classifier's one remaining refusal says (S3e's routing leaves only a `Truncate`
    /// unrouted, and S2j gave the other items their answers): the message must name the arm that
    /// owns the item, because the meaning of an item reaching this point is that nothing answered
    /// it — and the honest answer to that is an error that stops the stream, never a quiet drop of a
    /// change a view would then never see.
    #[test]
    fn a_truncate_that_reached_the_classifier_names_the_arm_that_owns_it() {
        let m = Engine::postgres_unrouted(&[16384, 16385]).to_string();
        for want in [
            "TRUNCATE",
            "16384",
            "16385",
            "on_postgres_truncate",
            "answered by nothing",
        ] {
            assert!(m.contains(want), "the refusal does not name {want}: {m}");
        }
    }

    /// The shape a refused PostgreSQL row is latched under, and the row-image width the shape's
    /// second number is NOT (S2j): a record's own width is the image's, the shape is the catalog's,
    /// and the two differ exactly by the generated columns pgoutput leaves out of a publication.
    /// Getting this backwards would latch a table that merely has a generated column as though its
    /// layout had changed, and re-read its views on every row.
    ///
    /// Everything it reads is production code: the [`crate::pgsrc::relation::RelationMaps`] cache
    /// installs a `Relation` message through the real parser — three published columns against a
    /// four-column catalog whose fourth is a STORED `total`, the shape captured live on pg17.12
    /// (`pgsrc::relation`'s fixtures) — a `U` record without a whole old image comes back
    /// [`crate::pgsrc::relation::RowAnswer::Fenced`] from [`crate::pgsrc::relation::RelationMaps::row`]
    /// (the decision that makes `decoded_row` a [`crate::pgsrc::stream::DecodedRow::Fenced`], the
    /// fenced arm's input), the row's width comes from [`Engine::cached_row_entry`] (what the arm
    /// hands the latch), and the latch is [`answer_refusal`] — the exact body of
    /// [`Engine::answer_unreadable`], driven directly as the C-01 sibling above does, because an
    /// `Engine` needs a live source and is not constructible in a unit test.
    #[test]
    fn an_unreadable_postgresql_row_is_latched_by_the_catalog_shape() {
        use crate::pgoutput::{self, Message};
        use crate::pgsrc::catalog::{attribute_row, columns_from_pg_rows};
        use crate::pgsrc::relation::{RelationMaps, RowAnswer};
        use std::collections::HashMap;

        // The wire pieces, assembled as the server sends them (the pgoutput parser is production
        // code, so a malformed one here fails at `parse`, never silently).
        fn attr(name: &str, key: bool) -> Vec<u8> {
            let mut v = vec![u8::from(key)];
            v.extend_from_slice(name.as_bytes());
            v.push(0);
            v.extend_from_slice(&23u32.to_be_bytes()); // int4
            v.extend_from_slice(&(-1i32).to_be_bytes()); // no type modifier
            v
        }
        fn cell(v: &str) -> Vec<u8> {
            let mut b = vec![b't']; // text format
            b.extend_from_slice(&(v.len() as i32).to_be_bytes());
            b.extend_from_slice(v.as_bytes());
            b
        }
        fn relation(rel_id: u32, schema: &str, table: &str, cols: &[&str]) -> Vec<u8> {
            let mut b = vec![b'R'];
            b.extend_from_slice(&rel_id.to_be_bytes());
            b.extend_from_slice(schema.as_bytes());
            b.push(0);
            b.extend_from_slice(table.as_bytes());
            b.push(0);
            b.push(b'f'); // REPLICA IDENTITY FULL, as the preflight requires
            b.extend_from_slice(&(cols.len() as i16).to_be_bytes());
            for c in cols {
                b.extend_from_slice(&attr(c, *c == "id"));
            }
            b
        }
        fn update(rel_id: u32, with_old: bool, cells: &[&str]) -> Vec<u8> {
            let mut b = vec![b'U'];
            b.extend_from_slice(&rel_id.to_be_bytes());
            if with_old {
                b.push(b'O');
                b.extend_from_slice(&(cells.len() as i16).to_be_bytes());
                for c in cells {
                    b.extend_from_slice(&cell(c));
                }
            }
            b.push(b'N');
            b.extend_from_slice(&(cells.len() as i16).to_be_bytes());
            for c in cells {
                b.extend_from_slice(&cell(c));
            }
            b
        }

        // The catalog the reader's `Relation` resolution answers with: id, name, kind_id and a
        // STORED generated `total` that pgoutput publishes in neither the message nor the tuples.
        let rel_id = 16385u32;
        let key: TableRef = ("db".into(), "items".to_string());
        let info = Arc::new(crate::catalog::TableInfo {
            schema: key.0.clone(),
            name: key.1.clone(),
            columns: columns_from_pg_rows(vec![
                attribute_row("id", "integer", true, "", "", None),
                attribute_row("name", "text", false, "", "", None),
                attribute_row("kind_id", "integer", false, "", "", None),
                attribute_row("total", "integer", false, "", "s", Some("(kind_id * 2)")),
            ]),
            pk: vec![0],
            unique_keys: Vec::new(),
            cascades: Vec::new(),
            is_view: false,
            view_bases: Vec::new(),
        });
        let mut maps = RelationMaps::default();
        let rel_bytes = relation(rel_id, "db", "items", &["id", "name", "kind_id"]);
        match pgoutput::parse(&rel_bytes).expect("the Relation message parses") {
            Message::Relation(r) => maps
                .install(&r, info)
                .expect("three published columns against a four-column catalog reconcile: the gap is the generated one"),
            m => panic!("expected a Relation message, got {m:?}"),
        }

        // The entry's width, through the accessors the row's miss path uses (`Reader::relation` →
        // `PgReader::table` → this): the catalog's count, the STORED column included.
        let catalog_width = u64::try_from(
            maps.table(rel_id)
                .expect("the message described this relation")
                .columns
                .len(),
        )
        .expect("a column count that fits");
        assert_eq!(
            catalog_width, 4,
            "id, name, kind_id and the generated total"
        );

        // The record the fenced arm receives: a `U` whose old image is not a whole row. Its new
        // tuple carries the three published cells — the record's width is the image's.
        let rec = update(rel_id, false, &["1", "hello", "20"]);
        let (new, old) = match pgoutput::parse(&rec).expect("the update record parses") {
            Message::Update { new, old, .. } => (Some(new), old),
            m => panic!("expected an Update message, got {m:?}"),
        };
        let tuple_width = u64::try_from(new.map(|t| t.len()).unwrap_or(0)).expect("a width");
        assert_eq!(tuple_width, 3, "the generated column is in no tuple");
        assert_ne!(
            tuple_width, catalog_width,
            "the relation really is wider in the catalog than in its tuples — the distinction \
             the latch key turns on"
        );
        assert!(
            matches!(maps.row(rel_id, true, new, old), Ok(RowAnswer::Fenced(_))),
            "the production cache fences this record: this is the record the arm handles"
        );
        // The same table read by a whole-row `U` is not fenced — what fences here is the record,
        // not a poisoned relation, so the refusal below is the shape question and nothing else.
        let rec_full = update(rel_id, true, &["1", "hello", "20"]);
        match pgoutput::parse(&rec_full).expect("the whole-image update parses") {
            Message::Update { new, old, .. } => assert!(matches!(
                maps.row(rel_id, true, Some(new), old),
                Ok(RowAnswer::Readable(_))
            )),
            m => panic!("expected an Update message, got {m:?}"),
        }

        // The entry the transaction's first row made: `key` and `width` exactly as the miss arm
        // takes them (`(t.schema, t.name)`, `t.columns.len()`) — and the row reads the width back
        // out of here, never off the record.
        let mut table_ids: HashMap<u64, TableEntry> = HashMap::new();
        table_ids.insert(
            u64::from(rel_id),
            (key.clone(), catalog_width, None, None, None),
        );
        let (width, _, _) =
            Engine::cached_row_entry(&table_ids, u64::from(rel_id)).expect("the row's cache hit");
        assert_eq!(
            (width, width == catalog_width, width != tuple_width),
            (4, true, true),
            "the row's width is the catalog's, which is the shape the arm must latch under"
        );

        // The latch — the same code `Engine::answer_unreadable` runs, as the C-01 sibling drives
        // it. Three fenced records of this one relation under this one shape are ONE decision,
        // and the latched shape is (oid, the catalog's width) the row handed over.
        let reads_items = Arc::new(plan("CREATE VIEW v AS SELECT i.id FROM items i"));
        let mut slots = vec![slot(Some(live(&reads_items, false, None)), None)];
        let m = Metrics::default();
        let mut refusals = ImageRefusals::default();
        let mut first_dirty = None;
        let since = pos("0/1", 4242);
        let why = "a Update record of this relation is not readable: no whole old image";
        let ask = |shape: (u64, u64),
                   refusals: &mut ImageRefusals,
                   slots: &mut [Slot],
                   first_dirty: &mut Option<Instant>| {
            answer_refusal(
                refusals,
                slots,
                &m,
                first_dirty,
                &key,
                shape,
                why,
                Level::WARN,
                &since,
            )
        };
        let shape = (u64::from(rel_id), width);
        assert!(ask(shape, &mut refusals, &mut slots, &mut first_dirty));
        assert!(
            !ask(shape, &mut refusals, &mut slots, &mut first_dirty)
                && !ask(shape, &mut refusals, &mut slots, &mut first_dirty),
            "one decision per (table, shape): the fenced rows after it are dropped and cost nothing"
        );
        assert_eq!(
            m.snapshot().image_refusals,
            1,
            "counted once, never per record"
        );
        assert_eq!(
            refusals.latched(&key),
            Some((u64::from(rel_id), catalog_width)),
            "latched under (oid, the catalog's column count) — never the record's published width"
        );
        assert!(
            first_dirty.is_some(),
            "the decision owes its readers the one re-read"
        );
        // The width is visible in the key: a row that handed the latch the record's width would
        // not match the shape this table's refusals are latched under, and would ask again — the
        // per-row re-marking the miss arm's comment says the catalog width prevents.
        assert!(
            ask(
                (u64::from(rel_id), tuple_width),
                &mut refusals,
                &mut slots,
                &mut first_dirty
            ),
            "(oid, tuple width) is a different shape from (oid, catalog width): the two widths \
             key distinct decisions, so the arm handing over the wrong one never rests on the \
             answer already given"
        );
    }

    /// The allocation pin for [`Engine::postgres_row_feed`]'s row branch, in the style of
    /// [`crate::alloc_measure`] (its `count` and `report`): a row of a relation this transaction
    /// already resolved reads the catalog's width and the two shared handles out of `table_ids` and
    /// allocates **nothing** — no copy of the table's name (the first draft of this arm cloned it per
    /// row, which is two `String`s the entry carries now), no catalog question (the miss path alone
    /// asks), and no copy of the core's `Source` (why the entry holds it behind an `Arc`: its three
    /// mismatch lists would be three heap allocations on a row's path).
    ///
    /// The `Source` here really carries skips — that is what
    /// [`crate::dedup::Source::with_skips`] exists for. `Consumer::source` hands back three empty
    /// lists for a table every occurrence of which was compiled at the entry's width, and an empty
    /// `Vec` clones without allocating, so a pin built on that shape would pass while measuring
    /// nothing. The baseline is the entry as this arm's first draft took it, whole, per row: the two
    /// numbers must be the ones they are, or the zero above proves nothing.
    #[test]
    fn a_row_of_a_relation_the_transaction_resolved_allocates_nothing() {
        use std::collections::HashMap;
        use std::hint::black_box;

        /// What copying the core's view of a table costs: its three mismatch lists.
        const SOURCE_VECS: usize = 3;
        /// What a row paid when the entry held the `Source` by value and the whole entry was cloned
        /// for it — the plan key's two `String`s and those vectors.
        const BASELINE_ROW: usize = SOURCE_VECS + 2;
        /// What a row pays now. The two `Arc` increments are refcount bumps, not allocations.
        const AFTER_ROW: usize = 0;

        let key: TableRef = ("public".to_string(), "lvsrc_orders".to_string());
        // Non-empty lists: `[0, 4]` occurrences, one cascade and one map planned for another width.
        let core_src = crate::dedup::Source::with_skips(3, &[0, 4], &[1], &[2]);
        let routes = Some(Arc::new(Vec::new()));
        let need = Arc::new(TableNeed {
            reads: None,
            units: Box::new([]),
            omittable: None,
            refused: None,
        });
        let mut table_ids: HashMap<u64, TableEntry> = HashMap::new();
        table_ids.insert(
            4_271,
            (
                key.clone(),
                8u64,
                routes.clone(),
                Some(Arc::new(core_src.clone())),
                Some(need.clone()),
            ),
        );
        // Warm-up outside the counted window: a first call through a path can pay a one-off.
        black_box(Engine::cached_row_entry(
            black_box(&table_ids),
            black_box(4_271),
        ));

        let (hit, n) = crate::alloc_measure::count(|| {
            black_box(Engine::cached_row_entry(
                black_box(&table_ids),
                black_box(4_271),
            ))
        });
        let (width, got_routes, got_src) = hit.expect("the entry the scenario built");
        assert_eq!(
            width, 8,
            "the catalog's column count, read out of the entry — no `Reader::relation` call"
        );
        assert!(
            got_routes.is_some() && got_src.is_some(),
            "the two handles are the ones the arm feeds with: the route list, and the core's view of \
             the table for `feed_core`"
        );
        assert_eq!(
            got_src.as_deref(),
            Some(&core_src),
            "the shared `Source` is the one with the mismatch lists, taken by reference"
        );
        assert_eq!(
            n, AFTER_ROW,
            "a row of a cached relation allocates nothing: no name clone, no catalog lookup, no \
             clock, and no copy of the `Source`'s vectors — one integer read and two refcount \
             bumps are the whole of it"
        );

        // The baseline, measured the same way: the entry as the first draft read it, whole, per row.
        let (_entry, n_then) = crate::alloc_measure::count(|| {
            (
                black_box(black_box(&key).clone()),
                black_box(black_box(&core_src).clone()),
            )
        });
        assert_eq!(
            n_then, BASELINE_ROW,
            "the baseline must really build the key's two `String`s and the `Source`'s {SOURCE_VECS} \
             lists ({BASELINE_ROW} allocations), or the zero above proves nothing"
        );

        // The other half of the claim: the miss is what the arm treats as "resolve this relation",
        // and deciding that is itself free (the work that follows it is the TABLE_MAP's cost, once
        // per transaction, and is what `Reader::relation` and `check_shapes` are for).
        let (miss, n_miss) = crate::alloc_measure::count(|| {
            black_box(Engine::cached_row_entry(
                black_box(&table_ids),
                black_box(9_999),
            ))
        });
        assert!(
            miss.is_none(),
            "an oid the transaction has not resolved yet is the miss, so the arm takes its \
             catalog-and-plan path for it — once per transaction, because `end_txn` clears the \
             cache at every boundary"
        );
        assert_eq!(
            n_miss, 0,
            "deciding that a relation must be resolved allocates nothing either"
        );
        crate::alloc_measure::report(
            "one PostgreSQL row of a relation the transaction resolved",
            n,
            &format!(
                "{BASELINE_ROW} (the plan key's two `String`s and the `Source`'s three lists, which \
                 a row cloned per event before the entry carried the `Source` behind an `Arc`)"
            ),
        );
    }

    /// S3e: the routing a pgoutput `Truncate` gets. lv-super's ruling (2026-12-11) is that it is a
    /// **refresh**, never a rebuild: the record names relations and never a change of shape, so the
    /// plan its views were built against is still the plan. What each maintained version owes is
    /// therefore `ViewDirty::all` (the flush's bounded whole-view sweep for a live one, the
    /// catch-up's whole-view cursor for a build — see
    /// [`Engine::postgres_truncate_mark`]) and NOT `ViewDirty::rebuild` (the catalog re-plan and
    /// `Replace` build a MySQL `TRUNCATE` statement costs, and the counter `full_rebuilds` counts).
    /// An engine runs against no PostgreSQL source until S5d-2/S2h, so this is where that flatness
    /// is pinned; S5d-2's live leg asserts the counter itself.
    ///
    /// The three cases are the ones the ruling leaves open: the views the record names, a view of
    /// the same shape that reads nothing it names — in either of its versions, the build of a view
    /// that reads none of them collects no ask either (#856 marks builds, it does not mark
    /// strangers) — and a version that is not maintained (frozen), which must not collect an ask
    /// no flush will ever read.
    #[test]
    fn a_truncate_marks_the_views_that_read_the_relation_and_no_other() {
        let at = pos("binlog.000001", 900);
        let items = Arc::new(plan("CREATE VIEW v_items AS SELECT i.id FROM items i"));
        let kinds = Arc::new(plan("CREATE VIEW v_kinds AS SELECT k.id FROM kinds k"));
        let both = Arc::new(plan(
            "CREATE VIEW v_both AS SELECT i.id, k.name FROM items i JOIN kinds k ON k.id = \
             i.kind_id GROUP BY i.id, k.name",
        ));
        let mut slots = vec![
            slot(Some(live(&items, false, None)), None),
            // Frozen: the schema changed under it and the replan the freeze scheduled replaces
            // it. An ask here would sit on a buffer no flush reads.
            slot(Some(live(&kinds, true, None)), None),
            slot(Some(live(&both, false, None)), None),
            // Being built, of a view the record does not name: #856 marks builds, but only the
            // ones that read an emptied relation.
            slot(None, Some(next(&kinds, pos("binlog.000001", 4), None))),
        ];

        let marked = Engine::postgres_truncate_mark(
            &mut slots,
            &Truncated {
                relations: vec![("db".to_string(), "items".to_string())],
                unnamed: 0,
            },
            &at,
        );
        assert_eq!(
            marked,
            vec![items.name.clone(), both.name.clone()],
            "the two views that read `items`, in slot order: the frozen one is not maintained \
             and the fourth slot's build reads only `kinds`"
        );
        for (i, want) in [(0usize, true), (1, false), (2, true)] {
            let l = slots[i].live.as_ref().expect("the test's live version");
            assert_eq!(l.dirty.all, want, "slot {i}'s whole-view ask");
            assert!(
                !l.dirty.rebuild,
                "slot {i} was handed a rebuild: a TRUNCATE is a refresh (S3e's ruling)"
            );
        }
        let n = slots[3].next.as_ref().expect("the test's build");
        assert!(
            !n.dirty.all && !n.dirty.rebuild && n.since.is_none(),
            "the build of a view that reads none of the emptied relations was dirtied: {:?}",
            n.dirty.all
        );
    }

    /// #856: the routing the issue says was missing — the version being built. Its read ran at the
    /// build's exported snapshot, so the `TRUNCATE` it missed cannot be recovered from the rows
    /// feed (pgoutput prints a `TRUNCATE` no per-row delete): the swap would install rows the
    /// source removed and, without this mark, nothing would ever ask again. The build therefore
    /// takes the same `mark_all` the live version takes — never a rebuild — carried with the
    /// record's position, which is what keeps the saved position behind a record the build still
    /// owes (the rule `Version::since`/`Next::since` and [`Engine::mark_any`] keep for rows): a
    /// crash before the owed whole read replays the record instead of losing it.
    #[test]
    fn a_truncate_during_a_build_marks_the_build_with_the_truncate_position() {
        let at = pos("binlog.000001", 900);
        let items = Arc::new(plan("CREATE VIEW v_items AS SELECT i.id FROM items i"));
        let named = Truncated {
            relations: vec![("db".to_string(), "items".to_string())],
            unnamed: 0,
        };

        // The rebuild of a live view: the live table is refreshed, and the build that read the
        // source before the `TRUNCATE` would undo that refresh at its swap. Both versions take
        // the ask, and the slot answers the log line once.
        let mut slots = vec![slot(
            Some(live(&items, false, Some(pos("binlog.000001", 100)))),
            Some(next(
                &items,
                pos("binlog.000001", 500),
                Some(pos("binlog.000001", 600)),
            )),
        )];
        let marked = Engine::postgres_truncate_mark(&mut slots, &named, &at);
        assert_eq!(
            marked,
            vec![items.name.clone()],
            "one entry for the view, not one per version"
        );
        let s = &slots[0];
        let l = s.live.as_ref().expect("the test's live version");
        assert!(l.dirty.all && !l.dirty.rebuild, "the live refresh");
        assert_eq!(
            l.since,
            Some(pos("binlog.000001", 100)),
            "an older owed position stands: the mark lowers `since`, never raises it"
        );
        let n = s.next.as_ref().expect("the test's build");
        assert!(
            n.dirty.all,
            "the build got no ask: its swap would replace the refreshed table with one that \
             still has the removed rows"
        );
        assert!(
            !n.dirty.rebuild,
            "the build was handed a rebuild: a TRUNCATE is a refresh for it too"
        );
        assert_eq!(
            n.since,
            Some(pos("binlog.000001", 600)),
            "an older owed position stands here too"
        );

        // The first build: no live version at all, which is the case the issue says marked
        // nothing. The mark alone is the difference between a wrong view forever and a whole
        // re-read the catch-up runs on the shadow before the swap.
        let mut slots = vec![slot(
            None,
            Some(next(&items, pos("binlog.000001", 500), None)),
        )];
        let marked = Engine::postgres_truncate_mark(&mut slots, &named, &at);
        assert_eq!(marked, vec![items.name.clone()]);
        let n = slots[0].next.as_ref().expect("the test's first build");
        assert!(n.dirty.all && !n.dirty.rebuild);
        assert_eq!(
            n.since,
            Some(at.clone()),
            "a build that owed no position is pinned at the TRUNCATE's own"
        );

        // A frozen live version stays unmarked — but the replacement build the freeze scheduled
        // takes the ask, so the freeze cannot hide the `TRUNCATE` from the version that replaces
        // the frozen table.
        let mut slots = vec![slot(
            Some(live(&items, true, None)),
            Some(next(&items, pos("binlog.000001", 500), None)),
        )];
        let marked = Engine::postgres_truncate_mark(&mut slots, &named, &at);
        assert_eq!(marked, vec![items.name.clone()]);
        let s = &slots[0];
        assert!(
            !s.live.as_ref().expect("the frozen version").dirty.all,
            "the frozen version collected an ask no flush reads"
        );
        assert!(s.next.as_ref().expect("the replanned build").dirty.all);

        // The unnamed relation is the safe side for builds as it is for live versions: a first
        // build of a view reading nothing the record could name still owes the whole read.
        let kinds = Arc::new(plan("CREATE VIEW v_kinds AS SELECT k.id FROM kinds k"));
        let mut slots = vec![
            slot(None, Some(next(&items, pos("binlog.000001", 4), None))),
            slot(None, Some(next(&kinds, pos("binlog.000001", 4), None))),
        ];
        let marked = Engine::postgres_truncate_mark(
            &mut slots,
            &Truncated {
                relations: Vec::new(),
                unnamed: 1,
            },
            &at,
        );
        assert_eq!(
            marked.len(),
            2,
            "every maintained version owes the safe read"
        );
        for (s, name) in slots.iter().zip([&items, &kinds]) {
            let n = s.next.as_ref().expect("the test's build");
            assert!(n.dirty.all, "{} owes the whole read", name.name);
            assert_eq!(n.since, Some(at.clone()), "{}'s position", name.name);
        }
    }

    /// A relation the stream cannot name — pgoutput describes a relation with its first row change
    /// and never inside a `Truncate` record, so a statement can empty a table this session has seen
    /// no row of — costs the safe answer: every maintained view owes a whole read, and the reason
    /// is logged where the routing is taken. One extra refresh per view against a view that still
    /// believes emptied rows are there is the only asymmetry worth paying for.
    #[test]
    fn a_relation_the_stream_cannot_name_marks_every_live_view() {
        let at = pos("binlog.000001", 900);
        let items = Arc::new(plan("CREATE VIEW v_items AS SELECT i.id FROM items i"));
        let kinds = Arc::new(plan("CREATE VIEW v_kinds AS SELECT k.id FROM kinds k"));
        let mut slots = vec![
            slot(Some(live(&items, false, None)), None),
            slot(Some(live(&kinds, false, None)), None),
            slot(Some(live(&kinds, true, None)), None),
        ];
        let marked = Engine::postgres_truncate_mark(
            &mut slots,
            &Truncated {
                relations: Vec::new(),
                unnamed: 1,
            },
            &at,
        );
        assert_eq!(
            marked,
            vec![items.name.clone(), kinds.name.clone()],
            "everything maintained, and not the frozen view"
        );
        for s in &slots {
            if let Some(l) = s.live.as_ref().filter(|l| !l.frozen) {
                assert!(l.dirty.all, "{} owes the whole read", l.name);
                assert!(!l.dirty.rebuild, "{} was handed a rebuild", l.name);
            }
        }

        // Named plus unnamed: the unnamed half decides, because the named half cannot say the
        // unnamed one did not touch these views.
        let mut slots = vec![
            slot(Some(live(&items, false, None)), None),
            slot(Some(live(&kinds, false, None)), None),
        ];
        let marked = Engine::postgres_truncate_mark(
            &mut slots,
            &Truncated {
                relations: vec![("db".to_string(), "items".to_string())],
                unnamed: 1,
            },
            &at,
        );
        assert_eq!(
            marked.len(),
            2,
            "the unnamed OID marks what the named one did not"
        );
    }

    /// The other side of the routing: a statement this run's views do not read costs them nothing.
    /// `TRUNCATE` of a table outside every plan is a log line, not a whole read per view — which is
    /// what makes the answer cheaper than the MySQL arm's replan on the stream that says which
    /// relations it emptied.
    #[test]
    fn a_truncate_of_a_table_no_view_reads_marks_nothing() {
        let at = pos("binlog.000001", 900);
        let items = Arc::new(plan("CREATE VIEW v_items AS SELECT i.id FROM items i"));
        let mut slots = vec![
            slot(
                Some(live(&items, false, None)),
                Some(next(&items, pos("binlog.000001", 4), None)),
            ),
            slot(Some(live(&items, false, None)), None),
        ];
        let marked = Engine::postgres_truncate_mark(
            &mut slots,
            &Truncated {
                relations: vec![("db".to_string(), "kinds".to_string())],
                unnamed: 0,
            },
            &at,
        );
        assert!(marked.is_empty(), "no view reads `kinds`: {marked:?}");
        for s in &slots {
            let l = s.live.as_ref().unwrap();
            assert!(
                !l.dirty.all && !l.dirty.rebuild,
                "an unrelated TRUNCATE dirtied the view: {:?}",
                l.dirty.all
            );
            if let Some(n) = s.next.as_ref() {
                assert!(
                    !n.dirty.all && !n.dirty.rebuild && n.since.is_none(),
                    "an unrelated TRUNCATE dirtied the version being built"
                );
            }
        }
    }

    /// The drain queue's two rules hold on the PostgreSQL arm too, which is the only place its
    /// bytes are bounded: a row is charged the record it carries (so `Config::mem`'s bound means
    /// the same amount of WAL on either family), and a beat is dropped rather than queued (one
    /// taken from the queue would move the position past the events behind it).
    #[test]
    fn the_drained_queue_charges_a_postgresql_row_and_drops_its_beat() {
        use crate::pgsrc::stream::PgOp;
        let max = crate::mem::MemoryBudget::fallback().drain_max_bytes;
        let mut d = Drained::new(max);
        d.push(
            Ok(Some(SourceItem::Postgres(PgItem::Heartbeat { wal_end: 1 }))),
            "2/0",
        );
        assert!(
            d.file.is_none() && d.bytes == 0 && d.pop().is_none(),
            "a PostgreSQL beat is not queued, as a binlog beat is not"
        );

        let mut d = Drained::new(max);
        let record = bytes::Bytes::from(vec![b'I'; 100]);
        d.push(
            Ok(Some(SourceItem::Postgres(PgItem::Row {
                rel_id: 16385,
                op: PgOp::Update,
                data: record.clone(),
            }))),
            "2/0",
        );
        assert_eq!(
            d.bytes,
            64 + 100,
            "a row is charged the bytes of the pgoutput record it hands over unmoved"
        );
        assert_eq!(
            d.file.as_deref(),
            Some("2/0"),
            "the position it was read at"
        );
        match d.pop() {
            Some(Ok(Some(SourceItem::Postgres(PgItem::Row {
                rel_id,
                op: PgOp::Update,
                data,
            })))) => {
                assert_eq!(rel_id, 16385);
                assert_eq!(data, record, "the same record, unmoved through the queue");
            }
            other => panic!("the row came back as {other:?}"),
        }
        assert_eq!(d.bytes, 0, "and the queue's total goes back with it");

        let mut d = Drained::new(max);
        d.push(
            Ok(Some(SourceItem::Postgres(PgItem::Begin {
                xid: 1,
                final_lsn: 100,
            }))),
            "2/0",
        );
        d.push(
            Ok(Some(SourceItem::Postgres(PgItem::Commit {
                end: 200,
                cursor: "0/C8".to_string(),
            }))),
            "2/0",
        );
        assert_eq!(
            d.bytes, 128,
            "a boundary is a slot, not a payload: the same flat charge an Other event gets"
        );
    }

    /// The ruling's other half: the arm above is provably unreachable in production, so refusing
    /// is not a silent failure a user can hit. Both doors are checked — the config's (a
    /// `postgres://` source DSN never becomes a run) and the reader's (the family selects the
    /// PostgreSQL arm, and the binlog connect is not a way to it, so no run can stream PostgreSQL
    /// items through a MySQL position).
    #[tokio::test(flavor = "current_thread")]
    async fn the_postgresql_stream_is_refused_before_it_reaches_the_engine() {
        let mut m = std::collections::HashMap::new();
        m.insert(
            "LAZYVIEW_DSN".to_string(),
            "postgres://lv:lv@127.0.0.1:5432/app".to_string(),
        );
        let e = crate::config::Config::from_lookup(|k| m.get(k).cloned())
            .expect_err("a postgres:// LAZYVIEW_DSN is refused by the config");
        assert!(
            e.to_string()
                .contains("PostgreSQL sources are not supported yet"),
            "the config's refusal is not the named one: {e}"
        );

        let opts = mysql_async::Opts::from_url("mysql://lv:lv@127.0.0.1:3306/app")
            .expect("a MySQL-family Opts to hand the wrong family's connect");
        let e = match Reader::connect(
            crate::dialect::Family::Postgres,
            opts,
            7,
            Flavor::MySql,
            &Position {
                file: "mysql-bin.000001".to_string(),
                pos: 4,
            },
            None,
            std::time::Duration::from_secs(1),
            None,
            &[],
        )
        .await
        {
            Ok(_) => panic!(
                "the binlog connect must refuse the PostgreSQL family, not read a \
                            postgres:// DSN as mysql_async's Opts"
            ),
            Err(e) => e,
        };
        assert!(
            e.to_string().contains("connect_postgres"),
            "the refusal does not name the call that opens this family: {e}"
        );
    }

    /// #567: what the operator set becomes the session of the replication connection, and what they
    /// did not set sends no statement at all. The variable's **name** is pinned here, where this file
    /// writes it: a typo is a variable the server has never heard of, which every connect pays for
    /// and no lib test would notice before a real server refused it.
    #[test]
    fn the_session_settings_of_the_replication_connection() {
        use crate::binlog::SessionVar;
        let cfg = |v: Option<&str>| {
            crate::config::Config::from_lookup(|k| match k {
                "LAZYVIEW_DSN" => Some("mysql://lv:lv@127.0.0.1:3306/app".to_string()),
                "LAZYVIEW_NET_WRITE_TIMEOUT_MS" => v.map(str::to_string),
                _ => None,
            })
            .expect("a DSN is a whole config")
        };

        let c = cfg(None);
        assert_eq!(c.net_write_timeout, None, "unset is unset");
        assert!(
            binlog_session(&c).is_empty(),
            "an operator who set nothing sends no statement on the replication connection"
        );
        assert!(
            binlog_session(&cfg(Some("0"))).is_empty(),
            "0 says the same thing as unset, so it says nothing to the server either"
        );

        // The server counts whole seconds, so the value is rounded **up**: the direction that can
        // hurt this setting is the short one (a dump killed before the operator's pause ended).
        for (ms, secs, why) in [
            ("4200", 5, "rounded up to the second the server counts in"),
            ("1500", 2, "the same, at the low end"),
            ("60000", 60, "an exact second stays itself"),
            (
                "500",
                1,
                "the floor of the setting is the server's smallest usable timeout",
            ),
        ] {
            let s = binlog_session(&cfg(Some(ms)));
            assert_eq!(
                s,
                vec![SessionVar::new("net_write_timeout", secs).expect("the engine's own name")],
                "LAZYVIEW_NET_WRITE_TIMEOUT_MS={ms}: {why}",
            );
        }
    }
}

// ---------------------------------------------------------------------------------------------
// #856, live on pg17/pg18/pg19: the one thing the lib tests above cannot say.
//
// They prove the routing over hand-built slots. What only a server answers is the *fact* the
// routing rests on — that a build really can miss a `TRUNCATE`, and that the record the build
// missed is on the stream it resumes from and names the table it was reading:
//
//   1. `ExportSession` exports the snapshot with the slot (the build's moment), and the build's
//      `BuildRead` fetches its rows — three, the state at `consistent_point`;
//   2. while that read's cursor is still open — the build is in flight — another session commits
//      a row (an INSERT: row locks only, so it does not wait behind the read's ACCESS SHARE, and
//      the read's snapshot cannot see it; committing it before the `TRUNCATE` is what makes
//      pgoutput describe the relation to the stream, which a `Truncate` record never does). The
//      read then ends, CLOSE and COMMIT, which is where #856 lives: `TRUNCATE` needs ACCESS
//      EXCLUSIVE, so the statement asked *during* the read waits for it (measured while writing
//      this leg — holding the cursor open across it just stalls the writer until `lock_timeout`),
//      and the record lands in the window every build of any length occupies: after its read,
//      before its swap;
//   3. the build's own content is still the three rows the snapshot had, while the source now has
//      one row — what the swap would have installed is wrong against the source, which is the
//      issue's symptom, shown here rather than argued;
//   4. `PgReader` from `consistent_point` delivers `PgItem::Truncate` for that statement, and its
//      OIDs name exactly the build's table (so the routing is the *named* one, not the unnamed
//      safe side — the row change of (2) is what made pgoutput describe the relation, the fact
//      `src/pgsrc/stream.rs`'s `Truncate` doc documents);
//   5. the whole re-read that the mark owes — the plan's own rendered read, run now at the
//      current state — is the source's content: one row, `7`. That is what the owed sweep restores.
//
// Then the engine's answer, over a slot holding just that build: `postgres_truncate_mark` with
// the names the stream gave must set the build's whole-view ask and pin its `since` at the
// record's position, and must not set a rebuild (S3e's ruling: a TRUNCATE is a refresh). Before
// the mark the build owes nothing at all — that is #856: the rows feed cannot deliver what
// pgoutput never printed (a `TRUNCATE` record has no per-row deletes), and nothing else asked.
//
// The publication is created `WITH (publish = 'insert,update,delete,truncate')`: `pubtruncate` is
// a pre-flight fact (`src/pgsrc/preflight.rs`), and without it the server sends no `Truncate`
// record at all (`tests/pgsrc_items.rs` proves that refusal).
//
// Gated like every in-crate live leg: `LAZYVIEW_TEST_PG_DSNS` names the servers, and
// `LAZYVIEW_TEST_REQUIRE_PG=1` turns a missing one into a failure (`crate::livetest`). CI runs it
// as the `build-truncate` leg of integration-pgsrc (scripts/pgsrc-legs.d/), which is also why
// `src/engine/stream.rs` names `pgsrc` in scripts/ci-cells.sh's map: #856 lived in this file and
// no job this file selected could see it.
// ---------------------------------------------------------------------------------------------
#[cfg(all(test, feature = "service"))]
mod live {
    use super::*;
    use crate::analyze::parse_definition_in;
    use crate::catalog::TableInfo;
    use crate::dialect::Family;
    use crate::engine::slots::tests::{next, pos, slot};
    use crate::engine::*;
    use crate::livetest::{servers, Db, Server};
    use crate::mv::{layout_from, MvCol};
    use crate::pgsrc::build::{BuildRead, ExportSession};
    use crate::pgsrc::catalog::load_table_pg;
    use crate::pgsrc::slot::{slot_name, Slot};
    use crate::pgsrc::stream::{Config as StreamConfig, PgItem, PgOp, PgReader, ResumeFrom};
    use crate::pgsrc::transport::Options;
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    /// How long one `next_item` may take before the leg calls the stream dead (the bound
    /// `tests/pgsrc_items.rs` and `tests/pgsrc_build.rs` use; keepalives keep it well inside).
    const RECV_WAIT: Duration = Duration::from_secs(15);
    /// How long the whole stream may take to deliver what the leg committed.
    const STREAM_DEADLINE: Duration = Duration::from_secs(60);

    /// A session of the leg's server, with the leg's schema on its `search_path`: the plan names
    /// its table the way its operator wrote it (unqualified), and the build read resolves that
    /// name the way any session of this server does (`tests/pgsrc_build.rs`'s reason for the same
    /// setting on its own read sessions).
    async fn session(server: &Server, schema: &str) -> tokio_postgres::Client {
        let (client, conn) = tokio_postgres::connect(&server.dsn, tokio_postgres::NoTls)
            .await
            .expect("a session of the leg's server");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        client
            .batch_execute(&format!("SET search_path TO {schema}"))
            .await
            .expect("the leg's schema on the search_path");
        client
    }

    /// The leg, on one server. Teardown happens before the asserts: a red must leave no slot
    /// holding WAL and no publication behind on a shared server (the pgsrc convention).
    async fn leg(server: &Server) {
        let db = Db::new(server, "eng_trunc").await.unwrap();
        let s = db.schema.clone();
        let tbl = "lv_trunc_orders";
        let publication = format!(
            "lv_trunc_pub_{}_{}",
            std::process::id(),
            std::thread::current().name().map(|n| n.len()).unwrap_or(0)
        );
        let instance = "lv856";
        let wal_slot = slot_name(instance);
        db.exec(&[
            format!("CREATE TABLE {s}.{tbl}(id bigint PRIMARY KEY, v text)"),
            format!("INSERT INTO {s}.{tbl}(id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')"),
            format!(
                "CREATE PUBLICATION {publication} FOR TABLE {s}.{tbl} \
                 WITH (publish = 'insert,update,delete,truncate')"
            ),
        ])
        .await
        .unwrap();

        // The plan and the layout the build would really run: the source's own loader, the
        // analyzer's own planner, `mv::layout_from`'s own layout. Nothing hand-written.
        let src = load_table_pg(&db.client, &s, tbl)
            .await
            .expect("the leg's table as the loader reads it");
        let mut cat: HashMap<(String, String), Arc<TableInfo>> = HashMap::new();
        cat.insert(
            (src.schema.clone(), src.name.clone()),
            Arc::new(src.clone()),
        );
        // The view is written in its source's family: a PostgreSQL catalog plans only a
        // PostgreSQL-family definition.
        let def = parse_definition_in(
            Family::Postgres,
            &format!("CREATE VIEW v_trunc AS SELECT id, v FROM {tbl}"),
        )
        .expect("the leg's view definition");
        let plan = Arc::new(crate::analyzer::plan(&def, &s, &cat).expect("the leg's plan"));
        assert_eq!(
            plan.tables,
            vec![(s.clone(), tbl.to_string())],
            "the plan reads the one table this leg truncates"
        );
        let cols: Vec<MvCol> = ["id", "v"]
            .iter()
            .map(|n| {
                let c = src
                    .columns
                    .iter()
                    .find(|c| c.name == *n)
                    .unwrap_or_else(|| panic!("the loader read no column {n:?}"));
                MvCol {
                    name: c.name.clone(),
                    src_name: c.name.clone(),
                    column_type: c.column_type.clone(),
                    data_type: c.data_type.clone(),
                    charset: c.charset.clone(),
                    collation: c.collation.clone(),
                    nullable: c.nullable,
                }
            })
            .collect();
        let layout = layout_from(&plan, cols).expect("the leg's layout");

        // (1) the build's moment: the slot and the snapshot it exported.
        let export = ExportSession::open(
            &server.dsn,
            &wal_slot,
            &publication,
            &Options {
                connect_timeout: Duration::from_secs(10),
                status_interval: Duration::from_millis(500),
            },
        )
        .await
        .expect("the export session");
        let exported = export.export().await.expect("the export");
        assert!(
            exported.consistent_point > 0,
            "{}: the slot answered its position",
            server.flavor
        );

        // (2) the build read, open across everything that follows. The export session sits idle
        // for the read's whole life (its next command would retire the snapshot).
        let read_client = session(server, &s).await;
        let mut read = BuildRead::start(&read_client, &layout, &plan, &exported)
            .await
            .expect("the build read on the exported snapshot");
        let mut build_rows = Vec::new();
        read.next_chunk(
            crate::pgsrc::build::ChunkRows::new(100).expect("100 rows is a chunk"),
            &mut build_rows,
        )
        .await
        .expect("the build's rows");
        assert_eq!(
            build_rows.len(),
            3,
            "{}: the read sees the committed state of its snapshot, the three rows before the \
             build was interrupted",
            server.flavor
        );

        // (3) the mid-build row, on its own session while the read's cursor is still open: an
        // INSERT takes row locks only, so it neither waits behind the read's ACCESS SHARE nor is
        // seen by the read's snapshot, and it is the change that makes pgoutput describe the
        // relation to the stream.
        let writer = session(server, &s).await;
        writer
            .batch_execute(&format!(
                "INSERT INTO {s}.{tbl}(id, v) VALUES (4, 'during')"
            ))
            .await
            .expect("the mid-build row, committed while the build read was open");
        // The read ends here — CLOSE and COMMIT — and the `TRUNCATE` follows at once: the window
        // a build actually races in, after its read and before its swap. (Asked *during* the read
        // it would wait: ACCESS SHARE against ACCESS EXCLUSIVE. That is why this leg does not hold
        // the cursor across the statement, and it is the same ordering a running engine meets,
        // where the read is what the swap waits for.)
        read.finish().await.expect("the build read's cursor closes");
        drop(read_client);
        writer
            .batch_execute(&format!(
                "TRUNCATE TABLE {s}.{tbl}; \
                 INSERT INTO {s}.{tbl}(id, v) VALUES (7, 'after')"
            ))
            .await
            .expect("the TRUNCATE and the post-TRUNCATE row, after the read ended");
        let current: Vec<String> = writer
            .query(&format!("SELECT id::text FROM {s}.{tbl} ORDER BY id"), &[])
            .await
            .unwrap()
            .iter()
            .map(|r| r.try_get::<_, Option<String>>(0).unwrap().unwrap())
            .collect();
        assert_eq!(
            current,
            vec!["7".to_string()],
            "{}: the source right now has the post-TRUNCATE row alone",
            server.flavor
        );
        drop(writer);

        // (4) the stream the build resumes from: the record, and the name it belongs to.
        let mut reader = PgReader::connect(&StreamConfig {
            dsn: &server.dsn,
            instance_id: instance,
            publication: &publication,
            connect_timeout: Duration::from_secs(10),
            status_interval: Duration::from_millis(500),
            resume_from: ResumeFrom::FirstStream,
        })
        .await
        .expect("the stream of the slot the build exported");
        let deadline = Instant::now() + STREAM_DEADLINE;
        let mut record: Option<(Vec<u32>, String)> = None;
        let mut row_before = false;
        let mut commit_end = 0u64;
        while Instant::now() < deadline && commit_end == 0 {
            let item = tokio::time::timeout(RECV_WAIT, reader.next_item())
                .await
                .expect("an item within the recv bound")
                .expect("the stream stays readable")
                .expect("the server does not end the stream");
            match item {
                PgItem::Row {
                    op: PgOp::Insert, ..
                } => {
                    if record.is_none() {
                        row_before = true;
                    }
                }
                PgItem::Truncate { rel_ids } => record = Some((rel_ids, String::new())),
                PgItem::Commit { end, cursor } if record.is_some() => {
                    record.as_mut().expect("checked").1 = cursor;
                    commit_end = end;
                }
                _ => {}
            }
        }
        let (rel_ids, cursor) = record.expect(
            "the TRUNCATE record reaches the stream the build resumes from: the build's read \
             covered the slot's point and the stream above it is what carries the record",
        );
        assert!(
            row_before,
            "{}: the mid-build row arrived before the record (pgoutput describes a relation with \
             its first row change, never inside a Truncate record)",
            server.flavor
        );
        assert!(
            commit_end >= exported.consistent_point,
            "{}: the record's transaction is above the point the build read covered",
            server.flavor
        );
        // The names, from the stream's own cache: this is what `on_postgres_truncate` asks the
        // reader for, and what `postgres_truncate_mark` routes on.
        let relations: Vec<(String, String)> = rel_ids
            .iter()
            .map(|oid| {
                let t = reader.table(*oid).unwrap_or_else(|e| {
                    panic!(
                        "{}: the stream names the relation it emptied: {e:#}",
                        server.flavor
                    )
                });
                (t.schema.clone(), t.name.clone())
            })
            .collect();
        drop(reader);

        // (5) what the owed whole read restores: the plan's own rendered read, run now at the
        // current state — the statement the flush's sweep runs for a whole-view ask — is the
        // source's content. The build's rows came from the snapshot; this is what the mark buys.
        // Read here, before the teardown drops the leg's schema out from under it.
        let sweep_sql = crate::pgsrc::build::build_read_sql(&layout, &plan)
            .expect("the plan's PostgreSQL read");
        let sweep_client = session(server, &s).await;
        let swept: Vec<String> = sweep_client
            .query(&sweep_sql, &[])
            .await
            .expect("the whole-view read the owed sweep runs")
            .iter()
            .map(|r| {
                r.try_get::<_, Option<String>>(0)
                    .unwrap()
                    .unwrap_or_default()
            })
            .collect();
        drop(sweep_client);

        // Teardown, before the asserts: the export session, then the slot (WAL) and the
        // publication, each on its own session. (The read closed above, where its end is part of
        // the sequence this leg walks.)
        drop(export);
        let admin = session(server, "public").await;
        let handle =
            Slot::named(admin, &wal_slot).expect("the slot the build exported, to drop it");
        let _ = handle.drop().await;
        let admin = handle.into_client();
        let _ = admin
            .batch_execute(&format!("DROP PUBLICATION IF EXISTS {publication}"))
            .await;
        drop(admin);
        db.cleanup().await;

        // The build's own content, still the snapshot's three rows (the `BuildRead` above was the
        // whole read, so this is the table its swap would have installed), and the source's one
        // row: wrong against the source, which is the issue's symptom, and the two are not equal.
        assert_ne!(
            build_rows.len(),
            current.len(),
            "{}: the built content and the source must not agree here — the leg's point is that \
             the swap on its own installs rows the source removed",
            server.flavor
        );
        assert_eq!(
            relations,
            vec![(s.clone(), tbl.to_string())],
            "{}: the record names the build's own table",
            server.flavor
        );

        assert_eq!(
            swept,
            vec!["7".to_string()],
            "{}: the whole re-read the mark owes reads the source as it is now",
            server.flavor
        );

        // The engine's answer over a slot holding just that build. Before it: the build owes
        // nothing, which is #856 — pgoutput printed no per-row deletes for the rows feed to
        // buffer, and the mark that would have asked for a whole read never reached `next`.
        let at = pos(&cursor, 0);
        // The slot state comes from a blocking thread: the engine's test helpers hand a `Next` a
        // task handle built on its own current-thread runtime (`slots::tests::idle_task`), which
        // the sync lib tests build on a plain thread — the same environment here.
        let (plan_a, at_a) = (plan.clone(), at.clone());
        let mut slots = tokio::task::spawn_blocking(move || {
            vec![slot(None, Some(next(&plan_a, at_a.clone(), None)))]
        })
        .await
        .expect("the blocking thread built the slot");
        let n = slots[0].next.as_ref().expect("the test's build");
        assert!(
            !n.dirty.all && !n.dirty.rebuild && n.since.is_none(),
            "{}: a build whose source was truncated arrives owing nothing (that is the bug's \
             other half: nothing else ever asks)",
            server.flavor
        );
        let marked = Engine::postgres_truncate_mark(
            &mut slots,
            &Truncated {
                relations: relations.clone(),
                unnamed: 0,
            },
            &at,
        );
        assert_eq!(
            marked,
            vec![plan.name.clone()],
            "{}: the view of the build the record emptied",
            server.flavor
        );
        let n = slots[0].next.as_ref().expect("the test's build");
        assert!(
            n.dirty.all,
            "{}: the build got no whole-view ask: its swap would install the three rows its \
             snapshot had, into a source with one row",
            server.flavor
        );
        assert!(
            !n.dirty.rebuild,
            "{}: a TRUNCATE is a refresh, for a build as for a live view (S3e's ruling)",
            server.flavor
        );
        assert_eq!(
            n.since,
            Some(at.clone()),
            "{}: the saved position does not pass the record the build still owes",
            server.flavor
        );

        // And the same record against a view that reads none of it costs that build nothing: the
        // leg's routing is the named one, not the safe side.
        let other = Arc::new(plan_of(server, "v_trunc_other", "lv_trunc_kinds").await);
        let (other_a, at_a) = (other.clone(), at.clone());
        let mut slots = tokio::task::spawn_blocking(move || {
            vec![slot(None, Some(next(&other_a, at_a.clone(), None)))]
        })
        .await
        .expect("the blocking thread built the second slot");
        let marked = Engine::postgres_truncate_mark(
            &mut slots,
            &Truncated {
                relations,
                unnamed: 0,
            },
            &at,
        );
        assert!(
            marked.is_empty() && !slots[0].next.as_ref().unwrap().dirty.all,
            "{}: a build of a view that reads none of the emptied relations owes no sweep",
            server.flavor
        );
    }

    /// A second view, over a table this leg never touches (the routing's "no other" side needs a
    /// real plan over a real catalog too, not a hand-built one).
    async fn plan_of(server: &Server, view: &str, tbl: &str) -> ViewPlan {
        let db = Db::new(server, "eng_trunc2").await.unwrap();
        let s = db.schema.clone();
        db.exec(&[format!("CREATE TABLE {s}.{tbl}(id bigint PRIMARY KEY)")])
            .await
            .unwrap();
        let src = load_table_pg(&db.client, &s, tbl)
            .await
            .expect("the leg's second table");
        let mut cat: HashMap<(String, String), Arc<TableInfo>> = HashMap::new();
        cat.insert(
            (src.schema.clone(), src.name.clone()),
            Arc::new(src.clone()),
        );
        let def = parse_definition_in(
            Family::Postgres,
            &format!("CREATE VIEW {view} AS SELECT id FROM {tbl}"),
        )
        .expect("the leg's second definition");
        let plan = crate::analyzer::plan(&def, &s, &cat).expect("the leg's second plan");
        assert_eq!(plan.tables, vec![(s, tbl.to_string())]);
        db.cleanup().await;
        plan
    }

    /// #856 live: a `TRUNCATE` committed while the first build's read is open is invisible to that
    /// read, is on the stream the build resumes from, names the build's table, and is what the
    /// build's whole-view ask is for. See this module's header for the whole sequence.
    #[tokio::test]
    async fn a_truncate_during_a_build_reaches_the_build_and_its_whole_read_restores_the_source() {
        const TEST: &str =
            "a_truncate_during_a_build_reaches_the_build_and_its_whole_read_restores_the_source";
        let Some(servers) = servers(TEST) else {
            return;
        };
        for server in &servers {
            leg(server).await;
        }
    }
}
