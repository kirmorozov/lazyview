//! The PostgreSQL source's visibility fence (issue #57, PR S3a): the gate between "the stream
//! delivered a transaction" and "the engine may read the sources, persist the cursor and ack the
//! slot".
//!
//! A pgoutput `Commit` record means the server wrote the commit; it does not mean a reader opening
//! a snapshot right now sees the rows — binlog events, and their logical-replication counterparts,
//! race the visibility they describe. The MySQL family answers that question with GTID sets, the
//! consistent-snapshot position and the commit-order row ([`crate::fence`], which **only**
//! `crate::source::mysql` calls and which #57 rules out for PostgreSQL: "the commit-order fence is
//! not ported"). PostgreSQL answers it exactly, from the server's own snapshot:
//!
//! ```text
//!   SELECT pg_catalog.pg_current_snapshot()::text      -- xmin:xmax:xid,xid,...
//! ```
//!
//! That text is the whole answer: a transaction is visible when its id is below `xmin`, or below
//! `xmax` and not in the list of those still running ([`Snapshot::sees`]). It is judged here and not by
//! `pg_visible_in_snapshot`, because pgoutput names a transaction by its low 32 bits while that
//! function takes the full 64-bit id: on a cluster that has used more than 2^32 ids a bare cast names
//! a transaction of the first epoch, which every snapshot calls visible. On the 32-bit ring the two
//! sides compare as they are ([`precedes`]), and no epoch has to be guessed.
//!
//! What a snapshot sees, every later snapshot of the same server sees. So the sources may be read in
//! any transaction opened after this answer, and the question needs no transaction of its own.
//!
//! # The cost, stated (owner's rule: no hidden cost)
//!
//! - **Per flush**: one statement, one round trip, whatever the batch holds; none for an empty batch.
//!   The ordinary catalog session has a server-side statement timeout. The batch and the snapshot's
//!   retained running-id list are each capped at [`MAX_UNPROVEN`] (8192) ids; an oversized running
//!   list is marked and fails closed rather than being truncated.
//! - **Per event**: none. The xids are the ones the reader already recorded per `Begin` (S2g);
//!   this module reads a finished [`Batch`] and never touches the stream.
//!
//! # What this layer deliberately does not do
//!
//! - **It never adds a visibility delay.** `LAZYVIEW_VISIBILITY_DELAY_MS` is a MySQL-family fallback
//!   for a server that could not answer exactly; a PostgreSQL server answers exactly, so the delay
//!   flag stays unset for this arm (#57). `Unknown` is a query failure (including the catalog
//!   session's bounded statement timeout), and the engine's entry to the MySQL mechanisms refuses
//!   a PostgreSQL source outright (the `fence()` guard of `src/engine/fence.rs`, a real `Err` a
//!   release build keeps, pinned by this module's structural test).
//! - **It never retries.** [`Outcome::transient`] classifies the failure behind an `Unknown` the
//!   way [`super::transport::is_transient`] classifies the walsender's — the one retry policy is
//!   the supervisor's at the network edge, run by whoever drives the stream loop.
//! - **It never acks and never rebuilds.** The verdict goes to [`super::slot::FlushPoint`], which
//!   only ever moves an ack on `Exact`; what a `NotYet`/`Unknown` costs is a flush, not a view.
//! - **It is not [`crate::fence`].** No PostgreSQL-source module calls the commit-order fence.
//!
//! # Why a `NotYet` is almost unreachable — and still correct
//!
//! pgoutput delivers a transaction's records when it commits, so an xid in the batch names an
//! already-committed transaction and the snapshot sees it. `NotYet` is the
//! answer for a transaction the snapshot still counts as in progress: a commit whose WAL was decoded
//! while its backend still waits for a synchronous standby, or an xid whose commit the stream had
//! *not* seen — which the live leg drives on a real server with a held-open session. It is exactly
//! the state a flush must not read over. The fence does not assume its caller's batch is
//! committed-only; it asks the server.

use std::future::Future;

use anyhow::{anyhow, Context, Error, Result};
use tokio_postgres::error::SqlState;
use tokio_postgres::GenericClient;

use crate::source::FenceVerdict;

/// How many transactions the batch holds at most. A batch that reaches it between two flushes is not
/// an error and not a reason to stop: the reader asks for a snapshot itself and drops what it proves
/// ([`super::stream::PgReader::next_item`]), one statement per this many transactions. So a backlog of
/// any length passes through, and the memory stays at 32 KiB.
pub const MAX_UNPROVEN: usize = 8192;

/// The transactions the stream delivered that no snapshot has been seen to contain yet: what one fence
/// call compares against the server's snapshot. Owned by [`super::stream::PgReader`].
///
/// **Emptied by proof, not by the ack.** A committed transaction that one snapshot sees is in every
/// later snapshot of the same server, so once proven it never has to be asked about again — whatever
/// becomes of the save and the ack. Those follow the saved position, which a running build or a target
/// that is down holds still for as long as it lasts; a batch that waited for them would fill in
/// minutes on a busy source, and neither restarting the stream nor holding it would empty it. The proof
/// is about one server: a batch starts empty with each [`super::stream::PgReader`], so nothing proven
/// on one connection is believed on the next, which may reach another server.
#[derive(Debug, Default)]
pub struct Batch {
    /// The ids the `Begin`s carried — the only place on the wire they exist (S2g) — oldest first.
    xids: Vec<u32>,
    /// A `Begin` carried xid `0`, which names no transaction a snapshot can judge: the fence cannot
    /// answer for the whole batch, and must say so.
    unsure: bool,
    /// This full batch has been reported ([`Self::report_stuck`]).
    reported: bool,
}

impl Batch {
    /// The reader saw this transaction's `Begin`, and made room first when the batch was full. Cost:
    /// one `u32` push per transaction, never per row (S2g's stated price for knowing the xid).
    pub fn record(&mut self, xid: u32) {
        debug_assert!(!self.is_full(), "the reader makes room before it records");
        if xid == 0 {
            // Unanswerable from here on, rather than the record dropped — dropping is how a wrong
            // `Exact` would be earned. No verdict can follow, so the rest need not be kept either.
            self.unsure = true;
            self.xids = Vec::new();
        }
        if !self.unsure {
            self.xids.push(xid);
        }
    }

    /// Drops every transaction `snapshot` sees; those it does not see yet stay for the next question.
    fn prove(&mut self, snapshot: &Snapshot) {
        self.xids.retain(|x| !snapshot.sees(*x));
        self.reported &= self.is_full();
    }

    /// Whether the next `Begin` has to wait for a proof.
    pub fn is_full(&self) -> bool {
        self.xids.len() >= MAX_UNPROVEN
    }

    /// Whether nothing is owed a verdict.
    pub fn is_empty(&self) -> bool {
        self.xids.is_empty() && !self.unsure
    }

    /// Whether a `Begin` carried xid `0`, so that the snapshot cannot answer for the batch as a whole.
    /// [`super::stream::PgReader::flush_and_ack`] asks this to tell its caller that the stream has to
    /// be re-opened at the saved cursor: waiting would not change the answer.
    pub fn is_unsure(&self) -> bool {
        self.unsure
    }

    /// The ids still owed a verdict, oldest first: what [`super::stream::PgReader::unproven`] hands
    /// the live legs to check against the stream.
    pub fn as_slice(&self) -> &[u32] {
        &self.xids
    }

    /// Whether a batch that is full after a proof still has to be reported: `true` once, until room
    /// was made again.
    pub(crate) fn report_stuck(&mut self) -> bool {
        !std::mem::replace(&mut self.reported, true)
    }
}

/// Transaction-id "before", the modular rule PostgreSQL's own `TransactionIdPrecedes` applies:
/// ids are a ring, and `a` precedes `b` when `b - a` (as an unsigned 32-bit wrap) is less than
/// half the ring. A plain `<` is wrong across a wraparound — the very window where a fence that
/// guessed would ack WAL it had not checked.
fn precedes(a: u32, b: u32) -> bool {
    a != b && b.wrapping_sub(a) < (1 << 31)
}

/// The largest running-id list retained from one server snapshot. It is the same bound as the
/// reader's batch: a snapshot with more running transactions is not truncated into an answer, but
/// is marked and fails closed for every id between `xmin` and `xmax`.
const MAX_SNAPSHOT_RUNNING: usize = MAX_UNPROVEN;

/// An upper bound on the text form: two u64 decimal ids and colons, plus at most
/// [`MAX_SNAPSHOT_RUNNING`] u64 ids and commas, with room for a trailing newline. Rejecting a
/// longer input before `trim`/`split` keeps the whole parse, not just the Vec, bounded.
const MAX_SNAPSHOT_TEXT: usize = 2 * 20 + 2 + MAX_SNAPSHOT_RUNNING * 21 + 1;

/// A server snapshot, as `pg_snapshot` prints it (`xmin:xmax:xid,xid,...`), in the 32-bit ids pgoutput
/// names a transaction by. The server never lets two ids it still compares lie more than half the ring
/// apart, so the low halves order them as the full ids do.
#[derive(Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// The oldest transaction still running: everything before it is over.
    xmin: u32,
    /// The first id not handed out yet: nothing from here on is over.
    xmax: u32,
    /// Those between the two that were still running, ordered for the lookup. At most
    /// [`MAX_SNAPSHOT_RUNNING`] entries are retained.
    running: Vec<u32>,
    /// The server listed more running ids than [`MAX_SNAPSHOT_RUNNING`]. Keeping only a prefix could
    /// hide a running xid and wrongly prove it visible, so this instead withholds every verdict in
    /// the ambiguous interval.
    running_overflow: bool,
}

impl Snapshot {
    /// Reads the server's text. A text of another shape is an error: a snapshot that was not
    /// understood sees nothing. The running-id walk and its Vec are both capped at
    /// [`MAX_SNAPSHOT_RUNNING`]; overflow is represented by `running_overflow`, never by dropping
    /// the unseen suffix and treating the prefix as complete.
    pub fn parse(text: &str) -> Result<Self> {
        if text.len() > MAX_SNAPSHOT_TEXT {
            return Err(anyhow!(
                "the server snapshot text exceeds {MAX_SNAPSHOT_TEXT} bytes"
            ));
        }
        // The full ids are 64-bit; the low half is the one the stream knows.
        let id = |s: &str| s.parse::<u64>().map(|v| v as u32);
        let parsed = || -> Option<Self> {
            let mut parts = text.trim().splitn(3, ':');
            let xmin = id(parts.next()?).ok()?;
            let xmax = id(parts.next()?).ok()?;
            let running_text = parts.next()?;
            // A valid list of N non-empty ids has at least 2*N-1 bytes. This capacity therefore
            // needs no growth for an accepted list, while remaining capped at the explicit bound.
            let capacity = (running_text.len().saturating_add(1) / 2).min(MAX_SNAPSHOT_RUNNING);
            let mut running = Vec::with_capacity(capacity);
            let mut running_overflow = false;
            if !running_text.is_empty() {
                for value in running_text.split(',') {
                    if running.len() == MAX_SNAPSHOT_RUNNING {
                        running_overflow = true;
                        break;
                    }
                    running.push(id(value).ok()?);
                }
            }
            running.sort_unstable();
            Some(Self {
                xmin,
                xmax,
                running,
                running_overflow,
            })
        };
        match parsed() {
            Some(snapshot) => Ok(snapshot),
            None => {
                // Keep the established error wording for ordinary malformed input, but never
                // format an unbounded server string into a second allocation.
                let end = text.char_indices().nth(80).map_or(text.len(), |(at, _)| at);
                Err(anyhow!(
                    "`{}` is not a snapshot (xmin:xmax:xid,xid,...)",
                    &text[..end]
                ))
            }
        }
    }

    /// Whether this snapshot sees what the transaction `xid` committed — the rule of the server's own
    /// `pg_visible_in_snapshot`, for an id given by its low 32 bits. pgoutput delivers no transaction
    /// that aborted, so "over" means committed here. If the running list overflowed its bound, only
    /// ids before `xmin` are proven; every id in the ambiguous interval stays unproven.
    pub fn sees(&self, xid: u32) -> bool {
        precedes(xid, self.xmin)
            || (precedes(xid, self.xmax)
                && !self.running_overflow
                && self.running.binary_search(&xid).is_err())
    }
}

/// What one fence call answered for one flush.
#[derive(Debug)]
pub struct Outcome {
    /// The verdict, for [`super::slot::FlushPoint::fence`] and the flush that waits on it.
    pub verdict: FenceVerdict,
    /// The failure behind an `Unknown`, kept for the caller's retry policy and the operator's
    /// message — `None` on every `Exact`/`NotYet` and on the vacuous `Exact` of an empty batch.
    pub error: Option<Error>,
}

impl Outcome {
    /// Whether the failure behind an `Unknown` says "the server or the wire is the problem, try
    /// again": the driver's closed session, the connection-exception class (`08xxx`), the
    /// server-side shutdowns, and the two conflicts a read transaction can lose. A classifier,
    /// never a retry — the one policy is the supervisor's at the network edge, the way
    /// [`super::transport::is_transient`] is the walsender's list.
    pub fn transient(&self) -> bool {
        self.driver_errors().any(|pe| {
            pe.is_closed()
                || pe.as_db_error().is_some_and(|db| {
                    db.code().code().starts_with("08")
                        || [
                            SqlState::ADMIN_SHUTDOWN,
                            SqlState::CRASH_SHUTDOWN,
                            SqlState::CANNOT_CONNECT_NOW,
                            SqlState::T_R_SERIALIZATION_FAILURE,
                            SqlState::T_R_DEADLOCK_DETECTED,
                        ]
                        .iter()
                        .any(|s| db.code() == s)
                })
        })
    }

    /// Whether the failure behind an `Unknown` is the driver saying the session that asks the fence
    /// is closed: its connection task has ended, so this client answers every later statement the
    /// same way and no later flush on it can earn an `Exact`. A fact about the session, not a retry
    /// policy — [`flush_step`] turns it into a re-open, which is the one way to a session that can
    /// be asked again.
    pub fn session_closed(&self) -> bool {
        self.driver_errors().any(tokio_postgres::Error::is_closed)
    }

    /// Why the fence answered `Unknown`, for the operator's line: the first [`ERROR_LINKS`] links of
    /// [`Self::error`] joined with `": "`, as `{:#}` joins them, and nothing past them. `None` on every
    /// `Exact`/`NotYet`.
    pub(crate) fn reason(&self) -> Option<Reason<'_>> {
        self.error.as_ref().map(Reason)
    }

    /// The driver errors among the first [`ERROR_LINKS`] links of [`Self::error`]: what the two
    /// classifiers read. At most [`ERROR_LINKS`] downcasts (a type-id compare each), no allocation.
    fn driver_errors(&self) -> impl Iterator<Item = &tokio_postgres::Error> {
        self.error
            .iter()
            .flat_map(|e| e.chain().take(ERROR_LINKS))
            .filter_map(|c| c.downcast_ref::<tokio_postgres::Error>())
    }
}

/// How many links of an [`Outcome::error`] this module ever reads ([`Outcome::transient`],
/// [`Outcome::session_closed`], [`Outcome::reason`]): each reads `chain().take(ERROR_LINKS)`, so its
/// cost is this constant, whatever the error says it was caused by. The bound comes from
/// construction: every `Outcome::error` is made by [`unknown`] in this file, from one of the failures
/// [`verdict_from`] meets, so its links are known —
/// - link 0, on every error: the context [`unknown`] adds;
/// - link 1: the driver's `tokio_postgres::Error` of a failed statement (the `?` on `query_one` in
///   [`PgSession::snapshot`]); or the column context of its `try_get`; or the whole reason when no
///   driver took part ([`Snapshot::parse`]'s refusal, the xid-0 refusal in [`verdict_from`]);
/// - link 2: the driver's error under that column context, or the cause the driver keeps under a
///   statement's error (`tokio_postgres::Error::source`: its `DbError`, `io::Error`, ...);
/// - link 3: the cause the driver keeps under the `try_get` error.
///
/// So the driver's own error is never past link 2, and its cause, where tokio-postgres keeps the
/// reason (its `Display` names the kind alone, 0.7.19 `src/error/mod.rs` 380-411), never past link 3.
/// What lies deeper is that cause's own `source()` chain, built by the driver's dependencies.
/// `a_closed_fence_session_and_an_xid_zero_reopen_the_stream` and
/// `a_session_that_cannot_be_reached_is_unknown_not_a_dead_stream` find the real driver's closed flag
/// inside this bound.
pub(crate) const ERROR_LINKS: usize = 4;

/// [`Outcome::reason`]: at most [`ERROR_LINKS`] links of the error, joined with `": "`.
pub(crate) struct Reason<'a>(&'a Error);

impl std::fmt::Display for Reason<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, link) in self.0.chain().take(ERROR_LINKS).enumerate() {
            if i > 0 {
                f.write_str(": ")?;
            }
            write!(f, "{link}")?;
        }
        Ok(())
    }
}

/// What a flush does with one fence answer (#57, E3c): the PostgreSQL arm of the engine's flush asks
/// this, BEFORE it reads the sources, and does exactly what it says. The order it guards is the
/// module's: no source read, no save and no ack on a batch the server has not seen whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushStep {
    /// `Exact`: every transaction the stream delivered is visible to a snapshot taken now. Read the
    /// sources, save the cursor, and only then ack the saved position
    /// ([`super::stream::PgReader::flush_and_ack`]).
    Read,
    /// `NotYet`, or an `Unknown` the same session can be asked again about (a statement timeout, a
    /// lost serialization conflict, a snapshot text that did not parse): read nothing, save nothing,
    /// ack nothing — everything stays buffered and owed, and the next flush asks again. What a hold
    /// costs is a flush, never a view, and never a visibility delay.
    Hold,
    /// Re-open the stream at the saved cursor before the next flush, with nothing read, saved or
    /// acked. Two causes, both permanent for the reader that has them: a `Begin` carried xid 0, which
    /// no snapshot can answer for ([`Batch::is_unsure`]), or the session that asks the fence is closed
    /// ([`Outcome::session_closed`]), so no later question on it is answered. Holding on either would
    /// hold the slot's WAL for as long as the process runs; a re-open is a new reader with a new
    /// session and an empty batch, admitted again by both saved-cursor gates.
    Reopen,
}

/// The one mapping from a fence answer to a flush's step ([`FlushStep`]). `batch` is the batch the
/// answer was given for, asked after the answer: it says whether xid 0 made it unanswerable.
///
/// Pure, and asked once per flush (never per event). Cost per call: one tag test on `Exact`; on any
/// other verdict one `bool` read ([`Batch::is_unsure`]) and, when it is false and an error is
/// carried, [`Outcome::session_closed`]: at most [`ERROR_LINKS`] links, one type-id compare and, on a
/// driver error, one field compare each. No allocation, no query.
pub fn flush_step(outcome: &Outcome, batch: &Batch) -> FlushStep {
    match outcome.verdict {
        FenceVerdict::Exact => FlushStep::Read,
        _ if batch.is_unsure() || outcome.session_closed() => FlushStep::Reopen,
        FenceVerdict::NotYet | FenceVerdict::Unknown => FlushStep::Hold,
    }
}

/// Whether an own-read window (#811) may close on a PostgreSQL source (#57, E3c): `until` is the
/// server's WAL end read once the target was back (`pg_current_wal_lsn()`, after its own read), and
/// `read` how far this flush's stream has read. The window closes only when the fence of this flush
/// answered `Exact` AND the stream has read up to `until`: reading past the WAL end proves every
/// transaction committed before it was *delivered*, and only the `Exact` proves the reads of this
/// flush *saw* them — a commit still waiting on a synchronous standby is in the WAL and invisible.
/// So a `NotYet` or `Unknown` keeps the window open whatever the LSNs say, and the LSN order decides
/// only within an `Exact`. `None` (the end was not read yet) keeps it open too.
///
/// Pure, one comparison per window per flush; nothing per event.
pub fn own_read_over(verdict: FenceVerdict, until: Option<u64>, read: u64) -> bool {
    verdict == FenceVerdict::Exact && until.is_some_and(|end| end <= read)
}

/// The one statement: the snapshot of this very statement, as text (the same all-`::text` rule
/// `crate::pgsrc::catalog` and the slot's statements follow: nobody should assume a client-side mapping
/// of `pg_snapshot`). It is NOT NULL, so the read is `try_get` on `String` — a NULL is the read
/// failing, not an answer, and `Row::get` would panic instead of saying so (lv-super's rule for every
/// PostgreSQL row read).
const SNAPSHOT_SQL: &str = "SELECT pg_catalog.pg_current_snapshot()::text";

/// The statement as a seam, so the fence's *decisions* — when to ask, and what every answer means —
/// are unit-testable with no server in sight, exactly the way the `LockBeat` trait of
/// `src/engine/fence.rs` scripts the lock task. The real implementation is [`PgSession`], over any
/// [`GenericClient`]; the unit tests drive a scripted one. A statement failure is a `Result::Err` here
/// and becomes an `Unknown` only in [`verdict_from`], so the mapping is testable too.
pub(crate) trait FenceServer {
    /// The snapshot the server takes now, as it prints it.
    fn snapshot(&mut self) -> impl Future<Output = Result<String>> + Send;
}

/// The [`FenceServer`] the product runs: [`SNAPSHOT_SQL`] on one [`GenericClient`] session.
pub(crate) struct PgSession<'a, C> {
    pub(crate) client: &'a C,
}

impl<C: GenericClient + Sync> FenceServer for PgSession<'_, C> {
    async fn snapshot(&mut self) -> Result<String> {
        self.client
            .query_one(SNAPSHOT_SQL, &[])
            .await?
            .try_get(0)
            .context("the snapshot column (text cast of pg_snapshot, NOT NULL)")
    }
}

/// The fence, live: what the server's snapshot says about the batch's xids.
///
/// One call is one flush's wait: `Exact` means every transaction delivered so far is visible in a
/// snapshot taken now, so the flush may read the sources, persist the cursor and ack the slot;
/// `NotYet` means one of them is not (hold everything, fence again next flush); `Unknown` means
/// the server could not be asked — the only source of that verdict is a failed statement, and
/// [`Outcome::error`] carries why. It adds no visibility delay and never retries; the catalog
/// session's statement timeout bounds the one wait, and it issues no query when the batch owes no
/// verdict: a stream that delivered nothing costs this module nothing (that
/// `Exact` is vacuous and cannot advance an ack past anything — [`super::slot::FlushPoint`] moves
/// only on boundaries the caller passes with it).
///
/// What the snapshot proved leaves `batch`, with every verdict ([`Batch`] says why that is sound). The
/// batch changes only once the answer is in hand, so a call dropped half-way is simply asked again.
pub async fn visibility<C: GenericClient + Sync>(client: &C, batch: &mut Batch) -> Outcome {
    verdict_from(&mut PgSession { client }, batch).await
}

/// The only place a verdict is made, and unit-testable without a server because the statement it needs
/// arrives through the [`FenceServer`] seam. Every failure becomes an `Unknown` carrying its error — no
/// panic, no retry, and no added visibility delay.
pub(crate) async fn verdict_from<S: FenceServer + ?Sized>(
    server: &mut S,
    batch: &mut Batch,
) -> Outcome {
    if batch.unsure {
        // Saying `Exact` on the part we could check would ack WAL for the part we could not.
        return unknown(
            anyhow!(
                "a Begin carried xid 0, which no snapshot can judge: the fence answers for every \
                 delivered transaction or for none"
            ),
            "before any question was asked",
        );
    }
    if batch.is_empty() {
        // Nothing delivered since the last proof: no query at all.
        return Outcome {
            verdict: FenceVerdict::Exact,
            error: None,
        };
    }
    match server.snapshot().await.and_then(|t| Snapshot::parse(&t)) {
        Ok(snapshot) => {
            batch.prove(&snapshot);
            Outcome {
                verdict: if batch.is_empty() {
                    FenceVerdict::Exact
                } else {
                    FenceVerdict::NotYet
                },
                error: None,
            }
        }
        Err(e) => unknown(e, "reading the server's snapshot"),
    }
}

/// The one shape a failure takes here: `Unknown` with the error carried for the caller's policy —
/// never a delay (#57: on the floor's majors a configured visibility delay is not an answer),
/// never an `Err` that would read as a dead stream.
fn unknown(e: Error, what: &str) -> Outcome {
    Outcome {
        verdict: FenceVerdict::Unknown,
        error: Some(e.context(format!("the PostgreSQL xid fence: {what}"))),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// The scripted [`FenceServer`]: the snapshots it answers with, in order, and how often it was
    /// asked — "an empty batch asks nothing" is a claim about the questions, not only the verdict.
    struct Scripted {
        answers: std::collections::VecDeque<Result<&'static str, &'static str>>,
        asked: usize,
    }

    impl Scripted {
        fn says(answers: &[Result<&'static str, &'static str>]) -> Self {
            Self {
                answers: answers.iter().copied().collect(),
                asked: 0,
            }
        }
    }

    impl FenceServer for Scripted {
        async fn snapshot(&mut self) -> Result<String> {
            self.asked += 1;
            match self
                .answers
                .pop_front()
                .expect("a question the test scripted")
            {
                Ok(v) => Ok(v.to_string()),
                Err(e) => Err(anyhow!(e)),
            }
        }
    }

    fn batch(xids: &[u32]) -> Batch {
        let mut b = Batch::default();
        xids.iter().for_each(|x| b.record(*x));
        b
    }

    fn snapshot_text(n: usize) -> String {
        let running = (100..100 + n as u32)
            .map(|x| x.to_string())
            .collect::<Vec<_>>()
            .join(",");
        format!("100:{}:{running}", 100 + n as u32 + 1)
    }

    /// Count the parser at a small list and at one past its bound: both pay one Vec allocation,
    /// never one allocation per id, and overflow fails closed instead of truncating the answer.
    #[test]
    fn snapshot_running_ids_have_a_bounded_allocation_at_two_sizes() {
        for n in [16, MAX_SNAPSHOT_RUNNING + 1] {
            let text = snapshot_text(n);
            let (snapshot, allocations) =
                crate::alloc_measure::count(|| Snapshot::parse(&text).expect("a bounded snapshot"));
            assert_eq!(allocations, 1, "one Vec at {n} running ids");
            assert!(snapshot.running.capacity() <= MAX_SNAPSHOT_RUNNING);
            assert_eq!(snapshot.running.len(), n.min(MAX_SNAPSHOT_RUNNING));
            assert_eq!(snapshot.running_overflow, n > MAX_SNAPSHOT_RUNNING);
            assert!(!snapshot.sees(100), "a running/ambiguous id is not seen");
            assert!(snapshot.sees(99), "ids before xmin remain visible");
            assert!(!snapshot.sees(100 + n as u32 + 1), "xmax is not seen");
            if n <= MAX_SNAPSHOT_RUNNING {
                assert!(
                    snapshot.sees(100 + n as u32),
                    "a non-running id in range is seen"
                );
            }
        }
        let oversized = "x".repeat(MAX_SNAPSHOT_TEXT + 1);
        assert!(
            Snapshot::parse(&oversized).is_err(),
            "the input bound is enforced"
        );
    }

    #[test]
    fn transaction_ids_precede_by_the_modular_rule() {
        // The ordinary case, the boundary (equal never precedes — `xmin` itself is the oldest
        // in-progress transaction of the snapshot), and the wraparound a plain `<` gets wrong on
        // both sides.
        assert!(precedes(100, 200));
        assert!(!precedes(200, 100));
        assert!(!precedes(200, 200));
        // Just under half the ring apart: still "before"; at or over half the ring, the ring
        // says "after" (the exact half is the unreachable convention point — treated as after).
        assert!(precedes(200, 200 + (1 << 31) - 1));
        assert!(!precedes(200, 200 + (1 << 31)));
        assert!(!precedes(200, 200 + (1 << 31) + 1));
        // Across 2^32: the old ids (near u32::MAX) precede the fresh ones (near 0)...
        let old = u32::MAX - 10;
        let fresh = 40;
        assert!(precedes(old, fresh), "wraparound: {old} precedes {fresh}");
        assert!(!precedes(fresh, old));
    }

    /// What a snapshot sees, by the server's rule and in the low 32 bits: in the first epoch, in a
    /// later one, and across the boundary between two — where the full ids are 4294967290 to
    /// 4294967300 and the stream's ids start again at 0. `tests/pgsrc_fence.rs` asks the server the
    /// same questions.
    #[test]
    fn a_snapshot_sees_what_is_over_also_past_the_first_epoch() {
        for (text, seen, unseen) in [
            (
                "100:110:104,107",
                &[3, 99, 100, 103, 109][..],
                &[104, 107, 110, 500][..],
            ),
            ("100:100:", &[99], &[100, 101]),
            // 4294967400 is 104, 4294967500 is 204, 4294967450 is 154.
            (
                "4294967400:4294967500:4294967450",
                &[103, 104, 203],
                &[154, 204],
            ),
            // The wrap inside the snapshot: 4294967298 is 2.
            (
                "4294967290:4294967300:4294967293,4294967298",
                &[u32::MAX - 6, u32::MAX, 1, 3],
                &[u32::MAX - 2, 2, 4],
            ),
        ] {
            let s = Snapshot::parse(text).expect(text);
            for x in seen {
                assert!(s.sees(*x), "{text} sees {x}");
            }
            for x in unseen {
                assert!(!s.sees(*x), "{text} does not see {x}");
            }
        }
        for text in [
            "",
            "100",
            "100:110",
            "a:b:",
            "100:110:104,",
            "100:110:104;107",
        ] {
            assert!(Snapshot::parse(text).is_err(), "`{text}` is no snapshot");
        }
    }

    /// A transaction leaves the batch when a snapshot saw it, and only then; a question that failed or
    /// was dropped takes nothing with it.
    #[tokio::test]
    async fn the_batch_holds_only_what_was_never_proven() {
        let mut b = batch(&[7, 8, 9]);
        let mut s = Scripted::says(&[Err("the connection is closed"), Ok("8:10:8"), Ok("10:10:")]);
        verdict_from(&mut s, &mut b).await;
        assert_eq!(
            b.as_slice(),
            [7, 8, 9],
            "an unanswered question proves nothing"
        );
        verdict_from(&mut s, &mut b).await;
        assert_eq!(
            b.as_slice(),
            [8],
            "8 still runs; what is around it is proven"
        );
        assert!(!b.is_empty());
        let out = verdict_from(&mut s, &mut b).await;
        assert!(out.verdict == FenceVerdict::Exact && b.is_empty());
        // Proven is proven: the next flush of the same transactions has nothing to ask.
        let out = verdict_from(&mut s, &mut b).await;
        assert!(out.verdict == FenceVerdict::Exact && s.asked == 3);
    }

    /// Full is a state of its own, not a failure: it ends with the proof.
    #[tokio::test]
    async fn a_full_batch_has_room_again_once_it_is_proven() {
        let mut b = Batch::default();
        for xid in 1..=MAX_UNPROVEN as u32 {
            assert!(!b.is_full());
            b.record(xid);
        }
        assert!(b.is_full() && !b.is_unsure());
        let mut s = Scripted::says(&[Ok("9000:9000:")]);
        let out = verdict_from(&mut s, &mut b).await;
        assert!(out.verdict == FenceVerdict::Exact && !b.is_full());
    }

    #[tokio::test]
    async fn one_snapshot_answers_for_the_whole_batch() {
        for (xids, want) in [
            (&[100, 200, 4999][..], FenceVerdict::Exact),
            // Committed above the oldest running transaction: visible all the same.
            (&[100, 5001, 4999], FenceVerdict::Exact),
            // One of them still running, or not begun when the snapshot was taken.
            (&[100, 5000], FenceVerdict::NotYet),
            (&[5010], FenceVerdict::NotYet),
        ] {
            let mut s = Scripted::says(&[Ok("5000:5010:5000")]);
            let out = verdict_from(&mut s, &mut batch(xids)).await;
            assert_eq!(out.verdict, want, "{xids:?}");
            assert!(out.error.is_none(), "a verdict is an answer, not a failure");
            assert!(!out.transient());
            assert_eq!(s.asked, 1, "one question, however large the batch");
        }
    }

    /// The transaction a 64-bit question by a 32-bit id calls visible: id 4294967450 is still running,
    /// and 154 — its low half, all the stream carries — was over an epoch ago.
    #[tokio::test]
    async fn a_running_transaction_of_a_later_epoch_is_not_yet() {
        let mut s = Scripted::says(&[Ok("4294967400:4294967500:4294967450")]);
        let out = verdict_from(&mut s, &mut batch(&[154])).await;
        assert_eq!(out.verdict, FenceVerdict::NotYet);
    }

    #[tokio::test]
    async fn a_failed_snapshot_read_is_unknown_and_says_why() {
        // `Unknown` with the error kept — never an `Err` up the stack, never a wait. An answer nobody
        // can read fails closed the same way.
        for (answer, why) in [
            (Err("the connection is closed"), "the connection is closed"),
            (Ok("not a snapshot"), "is not a snapshot"),
        ] {
            let mut s = Scripted::says(&[answer]);
            let out = verdict_from(&mut s, &mut batch(&[100, 200])).await;
            assert_eq!(out.verdict, FenceVerdict::Unknown);
            let err = format!(
                "{:#}",
                out.error.expect("the reason is kept for the caller")
            );
            assert!(
                err.contains(why) && err.contains("reading the server's snapshot"),
                "the message names what failed: {err}"
            );
        }
    }

    #[tokio::test]
    async fn a_batch_that_owes_nothing_asks_nothing() {
        // The idle stream: an empty batch is the vacuous `Exact` with no statement at all.
        let mut s = Scripted::says(&[]);
        let out = verdict_from(&mut s, &mut Batch::default()).await;
        assert_eq!(out.verdict, FenceVerdict::Exact);
        assert!(out.error.is_none() && s.asked == 0);

        // Xid 0 makes the batch unanswerable: Unknown before any question, for good, and whatever
        // comes after it is not collected.
        let mut b = batch(&[5, 0, 6]);
        for _ in 0..2 {
            let out = verdict_from(&mut s, &mut b).await;
            assert_eq!(out.verdict, FenceVerdict::Unknown);
        }
        assert!(b.is_unsure() && !b.is_empty() && b.as_slice().is_empty());
        assert_eq!(s.asked, 0);
    }

    /// A NotYet or Unknown answer never proves work away. The same unproven xid survives both
    /// answers and can become Exact only when a later snapshot actually sees it.
    #[tokio::test]
    async fn not_yet_and_unknown_keep_work_until_a_later_exact_proof() {
        let mut batch = batch(&[101, 102]);
        let mut server = Scripted::says(&[
            Ok("100:103:101"),
            Err("snapshot unavailable"),
            Ok("100:102:"),
        ]);

        let out = verdict_from(&mut server, &mut batch).await;
        assert_eq!(out.verdict, FenceVerdict::NotYet);
        assert!(out.error.is_none());
        assert_eq!(batch.as_slice(), &[101], "102 was proven; 101 still runs");

        let out = verdict_from(&mut server, &mut batch).await;
        assert_eq!(out.verdict, FenceVerdict::Unknown);
        assert!(out.error.is_some());
        assert_eq!(batch.as_slice(), &[101], "a failed question proves nothing");

        let out = verdict_from(&mut server, &mut batch).await;
        assert_eq!(out.verdict, FenceVerdict::Exact);
        assert!(out.error.is_none());
        assert!(batch.is_empty());
        assert_eq!(server.asked, 3);
    }

    /// A fake server on loopback that answers the startup packet with the canned success messages
    /// (`AuthenticationOk`, `BackendKeyData`, `ReadyForQuery`) and then parks: `tokio_postgres`
    /// completes its handshake against it, and the test drops the `Connection` right after, which
    /// is how a pool session that died between flushes reaches the fence — every later request
    /// comes back from the driver as closed.
    async fn handshake_then_park() -> std::net::SocketAddr {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port to fake a server on");
        let addr = listener.local_addr().expect("the bound address");
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("the test connection");
            let mut buf = [0u8; 1024];
            // The startup packet arrives at once; its bytes are not examined: the canned answer
            // below says yes whatever it asks.
            let _ = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await;
            sock.write_all(&[
                b'R', 0, 0, 0, 8, 0, 0, 0, 0, // AuthenticationOk
                b'K', 0, 0, 0, 12, 0, 0, 0, 1, 0, 0, 0, 1, // BackendKeyData
                b'Z', 0, 0, 0, 5, b'I', // ReadyForQuery, idle
            ])
            .await
            .expect("the canned handshake reaches the client");
            // Hold the session open (the test abandons its own side): the fake outlives its use.
            std::future::pending::<()>().await;
        });
        addr
    }

    #[tokio::test]
    async fn a_session_that_cannot_be_reached_is_unknown_not_a_dead_stream() {
        // The real [`FenceServer`] over the real driver, with a session that dies: the handshake
        // succeeds against the fake, the `Connection` is dropped, and every statement the fence
        // then tries fails the way a dead session fails in production. The verdict must be the
        // `Unknown` with the driver's error kept — no panic, no hang past the timeout — and
        // classified transient, because it is the wire that went away, not the answer that went
        // no. The empty batch on the same dead session proves the no-query promise on a session
        // where any query at all would have failed.
        let addr = handshake_then_park().await;
        let (client, conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=nobody dbname=nobody",
                addr.port()
            ),
            tokio_postgres::NoTls,
        )
        .await
        .expect("the canned handshake completes a real session");
        drop(conn); // nobody will ever serve this client: every request it sends comes back dead
        let mut b = batch(&[1234]);
        let out = tokio::time::timeout(Duration::from_secs(30), visibility(&client, &mut b))
            .await
            .expect("a dead session fails, it does not hang the flush");
        assert!(matches!(out.verdict, FenceVerdict::Unknown), "{out:?}");
        assert!(out.error.is_some(), "the driver's reason is kept");
        assert!(
            out.transient(),
            "a session that cannot be reached is the wire's fault: {:?}",
            out.error
        );
        let idle = tokio::time::timeout(
            Duration::from_secs(30),
            visibility(&client, &mut Batch::default()),
        )
        .await
        .expect("nothing was owed, so nothing was asked of the dead session");
        assert!(
            matches!(idle.verdict, FenceVerdict::Exact) && idle.error.is_none(),
            "an idle stream costs the fence no query at all: {:?}",
            idle.error
        );
    }

    /// E3c's step table on the scripted server: `Exact` reads, `NotYet` holds, and an `Unknown` the
    /// session can be asked again about holds too — including one whose TEXT says "closed": only the
    /// driver's own flag says a session is closed, never a message somebody wrote.
    #[tokio::test]
    async fn the_flush_step_reads_only_on_exact_and_holds_on_an_answer_that_can_change() {
        for (answer, want) in [
            (Ok("100:103:"), FlushStep::Read),
            (Ok("100:103:101"), FlushStep::Hold),
            (Err("the connection is closed"), FlushStep::Hold),
            (Ok("not a snapshot"), FlushStep::Hold),
        ] {
            let mut b = batch(&[101, 102]);
            let out = verdict_from(&mut Scripted::says(&[answer]), &mut b).await;
            assert!(!out.session_closed(), "{answer:?}: {:?}", out.error);
            assert_eq!(flush_step(&out, &b), want, "{answer:?}");
        }
    }

    /// The two answers no later flush can change re-open the stream instead of holding it: a `Begin`
    /// with xid 0, and a fence session the driver reports closed (the real driver over the fake
    /// server of the test above, its `Connection` dropped). On main the closed session was a hold,
    /// every flush, for as long as the process ran — and the slot kept its WAL for all of it.
    #[tokio::test]
    async fn a_closed_fence_session_and_an_xid_zero_reopen_the_stream() {
        let mut b = batch(&[5, 0]);
        let out = verdict_from(&mut Scripted::says(&[]), &mut b).await;
        assert_eq!(flush_step(&out, &b), FlushStep::Reopen, "xid 0: {out:?}");

        let addr = handshake_then_park().await;
        let (client, conn) = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=nobody dbname=nobody",
                addr.port()
            ),
            tokio_postgres::NoTls,
        )
        .await
        .expect("the canned handshake completes a real session");
        drop(conn);
        let mut b = batch(&[1234]);
        let out = tokio::time::timeout(Duration::from_secs(30), visibility(&client, &mut b))
            .await
            .expect("a dead session fails, it does not hang the flush");
        assert!(out.session_closed(), "the driver's closed flag: {out:?}");
        assert_eq!(flush_step(&out, &b), FlushStep::Reopen, "{out:?}");
        assert_eq!(b.as_slice(), &[1234], "a re-open proves nothing away");
    }

    /// #811's window on this family: the LSN order decides only inside an `Exact`. A `NotYet` or an
    /// `Unknown` keeps the window open even when the stream has read far past the WAL end the target
    /// came back at, and an end that was never read keeps it open under any verdict.
    #[test]
    fn an_own_read_window_closes_only_after_an_exact_fence() {
        use FenceVerdict::{Exact, NotYet, Unknown};
        for (verdict, until, read, over) in [
            (Exact, Some(100), 100, true),
            (Exact, Some(100), 150, true),
            (Exact, Some(200), 150, false),
            (Exact, None, 150, false),
            (NotYet, Some(100), 150, false),
            (Unknown, Some(100), 150, false),
            (NotYet, None, 150, false),
        ] {
            assert_eq!(
                own_read_over(verdict, until, read),
                over,
                "{verdict:?} until {until:?} read {read}"
            );
        }
    }

    /// The owner's no-hidden-cost rule, structural: the delay flag is a MySQL-family fallback and
    /// this arm never reaches it — the module never sleeps and never reads it, and the engine's
    /// entry to the MySQL mechanisms guards that a PostgreSQL source never gets there (S5d-2 will
    /// wire the flush through [`visibility`]; the guard refuses it outright first if it wires it
    /// through anything else, and it is a real `Err` a release build keeps, not a `debug_assert`).
    #[test]
    fn the_delay_flag_never_delays_the_postgresql_arm() {
        // Comments name the flag (the module doc has to explain what it refuses); code may not
        // touch it — so the grep runs on code lines, the way the copy-set audits of
        // `src/source/mod.rs` strip prose before judging.
        let code = include_str!("fence.rs")
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        // The split literals so the audit cannot match its own text (the trick the copy-set
        // audit of `src/source/mod.rs` uses for the names it hunts).
        for forbidden in [
            concat!("VISIBILITY_", "DELAY"),
            concat!("visibility_", "delay"),
            concat!("slee", "p("),
        ] {
            assert!(
                !code.contains(forbidden),
                "the PostgreSQL fence reaches `{forbidden}`: a delay is not an answer on this arm"
            );
        }
        let engine = include_str!("../engine/fence.rs");
        assert!(
            engine.contains("Family::Postgres")
                && engine.contains("fn refuse_postgres_at_fence")
                && engine.contains("refuse_postgres_at_fence(self.cfg.source_family)?"),
            "Engine::fence() lost its release-safe guard: a PostgreSQL source must never reach \
             the MySQL-family mechanisms, in a release build too (issue #57, PR S3a)"
        );
    }
}
