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
//!   START TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY
//!   SELECT pg_catalog.pg_snapshot_xmin(pg_catalog.pg_current_snapshot())::text      -- the snapshot
//!   (only when it must) SELECT pg_catalog.bool_and(pg_catalog.pg_visible_in_snapshot(
//!                          x, pg_catalog.pg_current_snapshot()))
//!                        FROM pg_catalog.unnest($1::text[]::xid8[]) AS x(x)         -- one check
//!   ROLLBACK
//! ```
//!
//! The snapshot is taken **inside** the `REPEATABLE READ` transaction, which is what makes the
//! answer mean something: `pg_current_snapshot()` returns *the transaction's* snapshot there, and
//! both statements above judge against that one value — a verdict that cannot move between the
//! snapshot read and the visibility check.
//!
//! # The cost, stated (owner's rule: no hidden cost)
//!
//! - **Per flush, fast path**: one query. When every xid of the batch precedes the snapshot's
//!   `xmin`, every one of those transactions completed before the snapshot was taken (the same
//!   modular rule PostgreSQL applies to transaction ids — [`precedes`]), and nothing is asked
//!   beyond the snapshot read. `BEGIN`/`ROLLBACK` of a read-only transaction reserve nothing and
//!   write no WAL.
//! - **Per flush, slow path**: two — the snapshot plus one visibility check over the whole batch,
//!   never one per transaction.
//! - **Per event**: none. The xids are the ones the reader already recorded per `Begin` (S2g);
//!   this module reads a finished [`Batch`] and never touches the stream.
//!
//! # What this layer deliberately does not do
//!
//! - **It never delays.** `LAZYVIEW_VISIBILITY_DELAY_MS` is a MySQL-family fallback for a server
//!   that could not answer exactly; a PostgreSQL server answers exactly, so the delay flag stays
//!   unset for this arm (#57). `Unknown` is a query failure, never a wait, and the engine's entry
//!   to the MySQL mechanisms refuses a PostgreSQL source outright (the `fence()` guard of
//!   `src/engine/fence.rs`, a real `Err` a release build keeps, pinned by this module's structural test).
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
//! already-committed transaction and the visibility check answers true for it. `NotYet` is the
//! answer for a transaction the snapshot still counts as in progress (or aborted): asking about an
//! xid whose commit the stream had *not* seen — which the live leg drives on a real server with a
//! held-open session, and which is exactly the state a flush must not read over. The fence does
//! not assume its caller's batch is committed-only; it asks the server.

use std::future::Future;

use anyhow::{anyhow, Context, Error, Result};
use tokio_postgres::error::SqlState;
use tokio_postgres::GenericClient;

use crate::source::FenceVerdict;

/// How many delivered-but-unacked transactions the batch holds before the fence stops answering.
/// A flush fences and acks, so this many piled up means the flush path stopped promising positions:
/// the honest answer is then `Unknown` (nothing may be acked past an unchecked xid), loud through
/// [`Outcome::error`], not an unbounded `Vec` on a long-lived stream (the owner's bounded-memory
/// rule; the transport's event queue is bounded the same way).
pub const MAX_UNACKED: usize = 8192;

/// One transaction the stream delivered and the consumer has not acked yet: the `u32` its `Begin`
/// carried (the only place on the wire it exists, S2g) and where its changes end, which is what a
/// later `acknowledge` drops it against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unacked {
    /// The transaction id from the `Begin` record.
    pub xid: u32,
    /// `Begin.final_lsn`: where the transaction's changes end.
    pub final_lsn: u64,
}

/// The xids the reader recorded per `Begin` since the last ack — what one fence call compares
/// against the server's snapshot. Owned by [`super::stream::PgReader`]; the engine's flush drives
/// it through [`super::stream::PgReader::fence`] once S3c wires the flush.
#[derive(Debug, Default)]
pub struct Batch {
    /// Delivered transactions in stream order, oldest first: `acked_up_to` drains from the front.
    txns: Vec<Unacked>,
    /// A `Begin` whose record cannot be judged by the snapshot (a `0` xid, which pgoutput permits
    /// for records not attributable to a top-level transaction) or a batch that passed
    /// [`MAX_UNACKED`]: either way the fence cannot answer for the whole batch, and must say so.
    unsure: bool,
}

impl Batch {
    /// The reader saw this transaction's `Begin`. Cost: one `u32`+`u64` push per transaction,
    /// never per row (S2g's stated price for knowing the xid, unchanged).
    pub fn record(&mut self, xid: u32, final_lsn: u64) {
        // A `0` is not a transaction the snapshot can judge: `pg_visible_in_snapshot` answers for
        // real ids. Mark the batch unanswerable rather than drop the record — dropping is how a
        // wrong `Exact` would be earned.
        if xid == 0 {
            self.unsure = true;
        }
        if self.txns.len() >= MAX_UNACKED {
            self.unsure = true;
            return;
        }
        self.txns.push(Unacked { xid, final_lsn });
    }

    /// The consumer acked up to `durable` (a `Commit`'s `end`): every transaction whose changes
    /// end at or below it is now the server's problem (its `confirmed_flush_lsn`), not the
    /// fence's. Stream order makes this a front drain — a later transaction cannot end below an
    /// earlier one's `final_lsn` (S2g's commit-order rule) — and the drain runs only from
    /// `acknowledge`, the one call that makes the promise.
    pub fn acked_up_to(&mut self, durable: u64) {
        let keep = self
            .txns
            .iter()
            .position(|t| t.final_lsn > durable)
            .unwrap_or(self.txns.len());
        self.txns.drain(..keep);
    }

    /// Whether anything is still owed a verdict. An unanswerable batch owes one even with its
    /// front drained: the part that cannot be judged was never checked.
    pub fn is_empty(&self) -> bool {
        self.txns.is_empty() && !self.unsure
    }

    /// Whether the batch has become one the snapshot cannot answer as a whole — a `Begin` carried a
    /// `0` xid, or [`MAX_UNACKED`] transactions piled up without a promise in between. The fence
    /// answers `Unknown` for such a batch and [`super::stream::PgReader::flush_and_ack`] asks this to
    /// decide what to tell its caller to do about it: a batch that grew past the bound is not a
    /// transient failure to wait out, it means the stream and the saved cursor have drifted apart and
    /// the stream has to be re-opened at the cursor.
    pub fn is_unsure(&self) -> bool {
        self.unsure
    }

    /// The records, oldest first: what [`super::stream::PgReader::unacked`] hands the live leg to
    /// check against the stream it fed.
    pub fn as_slice(&self) -> &[Unacked] {
        &self.txns
    }

    /// The fast path's question, answerable without the server: did every transaction of the batch
    /// complete before the snapshot was taken? All xids must precede `xmin` under the modular rule
    /// ([`precedes`]); an xid equal to `xmin` is the snapshot's own oldest in-progress transaction
    /// and does **not** precede it. (A `0` xid never gets here — `record` marked the batch unsure
    /// for it, and an unsure batch is refused before any fast path is tried.)
    pub fn all_before(&self, xmin: u32) -> bool {
        self.txns.iter().all(|t| precedes(t.xid, xmin))
    }
}

/// Transaction-id "before", the modular rule PostgreSQL's own `TransactionIdPrecedes` applies:
/// ids are a ring, and `a` precedes `b` when `b - a` (as an unsigned 32-bit wrap) is less than
/// half the ring. A plain `<` is wrong across a wraparound — the very window where a fence that
/// guessed would ack WAL it had not checked.
fn precedes(a: u32, b: u32) -> bool {
    a != b && b.wrapping_sub(a) < (1 << 31)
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
        self.error.as_ref().is_some_and(|e| {
            e.chain().any(|c| {
                let Some(pe) = c.downcast_ref::<tokio_postgres::Error>() else {
                    return false;
                };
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
        })
    }
}

/// Opens the read transaction. `READ ONLY` states the intent (this module writes nothing, the
/// owner's no-new-writes rule) and `REPEATABLE READ` is what makes [`VISIBILITY_SQL`] judge
/// against the very snapshot [`SNAPSHOT_SQL`] read: inside such a transaction
/// `pg_current_snapshot()` answers with the transaction's own snapshot, once, for both
/// statements.
const BEGIN_SQL: &str = "START TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY";

/// The snapshot read — the fast path's only query. `pg_snapshot_xmin`'s `xid8` is cast to text and
/// parsed here (the same all-`::text` rule `crate::pgsrc::catalog` and the slot's statements
/// follow: `xid8` is a type whose client-side mapping nobody should be assumed). It is NOT NULL,
/// so the read is `try_get` on `String` — a NULL is the read failing, not an answer, and `Row::get`
/// would panic instead of saying so (lv-super's rule for every PostgreSQL row read).
const SNAPSHOT_SQL: &str =
    "SELECT pg_catalog.pg_snapshot_xmin(pg_catalog.pg_current_snapshot())::text";

/// The one visibility check for the whole batch, run only when the fast path did not answer. It
/// asks per xid and folds with `bool_and`, so "every transaction of this flush is visible" is one
/// answer; and it judges against `pg_current_snapshot()` — inside the open `REPEATABLE READ`
/// transaction that is the same snapshot [`SNAPSHOT_SQL`] read, which is why this statement takes
/// no snapshot parameters of its own. The batch's xids are the pgoutput `u32`s rendered as text and
/// cast server-side to `xid8`: on the floor's majors pgoutput itself carries only the 32-bit id,
/// so a wraparound far enough to make that cast epoch-blind is past the protocol's own
/// resolution, not narrowed here.
const VISIBILITY_SQL: &str = "SELECT pg_catalog.bool_and(pg_catalog.pg_visible_in_snapshot( \
                                x, pg_catalog.pg_current_snapshot())) \
                              FROM pg_catalog.unnest($1::text[]::xid8[]) AS x(x)";

/// Ends the read transaction. A read-only transaction writes nothing either way; the call exists
/// so the session is idle afterwards for the catalog reads that share it.
const ROLLBACK_SQL: &str = "ROLLBACK";

/// The two statements and the transaction around them, as a seam, so the fence's *decisions* —
/// which question to ask, when to stop asking, what every answer means — are unit-testable with no
/// server in sight, exactly the way the `LockBeat` trait of `src/engine/fence.rs` scripts the
/// lock task. The real implementation is [`PgSession`], over any [`GenericClient`]; the unit tests
/// drive a scripted one. A statement failure is a `Result::Err` here and becomes an `Unknown` only
/// in the state machine below, so the mapping is testable too.
pub(crate) trait FenceServer {
    /// The `REPEATABLE READ READ ONLY` transaction. `Err`: it never opened (or the session is
    /// gone), and no question may be asked inside it.
    fn begin(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// The snapshot's `xmin`, as the server printed it (the `::text` of an `xid8`). Its `Err` is
    /// the snapshot read failing — the one failure that has no second chance this flush.
    fn snapshot_xmin(&mut self) -> impl Future<Output = Result<String>> + Send;

    /// The one fold over the whole batch: `Ok(Some(true))` every xid visible, `Ok(Some(false))`
    /// one of them not, `Ok(None)` the server answered nothing to fold (a NULL — read as the
    /// nullable it is, never unwrapped).
    fn all_visible(&mut self, xids: &[String])
        -> impl Future<Output = Result<Option<bool>>> + Send;

    /// Ends the transaction. Its failure changes no verdict: a session that cannot roll back will
    /// say so on the next statement, and a read transaction writes nothing either way.
    fn rollback(&mut self) -> impl Future<Output = Result<()>> + Send;
}

/// The [`FenceServer`] the product runs: three statements on one [`GenericClient`] session, every
/// row read through `try_get` so a type drift is an `Err` to name, never the panic `Row::get`
/// raises mid-flush.
pub(crate) struct PgSession<'a, C> {
    client: &'a C,
}

impl<C: GenericClient + Sync> FenceServer for PgSession<'_, C> {
    async fn begin(&mut self) -> Result<()> {
        self.client
            .batch_execute(BEGIN_SQL)
            .await
            .context("BEGIN_SQL")
    }

    async fn snapshot_xmin(&mut self) -> Result<String> {
        let row = self
            .client
            .query_opt(SNAPSHOT_SQL, &[])
            .await
            .context("the snapshot read")?
            .ok_or_else(|| anyhow!("the snapshot read answered no row at all"))?;
        row.try_get(0)
            .context("the snapshot's xmin column (text cast of xid8, NOT NULL)")
    }

    async fn all_visible(&mut self, xids: &[String]) -> Result<Option<bool>> {
        let row = self
            .client
            .query_opt(VISIBILITY_SQL, &[&xids.to_vec()])
            .await
            .context("the visibility check")?
            .ok_or_else(|| {
                anyhow!(
                    "the visibility check answered no row: an aggregate over the batch did \
                         not produce its one row"
                )
            })?;
        // `bool_and` is NULL over an empty input and NOT NULL over a real one; read the nullable
        // exactly as the SQL types it and let [`verdict_from`] fail closed on the `None`.
        row.try_get(0)
            .context("the visibility column (bool_and of boolean)")
    }

    async fn rollback(&mut self) -> Result<()> {
        self.client
            .batch_execute(ROLLBACK_SQL)
            .await
            .context("ROLLBACK")
    }
}

/// The fence, live: what the server's snapshot says about the batch's xids.
///
/// One call is one flush's wait: `Exact` means every transaction delivered so far is visible in a
/// snapshot taken now, so the flush may read the sources, persist the cursor and ack the slot;
/// `NotYet` means the last one is not (hold everything, fence again next flush); `Unknown` means
/// the server could not be asked — the only source of that verdict is a failed statement, and
/// [`Outcome::error`] carries why. It never delays, it never retries, and it issues no query when
/// the batch owes no verdict: a stream that delivered nothing costs this module nothing (that
/// `Exact` is vacuous and cannot advance an ack past anything — [`super::slot::FlushPoint`] moves
/// only on boundaries the caller passes with it).
///
/// The session must have no other writer for the duration: the three statements are one sequence
/// on one transaction. The reader's own catalog reads and this call share its ordinary session and
/// run on the stream task, which is exactly that — and the flush that will read sources inside its
/// own transaction (S3c) must fence *before* opening it, so this sequence is never nested.
pub async fn visibility<C: GenericClient + Sync>(client: &C, batch: &Batch) -> Outcome {
    verdict_from(&mut PgSession { client }, batch).await
}

/// The state machine between the transaction's `BEGIN` and `ROLLBACK`: the only place a verdict is
/// made, and unit-testable without a server because every statement it needs arrives through the
/// [`FenceServer`] seam. Every failure becomes an `Unknown` carrying its error — no panic, no
/// retry, no delay.
async fn verdict_from<S: FenceServer + ?Sized>(server: &mut S, batch: &Batch) -> Outcome {
    if batch.unsure {
        // A `0` xid or an overflow: the batch cannot be answered as a whole. Saying `Exact` on the
        // part we could check would ack WAL for the part we could not. Checked first, so an
        // unanswerable batch is never laundered into `Exact` by a drained front.
        return unknown(
            anyhow!(
                "the xid batch is not answerable as a whole (a Begin carried xid 0, or more than \
                 {MAX_UNACKED} transactions went unacked): the fence answers for every delivered \
                 transaction or for none"
            ),
            "before any question was asked",
        );
    }
    if batch.txns.is_empty() {
        // Nothing delivered and nothing unsure: no query at all.
        return Outcome {
            verdict: FenceVerdict::Exact,
            error: None,
        };
    }
    if let Err(e) = server.begin().await {
        // The transaction never opened (or the session is gone); there is nothing to roll back
        // and nothing was asked.
        return unknown(e, "opening the fence's REPEATABLE READ read transaction");
    }
    let outcome = ask(server, batch).await;
    // The transaction ends whether or not the asking did. A failed ROLLBACK means the session
    // itself is gone, which the next statement will report better than this one could — it does
    // not touch the verdict the asking reached.
    let _ = server.rollback().await;
    outcome
}

/// The two statements, inside the open transaction. The fast path is the whole conversation when
/// it answers; the slow path is exactly one more question.
async fn ask<S: FenceServer + ?Sized>(server: &mut S, batch: &Batch) -> Outcome {
    let xmin_text = match server.snapshot_xmin().await {
        Ok(t) => t,
        Err(e) => return unknown(e, "reading the fence's snapshot"),
    };
    // An `xid8` prints as its number; the low 32 bits are the id pgoutput's `Begin` carried (its
    // epoch, if the cluster ever has one, is the server's own business on the slow path below,
    // where `pg_visible_in_snapshot` judges the full value).
    let xmin = match xmin_text.trim().parse::<u64>() {
        Ok(v) => v as u32,
        Err(e) => {
            return unknown(
                Error::new(e).context(format!(
                    "the snapshot's xmin as the server printed it: `{xmin_text}`"
                )),
                "reading the fence's snapshot",
            )
        }
    };
    if batch.all_before(xmin) {
        // The fast path: every transaction completed before the snapshot existed. One query was
        // the snapshot read, and that is the whole of what this flush paid for its verdict.
        return Outcome {
            verdict: FenceVerdict::Exact,
            error: None,
        };
    }
    let xids: Vec<String> = batch.txns.iter().map(|t| t.xid.to_string()).collect();
    match server.all_visible(&xids).await {
        Ok(Some(true)) => Outcome {
            verdict: FenceVerdict::Exact,
            error: None,
        },
        Ok(Some(false)) => Outcome {
            verdict: FenceVerdict::NotYet,
            error: None,
        },
        // A NULL fold is nothing asked: the batch was taken as empty between the fast-path check
        // and the fold (or the server answered the fold wrongly). Fail closed — the honest
        // `Unknown`, not an `Exact` earned by an unanswered question.
        Ok(None) => unknown(
            anyhow!(
                "the visibility check answered NULL: nothing was actually asked about the batch's \
                 {} xids",
                xids.len()
            ),
            "asking the server which xids the snapshot sees",
        ),
        Err(e) => unknown(e, "asking the server which xids the snapshot sees"),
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

    /// The scripted [`FenceServer`]: what each statement returns, and the log of what was asked
    /// in what order — the unit tests assert on both, because "the fast path needs only the
    /// snapshot read" is a claim about which queries ran, not only about the verdict.
    struct Scripted {
        begin_err: Option<&'static str>,
        xmin: Result<&'static str, &'static str>,
        visible: Result<Option<bool>, &'static str>,
        /// What the session answered to, in order.
        calls: Vec<String>,
        /// The xids the visibility fold was offered, if it ran.
        asked: Option<Vec<String>>,
    }

    impl Scripted {
        fn visible_all(xmin: &'static str) -> Self {
            Self {
                begin_err: None,
                xmin: Ok(xmin),
                visible: Ok(Some(true)),
                calls: Vec::new(),
                asked: None,
            }
        }

        fn batch(xids: &[u32]) -> Batch {
            let mut b = Batch::default();
            for (i, x) in xids.iter().enumerate() {
                b.record(*x, (i as u64 + 1) * 100);
            }
            b
        }
    }

    impl FenceServer for Scripted {
        async fn begin(&mut self) -> Result<()> {
            self.calls.push("begin".into());
            match self.begin_err {
                Some(e) => Err(anyhow!(e)),
                None => Ok(()),
            }
        }

        async fn snapshot_xmin(&mut self) -> Result<String> {
            self.calls.push("snapshot".into());
            match self.xmin {
                Ok(v) => Ok(v.to_string()),
                Err(e) => Err(anyhow!(e)),
            }
        }

        async fn all_visible(&mut self, xids: &[String]) -> Result<Option<bool>> {
            self.calls.push("visible".into());
            self.asked = Some(xids.to_vec());
            match self.visible {
                Ok(v) => Ok(v),
                Err(e) => Err(anyhow!(e)),
            }
        }

        async fn rollback(&mut self) -> Result<()> {
            self.calls.push("rollback".into());
            Ok(())
        }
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
        // ...and the fast path over a batch that spans the wrap judges every xid, which is the
        // whole reason the rule is modular and the comparison is never `Vec::iter().min() < xmin`.
        let mut b = Batch::default();
        b.record(old, 1);
        b.record(old + 5, 2);
        assert!(b.all_before(fresh));
        b.record(fresh + 1, 3);
        assert!(
            !b.all_before(fresh),
            "the in-progress side of the snapshot never passes"
        );
    }

    #[test]
    fn the_batch_holds_only_what_was_never_acked() {
        let mut b = Batch::default();
        b.record(7, 100);
        b.record(8, 200);
        b.record(9, 300);
        assert_eq!(
            b.as_slice(),
            &[
                Unacked {
                    xid: 7,
                    final_lsn: 100
                },
                Unacked {
                    xid: 8,
                    final_lsn: 200
                },
                Unacked {
                    xid: 9,
                    final_lsn: 300
                }
            ][..]
        );
        // The drain is by the acked position (a Commit's end), whole transactions only: 8's
        // changes end at 200, so an ack at 200 releases 7 and 8 and keeps 9.
        b.acked_up_to(200);
        assert_eq!(
            b.as_slice(),
            &[Unacked {
                xid: 9,
                final_lsn: 300
            }][..]
        );
        assert!(!b.is_empty());
        b.acked_up_to(300);
        assert!(b.is_empty());
        // An ack below the oldest unacked changes nothing (it cannot un-ack), and an ack of 0 —
        // the vacuous position — never releases anything.
        b.acked_up_to(0);
        assert!(b.is_empty());
        // A `0` xid marks the batch unanswerable — it is never quietly dropped...
        let mut z = Batch::default();
        z.record(0, 100);
        assert!(
            !z.is_empty(),
            "a batch with an unjudgable record owes a verdict"
        );
        z.acked_up_to(100);
        assert!(
            !z.is_empty(),
            "draining the front does not launder an unanswerable batch"
        );
        // ...and so does passing the bound, which is what keeps the Vec bounded while a stalled
        // flush stops promising positions.
        let mut big = Batch::default();
        for i in 0..MAX_UNACKED as u32 {
            big.record(i + 1, u64::from(i) + 1);
        }
        assert!(!big.unsure);
        big.record(MAX_UNACKED as u32 + 1, MAX_UNACKED as u64 + 1);
        assert!(
            big.unsure,
            "the MAX_UNACKED bound answers Unknown instead of growing"
        );
    }

    #[tokio::test]
    async fn the_fast_path_needs_only_the_snapshot_read() {
        // Every batch xid below the snapshot's xmin: the verdict is the fast path's, and the log
        // is the assertion — begin, the snapshot, rollback, and no visibility query at all.
        let mut s = Scripted::visible_all("5000");
        let out = verdict_from(&mut s, &Scripted::batch(&[100, 200, 4999])).await;
        assert!(matches!(out.verdict, FenceVerdict::Exact), "{out:?}");
        assert!(out.error.is_none());
        assert_eq!(s.calls, ["begin", "snapshot", "rollback"]);
    }

    #[tokio::test]
    async fn a_visible_batch_is_exact() {
        // The fast path cannot place xid 9000 (>= xmin), so exactly one more query is asked, over
        // the WHOLE batch (one fold, not one per transaction), rendered as the text the SQL casts.
        let mut s = Scripted::visible_all("5000");
        let out = verdict_from(&mut s, &Scripted::batch(&[100, 9000, 4999])).await;
        assert!(matches!(out.verdict, FenceVerdict::Exact), "{out:?}");
        assert_eq!(s.calls, ["begin", "snapshot", "visible", "rollback"]);
        assert_eq!(
            s.asked.as_deref(),
            Some(&["100".to_string(), "9000".into(), "4999".into()][..])
        );
    }

    #[tokio::test]
    async fn an_in_progress_or_aborted_xid_is_not_yet() {
        // The fold came back false: a transaction the snapshot still counts as in progress (or
        // aborted) — the state a flush must not read over. The live leg drives exactly this on a
        // real server with a held-open session; here it is the answer to assert on.
        let mut s = Scripted::visible_all("5000");
        s.visible = Ok(Some(false));
        let out = verdict_from(&mut s, &Scripted::batch(&[6000])).await;
        assert!(matches!(out.verdict, FenceVerdict::NotYet), "{out:?}");
        assert!(out.error.is_none(), "a NotYet is an answer, not a failure");
        assert!(!out.transient(), "nothing transient about a correct NotYet");
        assert_eq!(s.calls, ["begin", "snapshot", "visible", "rollback"]);
    }

    #[tokio::test]
    async fn a_failed_snapshot_read_is_unknown_and_the_session_is_ended() {
        // The snapshot read failing is `Unknown` with the error kept — never an `Err` up the
        // stack, never a wait; and the transaction the fence opened is rolled back either way.
        let mut s = Scripted::visible_all("5000");
        s.xmin = Err("the connection is closed");
        let out = verdict_from(&mut s, &Scripted::batch(&[100, 200])).await;
        assert!(matches!(out.verdict, FenceVerdict::Unknown), "{out:?}");
        let err = out
            .error
            .expect("the failure behind an Unknown is kept for the caller");
        assert!(
            format!("{err:#}").contains("the connection is closed"),
            "{err:#}"
        );
        assert!(
            format!("{err:#}").contains("reading the fence's snapshot"),
            "the message names what failed: {err:#}"
        );
        assert_eq!(
            s.calls,
            ["begin", "snapshot", "rollback"],
            "no fold after a dead snapshot"
        );

        // The same shape when the visibility fold itself fails, and a BEGIN that never opened is
        // Unknown without the session ever being asked anything.
        let mut s = Scripted::visible_all("5000");
        s.visible = Err("permission denied for function pg_visible_in_snapshot");
        let out = verdict_from(&mut s, &Scripted::batch(&[6000])).await;
        assert!(matches!(out.verdict, FenceVerdict::Unknown), "{out:?}");
        assert_eq!(s.calls, ["begin", "snapshot", "visible", "rollback"]);

        let mut s = Scripted::visible_all("5000");
        s.begin_err = Some("server closed the connection");
        let out = verdict_from(&mut s, &Scripted::batch(&[1])).await;
        assert!(matches!(out.verdict, FenceVerdict::Unknown), "{out:?}");
        assert_eq!(
            s.calls,
            ["begin"],
            "nothing is asked inside a transaction that never opened"
        );
    }

    #[tokio::test]
    async fn a_null_answer_fails_closed() {
        // `bool_and` over what the server took as an empty input is NULL: nothing was asked, so
        // nothing may be promised — `Unknown`, like every answer the fence cannot make. (The unit
        // of the rule is the nullable `Option<bool>` read, exactly as the column is typed: a
        // `Row::get::<bool>` would panic instead.)
        let mut s = Scripted::visible_all("5000");
        s.visible = Ok(None);
        let out = verdict_from(&mut s, &Scripted::batch(&[6000])).await;
        assert!(matches!(out.verdict, FenceVerdict::Unknown), "{out:?}");
        assert!(out.error.is_some());
        assert_eq!(s.calls, ["begin", "snapshot", "visible", "rollback"]);
    }

    #[tokio::test]
    async fn a_batch_that_owes_nothing_asks_nothing() {
        // The idle stream: an empty batch is the vacuous `Exact` with zero statements — the
        // per-event/per-flush cost this module promised is bounded below by not asking at all.
        let mut s = Scripted::visible_all("5000");
        let out = verdict_from(&mut s, &Batch::default()).await;
        assert!(matches!(out.verdict, FenceVerdict::Exact), "{out:?}");
        assert!(out.error.is_none());
        assert!(
            s.calls.is_empty(),
            "an empty batch issues no query: {:?}",
            s.calls
        );

        // An unanswerable batch is Unknown before any query — and it stays Unknown even after its
        // judged front drained, because the unjudgable part was never checked.
        let mut b = Batch::default();
        b.record(0, 100);
        let mut s = Scripted::visible_all("5000");
        let out = verdict_from(&mut s, &b).await;
        assert!(matches!(out.verdict, FenceVerdict::Unknown), "{out:?}");
        assert!(
            s.calls.is_empty(),
            "an unanswerable batch asks nothing: {:?}",
            s.calls
        );
        b.acked_up_to(100);
        let mut s = Scripted::visible_all("5000");
        let out = verdict_from(&mut s, &b).await;
        assert!(matches!(out.verdict, FenceVerdict::Unknown), "{out:?}");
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
        let mut b = Batch::default();
        b.record(1234, 100);
        let out = tokio::time::timeout(Duration::from_secs(30), visibility(&client, &b))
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
            visibility(&client, &Batch::default()),
        )
        .await
        .expect("nothing was owed, so nothing was asked of the dead session");
        assert!(
            matches!(idle.verdict, FenceVerdict::Exact) && idle.error.is_none(),
            "an idle stream costs the fence no query at all: {:?}",
            idle.error
        );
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
