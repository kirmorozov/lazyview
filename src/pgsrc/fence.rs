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

    /// Whether `snapshot` sees every transaction of the batch. (A `0` xid never gets here — `record`
    /// marked the batch unsure for it, and an unsure batch is refused before any question is asked.)
    fn all_seen(&self, snapshot: &Snapshot) -> bool {
        self.txns.iter().all(|t| snapshot.sees(t.xid))
    }
}

/// Transaction-id "before", the modular rule PostgreSQL's own `TransactionIdPrecedes` applies:
/// ids are a ring, and `a` precedes `b` when `b - a` (as an unsigned 32-bit wrap) is less than
/// half the ring. A plain `<` is wrong across a wraparound — the very window where a fence that
/// guessed would ack WAL it had not checked.
fn precedes(a: u32, b: u32) -> bool {
    a != b && b.wrapping_sub(a) < (1 << 31)
}

/// A server snapshot, as `pg_snapshot` prints it (`xmin:xmax:xid,xid,...`), in the 32-bit ids pgoutput
/// names a transaction by. The server never lets two ids it still compares lie more than half the ring
/// apart, so the low halves order them as the full ids do.
#[derive(Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// The oldest transaction still running: everything before it is over.
    xmin: u32,
    /// The first id not handed out yet: nothing from here on is over.
    xmax: u32,
    /// Those between the two that were still running, ordered for the lookup.
    running: Vec<u32>,
}

impl Snapshot {
    /// Reads the server's text. A text of another shape is an error: a snapshot that was not
    /// understood sees nothing.
    pub fn parse(text: &str) -> Result<Self> {
        // The full ids are 64-bit; the low half is the one the stream knows.
        let id = |s: &str| s.parse::<u64>().map(|v| v as u32);
        let parsed = || -> Option<Self> {
            let mut parts = text.trim().splitn(3, ':');
            let xmin = id(parts.next()?).ok()?;
            let xmax = id(parts.next()?).ok()?;
            let running = parts.next()?;
            let mut running = running
                .split(',')
                .filter(|_| !running.is_empty())
                .map(id)
                .collect::<Result<Vec<_>, _>>()
                .ok()?;
            running.sort_unstable();
            Some(Self {
                xmin,
                xmax,
                running,
            })
        };
        parsed().ok_or_else(|| anyhow!("`{text}` is not a snapshot (xmin:xmax:xid,xid,...)"))
    }

    /// Whether this snapshot sees what the transaction `xid` committed — the rule of the server's own
    /// `pg_visible_in_snapshot`, for an id given by its low 32 bits. pgoutput delivers no transaction
    /// that aborted, so "over" means committed here.
    pub fn sees(&self, xid: u32) -> bool {
        precedes(xid, self.xmin)
            || (precedes(xid, self.xmax) && self.running.binary_search(&xid).is_err())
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
    client: &'a C,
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
/// [`Outcome::error`] carries why. It never delays, it never retries, and it issues no query when
/// the batch owes no verdict: a stream that delivered nothing costs this module nothing (that
/// `Exact` is vacuous and cannot advance an ack past anything — [`super::slot::FlushPoint`] moves
/// only on boundaries the caller passes with it).
pub async fn visibility<C: GenericClient + Sync>(client: &C, batch: &Batch) -> Outcome {
    verdict_from(&mut PgSession { client }, batch).await
}

/// The only place a verdict is made, and unit-testable without a server because the statement it needs
/// arrives through the [`FenceServer`] seam. Every failure becomes an `Unknown` carrying its error — no
/// panic, no retry, no delay.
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
    match server.snapshot().await.and_then(|t| Snapshot::parse(&t)) {
        Ok(snapshot) => Outcome {
            verdict: if batch.all_seen(&snapshot) {
                FenceVerdict::Exact
            } else {
                FenceVerdict::NotYet
            },
            error: None,
        },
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
            match self.answers.pop_front().expect("a question the test scripted") {
                Ok(v) => Ok(v.to_string()),
                Err(e) => Err(anyhow!(e)),
            }
        }
    }

    fn batch(xids: &[u32]) -> Batch {
        let mut b = Batch::default();
        for (i, x) in xids.iter().enumerate() {
            b.record(*x, (i as u64 + 1) * 100);
        }
        b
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
            ("100:110:104,107", &[3, 99, 100, 103, 109][..], &[104, 107, 110, 500][..]),
            ("100:100:", &[99], &[100, 101]),
            // 4294967400 is 104, 4294967500 is 204, 4294967450 is 154.
            ("4294967400:4294967500:4294967450", &[103, 104, 203], &[154, 204]),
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
        for text in ["", "100", "100:110", "a:b:", "100:110:104,", "100:110:104;107"] {
            assert!(Snapshot::parse(text).is_err(), "`{text}` is no snapshot");
        }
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
            let out = verdict_from(&mut s, &batch(xids)).await;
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
        let out = verdict_from(&mut s, &batch(&[154])).await;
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
            let out = verdict_from(&mut s, &batch(&[100, 200])).await;
            assert_eq!(out.verdict, FenceVerdict::Unknown);
            let err = format!("{:#}", out.error.expect("the reason is kept for the caller"));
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
        let out = verdict_from(&mut s, &Batch::default()).await;
        assert_eq!(out.verdict, FenceVerdict::Exact);
        assert!(out.error.is_none() && s.asked == 0);

        // An unanswerable batch is Unknown before any query — and it stays Unknown even after its
        // judged front drained, because the unjudgable part was never checked.
        let mut b = Batch::default();
        b.record(0, 100);
        assert_eq!(verdict_from(&mut s, &b).await.verdict, FenceVerdict::Unknown);
        b.acked_up_to(100);
        assert_eq!(verdict_from(&mut s, &b).await.verdict, FenceVerdict::Unknown);
        assert_eq!(s.asked, 0);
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
