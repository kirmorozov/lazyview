//! fencing: the leadership lock, the write gate, and what an instance that lost both must not do.
use crate::accumulate::RebuildReason;
use crate::binlog::{self, Position};
use crate::catalog::TableRef;
use crate::coord;
use crate::engine::*;
use crate::engine::{Beat, LeaderState, LeaderWriteGate, LockSessionBeat, Writes, XaTxn};
use crate::metrics::Metrics;
use crate::source::{self, mysql, FenceState, Reader};
use anyhow::{anyhow, Result};
use mysql_async::binlog::row::BinlogRow;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn, Level};

/// An XA transaction left prepared longer than this stops holding back the saved position
/// (with a warning): its rows stay in memory, but a restart cannot re-read them anymore.
pub(super) const XA_PIN_MAX: Duration = Duration::from_secs(3600);

/// #1091: the most marks of the consumed set [`ExecutedRenders`] keeps waiting at once: one a held
/// save took, the rest one per source DDL a view reads, taken while the save is below them. Each is
/// one render of the set the cursor carries (`[g=…]`: tens of bytes for one MariaDB domain or MySQL
/// source, tens of kilobytes on a fragmented one, never past `meta::MAX_CURSOR_BYTES`), so the
/// queue holds at most eight such texts. A DDL wave longer than that drops the oldest marks: an
/// under-claim, never a skip (see [`ExecutedRenders::mark_past`]).
pub(super) const MAX_MARKS: usize = 8;

impl LeaderState {
    /// `Active`, proven by an answer of the lock session at `answered` (or the lock just taken).
    pub(super) fn active(answered: tokio::time::Instant, heartbeat: Duration) -> LeaderState {
        LeaderState::Active {
            until: answered + proof_window(heartbeat),
            confirmed: true,
        }
    }

    /// Whether a new write may start now: `Active`, with its proof not yet run out. The clock read
    /// is `tokio`'s, the beat loop's own (#375); outside a paused test clock it is `std`'s.
    pub(super) fn allows_writes(&self) -> bool {
        matches!(self, LeaderState::Active { until, .. } if tokio::time::Instant::now() < *until)
    }

    /// Whether the lock answered its last beat: writes are allowed and no beat has gone unanswered
    /// since (#938).
    pub(super) fn confirmed(&self) -> bool {
        self.allows_writes()
            && matches!(
                self,
                LeaderState::Active {
                    confirmed: true,
                    ..
                }
            )
    }
}

/// A beat went unanswered: the lock is no longer confirmed, though the gates stay open until the
/// proof runs out (ruling 1). This is a silent modification of the `watch`, like a renewal: no gate's
/// verdict changes, so nothing is woken. An `Uncertain` or `Fenced` state is left as it is.
pub(super) fn doubt_leader(state: &watch::Sender<LeaderState>) {
    state.send_if_modified(|cur| {
        if let LeaderState::Active { confirmed, .. } = cur {
            *confirmed = false;
        }
        false
    });
}

/// `true` while this instance may not start a whole-view catch-up: the gates are closed
/// ([`leader_holds`]), or a beat has gone unanswered and the lock has not been confirmed since
/// (#938). In the second case the gates are sure to close before the lock can be confirmed: after a
/// deferred rejoin the next attempt comes after the proof has run out. A one-row view whose write the
/// closed gate refuses owes its whole view again, so a catch-up built before the closure is built a
/// second time after it. Held here, the catch-up starts once, after the lock is confirmed, and pays
/// everything owed by then. The same `watch` borrow and clock read as [`leader_holds`], once per due
/// catch-up, never per event.
pub(crate) fn leader_unconfirmed(state: &watch::Receiver<LeaderState>) -> bool {
    !state.borrow().confirmed()
}

/// How long an answered beat proves the lock (lv-super ruling 1, 2026-11-16): two periods. The
/// lock task enters `Uncertain` at the same bound, and `Lease::new` keeps the lease at four periods
/// or more, so a gate that opens on a proof inside this window opens on a lease that still holds.
pub(super) fn proof_window(heartbeat: Duration) -> Duration {
    2 * heartbeat
}

/// The lock session as the beat task sees it: two calls, either of which can fail. Its own trait
/// so the task's state machine can be driven by a script in a unit test, with no server behind it.
pub(super) trait LockBeat: Send {
    /// Keeps the session from going silent and reports whether it still holds the lock. `Err`
    /// means the session cannot be trusted: it is dropped and `rejoin` opens a new one.
    fn beat(&mut self) -> impl Future<Output = Result<Beat>> + Send;

    /// Takes the lock again on a re-opened session. `Err` with a transient cause means the lock
    /// server is simply away — try again on the next beat; any other `Err` means this instance
    /// was replaced.
    fn rejoin(&mut self) -> impl Future<Output = Result<()>> + Send;

    /// Gives leadership back at the engine's `stop` (never at the shutdown signal, #438): a lock
    /// that dies with its session needs nothing, a lease row is released so a standby takes over
    /// at its next beat ([`coord::LockSession::release`]).
    fn release(&mut self) -> impl Future<Output = ()> + Send {
        async {}
    }
}

impl<B: coord::LockBackend> LockBeat for LockSessionBeat<B> {
    async fn beat(&mut self) -> Result<Beat> {
        if self.session.beat().await? {
            Ok(Beat::Held)
        } else if self.session.named_lock() {
            Ok(Beat::Taken(format!(
                "another session holds the leadership lock `{}` while we hold epoch {}",
                self.lock_name, self.epoch
            )))
        } else {
            Ok(Beat::Taken(format!(
                "another instance took the leadership lease on `_lazyview_status` after ours ran out: the epoch moved past ours ({}) (#569)",
                self.epoch
            )))
        }
    }

    async fn rejoin(&mut self) -> Result<()> {
        self.session.rejoin(&self.instance_id).await
    }

    async fn release(&mut self) {
        self.session.release().await
    }
}

/// What the lock task asks of the refresh supervisor the moment the lease stops being provable
/// (lv-super ruling 1, 2026-11-16): end the target writes this instance has already started, at
/// once. The lease must not expire with a write of ours still running, or the replacement's
/// refresh of the same rows becomes the older of two writers.
///
/// A trait so the beat task's state machine can be driven by a script in a unit test with no target
/// behind it, for the same reason [`LockBeat`] exists.
pub(super) trait WriteFence: Send + Sync + 'static {
    /// Ends the write ops in flight through the zombie fence (§4.3) and reports how many the
    /// servers confirmed gone. Bounded per op by `supervisor::FENCE_WAIT`, and called on a
    /// transition of the lock state — never per row, never per binlog event.
    fn stop_writes(&self) -> impl Future<Output = usize> + Send;
}

impl WriteFence for Writes {
    async fn stop_writes(&self) -> usize {
        match self {
            Writes::Supervised(s) => s.fence_writes_in_flight().await,
            Writes::None => 0,
        }
    }
}

impl supervisor::LeaderGate for LeaderWriteGate {
    fn check(&self, endpoint: &str) -> Result<()> {
        match &*self.state.borrow() {
            LeaderState::Fenced(why) => Err(anyhow!("fenced: {why}")),
            s if s.allows_writes() => Ok(()),
            // `Uncertain`, or an `Active` whose proof ran out before the lock task could say so.
            _ => Err(anyhow::Error::new(LeaderHold::said(format!(
                "{endpoint}: {LEADER_HOLD_WORDS}: it has not answered a beat and has to be confirmed again"
            )))),
        }
    }
}

impl LockTask {
    /// Ends the beat task, which takes the lock session with it: the named lock is released now
    /// instead of when the lease ends. `Engine::stream` calls this as it ends; `Drop` is the same
    /// call for the paths that never get there (a fatal error, a panic, a dropped engine).
    pub(super) fn stop(&mut self) {
        // Dropping the last sender is the stop signal: a `watch` answers `changed()` at once,
        // forever, on a closed channel — and `take` is how one drops it from here.
        drop(self.stop.take());
    }
}

impl LockTask {
    /// [`LockTask::stop`] at the end of a clean run, waiting until the beat task has ended, so what
    /// it does as it ends — giving a lease row back (#569), closing the lock's session — is done
    /// before the process leaves. Bounded by [`LockTask`]'s `wait`; the shutdown is never held by
    /// a lock server that does not answer.
    pub(super) async fn stop_and_wait(&mut self) {
        self.stop();
        if let Some(done) = self.done.take() {
            let _ = tokio::time::timeout(self.wait, done).await;
        }
    }
}

impl Drop for LockTask {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The one leadership gate every write path asks (lv-super ruling 1, A-06): `true` means no *new*
/// write may start here, because this instance is either the replaced one (`Fenced`) or the one
/// whose beats have stopped being answered (`Uncertain`, or an `Active` whose proof has run out by
/// the clock: the gate does not wait for the lock task to say so, #472). It is an atomic `watch`
/// read and a clock read — no allocation, no round trip — so calling it from every write path
/// (flush, the position save, the meta writes, the target DDL: `drop_shadow`, `drop_table`, the swap
/// and its rename) costs nothing on the event path, and there is a single predicate to keep correct
/// rather than a check copied to each site. The refresh supervisor's write ops reach the same
/// predicate through [`supervisor::LeaderGate`] ([`LeaderWriteGate`]).
pub(crate) fn leader_holds(state: &watch::Receiver<LeaderState>) -> bool {
    !state.borrow().allows_writes()
}

/// The words every path the leadership gate holds says, so a caller can tell "this instance is not
/// the one allowed to write" from "the peer did not answer". The two must never be counted the same:
/// `Lag::failures` reports a peer that does not answer and takes it down at `LAG_MAX_FAILURES`, and a
/// gate refusal is this process's own condition — a fenced instance whose builds are refused would
/// otherwise report every healthy target it has down. Same shape as `target::is_lock_wait_timeout`.
/// The words ride a typed [`LeaderHold`], and [`is_leader_hold`] matches it by **type**, never by
/// scanning these words off the rendered chain: a `.context()` added anywhere on a refused path would
/// otherwise bury the refusal under the outermost context and the hold would be counted as a target
/// failure (the `pgsrc::stream::is_already_there` class of bug, fixed for that site by S3b).
pub(crate) const LEADER_HOLD_WORDS: &str = "the leadership lock does not allow new writes";

/// A write the leadership gate refused on this instance, made by the three refusing sites
/// (the gate's `LeaderWriteGate::check`, the build task's `build::build_hold` and
/// [`crate::mv::fill_hold`]).
/// It exists so [`is_leader_hold`] can classify a refusal by downcast instead of by text: an
/// `anyhow::Error` that only *contains* [`LEADER_HOLD_WORDS`] is a peer condition, not our own gate,
/// and must not be held from the target-failure count. `Display` is today's exact words (each site
/// passes the whole line it always said), so logs and state rows read the same as before. Same shape
/// as [`crate::target::SwapLockWait`], which [`crate::target::is_lock_wait_timeout`] walks the chain
/// for.
#[derive(Debug)]
pub(crate) struct LeaderHold {
    /// The whole refusal line the site says today; it opens with [`LEADER_HOLD_WORDS`], which the
    /// engine's test `our_own_refusal_is_not_reported_as_a_peer_that_does_not_answer` binds, so the
    /// sites cannot drift from the operator's wording without failing a unit test.
    line: String,
}

impl LeaderHold {
    /// A refusal whose line the refusing site has already said verbatim, so the one log line still
    /// names what the gate held (which build, which fill, which target).
    pub(crate) fn said(line: impl Into<String>) -> Self {
        Self { line: line.into() }
    }
}

impl std::fmt::Display for LeaderHold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.line)
    }
}

impl std::error::Error for LeaderHold {}

pub(super) fn is_leader_hold(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.downcast_ref::<LeaderHold>().is_some())
}

/// Publishes the state unless it already says that, so a beat that changes nothing wakes nobody.
/// A beat that renews an `Active` proof stores the new deadline without a notification (`watch`'s
/// documented silent modification): the gates read it on their next borrow, and only a change of
/// verdict wakes a receiver.
pub(super) fn publish_leader(state: &watch::Sender<LeaderState>, next: LeaderState) {
    state.send_if_modified(|cur| {
        if *cur == next {
            return false;
        }
        let renewal = matches!(
            (&*cur, &next),
            (LeaderState::Active { .. }, LeaderState::Active { .. })
        );
        *cur = next;
        !renewal
    });
}

/// The lock task's own verdict that this instance has been replaced: counted, logged at WARN with
/// both epochs, and published for the engine to stop with (review A-06 condition 3). The session
/// goes with the task, so the replacement never waits on a lock we no longer hold.
pub(super) fn fence_leader(metrics: &Metrics, state: &watch::Sender<LeaderState>, why: String) {
    Metrics::add(&metrics.leader_fenced, 1);
    warn!("fenced: {why}; this instance is the replaced one and stops at its next check");
    publish_leader(state, LeaderState::Fenced(why));
}

/// (lv-super ruling 1, 2026-11-16) Two periods without an answered beat: this instance can no
/// longer prove it holds the lock, so it stops issuing writes — the same gates `Fenced` closes, and
/// for the same reason: whoever takes the lock must not find two writers of the same rows — and the
/// writes it has already started are ended through the zombie fence rather than left to run to
/// `LAZYVIEW_TARGET_TIMEOUT_MS`. One entry and one count per episode of uncertainty; the beat that
/// answers, or the rejoin that confirms the same epoch, publishes `Active` again.
///
/// The fence runs on a task of its own (at most one at a time): the beats must not wait for it,
/// because a beat task that goes silent is exactly what loses the lease.
pub(super) fn hold_writes<F: WriteFence>(
    metrics: &Metrics,
    state: &watch::Sender<LeaderState>,
    fence: &Arc<F>,
    fencing: &mut Option<JoinHandle<usize>>,
    uncertain_after: Duration,
) {
    if !matches!(*state.borrow(), LeaderState::Active { .. }) {
        return;
    }
    Metrics::add(&metrics.leader_uncertain, 1);
    warn!("leadership lock: no beat answered for {uncertain_after:?}; holding every write gate until the lock is confirmed again");
    publish_leader(state, LeaderState::Uncertain);
    if fencing.as_ref().is_none_or(JoinHandle::is_finished) {
        let fence = fence.clone();
        *fencing = Some(tokio::spawn(async move { fence.stop_writes().await }));
    }
}

/// Ends the write ops this instance started before it goes: one of ours must not commit after the
/// replacement's, so here the fence *is* awaited (unlike the `Uncertain` entry, where the beats have
/// to keep running). Bounded per op by `supervisor::FENCE_WAIT`.
pub(super) async fn quarantine_writes<F: WriteFence>(
    fencing: &mut Option<JoinHandle<usize>>,
    fence: &Arc<F>,
) {
    match fencing.take() {
        Some(h) => {
            let _ = h.await;
        }
        None => {
            fence.stop_writes().await;
        }
    }
}

/// Stops a fence still running when the instance ends for a reason that is not a takeover: the
/// process is leaving, and an unfinished KILL of a connection that dies with it is not worth the
/// wait. What could not be confirmed stays parked, as it does for a timed-out write.
pub(super) fn stop_fencing(fencing: &mut Option<JoinHandle<usize>>) {
    if let Some(h) = fencing.take() {
        h.abort();
    }
}

/// The leadership lock's own task (review A-06): one bounded statement per `heartbeat` on the
/// lock's own session, which keeps the server from ever seeing that session go silent while this
/// instance lives — the lease exists to end a *lost* node's session, never a live one's — and
/// which notices a lock someone else has taken within one beat instead of at the binlog loop's
/// next 60 s check (a check that loop could also be too busy to run).
///
/// A beat that cannot be answered is not fatal: the session is dropped, a fresh one is opened and
/// the lock and the epoch confirmed again (`coord::LockSession::rejoin`), so a GC pause, a CPU
/// starvation or a proxy blip never ends a healthy instance with builds running. Only a rejoin
/// that finds the lock held elsewhere, or the epoch moved, says this instance was replaced.
///
/// What two periods of unanswered beats do say (ruling 1) is `Uncertain`: the gates close and the
/// writes in flight are fenced, because the lease — the server's clock, which we cannot read — may
/// already be running out. `Lease::new` demands a lease of at least `4 x heartbeat` so that all of
/// this, and one more beat to confirm the lock on the way back, ends before the lease does.
///
/// The task ends — and with it the session, which releases the named lock — only when the engine
/// says its loop is over (`stop`: [`LockTask::stop`] after the cursor save at shutdown, or
/// `LockTask`'s `Drop` on every other way out: an error, a panic, a dropped engine). The shutdown
/// signal does NOT end it (#438): the engine is still writing after that signal — the start's
/// forced save, the final flush, the cursor save at shutdown — and a lock released there let a
/// standby, or an instance that was starting, take over and bump the epoch under a leader that
/// had not written its last. The signal keeps the one job it had that is not the lock's: a fence
/// still running is not waited for by a process that is leaving.
///
/// A panic in the task is the one way out that leaves the engine running, and the session is
/// this function's, not the beat loop's, so that way out still keeps the order a takeover keeps:
/// the gates close (`Fenced`, which also stops the engine at its next check), the writes in
/// flight are ended through the fence, and only then does the session go. Before, the panic
/// dropped the session, and the lock with it, under gates that still read `Active`: nothing holds
/// this task's handle, and a dropped `watch` sender leaves its last value standing.
pub(super) async fn run_lock_beat<D: LockBeat + Send + 'static, F: WriteFence>(
    mut d: D,
    heartbeat: Duration,
    metrics: Arc<Metrics>,
    state: watch::Sender<LeaderState>,
    fence: Arc<F>,
    shutdown: watch::Receiver<bool>,
    stop: watch::Receiver<bool>,
) {
    let beats = std::panic::AssertUnwindSafe(beat_until_stop(
        &mut d, heartbeat, &metrics, &state, &fence, shutdown, stop,
    ));
    if let Err(p) = futures_util::FutureExt::catch_unwind(beats).await {
        let why = format!(
            "the leadership lock's own task panicked ({}) with the lock still ours",
            panic_text(p.as_ref())
        );
        error!("{why}; every write gate closes and the writes in flight are ended before the lock is released");
        publish_leader(&state, LeaderState::Fenced(why));
        quarantine_writes(&mut None, &fence).await;
    }
    // `d` goes here, and the session with it: the named lock is released now and not before.
}

/// What a caught panic said, for its log line: `panic!` carries a `&str` or a formatted `String`.
pub(super) fn panic_text(p: &(dyn std::any::Any + Send)) -> &str {
    if let Some(s) = p.downcast_ref::<&str>() {
        s
    } else if let Some(s) = p.downcast_ref::<String>() {
        s
    } else {
        "no message"
    }
}

/// [`run_lock_beat`]'s beat loop. It borrows the session, so however it ends — `stop`, a fence,
/// or a panic — the session outlives it.
pub(super) async fn beat_until_stop<D: LockBeat, F: WriteFence>(
    d: &mut D,
    heartbeat: Duration,
    metrics: &Metrics,
    state: &watch::Sender<LeaderState>,
    fence: &Arc<F>,
    mut shutdown: watch::Receiver<bool>,
    mut stop: watch::Receiver<bool>,
) {
    let uncertain_after = proof_window(heartbeat);
    // The loop's own clock is `tokio::time`'s, not `std`'s, because the two windows below and the
    // sleeps that bound them must be measured by the same clock (#375): with a `std::time::Instant`
    // here, the beats' progress depended on the runner's scheduler as well as on the beats, and a
    // loaded CI runner could stretch the wall time of one unanswered beat past `uncertain_after`
    // and close the gates on a single blip. A paused clock (the tests) now moves this only when a
    // beat period passes; outside one, `tokio::time::Instant` is the very instant `std` reads.
    let mut last_ok = tokio::time::Instant::now();
    let mut fencing: Option<JoinHandle<usize>> = None;
    let mut watch_shutdown = true;
    loop {
        match d.beat().await {
            Ok(Beat::Held) => {
                metrics.leader_beat_ok();
                last_ok = tokio::time::Instant::now();
                publish_leader(state, LeaderState::active(last_ok, heartbeat));
            }
            Ok(Beat::Taken(why)) => {
                quarantine_writes(&mut fencing, fence).await;
                fence_leader(metrics, state, why);
                return;
            }
            Err(e) => {
                Metrics::add(&metrics.leader_beat_failures, 1);
                warn!(
                    "leadership lock: beat failed ({}); rejoining",
                    e.root_cause()
                );
                // Unconfirmed from here until a beat or the rejoin answers (#938); the gates keep
                // reading the proof's clock.
                doubt_leader(state);
                // The beat that just failed answered nothing, so the clock may already have run
                // past the two-beat window: close the gates now, before (and independently of) the
                // rejoin. The rejoin is itself bounded below, but this check fires the `Uncertain`
                // transition on time wherever the rejoin happens to be (lv-super ruling 1, A-06).
                if last_ok.elapsed() >= uncertain_after {
                    hold_writes(metrics, state, fence, &mut fencing, uncertain_after);
                }
                // A rejoin whose session statements cannot be answered must not stall the beat task
                // (it is the task that is supposed to notice the lease ending). Each statement is
                // bounded to a heartbeat in `coord`; bound the whole attempt too, and treat a stall
                // as a transient deferral so the gates stay closed and the next beat tries again.
                match tokio::time::timeout(uncertain_after, d.rejoin()).await {
                    Ok(Ok(())) => {
                        metrics.leader_beat_ok();
                        last_ok = tokio::time::Instant::now();
                        publish_leader(state, LeaderState::active(last_ok, heartbeat));
                        info!("leadership lock: session re-opened, the lock and epoch confirmed; still the active instance");
                    }
                    // The lock server is away (or a rejoin statement went unanswered): the lease is
                    // the server's own clock, so this instance keeps its lock there for now and the
                    // next beat tries again. The failed beat already counted; a deferred rejoin is
                    // not a second one, and the gates stay closed until a beat or rejoin answers.
                    Ok(Err(e)) if binlog::is_transient(&e) => {
                        warn!("leadership lock: rejoin deferred ({})", e.root_cause());
                        // One rejoin per beat, whatever the wait below does. A link that refuses a
                        // connection outright answers in microseconds — `GET_LOCK(name, 0)` never
                        // waits and a proxy that closes the socket fails at once — so without this
                        // the beat task retries back to back: hundreds of connects a second against
                        // the server it is waiting for, and a `leader_beat_failures` counter that
                        // counts the retry rather than the beats. Cost stays one statement per
                        // `LAZYVIEW_LOCK_HEARTBEAT_MS` (lv-super ruling 1).
                        tokio::time::sleep(heartbeat).await;
                    }
                    // The rejoin could not be completed inside the uncertainty window: same as a
                    // deferred rejoin — the link is not answering, so stay `Uncertain`.
                    Err(_) => {
                        warn!("leadership lock: rejoin timed out after {uncertain_after:?}; staying uncertain");
                    }
                    // The lock answered and said this instance is the replaced one (the lock is held
                    // elsewhere, or the epoch moved while we were away): fence and stop.
                    Ok(Err(e)) => {
                        quarantine_writes(&mut fencing, fence).await;
                        fence_leader(metrics, state, format!("{e:#}"));
                        return;
                    }
                }
            }
        }
        // The bound, checked once per pass: a beat that hung until its timeout answered nothing
        // either, and the time it hung for counts towards this. One answered beat resets it.
        if last_ok.elapsed() >= uncertain_after {
            hold_writes(metrics, state, fence, &mut fencing, uncertain_after);
        }
        tokio::select! {
            _ = tokio::time::sleep(heartbeat) => {}
            // The process is leaving: a fence still running is not worth its wait. The lock is
            // NOT released here — the engine still writes until `stop` (#438). A closed shutdown
            // channel is watched no more (`changed()` would answer it at once, every turn).
            r = shutdown.changed(), if watch_shutdown => match r {
                Ok(()) if *shutdown.borrow() => stop_fencing(&mut fencing),
                Ok(()) => {}
                Err(_) => watch_shutdown = false,
            },
            // The engine's loop is over (or the engine went): release the lock now rather than
            // hold it until the lease does. A lease row is given back here, on the session that
            // still holds it; a named lock goes with the session, after this returns.
            _ = stop.changed() => {
                stop_fencing(&mut fencing);
                d.release().await;
                return
            },
        }
    }
}

/// What [`Engine::fence`] answers on a PostgreSQL source ([`pg_fence_answer`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PgFenceAnswer {
    /// Every delivered transaction is visible: read.
    Read,
    /// Not yet: read nothing now, keep everything buffered.
    Hold,
    /// Read nothing now and re-open the stream at the saved cursor after this flush.
    Reopen,
    /// No answer this function may give: the MySQL-family refusal stands.
    Refuse,
}

/// The PostgreSQL arm of [`Engine::fence`], pure (#57). `step` is the answer of the stream flush
/// running now (E3b, lv-super's ruling of 2026-12-29 — the minimal flush fence: `flush_draining`
/// asked `PgReader::flush_step` once before the flush, #1071's `pgsrc::fence::flush_step` mapped
/// it), and the flush does exactly what it says: `Read` reads; `Hold` (`NotYet`, or an `Unknown` the
/// same session can be asked again) keeps everything buffered for the next flush, within the
/// buffers' existing bounds, with no visibility delay standing in; `Reopen` (an xid-0 batch, a
/// closed fence session) reads nothing and re-opens the stream at the saved cursor.
///
/// `None` is a fence asked where no stream answered one: the stream flush, its catalog re-check and
/// the final flush at shutdown all ask the reader first (`Engine::pg_ask_fence`), so this is a run
/// with no reader (before its stream opens, or after a refused reconnect). While the stream has
/// `delivered` no change of a table the views read since this run began (nor is one open now),
/// there is no delivered transaction a read could miss — every read sees at least the state the run
/// started from (the first wave's exported snapshot, or the saved position a resumed run's views
/// were applied to). From the first delivered change on, the refusal stands. One match, no I/O.
fn pg_fence_answer(step: Option<crate::pgsrc::fence::FlushStep>, delivered: bool) -> PgFenceAnswer {
    use crate::pgsrc::fence::FlushStep;
    match step {
        Some(FlushStep::Read) => PgFenceAnswer::Read,
        Some(FlushStep::Hold) => PgFenceAnswer::Hold,
        Some(FlushStep::Reopen) => PgFenceAnswer::Reopen,
        None if !delivered => PgFenceAnswer::Read,
        None => PgFenceAnswer::Refuse,
    }
}

/// Refuses a PostgreSQL source at the MySQL family's fence: the guard that makes [`Engine::fence`]
/// a real refusal, compiled into every profile, not a `debug_assert` a release build drops.
///
/// [`Engine::fence`] is the MySQL family's fence — the GTID wait, the consistent-snapshot position,
/// the commit-order row, and the `LAZYVIEW_VISIBILITY_DELAY_MS` timing fallback. None is an answer a
/// PostgreSQL server gives or a PostgreSQL source may use: that family's fence is its own server's
/// snapshot ([`crate::pgsrc::fence`], run by the flush at the slot's boundary), and a configured
/// visibility delay is not a fence at all — it is the MySQL-family fallback for a server that could
/// not answer exactly, and a PostgreSQL server answers exactly (issue #57). So a PostgreSQL source
/// that reaches this function is a misrouting, and the honest answer is an error that names the cause.
///
/// S2g keeps it unreachable until S5d-2 lets an engine hold a PostgreSQL reader. The `debug_assert`
/// this replaced caught the misrouting only in debug runs (the tests are debug); in a release build it
/// compiled out, and the timing fallback below would have answered for a source it can say nothing
/// about — a silent degradation the owner rule forbids. Returning `Err` before any MySQL-family work
/// touches the source holds in every profile, and it runs once per flush, not per event, so its cost
/// is nothing on the event path.
fn refuse_postgres_at_fence(source_family: crate::dialect::Family) -> Result<()> {
    if source_family == crate::dialect::Family::Postgres {
        return Err(anyhow!(
            "a PostgreSQL source reached the MySQL-family fence: the xid fence \
             (`src/pgsrc/fence.rs`) is this family's only answer, and a configured visibility \
             delay is not one (issue #57, PR S3a)"
        ));
    }
    Ok(())
}

impl Engine {
    /// Another replica uses our server id. A random LAZYVIEW_SERVER_ID is re-rolled (`true`:
    /// reconnect right away); a configured one can only be reported (`false`: keep retrying).
    pub(super) fn reroll_server_id(&mut self) -> bool {
        if self.cfg.server_id_fixed {
            error!(
                server_id = self.cfg.server_id,
                "another replica connects with the same server id; set a unique LAZYVIEW_SERVER_ID"
            );
            return false;
        }
        let old = self.cfg.server_id;
        self.cfg.server_id = crate::config::random_server_id();
        info!(
            old,
            new = self.cfg.server_id,
            "server id collision with another replica; using a new random server id"
        );
        true
    }

    /// XA COMMIT of a transaction read in this run: its rows become visible now.
    #[allow(clippy::type_complexity)] // xa_committed: each entry pairs a table/kind with its before-and-after binlog rows.
    pub(super) fn xa_committed(&mut self, reader: &Reader, xid: &str, xa: XaTxn) -> Result<()> {
        let mut by_table: Vec<(
            TableRef,
            binlog::RowsKind,
            Vec<(Option<BinlogRow>, Option<BinlogRow>)>,
        )> = Vec::new();
        for (t, kind, b, a) in xa.rows {
            match by_table.last_mut() {
                Some((lt, lk, v)) if *lt == t && *lk == kind => v.push((b, a)),
                _ => by_table.push((t, kind, vec![(b, a)])),
            }
        }
        for (t, _kind, rows) in by_table {
            if let Some(route) = self.routes.get(&t).cloned() {
                self.mark_any(&route, &xa.start.to_position());
                // C-01 (#7): the staged rows decode under the layout they were
                // read with; resolve it again (the map outlives the transaction). Rows
                // whose image cannot be read are dropped as a whole, and the disagreement
                // costs the views that read the table ONE re-read of their source (latched
                // per table and shape, see [`Self::drop_unreadable`]) — never a read by
                // guessed positions.
                match Self::rows_image(reader, &t, &rows) {
                    Ok(image) => self.feed_rows(
                        &route,
                        rows.iter().map(|(b, a)| (b.as_ref(), a.as_ref())),
                        image.as_ref(),
                        &xa.start.to_position(),
                    ),
                    Err(e) => self.drop_unreadable(
                        reader,
                        &t,
                        &e.to_string(),
                        Level::WARN,
                        &xa.start.to_position(),
                    ),
                }
            }
            if let Some(s) = self.dedup.core.source(&t, None) {
                self.feed_core(
                    &s,
                    rows.iter().map(|(b, a)| (b.as_ref(), a.as_ref())),
                    Some(&xa.start.to_position()),
                    !self.routes.contains_key(&t),
                );
            }
        }
        // The XA byte bound gave these tables up (`XaTxn::shed`, `Engine::xa_keep_rows`): every view
        // that reads one of them re-derives it from the source — ONE whole-view refresh, never a
        // rebuild. This is the row of the review's table that read "XA rows on tables that views
        // read | no bound", and the reason a bound could be put on them at all: these rows used to be
        // kept without a limit because losing them cost the view a rebuild, which the owner rule
        // forbids. A refresh is allowed in its place, and it is exact: the commit is already in the
        // source (the rows became visible at it).
        //
        // What this does NOT deliver, and what PR #588's review R-7 made the comment say out loud:
        // "the refresh runs from the unit cursors a chunk at a time, so no path holds the view" is
        // true only of a view a cursor can walk (`crate::engine::sweep`). The marking below is the
        // fan-out itself — one transaction, up to `2k` versions of `k` views all owing a whole read at
        // the same moment — and the views a cursor cannot walk take one `SELECT` over their whole
        // source and hold it, with its converted rows, until the apply returns. Since
        // `02-mem-chunk-whole-read` that set is narrow: the plan conjuncts of
        // [`crate::engine::sweep::whole_read_reason`] are the honest floor for shapes the analyzer
        // already routes elsewhere (a global aggregate and a top-N are `Mode::Global`, a plan with no
        // unit of its own is `Mode::Full`) or cannot chunk honestly (a window whose partitions are not
        // the unit), and the other reason is `WholeReason::PoolPermits` — pools too small to hold the
        // sweep's two cursors, which `LAZYVIEW_MAX_SOURCE_CONCURRENCY` and
        // `LAZYVIEW_MAX_TARGET_CONCURRENCY` turn back into a sweep. A PostgreSQL target is no longer
        // one of them: its units walk by keyset pagination
        // (`crate::target::postgres::TargetUnitsPg`). What those reads leave is bounded here in
        // AGGREGATE: `live_begin` admits them against the XA pot, so the `2k` of them cannot all be in
        // memory at once, and a read that does not fit the pot does not start (its view keeps this
        // `all` flag and asks again on the slot's `retry_at`).
        // The saved position keeps waiting for the transaction (`save_floor_of`), so a crash before
        // the refresh lands replays it and the rows are fed as the transaction's own.
        //
        // Cold path, once per resolved transaction: nothing added per binlog event and no allocation
        // on the hot path; one pass over the slots' live and building versions, which is what the
        // unrouted case below already pays.
        if !xa.shed.is_empty() {
            for s in self.slots.iter_mut() {
                let mut marked = 0usize;
                if let Some(l) = s.live.as_mut() {
                    if xa
                        .shed
                        .iter()
                        .any(|t| crate::engine::routes::plan_reads_table(&l.plan, t))
                    {
                        l.dirty.all = true;
                        l.since.get_or_insert_with(|| xa.start.to_position());
                        marked += 1;
                    }
                }
                if let Some(n) = s.next.as_mut() {
                    if xa
                        .shed
                        .iter()
                        .any(|t| crate::engine::routes::plan_reads_table(&n.plan, t))
                    {
                        // A version that is still being built was never maintained: what this
                        // transaction did not hand it, only its build can, so the debt rides the
                        // flag the swap hands on (today's rule for the unrouted case below, whose
                        // views are exactly this shape: defined while the transaction was prepared).
                        n.dirty.mark_rebuild(RebuildReason::XaRowBudget);
                        n.dirty.all = true;
                        n.since.get_or_insert_with(|| xa.start.to_position());
                        marked += 1;
                    }
                }
                if marked > 0 {
                    warn!(view = %s.name, xid,
                        "the rows this XA transaction kept for a table the view reads were shed by \
                         the XA byte budget; the view takes one whole-view refresh at this commit");
                    self.first_dirty.get_or_insert_with(Instant::now);
                }
            }
        }
        // Only the tables whose rows were dropped (past `Config::mem.xa_hold_bytes`) still cost a view a
        // rebuild: say so, it is the one case this run could not trace the change.
        if xa.other_tables.is_empty() {
            return Ok(());
        }
        for s in self.slots.iter_mut() {
            for (p, d, since) in s
                .live
                .iter_mut()
                .map(|l| (&l.plan, &mut l.dirty, &mut l.since))
                .chain(
                    s.next
                        .iter_mut()
                        .map(|n| (&n.plan, &mut n.dirty, &mut n.since)),
                )
            {
                let reads = p.tables.iter().any(|t| xa.other_tables.contains(t))
                    || p.cascades.iter().any(|c| {
                        xa.other_tables
                            .contains(&(c.parent.schema.clone(), c.parent.name.clone()))
                    });
                if reads {
                    warn!(view = %s.name, xid, "a view defined while this XA transaction was prepared reads a table whose rows were dropped; rebuilding it");
                    d.mark_rebuild(RebuildReason::XaTableDrop);
                    d.all = true;
                    since.get_or_insert_with(|| xa.start.to_position());
                }
            }
        }
        self.first_dirty.get_or_insert_with(Instant::now);
        Ok(())
    }

    // ---------------------------------------------------------------- flush

    /// The leadership gates (review A-06 condition 3, lv-super ruling 1): one `watch` borrow — an
    /// atomic read, no allocation, no round trip — asked before any *new* work is issued and never
    /// per binlog event: the flush entry, the position save, the state-row writes, and a failed
    /// metadata statement. `true` means nothing new may start here: this instance is either the
    /// replaced one (`Fenced`, which ends the loop with the fatal error naming both epochs) or the
    /// one that cannot prove its lease right now (`Uncertain`, which an answered beat restores).
    ///
    /// The refresh supervisor's write ops are gated by the same state, through
    /// [`supervisor::LeaderGate`]; `leader_hold` is what keeps the loop off a closed gate.
    pub(super) fn leader_holds_writes(&self) -> bool {
        leader_holds(&self.leader_state)
    }

    /// Waits until the transactions read from the binlog are visible to readers: binlog events
    /// are shipped before the engine commit completes.
    pub(super) fn exact_fence(&self) -> bool {
        (self.flavor.is_mysql_family() && self.last_gtid.is_some())
            || self.snapshot_fence == Some(true)
            || self.commit_fence == Some(true)
    }

    /// A lost fence session must not fall through to another mechanism on the dead connection.
    /// The optional test gate holds that error before the existing bounded heal; production has
    /// no gate and pays only the connection-loss check on this error path.
    async fn heal_lost_fence(&mut self, e: &anyhow::Error, stream_role: bool) -> bool {
        let lost = match (&self.read_role, stream_role) {
            (Some(rr), true) => rr.ctrl.gone(e),
            _ => self.src.gone(e),
        };
        if !lost {
            return false;
        }
        if let Some(park) = self.fence_park.take() {
            debug!("test fence park: failed source fence");
            let _permit = park
                .acquire()
                .await
                .expect("the fence park semaphore is never closed");
        }
        self.heal_src().await;
        true
    }

    /// `Ok(false)`: the last transaction read is not visible yet (a wait timed out), so nothing
    /// may be read from the sources now. `Err`: the source is not one this function can fence at
    /// all — see [`refuse_postgres_at_fence`], the PostgreSQL guard at its entry.
    ///
    /// The mechanisms are the flavor's (`mysql::gtid_wait`, `maria::snapshot_position`,
    /// `mysql::commit_order`); the engine keeps only the caches (`snapshot_fence`,
    /// `snapshot_watermark`, `commit_fence`, `commit_fenced`), the retry policy (`retry_src`) and
    /// the `LAZYVIEW_VISIBILITY_DELAY_MS` fallback. Which mechanism is a fence at all is the
    /// flavor's answer too: `snapshot_watermark` says whether waiting on the consistent-snapshot
    /// position proves anything (`Flavor::snapshot_position_is_watermark`).
    pub(super) async fn fence(&mut self) -> Result<bool> {
        // Issue #57, PR S3a's one line for the PostgreSQL family: this function is the MySQL
        // family's fence — the GTID wait, the consistent-snapshot position, the commit-order row,
        // the `LAZYVIEW_VISIBILITY_DELAY_MS` timing fallback. None of them is an answer a
        // PostgreSQL server gives or a PostgreSQL source may use, so a PostgreSQL source is refused
        // here, by name, before any of the MySQL mechanisms runs. The guard is a real `Err`, not the
        // `debug_assert_ne!` it replaces: a release build compiled that assert out, and a misrouted
        // source would have taken the timing fallback below as if it were a fence — the silent
        // degradation the owner rule forbids. A PostgreSQL source's fence is its own server's
        // snapshot (`crate::pgsrc::fence`, run by the flush at the slot's boundary), never a wait.
        //
        // E3b (lv-super's ruling of 2026-12-29, the minimal flush fence): inside a stream flush the
        // answer is that flush's own server snapshot, asked once by `flush_draining`; outside one,
        // E3a's answer, then the refusal ([`pg_fence_answer`] says which). Cost on the MySQL family:
        // the family compare below, as before.
        if self.cfg.source_family == crate::dialect::Family::Postgres {
            match pg_fence_answer(self.pg_fence, self.pg_delivered || self.txn_view_seen) {
                PgFenceAnswer::Read => return Ok(true),
                PgFenceAnswer::Hold => return Ok(false),
                PgFenceAnswer::Reopen => {
                    self.pg_reopen = true;
                    return Ok(false);
                }
                PgFenceAnswer::Refuse => {}
            }
        }
        refuse_postgres_at_fence(self.cfg.source_family)?;
        // Read endpoint (PR G §3.1): the one wait of the flush is the executed **set** at the
        // operator's bound, on the read connection (visibility is a server property: one wait
        // covers every read of the flush, the supervised pool included — it shares the
        // endpoint). The timing fallbacks below (`LAZYVIEW_VISIBILITY_DELAY_MS`, the commit-
        // order row, the snapshot wait) are writer-node mechanisms and are NEVER taken for a
        // reader: a failed wait fails the reads of this flush (everything stays buffered for
        // the next one), it never answers from rows the reader has not applied.
        if self.read_role.is_some() {
            match self.read_wait_on().await {
                Ok(()) => return Ok(true),
                Err(e) => {
                    if supervisor::transient_conn(&e) {
                        self.heal_src().await;
                    }
                    // The wait site owns the streak's one WARN (#591). The flush still counts every
                    // real refused ask; a held turn sent no statement and asks nothing.
                    if self.read_asked {
                        Metrics::add(&self.metrics.refresh_errors, 1);
                    }
                    debug!("read endpoint not caught up: {e:#}");
                    // `Ok(false)`, not `Err`: the reader is a transaction behind (or the wait timed
                    // out), which is the flush's own "not visible yet, keep everything buffered"
                    // answer — the `Err` of this function is reserved for a source it cannot fence
                    // at all (the PostgreSQL guard at its entry).
                    return Ok(false);
                }
            }
        }
        // MySQL / Percona with GTIDs: `WAIT_FOR_EXECUTED_GTID_SET` (see `mysql::gtid_wait`) on
        // the whole tracked set, not just the last transaction read (ruling 7): on a
        // multi-source topology (Galera, PXC, GR) the node must execute transactions of many
        // source ids, and waiting on only the last one approves reads that still miss others.
        // The set renders once per flush (the text is cached until the next merge).
        if self.flavor.is_mysql_family() {
            let target = self.executed_gtid_text().or_else(|| self.last_gtid.clone());
            if let Some(g) = target {
                let r = self.src.gtid_wait(&g).await;
                self.metrics.beat();
                match r {
                    // 0: executed; 1: timed out.
                    Ok(Some(Some(0))) => return Ok(true),
                    Ok(Some(Some(_))) => {
                        warn!("transaction not visible after 5 s (WAIT_FOR_EXECUTED_GTID_SET timed out); retrying");
                        return Ok(false);
                    }
                    Ok(_) => debug!("gtid fence returned NULL"),
                    Err(e) => {
                        debug!("gtid fence unavailable: {e}");
                        if self.heal_lost_fence(&e, false).await {
                            return Ok(false);
                        }
                        if binlog::is_transient(&e) {
                            // #1005: an answered lock conflict is retried later on the same connection.
                            if supervisor::transient_conn(&e) {
                                self.heal_src().await;
                            }
                            return Ok(false);
                        }
                    }
                }
            }
        }
        // The consistent-snapshot wait (`maria::snapshot_position` behind `visible_upto`) is a
        // fence only where the reported position is a committed-transaction watermark
        // (`snapshot_watermark`, the flavor's answer): MariaDB's is. The MySQL family reports its
        // raw binlog write position, which has already passed transactions still in flight that
        // the snapshot itself cannot read (Percona Server 8.4: the position advanced past an
        // in-flight update whose row the snapshot still showed as old), so waiting on it would
        // approve a stale read. Those flavors take the GTID wait above and the commit-order row
        // below; a server that reports no position at all (MySQL Community) rules itself out.
        if self.snapshot_watermark && self.snapshot_fence != Some(false) && self.boundary.is_some()
        {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut pause = Duration::from_millis(1);
            loop {
                match self.visible_upto().await {
                    Ok(Some(p)) => {
                        self.snapshot_fence = Some(true);
                        if p >= self.boundary.to_position() {
                            return Ok(true);
                        }
                        if Instant::now() >= deadline {
                            warn!("transaction not visible after 5 s (consistent snapshot behind the binlog position read); retrying");
                            return Ok(false);
                        }
                        self.metrics.beat();
                        tokio::time::sleep(pause).await;
                        pause = (pause * 2).min(Duration::from_millis(50));
                    }
                    Ok(None) => {
                        debug!("no binlog snapshot position; using LAZYVIEW_VISIBILITY_DELAY_MS");
                        self.snapshot_fence = Some(false);
                        break;
                    }
                    Err(e) => {
                        debug!("snapshot fence unavailable: {e:#}");
                        if self.heal_lost_fence(&e, true).await {
                            return Ok(false);
                        }
                        if binlog::is_transient(&e) {
                            // #1005: an answered lock conflict is retried later on the same connection.
                            if supervisor::transient_conn(&e) {
                                self.heal_src().await;
                            }
                            return Ok(false);
                        }
                        break;
                    }
                }
            }
        }
        // The commit-order fence (`mysql::commit_order`, through `src/fence.rs` which only that
        // file calls): one row of our own, committed after every transaction read. It runs
        // whenever the consistent-snapshot wait is not the fence in force: the flavor says its
        // position is no watermark (the MySQL family), or the server ruled itself out by
        // reporting none. It is a WRITER-side mechanism: on a read-only node (the role probe of
        // `mysql::read_node`, asked once per connection) the row could not be written — the
        // wait then falls through to the visibility delay exactly as on a server that rules the
        // mechanism out, and with GTIDs on the wait above already returned. The engine keeps
        // only the caches and the `LAZYVIEW_VISIBILITY_DELAY_MS` fallback.
        if (self.snapshot_fence == Some(false) || !self.snapshot_watermark)
            && self.boundary.is_some()
        {
            if self.read_node.is_none() {
                // Asked of the stream server: the reader is read-only by definition, and a
                // read-only answer from it would rule this fence out for the whole connection
                // ([`Engine::on_stream`]).
                match self.stream_role().read_node().await {
                    Ok(read_node) => self.read_node = read_node,
                    Err(e) => {
                        if self.heal_lost_fence(&e, true).await {
                            return Ok(false);
                        }
                        return Err(e);
                    }
                }
            }
            if self.read_node != Some(true) {
                let mut state = FenceState {
                    snapshot: self.snapshot_fence,
                    commit_order: self.commit_fence,
                    committed: self.commit_fenced.clone(),
                };
                let fallback = self.fallback_wait();
                let mut report = crate::source::FenceReport::default();
                let at = self.boundary.to_position();
                // Held across the round trip, which takes `&mut self` (the stream server's
                // connection): an `Arc` clone and a copy of the instance id, once per fence step —
                // never per event, next to the `FenceState` clone above.
                let metrics = self.metrics.clone();
                let instance_id = self.cfg.instance_id.clone();
                match self
                    .stream_role()
                    .commit_order(
                        &at,
                        &instance_id,
                        &fallback,
                        &mut state,
                        &mut report,
                        &metrics,
                    )
                    .await
                {
                    Ok(mysql::CommitStep::Written) => {
                        self.keep_fence_state(state);
                        self.log_fence_report(report, &fallback);
                        return Ok(true);
                    }
                    Ok(mysql::CommitStep::RuledOut) => {
                        self.keep_fence_state(state);
                        self.log_fence_report(report, &fallback);
                    }
                    Err(e) => {
                        self.keep_fence_state(state);
                        if self.heal_lost_fence(&e, true).await {
                            return Ok(false);
                        }
                        if supervisor::transient_conn(&e) {
                            self.heal_src().await;
                        }
                        return Ok(false);
                    }
                }
            }
        }
        if !self.cfg.visibility_delay.is_zero() {
            tokio::time::sleep(self.cfg.visibility_delay).await;
        }
        Ok(true)
    }

    /// The binlog position up to which every transaction is visible, from a consistent
    /// snapshot (`None`: the server does not report one, e.g. MySQL Community).
    pub(super) async fn visible_upto(&mut self) -> Result<Option<Position>> {
        // A transient failure here used to end the flush's exact fence: repeat the whole read
        // (the boundary shape of `retry_src`), and let the caller fall back to the visibility
        // delay only once the tries are spent.
        let fail = self.cfg.test_fail_snapshot;
        // The stream server's consistent-snapshot position ([`Engine::on_stream`]): it is a
        // position in the stream, and the reader's answer would be a position in its own copy.
        self.retry_stream("reading the binlog snapshot position", |try_no, src| {
            Box::pin(src.snapshot_position(fail, try_no))
        })
        .await
    }

    /// Writes the commit-order caches back after one wait: the engine owns
    /// them, the source only reads and updates them for one wait.
    pub(super) fn keep_fence_state(&mut self, state: FenceState) {
        self.snapshot_fence = state.snapshot;
        self.commit_fence = state.commit_order;
        self.commit_fenced = state.committed;
    }

    /// The fallback wait as the WARN names it: the configured `LAZYVIEW_VISIBILITY_DELAY_MS`.
    pub(super) fn fallback_wait(&self) -> String {
        match self.cfg.visibility_delay.as_millis() {
            0 => "waits LAZYVIEW_VISIBILITY_DELAY_MS (0 ms: no wait) instead".to_string(),
            ms => format!("waits LAZYVIEW_VISIBILITY_DELAY_MS ({ms} ms) instead"),
        }
    }

    /// Logs what the commit-order seam reported. A failed probe's error is the shared module's
    /// host-neutral text; lazyview words it and adds its own fix here ([`meta::fence_unavailable`]).
    fn log_fence_report(&mut self, report: crate::source::FenceReport, fallback: &str) {
        if let Some(w) = report.fence_warn {
            self.warn_fence(w);
        }
        if let Some(e) = report.probe_failed {
            self.warn_fence(crate::meta::fence_unavailable(&e, fallback));
        }
    }

    /// Logs a commit-fence ERROR once per engine (one engine per process). An operator deviation
    /// (the fence table missing and the account unable to create it) is one ERROR line naming the
    /// GRANT or the setup run that fixes it; lazyview carries on with the weaker fallback.
    pub(super) fn warn_fence(&mut self, what: impl std::fmt::Display) {
        if !std::mem::replace(&mut self.fence_warned, true) {
            error!("{what}");
        }
    }

    /// The stream's session text, with the cursor-schema bound checked before a dirty render or
    /// a cache clone. `Err` names the hold-back reason. A clean cache only clones once; a dirty
    /// cache renders once after this check, and the stream passes that text to the refusal handler.
    /// Other paths keep the unbounded accessor because a save must report an over-bound set rather
    /// than silently shed it.
    pub(super) fn executed_gtid_text_for_stream(
        &mut self,
    ) -> std::result::Result<Option<String>, &'static str> {
        if self.flavor.dump_anchor_needs_state()
            && !self.gtid_seed_unproven
            && !self.executed.is_empty()
        {
            let too_large = if self.executed_renders.set_dirty {
                source::render_set_len_bounded(
                    self.flavor,
                    &self.executed,
                    crate::meta::MAX_CURSOR_BYTES,
                )
                .is_none()
            } else {
                self.executed_renders
                    .set
                    .as_ref()
                    .is_some_and(|text| text.len() > crate::meta::MAX_CURSOR_BYTES)
            };
            if too_large {
                return Err("the saved GTID set exceeds the cursor schema bound");
            }
        }
        Ok(self.executed_gtid_text())
    }

    /// Saves the position replay must restart from: never past a change still pending (see
    /// [`crate::engine::lag::pending_floor_of`]) or an open prepared XA transaction (its rows must be re-read
    /// after a restart to be applied at XA COMMIT), unless that one stayed unresolved for
    /// longer than [`XA_PIN_MAX`]. The boundary is a real resume point (`Cursor::is_some`), so
    /// it needs no guard here; [`meta::load_position`] is the one place that can hand back no
    /// cursor at all (nothing saved yet, or a row of an older build).
    /// The consumed set as the flavor's canonical `[g=…]` text, rendered only when a merge has
    /// changed it (ruling 6: once per flush where a cursor is persisted or compared, never on
    /// the event path); `None` until the reader has consumed a GTID — a pre-GTID cursor text,
    /// byte for byte. `None` for the whole run too when the seed's claim could not be proven
    /// (`gtid_seed_unproven`): an unproven set must ride no save and anchor no dump.
    /// On the adopted-cursor refusal path this is at most once per stream session: the event
    /// `Some(Err)` always ends the session (`src/engine/stream.rs:1004`); a refused connect waits
    /// `Policy::CONNECT.cap` before the next attempt (`src/engine/stream.rs:788`); so at most one
    /// handler run per `CONNECT.cap`. The session start renders once only when the set changed and
    /// clones once; the handler reuses it, adding zero renders/clones. Never per event or row.
    pub(super) fn executed_gtid_text(&mut self) -> Option<String> {
        self.executed_renders
            .set_text(self.flavor, &self.executed, self.gtid_seed_unproven)
    }

    /// #1091: a mark of the consumed set at the boundary right after a source DDL some view's plan
    /// reads ([`ExecutedRenders::mark_past`]), so the save that first passes the DDL carries a set
    /// that includes it and a GTID-anchored restart does not re-read the DDL. The conditions are the
    /// save's own for a mark (`persist_position`): no set while it claims more than the stream
    /// delivered (the seed's high-water mark) or less (an XA gap), none while the boundary is
    /// another server's coordinates, none for a PostgreSQL source (its cursor is an LSN and carries
    /// no set: the slot resumes at the saved LSN itself, so there is nothing to lag behind it), and
    /// none for an empty set (a source without GTIDs resumes at the saved file and position).
    ///
    /// Cost: one render of the set (cached while the set is unchanged), once per source DDL that a
    /// view reads — the statement path, never per row or per event.
    pub(super) fn mark_past_ddl(&mut self) {
        if self.flavor == binlog::Flavor::Postgres
            || self.gtid_seed_hiw.is_some()
            || self.xa_gap_no_gtid_dump
            || self.foreign_start
            || self.executed.is_empty()
        {
            return;
        }
        let at = self.boundary.to_position();
        let set = self.executed_gtid_text();
        self.executed_renders.mark_past(&at, set);
    }

    /// The consumed set in the shape the read endpoint's wait parses ([`source::render_wait`]).
    /// The same set as [`Engine::executed_gtid_text`], rendered for the reader's function rather
    /// than for the cursor: MariaDB's `MASTER_GTID_WAIT` refuses the interval form the `[g=…]`
    /// text carries, and the cursor must keep its intervals (the dump anchors on them), so the
    /// wait gets its own render. Cached the same way the set text is (see [`ExecutedRenders`]):
    /// rendered once per change of the set, not once per flush, and never on the event path.
    ///
    /// `ask` is the caller's answer to "is there a reader to send this to". The flush's read
    /// barrier passes its own `read_role.is_some()`, so a deployment without a read endpoint — the
    /// default — is answered `None` **before any rendering**: no walk of the set, no `String`,
    /// nothing per flush. A caller that holds the endpoint (the flush's own fence, a read
    /// endpoint's build) passes `true`.
    pub(super) fn executed_wait_text(&mut self, ask: bool) -> Result<Option<&str>, &'static str> {
        self.executed_renders
            .wait_text(ask, self.flavor, &self.executed, self.gtid_seed_unproven)
    }

    /// The owned form needed by a build task, which outlives the engine borrow that produced the
    /// cached text. The read barrier borrows [`ExecutedRenders::wait_text`] directly and does not
    /// pay for this copy. An over-bound set is an error, never an empty wait target.
    pub(super) fn executed_wait_text_owned(
        &mut self,
        ask: bool,
    ) -> Result<Option<String>, &'static str> {
        self.executed_wait_text(ask)
            .map(|text| text.map(str::to_string))
    }
}

/// The two render caches of the consumed set (ruling 6, and the owner's rule that the hot path
/// allocate nothing). The set is merged into in place once per transaction; its texts are what a
/// position save, the writer fence's wait, the read barrier's wait and a read endpoint's build ask
/// for, and none of them may render on the event path. `Engine` keeps one beside the set: each
/// text renders on demand and is kept, and `changed` (a merge) / `reset` (the set replaced by a
/// re-anchor or the start's seeding) invalidate both together, so no text can outlive the set it
/// was rendered from. `renders` counts the renders that actually ran (a cache hit is not one): the
/// flush's own accounting, and the unit assertions' witness for "this path built no string".
pub(super) struct ExecutedRenders {
    /// The `[g=…]` cursor text: the grammar a resume anchors a dump on.
    set: Option<String>,
    set_dirty: bool,
    /// The same set in the grammar the reader's timed wait parses (see
    /// [`Engine::executed_wait_text`]: MariaDB's `MASTER_GTID_WAIT` refuses the interval form).
    wait: Option<String>,
    wait_dirty: bool,
    /// A latched over-bound wait render. Once the current set exceeds the render bound, later
    /// read items return the error without walking or allocating again; `reset` starts a new set.
    wait_error: Option<&'static str>,
    /// The set as it was when the stream stood at earlier boundaries, oldest first, each waiting
    /// for the saved position to get there ([`ExecutedRenders::marked`]). At most one taken by a
    /// held save ([`ExecutedRenders::mark`]); the others are taken right after a source DDL a view
    /// reads ([`ExecutedRenders::mark_past`], #1091), at most [`MAX_MARKS`] in all.
    marks: VecDeque<(Position, String)>,
    /// Texts this run rendered.
    renders: u64,
}

impl ExecutedRenders {
    /// A fresh cache for a fresh engine: nothing rendered, both getters due to render on their
    /// first call — against the empty set that answer is `None`, built by one comparison.
    pub(super) fn new() -> Self {
        Self {
            set: None,
            set_dirty: true,
            wait: None,
            wait_dirty: true,
            wait_error: None,
            marks: VecDeque::new(),
            renders: 0,
        }
    }

    /// The consumed set grew (a merge: the transaction path). Flags only, so the event path builds
    /// and frees nothing — each getter replaces its `String` the next time something actually asks
    /// for one, exactly as the set text's single flag did before the wait text joined it.
    pub(super) fn changed(&mut self) {
        self.set_dirty = true;
        self.wait_dirty = true;
    }

    /// One committed transaction's GTID `g` joins `executed`, the set these texts render (the
    /// engine's `consume_gtid`, once per transaction): the flavor's in-place merge, then
    /// [`Self::changed`] when it took. This is the only way a consumed transaction re-arms a render,
    /// so "a render happens only after a transaction was consumed" is this method's call, counted
    /// in the unit tests below rather than read off the engine.
    pub(super) fn merge(
        &mut self,
        flavor: crate::binlog::Flavor,
        executed: &mut mysql::GtidSet,
        g: &str,
    ) {
        if source::merge_gtid(flavor, executed, g) {
            self.changed();
        }
    }

    /// The consumed set was **replaced** (a re-anchor at a snapshot, the start's seeding): the
    /// texts of the old set are not merely stale but describe a set this run no longer has, so
    /// both caches go with it.
    pub(super) fn reset(&mut self) {
        self.set = None;
        self.wait = None;
        self.wait_error = None;
        self.marks.clear();
        self.changed();
    }

    /// Remembers `set`, the text of the set consumed through the boundary `at`, unless a mark still
    /// waits. One is enough: it under-claims until the position has passed it, and by then the next
    /// one can be taken.
    pub(super) fn mark(&mut self, at: &Position, set: Option<String>) {
        if self.marks.is_empty() {
            if let Some(set) = set {
                self.marks.push_back((at.clone(), set));
            }
        }
    }

    /// #1091: remembers `set`, the set consumed through `at`, the boundary right after a source DDL
    /// some view's plan reads, beside the marks still waiting. The save that first passes the DDL
    /// then carries a set that includes it, so a restart's dump, anchored on that set, starts after
    /// the DDL instead of re-reading it into plans read from the catalog after it (without this,
    /// the one waiting mark could be older than the DDL while the position was past it). A boundary
    /// not past the newest mark adds nothing. Past [`MAX_MARKS`] the oldest goes: a save between it
    /// and the next one then carries the row's own set, a longer replay, never a skipped
    /// transaction (a mark only ever under-claims what is consumed).
    pub(super) fn mark_past(&mut self, at: &Position, set: Option<String>) {
        let Some(set) = set else {
            return;
        };
        if self.marks.back().is_some_and(|(m, _)| m >= at) {
            return;
        }
        if self.marks.len() >= MAX_MARKS {
            self.marks.pop_front();
        }
        self.marks.push_back((at.clone(), set));
    }

    /// Whether a mark waits.
    pub(super) fn has_mark(&self) -> bool {
        !self.marks.is_empty()
    }

    /// The newest marked set a save at `pos` covers: everything consumed up to the mark's boundary
    /// is then applied or re-read from `pos` on, so a dump anchored on the set skips nothing that is
    /// still owed. A mark above `pos` claims too much and stays.
    pub(super) fn marked(&self, pos: &Position) -> Option<&str> {
        self.marks
            .iter()
            .rev()
            .find(|(at, _)| at <= pos)
            .map(|(_, set)| set.as_str())
    }

    /// The row holds a set at least as new as every mark a save at `pos` covers: those go.
    pub(super) fn saved(&mut self, pos: &Position) {
        self.marks.retain(|(at, _)| at > pos);
    }

    /// See [`Engine::executed_gtid_text`]. On the adopted-cursor refusal path this is at most once
    /// per stream session: the event `Some(Err)` always ends the session
    /// (`src/engine/stream.rs:1004`); a refused connect waits `Policy::CONNECT.cap` before the next
    /// attempt (`src/engine/stream.rs:788`); so at most one handler run per `CONNECT.cap`. The
    /// session start renders once only when the set changed and clones once; the handler reuses it,
    /// adding zero renders/clones. A dirty render walks the set once and is counted.
    pub(super) fn set_text(
        &mut self,
        flavor: crate::binlog::Flavor,
        executed: &mysql::GtidSet,
        unproven: bool,
    ) -> Option<String> {
        let mut work = crate::source::RenderWork::default();
        self.set_text_counted(flavor, executed, unproven, &mut work)
    }

    /// The counted implementation behind [`set_text`], including the cache clone on both a dirty
    /// render and a cache hit. On a dirty save the renderer visits only the `GtidSet`'s real,
    /// non-empty entries and counts them in `entries_rendered`. The counter is stack-only and the
    /// public wrapper supplies a dummy.
    pub(super) fn set_text_counted(
        &mut self,
        flavor: crate::binlog::Flavor,
        executed: &mysql::GtidSet,
        unproven: bool,
        work: &mut crate::source::RenderWork,
    ) -> Option<String> {
        if self.set_dirty {
            self.set = if executed.is_empty() || unproven {
                None
            } else {
                self.renders += 1;
                Some(source::render_set_counted(flavor, executed, work))
            };
            self.set_dirty = false;
        }
        let cloned = self.set.clone();
        if let Some(text) = &cloned {
            work.bytes_cloned += text.len();
        }
        cloned
    }

    /// See [`Engine::executed_wait_text`]. The `ask` check runs **before** the cache, so the run
    /// that has no one to ask does not even look at the set.
    ///
    /// Cost, per read item while a reader is asked: O(1) when the cache is clean — two flag checks
    /// and a borrow of the cached `String`, no walk, no allocation, no copy. Once per **change** of
    /// the set (a [`Self::merge`] or [`Self::reset`] since the last render, never per item while
    /// the cache is clean): one bounded walk through
    /// [`source::render_wait_bounded`]. MySQL charges the rendered bytes; MariaDB charges
    /// each interval's cursor-form token while finding its high water mark. The cap is
    /// [`crate::meta::MAX_CURSOR_BYTES`], and an over-bound set latches an error instead of
    /// rendering, cloning, or falling back to one transaction. PR #956's non-empty-interval
    /// invariant means every visited entry has real work; it does not by itself bound an unsaved
    /// set, so this explicit render cap is the bound for the current set as well.
    pub(super) fn wait_text(
        &mut self,
        ask: bool,
        flavor: crate::binlog::Flavor,
        executed: &mysql::GtidSet,
        unproven: bool,
    ) -> Result<Option<&str>, &'static str> {
        let mut work = crate::source::RenderWork::default();
        self.wait_text_counted(
            ask,
            flavor,
            executed,
            unproven,
            &mut work,
            crate::meta::MAX_CURSOR_BYTES,
        )
    }

    /// The counted, explicitly limited form used by the two-size dirty-cache proof. The public
    /// wrapper supplies the schema bound; tests can use a small bound without a large fixture.
    pub(super) fn wait_text_counted(
        &mut self,
        ask: bool,
        flavor: crate::binlog::Flavor,
        executed: &mysql::GtidSet,
        unproven: bool,
        work: &mut crate::source::RenderWork,
        limit: usize,
    ) -> Result<Option<&str>, &'static str> {
        if !ask {
            return Ok(None);
        }
        if let Some(error) = self.wait_error {
            return Err(error);
        }
        if self.wait_dirty {
            self.wait = if executed.is_empty() || unproven {
                None
            } else {
                self.renders += 1;
                match source::render_wait_bounded(flavor, executed, work, limit) {
                    Some(text) => Some(text),
                    None => {
                        self.wait_error =
                            Some("the consumed GTID set exceeds the cursor schema bound");
                        None
                    }
                }
            };
            self.wait_dirty = false;
        }
        if let Some(error) = self.wait_error {
            Err(error)
        } else {
            Ok(self.wait.as_deref())
        }
    }
}

#[cfg(test)]
mod render_cache_tests {
    use super::*;
    use crate::binlog::Flavor;
    use crate::engine::read::read_wait_target;

    /// The one mark of the consumed set (#844): it counts from the moment the saved position reaches
    /// its boundary, only one waits at a time, and it goes with the set it was taken from.
    #[test]
    fn a_marked_set_counts_once_the_position_has_reached_it() {
        let at = |file: &str, pos: u64| Position {
            file: file.into(),
            pos,
        };
        let mut r = ExecutedRenders::new();
        assert!(r.marked(&at("b.000009", 9)).is_none() && !r.has_mark());
        r.mark(&at("b.000002", 500), Some("s:1-5".into()));
        r.mark(&at("b.000002", 900), Some("s:1-9".into()));
        assert_eq!(
            r.marked(&at("b.000002", 499)),
            None,
            "it would claim too much"
        );
        r.saved(&at("b.000002", 499));
        assert!(r.has_mark(), "a save below it leaves it waiting");
        assert_eq!(
            r.marked(&at("b.000002", 500)),
            Some("s:1-5"),
            "the first one"
        );
        assert_eq!(
            r.marked(&at("b.000003", 4)),
            Some("s:1-5"),
            "by file, then offset"
        );
        r.saved(&at("b.000003", 4));
        assert!(!r.has_mark());
        r.mark(&at("b.000003", 70), None);
        assert!(!r.has_mark(), "no set, no mark");
        r.mark(&at("b.000003", 70), Some("s:1-9".into()));
        r.reset();
        assert!(!r.has_mark(), "a replaced set takes its mark with it");
    }

    /// #1091: a DDL's mark waits beside the one a held save took. A save that passes the DDL takes
    /// the newest mark it covers, so a restart's dump starts after the DDL; a save below it still
    /// takes the older one; marks never go backwards; and past [`MAX_MARKS`] the oldest goes, which
    /// leaves a save below the kept ones on the row's own set (an under-claim), never past one.
    #[test]
    fn a_ddl_mark_waits_beside_the_older_one_and_the_newest_covered_goes_with_a_save() {
        let at = |pos: u64| Position {
            file: "b.000002".into(),
            pos,
        };
        let mut r = ExecutedRenders::new();
        r.mark(&at(500), Some("s:1-5".into()));
        r.mark_past(&at(900), Some("s:1-9".into()));
        r.mark_past(&at(800), Some("s:1-8".into()));
        r.mark_past(&at(950), None);
        assert_eq!(
            r.marked(&at(899)),
            Some("s:1-5"),
            "below the DDL: the older mark"
        );
        assert_eq!(r.marked(&at(900)), Some("s:1-9"), "past the DDL: its own");
        r.saved(&at(600));
        assert_eq!(
            r.marked(&at(600)),
            None,
            "the covered mark went with the save"
        );
        assert_eq!(r.marked(&at(900)), Some("s:1-9"), "the DDL's still waits");
        r.mark(&at(1000), Some("s:1-10".into()));
        assert_eq!(
            r.marked(&at(1000)),
            Some("s:1-9"),
            "a held save adds none while one waits"
        );
        r.saved(&at(900));
        assert!(!r.has_mark());
        for i in 0..MAX_MARKS as u64 + 2 {
            r.mark_past(&at(2000 + i), Some(format!("s:1-{}", 20 + i)));
        }
        assert_eq!(
            r.marked(&at(2001)),
            None,
            "the two oldest went: no claim below the rest"
        );
        assert_eq!(
            r.marked(&at(2002)).map(str::to_string),
            Some("s:1-22".to_string())
        );
        assert_eq!(
            r.marked(&at(9999)).map(str::to_string),
            Some(format!("s:1-{}", 20 + MAX_MARKS as u64 + 1))
        );
    }

    /// The owner's zero-allocation rule for the default deployment, asserted rather than read off
    /// the call order: a run **without** a read endpoint asks its barrier and renders nothing —
    /// `renders` is the witness that no walk of the set and no `String` happened, and the wait
    /// cache stays empty and still dirty, so a later heal that gains an endpoint renders normally.
    #[test]
    fn a_run_without_a_read_endpoint_renders_no_wait_text() {
        let mut r = ExecutedRenders::new();
        let executed = source::parse_set(Flavor::MariaDb, "1-2-3");
        assert!(
            !executed.is_empty(),
            "the set must hold something for a render to be due"
        );
        assert_eq!(
            r.wait_text(false, Flavor::MariaDb, &executed, false)
                .unwrap(),
            None
        );
        assert_eq!(
            r.renders, 0,
            "a run with no read endpoint built no text at all"
        );
        assert!(
            r.wait.is_none() && r.wait_dirty,
            "the barrier touched the wait cache it never needed"
        );
    }

    /// Both renders cache until the set changes (the flush asks both in one window and pays for
    /// each text once), and `changed` re-arms the pair together — so a merged set can never be
    /// answered from the text of the set before it. An unproven seed renders nothing at all.
    #[test]
    fn both_renders_cache_until_the_set_changes() {
        let uuid = "3e123456-1111-1111-1111-111111111111";
        let mut r = ExecutedRenders::new();
        let executed = source::parse_set(Flavor::MySql, &format!("{uuid}:1-9"));
        for _ in 0..2 {
            assert!(r.set_text(Flavor::MySql, &executed, false).is_some());
            assert!(r
                .wait_text(true, Flavor::MySql, &executed, false)
                .unwrap()
                .is_some());
        }
        assert_eq!(
            r.renders, 2,
            "two texts asked twice each: two renders, two cache hits"
        );
        r.changed();
        assert!(r.set_text(Flavor::MySql, &executed, false).is_some());
        assert!(r
            .wait_text(true, Flavor::MySql, &executed, false)
            .unwrap()
            .is_some());
        assert_eq!(
            r.renders, 4,
            "a changed set re-renders both texts, once each"
        );
        let mut unproven = ExecutedRenders::new();
        assert_eq!(unproven.set_text(Flavor::MySql, &executed, true), None);
        assert_eq!(
            unproven
                .wait_text(true, Flavor::MySql, &executed, true)
                .unwrap(),
            None
        );
        assert_eq!(
            unproven.renders, 0,
            "an unproven set renders no text in either grammar"
        );
    }

    /// `n` read items in a row with no transaction between them, each asking the cache and
    /// selecting its wait target the way `Engine::read_wait_on` does. Every item must get the
    /// cache's own buffer (the same pointer), never a copy of it; the text is returned once.
    fn read_items(
        r: &mut ExecutedRenders,
        flavor: Flavor,
        executed: &mysql::GtidSet,
        n: usize,
    ) -> String {
        let mut seen: Option<(*const u8, String)> = None;
        for _ in 0..n {
            let target = read_wait_target(
                true,
                r.wait_text(true, flavor, executed, false)
                    .expect("the wait render is within its bound"),
                None,
            )
            .expect("a consumed set to wait on");
            match &seen {
                None => seen = Some((target.as_ptr(), target.to_string())),
                Some((at, _)) => assert_eq!(
                    target.as_ptr(),
                    *at,
                    "a read item got a copy of the cached wait text instead of a borrow"
                ),
            }
        }
        seen.expect("at least one read item").1
    }

    /// The read wait's frequency, counted (PR #946): read items between two consumed transactions
    /// cost one render, then one borrow each, and a render runs again only after `merge` (the
    /// engine's `consume_gtid`) took a transaction. Both wait grammars: the MySQL family waits on
    /// its set text, MariaDB on one high-water line per pair.
    #[test]
    fn read_items_borrow_one_render_per_consumed_transaction() {
        const ITEMS: usize = 1000;
        let uuid = "3e123456-1111-1111-1111-111111111111";
        let (my1, my2, my4) = (
            format!("{uuid}:1"),
            format!("{uuid}:2"),
            format!("{uuid}:4"),
        );
        let (my_before, my_after) = (format!("{uuid}:1-2"), format!("{uuid}:1-2,{uuid}:4"));
        let cases: [(Flavor, [&str; 3], &str, &str); 2] = [
            (Flavor::MySql, [&my1, &my2, &my4], &my_before, &my_after),
            (
                Flavor::MariaDb,
                ["0-1-1", "0-1-2", "0-1-4"],
                "0-1-2",
                "0-1-4",
            ),
        ];
        for (flavor, [first, second, later], before, after) in cases {
            let mut r = ExecutedRenders::new();
            let mut executed = mysql::GtidSet::new();
            r.merge(flavor, &mut executed, first);
            r.merge(flavor, &mut executed, second);
            assert_eq!(r.renders, 0, "{flavor:?}: the event path renders nothing");
            assert_eq!(read_items(&mut r, flavor, &executed, ITEMS), before);
            assert_eq!(
                r.renders, 1,
                "{flavor:?}: {ITEMS} read items with no transaction between them: one render"
            );
            r.merge(flavor, &mut executed, later);
            assert_eq!(
                r.renders, 1,
                "{flavor:?}: a consumed transaction only arms the render"
            );
            assert_eq!(
                read_items(&mut r, flavor, &executed, ITEMS),
                after,
                "{flavor:?}: the items after a transaction wait for it"
            );
            assert_eq!(
                r.renders, 2,
                "{flavor:?}: one render per consumed transaction, none per item"
            );
            r.merge(flavor, &mut executed, "not-a-gtid");
            assert_eq!(read_items(&mut r, flavor, &executed, ITEMS), after);
            assert_eq!(
                r.renders, 2,
                "{flavor:?}: a token the flavor cannot merge changes nothing and re-arms nothing"
            );
        }
    }

    fn render_input(flavor: Flavor, pairs: usize) -> crate::source::mysql::GtidSet {
        let text = (0..pairs)
            .map(|i| match flavor {
                Flavor::MariaDb => format!("{}-1-1-1", 1000 + i),
                Flavor::MySql => format!("00000000-0000-0000-0000-{i:012}:1-2"),
                _ => unreachable!("only the two binlog flavors render a set"),
            })
            .collect::<Vec<_>>()
            .join(",");
        source::parse_set(flavor, &text)
    }

    #[test]
    fn dirty_wait_render_is_capped_and_latched_at_two_sizes() {
        for flavor in [Flavor::MySql, Flavor::MariaDb] {
            let small = render_input(flavor, 4);
            let large = render_input(flavor, 40);
            let limit = source::render_set_len_bounded(flavor, &small, usize::MAX)
                .expect("the small fixture has a finite cursor length");

            let mut small_cache = ExecutedRenders::new();
            let mut small_work = crate::source::RenderWork::default();
            let small_text = small_cache
                .wait_text_counted(true, flavor, &small, false, &mut small_work, limit)
                .expect("the small set fits")
                .expect("the small set renders")
                .to_string();
            assert_eq!(small_work.entries_rendered, 4);
            assert_eq!(small_work.tokens_rendered, 4);
            assert_eq!(small_work.bytes_rendered, small_text.len());

            let mut large_cache = ExecutedRenders::new();
            let mut large_work = crate::source::RenderWork::default();
            let error = large_cache
                .wait_text_counted(true, flavor, &large, false, &mut large_work, limit)
                .expect_err("the large set exceeds the small bound");
            assert!(error.contains("exceeds"));
            assert!(large_work.entries_rendered <= limit);
            assert!(large_work.tokens_rendered <= limit);
            assert!(large_work.bytes_rendered <= limit);
            let renders = large_cache.renders;

            let mut again_work = crate::source::RenderWork::default();
            large_cache
                .wait_text_counted(true, flavor, &large, false, &mut again_work, limit)
                .expect_err("the over-bound error stays latched");
            assert_eq!(again_work.entries_rendered, 0);
            assert_eq!(again_work.tokens_rendered, 0);
            assert_eq!(again_work.bytes_rendered, 0);
            assert_eq!(large_cache.renders, renders, "no second walk");
        }
    }

    /// The saved state has two tokens per distinct pair; the node state has one missing token per
    /// pair. The same saved state also drives the MariaDB render half of the refusal-path test.
    fn dump_input(pairs: usize) -> (String, String) {
        let mut saved = String::new();
        let mut node = String::new();
        for i in 0..pairs {
            for _ in 0..2 {
                if !saved.is_empty() {
                    saved.push(',');
                }
                saved.push_str(&format!("{}-1-1", 1000 + i));
            }
            if !node.is_empty() {
                node.push(',');
            }
            node.push_str(&format!("{}-1-1", 1000 + pairs + i));
        }
        (node, saved)
    }

    fn assert_render_linear(
        flavor: Flavor,
        small: &crate::source::mysql::GtidSet,
        large: &crate::source::mysql::GtidSet,
    ) {
        let mut small_cache = ExecutedRenders::new();
        let mut small_work = crate::source::RenderWork::default();
        let small_text = small_cache
            .set_text_counted(flavor, small, false, &mut small_work)
            .expect("a non-empty proven set renders");
        let mut large_cache = ExecutedRenders::new();
        let mut large_work = crate::source::RenderWork::default();
        let large_text = large_cache
            .set_text_counted(flavor, large, false, &mut large_work)
            .expect("a non-empty proven set renders");

        assert_eq!(small_work.entries_rendered, 4);
        assert_eq!(large_work.entries_rendered, 40);
        assert_eq!(small_work.tokens_rendered, 4);
        assert_eq!(large_work.tokens_rendered, 40);
        assert_eq!(small_work.bytes_rendered, small_text.len());
        assert_eq!(large_work.bytes_rendered, large_text.len());
        assert_eq!(small_work.bytes_cloned, small_text.len());
        assert_eq!(large_work.bytes_cloned, large_text.len());
        assert_eq!(large_work.tokens_rendered, small_work.tokens_rendered * 10);
        // Every rendered token has the same width in these fixtures. The only non-scaling part is
        // the comma between tokens: N tokens have N-1 commas, so 10x is plus the constant 9.
        assert_eq!(
            large_work.bytes_rendered,
            small_work.bytes_rendered * 10 + 9
        );
        assert_eq!(large_work.bytes_cloned, small_work.bytes_cloned * 10 + 9);

        // A cache hit renders nothing but still pays for the returned String clone, which is the
        // other half of the stream refusal handler's cost.
        let mut hit_work = crate::source::RenderWork::default();
        let hit = small_cache
            .set_text_counted(flavor, small, false, &mut hit_work)
            .expect("the cached text is present");
        assert_eq!(hit, small_text);
        assert_eq!(hit_work.tokens_rendered, 0);
        assert_eq!(hit_work.bytes_rendered, 0);
        assert_eq!(hit_work.bytes_cloned, small_text.len());
    }

    fn host_set_with_empty_attempts(
        flavor: Flavor,
        empty_count: usize,
    ) -> crate::source::mysql::GtidSet {
        let mut set = crate::source::mysql::GtidSet::new();
        let real_key = match flavor {
            Flavor::MySql => "ffffffff-ffff-ffff-ffff-ffffffffffff",
            Flavor::MariaDb => "9999-1",
            _ => unreachable!("only the two binlog flavors render a set"),
        };
        set.insert(real_key.to_string(), vec![(1, 1)]);
        for i in 0..empty_count {
            let empty_key = match flavor {
                Flavor::MySql => format!("00000000-0000-0000-0000-{i:012}"),
                Flavor::MariaDb => format!("{}-1", 1000 + i),
                _ => unreachable!("only the two binlog flavors render a set"),
            };
            set.insert(empty_key, Vec::new());
        }
        set
    }

    #[test]
    fn dirty_save_render_visits_ignore_refused_empty_host_entries() {
        for flavor in [Flavor::MySql, Flavor::MariaDb] {
            let small = host_set_with_empty_attempts(flavor, 4);
            let large = host_set_with_empty_attempts(flavor, 40);
            let mut small_cache = ExecutedRenders::new();
            let mut large_cache = ExecutedRenders::new();
            let mut small_work = crate::source::RenderWork::default();
            let mut large_work = crate::source::RenderWork::default();
            let small_text = small_cache
                .set_text_counted(flavor, &small, false, &mut small_work)
                .expect("the real entry renders");
            let large_text = large_cache
                .set_text_counted(flavor, &large, false, &mut large_work)
                .expect("the real entry renders");
            assert_eq!(small_text, large_text);
            assert_eq!(small_work.entries_rendered, 1);
            assert_eq!(large_work.entries_rendered, small_work.entries_rendered);
            assert_eq!(small_work.tokens_rendered, 1);
            assert_eq!(large_work.tokens_rendered, small_work.tokens_rendered);
            assert_eq!(small_work.bytes_rendered, small_text.len());
            assert_eq!(large_work.bytes_rendered, large_text.len());
            println!(
                "{flavor:?}: dirty_save_entries={}/{}, dirty_save_tokens={}/{}",
                small_work.entries_rendered,
                large_work.entries_rendered,
                small_work.tokens_rendered,
                large_work.tokens_rendered
            );
        }
    }

    #[test]
    fn refusal_reuses_session_text_without_render_or_clone() {
        let executed = render_input(Flavor::MariaDb, 4);
        let mut cache = ExecutedRenders::new();
        let mut session_work = crate::source::RenderWork::default();
        let session = cache
            .set_text_counted(Flavor::MariaDb, &executed, false, &mut session_work)
            .expect("the session renders its set");
        let renders = cache.renders;
        let cloned = session_work.bytes_cloned;

        // The refusal handler passes this same text by borrow to `set_refused`; the refusal scan
        // therefore adds no render or clone to the session's counted work.
        let mut dump_work = crate::source::maria::DumpStateWork::default();
        let refused =
            crate::source::maria::dump_state_unnamed_counted("0-1-1", &session, &mut dump_work);
        assert!(refused.is_some());
        assert_eq!(dump_work.saved_pairs, 4);
        assert_eq!(cache.renders, renders);
        assert_eq!(session_work.bytes_cloned, cloned);
        assert_eq!(session_work.tokens_rendered, 4);
        assert_eq!(session_work.bytes_cloned, session.len());
    }

    #[test]
    fn refusal_render_cache_and_dump_work_are_linear_at_two_sizes() {
        let (small_node, small_saved) = dump_input(4);
        let (large_node, large_saved) = dump_input(40);
        let small_maria = source::parse_set(Flavor::MariaDb, &small_saved);
        let large_maria = source::parse_set(Flavor::MariaDb, &large_saved);
        assert_render_linear(Flavor::MariaDb, &small_maria, &large_maria);
        assert_render_linear(
            Flavor::MySql,
            &render_input(Flavor::MySql, 4),
            &render_input(Flavor::MySql, 40),
        );

        let mut small_work = crate::source::maria::DumpStateWork::default();
        let small = crate::source::maria::dump_state_unnamed_counted(
            &small_node,
            &small_saved,
            &mut small_work,
        );
        let mut large_work = crate::source::maria::DumpStateWork::default();
        let large = crate::source::maria::dump_state_unnamed_counted(
            &large_node,
            &large_saved,
            &mut large_work,
        );
        assert!(small.is_some() && large.is_some());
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
            assert_eq!(
                large,
                small * 10,
                "dump work did not scale linearly at 1x/10x"
            );
        }
    }
}

#[cfg(test)]
pub(super) mod lock_task_tests {
    use super::*;
    use crate::engine::*;
    use crate::supervisor::LeaderGate;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// One scripted answer of the lock session's beat.
    #[derive(Debug, Clone, Copy)]
    pub(crate) enum Script {
        /// Answered, and the lock is still ours.
        Held,
        /// Answered, and another session holds the lock now.
        Taken,
        /// No answer within the beat's bound: the session is gone and `rejoin` is due.
        Lost,
        /// The beat panics: a bug in the task, with the lock still ours.
        Panic,
        /// No answer yet: the beat is still waiting on a link that says nothing (the real beat's
        /// bound has not run out). The task stays in it until the run ends.
        Silent,
    }

    /// What a rejoin after a lost session answers.
    #[derive(Debug, Clone)]
    pub(crate) enum Rejoin {
        /// The lock server cannot be reached (a transient error): the beat is retried, the
        /// instance keeps its lock for now.
        Away,
        /// The lock is held elsewhere or the epoch moved: this instance is the replaced one.
        Replaced(&'static str),
        /// The lock and the same epoch came back: still the leader.
        Held,
    }

    /// `Active` with a proof no test outlives: the gates read the clock now, and a test that only
    /// means "the answered leader" must not depend on how fast the runner reaches its assert. The
    /// lock task replaces it with its own proof at its first answered beat.
    pub(crate) fn proven() -> LeaderState {
        LeaderState::active(tokio::time::Instant::now(), Duration::from_secs(3600))
    }

    /// What a published state says, without the deadline an `Active` carries.
    pub(crate) fn verdict(s: &LeaderState) -> &'static str {
        match s {
            LeaderState::Active { .. } => "active",
            LeaderState::Uncertain => "uncertain",
            LeaderState::Fenced(_) => "fenced",
        }
    }

    pub(crate) fn verdicts(states: &[LeaderState]) -> Vec<&'static str> {
        states.iter().map(verdict).collect()
    }

    /// The [`LockBeat`] seam driven by a script: the lock task's whole state machine, with no
    /// server behind it.
    pub(crate) struct Scripted {
        beats: VecDeque<Script>,
        rejoins: VecDeque<Rejoin>,
        /// Closed when the script is through — the way the engine's drop ends the task.
        stop: Option<watch::Sender<bool>>,
        beats_done: Arc<AtomicUsize>,
        rejoins_done: Arc<AtomicUsize>,
        /// What the write gates read, for the record of the release.
        gate: watch::Receiver<LeaderState>,
        /// Filled when the session is dropped: the moment the named lock is released.
        released: Arc<std::sync::Mutex<Option<Released>>>,
        /// What the gates read at each rejoin, after the beat that failed: whether writes are allowed,
        /// and whether the lock reads confirmed (#938).
        at_rejoin: Arc<std::sync::Mutex<Vec<(bool, bool)>>>,
    }

    /// The release of the named lock, seen from the session's side: when it was dropped and what
    /// stood around it. The log has no line for it (a lock goes with its session), so the tests
    /// read it here.
    #[derive(Debug, Clone)]
    pub(crate) struct Released {
        /// The engine had said its loop is over (the script's stop) before the session went.
        after_stop: bool,
        /// What the write gates read as the session went.
        gate: LeaderState,
    }

    impl Drop for Scripted {
        fn drop(&mut self) {
            *self.released.lock().unwrap() = Some(Released {
                after_stop: self.stop.is_none(),
                gate: self.gate.borrow().clone(),
            });
        }
    }

    impl LockBeat for Scripted {
        async fn beat(&mut self) -> Result<Beat> {
            self.beats_done.fetch_add(1, Ordering::Relaxed);
            match self.beats.pop_front() {
                None => {
                    drop(self.stop.take());
                    Ok(Beat::Held)
                }
                Some(Script::Held) => Ok(Beat::Held),
                Some(Script::Taken) => Ok(Beat::Taken(
                    "another session holds the leadership lock `lazyview:7` while we hold epoch 2"
                        .to_string(),
                )),
                Some(Script::Lost) => Err(anyhow!(
                    "the lock session did not answer a beat within 20 ms"
                )),
                Some(Script::Panic) => panic!("a bug in the lock's beat"),
                Some(Script::Silent) => std::future::pending().await,
            }
        }

        async fn rejoin(&mut self) -> Result<()> {
            self.rejoins_done.fetch_add(1, Ordering::Relaxed);
            let seen = {
                let g = self.gate.borrow();
                (g.allows_writes(), g.confirmed())
            };
            self.at_rejoin.lock().unwrap().push(seen);
            match self.rejoins.pop_front() {
                None => Ok(()),
                Some(Rejoin::Away) => Err(anyhow::Error::new(std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    "the lock server is away",
                ))),
                Some(Rejoin::Replaced(why)) => Err(anyhow!(why)),
                Some(Rejoin::Held) => Ok(()),
            }
        }
    }

    /// The [`WriteFence`] seam: counts the times the lock task asked for the writes in flight to be
    /// ended, and says that no server confirmed any of them gone (which is what a fence that has to
    /// park its ids looks like to the caller).
    pub(crate) struct ScriptedFence {
        stops: Arc<AtomicUsize>,
    }

    impl WriteFence for ScriptedFence {
        async fn stop_writes(&self) -> usize {
            self.stops.fetch_add(1, Ordering::Relaxed) + 1
        }
    }

    pub(crate) struct Run {
        state: LeaderState,
        metrics: Arc<Metrics>,
        beats: usize,
        rejoins: usize,
        /// Times the lock task asked for the in-flight writes to be ended.
        fences: usize,
        /// Every state the task published, in order (the final one is `state`).
        published: Vec<LeaderState>,
        /// When the session, and the named lock with it, went.
        released: Released,
        /// [`Scripted::at_rejoin`], one entry per rejoin.
        at_rejoin: Vec<(bool, bool)>,
    }

    /// Runs the lock task over a script and reports what it left behind. The task ends by itself
    /// when it fences, and with the script otherwise (the driver closes the stop channel), so a
    /// run that needs neither would hang and fails on the bound below instead.
    ///
    /// The runtime's clock starts paused (#375), which is what makes a script mean what it says:
    /// every `sleep(heartbeat)` in [`run_lock_beat`] advances the clock by exactly one period and
    /// costs no wall time, so `last_ok.elapsed()` can only ever be a whole number of periods and
    /// one `Script::Lost` can never be measured as two unanswered beats however loaded the runner
    /// is. The 5 s bound below is virtual time on that clock, so a run that never ends fails on
    /// it rather than hanging. `tokio`'s `test-util` (Cargo.toml's `[dev-dependencies]`) is what
    /// the paused clock needs; it reaches no release build.
    pub(crate) fn drive(beats: &[Script], rejoins: &[Rejoin]) -> Run {
        drive_signalled(beats, rejoins, false)
    }

    /// [`drive`], with the process's shutdown signal raised before the task's first beat when
    /// `shutdown` is set (the shape of a stop that arrives while the engine is still writing, #438).
    pub(crate) fn drive_signalled(beats: &[Script], rejoins: &[Rejoin], shutdown: bool) -> Run {
        drive_on(beats, rejoins, shutdown, |d| d)
    }

    /// The same script one layer down, as a [`coord::LockBackend`]: the run then goes through the
    /// engine's own [`LockSessionBeat`] and [`coord::LockSession`], the composition every backend's
    /// session is beaten by — the MySQL named lock, and the control store's PostgreSQL advisory
    /// lock once it is wired in (#444) — with no server behind it.
    pub(crate) struct Backend(Scripted);

    impl coord::LockBackend for Backend {
        type Session = ();

        fn lease_statements(&self) -> Vec<String> {
            Vec::new()
        }

        async fn open(&mut self) -> Result<()> {
            Ok(())
        }

        async fn try_hold(&mut self, _: &mut ()) -> Result<coord::Take> {
            Ok(coord::Take::Held)
        }

        async fn beat(&mut self, _: &mut ()) -> Result<bool> {
            Ok(matches!(self.0.beat().await?, Beat::Held))
        }

        async fn rejoin(&mut self, _: &mut (), _: &coord::Leadership, _: &str) -> Result<()> {
            self.0.rejoin().await
        }
    }

    /// [`drive_signalled`] through a lock session on the scripted [`Backend`].
    pub(crate) fn drive_session(beats: &[Script], shutdown: bool) -> Run {
        drive_on(beats, &[], shutdown, |d| LockSessionBeat {
            session: coord::LockSession::held(
                Backend(d),
                (),
                Duration::from_millis(20),
                coord::Leadership {
                    lock_name: "lazyview:7".to_string(),
                    epoch: 2,
                },
            ),
            instance_id: "i7".to_string(),
            epoch: 2,
            lock_name: "lazyview:7".to_string(),
        })
    }

    pub(crate) fn drive_on<D: LockBeat + 'static>(
        beats: &[Script],
        rejoins: &[Rejoin],
        shutdown: bool,
        wrap: impl FnOnce(Scripted) -> D,
    ) -> Run {
        let (stop_tx, stop_rx) = watch::channel(false);
        let (beats_done, rejoins_done) =
            (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (tx, rx) = watch::channel(proven());
        let released = Arc::new(std::sync::Mutex::new(None));
        let at_rejoin = Arc::new(std::sync::Mutex::new(Vec::new()));
        let d = Scripted {
            beats: beats.iter().copied().collect(),
            rejoins: rejoins.iter().cloned().collect(),
            stop: Some(stop_tx),
            beats_done: beats_done.clone(),
            rejoins_done: rejoins_done.clone(),
            gate: rx.clone(),
            released: released.clone(),
            at_rejoin: at_rejoin.clone(),
        };
        let metrics = Arc::new(Metrics::default());
        let (sd, sd_rx) = watch::channel(false);
        if shutdown {
            sd.send(true).expect("the task's receiver is alive");
        }
        let stops = Arc::new(AtomicUsize::new(0));
        let published = Arc::new(std::sync::Mutex::new(Vec::new()));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let ended = rt
            .block_on(async {
                // The history of what the task published: the last value of a `watch` says nothing
                // about the states the gates stood closed in between.
                let rec = {
                    let published = published.clone();
                    let mut rec = tx.subscribe();
                    tokio::spawn(async move {
                        while rec.changed().await.is_ok() {
                            published
                                .lock()
                                .unwrap()
                                .push(rec.borrow_and_update().clone());
                        }
                    })
                };
                let r = tokio::time::timeout(
                    Duration::from_secs(5),
                    run_lock_beat(
                        wrap(d),
                        Duration::from_millis(5),
                        metrics.clone(),
                        tx,
                        Arc::new(ScriptedFence {
                            stops: stops.clone(),
                        }),
                        sd_rx,
                        stop_rx,
                    ),
                )
                .await;
                // The recorder ends with the sender; give it its last look before the runtime
                // goes, so a state published on the way out is not missed.
                let _ = tokio::time::timeout(Duration::from_millis(100), rec).await;
                r
            })
            .is_ok();
        assert!(
            ended,
            "the lock task must end: fenced, or with the script and its stop"
        );
        let state = (*rx.borrow()).clone();
        let states = std::mem::take(&mut *published.lock().unwrap());
        let at_rejoin = std::mem::take(&mut *at_rejoin.lock().unwrap());
        let released = released.lock().unwrap().take();
        Run {
            state,
            metrics,
            beats: beats_done.load(Ordering::Relaxed),
            rejoins: rejoins_done.load(Ordering::Relaxed),
            fences: stops.load(Ordering::Relaxed),
            published: states,
            released: released.expect("the task's end drops the session"),
            at_rejoin,
        }
    }

    /// The guard every run above rests on: the beat loop reads a clock the script moves, not the
    /// runner's. Five hundred periods of beat time pass in no wall time at all — the margin below
    /// is one second of the runner's time for 2.5 s of beat time, which no busy CI runner can eat.
    /// Drop `start_paused` from [`drive`] and this is the test that says so before a scripted
    /// `Script::Lost` starts meaning "however long the scheduler got round in" (#375).
    #[test]
    pub(crate) fn the_beat_clock_is_the_scripts_not_the_runners() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let wall = std::time::Instant::now();
        let (beat_time, wall_time) = rt.block_on(async {
            let before = tokio::time::Instant::now();
            tokio::time::sleep(500 * Duration::from_millis(5)).await;
            (before.elapsed(), wall.elapsed())
        });
        assert!(
            beat_time >= Duration::from_secs(2),
            "the beat clock must move with the beats: {beat_time:?} of beat time, {wall_time:?} \
             of wall time"
        );
        assert!(
            wall_time < Duration::from_secs(1),
            "{wall_time:?} of wall time for {beat_time:?} of beat time: the clock is the runner's, \
             not the script's, and how far one beat is worth depends on how loaded the machine is"
        );
    }

    /// A healthy instance: every beat answered, the state stays `Active`, the beat clock moves,
    /// and nothing is counted as a failure.
    #[test]
    pub(crate) fn a_beat_answers_and_we_stay_the_leader() {
        let r = drive(&[Script::Held, Script::Held, Script::Held], &[]);
        assert_eq!(verdict(&r.state), "active");
        assert_eq!(
            r.beats, 4,
            "the script's three beats, plus the one that finds it through and ends the task"
        );
        assert_eq!(r.rejoins, 0, "no rejoin without a lost session");
        assert_eq!(Metrics::get(&r.metrics.leader_beat_failures), 0);
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 0);
        assert!(
            Metrics::get(&r.metrics.gauges.leader_last_beat_ok) > 0,
            "the beat marks the lock's own clock"
        );
    }

    /// #438: the shutdown signal does not end the lock task. The engine still writes after it — the
    /// start's forced save, the final flush, the cursor save at shutdown — and a session dropped at
    /// the signal released the lock to an instance that bumped the epoch under a leader with writes
    /// to go: CI's `selftest_engines_answer_on_the_ports_they_report` (percona84, seed 122290864469)
    /// stopped engine #0 while it was still starting, engine #2 took the lock with its first
    /// `GET_LOCK` (no "standing by"), and engine #0's save read the epoch it no longer owned. In a
    /// rolling restart the same release lets a standby write the targets beside a leader whose
    /// final flush is still running. The task beats on through the signal and ends only with
    /// `stop`, the engine's word that its last write is done. The same holds through a lock
    /// session on any backend (#444), the way the engine beats one.
    #[test]
    pub(crate) fn the_shutdown_signal_keeps_the_lock_until_the_engine_has_written_its_last() {
        let script = [Script::Held, Script::Held, Script::Held];
        for (via, r) in [
            ("the beat seam", drive_signalled(&script, &[], true)),
            ("a lock session", drive_session(&script, true)),
        ] {
            assert!(
                r.released.after_stop,
                "{via}: the session, and the named lock with it, went before the engine's stop: \
                 {:?}",
                r.released
            );
            assert_eq!(
                r.beats, 4,
                "{via}: the lock session must be beaten through the shutdown signal until the \
                 engine's stop (three scripted beats and the one that ends the script); a task \
                 that returned at the signal dropped the session, and the named lock with it"
            );
            assert!(
                matches!(r.state, LeaderState::Active { .. }),
                "{via}: nothing was taken from us: {:?}",
                r.state
            );
            assert_eq!(r.fences, 0, "{via}: and nothing was fenced");
        }
    }

    /// The beat task's one way out that leaves the engine running: a panic in the task. It keeps
    /// the order a takeover keeps — the gates close, the writes in flight are ended, and only then
    /// does the session go — so the lock is never free while this instance can still write. The
    /// state is `Fenced`, so the engine stops at its next check with the panic named. The same
    /// holds for a panic inside a lock session's backend (#444), the way the engine beats one.
    #[test]
    pub(crate) fn a_panic_in_the_lock_task_closes_the_gates_and_ends_the_writes_before_the_lock_goes(
    ) {
        let script = [Script::Held, Script::Panic];
        for (via, r) in [
            ("the beat seam", drive(&script, &[])),
            ("a lock session", drive_session(&script, false)),
        ] {
            let why = match &r.state {
                LeaderState::Fenced(why) => why.clone(),
                other => {
                    panic!("{via}: a panicked lock task must leave the gates closed for good: {other:?}")
                }
            };
            assert!(
                why.contains("panicked") && why.contains("a bug in the lock's beat"),
                "{via}: the engine's fatal error names the panic: {why}"
            );
            assert_eq!(
                r.fences, 1,
                "{via}: the writes in flight are ended before the lock goes"
            );
            assert!(
                matches!(r.released.gate, LeaderState::Fenced(_)),
                "{via}: the session went while the gates still read {:?}: a free lock under an \
                 engine that still writes",
                r.released.gate
            );
            assert_eq!(r.beats, 2, "{via}");
        }
    }

    /// The beat answers and the lock is someone else's: fenced at once, counted, and the reason
    /// names the lock and our epoch for the log and the engine's fatal error.
    #[test]
    pub(crate) fn a_beat_that_says_the_lock_is_taken_elsewhere_fences_us() {
        let r = drive(&[Script::Held, Script::Taken], &[]);
        let why = match &r.state {
            LeaderState::Fenced(why) => why.clone(),
            other => panic!("expected Fenced, got {other:?}"),
        };
        assert!(
            why.contains("lazyview:7") && why.contains("epoch 2"),
            "{why}"
        );
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 1);
        assert_eq!(r.beats, 2, "the task stops beating once it has fenced us");
        assert_eq!(
            r.rejoins, 0,
            "an answered beat that says `taken` needs no rejoin"
        );
    }

    /// The gate every write of this instance asks — the flush, the state row, the position save, the
    /// swap, the shadow DDL and every chunk of a build's fill (`mv::fill`'s `hold`) — is this one
    /// predicate. Its truth table belongs here rather than in a chaos run that may never have a build
    /// due: only an answered, held lease writes. `Uncertain` closes the same gates as `Fenced` (the
    /// lease may be running out under us and another instance may take the lock at any moment), and
    /// the way back is the beat that answers. #265's fill gate is this predicate asked per chunk, so
    /// what it refuses and what it allows is decided here.
    #[test]
    pub(crate) fn the_leadership_gate_closes_on_anything_but_an_answered_lease() {
        let (tx, rx) = watch::channel(proven());
        assert!(!leader_holds(&rx), "the answered leader writes");
        tx.send_replace(LeaderState::Uncertain);
        assert!(
            leader_holds(&rx),
            "a lease nobody answered for two beats starts no new write"
        );
        tx.send_replace(LeaderState::Fenced("epoch 3 > 2".into()));
        assert!(leader_holds(&rx), "the replaced instance writes nothing");
        tx.send_replace(proven());
        assert!(
            !leader_holds(&rx),
            "and the beat that answers opens the gate again"
        );
        tx.send_replace(LeaderState::Active {
            until: tokio::time::Instant::now(),
            confirmed: true,
        });
        assert!(
            leader_holds(&rx),
            "an answer two periods old proves nothing, whatever the lock task last said (#472)"
        );
    }

    /// #472: a frozen process — `SIGSTOP`, a paused VM, a host whose plug was pulled — wakes with
    /// every task runnable at once, and the scheduler picks which of them runs first. The flush can
    /// ask its gate before the lock task has said a word about the time that passed, so the gate
    /// cannot wait for the task to say it: two periods without an answered beat close it on the
    /// clock alone (ruling 1). On the paused clock: the first beat answers, the clock jumps far past
    /// the lease in one step (the freeze), and the beat after the wake has not been answered yet.
    /// While the task's last word is still `Active`, both gates — the engine's and the refresh
    /// supervisor's — must already refuse.
    #[test]
    pub(crate) fn a_woken_instance_writes_nothing_before_its_lock_task_has_spoken() {
        let heartbeat = Duration::from_millis(5);
        let (tx, rx) = watch::channel(proven());
        let (stop_tx, stop_rx) = watch::channel(false);
        let (_signal, signal_rx) = watch::channel(false);
        let beats = Arc::new(AtomicUsize::new(0));
        let d = Scripted {
            beats: [Script::Held, Script::Silent].into_iter().collect(),
            rejoins: VecDeque::new(),
            stop: Some(stop_tx),
            beats_done: beats.clone(),
            rejoins_done: Arc::new(AtomicUsize::new(0)),
            gate: rx.clone(),
            released: Arc::new(std::sync::Mutex::new(None)),
            at_rejoin: Arc::new(std::sync::Mutex::new(Vec::new())),
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async {
            let _task = tokio::spawn(run_lock_beat(
                d,
                heartbeat,
                Arc::new(Metrics::default()),
                tx,
                Arc::new(ScriptedFence {
                    stops: Arc::new(AtomicUsize::new(0)),
                }),
                signal_rx,
                stop_rx,
            ));
            tokio::task::yield_now().await;
            assert_eq!(beats.load(Ordering::Relaxed), 1, "the first beat ran");
            assert!(!leader_holds(&rx), "the answered leader writes");
            // The freeze: M2's lease is four beats; the clock moves over forty in one step.
            tokio::time::advance(40 * heartbeat).await;
            assert!(
                matches!(*rx.borrow(), LeaderState::Active { .. }),
                "the premise: the lock task has not spoken since the wake, its last word stands: \
                 {:?}",
                *rx.borrow()
            );
            assert!(
                leader_holds(&rx),
                "a woken instance passed its write gate on a beat answered {:?} ago — far past the \
                 lease another instance has taken the lock on — because its lock task had not run \
                 yet: the flush, the state rows and the position save all start from here",
                40 * heartbeat
            );
            let gate = LeaderWriteGate { state: rx.clone() };
            let e = gate
                .check("items")
                .expect_err("the supervisor's write ops ask the same proof");
            assert!(e.to_string().contains("leadership lock"), "{e}");
        });
    }

    /// Our own gate refusing is not a peer that does not answer, and the difference is policy, not
    /// wording: a hold leaves `Lag::failures` alone (which reports a target down at
    /// `LAG_MAX_FAILURES`), so a fenced instance cannot report every healthy target it maintains down.
    /// The match is by **type** — every refusal is a typed [`LeaderHold`] the one function that says
    /// them makes ([`crate::mv::fill_hold`] and the build task's `build::build_hold`, and the gate's
    /// own `LeaderWriteGate::check`) — so the refusal still classifies when `.context()` is stacked
    /// on its path, which a text matcher on the outermost `Display` missed (the S3b class of bug). It
    /// is asserted against these words HERE too: a rewording that drops them fails a unit test, not the
    /// next run whose lagging target gets blamed for its own engine's fence.
    #[test]
    pub(crate) fn our_own_refusal_is_not_reported_as_a_peer_that_does_not_answer() {
        for msg in [
            crate::mv::fill_hold("w_x", "is left to the instance that holds the lock"),
            crate::mv::fill_hold("w_x", "stopped after 4096 row(s)"),
            crate::engine::build::build_hold("w_x"),
            // The refresh supervisor's writes ask the same gate, and wrap its answer.
            LeaderWriteGate {
                state: watch::channel(LeaderState::Uncertain).1,
            }
            .check("t1")
            .expect_err("nothing is written on an unproven lock")
            .context("writing to target t1"),
            // Wrapped in the two `.context()` layers a real build stacks on a held fill or a refused
            // prepare: `to_string()` sees only the outermost context, which is exactly how main's text
            // matcher lost the refusal and counted a healthy target's own gate as its failure.
            crate::mv::fill_hold("w_x", "stopped after 4096 row(s)")
                .context("filling the shadow table on target t1")
                .context("the build of `w_x`"),
            crate::engine::build::build_hold("w_x")
                .context("preparing the build on target t1")
                .context("building the view"),
        ] {
            assert!(
                is_leader_hold(&msg),
                "a gate refusal must read as a hold: {msg:#}"
            );
        }
        // The type carries the classification, but the line still says today's words, so a log or a
        // state row reads the same to the operator as before.
        for said in [
            crate::mv::fill_hold("w_x", "stopped after 4096 row(s)"),
            crate::engine::build::build_hold("w_x"),
        ] {
            assert!(
                said.to_string().contains(LEADER_HOLD_WORDS),
                "the refusal still says the shared words: {said}"
            );
        }
        for msg in [
            anyhow::anyhow!("connect to t1 timed out after 2000 ms"),
            anyhow::anyhow!("the lock session is gone; rejoin before beating it"),
            // A lookalike that only COPIES our words: the classifier is a downcast now, so matching
            // these words by text is gone — a peer that merely happens to say them is not held, and a
            // real target failure can no longer hide behind them.
            anyhow::anyhow!(
                "{LEADER_HOLD_WORDS}; the build of `w_x` is left to the instance that holds the lock"
            ),
        ] {
            assert!(!is_leader_hold(&msg), "{msg} is not our gate saying no");
        }
    }

    /// A session that dies and comes back with the same epoch (a GC pause, a proxy blip): the
    /// instance keeps leading, with the failure counted and no fence — the case condition 2 is
    /// about, and the reason the beats are not run from the binlog loop.
    #[test]
    pub(crate) fn a_lost_session_rejoined_on_the_same_epoch_keeps_us_active() {
        let r = drive(&[Script::Held, Script::Lost, Script::Held], &[Rejoin::Held]);
        assert_eq!(verdict(&r.state), "active");
        assert_eq!(Metrics::get(&r.metrics.leader_beat_failures), 1);
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 0);
        assert_eq!(r.rejoins, 1);
        assert_eq!(
            r.beats, 4,
            "the third beat answers: the same epoch, still the leader"
        );
    }

    /// A rejoin that finds another instance holding the lock (or the epoch moved while we were
    /// away): this one is the replaced one, and it is fenced on the spot.
    #[test]
    pub(crate) fn a_rejoin_that_finds_the_lock_gone_elsewhere_fences_us() {
        let r = drive(
            &[Script::Held, Script::Lost],
            &[Rejoin::Replaced(
                "another lazyview instance took over while disconnected (epoch Some(3), ours 2); stopping",
            )],
        );
        let why = match &r.state {
            LeaderState::Fenced(why) => why.clone(),
            other => panic!("expected Fenced, got {other:?}"),
        };
        assert!(why.contains("epoch Some(3), ours 2"), "{why}");
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 1);
        assert_eq!(r.rejoins, 1);
    }

    /// A lock server that is simply away defers the rejoin, it does not fence anyone: our session
    /// and its lease are the server's business, and a healthy instance with builds running must
    /// never be ended by a network fault.
    #[test]
    pub(crate) fn a_lock_server_that_is_away_only_defers_the_rejoin() {
        let r = drive(
            &[Script::Held, Script::Lost, Script::Lost, Script::Held],
            &[Rejoin::Away, Rejoin::Away, Rejoin::Held],
        );
        assert_eq!(
            verdict(&r.state),
            "active",
            "an unreachable lock server is not a takeover"
        );
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 0);
        assert_eq!(
            Metrics::get(&r.metrics.leader_beat_failures),
            2,
            "one count per beat that went unanswered, a deferred rejoin is not a second one"
        );
        assert_eq!(r.rejoins, 2);
    }

    /// Ruling 1: two periods without an answered beat close the write gates — `Uncertain`, which is
    /// not a verdict — and the target writes this instance has already started are ended at once
    /// rather than left to run out `LAZYVIEW_TARGET_TIMEOUT_MS`: the lease must not expire with one
    /// of ours still running. The beat that answers opens the gates again, and an instance that
    /// never lost the lock is never fenced.
    #[test]
    pub(crate) fn two_periods_without_an_answer_close_the_gates_and_fence_the_writes() {
        let r = drive(
            &[Script::Held, Script::Lost, Script::Lost, Script::Held],
            &[Rejoin::Away, Rejoin::Away],
        );
        assert_eq!(
            verdicts(&r.published),
            ["uncertain", "active"],
            "closed by two unanswered beats, opened by the beat that answered"
        );
        assert_eq!(verdict(&r.state), "active", "the lock was ours throughout");
        assert_eq!(
            Metrics::get(&r.metrics.leader_uncertain),
            1,
            "one entry per episode of uncertainty, not one per beat"
        );
        assert_eq!(
            r.fences, 1,
            "the writes in flight were ended as the gates closed, not when the beat came back"
        );
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 0);
        assert_eq!(r.rejoins, 2, "one per beat that could not be answered");
    }

    /// #938: from a beat that went unanswered until a beat or a rejoin answers, the lock is not
    /// confirmed. The gates still read the proof's clock (ruling 1), so writes go on, and the change
    /// is published silently. A whole-view catch-up waits for the confirmation
    /// ([`leader_unconfirmed`]): after a deferred rejoin the gates close before the next attempt can
    /// confirm the lock, so a catch-up paid in between would be paid again.
    #[test]
    pub(crate) fn an_unanswered_beat_leaves_the_lock_unconfirmed_until_one_answers() {
        let confirmed = |s: &LeaderState| {
            matches!(
                s,
                LeaderState::Active {
                    confirmed: true,
                    ..
                }
            )
        };
        // A blip: the rejoin answers at once.
        let r = drive(&[Script::Held, Script::Lost, Script::Held], &[Rejoin::Held]);
        assert_eq!(
            r.at_rejoin,
            [(true, false)],
            "at the rejoin: writes allowed, the lock not confirmed"
        );
        assert_eq!(r.published, Vec::new(), "no gate's verdict changed");
        assert!(
            confirmed(&r.state),
            "the rejoin confirmed it: {:?}",
            r.state
        );
        // A lock server that is away: unconfirmed with the gates open, then closed, then confirmed
        // by the beat that answers.
        let r = drive(
            &[Script::Held, Script::Lost, Script::Lost, Script::Held],
            &[Rejoin::Away, Rejoin::Away],
        );
        assert_eq!(
            r.at_rejoin,
            [(true, false), (false, false)],
            "the first rejoin within the proof, the second after it"
        );
        assert_eq!(verdicts(&r.published), ["uncertain", "active"]);
        assert!(
            confirmed(&r.state),
            "the answered beat confirmed it: {:?}",
            r.state
        );
    }

    /// A single unanswered beat is not two: one blip and a rejoin on the same epoch never closes a
    /// gate — the false alarm that would stall a healthy instance's refreshes (condition 2's worry,
    /// now for the gates too).
    #[test]
    pub(crate) fn one_unanswered_beat_closes_nothing() {
        let r = drive(&[Script::Held, Script::Lost, Script::Held], &[Rejoin::Held]);
        assert_eq!(r.published, Vec::new(), "never left `Active`");
        assert_eq!(verdict(&r.state), "active");
        assert_eq!(Metrics::get(&r.metrics.leader_uncertain), 0);
        assert_eq!(r.fences, 0, "nothing was in flight to end");
    }

    /// Ruling 1, the way back: the gates reopen on a rejoin that confirms the same epoch — the same
    /// proof `Active` has always required, given after the gates were closed.
    #[test]
    pub(crate) fn a_rejoin_that_confirms_the_epoch_reopens_the_gates() {
        let r = drive(
            &[Script::Held, Script::Lost, Script::Lost, Script::Lost],
            &[Rejoin::Away, Rejoin::Away, Rejoin::Held],
        );
        assert_eq!(
            verdicts(&r.published),
            ["uncertain", "active"],
            "the confirmed rejoin, not the next beat, is what reopened them"
        );
        assert_eq!(Metrics::get(&r.metrics.leader_fenced), 0);
        assert_eq!(Metrics::get(&r.metrics.leader_beat_failures), 3);
    }

    /// A replaced instance leaves no write of ours behind to commit after the replacement's: the
    /// in-flight writes are fenced before the fatal state is published, on both ways out — the beat
    /// that answers "someone else holds it", and the rejoin that finds the epoch moved.
    #[test]
    pub(crate) fn a_fenced_instance_ends_the_writes_it_started_before_it_exits() {
        let r = drive(&[Script::Held, Script::Taken], &[]);
        assert!(matches!(r.state, LeaderState::Fenced(_)), "{:?}", r.state);
        assert_eq!(
            r.fences, 1,
            "quarantined through the zombie fence before the exit was published"
        );
        assert_eq!(r.published.len(), 1, "one publish: the fenced state itself");

        let r = drive(
            &[Script::Held, Script::Lost],
            &[Rejoin::Replaced(
                "another lazyview instance took over while disconnected (epoch Some(3), ours 2); stopping",
            )],
        );
        assert!(matches!(r.state, LeaderState::Fenced(_)), "{:?}", r.state);
        assert_eq!(r.fences, 1, "the same, on the rejoin's verdict");
    }

    /// The gate the refresh supervisor asks before issuing a write op: `Active` lets it through, and
    /// both states that are not `Active` refuse it — `Uncertain` with the reason an operator needs
    /// (the beat, not a takeover), `Fenced` with the epochs — and so does an `Active` whose proof
    /// has run out, with `Uncertain`'s reason, before the lock task has said so (#472).
    #[test]
    pub(crate) fn the_write_gate_refuses_every_state_but_active() {
        let (tx, rx) = watch::channel(proven());
        let gate = LeaderWriteGate { state: rx };
        gate.check("items").expect("the active instance writes");
        for (closed, how) in [
            (LeaderState::Uncertain, "uncertain"),
            (
                LeaderState::Active {
                    until: tokio::time::Instant::now(),
                    confirmed: true,
                },
                "a proof run out",
            ),
        ] {
            tx.send_replace(closed);
            let e = gate.check("items").unwrap_err().to_string();
            assert!(
                e.contains("items")
                    && e.contains("leadership lock")
                    && e.contains("confirmed again"),
                "{how}: {e}"
            );
        }
        tx.send_replace(LeaderState::Fenced("epoch 3, ours 2".to_string()));
        let e = gate.check("items").unwrap_err().to_string();
        assert!(e.contains("epoch 3, ours 2"), "{e}");
    }

    /// #580: the gate every write statement asks (`mv::Gate` over this engine's gate) closes on the
    /// lease's own deadline, read from the clock. A process woken from a freeze still holds a watch
    /// that says `Active`, because the beat task that would publish `Uncertain` has not run yet, and
    /// its statements must be refused all the same. Nothing is sent on the watch here: only the
    /// clock moves, by exactly the proof window.
    #[tokio::test(start_paused = true)]
    async fn a_statement_gate_closes_on_the_clock_before_the_beat_task_runs() {
        let beat = Duration::from_secs(1);
        let (_tx, rx) = watch::channel(LeaderState::active(tokio::time::Instant::now(), beat));
        let gate = LeaderWriteGate { state: rx };
        let check = || gate.check("items");
        let statement = crate::mv::Gate::new(&check);
        statement
            .check()
            .expect("inside the proof window the statement goes out");
        tokio::time::advance(proof_window(beat)).await;
        let e = statement.check().expect_err(
            "past the proof window, with the watch untouched, the statement is refused",
        );
        assert!(is_leader_hold(&e), "our own gate's refusal, by type: {e:#}");
    }
}

/// Pins the PostgreSQL guard of [`Engine::fence`] as a real refusal, compiled into every profile —
/// the behavior the `debug_assert_ne!` it replaced could not hold in a release build (owner: never
/// degrade silently, the misrouting must not be answered by the MySQL-family timing fallback).
#[cfg(test)]
mod fence_guard_tests {
    use super::*;

    /// A PostgreSQL source reaching the MySQL family's fence is refused with an error that names
    /// the cause: the xid fence is this family's only answer, and a visibility delay is not one.
    /// This asserts the `Err` in a normal (debug) lib test and holds in release too — the guard is
    /// a plain `if ... return Err`, not a `debug_assert`; it fails on the `debug_assert_ne!`-only
    /// version, which returned `bool` and, in a release build, let the fallback answer instead.
    #[test]
    fn a_postgres_source_is_refused_at_the_mysql_fence_by_name() {
        let e = refuse_postgres_at_fence(crate::dialect::Family::Postgres).expect_err(
            "a PostgreSQL source reaching the MySQL-family fence is a refusal, not a wait",
        );
        let msg = e.to_string();
        assert!(
            msg.contains("MySQL-family fence"),
            "the refusal must say which fence was reached: {msg}"
        );
        assert!(
            msg.contains("src/pgsrc/fence.rs"),
            "the refusal must name the PostgreSQL source's own fence: {msg}"
        );
        assert!(
            msg.contains("visibility delay is not one"),
            "the refusal must reject a configured visibility delay as a fence: {msg}"
        );
    }

    /// The PostgreSQL arm answers what the stream flush's one fence question said (E3b), and outside
    /// a stream flush only E3a's answer: read while nothing was delivered, refuse after.
    #[test]
    fn a_postgres_fence_answers_the_flush_s_own_step() {
        use crate::pgsrc::fence::FlushStep;
        for delivered in [false, true] {
            assert_eq!(
                pg_fence_answer(Some(FlushStep::Read), delivered),
                PgFenceAnswer::Read
            );
            assert_eq!(
                pg_fence_answer(Some(FlushStep::Hold), delivered),
                PgFenceAnswer::Hold
            );
            assert_eq!(
                pg_fence_answer(Some(FlushStep::Reopen), delivered),
                PgFenceAnswer::Reopen
            );
        }
        assert_eq!(pg_fence_answer(None, false), PgFenceAnswer::Read);
        assert_eq!(pg_fence_answer(None, true), PgFenceAnswer::Refuse);
    }

    /// The MySQL family is the fence's own family: the guard answers `Ok` and `fence` proceeds to
    /// the flavor's mechanisms (the GTID wait, the snapshot wait, the commit-order row) as before.
    #[test]
    fn the_mysql_family_is_the_mysql_fence_own_family() {
        assert!(refuse_postgres_at_fence(crate::dialect::Family::Mysql).is_ok());
    }
}
