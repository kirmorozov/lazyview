//! Dead-stream detection by what the replication socket receives (issue #669).
//!
//! The stream loop calls its connection dead (half-open) once the host's silence bound has passed
//! with nothing received. "Nothing received" used to mean "no complete item": the reader's `next()`
//! had not answered. But a server sends no heartbeat while it is sending an event, so one event whose
//! transfer outlasts the bound — a row with a large BLOB, a whole transaction compressed into one
//! `Transaction_payload`, over a slow cross-region link — made the engine reconnect in the middle of
//! it, re-read it from the boundary, and reconnect again: no progress, forever.
//!
//! What tells a dead connection from a slow event is whether bytes arrive. The driver
//! (`mysql_async`) owns the socket and has no byte count to ask, so this counts what the socket does
//! whenever bytes arrive: it becomes readable, and the runtime wakes the waker the read registered.
//! [`Liveness::read`] polls the reader under a waker of its own that counts those wakes and passes
//! each on to the task; the silence arm compares the count at its deadline with the count at the
//! last item ([`Liveness::receiving`]). A half-open connection receives nothing, so its socket never
//! wakes and the arm reconnects at the same instant it always did (the bound after the last item);
//! a slow large event keeps waking it, so the arm re-arms for another bound and the event completes.
//! A connection that dies in the middle of an event is declared dead within two bounds of its last
//! byte (the deadline that saw the last bytes re-arms once).
//!
//! The runtime wakes a task itself, without any bytes, when the task has spent its cooperative
//! budget: the next resource it polls answers `Pending` and wakes the waker it was given at once.
//! A poll made with the budget already spent therefore goes to the task's own waker, uncounted, so
//! that wake can never read as bytes on a dead socket.
//!
//! Cost (hot-path rule): per poll of the reader, one thread-local budget read and one `will_wake`
//! compare (two words); per item, one relaxed load beside the `Instant::now()` the silence arm
//! always took; per socket wake, one relaxed add and the forwarded wake. One allocation per stream
//! task, for the counting waker, and another only if the task's waker ever changes. Nothing per
//! byte, and nothing on the heartbeat request.
//!
//! # How a host uses it
//!
//! One [`Liveness`] per stream loop, held across its reconnect rounds, driven the way lazyview's
//! own engine loop drives it:
//!
//! * In the select's read branch, await the reader through [`Liveness::read`] —
//!   `live.read(reader.next()).await`; the counting waker rides that future.
//! * Call [`Liveness::proved`] on every item, at each round's start, and when a hold of the reader
//!   ends: each proves the stream alive *now*, re-basing both the deadline and the wake count.
//! * The silence arm sleeps until [`Liveness::deadline`]`(bound)`; when it fires it treats the
//!   connection as dead only if [`Liveness::receiving`] answers `false`. `true` means bytes are
//!   still arriving — one slow large event, not a half-open socket — so the arm re-arms for
//!   another bound instead of reconnecting.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

/// The counting waker: one wake of the reader's socket, counted and handed to the task.
struct Tap {
    wakes: Arc<AtomicU64>,
    task: Waker,
}

impl Wake for Tap {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
        self.task.wake_by_ref();
    }
}

/// The stream loop's dead-stream state: the socket's wake count, and when the stream last proved
/// alive with the count at that instant. One per stream loop, across its reconnect rounds.
pub struct Liveness {
    /// Wakes of the reader's socket so far: added to by [`Tap`] on whatever thread wakes it, read
    /// by the stream loop.
    wakes: Arc<AtomicU64>,
    /// The counting waker and the task waker it forwards to, rebuilt only when the task's changes.
    tap: Option<(Arc<Tap>, Waker)>,
    /// When the stream last proved alive: an item, a round's start, the end of a hold, or a
    /// deadline that found the socket still receiving.
    since: Instant,
    /// [`Self::wakes`] at `since`.
    seen: u64,
}

impl Liveness {
    /// A fresh detector for one stream loop: nothing received yet, so the first deadline is one
    /// bound after construction (or after the first [`Liveness::proved`], which the host calls at
    /// each round's start).
    pub fn new() -> Self {
        Self {
            wakes: Arc::new(AtomicU64::new(0)),
            tap: None,
            since: Instant::now(),
            seen: 0,
        }
    }

    /// Awaits `fut` (the reader's `next()`), counting the wakes of what it waits on. Cancel-safe
    /// when `fut` is: dropping this drops `fut` and nothing else.
    pub async fn read<F: Future>(&mut self, fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        std::future::poll_fn(|cx| self.poll(fut.as_mut(), cx)).await
    }

    fn poll<F: Future>(&mut self, fut: Pin<&mut F>, cx: &mut Context<'_>) -> Poll<F::Output> {
        if !tokio::task::coop::has_budget_remaining() {
            // The runtime's own yield, not the socket: whatever `fut` polls answers `Pending` and
            // wakes this waker at once. Uncounted (see the module note).
            return fut.poll(cx);
        }
        let task = cx.waker();
        if !matches!(&self.tap, Some((tap, _)) if tap.task.will_wake(task)) {
            let tap = Arc::new(Tap {
                wakes: Arc::clone(&self.wakes),
                task: task.clone(),
            });
            self.tap = Some((Arc::clone(&tap), Waker::from(tap)));
        }
        let counting = &self.tap.as_ref().expect("set just above").1;
        fut.poll(&mut Context::from_waker(counting))
    }

    /// The stream proved alive now: an item arrived, a round starts, or a hold of the reader ended.
    pub fn proved(&mut self) {
        self.since = Instant::now();
        self.seen = self.wakes.load(Ordering::Relaxed);
    }

    /// When the silence arm fires unless something proves the stream alive first.
    pub fn deadline(&self, silence: Duration) -> Instant {
        self.since + silence
    }

    /// Asked at the deadline: did the socket receive anything since the stream last proved alive?
    /// If it did, an event is still arriving: that proves the stream alive now, and the next
    /// deadline is one bound from here. If not, the connection is dead.
    pub fn receiving(&mut self) -> bool {
        let wakes = self.wakes.load(Ordering::Relaxed);
        if wakes == self.seen {
            return false;
        }
        self.since = Instant::now();
        self.seen = wakes;
        true
    }
}

/// The [`new`](Liveness::new) constructor is the crate's own spelling and the engine's call site;
/// `Default` exists so a host that holds the detector behind `Default`-shaped state can build it
/// the same way (and so clippy's `new_without_default` is satisfied on the public `new`).
impl Default for Liveness {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A task waker that counts how often it was woken.
    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn task() -> (Arc<Count>, Waker) {
        let c = Arc::new(Count(AtomicUsize::new(0)));
        (Arc::clone(&c), Waker::from(c))
    }

    /// Bytes arriving while the read waits are counted, one per wake of the resource, and every
    /// wake reaches the task; the read completes with what arrived.
    #[tokio::test]
    async fn bytes_that_arrive_mid_read_are_counted_and_wake_the_task() {
        let mut live = Liveness::new();
        let wakes = Arc::clone(&live.wakes);
        let (mut tx, mut rx) = tokio::io::duplex(64);
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let mut buf = [0u8; 3];
        {
            let mut fut = std::pin::pin!(live.read(rx.read_exact(&mut buf)));
            assert!(fut.as_mut().poll(&mut cx).is_pending());
            assert_eq!(wakes.load(Ordering::Relaxed), 0, "nothing arrived yet");
            tx.write_all(b"a").await.unwrap();
            assert_eq!(wakes.load(Ordering::Relaxed), 1, "one arrival, one wake");
            assert_eq!(
                woken.0.load(Ordering::SeqCst),
                1,
                "the wake reached the task"
            );
            assert!(fut.as_mut().poll(&mut cx).is_pending(), "1 of 3 bytes");
            tx.write_all(b"bc").await.unwrap();
            assert_eq!(wakes.load(Ordering::Relaxed), 2);
            assert_eq!(woken.0.load(Ordering::SeqCst), 2);
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(r) => assert_eq!(r.unwrap(), 3),
                Poll::Pending => panic!("all three bytes arrived"),
            }
        }
        assert_eq!(&buf, b"abc");
    }

    /// The half-open case: a read that receives nothing counts nothing, however often it is polled
    /// (each poll is a wake of the stream loop for something else: a flush, a timer, a build).
    #[tokio::test]
    async fn a_read_that_receives_nothing_counts_nothing_however_often_polled() {
        let mut live = Liveness::new();
        let wakes = Arc::clone(&live.wakes);
        let (_tx, mut rx) = tokio::io::duplex(64);
        let (woken, waker) = task();
        let mut cx = Context::from_waker(&waker);
        let mut buf = [0u8; 1];
        let mut fut = std::pin::pin!(live.read(rx.read(&mut buf)));
        for _ in 0..1_000 {
            assert!(fut.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(wakes.load(Ordering::Relaxed), 0);
        assert_eq!(woken.0.load(Ordering::SeqCst), 0);
    }

    /// A poll made after the task spent its cooperative budget: the resource answers `Pending` and
    /// the runtime wakes the task at once. That wake goes to the task, and it is not counted — a
    /// dead socket polled by a busy round must not read as one that is receiving.
    #[tokio::test]
    async fn the_runtimes_own_yield_is_not_counted_as_bytes() {
        let mut live = Liveness::new();
        let wakes = Arc::clone(&live.wakes);
        let (_tx, mut rx) = tokio::io::duplex(64);
        let mut buf = [0u8; 1];
        let mut fut = std::pin::pin!(live.read(rx.read(&mut buf)));
        let spent = std::future::poll_fn(|cx| {
            // Spend the budget the way a busy round does: polls of a cooperative step that is
            // always ready, in one poll of the task, until the runtime says to yield (bounded:
            // the runtime's budget is 128 steps).
            let mut spent = 0u32;
            while spent < 10_000 {
                let mut step = std::pin::pin!(tokio::task::coop::consume_budget());
                if step.as_mut().poll(cx).is_pending() {
                    break;
                }
                spent += 1;
            }
            assert!(!tokio::task::coop::has_budget_remaining());
            assert!(fut.as_mut().poll(cx).is_pending());
            Poll::Ready(spent)
        })
        .await;
        assert!(spent > 0, "the runtime gave the task a budget to spend");
        assert_eq!(wakes.load(Ordering::Relaxed), 0);
    }

    /// The counting waker follows the task's: after the task's waker changes, a wake reaches the
    /// new one (and still counts), never the old one.
    #[tokio::test]
    async fn a_changed_task_waker_gets_the_wakes() {
        let mut live = Liveness::new();
        let wakes = Arc::clone(&live.wakes);
        let (mut tx, mut rx) = tokio::io::duplex(64);
        let (first, w1) = task();
        let (second, w2) = task();
        let mut buf = [0u8; 2];
        let mut fut = std::pin::pin!(live.read(rx.read_exact(&mut buf)));
        assert!(fut
            .as_mut()
            .poll(&mut Context::from_waker(&w1))
            .is_pending());
        assert!(fut
            .as_mut()
            .poll(&mut Context::from_waker(&w2))
            .is_pending());
        tx.write_all(b"x").await.unwrap();
        assert_eq!(first.0.load(Ordering::SeqCst), 0);
        assert_eq!(second.0.load(Ordering::SeqCst), 1);
        assert_eq!(wakes.load(Ordering::Relaxed), 1);
    }

    /// The silence arm's three answers: nothing received since the last proof is a dead stream
    /// (the half-open case, decided exactly one bound after the last item); bytes received since
    /// then re-arm the deadline from now; and an item resets the count, so the bytes that made it
    /// can never re-arm a later deadline by themselves.
    #[test]
    fn the_deadline_is_dead_without_bytes_and_rearmed_by_bytes() {
        let silence = Duration::from_secs(15);
        let mut live = Liveness::new();
        live.proved();
        let first = live.deadline(silence);
        assert!(!live.receiving(), "nothing received: dead");
        assert_eq!(live.deadline(silence), first, "a dead answer moves nothing");
        live.wakes.fetch_add(3, Ordering::Relaxed);
        assert!(live.receiving(), "an event still arriving");
        assert!(live.deadline(silence) >= first, "re-armed from now");
        assert!(
            !live.receiving(),
            "and nothing since: dead at the next deadline"
        );
        live.wakes.fetch_add(1, Ordering::Relaxed);
        live.proved();
        assert!(
            !live.receiving(),
            "the bytes of a completed item never count again"
        );
    }
}
