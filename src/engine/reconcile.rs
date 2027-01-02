//! The declared-index pass while the engine runs, OFF the binlog loop.
//!
//! #278 (P7) is the online half of the index feature: it converges the index set of every live
//! view to *what the engine owns ∪ what the definition declares ∪ what the engine built from a
//! declaration*, with the family's online DDL, and it runs on four triggers (owner, 2026-12-04: one
//! routine) — a declaration change (armed by the reload), a rebuild (armed by the swap), every start
//! (which itself only records what this pass then sends, [`Engine::record_owed_at_start`]: #782,
//! #806) and the `RECHECK` period, which is what brings back an index the operator dropped by hand
//! and drops one the definition stopped declaring. This is the only place that sends index DDL to a
//! live table. An index the table carries that is neither one of the engine's keys nor named by the
//! view's built record is the OPERATOR'S and is left exactly where it is.
//!
//! Where it runs is the owner's rule, not a detail (#585 r3): **the reconcile never delays the
//! stream, every target round trip runs under the one liveness rule, and a silent target fails its
//! own work only.** Run inline on the flush, as it was, one black-holed target cost the binlog loop
//! a probe connect per pass (`LAZYVIEW_TARGET_TIMEOUT_MS` plus the connect bound, 12 s a pass on
//! the chaos settings) and the healthy targets stopped receiving rows (`chaos_tgt_blackhole_during_
//! flush`: 8 views of the direct target frozen for 90 s). So each target's turn — the bounded connect
//! of the pass's own connection, ONE catalog read for every view queued for it, and the online DDL
//! — runs on a task of its own ([`idx_turn`]) under [`target::while_answering`], and reports through
//! a channel. The loop only starts rounds and folds their reports; it never waits for a target.
//!
//! One round per view ([`IdxRound`]): [`Engine::idx_start`] does the view's own bookkeeping (the
//! statements the parse refused, the declared key) and queues one job per target. A target runs one
//! turn at a time over every job queued for it, and the view's round ends when each of its targets
//! has answered for it ([`Engine::idx_finish`]), with the verdicts the in-loop pass reached: a
//! declaration the target refuses is recorded failed and forgotten (one ERROR, the view stays
//! `ready`); a turn that got no answer is retried on a backoff and says nothing on the row; a
//! metadata lock parks the view's next round briefly; an index a PostgreSQL target gave up waiting
//! for is paused, longer each time ([`IdxWaits`], #807), while the view's others go on; a key or a
//! FULLTEXT the family cannot serve online plans the one rebuild that does. What the table lacks is
//! reported by the turn BEFORE its statement goes out ([`IdxMsg::Owed`]), and a turn that is about
//! to add an index waits for the loop to have recorded it: the pending record names an index before
//! the `ALTER` that adds it is on the server, as it did when the pass ran in line (#484, #530 — a
//! target that goes silent under that statement leaves the record saying what the view runs without
//! there).
use crate::accumulate::RebuildReason;
use crate::analyze::{self, ViewPlan};
use crate::engine::connect::{connect_retry_delay, server_code};
use crate::engine::indexes::{covered_keys, decl_connect};
use crate::engine::*;
use crate::metrics::Metrics;
use crate::supervisor;
use crate::target;
use crate::target::decls::{Actual, HandMade, IndexWait, Outcome, Refusal, Wanted};
use anyhow::Result;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

/// How often the loop looks for a turn's report while one runs or waits: the step the lag retries
/// use (`Engine::lag_wake`). Off the event path: the loop asks only while a turn is out.
const IDX_POLL: Duration = Duration::from_millis(250);

/// A metadata-lock wait is retried promptly: the writes must not wait behind it, and the reader
/// that holds it is about to finish.
const MDL_PARK: Duration = Duration::from_secs(2);

/// The longest pause between two attempts at one index ([`IdxWaits`]).
const WAIT_PAUSE_MAX: Duration = Duration::from_secs(30 * 60);

/// One index of one target that waits for other sessions' transactions: an **episode**, from the
/// first attempt that met the lock bound until the index is there or is no longer wanted.
struct IdxWait {
    target: String,
    want: Wanted,
    since: Instant,
    attempts: u32,
    /// The pause that runs now, and when it ends: no attempt before that.
    pause: Duration,
    until: Instant,
}

/// The indexes of one view whose statement met the lock bound on a PostgreSQL target (#807).
///
/// `CREATE INDEX CONCURRENTLY` builds the index first and then waits for every older snapshot in the
/// database. An attempt that gives up there (`lock_wait_s`) has built an index for nothing, so one
/// long transaction anywhere in the database used to cost one build a minute. Each attempt that ends
/// that way now doubles the pause before the next one, per index: the others of the view are not
/// held back, and a changed declaration is another index, with no pause.
///
/// In memory only: a restart attempts the index once and starts a new episode.
#[derive(Default)]
pub(super) struct IdxWaits(Vec<IdxWait>);

impl IdxWaits {
    /// The indexes of `t` no attempt may be made at yet ([`target::decls::online_plan`]).
    pub(super) fn held(&self, t: &str, now: Instant) -> Vec<Wanted> {
        self.0
            .iter()
            .filter(|w| w.target == t && w.until > now)
            .map(|w| w.want.clone())
            .collect()
    }

    /// When the first pause of these indexes of `t` ends.
    fn next(&self, t: &str, names: &[String]) -> Option<Instant> {
        self.0
            .iter()
            .filter(|w| w.target == t && names.contains(&w.want.name))
            .map(|w| w.until)
            .min()
    }

    /// An attempt at `want` met the bound. The first pause is `first`, each later one twice the one
    /// before it, up to [`WAIT_PAUSE_MAX`]. Answers the pause, and whether the episode began with it.
    fn waited(
        &mut self,
        t: &str,
        want: &Wanted,
        first: Duration,
        now: Instant,
    ) -> (Duration, bool) {
        // The name has one episode: that of the shape the view wants now.
        self.0
            .retain(|w| w.target != t || w.want.name != want.name || w.want == *want);
        let known = self.0.iter_mut().find(|w| w.target == t && w.want == *want);
        if let Some(w) = known {
            w.attempts += 1;
            w.pause = (w.pause * 2).min(WAIT_PAUSE_MAX);
            w.until = now + w.pause;
            return (w.pause, false);
        }
        let pause = first.min(WAIT_PAUSE_MAX);
        self.0.push(IdxWait {
            target: t.to_string(),
            want: want.clone(),
            since: now,
            attempts: 1,
            pause,
            until: now + pause,
        });
        (pause, true)
    }

    /// A pass over `t` answered and left only `waiting` behind: every other episode of `t` is over.
    fn over(&mut self, t: &str, waiting: &[String]) -> Vec<IdxWait> {
        let (over, on) = std::mem::take(&mut self.0)
            .into_iter()
            .partition(|w| w.target == t && !waiting.contains(&w.want.name));
        self.0 = on;
        over
    }
}

/// One view's share of one target's turn, taken from the slot when the view's round starts
/// ([`Engine::idx_job`]): the task reads nothing of the engine, and the fold gets it back with the
/// answer, so the record it writes is the one the pass was given.
pub(super) struct IdxJob {
    /// The round this job belongs to ([`IdxRound::id`]): a report is folded only into that round.
    pub(super) round: u64,
    pub(super) def_id: u64,
    /// The view's table on the target.
    pub(super) name: String,
    /// The view's layout, the declared key resolved against it.
    pub(super) layout: crate::mv::Layout,
    pub(super) decls: Vec<analyze::IndexDecl>,
    pub(super) naming: target::decls::Naming,
    pub(super) built: Vec<String>,
    pub(super) carry: Vec<HandMade>,
    /// The indexes this pass leaves alone: their pause has not ended ([`IdxWaits::held`]).
    pub(super) held: Vec<Wanted>,
    /// Whether the view has anything to converge here: nothing declared, no key, nothing refused,
    /// nothing built and nothing carried is a view the turn asks (the read is the witness that it
    /// looked) and sends nothing for.
    pub(super) converge: bool,
}

impl IdxJob {
    /// The carried hand-made indexes as the family renders them; one that cannot be re-created is
    /// not sent (its ERROR line was the rebuild's).
    pub(super) fn carry_wanted(&self, kind: target::Kind) -> Vec<target::decls::Wanted> {
        self.carry.iter().filter_map(|h| h.wanted(kind)).collect()
    }
}

/// What a turn reports, in order on one channel.
pub(super) enum IdxMsg {
    /// What one view's table lacks, read before its statement goes out: the pending record and the
    /// `/stats` covered keys. `ack` is answered once the loop has written them; the turn waits for it
    /// before it adds anything, and a dropped `ack` (the view's round is gone) cancels that view's
    /// statement.
    Owed {
        t: String,
        round: u64,
        def_id: u64,
        names: Vec<String>,
        covered: Vec<crate::stats::CoveredKey>,
        ack: Option<oneshot::Sender<()>>,
    },
    /// The turn is over (boxed: it carries every job of the turn back, and the channel holds the
    /// small `Owed` reports too).
    Done(Box<IdxTurn>),
}

/// One target's finished turn.
pub(super) struct IdxTurn {
    t: String,
    /// The pass's connection, back to its target; `None` when the turn gave it up (a link that did
    /// not answer is not reused).
    conn: Option<target::Conn>,
    /// The product answer of the connection the turn used.
    srv: target::ServerInfo,
    /// `Some` when the turn had to connect: whether that connect got through.
    connected: Option<bool>,
    /// The tables the turn read, as the catalog answered, and when.
    read: Vec<(String, Vec<Actual>)>,
    read_at: Instant,
    /// The counter value allocated to this read when it answered.
    read_count: u64,
    /// [`Engine::idx_gen`] when the turn was sent: a table forgotten after it is not cached from it.
    gen: u64,
    views: Vec<(IdxJob, IdxResult)>,
}

/// What a turn did for one view.
pub(super) enum IdxResult {
    /// The table answered and there was nothing to converge.
    Asked,
    /// No answer for this view: the connect, the read, or a statement of the same turn before it.
    NoAnswer(String),
    /// The converge ran: whether the table owed its KEY (read before the statement), the indexes it
    /// owes that the pass left alone ([`IdxJob::held`]), the verdict, and the two halves of what the
    /// pass itself witnessed — the index set it read (`have`) and the statements it sent (`sent`).
    /// The fold contradicts a stale failed or pending record with both (#809, [`target::decls::carried`]).
    Converged {
        key_owed: bool,
        waiting: Vec<String>,
        have: Vec<target::decls::Actual>,
        sent: Vec<String>,
        r: Result<(Outcome, Vec<Refusal>)>,
    },
}

/// The tables of a finished turn whose cached index-set read the fold must drop: the ones the turn
/// could not answer for.
///
/// After a no-answer the server's state for a table is UNKNOWN: the `CREATE INDEX CONCURRENTLY`
/// the turn sent may have left an INVALID orphan behind, may have COMPLETED, or may never have
/// reached the server. Answering the retry from the period's cache would have it plan from a read
/// taken BEFORE the attempt — the retry is armed at a two-second backoff, well inside
/// [`Engine::idx_read_ttl`] — and then the orphan answers `42P07 relation "…" already exists` and
/// is recorded as a permanent refusal, and so is an index the interrupted build in fact created:
/// two verdicts on a declaration the pass never tested. A fresh read tells the two shapes apart
/// and hands each to the rule that fits it — the INVALID orphan to the sweep
/// [`crate::target::postgres::PgConn::converge_declarations`] documents ("drops before
/// re-creating"), the completed build to `Actual::matches`, which owes nothing at all. That is also why this fires on a no-answer only and not on every retry: a turn
/// that ANSWERED is the witness its own tables' entries came from, and re-reading those would tax
/// the owner's one-catalog-read-per-target-per-period bound (2026-12-04) for nothing. The MySQL
/// family pays the read and changes behavior nowhere: its DDL is transactional, so the fresh read
/// says what the stale one said and there is no half-built relation for a read to be blind to.
/// (lv-super's ruling 2026-12-14; the live proof is the chaos twins
/// `chaos_tgt_pg_blackhole_mid_index_pass` and `chaos_tgt_pg_blackhole_mid_resume_index_pass`,
/// red before this, green after. Pinned by `unanswered_tables_names_only_the_ones_without_answer`
/// here and by the two plan shapes after a fresh read in [`crate::target::decls`].)
pub(super) fn unanswered_tables(views: &[(IdxJob, IdxResult)]) -> Vec<String> {
    let mut out: Vec<String> = views
        .iter()
        .filter(|(_, res)| match res {
            IdxResult::NoAnswer(_) => true,
            // An error instead of a verdict is the round's own no-answer: it lands in
            // `IdxRound::errs` and is retried on the backoff — including the `lock_timeout` that
            // aborts a `CONCURRENTLY` build after its catalog entry was committed, which leaves an
            // orphan exactly as a lost link does.
            IdxResult::Converged { r: Err(_), .. } => true,
            // `Asked` sent nothing, and a converge that answered with a verdict is either `Current`
            // (the read just proved itself right) or `Changed`/`Shadow`, whose table
            // `Engine::fold_converged` already forgot for the same reason.
            IdxResult::Asked | IdxResult::Converged { r: Ok(_), .. } => false,
        })
        .map(|(job, _)| job.name.clone())
        .collect();
    out.sort();
    out.dedup();
    out
}

/// One view's pass in flight ([`Slot::decl_round`]): what its targets have answered so far.
pub(super) struct IdxRound {
    id: u64,
    /// The grid period this round answers, or `None` for an immediate/off-grid round.
    period: Option<u64>,
    /// The view's targets the round asks.
    targets: Vec<String>,
    /// Those that have not answered yet.
    waiting: BTreeSet<String>,
    /// The round's start recorded a verdict that was new (a refused statement or key).
    recorded: bool,
    converge: bool,
    hash: String,
    plan: Arc<ViewPlan>,
    errs: Vec<(String, String)>,
    refused: Vec<(String, Vec<Refusal>)>,
    waits: Vec<String>,
    /// When the first pause ends of the indexes the round left alone ([`IdxWaits`]).
    held_until: Option<Instant>,
    shadow: bool,
    pk_rebuild: bool,
    fulltext_shadow: bool,
    changed: bool,
}

/// What a turn is given.
struct TurnIn {
    t: String,
    kind: target::Kind,
    opts: target::Opts,
    schema: String,
    srv: target::ServerInfo,
    lock_wait_s: u64,
    every: Duration,
    metrics: Arc<Metrics>,
    conn: Option<target::Conn>,
    /// Index sets the engine still holds young answers for (`Engine::idx_read_ttl`).
    cached: HashMap<String, Vec<Actual>>,
    /// The tables the turn reads, in ONE round trip.
    want: Vec<String>,
    gen: u64,
    jobs: Vec<IdxJob>,
}

/// One target's turn, on its own task: connect if the pass has no connection (bounded), ONE catalog
/// read for every queued view, then each view's converge — every round trip while the target
/// answers ([`target::while_answering`]). A link that stops answering ends the turn for the views
/// still queued in it: they get no answer and are retried, nothing is guessed about their tables.
async fn idx_turn(inp: TurnIn, tx: &mpsc::UnboundedSender<IdxMsg>) -> IdxTurn {
    let TurnIn {
        t,
        kind,
        opts,
        schema,
        srv,
        lock_wait_s,
        every,
        metrics,
        conn,
        cached,
        want,
        gen,
        jobs,
    } = inp;
    let mut turn = IdxTurn {
        t: t.clone(),
        conn: None,
        srv,
        connected: None,
        read: Vec::new(),
        read_at: Instant::now(),
        read_count: 0,
        gen,
        views: Vec::with_capacity(jobs.len()),
    };
    fn no_answer(turn: &mut IdxTurn, jobs: Vec<IdxJob>, why: &str) {
        for j in jobs {
            turn.views.push((j, IdxResult::NoAnswer(why.to_string())));
        }
    }
    let mut conn = match conn {
        Some(c) => c,
        None => {
            let declared = turn.srv.claimed();
            match decl_connect(&t, &opts, kind, lock_wait_s, declared, &metrics).await {
                Ok((c, srv)) => {
                    turn.connected = Some(true);
                    turn.srv = srv;
                    c
                }
                Err(e) => {
                    turn.connected = Some(false);
                    no_answer(&mut turn, jobs, &format!("{e:#}"));
                    return turn;
                }
            }
        }
    };
    let mut sets = cached;
    if !want.is_empty() {
        let read = target::decls::index_sets(&mut conn, &schema, &want);
        match target::while_answering(&opts, kind, every, &metrics, read).await {
            Ok(mut got) => {
                turn.read_count = metrics
                    .index_catalog_reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    + 1;
                turn.read_at = Instant::now();
                for tb in want {
                    // A table the catalog did not answer for is an EMPTY set: "it carries no
                    // indexes" is the answer the pass needs, not a reason to ask again.
                    let set = got.remove(&tb).unwrap_or_default();
                    turn.read.push((tb.clone(), set.clone()));
                    sets.insert(tb, set);
                }
            }
            Err(e) => {
                // A server-side refusal answered the statement and leaves the session sound;
                // anything else (a timeout, a dropped link) is not an answer.
                if server_code(&e).is_some() {
                    turn.conn = Some(conn);
                }
                no_answer(&mut turn, jobs, &format!("reading the index set: {e:#}"));
                return turn;
            }
        }
    }
    let mut lost: Option<String> = None;
    for job in jobs {
        if let Some(why) = &lost {
            turn.views.push((job, IdxResult::NoAnswer(why.clone())));
            continue;
        }
        let Some(have) = sets.get(&job.name) else {
            let why = format!(
                "reading the index set: `{}` was not in the target's index set",
                job.name
            );
            turn.views.push((job, IdxResult::NoAnswer(why)));
            continue;
        };
        if !job.converge {
            turn.views.push((job, IdxResult::Asked));
            continue;
        }
        let extra = job.carry_wanted(kind);
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: an index pass run by its target's turn (`idx_turn`), off the binlog loop.
        let owed = target::decls::owed_online(
            &job.name,
            &job.layout,
            &job.decls,
            &job.naming,
            &job.built,
            have,
            &turn.srv,
            &extra,
        );
        let key_owed = matches!(owed.pk, target::decls::PkState::Rebuild { .. });
        let covered = covered_keys(&t, &owed, &job.decls, &job.layout);
        // A table the converge will send a statement to has its record written first, and only by
        // an instance whose leadership gate is open (see the module note and `Engine::idx_fold`). One
        // that gets no statement only has its record refreshed, and does not wait for that.
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: an index pass run by its target's turn (`idx_turn`), off the binlog loop.
        let (drops, adds, _, _, waiting) = target::decls::online_plan(
            &job.name,
            &job.name,
            &job.layout,
            &job.decls,
            &turn.srv,
            &job.naming,
            &job.built,
            have,
            &extra,
            &job.held,
        );
        let (ack, acked) = if drops.is_empty() && adds.is_empty() {
            (None, None)
        } else {
            let (a, b) = oneshot::channel();
            (Some(a), Some(b))
        };
        let _ = tx.send(IdxMsg::Owed {
            t: t.clone(),
            round: job.round,
            def_id: job.def_id,
            names: owed.names,
            covered,
            ack,
        });
        if let Some(acked) = acked {
            if acked.await.is_err() {
                let why = "the view's round ended, or the leadership gate closed, before its \
                           pending record was written"
                    .to_string();
                turn.views.push((job, IdxResult::NoAnswer(why)));
                continue;
            }
        }
        let sent: Vec<String> = adds.iter().map(|w| w.name.clone()).collect();
        // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log 2U)) per
        // UNIQUE declaration, summed over the view's declarations (D, n, S, k, U as defined there).
        // Runs: an index pass run by its target's turn (`idx_turn`), off the binlog loop.
        let converge = target::decls::converge(
            &mut conn,
            &turn.srv,
            &schema,
            &job.name,
            &job.name,
            &job.layout,
            &job.decls,
            &metrics,
            &job.naming,
            &job.built,
            have,
            &extra,
            &job.held,
        );
        let r = target::while_answering(&opts, kind, every, &metrics, converge).await;
        if let Err(e) = &r {
            if !target::decls::is_mdl_wait(e) && server_code(e).is_none() {
                lost = Some(format!("{t}: {e:#}"));
            }
        }
        turn.views.push((
            job,
            IdxResult::Converged {
                key_owed,
                waiting,
                have: have.to_vec(),
                sent,
                r,
            },
        ));
    }
    if lost.is_none() {
        turn.conn = Some(conn);
    }
    turn
}

impl Engine {
    /// Whether a turn runs or a job waits for one: the loop polls [`Self::idx_tick`] only then.
    pub(super) fn idx_busy(&self) -> bool {
        !self.idx_tasks.is_empty() || !self.idx_queue.is_empty()
    }

    /// The loop's wake for the reconcile: the next poll while a turn is out, nothing otherwise (a
    /// due view wakes the loop through `flush_deadline`, which starts its round).
    pub(super) fn idx_wake(&self) -> Option<Instant> {
        self.idx_busy().then_some(self.idx_poll_at)
    }

    /// The flush's call: fold what the turns reported, start the rounds that are due, and send the
    /// queued jobs to their targets. Never waits for a target.
    pub(super) async fn idx_service(&mut self) {
        self.idx_fold().await;
        self.idx_start().await;
        self.idx_dispatch().await;
    }

    /// The loop's call while a turn is out, at most once per [`IDX_POLL`]: fold the reports and send
    /// what waited for its target's turn to end. No pass over the slots.
    pub(super) async fn idx_tick(&mut self) {
        let now = Instant::now();
        if now < self.idx_poll_at {
            return;
        }
        self.idx_poll_at = now + IDX_POLL;
        self.idx_fold().await;
        self.idx_dispatch().await;
    }

    /// The slot whose round `round` of definition `def_id` is still in flight.
    fn idx_round_slot(&self, def_id: u64, round: u64) -> Option<usize> {
        self.slots.iter().position(|s| {
            s.def_id == def_id && s.decl_round.as_ref().is_some_and(|r| r.id == round)
        })
    }

    fn idx_round_period(&self, def_id: u64, round: u64) -> Option<u64> {
        let idx = self.idx_round_slot(def_id, round)?;
        self.slots[idx].decl_round.as_ref().and_then(|rd| rd.period)
    }

    /// Starts the round of every live view whose pass is due and that nothing else owns right now
    /// (a build, a replan, an upstream it waits for). EVERY such view comes through, whatever it
    /// declares (owner, 2026-12-04: an empty declared set is not a case of its own): its turn reads
    /// the table and says nothing when there is nothing to say.
    async fn idx_start(&mut self) {
        let now = Instant::now();
        let mut due = Vec::new();
        for (idx, s) in self.slots.iter().enumerate() {
            if s.decl_round.is_some()
                || s.next.is_some()
                || s.waiting.is_some()
                || self.replan.contains_key(&s.def_id)
            {
                continue;
            }
            let Some(l) = s.live.as_ref().filter(|l| !l.frozen) else {
                continue;
            };
            if s.decl_due.is_some_and(|d| d <= now) {
                let period = if self.cfg.test_index_recheck_events.is_some() {
                    s.decl_due.and_then(|d| self.idx_grid_period(d))
                } else {
                    None
                };
                due.push((
                    idx,
                    s.hash.clone(),
                    l.targets.clone(),
                    l.layout.clone(),
                    l.plan.clone(),
                    period,
                ));
            }
        }
        if due.is_empty() {
            return;
        }
        // The cache is kept to the views that exist: a dropped view's entry would sit there, and a
        // name a new definition later takes would be answered from a set read for the old one.
        let live: HashSet<&str> = self.slots.iter().map(|s| s.name.as_str()).collect();
        self.idx_read
            .retain(|(_, table), _| live.contains(table.as_str()));
        for (idx, hash, targets, layout, plan, period) in due {
            // Whether this start recorded a verdict the record did not already hold: a view with
            // nothing to converge re-arms at once on one, and rides the grid otherwise.
            let mut recorded = false;
            // The statements the parse refused are recorded on every target first: they are not
            // declarations of the view, so there is nothing of theirs to converge.
            let parse = self.slots[idx].parse_refusals();
            if !parse.is_empty() {
                for t in &targets {
                    recorded |= self.record_idx_failures(idx, t, parse.clone()).await;
                }
            }
            self.save_idx_records(idx).await;
            // The key the definition declares, resolved against the layout the view's tables were
            // probed with (owner ruling of 2026-12-03). A declaration the layout refuses is recorded
            // like an index the target refused, on every target, and is then NOT declared at all.
            let mut layout = layout;
            let (decl_pk, pk_refused) = self.slots[idx].plan_decl_pk(&layout);
            layout.decl_pk = decl_pk;
            if let Some(r) = pk_refused {
                for t in &targets {
                    recorded |= self.record_idx_failures(idx, t, vec![r.clone()]).await;
                }
            }
            self.save_idx_records(idx).await;
            let s = &self.slots[idx];
            // Nothing for the turn to send: nothing declared, no key to rebuild, nothing the parse
            // refused, nothing lazyview built here and nothing a rebuild left to carry. The turn
            // still reads the table — the read is the witness that the pass looked, so "silent"
            // means converged and never "skipped".
            let converge = !(s.decls.is_empty()
                && layout.decl_pk.is_none()
                && s.decl_refused.is_empty()
                && s.built.is_empty()
                && s.carry.is_empty());
            let name = s.name.clone();
            let asked: Vec<String> = targets
                .into_iter()
                .filter(|t| self.targets.contains_key(t))
                .collect();
            self.idx_seq += 1;
            let id = self.idx_seq;
            self.record_idx_recheck_round_started(&name, &asked, period, id);
            for t in &asked {
                let job = self.idx_job(idx, t, &name, &layout, converge, id);
                self.idx_queue.entry(t.clone()).or_default().push(job);
            }
            let rd = Box::new(IdxRound {
                id,
                period,
                waiting: asked.iter().cloned().collect(),
                targets: asked,
                recorded,
                converge,
                hash,
                plan,
                errs: Vec::new(),
                refused: Vec::new(),
                waits: Vec::new(),
                held_until: None,
                shadow: false,
                pk_rebuild: false,
                fulltext_shadow: false,
                changed: false,
            });
            // Disarmed while the round runs: whatever arms it meanwhile (a declaration change, a
            // swap) is honoured when the round ends ([`Self::idx_finish`]).
            self.slots[idx].decl_due = None;
            if rd.waiting.is_empty() {
                self.idx_finish(idx, rd).await;
            } else {
                self.slots[idx].decl_round = Some(rd);
            }
        }
    }

    /// Sends each target whose turn is not running the jobs queued for it, as ONE turn. Not while
    /// the leadership gate holds writes: an instance that cannot prove its lock sends no DDL (the
    /// jobs wait, and the next call after the gate opens sends them).
    async fn idx_dispatch(&mut self) {
        if self.idx_queue.is_empty() || self.leader_holds_writes() {
            return;
        }
        if self.idx_tasks.is_empty() {
            // No turn is out, so no read older than a forget can come back.
            self.idx_forgot.clear();
        }
        let free: Vec<String> = self
            .idx_queue
            .keys()
            .filter(|t| !self.idx_tasks.contains_key(*t))
            .cloned()
            .collect();
        for t in free {
            let jobs: Vec<IdxJob> = self
                .idx_queue
                .remove(&t)
                .unwrap_or_default()
                .into_iter()
                .filter(|j| self.idx_round_slot(j.def_id, j.round).is_some())
                .collect();
            if jobs.is_empty() {
                continue;
            }
            let Some(tg) = self.targets.get_mut(&t) else {
                continue;
            };
            // The connect backoff of the pass's own connection: a target that refused its last
            // connect is not dialled again before its time, and its views get no answer now.
            if tg.ddl_conn.is_none() {
                if let Some(at) = tg.ddl_retry_at.filter(|at| *at > Instant::now()) {
                    let why = format!(
                        "target {t} is unreachable for the declared index pass (next connection \
                         attempt in {:.1}s)",
                        (at - Instant::now()).as_secs_f64()
                    );
                    let srv = tg.srv.clone();
                    let views = jobs
                        .into_iter()
                        .map(|j| (j, IdxResult::NoAnswer(why.clone())))
                        .collect();
                    let turn = IdxTurn {
                        t: t.clone(),
                        conn: None,
                        srv,
                        connected: None,
                        read: Vec::new(),
                        read_at: Instant::now(),
                        read_count: 0,
                        gen: self.idx_gen,
                        views,
                    };
                    self.idx_fold_turn(turn).await;
                    continue;
                }
            }
            let conn = tg.ddl_conn.take();
            let (kind, opts, schema, srv) =
                (tg.kind, tg.opts.clone(), tg.schema.clone(), tg.srv.clone());
            // Cost (guard R3): once per target turn, off the binlog event path. With J jobs, V
            // slots and A_j entries in a cached set, dispatch is O(JV + J^2 + Σ A_j + J log J):
            // round-slot filtering walks slots, `want.contains` is linear, each cache hit clones
            // its `Vec<Actual>`, and the table list is sorted. The key vector is O(J); the TTL
            // check itself is O(1). This runs from a flush's `idx_service` and from `idx_tick` at
            // most every 250 ms while turns or jobs are outstanding, never once per event.
            let mut cached: HashMap<String, Vec<Actual>> = HashMap::new();
            let mut want: Vec<String> = Vec::new();
            for j in &jobs {
                if cached.contains_key(&j.name) || want.contains(&j.name) {
                    continue;
                }
                match self.idx_read.get(&(t.clone(), j.name.clone())) {
                    Some((at, set)) if at.elapsed() < self.idx_read_ttl() => {
                        cached.insert(j.name.clone(), set.clone());
                    }
                    _ => want.push(j.name.clone()),
                }
            }
            let keys: Vec<(u64, u64)> = jobs.iter().map(|j| (j.def_id, j.round)).collect();
            // The tables the turn covers, kept beside the keys for the one report such a task can
            // never send (it ended without one): with no report there is no per-view answer to say
            // which tables to distrust, so every table it was asked about loses its cached read.
            let mut tables: Vec<String> = jobs.iter().map(|j| j.name.clone()).collect();
            tables.sort();
            tables.dedup();
            let inp = TurnIn {
                t: t.clone(),
                kind,
                opts,
                schema,
                srv,
                lock_wait_s: self.cfg.lock_wait_s,
                every: self.cfg.target_timeout,
                metrics: self.metrics.clone(),
                conn,
                cached,
                want,
                gen: self.idx_gen,
                jobs,
            };
            let tx = self.idx_tx.clone();
            let h = tokio::spawn(async move {
                let turn = idx_turn(inp, &tx).await;
                let _ = tx.send(IdxMsg::Done(Box::new(turn)));
            });
            self.idx_tasks.insert(t, (h, keys, tables));
        }
        self.idx_poll_at = Instant::now() + IDX_POLL;
    }

    /// Folds every report that arrived. A turn sends its report and only then ends, so a handle seen
    /// finished BEFORE the drain whose report the drain did not bring ended without one (it
    /// panicked): its views get no answer, and the target is free again.
    async fn idx_fold(&mut self) {
        let ended: Vec<String> = self
            .idx_tasks
            .iter()
            .filter(|(_, (h, _, _))| h.is_finished())
            .map(|(t, _)| t.clone())
            .collect();
        while let Ok(m) = self.idx_rx.try_recv() {
            match m {
                IdxMsg::Owed {
                    t,
                    round,
                    def_id,
                    names,
                    covered,
                    ack,
                } => {
                    // A round that is gone drops `ack`: its turn sends nothing for that view.
                    let Some(idx) = self.idx_round_slot(def_id, round) else {
                        continue;
                    };
                    self.set_decl_owed(idx, &t, &names).await;
                    let name = self.slots[idx].name.clone();
                    self.seat_covered(idx, &name, &t, covered);
                    // No statement from an instance that cannot prove its lock (A-06): a closed
                    // gate drops `ack`, and the turn sends nothing for this view.
                    if let Some(ack) = ack.filter(|_| !self.leader_holds_writes()) {
                        let _ = ack.send(());
                    }
                }
                IdxMsg::Done(turn) => self.idx_fold_turn(*turn).await,
            }
        }
        for t in ended {
            let Some((_, keys, tables)) = self.idx_tasks.remove(&t) else {
                continue;
            };
            for (def_id, round) in keys {
                let why = "the turn ended without a report".to_string();
                self.idx_fold_view(&t, def_id, round, None, IdxResult::NoAnswer(why))
                    .await;
            }
            // No report means no answer at all: every table the task covered is in the same
            // unknown state a folded `NoAnswer` puts its table in, and is distrusted the same way.
            for tb in tables {
                self.forget_index_set(&t, &tb);
            }
        }
    }

    /// Folds one finished turn: the connection goes back to its target, the reads into the period's
    /// cache, and each view's answer into its round.
    async fn idx_fold_turn(&mut self, turn: IdxTurn) {
        let IdxTurn {
            t,
            conn,
            srv,
            connected,
            read,
            read_at,
            read_count,
            gen,
            views,
        } = turn;
        if self.cfg.test_index_recheck_events.is_some() && !read.is_empty() {
            let mut read_periods = BTreeSet::new();
            for (job, _) in &views {
                if read.iter().any(|(name, _)| name == &job.name) {
                    read_periods.insert(self.idx_round_period(job.def_id, job.round));
                }
            }
            if read_periods.is_empty() {
                read_periods.insert(None);
            }
            self.record_idx_recheck_read(&t, read_at, read_count, &read_periods);
        }
        self.idx_tasks.remove(&t);
        if let Some(tg) = self.targets.get_mut(&t) {
            match connected {
                Some(true) => {
                    // Same DSN, same server: the answer `Engine::target_conn` records too.
                    tg.srv = srv;
                    tg.ddl_failures = 0;
                    tg.ddl_retry_at = None;
                }
                Some(false) => {
                    tg.ddl_failures += 1;
                    tg.ddl_retry_at = Some(Instant::now() + connect_retry_delay(tg.ddl_failures));
                }
                None => {}
            }
            tg.ddl_conn = conn;
        }
        for (tb, set) in read {
            let k = (t.clone(), tb);
            if self.idx_forgot.get(&k).is_none_or(|g| *g <= gen) {
                self.idx_read.insert(k, (read_at, set));
            }
        }
        // What the turn could not bring a verdict back for is not trusted from the cache, whatever
        // this fold just put there (the read of a turn that then lost the link, or whose statement
        // the server aborted, predates what that statement did to the table): those tables lose
        // their entry and the retry plans from the catalog (see [`unanswered_tables`]). The tables it
        // ANSWERED keep the young read their own answer came from — the ones it changed are
        // forgotten by `Engine::fold_converged` — so the period's one read per target still stands.
        for tb in unanswered_tables(&views) {
            self.forget_index_set(&t, &tb);
        }
        for (job, res) in views {
            let (def_id, round) = (job.def_id, job.round);
            self.idx_fold_view(&t, def_id, round, Some(job), res).await;
        }
    }

    /// Folds one target's answer for one view into the view's round, and ends the round when it was
    /// the last target the round waited for.
    async fn idx_fold_view(
        &mut self,
        t: &str,
        def_id: u64,
        round: u64,
        job: Option<IdxJob>,
        res: IdxResult,
    ) {
        let Some(idx) = self.idx_round_slot(def_id, round) else {
            return;
        };
        let Some(mut rd) = self.slots[idx].decl_round.take() else {
            return;
        };
        match (res, job) {
            (IdxResult::Asked, _) => {}
            (IdxResult::NoAnswer(why), _) => rd.errs.push((t.to_string(), why)),
            (
                IdxResult::Converged {
                    key_owed,
                    waiting,
                    have,
                    sent,
                    r,
                },
                Some(job),
            ) => match r {
                Ok((outcome, refused)) => {
                    // #809: the pass's own witness — what it read of the table and what the server
                    // answered to the statements it sent itself — is what both records are judged
                    // against. An index the table carries is not a declaration that failed, whoever
                    // wrote the record and whenever it was written, and is not one the view runs
                    // without either; while a pause holds a name nothing sends it again, so a record
                    // the moment outgrew would stand until the user edited the definition.
                    // Cost (guard R3, see `unique_proven`): O(D*n + S*D + sum_k (k log k + k log
                    // 2U)) per UNIQUE declaration, summed over the view's declarations (D, n, S, k,
                    // U as defined there). Runs: a completed index pass (`idx_fold_view`), not per
                    // flush.
                    let carried = self.idx_carried(idx, t, &job, &have, &sent, &refused, &waiting);
                    self.clear_idx_failed_present(idx, t, &job, &carried).await;
                    self.clear_idx_owed_present(idx, t, &job, &carried).await;
                    self.fold_converged(idx, t, &job, outcome, &refused, &waiting)
                        .await;
                    self.idx_waits_over(idx, t, &refused, &waiting);
                    let next = self.slots[idx].idx_waits.next(t, &waiting);
                    rd.held_until = rd.held_until.into_iter().chain(next).min();
                    // The one rebuild this pass can plan for a key (a key change is always a
                    // rebuild), tracked beside the FULLTEXT that reaches the same path so the line
                    // at the end says which.
                    rd.pk_rebuild |= key_owed;
                    if !refused.is_empty() {
                        rd.refused.push((t.to_string(), refused));
                    }
                    match outcome {
                        Outcome::Shadow => {
                            rd.shadow = true;
                            if !key_owed {
                                rd.fulltext_shadow = true;
                            }
                        }
                        Outcome::Changed => {
                            if waiting.is_empty() {
                                info!(view = %job.name, target = %t, "converged the declared indexes online (the table now carries E ∪ declared)");
                            } else {
                                info!(view = %job.name, target = %t, "changed the declared indexes online; still waiting for other transactions: {}", waiting.join(", "));
                            }
                            rd.changed = true;
                            // A write a declared UNIQUE refused is retried now that the index is
                            // gone (`declared_collision`): its lag entry waited for this pass.
                            if let Some(g) =
                                self.slots[idx].live.as_mut().and_then(|l| l.lag.get_mut(t))
                            {
                                g.retry_at = Instant::now();
                            }
                            // The table carries the declared set now: the pass owes it nothing but
                            // what it left alone.
                            self.set_decl_owed(idx, t, &waiting).await;
                        }
                        Outcome::Current => {
                            // Nothing was sent: an old record of this target keeps only what the pass
                            // left alone.
                            self.set_decl_owed(idx, t, &waiting).await;
                        }
                    }
                }
                Err(e)
                    if target::decls::is_mdl_wait(&e) || target::decls::is_online_log_full(&e) =>
                {
                    // A lock wait and a full online ALTER log (#809) are both moments: the index is
                    // owed, paused, and said about once — never an error of the round.
                    debug!(view = %job.name, target = %t, "declared index reconcile waits to be built: {e:#}");
                    if let Some(w) = e.downcast_ref::<IndexWait>() {
                        self.idx_waited(idx, t, w).await;
                    }
                    rd.waits.push(t.to_string());
                }
                Err(e) => rd.errs.push((t.to_string(), format!("{t}: {e:#}"))),
            },
            (IdxResult::Converged { .. }, None) => {
                rd.errs
                    .push((t.to_string(), "the turn lost its job".to_string()));
            }
        }
        rd.waiting.remove(t);
        if rd.waiting.is_empty() {
            self.idx_finish(idx, rd).await;
        } else {
            self.slots[idx].decl_round = Some(rd);
        }
    }

    /// An attempt at one index gave up waiting for other sessions' transactions (#807): its next one
    /// waits for the pause, and the episode says once what the view runs without and why.
    async fn idx_waited(&mut self, idx: usize, t: &str, w: &IndexWait) {
        // As long as the wait that was just lost, so that the first retry already costs no more than
        // half of the time.
        let bound = Duration::from_secs(self.cfg.lock_wait_s.max(1));
        let (pause, began) =
            self.slots[idx]
                .idx_waits
                .waited(t, &w.want, bound.max(MDL_PARK), Instant::now());
        let (view, index, holder) = (&self.slots[idx].name, &w.want.name, &w.holder);
        if began {
            if w.online_log_full {
                // #809: the server threw the build away because the table changed faster than the
                // build read it. Nothing is wrong with the declaration, and the remedy is a setting
                // of the server's: say that ONCE, with the pause the retry runs on.
                warn!(view = %view, target = %t, index = %index,
                      "index `{index}` of view `{view}` is not built on target {t}: its online build \
                       overflowed the server's online ALTER log while the table was written to \
                       ({holder}). The view is maintained without the index. \
                       lazyview tries again in {pause:?} and doubles the pause after every attempt, up to \
                       {WAIT_PAUSE_MAX:?}; raising `innodb_online_alter_log_max_size` on target {t}, \
                       or building the index off the write peak, is what lets one succeed; \
                       this is said once, until the index is built");
            } else {
                warn!(view = %view, target = %t, index = %index,
                      "index `{index}` of view `{view}` is not built on target {t}: its statement gave up \
                       after waiting {bound:?} for {holder}. The view is maintained without the index. \
                       lazyview tries again in {pause:?} and doubles the pause after every attempt, up to \
                       {WAIT_PAUSE_MAX:?}; this is said once, until the index is built");
            }
        } else {
            debug!(view = %view, target = %t, index = %index,
                   "index `{index}` still waits for {holder}; next attempt in {pause:?}");
        }
        // lazyview's own from here on, as after a pass that built it: an attempt may have left it
        // INVALID on the table, and once nobody declares it any more the record is all that tells it
        // from the operator's. A UNIQUE one refuses writes until it is dropped.
        let mut built = self.slots[idx].built_names(t);
        if !w.want.stmts.is_empty() && !built.contains(index) {
            built.push(index.clone());
            self.set_built(idx, t, &built).await;
        }
    }

    /// Ends the episodes a pass that answered has settled: an index the pass neither left alone nor
    /// was refused is on its table.
    fn idx_waits_over(&mut self, idx: usize, t: &str, refused: &[Refusal], waiting: &[String]) {
        let s = &mut self.slots[idx];
        for w in s.idx_waits.over(t, waiting) {
            let (index, declared) = (&w.want.name, &w.want.declared);
            let gone = !s.built.iter().any(|b| b.target == t && b.index == *index)
                && !w.want.stmts.is_empty();
            if gone || refused.iter().any(|r| r.name == *declared) {
                continue;
            }
            info!(view = %s.name, target = %t, index = %index,
                  "index `{index}` of view `{}` is built on target {t}, {:?} after its first attempt \
                   gave up waiting ({} attempts did)",
                  s.name, w.since.elapsed(), w.attempts);
        }
    }

    fn record_idx_recheck_read(
        &self,
        target: &str,
        at: Instant,
        reads: u64,
        periods: &BTreeSet<Option<u64>>,
    ) {
        let Some(events) = self.cfg.test_index_recheck_events.as_ref() else {
            return;
        };
        let at_ms = at.saturating_duration_since(self.idx_epoch).as_millis() as u64;
        let mut events = events.lock().unwrap();
        for period in periods {
            events.push(crate::config::IndexRecheckEvent::Read {
                target: target.to_string(),
                period: *period,
                at_ms,
                reads,
            });
        }
    }

    fn record_idx_recheck_round_started(
        &self,
        view: &str,
        targets: &[String],
        period: Option<u64>,
        round: u64,
    ) {
        let Some(period) = period else {
            return;
        };
        let Some(events) = self.cfg.test_index_recheck_events.as_ref() else {
            return;
        };
        let mut events = events.lock().unwrap();
        for target in targets {
            events.push(crate::config::IndexRecheckEvent::RoundStarted {
                view: view.to_string(),
                target: target.clone(),
                period,
                round,
            });
        }
    }

    fn record_idx_recheck_round_finished(
        &self,
        view: &str,
        targets: &[String],
        period: Option<u64>,
        round: u64,
    ) {
        let Some(period) = period else {
            return;
        };
        let Some(events) = self.cfg.test_index_recheck_events.as_ref() else {
            return;
        };
        let mut events = events.lock().unwrap();
        for target in targets {
            events.push(crate::config::IndexRecheckEvent::RoundFinished {
                view: view.to_string(),
                target: target.clone(),
                period,
                round,
            });
        }
    }

    /// Ends one view's round with the verdicts of the pass: refusals recorded once and forgotten, a
    /// target with no answer retried on a backoff, a metadata lock parked briefly, the row back to
    /// `ready` once the declared set is served, and the one rebuild planned for what only a rebuild
    /// can serve.
    async fn idx_finish(&mut self, idx: usize, rd: Box<IdxRound>) {
        self.record_idx_recheck_round_finished(
            &self.slots[idx].name,
            &rd.targets,
            rd.period,
            rd.id,
        );
        let IdxRound {
            targets,
            recorded: started_new,
            converge,
            hash,
            plan,
            errs,
            refused,
            waits,
            held_until,
            shadow,
            pk_rebuild,
            fulltext_shadow,
            changed,
            ..
        } = *rd;
        // Armed while the round ran (a declaration change, a swap): the earlier of the two wins. A
        // round re-armed that way also answered for what the view WAS when it started, so it never
        // clears `decl_pending` — a reload that set it mid-round owes the next round that flag.
        let armed = self.slots[idx].decl_due;
        let current = armed.is_none();
        let rearm = |s: &mut Slot, due: Instant| {
            s.decl_due = Some(armed.map_or(due, |a| a.min(due)));
        };
        if !converge {
            // Silent because converged: nothing was sent, nothing is said — not even about a target
            // that did not answer, since a view that declares nothing has nothing to retry. It rides
            // the grid, so a hand-dropped index is still noticed within one period.
            let due = if started_new {
                Instant::now()
            } else {
                self.idx_next_due(Instant::now() + self.cfg.index_recheck)
            };
            let s = &mut self.slots[idx];
            rearm(s, due);
            if current {
                s.decl_pending = false;
            }
            return;
        }
        let (def_id, name) = (self.slots[idx].def_id, self.slots[idx].name.clone());
        // `recorded` is a NEW verdict, not an answer: a declaration the target refuses every pass is
        // one ERROR and one record (#469), and pinning the next pass to `now` because the target said
        // the same thing again is a pass that never rests.
        let mut recorded = false;
        for (t, no) in refused {
            recorded |= self.record_idx_failures(idx, &t, no).await;
        }
        if !errs.is_empty() {
            // No answer is not a verdict: the pass is retried with a backoff, and the view's row is
            // left as it is (an index never puts its view in `error`).
            let n = self.slots[idx].decl_fails.saturating_add(1);
            self.slots[idx].decl_fails = n;
            let p = supervisor::Policy::STATEMENTS;
            let d = supervisor::backoff(n, p.base, p.cap, p.jitter).max(MDL_PARK);
            rearm(&mut self.slots[idx], Instant::now() + d);
            for (t, msg) in &errs {
                warn!(view = %name, target = %t, attempt = n, "declared index reconcile got no answer, retrying in {d:?}: {msg}");
            }
            return;
        }
        self.slots[idx].decl_fails = 0;
        // A verdict recorded just now re-arms the pass at once; a metadata lock is retried
        // promptly (an index that met it is paused by itself: the prompt pass is for the others);
        // anything else waits for the next period, on the engine's grid, or for a pause that ends
        // before it.
        let due = if recorded {
            Instant::now()
        } else if waits.is_empty() {
            let grid = self.idx_next_due(Instant::now() + self.cfg.index_recheck);
            held_until.map_or(grid, |h| h.min(grid))
        } else {
            Instant::now() + MDL_PARK
        };
        rearm(&mut self.slots[idx], due);
        // A build, a replan or an upstream took the view while the round ran: that path owns its
        // row now and arms the pass again when it is done (the swap does).
        let s = &self.slots[idx];
        if s.next.is_some()
            || s.waiting.is_some()
            || self.replan.contains_key(&def_id)
            || s.live.as_ref().is_none_or(|l| l.frozen)
        {
            return;
        }
        // The row goes back to `ready` when the pass found nothing more to do. It never left `ready`
        // *because of* an index (#278 PR-4, #469); a target parked on a metadata lock is not
        // converged, so the flag stays up for the attempt that really converges the set.
        let owed = self.slots[idx].decl_pending || changed;
        if owed {
            if waits.is_empty() && current {
                self.slots[idx].decl_pending = false;
            }
            for t in &targets {
                if !waits.iter().any(|w| w == t) {
                    self.set_state(&name, t, def_id, &hash, Some(plan.as_ref()), "ready", None)
                        .await;
                }
            }
        }
        if shadow {
            // Named honestly, because the two reasons are different promises: a FULLTEXT is a kind
            // the family has no online statement for, a key is a change the owner's ruling of
            // 2026-12-03 sends to a rebuild on every family.
            let what = match (pk_rebuild, fulltext_shadow) {
                (true, true) => {
                    "the PRIMARY KEY the definition declares and a declared FULLTEXT index"
                }
                (true, false) => "the PRIMARY KEY the definition declares",
                (false, true) => "a declared FULLTEXT index this family will not build online",
                (false, false) => "a declared index",
            };
            info!(view = %name, "{what} cannot be served online; planning the one rebuild that applies it");
            self.schedule_replan(def_id, false, false, RebuildReason::IndexRebuild);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::slots::tests::layout;
    use crate::target::postgres::{converge_indexes, IndexForm, IndexServer};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    /// One table's job, in the shape a real turn carries: [`unanswered_tables`] reads the name and
    /// the result, and the rest is what makes the fixture a job rather than a new type.
    fn job(name: &str) -> IdxJob {
        IdxJob {
            round: 1,
            def_id: 1,
            name: name.to_string(),
            layout: layout(),
            decls: Vec::new(),
            naming: target::decls::Naming {
                shared: Vec::new(),
                taken: Vec::new(),
            },
            built: Vec::new(),
            carry: Vec::new(),
            held: Vec::new(),
            converge: true,
        }
    }

    /// The fold of a finished turn distrusted exactly what that turn could not bring a verdict back
    /// for — and nothing more. This is the bound that keeps a black-holed PostgreSQL target from
    /// losing a declared index forever (`chaos_tgt_pg_blackhole_mid_index_pass`, lv-super's ruling
    /// of 2026-12-14): the retry is armed two seconds after a no-answer, well inside
    /// `Engine::idx_read_ttl`, so a table left in the cache would be planned from the read taken
    /// BEFORE the statement whose outcome nobody knows, and its `CREATE INDEX CONCURRENTLY` would
    /// then be answered by the server with `42P07` (orphan or completed build, both unknown) and
    /// recorded as a permanent refusal. See [`unanswered_tables`] for why the answered tables keep
    /// their read: the owner's one catalog read per target per period still has to hold.
    #[test]
    fn unanswered_tables_names_only_the_ones_without_a_verdict() {
        let converged = |ok: bool| IdxResult::Converged {
            key_owed: false,
            waiting: Vec::new(),
            have: Vec::new(),
            sent: Vec::new(),
            r: if ok {
                Ok((Outcome::Current, Vec::new()))
            } else {
                Err(anyhow::anyhow!(
                    "creating declared index `i_total`: no answer"
                ))
            },
        };
        let views = vec![
            // Asked, and nothing to send: the read is the witness, and it stands.
            (job("w_asked"), IdxResult::Asked),
            // No answer at all: distrusted.
            (
                job("w_silent"),
                IdxResult::NoAnswer("the connect got no answer".into()),
            ),
            // Two views of ONE table, one answered and one not: the table is distrusted once.
            (
                job("w_shared"),
                IdxResult::NoAnswer("the read got no answer".into()),
            ),
            (job("w_shared"), converged(true)),
            // An error instead of a verdict — the statement the server aborted (a `lock_timeout`
            // mid-`CONCURRENTLY` leaves an INVALID orphan) or the link that died: the round retries
            // it, so so does the cache.
            (job("w_aborted"), converged(false)),
        ];
        assert_eq!(
            unanswered_tables(&views),
            ["w_aborted", "w_shared", "w_silent"],
            "the tables the turn answered keep the read their own answer came from"
        );
        // Nothing unknown is nothing to drop: a whole turn that answered leaves the cache alone.
        let answered = vec![
            (job("w_asked"), IdxResult::Asked),
            (job("w_ok"), converged(true)),
        ];
        assert!(
            unanswered_tables(&answered).is_empty(),
            "a turn that answered owes no catalog read"
        );
    }

    /// A PostgreSQL target as the index pass meets it, with one long transaction open: every
    /// statement it was sent, and the indexes of the one table. The shape of the fence's scripted
    /// server (`crate::pgsrc::fence`), because how OFTEN an index is built is a claim about
    /// statements, which the server's own statistics cannot prove.
    #[derive(Default)]
    struct LongSnapshot {
        /// The transaction is open: a `CREATE INDEX CONCURRENTLY` gives up after the build.
        open: AtomicBool,
        /// ... and it has read the view's table, as `pg_dump` does: a `DROP` gives up too.
        read_table: AtomicBool,
        log: Mutex<Vec<String>>,
        have: Mutex<Vec<Actual>>,
    }

    impl LongSnapshot {
        /// What it was sent since the last call: `C` for a `CREATE`, `D` for a `DROP`.
        fn sent(&self) -> Vec<String> {
            std::mem::take(&mut *self.log.lock().unwrap())
        }
    }

    impl IndexServer for LongSnapshot {
        async fn index_ddl(&self, sql: &str) -> Result<()> {
            let create = sql.starts_with("CREATE ");
            let ident: Vec<&str> = sql.split('"').skip(1).step_by(2).collect();
            // CREATE INDEX CONCURRENTLY "i" ON "s"."t" ("c") | DROP INDEX … IF EXISTS "s"."i"
            let name = if create { ident[0] } else { ident[1] };
            let kind = if create { "C" } else { "D" };
            self.log.lock().unwrap().push(format!("{kind} {name}"));
            let open = self.open.load(Ordering::Relaxed);
            let gives_up = open && (create || self.read_table.load(Ordering::Relaxed));
            let mut have = self.have.lock().unwrap();
            if create {
                have.push(Actual {
                    name: name.to_string(),
                    cols: vec![ident[3].to_string()],
                    unique: sql.starts_with("CREATE UNIQUE"),
                    fulltext: false,
                    invalid: gives_up,
                    primary: false,
                });
            } else if !gives_up {
                have.retain(|h| h.name != name);
            }
            if gives_up {
                // What `is_mdl_wait` reads as the server's 55P03 (`tokio_postgres` lets nobody
                // else make its error).
                return Err(target::SwapLockWait {
                    per_try_s: LOCK_WAIT.as_secs(),
                    tries: 1,
                }
                .into());
            }
            Ok(())
        }

        async fn invalid_index_on(&self, _: &str, _: &str, name: &str) -> Result<bool> {
            let have = self.have.lock().unwrap();
            Ok(have.iter().any(|h| h.name == name && h.invalid))
        }

        async fn index_wait_holder(
            &self,
            _: &str,
            _: &str,
            _: bool,
        ) -> Result<Option<(i32, Option<i64>)>> {
            Ok(Some((4711, Some(312))))
        }

        /// The one table's indexes, as the fake's own bookkeeping has them: what an ADD re-reads
        /// when the server says its name is already taken (#809).
        async fn current_index_set(&self, _: &str, _: &str) -> Result<Vec<Actual>> {
            Ok(self.have.lock().unwrap().clone())
        }
    }

    /// The default `lock_wait_s`: what one attempt waits before it gives up.
    const LOCK_WAIT: Duration = Duration::from_secs(60);

    /// One view's pass over that target, on a clock the test owns: the plan, the statements and the
    /// episodes are the product's, the time is not.
    struct Passes {
        server: LongSnapshot,
        waits: IdxWaits,
        decls: Vec<analyze::IndexDecl>,
        built: Vec<String>,
        now: Instant,
        /// Episodes begun: one WARN each.
        begun: usize,
    }

    impl Passes {
        fn new(decls: &[(&str, &str)]) -> Self {
            let server = LongSnapshot::default();
            server.open.store(true, Ordering::Relaxed);
            let mut p = Self {
                server,
                waits: IdxWaits::default(),
                decls: Vec::new(),
                built: Vec::new(),
                now: Instant::now(),
                begun: 0,
            };
            p.declare(decls);
            p
        }

        fn declare(&mut self, decls: &[(&str, &str)]) {
            self.decls = decls
                .iter()
                .map(|(name, col)| analyze::IndexDecl {
                    name: name.to_string(),
                    table: "w".to_string(),
                    cols: vec![col.to_string()],
                    unique: false,
                    fulltext: false,
                    stmt: format!("CREATE INDEX {name} ON w ({col})"),
                })
                .collect();
        }

        /// One pass, and the clock moved to the end of its wait, or of the pause that kept it from
        /// sending anything: what was sent, the episodes it ended, and whether nothing is owed now.
        async fn pass(&mut self) -> (Vec<String>, Vec<IdxWait>, bool) {
            let srv = target::ServerInfo::Postgres;
            let naming = job("w").naming;
            let have = self.server.have.lock().unwrap().clone();
            let held = self.waits.held("pg", self.now);
            let (drops, adds, _, refused, waiting) = target::decls::online_plan(
                "w",
                "w",
                &cols(),
                &self.decls,
                &srv,
                &naming,
                &self.built,
                &have,
                &[],
                &held,
            );
            assert!(refused.is_empty(), "{refused:?}");
            let r = converge_indexes(
                &self.server,
                "s",
                "w",
                &drops,
                &adds,
                IndexForm::Concurrently,
            )
            .await;
            let mut over = Vec::new();
            let mut done = false;
            match r {
                Ok(_) => {
                    over = self.waits.over("pg", &waiting);
                    match self.waits.next("pg", &waiting) {
                        Some(at) => self.now = self.now.max(at),
                        None => done = true,
                    }
                }
                Err(e) => {
                    assert!(target::decls::is_mdl_wait(&e), "{e:#}");
                    let w = e.downcast_ref::<IndexWait>().expect("which index waits");
                    assert_eq!(w.holder, "the transaction of pid 4711, open for 312 s");
                    self.now += LOCK_WAIT;
                    let (_, began) = self.waits.waited("pg", &w.want, LOCK_WAIT, self.now);
                    self.begun += usize::from(began);
                    self.built.push(w.want.name.clone());
                }
            }
            (self.server.sent(), over, done)
        }
    }

    /// A view of two visible columns an index can be declared on.
    fn cols() -> crate::mv::Layout {
        let col = |name: &str| crate::mv::MvCol {
            name: name.to_string(),
            src_name: name.to_string(),
            column_type: "int".to_string(),
            data_type: "int".to_string(),
            charset: None,
            collation: None,
            nullable: false,
        };
        crate::mv::Layout {
            cols: vec![col("a"), col("b")],
            n_visible: 2,
            ..layout()
        }
    }

    /// #807: a transaction that keeps its snapshot for a day costs the doubling schedule, not a
    /// build a minute (a constant pause of two seconds makes it 1394 builds).
    #[tokio::test]
    async fn a_snapshot_open_for_a_day_costs_the_doubling_schedule() {
        let mut p = Passes::new(&[("i_a", "a")]);
        let t0 = p.now;
        let mut at = Vec::new();
        while p.now - t0 < Duration::from_secs(24 * 3600) {
            let start = (p.now - t0).as_secs();
            let (sent, over, done) = p.pass().await;
            assert!(over.is_empty() && !done, "nothing converges meanwhile");
            if !sent.is_empty() {
                assert_eq!(
                    sent,
                    ["C i_a", "D i_a"],
                    "one build, and its leftover goes at once"
                );
                at.push(start);
            }
        }
        // 60 s of waiting, then 1, 2, 4, 8, 16 and from there 30 minutes of pause.
        assert_eq!(at[..8], [0, 120, 300, 600, 1140, 2160, 4020, 5880]);
        assert!(at[6..].windows(2).all(|w| w[1] - w[0] == 1860), "{at:?}");
        assert_eq!(at.len(), 51, "builds in a day");
        assert_eq!(p.begun, 1, "one episode, one WARN");

        // The transaction ends: the next attempt builds the index, and the episode is over.
        p.server.open.store(false, Ordering::Relaxed);
        let before = p.now;
        let (mut sent, mut over, mut done) = p.pass().await;
        if sent.is_empty() {
            (sent, over, done) = p.pass().await;
        }
        assert!(
            done && p.now - before <= WAIT_PAUSE_MAX,
            "{:?}",
            p.now - before
        );
        assert_eq!(sent, ["C i_a"]);
        assert_eq!((over.len(), over[0].attempts), (1, 51));
        assert!(p.waits.0.is_empty(), "and the next wait starts over");
    }

    /// The pause is the index's own: another index of the view, a changed declaration and one that is
    /// gone are not held back by it.
    #[tokio::test]
    async fn only_the_index_that_waited_is_paused() {
        let mut p = Passes::new(&[("i_a", "a")]);
        assert_eq!(p.pass().await.0, ["C i_a", "D i_a"]);
        // Another index, declared meanwhile: attempted, with an episode of its own.
        p.declare(&[("i_a", "a"), ("i_b", "b")]);
        assert_eq!(p.pass().await.0, ["C i_b", "D i_b"]);
        assert_eq!(p.begun, 2);
        // The same name over another column is another index.
        p.declare(&[("i_a", "b"), ("i_b", "b")]);
        assert_eq!(p.pass().await.0, ["C i_a", "D i_a"]);
        assert_eq!(p.begun, 3);
        assert_eq!(p.waits.0.len(), 2, "one episode per name");
        // The other one's pause has ended by now, and its next is twice as long.
        assert_eq!(p.pass().await.0, ["C i_b", "D i_b"]);
        assert_eq!(p.begun, 3);
        // One that nobody declares any more has no episode left.
        p.declare(&[("i_b", "b")]);
        let (sent, over, _) = p.pass().await;
        assert!(sent.is_empty(), "{sent:?}");
        assert_eq!(over.len(), 1);
        assert_eq!(over[0].want.name, "i_a");
    }

    /// A transaction that has read the view's table holds back the drop of the leftover too: the
    /// index is built once, its drop follows the same schedule, and a declaration removed meanwhile
    /// has its leftover dropped at once, whatever the pause says.
    #[tokio::test]
    async fn a_leftover_that_cannot_be_dropped_is_not_built_again() {
        let mut p = Passes::new(&[("i_a", "a")]);
        p.server.read_table.store(true, Ordering::Relaxed);
        assert_eq!(p.pass().await.0, ["C i_a", "D i_a"]);
        for _ in 0..4 {
            assert!(p.pass().await.0.is_empty(), "paused");
            assert_eq!(p.pass().await.0, ["D i_a"], "the first half of the attempt");
        }
        assert_eq!(p.begun, 1);
        p.declare(&[]);
        p.server.open.store(false, Ordering::Relaxed);
        let (sent, _, done) = p.pass().await;
        assert_eq!(sent, ["D i_a"]);
        assert!(done && p.server.have.lock().unwrap().is_empty());
    }
}
