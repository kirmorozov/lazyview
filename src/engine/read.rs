//! the read endpoint: the barrier, the position a read must see, and the lookups a refresh asks it.
use crate::accumulate::{
    self, KeySet, MarkSet, NamePendingSet, RebuildReason, UnitChunk, UnitSet, ViewDirty,
};
use crate::analyze::ViewPlan;
use crate::binlog::{self, Flavor, Position};
use crate::datum::{Datum, Key};
use crate::engine::connect::{server_code, server_gone, ReadTimedOut, SourceConnection};
use crate::engine::stream::{name_chunk_per, MAX_FILTER_PARAMS};
use crate::engine::Version;
use crate::engine::*;
use crate::lookback::{add_shared_ids, HeldImages, HeldKey, HopAnswers, HopServe, Lookback};
use crate::meta::SOURCE_TARGET;
use crate::metrics::Metrics;
use crate::mv::Layout;
use crate::source;
use crate::target;
use anyhow::{anyhow, bail, Result};
use mysql_async::{Conn, Value};
use std::collections::BTreeMap;
use tracing::{debug, info, warn};

impl ReadRole {
    /// The bound in whole seconds, rounded up, floor 1: the wait's own timeout argument.
    pub(super) fn ceil_s(&self) -> u64 {
        self.bound_ms.div_ceil(1000).max(1)
    }
}

/// The operator's setting that turns the read endpoint on, as every refusal text names it. The
/// flavor files (`src/source/{mysql,maria}.rs`) name no setting of their own: the host hands this
/// name to `source::read_preflight` — one setter, so another host of those files names its own
/// setting instead of lazyview's.
pub(super) const READ_SETTING: &str = "LAZYVIEW_READ_DSN";

/// The allowance, in ms, added to the operator's batch bound ([`READ_SETTING`] /
/// `LAZYVIEW_READ_MAX_LAG_MS`) for one lookup statement on the read endpoint: the statement's own
/// bound is that sum, and the allowance is what the cancel of a blocked statement costs (a fresh
/// session to the reader, `KILL QUERY`, and the blocked statement's return). MEASURED, not guessed
/// — see the runs cited in `tests/read_endpoint.rs`:
/// `read_endpoint_gr_secondary_never_stale_and_guard_is_bounded` prints the healthy guarded read's
/// maximum at convergence and how long the run's read stayed refused with the secondary's applier
/// held (the statement the cancel has to free), and `read_endpoint_blocked_lookup_is_cancelled_at_
/// the_deadline` prints the cancel's own round trip.
pub(super) const READ_KILL_ALLOWANCE_MS: u64 = 1000;

/// The wait target of one read batch (PR G §3): the executed GTID set, falling back to the
/// last transaction read (the single-stream floor). `None` — no wait at all — when there is no
/// read endpoint (today: the flush's own `fence()` is the only wait and it never runs here) or
/// nothing has been consumed yet (a build started before the stream carries no position it
/// could be late for). Pure, so "unset ⇒ no barrier call" is unit-testable.
pub(super) fn read_wait_target<'a>(
    read_role: bool,
    executed: Option<&'a str>,
    last_gtid: Option<&'a str>,
) -> Option<&'a str> {
    if !read_role {
        return None;
    }
    executed
        .filter(|t| !t.is_empty())
        .or_else(|| last_gtid.filter(|t| !t.is_empty()))
}

/// The bounded set text of an error (PR G §5: "the needed position (set text, bounded)").
pub(super) fn bounded_set_text(t: &str) -> &str {
    if t.len() <= 256 {
        return t;
    }
    let mut end = 256;
    while !t.is_char_boundary(end) {
        end -= 1;
    }
    &t[..end]
}

/// The read endpoint answered its wait without reaching the needed position. The marker is the
/// source of the operator-facing lag error, so classification is by type without changing the
/// exact message existing callers and tests already assert.
#[derive(Debug)]
pub(super) struct ReadPositionRefused(String);

impl std::fmt::Display for ReadPositionRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ReadPositionRefused {}

/// The read error of PR G §5: the endpoint, the position (bounded), the bound, the operator's
/// path; the view keeps its current state and the supervisor retries. Pure, so the table of
/// these texts is unit-tested.
pub(super) fn lag_error(endpoint: &str, target: &str, bound_ms: u64) -> anyhow::Error {
    let message = format!(
        "the read endpoint {endpoint} did not reach the stream position within the {bound_ms} \
         ms bound (LAZYVIEW_READ_MAX_LAG_MS); needed: {}{} — the view keeps serving its current \
         state; check the applier (`SHOW REPLICA STATUS` on {endpoint}) or unset \
         LAZYVIEW_READ_DSN",
        bounded_set_text(target),
        if target.len() > 256 {
            " […truncated]"
        } else {
            ""
        }
    );
    anyhow::Error::new(ReadPositionRefused(message))
}

/// Whether an error chain contains the read endpoint's typed position refusal.
pub(super) fn is_read_position_refused(e: &anyhow::Error) -> bool {
    !server_gone(e)
        && e.chain()
            .any(|c| c.downcast_ref::<ReadPositionRefused>().is_some())
}

/// The result of recording one completed position ask. `first_warn` is true only for the first
/// refusal of a streak; `recovery` reports the previous streak after an answer.
pub(super) struct ReadAsk {
    pub(super) first_warn: bool,
    pub(super) recovery: Option<(u64, std::time::Duration)>,
}

/// Records one completed position ask. A transient connection failure is left to the connection
/// retry policy and does not move the gauge. The first refusal of a streak is its one WARN; later
/// refusals are DEBUG; an answer is one recovery INFO.
pub(super) fn note_read_ask<T>(
    streak: &crate::metrics::ReadEndpointRefusals,
    result: &Result<T>,
) -> ReadAsk {
    match result {
        Ok(_) => ReadAsk {
            first_warn: false,
            recovery: streak.answered(),
        },
        Err(e) if is_read_position_refused(e) => ReadAsk {
            first_warn: streak.refused(),
            recovery: None,
        },
        Err(_) => ReadAsk {
            first_warn: false,
            recovery: None,
        },
    }
}

/// The one statement of a read batch: the flavor's timed GTID wait (server-side wait, never a
/// client loop) capped at the operator's bound. Any answer but "executed" is the §5 error,
/// with the server's own words when it spoke. One round trip per batch on a connection that
/// issues the batch's SELECTs anyway; nothing per binlog event.
///
/// A wsrep (Galera) member is the exception, and `wsrep` says so: `MASTER_GTID_WAIT` asks a
/// *replica's* applier to reach a position, and a member has none — every committed writeset reaches
/// it through the provider, and the transactions land in its own `gtid_binlog_state`. Asked about a
/// position a member demonstrably holds, the function answers "no" and keeps answering it: the
/// galera lane refused the same position 152 times, wrote 76 refresh errors and never built the
/// target, while writer and reader reported the identical `gtid_binlog_state`. So on a member the
/// fence is the two things that do mean something there: the provider's session-causal guard, which
/// [`crate::source::init_read_session`] put on this connection, and one coverage question against
/// the member's own state — the same one statement the refused wait cost. A member that does not
/// have the position yet is refused with the §5 error like any lagging reader: never a stale read,
/// and the batch retries after its window.
pub(super) async fn wait_for_read_position(
    conn: &mut Conn,
    flavor: Flavor,
    wsrep: bool,
    target: &str,
    ceil_s: u64,
    endpoint: &str,
    bound_ms: u64,
) -> Result<()> {
    if wsrep {
        return match source::maria::gtid_covers(conn, Some(target)).await {
            Ok(true) => Ok(()),
            Ok(false) => Err(lag_error(endpoint, target, bound_ms).context(
                "the member's own gtid_binlog_state does not hold the position yet (a wsrep node \
                 is caught up by its provider, not by a replica applier: check the member with \
                 `SHOW STATUS LIKE 'wsrep_last_committed'` and the writer's own binlog)",
            )),
            Err(e) if server_gone(&e) => Err(e),
            Err(e) => Err(lag_error(endpoint, target, bound_ms).context(e)),
        };
    }
    // One question, asked of the flavor: `WAIT_FOR_EXECUTED_GTID_SET` with this operator cap on the
    // MySQL family (Percona's is MySQL's, reached through `percona.rs`), MariaDB's own wait on
    // MariaDB, and a refusal on the family that has no set to wait on (S4f: the statements are the
    // flavor modules', the engine holds no per-product table of them).
    let r = source::gtid_wait(conn, flavor, target, ceil_s).await;
    match r {
        Ok(Some(Some(0))) => Ok(()),
        Ok(Some(Some(n))) => Err(lag_error(endpoint, target, bound_ms).context(format!(
            "the wait timed out at {ceil_s} s (the server answered {n})"
        ))),
        Ok(_) => Err(lag_error(endpoint, target, bound_ms)
            .context("the wait answered NULL (GTID state unreadable on the read endpoint)")),
        Err(e) if server_gone(&e) => Err(e),
        Err(e) => Err(lag_error(endpoint, target, bound_ms).context(e)),
    }
}

impl Engine {
    /// The read endpoint's batch wait on this connection (PR G §3): `Ok(())` lets the batch's
    /// reads run; `Err` is the §5 error (endpoint, bounded position, bound, operator's path) —
    /// the caller fails the attempt, never reads stale, never rebuilds. No-op with no read
    /// endpoint: zero statements **and zero allocations** — the run's own `read_role` answer is
    /// asked before the set is rendered, so the default deployment pays neither the walk of the
    /// consumed set nor its `String` per flush (see `ExecutedRenders::wait_text`); with one, the
    /// text is the flush's cached render, borrowed into one prepared statement by the wait itself.
    pub(super) async fn read_barrier(&mut self) -> Result<()> {
        self.read_wait_on().await
    }

    /// One timed wait on the read connection for the executed position, falling back to the last
    /// transaction read. The transient heal rides the engine's policy (`heal_src`), as the writer
    /// fence's does. The target is selected here so the cached GTID text remains borrowed until the
    /// driver makes its one owned parameter copy.
    ///
    /// Cost per read item while a read endpoint is configured: the wait text is the cache's
    /// borrowed render — O(1) when the set has not changed since the last item, and one bounded
    /// walk of the changed set otherwise (bound and frequency: `ExecutedRenders::wait_text`). The
    /// walk is capped at `meta::MAX_CURSOR_BYTES` of cursor-form work: MySQL output bytes, or
    /// MariaDB interval-form tokens while finding each high water mark. PR #956's non-empty
    /// invariant excludes empty entries, but does not bound an unsaved set by itself; an over-bound
    /// current set returns an error and latches it, so later items do not walk or allocate again.
    /// Then one bounded server wait, whose driver makes the one owned copy of that borrowed text
    /// (mysql_common binds a `&str` as `Value::Bytes`, a `Vec<u8>`: the rendered bytes the statement
    /// carries anyway, ≤ the same bound); then one lock + counter update. The wait is at most
    /// `bound_ms`; the endpoint itself is borrowed from `ReadRole`, never cloned. Held turns return
    /// before that update, send no statement and copy no text; error formatting and the hold's
    /// position `String` are confined to error paths. This runs through the flush fence.
    pub(super) async fn read_wait_on(&mut self) -> Result<()> {
        let ask = self.read_role.is_some();
        let target = {
            let executed = self
                .executed_renders
                .wait_text(ask, self.flavor, &self.executed, self.gtid_seed_unproven)
                .map_err(|e| anyhow!(e))?;
            read_wait_target(ask, executed, self.last_gtid.as_deref())
        };
        let Some(target) = target else {
            return Ok(());
        };
        // One ask per position per batch window. A wait that comes back failed for this same
        // position cannot be answered sooner by asking again: the reader has not applied more in
        // the meantime. A *timeout* costs the bound's worth of server time anyway, but a server
        // that refuses the question (a GTID list it cannot parse, a lost privilege, a member that
        // left the group) answers in microseconds, and the flush loop turns on a sub-millisecond
        // cadence: one stalled MariaDB run measured 680 statements and WARN lines a second for a
        // position that had no chance. `read_asked` says whether this turn sent anything, so the
        // caller logs one WARN per window instead of one per turn.
        if let Some((held, until)) = &self.read_hold {
            if held == target {
                let now = Instant::now();
                if now >= *until {
                    // The window is over: the reader has had it to apply in, so the question is
                    // worth asking again — and it has to be asked, or a position refused once is
                    // never asked a second time and the run stalls in front of a reader that
                    // caught up long ago.
                    self.read_hold = None;
                } else {
                    self.read_asked = false;
                    let role = self
                        .read_role
                        .as_ref()
                        .expect("read barrier asked without a read endpoint");
                    let e = Err(
                        lag_error(&role.bound.endpoint, target, role.bound_ms).context(
                            "its wait failed less than one batch window ago (no statement sent)",
                        ),
                    );
                    // The caller retries a failed attempt at once, and a turn that asks nothing
                    // returns in microseconds: held turns have to cost the window they stand in
                    // for, or the loop turns over a position that cannot be answered at a
                    // sub-millisecond cadence (one stalled run: 319,127 lines and no statement in
                    // 400 s). A waited ask costs the bound the same way; it costs the server too.
                    tokio::time::sleep(until.saturating_duration_since(now)).await;
                    return e;
                }
            }
        }
        let (endpoint, ceil_s, bound_ms, wsrep) = {
            let rr = self
                .read_role
                .as_ref()
                .expect("read barrier asked without a read endpoint");
            (&rr.bound.endpoint, rr.ceil_s(), rr.bound_ms, rr.wsrep)
        };
        self.metrics.beat();
        let flavor = self.flavor;
        self.read_asked = true;
        let r = self
            .src
            .wait_for_read_position(flavor, wsrep, target, ceil_s, endpoint, bound_ms)
            .await;
        if let Some(rr) = self.read_role.as_ref() {
            let asked = note_read_ask(&rr.refused, &r);
            match &r {
                Err(e) if asked.first_warn => {
                    warn!(
                        endpoint = %endpoint,
                        "read endpoint not caught up; lazyview keeps serving its current state and retries the read instead of stopping or rebuilding: {e:#}"
                    );
                }
                Err(e) => {
                    debug!("read endpoint not caught up: {e:#}");
                }
                Ok(_) => {}
            }
            if let Some((count, elapsed)) = asked.recovery {
                info!(
                    endpoint = %endpoint,
                    refused = count,
                    elapsed_ms = elapsed.as_millis() as u64,
                    "the read endpoint answered again after a refusal streak; the view keeps serving its current state until the read can proceed"
                );
            }
        }
        let id = match r {
            Ok(id) => {
                self.read_hold = None;
                id
            }
            Err(e) => {
                // Held for one batch window (see the entry of this method): the same question,
                // asked sooner, gets the same answer. A transient failure is not held — healing
                // the pool may genuinely change the answer (another node of the endpoint, the
                // server back up), so that one is asked again on the next turn.
                if !binlog::is_transient(&e) {
                    self.read_hold =
                        Some((target.to_string(), Instant::now() + self.cfg.batch_window));
                }
                return Err(e);
            }
        };
        // The statements this connection runs next are bounded by the cancel, and the cancel has to
        // name this session: its id comes from here, on a round trip the batch takes anyway (never
        // an extra one per lookup).
        if let Some(rr) = self.read_role.as_mut() {
            rr.read_id = Some(id);
        }
        Ok(())
    }

    /// One statement of a batch on the read connection, bounded by a cancel — the engine's use of
    /// the one bounded path, [`ReadBound::run`] (see there for the whole rule: bound, `KILL QUERY`,
    /// the §5 error, and why the server-side timeouts are not it). The supervisor's chunked
    /// source reads and its vanished existence read ride the same [`ReadBound`] (`Run::read_on`);
    /// a timeout cancels the blocked session either way.
    ///
    /// The bound covers whatever the statement is: a lookup of the rows a changed key touches
    /// ([`Self::read_lookup`]) and a hop lookup the dedup cache resolves
    /// ([`crate::exec::Dedup::hop_statements`], whose SQL this runs on the connection that owns
    /// the session id). Both were once separate shapes, the hop read going straight to
    /// `mv::exec_source` with no bound at all: on a reader whose table a lock held, that statement
    /// never answered, the batch never failed, and the flush stood there with the whole instance
    /// behind it (the read endpoint's own cancel test, red on both async lanes at first).
    ///
    /// Without a read endpoint this is exactly `mv::exec_source` as before: the writer's own
    /// timing fallbacks stand and no timer is built (the owner's rule — no cost where nothing was
    /// asked for). On the read endpoint the cost is one `tokio::time::timeout` per statement, a
    /// path that already builds the statement and its parameters; nothing per binlog event.
    pub(super) async fn read_statement<T>(
        &mut self,
        what: impl AsyncFnOnce(&mut SourceConnection) -> Result<T>,
    ) -> Result<T> {
        let Some(rr) = self.read_role.as_ref() else {
            // The writer, exactly as before this PR: one round trip, no timer built, nothing
            // allocated (the owner's rule — no cost where nothing was asked for).
            return self.src.run(what).await;
        };
        // The blocked session's id is the one the last batch wait saw on this connection (see
        // [`Engine::read_wait_on`]); a statement that runs before any wait has no id to name, and
        // the bound's error says its session was dropped instead (as before).
        let (bound, metrics, id) = (rr.bound.clone(), self.metrics.clone(), rr.read_id);
        let r = bound.run(&metrics, id, self.src.run(what)).await;
        if r.as_ref().is_err_and(|e| e.is::<ReadTimedOut>()) {
            // The statement was cancelled on the read server; the connection it ran on carries an
            // unread answer (a dropped query future is not cancellation-safe), so the role's one
            // reconnect path replaces it — never reused (see [`SourceConn`]).
            self.heal_src().await;
        }
        r
    }

    /// One lookup statement of a flush, on the read connection, bounded by a cancel (see
    /// [`Self::read_statement`] for the bound and what a timeout costs).
    pub(super) async fn read_lookup(
        &mut self,
        sql: String,
        params: Vec<Value>,
    ) -> Result<Vec<Vec<Value>>> {
        let fresh = self.caps.fresh_snapshot;
        self.read_statement(async |c| c.exec_source(sql, params, fresh).await)
            .await
    }

    /// Resolves the buffered row images to units.
    ///
    /// * A table with a lineage key: the materialized rows on `table` (held by `targets`) that
    ///   contain one of its changed rows, by an index lookup on the primary key (the old rows),
    ///   plus the current rows that contain them (the new rows).
    /// * Other lookup tables: their images replace the table and are joined with the current
    ///   state of the others. With one such table that is exact (a partner row that changed too
    ///   is traced through its own change). With several, an old row may only have joined old
    ///   rows of the others: `recent` (see [`Lookback`]) gives the combinations to look up,
    ///   with images remembered from earlier flushes; `since` is the replay position of the
    ///   oldest change in `images`.
    ///
    /// However many tables, combinations or statements that takes, they run one after the other
    /// (owner rule: a lookup over its limits is chunked, never a rebuild).
    pub(super) async fn lookups(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        images: &[KeySet],
        (targets, table): (&[String], &str),
        (recent, since): (&mut Lookback, Option<&Position>),
        units: &mut UnitSet,
    ) -> Result<()> {
        let boundary = self.boundary.to_position();
        lookups(
            self, plan, layout, images, targets, table, recent, since, units, &boundary,
        )
        .await
    }

    /// C-01 (#7): computes the values the feed could not read from its images (see
    /// `ViewDirty::derive`): per derivation site, ONE `SELECT <targets> FROM (SELECT ? AS b ...
    /// UNION ALL ...)` per chunk of buffered rows ([`accumulate::Derivation`]), reading no table.
    /// The computed units join `dirty.units` and the computed images `dirty.images`, which the
    /// lookups then resolve as any other — so the refresh stays keyed, with no whole-view read.
    /// A chunk's rows leave the buffer only once its values are in, so a retry after a failure
    /// computes what is left, and what was added is exact either way. A site setup would have
    /// refused (`accumulate::derive_refusal`; reachable only after an ALTER under the live view)
    /// takes the streamed rebuild, with a WARN, instead.
    pub(super) async fn derive_pending(
        &mut self,
        plan: &ViewPlan,
        dirty: &mut ViewDirty,
    ) -> Result<()> {
        derive_pending(self, plan, dirty).await
    }

    /// Units of pinned cascade children whose parent key changed (see `ViewDirty::marks`):
    /// the materialized units a presence column marks for the parent's old key, and the current
    /// units holding rows with a new key (a key update into a pinned value).
    #[allow(clippy::type_complexity)] // presence_lookups: marks and holds are ordinal/Datum slices; keep both sides explicit.
    pub(super) async fn presence_lookups(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        (marks, holds): (&MarkSet, &MarkSet),
        (targets, table): (&[String], &str),
        units: &mut UnitSet,
    ) -> Result<()> {
        presence_lookups(self, plan, layout, (marks, holds), (targets, table), units).await
    }

    /// Units of mapped cascade children that vanished in a gap window and the route can name (see
    /// `ViewDirty::name_pending`). Groups the pending old keys by route and does ONE chunked
    /// `SELECT DISTINCT <units> ... WHERE <name_cols> IN (<all old keys>)` of the materialized
    /// table per (view, route) per flush — not one read per key — bounded by params/bytes like the
    /// key lookups. The read is served by an index: the analyzer only sets `name_cols` when the FK
    /// columns are a leading prefix of the view's row key (the `_lv_row` / PRIMARY index), so it is
    /// an index range, never a full scan of the materialized table (which would cost more than the
    /// whole-view refresh it replaces).
    pub(super) async fn name_lookups(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        pending: &NamePendingSet,
        (targets, table): (&[String], &str),
        units: &mut UnitSet,
    ) -> Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        let metrics = self.metrics.clone();
        name_lookups(
            self,
            &metrics,
            plan,
            layout,
            pending,
            (targets, table),
            units,
        )
        .await
    }

    // There is no lineage or combination lookup method on this type: the shared `lookups` above
    // drives `lineage_lookup` and `lookup` (both on this same type as `Reads`), so a refresh
    // asks for its units once instead of statement by statement.

    /// Runs a read of the materialized table (see [`target::Conn::read_materialized`]) on the
    /// first target of `targets` that answers, `source` first (they hold the same rows). Each
    /// family renders the statement for its own target: the same read, no MySQL-only path
    /// (M-02). Each bounded batch is handed to `sink` before the next statement; no whole
    /// result is collected here.
    ///
    /// Inside the replay window of a resumed run (`replay_until`, #393) the targets may NOT hold
    /// the same rows: a flush that wrote `source` and then lost the process before `t1` was
    /// written is replayed with `source` already past the change, so `source` alone no longer
    /// names the units `t1` still owes (a deleted row reached through a lineage alias: no source
    /// row holds it, and only `t1`'s materialized rows still do). There every target in
    /// `targets` is read and the rows are put together — the units are a set, so a row two
    /// targets hold counts once. A target that does not answer is remembered in
    /// `unread` (its refresh owes it the whole view); one that answers with a server error
    /// fails the read as before. The extra reads are the window's alone: one per target per
    /// chunk of a lookup, after a restart, never per binlog event.
    ///
    /// The same holds for one target alone, from its return to the flush until the flush has read
    /// past its own last source read ([`OwnRead`], #811): the others answer for each other, and that
    /// one is read as well. If it does not answer, whatever the reason, the others go on without it
    /// and its refresh owes it what was looked up. Cost: one read more per such target per chunk of a
    /// lookup, for the flush or two its window lasts.
    pub(super) async fn read_materialized(
        &mut self,
        targets: &[String],
        table: &str,
        layout: &Layout,
        filter: target::MvFilter<'_>,
        sink: &mut target::MaterializedSink<'_>,
    ) -> Result<usize> {
        // A live version's table only: a new version's shadow table was built by this run on
        // every target, so its targets cannot have been left apart.
        let every = self.replay_live(table).is_some();
        let alone = self.live_with_own_reads(table);
        let alone = |t: &String| every || alone.is_some_and(|l| l.own_reads.contains_key(t));
        // Those that answer for each other first, `source` before the others.
        let mut order: Vec<(bool, bool, &String)> = targets
            .iter()
            .map(|t| (alone(t), *t != SOURCE_TARGET, t))
            .collect();
        order.sort_by_key(|&(alone, far, _)| (alone, far));
        let mut total = 0usize;
        let mut last = None;
        // Whether one of those that answer for each other has.
        let mut answered = false;
        let mut answered_any = false;
        let metrics = self.metrics.clone();
        let batch_size = self.cfg.query_chunk;
        for &(alone, _, t) in &order {
            if answered && !alone {
                continue;
            }
            if alone && !every && self.sup.as_ref().is_some_and(|s| s.target_lost(t)) {
                self.note_unread(table, t);
                last = Some(anyhow!(
                    "target {t} has not answered since a write to it was lost"
                ));
                continue;
            }
            let ts = self.targets[t.as_str()].schema.clone();
            let timeout = self.cfg.target_timeout;
            let mut dialled = self.targets[t.as_str()].conn.is_none();
            let mut handed = false;
            let r = loop {
                let r = match self.target_conn(t).await {
                    Ok(c) => {
                        let mut target_sink = |batch: UnitSet| {
                            handed = true;
                            sink(batch)
                        };
                        match tokio::time::timeout(
                            timeout,
                            c.read_materialized(
                                &ts,
                                table,
                                layout,
                                filter,
                                batch_size,
                                &metrics,
                                &mut target_sink,
                            ),
                        )
                        .await
                        {
                            Ok(r) => r,
                            Err(_) => Err(anyhow!("timed out after {timeout:?}")),
                        }
                    }
                    Err(e) => Err(e),
                };
                // What cut the target's writes cut this session too, before the target came back:
                // dialled anew once, because no other target can answer for this one.
                let cut = alone && !dialled && r.as_ref().is_err_and(supervisor::is_conn_lost);
                // A partial answer cannot be retried on a fresh session: its earlier batches are
                // already in the caller's sink. Return the error instead of reading the target a
                // second time and handing duplicate units to the lookup.
                if handed || !cut {
                    break r;
                }
                self.targets.get_mut(t.as_str()).unwrap().conn = None;
                dialled = true;
            };
            match r {
                Ok(n) => {
                    total += n;
                    answered_any = true;
                    answered |= !alone;
                }
                Err(e) if handed => {
                    // A fallback target cannot undo batches already delivered from this one. Fail
                    // the lookup rather than combine a partial target with another target's rows.
                    // The MySQL cursor may still own the session, so never reuse it after an error.
                    self.targets.get_mut(t.as_str()).unwrap().conn = None;
                    return Err(e.context(format!("reading the materialized table on target {t}")));
                }
                Err(e)
                    if (every || !alone)
                        && server_code(&e).is_some()
                        && !binlog::is_transient(&e) =>
                {
                    return Err(e.context(format!("reading the materialized table on target {t}")))
                }
                Err(e) => {
                    // Unreachable or timed out: the next target holds the same rows, unless this
                    // target's rows are its own to answer.
                    self.targets.get_mut(t.as_str()).unwrap().conn = None;
                    if alone {
                        self.note_unread(table, t);
                    }
                    last = Some(e);
                }
            }
        }
        // Only targets that answer for themselves did: none of the others was asked for its rows.
        if answered_any && !answered {
            for &(_, _, t) in order.iter().filter(|(alone, ..)| !alone) {
                self.note_unread(table, t);
            }
        }
        if !answered_any {
            return Err(last
                .unwrap_or_else(|| anyhow!("no target"))
                .context("reading the materialized table: no target answered"));
        }
        Ok(total)
    }

    /// The targets a refresh of `table` reads the materialized rows of (#393): the ones it writes,
    /// and — inside the replay window only — every other target of the live version that is
    /// behind and still owed keys. A target behind resolves nothing of its own while the window
    /// is closed: the targets that are written hold the rows it is owed through (it was handed
    /// every unit of every refresh it missed, `hand_kept_keys`), unless each of them answers for its
    /// own rows only ([`Version::left_unanswered`], #910). In the window it may hold rows
    /// no target written now holds, so it is asked too. One owed the whole view, or released,
    /// has nothing to answer for. `None` (the usual case): read `targets`, no allocation.
    pub(super) fn replay_consult(&self, table: &str, targets: &[String]) -> Option<Vec<String>> {
        let l = self.replay_live(table)?;
        let extra = l.targets.iter().filter(|t| {
            !targets.contains(t) && !l.lag.get(t.as_str()).is_some_and(|g| g.all || g.shed)
        });
        let mut all = targets.to_vec();
        all.extend(extra.cloned());
        Some(all)
    }

    /// The live version whose table is `table`, while one of its targets answers for itself
    /// ([`OwnRead`]). Cost: one pass over the views per read of materialized rows, which is a round
    /// trip to a target; a view without such a target costs one emptiness check.
    fn live_with_own_reads(&self, table: &str) -> Option<&Version> {
        self.slots
            .iter()
            .filter_map(|s| s.live.as_ref())
            .find(|l| !l.own_reads.is_empty() && l.name == table)
    }

    /// Target `t` did not answer for its own rows of `table` (`unread`).
    fn note_unread(&mut self, table: &str, t: &str) {
        if !self.unread.iter().any(|(v, x)| v == table && x == t) {
            self.unread.push((table.to_string(), t.to_string()));
        }
    }

    /// The live version whose table is `table`, while the replay window of a resumed run is open
    /// (#393); `None` outside it at the cost of one branch. In the window: one scan of the slots
    /// per read of the materialized rows.
    pub(super) fn replay_live(&self, table: &str) -> Option<&Version> {
        self.replay_until.as_ref()?;
        self.slots
            .iter()
            .filter_map(|s| s.live.as_ref())
            .find(|l| l.name == table)
    }

    /// The targets of this refresh of `table` that did not answer a materialized read only they
    /// could answer (#393, #811), as targets the refresh failed on before writing: it writes them
    /// nothing, [`Self::note_refresh`] owes them what they missed, and each target's own retry takes
    /// over as for a lost write (#785). Empty while every target holds the same rows.
    pub(super) fn unread_failed(
        &self,
        table: &str,
        targets: &[String],
    ) -> Vec<(String, anyhow::Error)> {
        let replayed = self.replay_live(table).is_some();
        self.unread
            .iter()
            .filter(|(v, t)| v == table && targets.contains(t))
            .map(|(_, t)| {
                let e = anyhow!(
                    "target {t}: its rows of `{table}` did not answer, and other targets may not \
                     hold the same ones; it is written nothing now and is owed what it missed"
                );
                // Inside the replay window it is owed the whole view, which is a build and no retry.
                let e = match replayed {
                    true => e,
                    false => e.context(supervisor::TargetLost),
                };
                (t.clone(), e)
            })
            .collect()
    }

    /// Forgets which targets of `table` did not answer an earlier attempt of its refresh: an
    /// attempt that failed before [`Self::note_refresh`] leaves them, and only the attempt about to
    /// read decides what a target owes (#393).
    pub(super) fn forget_unread(&mut self, table: &str) {
        if !self.unread.is_empty() {
            self.unread.retain(|(v, _)| v != table);
        }
    }

    /// Takes the targets of `table` that did not answer a materialized read only they could answer
    /// (`unread`, #393, #811).
    pub(super) fn take_unread(&mut self, table: &str) -> Vec<String> {
        if self.unread.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        self.unread.retain(|(v, t)| {
            if v == table {
                out.push(t.clone());
                false
            } else {
                true
            }
        });
        out
    }
}

/// One statement's rows, answered on the session a [`Reads`] implementation holds: each row its
/// values in statement order, the neutral rows both source families answer (E3b). The futures
/// borrow `self` (both implementors keep their session behind `&mut self`), so they are handed
/// out pinned; `Reads` is used generically, never as `dyn`.
pub(super) type RowsFut<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<Vec<Value>>>> + Send + 'a>>;

/// A source statement consumed row by row, without collecting its result set.
pub(super) type SourceRowsFut<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>;

/// The driver-row count of a materialized read whose bounded batches went to its sink.
pub(super) type MvFut<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<usize>> + Send + 'a>>;

/// The binlog position that contains everything a run could have read (see [`Reads::snapshot`]).
pub(super) type PosFut<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Position>> + Send + 'a>>;

/// The sessions a lookup run reads through, so that each lookup algorithm of the engine exists
/// once: [`lookups`], [`derive_pending`], [`presence_lookups`], [`name_lookups`],
/// [`lineage_lookup`] and [`lookup`] are written against this trait, and two types answer it.
///
/// [`Engine`] answers from its own source session and from the live targets of the view, inside a
/// resumed run's replay window where one target's answer is not the truth (#393: every target is
/// read and the rows are put together). `catchup::BufferedCtx` answers from the sessions of its
/// own run and from the version's SHADOW table, which no window can cover (`mv_read` there names
/// the two engine rules that make that so, and refuses the read if they ever stop holding).
///
/// Those answers — whose session, which table, and what a query is charged to — are the whole of
/// what legitimately differs between the two. The statements, the chunking, the odometer and what
/// an answer means are shared, on purpose: the two copies of this code drifted once (the target
/// settings of #601), and a lookup that read differently on the two paths would be a refresh and
/// a catch-up giving different answers for the same data.
pub(super) trait Reads {
    /// The layout's unit rows of `table`, read from the targets of `targets` under `filter`. Each
    /// bounded batch goes to `sink` before the next batch is requested; the answer is only the
    /// driver-row count. All arguments share one lifetime: the caller awaits the future before any
    /// of them is gone. Beat by the loop, as [`Reads::source`] is.
    fn mv_read<'a>(
        &'a mut self,
        layout: &'a Layout,
        targets: &'a [String],
        table: &'a str,
        filter: target::MvFilter<'a>,
        sink: &'a mut target::MaterializedSink<'a>,
    ) -> MvFut<'a>;
    /// One statement on a source session, counted as a lookup query of whoever runs it (and beat
    /// by the loop, which owns the liveness gauge — see [`Reads for Engine`]).
    fn source(&mut self, sql: String, params: Vec<Value>) -> RowsFut<'_>;
    /// One statement consumed row by row, without collecting its result set. Every reader must
    /// provide the stream; there is no buffered fallback that could retain a whole lookup answer.
    fn source_rows<'a>(
        &'a mut self,
        sql: String,
        params: Vec<Value>,
        on_row: &'a mut (dyn FnMut(Vec<Value>) + Send + 'a),
    ) -> SourceRowsFut<'a>;
    /// The binlog position every change the lookups above could see is in the binlog before.
    fn snapshot(&mut self) -> PosFut<'_>;
    /// The chunk bound of the lookup statements (`Config::query_chunk`).
    fn query_chunk(&self) -> usize;
    /// Whether this reader's lookbacks are marked when a hop's chain changes. Catch-up readers
    /// answer `false`: they neither keep nor serve hop answers.
    fn keeps_hop_answers(&self) -> bool {
        false
    }
}

impl Reads for Engine {
    /// The engine's materialized read, beat once per statement as [`Self::source`] is: every
    /// lookup that reads the view's own rows calls this once per chunk (`name_lookups` reads
    /// nothing else), so a flush with many of them against a slow target keeps the loop's gauge
    /// moving. `catchup::BufferedCtx`'s read does not beat, by the same rule.
    fn mv_read<'a>(
        &'a mut self,
        layout: &'a Layout,
        targets: &'a [String],
        table: &'a str,
        filter: target::MvFilter<'a>,
        sink: &'a mut target::MaterializedSink<'a>,
    ) -> MvFut<'a> {
        self.metrics.beat();
        Box::pin(self.read_materialized(targets, table, layout, filter, sink))
    }

    /// The engine's source session: the statement, the loop's beat, and the instance's counter.
    /// The beat belongs here rather than in the shared code because a task must not touch the
    /// liveness gauge the binlog loop owns (`Metrics::beat`'s own rule: a helper on its own
    /// session would keep `/livez` green over a loop that stopped).
    ///
    /// The statement runs through [`Engine::read_statement`], the same bounded, cancelled path
    /// every other post-wait read of the read endpoint takes (#589): without a read endpoint that
    /// is exactly `src.run(mv::exec_source)` as the shared code expects, and with one, a lookup
    /// the reader's applier or a lock holds answers at the operator's bound instead of standing
    /// in front of the flush forever.
    fn source(&mut self, sql: String, params: Vec<Value>) -> RowsFut<'_> {
        let metrics = self.metrics.clone();
        self.metrics.beat();
        Box::pin(async move {
            let rows = self.read_lookup(sql, params).await?;
            Metrics::add(&metrics.lookup_queries, 1);
            Ok(rows)
        })
    }

    /// Cost (guard R3): one source statement per call, with rows streamed to `on_row` and no
    /// result Vec. The callback does its per-row work; the lookup caller bounds its input chunk
    /// and retains only its own bounded state plus distinct units. The read endpoint's existing
    /// cancel bound covers the whole stream.
    fn source_rows<'a>(
        &'a mut self,
        sql: String,
        params: Vec<Value>,
        on_row: &'a mut (dyn FnMut(Vec<Value>) + Send + 'a),
    ) -> SourceRowsFut<'a> {
        let metrics = self.metrics.clone();
        self.metrics.beat();
        Box::pin(async move {
            let fresh = self.caps.fresh_snapshot;
            self.read_statement(async move |c| {
                c.exec_source_rows(sql, params, fresh, on_row).await
            })
            .await?;
            Metrics::add(&metrics.lookup_queries, 1);
            Ok(())
        })
    }

    fn snapshot(&mut self) -> PosFut<'_> {
        Box::pin(async move { self.src.current_position().await })
    }

    fn query_chunk(&self) -> usize {
        self.cfg.query_chunk
    }

    fn keeps_hop_answers(&self) -> bool {
        true
    }
}

/// The aliases whose changed rows are looked up by their images alone, joined with the other tables:
/// no unit, lineage or partial unit key names their units. With two or more of them the images of one
/// are looked up together with those of the others, and remembered for it ([`Lookback`]).
pub(super) fn plain_lookups(plan: &ViewPlan) -> impl Iterator<Item = usize> + '_ {
    (0..plan.aliases.len()).filter(|&a| {
        plan.aliases[a].direct_unit.is_none()
            && plan.lineage_of(a).is_none()
            && plan.partial_of(a).is_none()
    })
}

/// The lookups of one refresh (see [`Engine::lookups`]: when each kind is asked, and why the
/// materialized read is chunked and never a rebuild): the lineage lookups of the aliases that
/// have them, then the combinations of the plain aliases' images over the lookback, then the
/// bookkeeping that lets the next flush trust this one's snapshot.
#[allow(clippy::too_many_arguments)] // lookups: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(super) async fn lookups<R: Reads + ?Sized>(
    r: &mut R,
    plan: &ViewPlan,
    layout: &Layout,
    images: &[KeySet],
    targets: &[String],
    table: &str,
    recent: &mut Lookback,
    since: Option<&Position>,
    units: &mut UnitSet,
    boundary: &Position,
) -> Result<()> {
    let fresh = |a: usize| images.get(a).is_some_and(|s| !s.is_empty());
    let keeps = r.keeps_hop_answers();
    for a in (0..plan.aliases.len()).filter(|&a| fresh(a)) {
        if plan.lineage_of(a).is_some() {
            // Old rows always come from the materialized table. Current rows come from the
            // version's hop answers when one is kept, and from the source otherwise.
            let served = if keeps && recent.hop_answers(plan).hop(a).is_some() {
                hop_lookup(r, recent.hop_answers(plan), a, &images[a], units).await?
            } else {
                false
            };
            let current = !served;
            lineage_lookup(
                r,
                plan,
                layout,
                a,
                &images[a],
                (targets, table),
                current,
                units,
            )
            .await?;
        }
    }
    let plain: Vec<usize> = plain_lookups(plan).collect();
    if plain.len() < 2 {
        // One statement per fresh alias, and the single-alias path neither remembers nor prunes:
        // there is no combination whose visibility a snapshot would have to cover.
        for &a in plain.iter().filter(|&&a| fresh(a)) {
            let served = if keeps && recent.hop_answers(plan).hop(a).is_some() {
                hop_lookup(r, recent.hop_answers(plan), a, &images[a], units).await?
            } else {
                false
            };
            if !served {
                lookup(r, plan, &[(a, &images[a], &[][..])], units).await?;
            }
        }
        return Ok(());
    }
    let combos = recent.combinations(&plain, images);
    for set in combos.sets() {
        let parts: Vec<LookupInput<'_>> = match set.as_slice() {
            [a] => vec![(*a, &images[*a], &[][..])],
            _ => set
                .iter()
                .map(|&a| (a, &images[a], recent.held(a)))
                .collect(),
        };
        lookup(r, plan, &parts, units).await?;
    }
    if plain.iter().any(|&a| fresh(a)) {
        // Every change visible to the lookups above is in the binlog before this position.
        let until = r.snapshot().await?;
        let from = since.cloned().unwrap_or_else(|| boundary.clone());
        recent.remember(until, from, &plain, images);
    }
    recent.prune(boundary);
    Ok(())
}

/// Fill `chunk` with at most `per` keys from `it`, retaining its allocation between calls.
/// Returns `false` only when the iterator is exhausted.
///
/// Cost (guard R3): once per derive chunk, `clear` retains the chunk allocation and `extend` moves
/// at most per keys from the taken set; the caller reserves per up front, so this adds no whole-K
/// collection, query or allocation beyond that chunk buffer. The iterator holds the remaining K
/// keys and the chunk holds at most per.
fn fill_key_chunk(it: &mut impl Iterator<Item = Key>, chunk: &mut Vec<Key>, per: usize) -> bool {
    chunk.clear();
    chunk.extend(it.by_ref().take(per));
    !chunk.is_empty()
}

/// C-01 (#7) on any [`Reads`]: the same derivation statements, chunked the same way, on the
/// caller's session (see [`Engine::derive_pending`] for what they are for).
///
/// Cost (guard R3): per flush, this walks the D dirty derivation sites and, for each nonempty
/// site, its K dirty keys in chunks. Taking the site moves its HashSet into the iterator; no
/// whole-K Vec is made. One reusable key chunk has capacity at most `per`, and each chunk also
/// allocates its SQL String, bound parameter Vec and returned-row keys. `per` is clamped by
/// `query_chunk` and MAX_FILTER_PARAMS / the plan-time derivation column count, so each chunk and
/// its source answer have at most max(per, 2) rows (the one-key R2 duplicate included). It issues
/// one source query per nonempty chunk (none for an empty site), and the per-flush walk is bounded
/// by D, the pending K per site, that chunk bound and the plan-time returned row width.
pub(super) async fn derive_pending<R: Reads + ?Sized>(
    r: &mut R,
    plan: &ViewPlan,
    dirty: &mut ViewDirty,
) -> Result<()> {
    for site in 0..dirty.derive.len() {
        if dirty.derive[site].is_empty() {
            continue;
        }
        let Some((t, _, sink)) = accumulate::derive_site(plan, site) else {
            bail!(
                "internal: view `{}` has no derivation site {site}",
                plan.name
            );
        };
        let d = match plan.sql.derive.get(site).and_then(Option::as_ref) {
            None => bail!(
                "internal: site {site} of view `{}` has nothing to derive",
                plan.name
            ),
            Some(Ok(d)) => d,
            Some(Err(why)) => {
                warn!(view = %plan.name, table = %t.name, reason = %why,
                    "a row image left out a generated column the view reads, and it cannot be computed from the base columns: rebuilding the view from the source until it is planned again");
                dirty.clear_derive(site);
                // Cost (guard R3): clearing this site's K pending keys is the existing O(K) buffer
                // teardown; the changed reason marking is O(1) (Copy enum + u64 bit OR), with no
                // allocation, query, or collection walk for the fixed-size sidecar. No source query
                // is issued for this failed site. The enclosing flush bound is D derivation sites,
                // their pending K keys, and the existing per-chunk query/row bound.
                dirty.mark_rebuild(RebuildReason::DerivationFailure);
                continue;
            }
        };
        let per = (MAX_FILTER_PARAMS / d.cols.len().max(1)).clamp(1, r.query_chunk());
        let set = dirty.take_derive_set(site);
        let mut it = set.into_iter();
        let mut chunk = Vec::with_capacity(per);
        while fill_key_chunk(&mut it, &mut chunk, per) {
            let (sql, params) = (d.sql(chunk.len()), d.params(t, chunk.iter()));
            let out = match r.source(sql, params).await {
                Ok(out) => out,
                Err(e) => {
                    // Put the current chunk and everything not visited back for the retry.
                    dirty.extend_derive_iter(site, chunk);
                    dirty.extend_derive_iter(site, it);
                    return Err(e.context(format!(
                        "computing the generated values of `{}` for view `{}`",
                        t.name, plan.name
                    )));
                }
            };
            for row in out {
                let key: Key = row.into_iter().map(Datum::from_value).collect();
                match sink {
                    accumulate::DeriveSink::Units => {
                        dirty.insert_unit(key);
                    }
                    accumulate::DeriveSink::Images(a) => {
                        dirty.insert_image(a, key);
                    }
                }
            }
        }
    }
    Ok(())
}

/// Fold each bounded materialized batch into the lookup's existing unit set. The target has
/// already dropped its driver rows; this closure is the caller's only accumulation point.
fn unit_sink(units: &mut UnitSet) -> impl FnMut(UnitSet) -> Result<()> + Send + '_ {
    |batch| {
        units.extend(batch);
        Ok(())
    }
}

/// Units of pinned cascade children whose parent key changed, on any [`Reads`] (see
/// [`Engine::presence_lookups`]).
#[allow(clippy::type_complexity)] // presence_lookups: marks and holds are ordinal/Datum slices; keep both sides explicit.
pub(super) async fn presence_lookups<R: Reads + ?Sized>(
    r: &mut R,
    plan: &ViewPlan,
    layout: &Layout,
    (marks, holds): (&MarkSet, &MarkSet),
    (targets, table): (&[String], &str),
    units: &mut UnitSet,
) -> Result<()> {
    for (k, v) in marks {
        let mut sink = unit_sink(units);
        r.mv_read(
            layout,
            targets,
            table,
            target::MvFilter::Presence {
                p: &plan.presence[*k],
                value: v,
            },
            &mut sink,
        )
        .await?;
    }
    for (k, v) in holds {
        let sql = plan.key_lookup_sql(&plan.presence[*k].holds(v));
        let rows = r.source(sql, Vec::new()).await?;
        units_add_source_rows(units, rows);
    }
    Ok(())
}

/// Units of the mapped cascade children a gap window lost and the route can name, on any
/// [`Reads`]: one chunked read per route (see [`Engine::name_lookups`] for the index that makes
/// that read cheap).
pub(super) async fn name_lookups<R: Reads + ?Sized>(
    r: &mut R,
    metrics: &Metrics,
    plan: &ViewPlan,
    layout: &Layout,
    pending: &NamePendingSet,
    (targets, table): (&[String], &str),
    units: &mut UnitSet,
) -> Result<()> {
    for (chunk, cols) in name_lookup_chunks(plan, pending, r.query_chunk()) {
        let mut named = 0usize;
        let mut sink = |batch: UnitSet| {
            named += batch.len();
            units.extend(batch);
            Ok::<(), anyhow::Error>(())
        };
        r.mv_read(
            layout,
            targets,
            table,
            target::MvFilter::Keys {
                chunk: &chunk,
                cols,
            },
            &mut sink,
        )
        .await?;
        Metrics::add(&metrics.cascade_children_named, named as u64);
    }
    Ok(())
}

/// Independent key branches are capped so a wide plan cannot turn one flush into an unbounded
/// statement. The parameter budget below is the tighter bound for wide keys.
const MAX_CONSTANT_KEY_BRANCHES: usize = 128;
/// A hard rendered-statement bound for the per-key union form. The branch estimate below also
/// keeps wide key expressions from turning this into an unbounded statement.
const MAX_CONSTANT_SQL_BYTES: usize = 256 * 1024;

/// Conservative rendered size of one key branch, including every repeated key filter.
///
/// Cost (guard R3): one call per candidate chunk does O(E+T) work, where E is the number of
/// lineage key expressions and T the number of template pieces (two linear template passes).
/// It allocates no string or Vec and issues no query. E and T are fixed by the plan; the
/// saturating result is used only for the MAX_CONSTANT_SQL_BYTES check, not retained as a
/// collection.
fn constant_branch_len(template: &crate::dialect::text::Template, exprs: &[String]) -> usize {
    let filters = exprs
        .iter()
        .fold(0usize, |n, e| n.saturating_add(e.len().saturating_add(32)));
    template
        .key_only_len()
        .saturating_add(filters.saturating_mul(template.key_count()))
}

/// One single-key view of a bounded chunk. The iterator keeps only the source chunk and its
/// position; each next value owns one key, never a Vec of all single-key chunks.
///
/// Cost (guard R3): construction is O(1) and allocation-free. Each `next` is O(1) plus one
/// one-element Vec and, for an owned key, one key clone; at most one single-key chunk is alive.
/// It issues no query and never calls `whole_keys`, so no whole-chunk key Vec is made.
struct SingleKeyChunks<'a> {
    chunk: &'a UnitChunk,
    next: usize,
}

impl Iterator for SingleKeyChunks<'_> {
    type Item = UnitChunk;

    fn next(&mut self) -> Option<UnitChunk> {
        let i = self.next;
        self.next += 1;
        match self.chunk {
            UnitChunk::Ints(v) => v.get(i).map(|i| UnitChunk::Ints(vec![*i])),
            UnitChunk::Keys(v) => v.get(i).cloned().map(|k| UnitChunk::Keys(vec![k])),
            UnitChunk::SharedKeys(v) => v.get(i).cloned().map(|k| UnitChunk::SharedKeys(vec![k])),
            UnitChunk::Partial(..) | UnitChunk::Branch(..) => None,
        }
    }
}

/// Split one bounded key chunk into single-key chunks lazily. Integer chunks keep their literal
/// fast path; other whole-key chunks are visited one key at a time.
///
/// Cost (guard R3): construction is O(1), borrows the chunk and allocates nothing. The iterator
/// owns only its position; each item is one key in a one-element Vec, with no whole-chunk Vec and
/// no query. Partial and branch chunks are refused without allocating.
fn single_key_chunks(chunk: &UnitChunk) -> Option<SingleKeyChunks<'_>> {
    match chunk {
        UnitChunk::Partial(..) | UnitChunk::Branch(..) => None,
        _ => Some(SingleKeyChunks { chunk, next: 0 }),
    }
}

/// One statement containing independent per-key branches. The special templates are MySQL-only;
/// `?` parameters therefore remain in branch order when the branches are concatenated.
///
/// Cost (guard R3): for C <= per keys, each key renders one branch in O(T+E) work; concatenation
/// is linear in the emitted SQL. Each branch allocates its filter String, parameter Vec and the
/// template's output String/params, plus O(E) expression strings inside `filter_in`; only one
/// branch and one single-key chunk are alive, never a Vec of all branches. The accumulated SQL
/// String and params Vec are bounded by MAX_CONSTANT_SQL_BYTES and MAX_FILTER_PARAMS. `per` is
/// capped by LAZYVIEW_QUERY_CHUNK, 128 branches, the parameter estimate and the SQL estimate; the
/// actual SQL is checked before every append. This function issues no query; its caller issues
/// exactly one source statement for the returned SQL, or falls back if it is too large.
fn constant_lookup_sql(
    template: &crate::dialect::text::Template,
    chunk: &UnitChunk,
    exprs: &[String],
) -> Option<(String, Vec<Value>)> {
    let chunks = single_key_chunks(chunk)?;
    if chunk.is_empty() {
        return None;
    }
    let mut sql = String::new();
    let mut params = Vec::new();
    for (i, chunk) in chunks.enumerate() {
        let (branch, values) = template.fill_keyed(|next| {
            chunk
                .filter_in(crate::dialect::Family::Mysql, exprs, &[], next)
                .unwrap_or_else(|_| unreachable!("the MySQL family spells every key filter"))
        });
        let separator = if i > 0 { " UNION DISTINCT " } else { "" };
        if sql
            .len()
            .saturating_add(separator.len())
            .saturating_add(branch.len())
            > MAX_CONSTANT_SQL_BYTES
        {
            return None;
        }
        sql.push_str(separator);
        sql.push_str(&branch);
        params.extend(values);
    }
    Some((sql, params))
}

/// Lineage lookup of alias `alias` on any [`Reads`]: the materialized rows that hold the old keys
/// and, with `current`, the current source rows that hold them. Without `current`, the hop answers
/// have already supplied the current units (see [`Engine::lineage_lookup`]).
///
/// Cost (guard R3): cloning the input KeySet into `set` is O(K) work and one owned copy of K
/// keys, where K is this flush's changed-key collection. `into_chunks(per)` then materializes one
/// chunk of at most `per` keys at a time. Each chunk costs one indexed materialized lookup and at
/// most one source statement (the bounded UNION or its ordinary fallback), never a whole-view
/// read. SQL and parameters have the bounds of `constant_lookup_sql`; each statement has at most
/// `per` keys (LAZYVIEW_QUERY_CHUNK and the parameter/SQL caps). Source rows are consumed one at
/// a time directly into `units`, with no Vec<Row> result and no whole-answer batch. Retained state
/// is the K-key `set`, one bounded chunk and SQL/params, plus the caller's UnitSet of distinct
/// unit keys, as with the existing keyed lookups. Per-key work is linear in the input and emitted
/// statements; no result-set-sized collection is added.
#[allow(clippy::too_many_arguments)] // lineage_lookup: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(super) async fn lineage_lookup<R: Reads + ?Sized>(
    r: &mut R,
    plan: &ViewPlan,
    layout: &Layout,
    alias: usize,
    keys: &KeySet,
    (targets, table): (&[String], &str),
    current: bool,
    units: &mut UnitSet,
) -> Result<()> {
    let k = plan
        .lineage_of(alias)
        .ok_or_else(|| anyhow!("internal: alias {alias} has no lineage key"))?;
    let mut set = UnitSet::default();
    for key in keys {
        set.insert(key.clone());
    }
    let constant = plan
        .constant_keys
        .get(alias)
        .and_then(|t| t.as_ref())
        .filter(|t| {
            t.key_count().saturating_mul(k.cols.len().max(1)) <= MAX_FILTER_PARAMS
                && constant_branch_len(t, &k.exprs) <= MAX_CONSTANT_SQL_BYTES
        });
    let per = if let Some(template) = constant {
        let places = template.key_count().max(1);
        let width = k.cols.len().max(1);
        let branch_len = constant_branch_len(template, &k.exprs).max(1);
        r.query_chunk()
            .min(MAX_CONSTANT_KEY_BRANCHES)
            .min((MAX_FILTER_PARAMS / places.saturating_mul(width)).max(1))
            .min((MAX_CONSTANT_SQL_BYTES / branch_len).max(1))
            .max(1)
    } else {
        r.query_chunk()
            .min(MAX_FILTER_PARAMS / k.cols.len().max(1))
            .max(1)
    };
    // One chunk alive at a time: each is built when the previous one has been read.
    for chunk in set.into_chunks(per) {
        // Old rows: the materialized rows that contain them.
        let mut sink = unit_sink(units);
        r.mv_read(
            layout,
            targets,
            table,
            target::MvFilter::Keys {
                chunk: &chunk,
                cols: &k.cols,
            },
            &mut sink,
        )
        .await?;
        drop(sink);
        if current {
            // New rows: the current rows that contain them. A refused equality hop uses one
            // key per statement, with each changed-row value made constant for the optimizer.
            let special =
                constant.and_then(|template| constant_lookup_sql(template, &chunk, &k.exprs));
            let (sql, p) = if let Some((sql, p)) = special {
                (sql, p)
            } else {
                let (f, p) = chunk.filter(&k.exprs);
                (plan.key_lookup_sql(&f), p)
            };
            let mut add = |row| units_add_source_row(units, row);
            r.source_rows(sql, p, &mut add).await?;
        }
    }
    Ok(())
}

/// The units of `alias`'s changed rows from the version's hop answers (#330): each image's link
/// value served from the answer kept for it, and the links no answer is kept for asked together,
/// one statement per chunk of `query_chunk` links, over the hop's chain tables alone
/// ([`crate::exec::Dedup::hop_sql`], the dedup core's statement). `false`: an image carries no
/// such link (the plan says never) and nothing was asked; the caller's own statement answers.
///
/// Cost: per image, one projection of its link columns into a reused buffer and one O(1) hash
/// lookup. A hit then does O(U) inserts into `UnitSet`, where U = `ids.len()` is the number of
/// answer ids cached for this image's projected link and returned by `serve`. Each tuple id
/// contributes one `Arc` refcount clone, never a payload copy; neither other images nor the whole
/// cache are walked. A miss is counted in a temporary [`HeldImages`] set of at most `query_chunk`
/// links; `take_chunk` borrows no whole window and returns one owned statement chunk, and the source
/// rows are streamed. The ordinary combination path keeps using the new [`LookupInput`]/`LookupRun`
/// slices unchanged.
async fn hop_lookup<R: Reads + ?Sized>(
    r: &mut R,
    answers: &mut HopAnswers,
    alias: usize,
    images: &KeySet,
    units: &mut UnitSet,
) -> Result<bool> {
    let Some(hop) = answers.hop(alias).cloned() else {
        return Ok(false);
    };
    let per = r.query_chunk().max(1);
    let mut link: Vec<Datum> = Vec::new();
    let mut missing = HeldImages::default();
    for image in images {
        match answers.serve(alias, image, &mut link) {
            HopServe::Hit(ids) => add_shared_ids(units, ids),
            HopServe::Miss => {
                let key: Key = link.as_slice().into();
                if !missing.contains(&key) {
                    let shared: HeldKey = std::sync::Arc::new(key);
                    missing.add(shared.as_ref(), || shared.clone());
                }
                if missing.len() == per {
                    let chunk = missing.take_chunk(per);
                    hop_chunk(r, answers, &hop, alias, &chunk, units).await?;
                }
            }
            HopServe::NoLink => return Ok(false),
        }
    }
    if missing.len() > 0 {
        let chunk = missing.take_chunk(per);
        hop_chunk(r, answers, &hop, alias, &chunk, units).await?;
    }
    Ok(true)
}

/// One bounded hop statement: parse and answer each streamed row directly into `HopFill`.
async fn hop_chunk<R: Reads + ?Sized>(
    r: &mut R,
    answers: &mut HopAnswers,
    hop: &crate::access::Hop,
    alias: usize,
    chunk: &[Key],
    units: &mut UnitSet,
) -> Result<()> {
    let (sql, params) = crate::exec::Dedup::hop_sql(hop, chunk)?;
    let parser = crate::exec::HopStatement::row_parser(chunk, hop.partner.len());
    let mut fill = answers.fill(alias, chunk);
    let result = r
        .source_rows(sql, params, &mut |row| {
            if let Some((link, id)) = parser.row(row) {
                fill.row(link, id, units);
            }
        })
        .await;
    if let Err(e) = result {
        fill.abort();
        return Err(e);
    }
    fill.finish();
    Ok(())
}

/// One alias of a combination lookup: the alias, its new images, and its remembered ones (none
/// when it is looked up with its new images alone), all borrowed.
pub(super) type LookupInput<'a> = (usize, &'a KeySet, &'a [HeldKey]);

/// The combination lookup of `parts` on any [`Reads`]: the statements of the shared
/// [`LookupRun`], each with a chunk of new images (see [`Engine::lookup`]).
///
/// Cost (guard R3): per lookup run, the setup of [`LookupRun::new`], which visits no remembered
/// image, then per statement its binding (bounded by query_chunk and MAX_FILTER_PARAMS) and one
/// source query, allocating each returned row key. How many statements, and why they bind
/// remembered images: [`LookupRun`].
pub(super) async fn lookup<R: Reads + ?Sized>(
    r: &mut R,
    plan: &ViewPlan,
    parts: &[LookupInput<'_>],
    units: &mut UnitSet,
) -> Result<()> {
    let run = LookupRun::new(plan, parts, r.query_chunk())?;
    for (sql, params) in run {
        let rows = r.source(sql, params).await?;
        units_add_source_rows(units, rows);
    }
    Ok(())
}

/// The units of the rows a source read answered: each row is its values in statement order, so an
/// answered row is a unit.
/// Cost (guard R3): one row is converted in O(C) work into one owned Key of C values and inserted
/// into `units`; no row Vec or statement result is retained here. The caller streams rows, so only
/// the distinct units in `units` and the current row/key remain alive.
fn units_add_source_row(units: &mut UnitSet, row: Vec<Value>) {
    let key: Key = row.into_iter().map(Datum::from_value).collect();
    units.insert(key);
}

pub(super) fn units_add_source_rows(units: &mut UnitSet, rows: Vec<Vec<Value>>) {
    for row in rows {
        units_add_source_row(units, row);
    }
}

/// The chunked reads of the name lookups: the pending old keys grouped by route — one chunked
/// read per route, not per key — each with the name columns that index its materialized read and
/// the chunk bound of its statement. What [`Engine::name_lookups`] and the catch-up task's name
/// lookups walk is this; each runs the read on its own session (the engine's targets inside a
/// possible replay window, the task's own sessions outside one).
///
/// Cost (guard R3): one pass over `pending` to group it (each old key cloned once into its route's
/// set), then per item O(chunk log chunk) for an integer chunk (its sort, bounded by the chunk)
/// and O(chunk) for another: the chunks are built one at a time, each when the previous one has
/// been read ([`UnitSet::into_chunks`]), so one chunk is alive at a time, never all of them, and
/// no key is copied or sorted outside its chunk.
pub(super) fn name_lookup_chunks<'a>(
    plan: &'a ViewPlan,
    pending: &NamePendingSet,
    query_chunk: usize,
) -> impl Iterator<Item = (UnitChunk, &'a [String])> + 'a {
    // Group by route so a flush with many windows pays one chunked read per route, not per key.
    let mut by_route: BTreeMap<usize, UnitSet> = BTreeMap::new();
    for (ci, old) in pending {
        by_route.entry(*ci).or_default().insert(old.clone());
    }
    by_route
        .into_iter()
        .filter_map(move |(ci, set)| {
            let cols = plan.cascades[ci].name_cols.as_deref()?;
            let per = name_chunk_per(query_chunk, cols.len());
            Some(set.into_chunks(per).map(move |c| (c, cols)))
        })
        .flatten()
}

/// One alias of a combination lookup: its images in chunks of `per`, the new ones first (chunks
/// `0..fresh_chunks()`), then the remembered ones, sliced where the lookback holds them.
struct LookupPart<'a> {
    alias: usize,
    fresh: Vec<&'a Key>,
    held: &'a [HeldKey],
    per: usize,
    /// The image columns, which bind the keys' values ([`crate::catalog::Column::bind`]).
    cols: Vec<&'a crate::catalog::Column>,
}

impl LookupPart<'_> {
    fn fresh_chunks(&self) -> usize {
        self.fresh.len().div_ceil(self.per)
    }

    fn held_chunks(&self) -> usize {
        self.held.len().div_ceil(self.per)
    }
}

/// One chunk of a part's images, borrowed.
#[derive(Clone, Copy)]
enum Chunk<'a> {
    Fresh(&'a [&'a Key]),
    Held(&'a [HeldKey]),
}

impl Chunk<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Fresh(keys) => keys.len(),
            Self::Held(keys) => keys.len(),
        }
    }
}

/// The combination lookup of [`Engine::lookup`]: the statements of a run, one per combination of
/// one chunk of images per alias with at least one chunk of new images, with their parameters.
/// Both readers of it — the engine's `lookup` on the loop and `catchup::BufferedCtx::lookup` on a
/// task — run the same statements with the same parameters, and differ only in whose session
/// executes them and whose counters the query costs. That is the reason this is shared code
/// rather than a second copy: the two copies drifted once already (the target settings of #601),
/// and a statement that differed between them would be a refresh and a catch-up answering
/// differently for the same data.
///
/// A combination of remembered chunks only is not run: each of its image combinations was looked
/// up in the flush where the newest of them was new ([`crate::lookback`]). Each statement that is
/// run is handed out once, by its lead: the first part on a chunk of new images, every part
/// before it on a remembered chunk (an odometer per lead over those chunk ranges). With f_i new
/// and h_i remembered chunks per part, that is prod(f_i + h_i) - prod(h_i) statements: with
/// nothing remembered every combination, as before; otherwise each new chunk of a part with the
/// remembered chunks of the others.
///
/// Those remembered chunks are necessary work, not a walk to avoid. Example, `v = SELECT b.g,
/// COUNT(*) FROM a JOIN b ON a.b_id = b.id GROUP BY b.g`, neither table with lineage: row
/// a1 (b_id 5) joins b5 (g 'x'). `UPDATE b SET g = 'y' WHERE id = 5`, then `UPDATE a SET b_id = 7
/// WHERE id = 1` commits before flush k's lookups run. Flush k reads only b's change: b's image
/// (5, 'x') against the current a finds no row (a1 is at 7), so unit 'x' is not found, and the
/// image is remembered. Flush k+1 reads a's change: a's image (1, 5) against the current b finds
/// b5 at 'y', not unit 'x'. Only a's new image with b's remembered (5, 'x') finds 'x'. Which of
/// b's remembered images join a's new one is decided by the view's join condition, evaluated by
/// the server, so the statements bind all of them: per new chunk, ceil(U_b / per) statements for
/// U_b remembered images of b. Nothing else of the window is walked or copied: the remembered
/// chunks are slices of [`crate::lookback::HeldImages`].
pub(super) struct LookupRun<'a> {
    plan: &'a ViewPlan,
    parts: Vec<LookupPart<'a>>,
    /// The parts that can lead, in order: those with new chunks, up to and including the first
    /// part without remembered ones (no later part can have remembered chunks before it all).
    leads: Vec<usize>,
    /// The index in `leads` of the current lead.
    lead: usize,
    /// The odometer: the chunk index of each part, within its `range` for the lead.
    at: Vec<usize>,
    /// The last statement was handed out.
    done: bool,
}

impl<'a> LookupRun<'a> {
    /// One part per alias of `parts`. An alias whose image columns name no membership column
    /// cannot be looked up at all, which is the refusal both readers made identically.
    ///
    /// Cost (guard R3): once per lookup run, this walks P parts, their F new images and C
    /// plan-time image columns, allocating the subs/key-reference/column-reference vectors and
    /// the at and leads vectors (O(P + F + C) entries); a part's remembered images are a borrowed
    /// slice, neither visited nor copied, and their chunk count is arithmetic. The leads are one
    /// O(P) pass over the parts. It issues no query. P is the parts of the run, an alias set of
    /// `Combinations::sets` and so at most the plan's plain lookup aliases (`plain_lookups`); P
    /// and C are fixed by the plan, F is this flush's new images, and per is computed from
    /// query_chunk and MAX_FILTER_PARAMS/(P*C_i).
    pub(super) fn new(
        plan: &'a ViewPlan,
        parts: &[LookupInput<'a>],
        query_chunk: usize,
    ) -> Result<Self> {
        let mut subs = Vec::new();
        for &(alias, fresh, held) in parts {
            let a = &plan.aliases[alias];
            let cols: Vec<&crate::catalog::Column> =
                a.image_cols.iter().map(|&c| &a.table.columns[c]).collect();
            if cols.is_empty() {
                // No membership column: every unit may be affected (e.g. a cross join).
                bail!(
                    "view `{}`: table `{}` contributes to every row; incremental lookup impossible",
                    plan.name,
                    a.table.name
                );
            }
            let fresh: Vec<&Key> = fresh.iter().collect();
            #[cfg(test)]
            crate::lookback::work::visit(fresh.len() as u64);
            subs.push(LookupPart {
                alias,
                fresh,
                held,
                per: (MAX_FILTER_PARAMS / (parts.len() * cols.len())).clamp(1, query_chunk),
                cols,
            });
        }
        let mut leads = Vec::new();
        // A part with no chunk at all has none for any lead: then the run has no statement.
        if subs.iter().all(|p| p.fresh_chunks() + p.held_chunks() > 0) {
            for (j, p) in subs.iter().enumerate() {
                if p.fresh_chunks() > 0 {
                    leads.push(j);
                }
                if p.held_chunks() == 0 {
                    break;
                }
            }
        }
        let mut run = Self {
            plan,
            at: vec![0; subs.len()],
            parts: subs,
            leads,
            lead: 0,
            done: false,
        };
        run.done = !run.start(0);
        Ok(run)
    }

    /// The chunk indexes part `p` takes while `lead` leads: remembered ones before the lead, new
    /// ones at it, any after it.
    fn range(&self, lead: usize, p: usize) -> std::ops::Range<usize> {
        let part = &self.parts[p];
        let (f, h) = (part.fresh_chunks(), part.held_chunks());
        match p.cmp(&lead) {
            std::cmp::Ordering::Less => f..f + h,
            std::cmp::Ordering::Equal => 0..f,
            std::cmp::Ordering::Greater => 0..f + h,
        }
    }

    /// Moves to lead `k` of `leads`, the odometer at the start of each range; `false` past the
    /// last lead. O(P): every range of a lead in `leads` is non-empty, so nothing is searched.
    fn start(&mut self, k: usize) -> bool {
        let Some(&lead) = self.leads.get(k) else {
            return false;
        };
        self.lead = k;
        for p in 0..self.parts.len() {
            self.at[p] = self.range(lead, p).start;
        }
        true
    }

    /// The chunk part `p` is on: a slice, nothing copied.
    fn chunk(&self, p: usize) -> Chunk<'_> {
        let part = &self.parts[p];
        let span = |len: usize, i: usize| i * part.per..((i + 1) * part.per).min(len);
        let (i, f) = (self.at[p], part.fresh_chunks());
        if i < f {
            Chunk::Fresh(&part.fresh[span(part.fresh.len(), i)])
        } else {
            Chunk::Held(&part.held[span(part.held.len(), i - f)])
        }
    }

    /// The statement of the odometer's current position and its parameters. Each value as its
    /// column's placeholder takes it (bytes as hex text, #394).
    ///
    /// Cost (guard R3): once per emitted chunk, this builds P borrowed chunk/set entries and then
    /// does `Lookup::fill`'s O(P*Q + S) work; P is the plan alias count, Q the changed set, and S
    /// the fixed printed statement. Parameter binding visits each key/column in the chunks,
    /// repeating a one-row chunk when `fill` repeated its derived row. The chunks/set/order
    /// vectors, SQL string and params vector are bounded by P, the plan-time column count,
    /// query_chunk and MAX_FILTER_PARAMS. It issues no query itself; the iterator caller executes
    /// one source query for this statement.
    fn statement(&self) -> (String, Vec<Value>) {
        let chunks: Vec<Chunk<'_>> = (0..self.parts.len()).map(|p| self.chunk(p)).collect();
        let set: Vec<(usize, usize)> = self
            .parts
            .iter()
            .zip(&chunks)
            .map(|(p, chunk)| (p.alias, chunk.len()))
            .collect();
        let (sql, order) = self.plan.sql.lookup.fill(&set);
        let mut params = Vec::new();
        for &k in &order {
            let cols = &self.parts[k].cols;
            let mut bind = |key: &Key| params.extend(key.iter().zip(cols).map(|(d, c)| c.bind(d)));
            match chunks[k] {
                Chunk::Fresh(keys) => keys.iter().for_each(|&key| bind(key)),
                Chunk::Held(keys) => keys.iter().for_each(|key| bind(key)),
            }
        }
        (sql, params)
    }

    /// Moves the odometer on, to the next lead when it wrapped; `false` after the last lead, which
    /// ends the run.
    fn advance(&mut self) -> bool {
        let lead = self.leads[self.lead];
        for d in 0..self.at.len() {
            let range = self.range(lead, d);
            self.at[d] += 1;
            if self.at[d] < range.end {
                return true;
            }
            self.at[d] = range.start;
        }
        self.start(self.lead + 1)
    }
}

impl Iterator for LookupRun<'_> {
    type Item = (String, Vec<Value>);

    /// Cost (guard R3): once per chunk/statement, `next` calls `statement` once (cost above) and
    /// advances the odometer through at most P parts, plus, when it wrapped, the O(P) `start` of
    /// the next lead (an index into `leads`, not a search): O(P) at worst. It adds no allocation
    /// beyond `statement`'s vectors and strings and issues no query itself; the caller executes
    /// one source query per returned item. P is fixed by the plan (`LookupRun::new`), and each
    /// chunk is bounded by query_chunk and MAX_FILTER_PARAMS.
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let r = self.statement();
        if !self.advance() {
            self.done = true;
        }
        Some(r)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::lookback::work;

    /// The hop miss path uses `HeldImages` for one statement chunk at 1,000 and 10,000 changed
    /// images. Adding and taking each distinct image is two counted visits at both sizes.
    #[test]
    fn hop_missing_chunks_bound_live_images_at_two_sizes() {
        const PER: usize = 1_000;
        for n in [1_000usize, 10_000] {
            work::take_visits();
            let mut missing = HeldImages::default();
            let mut largest = 0;
            let mut chunks = 0;
            for i in 0..n {
                let key = Key::from([Datum::Int(i as i64)]);
                if !missing.contains(&key) {
                    let shared: HeldKey = std::sync::Arc::new(key);
                    missing.add(shared.as_ref(), || shared.clone());
                }
                if missing.len() == PER {
                    let chunk = missing.take_chunk(PER);
                    assert!(chunk.len() <= PER);
                    largest = largest.max(chunk.len());
                    chunks += 1;
                }
                largest = largest.max(missing.len());
            }
            if missing.len() > 0 {
                let chunk = missing.take_chunk(PER);
                assert!(chunk.len() <= PER);
                largest = largest.max(chunk.len());
                chunks += 1;
            }
            assert!(largest <= PER, "live images {largest} exceed {PER} at {n}");
            assert_eq!(chunks, n.div_ceil(PER));
            assert_eq!(work::take_visits(), 2 * n as u64, "visits at {n}");
            println!(
                "images={n}: largest chunk={largest}, statements={chunks}, visits={}",
                2 * n
            );
        }
    }

    /// A source reader that records the statements instead of executing them.
    struct RecordingReads {
        per: usize,
        sql: Vec<String>,
        params: Vec<Vec<Value>>,
    }

    impl RecordingReads {
        fn new(per: usize) -> Self {
            Self {
                per,
                sql: vec![],
                params: vec![],
            }
        }
    }

    impl Reads for RecordingReads {
        fn mv_read<'a>(
            &'a mut self,
            _: &'a Layout,
            _: &'a [String],
            _: &'a str,
            _: target::MvFilter<'a>,
            _: &'a mut target::MaterializedSink<'a>,
        ) -> MvFut<'a> {
            Box::pin(async { Ok(0) })
        }

        fn source(&mut self, _: String, _: Vec<Value>) -> RowsFut<'_> {
            panic!("lineage lookups must not collect a source result")
        }

        fn source_rows<'a>(
            &'a mut self,
            sql: String,
            params: Vec<Value>,
            _: &'a mut (dyn FnMut(Vec<Value>) + Send + 'a),
        ) -> SourceRowsFut<'a> {
            self.sql.push(sql);
            self.params.push(params);
            Box::pin(async { Ok(()) })
        }

        fn snapshot(&mut self) -> PosFut<'_> {
            unreachable!("the regression only asks for source lookups")
        }

        fn query_chunk(&self) -> usize {
            self.per
        }
    }

    /// A [`Reads`] that answers every statement with nothing and counts, at each materialized
    /// read, the keys read and the unit chunks alive: built so far ([`accumulate::chunk_work`])
    /// and not read yet (a lookup drops each chunk once it has read it); and, over the whole
    /// lookup, the integer keys copied outside the chunk being built ([`crate::intset::copy_work`]).
    struct ChunkReads {
        per: usize,
        reads: u64,
        keys: usize,
        most_live: u64,
    }

    impl ChunkReads {
        fn new(per: usize) -> ChunkReads {
            accumulate::chunk_work::take();
            crate::intset::copy_work::take();
            ChunkReads {
                per,
                reads: 0,
                keys: 0,
                most_live: 0,
            }
        }

        /// (keys read, reads, most chunks alive at one read, integer keys copied outside a chunk).
        fn counts(&self) -> (usize, u64, u64, u64) {
            (
                self.keys,
                self.reads,
                self.most_live,
                crate::intset::copy_work::take(),
            )
        }
    }

    impl Reads for ChunkReads {
        fn mv_read<'a>(
            &'a mut self,
            _: &'a Layout,
            _: &'a [String],
            _: &'a str,
            filter: target::MvFilter<'a>,
            _: &'a mut target::MaterializedSink<'a>,
        ) -> MvFut<'a> {
            let target::MvFilter::Keys { chunk, .. } = filter else {
                panic!("a chunked lookup reads by keys");
            };
            assert!(chunk.len() <= self.per, "a chunk of {} keys", chunk.len());
            self.keys += chunk.len();
            let live = accumulate::chunk_work::get() - self.reads;
            self.most_live = self.most_live.max(live);
            self.reads += 1;
            Box::pin(async { Ok(0) })
        }

        fn source(&mut self, _: String, _: Vec<Value>) -> RowsFut<'_> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn source_rows<'a>(
            &'a mut self,
            _: String,
            _: Vec<Value>,
            _: &'a mut (dyn FnMut(Vec<Value>) + Send + 'a),
        ) -> SourceRowsFut<'a> {
            Box::pin(async { Ok(()) })
        }

        fn snapshot(&mut self) -> PosFut<'_> {
            unreachable!("a chunked lookup asks for no position")
        }

        fn query_chunk(&self) -> usize {
            self.per
        }
    }

    /// A refused equality hop must not turn each changed key into a full source scan. The
    /// statement is split into independent key branches; the base planner has no special template
    /// and emits the ordinary key lookup instead, so this is also the red-before regression.
    #[tokio::test]
    async fn refused_lineage_lookup_uses_independent_key_branches() {
        let p = crate::engine::slots::tests::plan(
            "CREATE VIEW v AS SELECT i.id, k.name, l.parent_id FROM items i \
             LEFT JOIN kinds k ON k.id = i.kind_id \
             LEFT JOIN item_links l ON l.parent_id = k.id",
        );
        // `item_links` is the third occurrence and has a composite row key. Its only path to the
        // item id is not an equality path, so this is the lineage lookup that needs the special
        // per-key form.
        assert!(p.lineage_of(2).is_some(), "fixture: {:?}", p.lineage);
        assert_eq!(p.lineage_of(2).unwrap().cols.len(), 2);
        let keys: KeySet = [
            Key::from([Datum::Int(10), Datum::Int(20)]),
            Key::from([Datum::Int(30), Datum::Int(40)]),
        ]
        .into_iter()
        .collect();
        let mut r = RecordingReads::new(8);
        let mut units = UnitSet::default();
        lineage_lookup(
            &mut r,
            &p,
            &crate::engine::slots::tests::layout(),
            2,
            &keys,
            (&[], "t"),
            true,
            &mut units,
        )
        .await
        .unwrap();
        assert_eq!(r.sql.len(), 1, "statements: {:?}", r.sql);
        assert_eq!(r.params.len(), 1);
        // Two key places in each of two branches, two columns per place.
        assert_eq!(r.params[0].len(), 8, "parameters: {:?}", r.params[0]);
        assert_eq!(r.sql[0].matches('?').count(), 8);
        assert!(
            r.sql[0].contains(" UNION DISTINCT "),
            "the lookup was not split into independent key branches: {}",
            r.sql[0]
        );
        assert!(
            r.sql[0].matches("`item_links`").count() >= 2,
            "the key filter must be repeated inside each branch: {}",
            r.sql[0]
        );
    }

    /// Bounded memory (guard R3): both chunked lookups — [`lineage_lookup`] over tuple keys and
    /// over single-column integer keys, and [`name_lookups`] over integer keys — hold ONE unit
    /// chunk alive at every read and copy no key outside the chunk being built (no whole-set
    /// sorted copy of the integer keys), counted at 10 and 100,000 keys; each reads every key
    /// once, in `⌈keys / 3⌉` reads of at most 3 keys. Every count is printed before any is
    /// checked, so a failing run shows them at both sizes.
    #[tokio::test]
    async fn chunked_lookups_hold_one_live_chunk_at_two_sizes() {
        const PER: usize = 3;
        let layout = crate::engine::slots::tests::layout();
        let tuple = crate::engine::slots::tests::plan(
            "CREATE VIEW v AS SELECT i.id, v.val FROM items i \
             JOIN item_values v ON v.key_id = i.kind_id",
        );
        // The view of the analyzer's `spj_lineage_keys`, over its catalog.
        let single = crate::analyze::plan_block(
            &crate::analyze::parse_definition(
                "CREATE VIEW v AS SELECT o.id, c.name, r.name AS region FROM orders o \
                 JOIN customers c ON c.id = o.customer_id \
                 LEFT JOIN regions r ON r.id = c.region_id",
            )
            .unwrap(),
            "db",
            &crate::catalog::test_catalog::catalog(),
        )
        .unwrap();
        // `v` joins on a non-unit column, so it is traced by its two-column row key; `c` by its
        // one integer column.
        let alias = 1;
        for (plan, cols) in [(&tuple, 2), (&single, 1)] {
            assert_eq!(
                plan.lineage_of(alias).map(|k| k.cols.len()),
                Some(cols),
                "the lineage key has {cols} column(s): {:?}",
                plan.lineage
            );
        }
        let named = accumulate::tests::name_plan();
        let route = accumulate::tests::name_route(&named);
        let metrics = Metrics::default();
        let targets: &[String] = &[];
        let mut got = Vec::new();
        for n in [10usize, 100_000] {
            let want = (n, n.div_ceil(PER) as u64, 1, 0);
            let mut units = UnitSet::default();

            for (lookup, plan, cols) in [("lineage tuple", &tuple, 2), ("lineage int", &single, 1)]
            {
                let keys: KeySet = (0..n)
                    .map(|i| {
                        let mut k = vec![Datum::Int(i as i64)];
                        k.resize(cols, Datum::Int(0));
                        k.into_boxed_slice()
                    })
                    .collect();
                let mut r = ChunkReads::new(PER);
                lineage_lookup(
                    &mut r,
                    plan,
                    &layout,
                    alias,
                    &keys,
                    (targets, "t"),
                    true,
                    &mut units,
                )
                .await
                .unwrap();
                got.push((lookup, n, r.counts(), want));
            }

            let pending: NamePendingSet = (0..n)
                .map(|i| (route, Key::from([Datum::Int(i as i64)])))
                .collect();
            let mut r = ChunkReads::new(PER);
            name_lookups(
                &mut r,
                &metrics,
                &named,
                &layout,
                &pending,
                (targets, "t"),
                &mut units,
            )
            .await
            .unwrap();
            got.push(("name", n, r.counts(), want));
        }
        for (lookup, n, counts, _) in &got {
            println!(
                "{lookup} lookup keys={n}: (keys read, reads, most live chunks, keys copied) \
                 = {counts:?}"
            );
        }
        for (lookup, n, counts, want) in got {
            assert_eq!(counts, want, "{lookup} lookup at {n} keys");
        }
    }

    /// Counted at N and 10N pending keys: the reusable chunk is the only key Vec, and its live
    /// capacity stays at most `per` at both sizes. Every key is visited exactly once.
    #[test]
    fn derive_pending_chunks_have_a_bounded_live_allocation() {
        const N: usize = 64;
        const PER: usize = 7;

        for n in [N, 10 * N] {
            let set: KeySet = (0..n).map(|i| Key::from([Datum::Int(i as i64)])).collect();
            let mut it = set.into_iter();
            let mut chunk = Vec::with_capacity(PER);
            let mut largest_live = 0;
            let mut visited = 0;
            while fill_key_chunk(&mut it, &mut chunk, PER) {
                largest_live = largest_live.max(chunk.capacity());
                visited += chunk.len();
                assert!(chunk.len() <= PER, "chunk exceeds per at {n} keys");
            }
            assert_eq!(visited, n, "lost or duplicated keys at {n}");
            assert!(
                largest_live <= PER,
                "largest live chunk allocation {largest_live} exceeds per at {n} keys"
            );
        }
    }

    /// The bounded name read's chunk split for a two-column route: `query_chunk` keys, capped by the
    /// statement's placeholder budget divided by the COLUMNS per key — so `cols == 2` splits at
    /// `MAX_FILTER_PARAMS / 2`, half the single-column limit (the guard's `MAX_FILTER_PARAMS / cols`
    /// boundary), and never empties to 0 for a degenerate `cols` / `query_chunk`.
    #[test]
    pub(crate) fn name_lookups_chunks_by_params_over_columns() {
        // A wide query_chunk is capped by the params budget: cols == 2 halves the single-column split.
        assert_eq!(name_chunk_per(usize::MAX, 1), MAX_FILTER_PARAMS);
        assert_eq!(name_chunk_per(usize::MAX, 2), MAX_FILTER_PARAMS / 2);
        assert_eq!(name_chunk_per(usize::MAX, 3), MAX_FILTER_PARAMS / 3);
        // A small query_chunk wins when it is below the params cap.
        assert_eq!(name_chunk_per(64, 2), 64);
        assert_eq!(name_chunk_per(64, 1), 64);
        // Degenerate inputs never split to zero (a chunk of 0 would loop forever).
        assert_eq!(name_chunk_per(0, 2), 1);
        assert_eq!(name_chunk_per(0, 0), 1);
        assert_eq!(name_chunk_per(10, 0), 10);
    }

    /// #591: one streak has one first-WARN, every refusal moves the gauge, and the first answer
    /// reports the streak once before resetting it. Connection failures never reach the gauge.
    #[test]
    fn read_refusal_streak_warns_once_and_recovers_once() {
        let streak = crate::metrics::ReadEndpointRefusals::default();
        let connection = anyhow!("connection refused");

        for (index, first) in [true, false, false].into_iter().enumerate() {
            let refused = lag_error("reader:3306", "0-1-2", 5000);
            let asked = note_read_ask(&streak, &Err::<(), _>(refused));
            assert_eq!(asked.first_warn, first, "refusal {}", index + 1);
            assert!(asked.recovery.is_none());
            assert_eq!(streak.count(), index as u64 + 1);
        }

        let connection = note_read_ask(&streak, &Err::<(), _>(connection));
        assert!(!connection.first_warn);
        assert!(connection.recovery.is_none());
        assert_eq!(
            streak.count(),
            3,
            "a connection failure is not a refused position"
        );

        let answered = note_read_ask(&streak, &Ok::<(), anyhow::Error>(()));
        assert!(!answered.first_warn);
        assert_eq!(answered.recovery.map(|(count, _)| count), Some(3));
        assert_eq!(streak.count(), 0);
        assert!(note_read_ask(&streak, &Ok::<(), anyhow::Error>(()))
            .recovery
            .is_none());
    }

    /// A grouped view over three tables none of which has lineage, its two plain lookup aliases
    /// with image columns, and a key of `alias` of the width of its image columns.
    fn two_plain_aliases() -> (ViewPlan, usize, usize) {
        let p = crate::engine::slots::tests::plan(
            "CREATE VIEW v AS SELECT i.kind_id, COUNT(*) AS n FROM items i \
             JOIN owners o ON o.id = i.owner_id JOIN item_links l ON l.parent_id = o.id \
             GROUP BY i.kind_id",
        );
        let plain: Vec<usize> = plain_lookups(&p)
            .filter(|&a| !p.aliases[a].image_cols.is_empty())
            .collect();
        assert!(plain.len() >= 2, "the fixture has two plain lookup aliases");
        let (a, b) = (plain[0], plain[1]);
        (p, a, b)
    }

    fn image(p: &ViewPlan, alias: usize, i: i64) -> Key {
        (0..p.aliases[alias].image_cols.len())
            .map(|_| Datum::Int(i))
            .collect()
    }

    fn at(p: u64) -> Position {
        Position {
            file: "binlog.000001".into(),
            pos: p,
        }
    }

    /// #1002: the setup of a lookup run visits this flush's new images and allocates the same
    /// at H = 1 000 and 10 000 remembered images per alias (counters reset right before it): the
    /// remembered images are slices of the lookback. The statements then pair the new chunk with
    /// each remembered chunk of the other alias, each remembered image bound once - ceil(H/per)
    /// statements, the necessary work (`LookupRun`) - and never two remembered chunks alone,
    /// which would be ceil(H/per)^2 more.
    #[test]
    fn lookup_run_setup_does_not_grow_with_held_window() {
        const PER: usize = 100;
        let (p, a, b) = two_plain_aliases();
        let mut setup = [(0, 0); 2];
        for (i, n) in [1_000usize, 10_000].into_iter().enumerate() {
            let mut lb = Lookback::default();
            for k in 0..n {
                let mut images = vec![KeySet::default(); p.aliases.len()];
                images[a].insert(image(&p, a, k as i64));
                images[b].insert(image(&p, b, k as i64));
                lb.remember(at(k as u64 + 1), at(k as u64), &[a, b], &images);
            }
            let mut fresh = vec![KeySet::default(); p.aliases.len()];
            fresh[a].insert(image(&p, a, -1));
            let parts: [LookupInput<'_>; 2] =
                [(a, &fresh[a], lb.held(a)), (b, &fresh[b], lb.held(b))];

            work::take_visits();
            let (mut run, allocs) = crate::alloc_measure::count(|| {
                std::hint::black_box(LookupRun::new(&p, &parts, PER).unwrap())
            });
            setup[i] = (work::take_visits(), allocs);
            assert_eq!(setup[i].0, 1, "only the new image is visited at H={n}");
            assert!(run.parts.iter().all(|part| part.per == PER));

            let (mut statements, mut held_bound) = (0, 0);
            while !run.done {
                assert!(matches!(run.chunk(0), Chunk::Fresh(keys) if keys.len() == 1));
                let Chunk::Held(keys) = run.chunk(1) else {
                    panic!("the other alias has remembered images only");
                };
                held_bound += keys.len();
                assert!(run.next().is_some());
                statements += 1;
            }
            assert_eq!((statements, held_bound), (n.div_ceil(PER), n), "at H={n}");
            println!(
                "H={n}: setup visits={} allocations={allocs}; statements={statements} \
                 remembered images bound={held_bound}",
                setup[i].0
            );
        }
        assert!(setup[0].1 > 0, "the measurement includes the setup");
        assert_eq!(setup[0], setup[1]);
    }

    /// New and remembered images on both aliases, one image a chunk: the run hands out every
    /// chunk pair with a new chunk in it once, and none of remembered chunks only -
    /// (2 + 3) * (1 + 2) - 3 * 2 = 9 statements. With nothing remembered it runs every pair, in
    /// the odometer's order, as before. The leads are found once, when the run is made.
    #[test]
    fn lookup_run_pairs_every_new_chunk_and_no_remembered_only_one() {
        let (p, a, b) = two_plain_aliases();
        let mut images = vec![KeySet::default(); p.aliases.len()];
        images[a].extend([10, 11, 12].map(|i| image(&p, a, i)));
        images[b].extend([20, 21].map(|i| image(&p, b, i)));
        let mut lb = Lookback::default();
        lb.remember(at(9), at(1), &[a, b], &images);
        let mut fresh = vec![KeySet::default(); p.aliases.len()];
        fresh[a].extend([1, 2].map(|i| image(&p, a, i)));
        fresh[b].insert(image(&p, b, 3));

        let walk = |parts: &[LookupInput<'_>], leads: &[usize]| {
            let mut run = LookupRun::new(&p, parts, 1).unwrap();
            assert_eq!(run.leads, leads);
            let mut seen = Vec::new();
            while !run.done {
                seen.push((run.at[0], run.at[1]));
                assert!(run.next().is_some());
            }
            assert!(run.next().is_none());
            seen
        };
        let mut seen = walk(
            &[(a, &fresh[a], lb.held(a)), (b, &fresh[b], lb.held(b))],
            &[0, 1],
        );
        // a: chunks 0..2 new, 2..5 remembered; b: chunk 0 new, 1..3 remembered.
        let mut expected: Vec<(usize, usize)> = (0..5)
            .flat_map(|x| (0..3).map(move |y| (x, y)))
            .filter(|&(x, y)| x < 2 || y < 1)
            .collect();
        seen.sort_unstable();
        expected.sort_unstable();
        assert_eq!(seen, expected);

        let nothing = Lookback::default();
        let seen = walk(
            &[
                (a, &fresh[a], nothing.held(a)),
                (b, &fresh[b], nothing.held(b)),
            ],
            &[0],
        );
        assert_eq!(seen, [(0, 0), (1, 0)]);
        // b with nothing new and nothing remembered: no lead has a chunk of it, no statement.
        let none = KeySet::default();
        let seen = walk(&[(a, &fresh[a], lb.held(a)), (b, &none, &[][..])], &[]);
        assert!(seen.is_empty());
    }
}
