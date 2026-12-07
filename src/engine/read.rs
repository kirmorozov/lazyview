//! the read endpoint: the barrier, the position a read must see, and the lookups a refresh asks it.
use crate::accumulate::{
    self, extend_partial, feed_cascade_with_image, feed_map_with_image, feed_with_image, Fed,
    KeySet, UnitChunk, UnitSet, ViewDirty,
};
use crate::analyze::{self, Mode, ViewPlan};
use crate::binlog::{self, BinlogReader, Flavor, ImageMap, ImageRead, Item, Position};
use crate::datum::{Datum, Key};
use crate::engine::connect::{connect_source, server_code};
use crate::engine::indexes::without_collate;
use crate::engine::stream::{name_chunk_per, MAX_FILTER_PARAMS};
use crate::engine::Version;
use crate::engine::*;
use crate::lookback::Lookback;
use crate::meta::{self, StateUpdate, SOURCE_TARGET};
use crate::metrics::Metrics;
use crate::mv::{self, BuildTarget, Layout};
use crate::source::{self, mysql, Cursor, FenceState, SourceCaps};
use crate::target;
use anyhow::{anyhow, bail, Context, Result};
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use tracing::{debug, error, info, warn, Level};

impl ReadRole {
    /// The bound in whole seconds, rounded up, floor 1: the wait's own timeout argument.
    pub(super) fn ceil_s(&self) -> u64 {
        self.bound_ms.div_ceil(1000).max(1)
    }
}

/// The operator's setting that turns the read endpoint on, as every refusal text names it. The
/// copied flavor files (`src/source/{mysql,maria}.rs`, lazy-wire-fire's copy set) never name a
/// setting of their own: the host hands this name to `source::read_preflight` — one setter, so a
/// copy of those files names its own setting instead of lazyview's.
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
pub(super) fn read_wait_target(
    read_role: bool,
    executed: Option<&str>,
    last_gtid: Option<&str>,
) -> Option<String> {
    if !read_role {
        return None;
    }
    executed
        .filter(|t| !t.is_empty())
        .or_else(|| last_gtid.filter(|t| !t.is_empty()))
        .map(str::to_string)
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

/// The read error of PR G §5: the endpoint, the position (bounded), the bound, the operator's
/// path; the view keeps its current state and the supervisor retries. Pure, so the table of
/// these texts is unit-tested.
pub(super) fn lag_error(endpoint: &str, target: &str, bound_ms: u64) -> anyhow::Error {
    anyhow::anyhow!(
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
    )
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
            Err(e) => Err(lag_error(endpoint, target, bound_ms).context(format!("{e:#}"))),
        };
    }
    let r = match flavor {
        Flavor::MySql => mysql::gtid_wait_timeout(conn, target, ceil_s).await,
        Flavor::Percona => source::percona::gtid_wait(conn, target, ceil_s).await,
        Flavor::MariaDb => source::maria::gtid_wait(conn, target, ceil_s).await,
    };
    match r {
        Ok(Some(Some(0))) => Ok(()),
        Ok(Some(Some(n))) => Err(lag_error(endpoint, target, bound_ms).context(format!(
            "the wait timed out at {ceil_s} s (the server answered {n})"
        ))),
        Ok(_) => Err(lag_error(endpoint, target, bound_ms)
            .context("the wait answered NULL (GTID state unreadable on the read endpoint)")),
        Err(e) => Err(lag_error(endpoint, target, bound_ms).context(format!("{e:#}"))),
    }
}

impl Engine {
    /// The read endpoint's batch wait on this connection (PR G §3): `Ok(())` lets the batch's
    /// reads run; `Err` is the §5 error (endpoint, bounded position, bound, operator's path) —
    /// the caller fails the attempt, never reads stale, never rebuilds. No-op with no read
    /// endpoint: zero statements, zero allocations (the set text is the flush's cached render,
    /// borrowed into one prepared statement by the wait itself).
    pub(super) async fn read_barrier(&mut self) -> Result<()> {
        let Some(t) = read_wait_target(
            self.read_role.is_some(),
            self.executed_wait_text().as_deref(),
            self.last_gtid.as_deref(),
        ) else {
            return Ok(());
        };
        self.read_wait_on(&t).await
    }

    /// One timed wait on the read connection for the given position. The transient heal rides
    /// the engine's policy (`heal_src`), as the writer fence's does.
    pub(super) async fn read_wait_on(&mut self, target: &str) -> Result<()> {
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
                    let e = Err(lag_error(&role.endpoint, target, role.bound_ms).context(
                        "its wait failed less than one batch window ago (no statement sent)",
                    ));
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
            (rr.endpoint.clone(), rr.ceil_s(), rr.bound_ms, rr.wsrep)
        };
        self.metrics.beat();
        let flavor = self.flavor;
        self.read_asked = true;
        let r = self
            .src
            .run(async |c| {
                wait_for_read_position(c, flavor, wsrep, target, ceil_s, &endpoint, bound_ms)
                    .await?;
                Ok(c.id())
            })
            .await;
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

    /// Cancels the read connection's running statement (read-plan ruling 2: a cancel, never a
    /// poll loop). The `KILL QUERY` runs on a fresh session of the same read server — the blocked
    /// session cannot speak while it is blocked. A cancel that itself fails is logged, never
    /// hidden: the read still comes back as the bound's error, so nothing is ever read stale.
    async fn cancel_read_query(&self, id: Option<u32>) {
        // The id comes from the batch's GTID wait (see [`Engine::read_wait_on`]). Without one — a
        // lookup that ran before any wait on this connection — there is nothing to name and no
        // cancel to send: the bound's error still fails the attempt, and the connection is dropped.
        let Some(id) = id else {
            warn!(
                "a read statement on the read endpoint passed its bound on a session whose id the \
                 engine had not seen (no batch wait had run on it): the read fails with the bound's \
                 error and its connection is dropped"
            );
            return;
        };
        let opts = self.query_opts.clone();
        match connect_source(&opts, self.cfg.lock_wait_s, &self.metrics).await {
            Ok(mut c) => {
                if let Err(e) = c.query_drop(format!("KILL QUERY {id}")).await {
                    warn!(
                        "cancelling the read statement {id} on the read endpoint failed: {e:#} \
                         (the read still fails with the bound's error)"
                    );
                }
            }
            Err(e) => warn!(
                "the read endpoint could not be reached to cancel statement {id}: {e:#} \
                 (the read still fails with the bound's error)"
            ),
        }
    }

    /// One statement of a batch on the read connection, bounded by a cancel.
    ///
    /// The guard the read session carries (`group_replication_consistency = 'BEFORE'`,
    /// `wsrep_sync_wait = 1`) has **no server-side timeout of its own** (read-plan ruling 2): a
    /// statement that blocks there — the secondary's applier stalled behind a lock, a row held by
    /// a DDL — blocks the flush forever. The batch's GTID wait is timed by the server; every
    /// statement that runs *after* it is bounded here: the operator's lag bound plus
    /// [`READ_KILL_ALLOWANCE_MS`] for the cancel itself, then `KILL QUERY` on the read server and
    /// the §5 error back (endpoint, the bound, the operator's path). The view keeps serving its
    /// current state; never a stale answer, never a rebuild.
    ///
    /// The bound is on the *statement*, so it covers whatever the statement is: a lookup of the
    /// rows a changed key touches ([`Self::read_lookup`]) and a hop lookup the dedup cache
    /// resolves ([`crate::exec::Dedup::hop_statements`], whose SQL this runs on the connection that
    /// owns the session id). Both were once separate shapes, the hop read going straight to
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
        what: impl AsyncFnOnce(&mut Conn) -> Result<T>,
    ) -> Result<T> {
        let Some(rr) = self.read_role.as_ref() else {
            // The writer, exactly as before this PR: one round trip, no timer built, nothing
            // allocated (the owner's rule — no cost where nothing was asked for).
            return self.src.run(what).await;
        };
        let (endpoint, id) = (rr.endpoint.clone(), rr.read_id);
        let deadline =
            std::time::Duration::from_millis(rr.bound_ms.saturating_add(READ_KILL_ALLOWANCE_MS));
        match tokio::time::timeout(deadline, self.src.run(what)).await {
            Ok(r) => r,
            Err(_) => {
                // Two things the blocked statement leaves behind: the statement itself, still
                // running on the read server (cancelled there, since a blocked session cannot speak
                // for itself), and the connection it ran on — a query future dropped by a timeout
                // keeps an unread answer on it (`mysql_async` is not cancellation-safe), so the
                // engine reconnects rather than reuse it. The attempt still fails with the §5
                // error: never a stale answer, never a rebuild.
                self.cancel_read_query(id).await;
                self.heal_src().await;
                let killed = match id {
                    Some(id) => format!("its statement {id} was cancelled with KILL QUERY"),
                    None => "its read session was dropped and reconnected".to_string(),
                };
                Err(anyhow!(
                    "the read endpoint {endpoint} did not answer a lookup within the {} ms \
                     statement bound (the {READ_SETTING} batch bound plus the measured \
                     {READ_KILL_ALLOWANCE_MS} ms cancel allowance); {killed} — the reader's \
                     applier or a lock on the read tables is holding the read (check it with \
                     `SHOW PROCESSLIST` and `SHOW REPLICA STATUS` on {endpoint}); the view keeps \
                     serving its current state; unset {READ_SETTING} to read from the source",
                    deadline.as_millis(),
                ))
            }
        }
    }

    /// One lookup statement of a flush, on the read connection, bounded by a cancel (see
    /// [`Self::read_statement`] for the bound and what a timeout costs).
    pub(super) async fn read_lookup(
        &mut self,
        sql: String,
        params: Vec<Value>,
    ) -> Result<Vec<mysql_async::Row>> {
        let fresh = self.caps.fresh_snapshot;
        self.read_statement(async |c| mv::exec_source(c, sql, params, fresh).await)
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
        let fresh = |a: usize| images.get(a).is_some_and(|s| !s.is_empty());
        for a in (0..plan.aliases.len()).filter(|&a| fresh(a)) {
            if plan.lineage_of(a).is_some() {
                self.lineage_lookup(plan, layout, a, &images[a], targets, table, units)
                    .await?;
            }
        }
        // (Unit, lineage and partial-unit aliases have no images to combine.)
        let plain: Vec<usize> = (0..plan.aliases.len())
            .filter(|&a| {
                plan.aliases[a].direct_unit.is_none()
                    && plan.lineage_of(a).is_none()
                    && plan.partial_of(a).is_none()
            })
            .collect();
        if plain.len() < 2 {
            for &a in plain.iter().filter(|&&a| fresh(a)) {
                self.lookup(plan, &[(a, &images[a])], units).await?;
            }
            return Ok(());
        }
        let combos = recent.combinations(&plain, images);
        for set in combos.sets() {
            let parts: Vec<(usize, &KeySet)> = match set.as_slice() {
                [a] => vec![(*a, &images[*a])],
                _ => set.iter().map(|&a| (a, &combos.all[a])).collect(),
            };
            self.lookup(plan, &parts, units).await?;
        }
        if plain.iter().any(|&a| fresh(a)) {
            // Every change visible to the lookups above is in the binlog before this position.
            let until = self
                .src
                .run(async |c| binlog::current_position(c).await)
                .await?;
            let from = since
                .cloned()
                .unwrap_or_else(|| self.boundary.to_position());
            recent.remember(until, from, &plain, images);
        }
        recent.prune(&self.boundary.to_position());
        Ok(())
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
        for site in 0..dirty.derive.len() {
            if dirty.derive[site].is_empty() {
                continue;
            }
            let Some((t, targets, sink)) = accumulate::derive_site(plan, site) else {
                bail!(
                    "internal: view `{}` has no derivation site {site}",
                    plan.name
                );
            };
            let d = match accumulate::Derivation::of(t, targets) {
                Ok(d) => d,
                Err(why) => {
                    warn!(view = %plan.name, table = %t.name, reason = %why,
                        "a row image left out a generated column the view reads, and it cannot be computed from the base columns: rebuilding the view from the source until it is planned again");
                    dirty.derive[site].clear();
                    dirty.rebuild = true;
                    continue;
                }
            };
            let per = (MAX_FILTER_PARAMS / d.cols.len().max(1)).clamp(1, self.cfg.query_chunk);
            let mut rows: Vec<Key> = std::mem::take(&mut dirty.derive[site])
                .into_iter()
                .collect();
            while !rows.is_empty() {
                self.metrics.beat();
                let from = rows.len() - rows.len().min(per);
                let chunk = &rows[from..];
                let (sql, params) = (d.sql(chunk.len()), d.params(t, chunk.iter()));
                let out: Vec<mysql_async::Row> = match self.read_lookup(sql, params).await {
                    Ok(out) => out,
                    Err(e) => {
                        dirty.derive[site].extend(rows);
                        return Err(e.context(format!(
                            "computing the generated values of `{}` for view `{}`",
                            t.name, plan.name
                        )));
                    }
                };
                Metrics::add(&self.metrics.lookup_queries, 1);
                for r in out {
                    let key: Key = r.unwrap().into_iter().map(Datum::from_value).collect();
                    match sink {
                        accumulate::DeriveSink::Units => {
                            dirty.units.insert(key);
                        }
                        accumulate::DeriveSink::Images(a) => {
                            if dirty.images.len() <= a {
                                dirty.images.resize(plan.aliases.len(), KeySet::default());
                            }
                            dirty.images[a].insert(key);
                        }
                    }
                }
                rows.truncate(from);
            }
        }
        Ok(())
    }

    /// Units of pinned cascade children whose parent key changed (see `ViewDirty::marks`):
    /// the materialized units a presence column marks for the parent's old key, and the current
    /// units holding rows with a new key (a key update into a pinned value).
    pub(super) async fn presence_lookups(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        (marks, holds): (&[(usize, Datum)], &[(usize, Datum)]),
        (targets, table): (&[String], &str),
        units: &mut UnitSet,
    ) -> Result<()> {
        for (k, v) in marks {
            let rows = self
                .read_materialized(
                    targets,
                    table,
                    layout,
                    target::MvFilter::Presence {
                        p: &plan.presence[*k],
                        value: v,
                    },
                )
                .await?;
            for r in rows {
                units.insert(r.into_iter().map(Datum::from_value).collect());
            }
        }
        for (k, v) in holds {
            let sql = plan.key_lookup_sql(&plan.presence[*k].holds(v));
            let rows: Vec<mysql_async::Row> = self.read_lookup(sql, Vec::new()).await?;
            Metrics::add(&self.metrics.lookup_queries, 1);
            for r in rows {
                units.insert(r.unwrap().into_iter().map(Datum::from_value).collect());
            }
        }
        Ok(())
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
        pending: &[(usize, Key)],
        (targets, table): (&[String], &str),
        units: &mut UnitSet,
    ) -> Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        // Group by route so a flush with many windows pays one chunked read per route, not per key.
        let mut by_route: std::collections::BTreeMap<usize, UnitSet> =
            std::collections::BTreeMap::new();
        for (ci, old) in pending {
            by_route.entry(*ci).or_default().insert(old.clone());
        }
        for (ci, set) in by_route {
            let Some(cols) = plan.cascades[ci].name_cols.as_ref() else {
                continue;
            };
            let per = name_chunk_per(self.cfg.query_chunk, cols.len());
            for chunk in set.chunks(per) {
                self.metrics.beat();
                let rows = self
                    .read_materialized(
                        targets,
                        table,
                        layout,
                        target::MvFilter::Keys {
                            chunk: &chunk,
                            cols,
                        },
                    )
                    .await?;
                Metrics::add(&self.metrics.cascade_children_named, rows.len() as u64);
                for r in rows {
                    units.insert(r.into_iter().map(Datum::from_value).collect());
                }
            }
        }
        Ok(())
    }

    /// Lineage lookup of alias `alias` (see [`Self::lookups`]): `keys` are primary keys of its
    /// changed rows.
    pub(super) async fn lineage_lookup(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        alias: usize,
        keys: &KeySet,
        targets: &[String],
        table: &str,
        units: &mut UnitSet,
    ) -> Result<()> {
        let k = plan
            .lineage_of(alias)
            .ok_or_else(|| anyhow!("internal: alias {alias} has no lineage key"))?;
        let mut set = UnitSet::default();
        for key in keys {
            set.insert(key.clone());
        }
        let per = self
            .cfg
            .query_chunk
            .min(MAX_FILTER_PARAMS / k.cols.len().max(1))
            .max(1);
        for chunk in set.chunks(per) {
            self.metrics.beat();
            // Old rows: the materialized rows that contain them.
            let rows = self
                .read_materialized(
                    targets,
                    table,
                    layout,
                    target::MvFilter::Keys {
                        chunk: &chunk,
                        cols: &k.cols,
                    },
                )
                .await?;
            for r in rows {
                units.insert(r.into_iter().map(Datum::from_value).collect());
            }
            // New rows: the current rows that contain them.
            let (f, p) = chunk.filter(&k.exprs);
            let rows: Vec<mysql_async::Row> = self.read_lookup(plan.key_lookup_sql(&f), p).await?;
            Metrics::add(&self.metrics.lookup_queries, 1);
            for r in rows {
                units.insert(r.unwrap().into_iter().map(Datum::from_value).collect());
            }
        }
        Ok(())
    }

    /// Runs a read of the materialized table (see [`target::Conn::read_materialized`]) on the
    /// first target of `targets` that answers, `source` first (they hold the same rows). Each
    /// family renders the statement for its own target: the same read, no MySQL-only path
    /// (M-02). One statement per chunk of the lookup, never per row.
    ///
    /// Inside the replay window of a resumed run (`replay_until`, #393) the targets may NOT hold
    /// the same rows: a flush that wrote `source` and then lost the process before `t1` was
    /// written is replayed with `source` already past the change, so `source` alone no longer
    /// names the units `t1` still owes (a deleted row reached through a lineage alias: no source
    /// row holds it, and only `t1`'s materialized rows still do). There every target in
    /// `targets` is read and the rows are put together — the units are a set, so a row two
    /// targets hold counts once. A target that does not answer is remembered in
    /// `replay_unread` (its refresh owes it the whole view); one that answers with a server error
    /// fails the read as before. The extra reads are the window's alone: one per target per
    /// chunk of a lookup, after a restart, never per binlog event.
    pub(super) async fn read_materialized(
        &mut self,
        targets: &[String],
        table: &str,
        layout: &Layout,
        filter: target::MvFilter<'_>,
    ) -> Result<Vec<Vec<Value>>> {
        // A live version's table only: a new version's shadow table was built by this run on
        // every target, so its targets cannot have been left apart.
        let every = self.replay_live(table).is_some();
        let mut order: Vec<&String> = targets.iter().filter(|t| *t == SOURCE_TARGET).collect();
        order.extend(targets.iter().filter(|t| *t != SOURCE_TARGET));
        let mut got: Option<Vec<Vec<Value>>> = None;
        let mut last = None;
        for t in order {
            let ts = self.targets[t.as_str()].schema.clone();
            let timeout = self.cfg.target_timeout;
            let r = match self.target_conn(t).await {
                Ok(c) => {
                    match tokio::time::timeout(
                        timeout,
                        c.read_materialized(&ts, table, layout, filter),
                    )
                    .await
                    {
                        Ok(r) => r,
                        Err(_) => Err(anyhow!("timed out after {timeout:?}")),
                    }
                }
                Err(e) => Err(e),
            };
            Metrics::add(&self.metrics.mv_queries, 1);
            match r {
                Ok(rows) if !every => return Ok(rows),
                Ok(rows) => match got.as_mut() {
                    Some(all) => all.extend(rows),
                    None => got = Some(rows),
                },
                Err(e) if server_code(&e).is_some() && !binlog::is_transient(&e) => {
                    return Err(e.context(format!("reading the materialized table on target {t}")))
                }
                Err(e) => {
                    // Unreachable or timed out: the next target holds the same rows — except
                    // inside the replay window, where this target's rows are its own to answer.
                    self.targets.get_mut(t.as_str()).unwrap().conn = None;
                    if every && !self.replay_unread.iter().any(|(v, x)| v == table && x == t) {
                        self.replay_unread.push((table.to_string(), t.clone()));
                    }
                    last = Some(e);
                }
            }
        }
        got.ok_or_else(|| {
            last.unwrap_or_else(|| anyhow!("no target"))
                .context("reading the materialized table: no target answered")
        })
    }

    /// The targets a refresh of `table` reads the materialized rows of (#393): the ones it writes,
    /// and — inside the replay window only — every other target of the live version that is
    /// behind and still owed keys. A target behind resolves nothing of its own while the window
    /// is closed: the targets that are written hold the rows it is owed through (it was handed
    /// every unit of every refresh it missed, `hand_kept_keys`). In the window it may hold rows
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

    /// The targets of this refresh of `table` that did not answer a materialized read inside the
    /// replay window (#393), as targets the refresh failed on before writing: it writes them
    /// nothing, and [`Self::note_refresh`] owes them the whole view. Empty outside the window.
    pub(super) fn replay_unread_failed(
        &self,
        table: &str,
        targets: &[String],
    ) -> Vec<(String, anyhow::Error)> {
        self.replay_unread
            .iter()
            .filter(|(v, t)| v == table && targets.contains(t))
            .map(|(_, t)| {
                let e = anyhow!(
                    "target {t}: its rows of `{table}` did not answer while this run replays \
                     changes the run before it may have applied to other targets only; it is \
                     written nothing now and is owed the whole view"
                );
                (t.clone(), e)
            })
            .collect()
    }

    /// Forgets which targets of `table` did not answer an earlier attempt of its refresh: an
    /// attempt that failed before [`Self::note_refresh`] leaves them, and only the attempt about to
    /// read decides what a target owes (#393). Nothing to do outside the replay window.
    pub(super) fn forget_replay_unread(&mut self, table: &str) {
        if !self.replay_unread.is_empty() {
            self.replay_unread.retain(|(v, _)| v != table);
        }
    }

    /// Takes the targets of `table` that did not answer a materialized read inside the replay
    /// window (`replay_unread`, #393).
    pub(super) fn take_replay_unread(&mut self, table: &str) -> Vec<String> {
        if self.replay_unread.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        self.replay_unread.retain(|(v, t)| {
            if v == table {
                out.push(t.clone());
                false
            } else {
                true
            }
        });
        out
    }

    /// Looks up the units of the rows obtained by replacing every alias in `parts` by its images
    /// (`SELECT DISTINCT <units>` over the view's FROM/WHERE), one statement per combination of
    /// one chunk of images per alias.
    pub(super) async fn lookup(
        &mut self,
        plan: &ViewPlan,
        parts: &[(usize, &KeySet)],
        units: &mut UnitSet,
    ) -> Result<()> {
        struct Part<'a> {
            alias: usize,
            first: String,
            rest: String,
            keys: Vec<&'a Key>,
            per: usize,
            /// The image columns, which bind the keys' values ([`crate::catalog::Column::bind`]).
            cols: Vec<&'a crate::catalog::Column>,
        }
        let mut subs = Vec::new();
        for &(alias, images) in parts {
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
            // A bound string, without the `COLLATE` it carries when the view's own definition has
            // one ([`without_collate`]): a `COLLATE` clause is EXPLICIT, so the view's own meets
            // the parameter's in an error ("Illegal mix of collations", 1267). Without it the
            // view's `COLLATE` decides, exactly as it does in the definition. Losing the
            // collation costs nothing here: the lookup only says which units MAY be affected, and
            // a charset's default collation is its coarsest, so it can over-match (a few units
            // refreshed that the changed row cannot move) but never miss one; each unit it finds
            // is then refreshed by reading the real rows under the real collations.
            let bound: Vec<&str> = if plan.has_explicit_collate {
                cols.iter().map(|c| without_collate(&c.param)).collect()
            } else {
                cols.iter().map(|c| c.param.as_str()).collect()
            };
            subs.push(Part {
                alias,
                first: cols
                    .iter()
                    .zip(&bound)
                    .map(|(c, p)| format!("{p} AS {}", analyze::quote_ident(&c.name)))
                    .collect::<Vec<_>>()
                    .join(", "),
                rest: bound.join(", "),
                keys: images.iter().collect(),
                per: (MAX_FILTER_PARAMS / (parts.len() * cols.len()))
                    .clamp(1, self.cfg.query_chunk),
                cols,
            });
        }
        let parts = subs;
        let counts: Vec<usize> = parts.iter().map(|p| p.keys.len().div_ceil(p.per)).collect();
        // Every combination of one chunk per alias (an odometer over the chunk indexes).
        let mut at = vec![0usize; parts.len()];
        loop {
            let chunks: Vec<&[&Key]> = parts
                .iter()
                .zip(&at)
                .map(|(p, &i)| &p.keys[i * p.per..((i + 1) * p.per).min(p.keys.len())])
                .collect();
            let subst: Vec<(usize, String)> = parts
                .iter()
                .zip(&chunks)
                .map(|(p, chunk)| {
                    let mut derived = format!("(SELECT {}", p.first);
                    for _ in 1..chunk.len() {
                        derived.push_str(" UNION ALL SELECT ");
                        derived.push_str(&p.rest);
                    }
                    derived.push(')');
                    (p.alias, derived)
                })
                .collect();
            let (sql, order) = match subst.as_slice() {
                [(a, derived)] => (plan.lookup_sql(*a, derived), vec![0]),
                _ => plan.lookup_sql_multi(&subst)?,
            };
            // Each value as its column's placeholder takes it (bytes as hex text, #394).
            let params: Vec<Value> = order
                .iter()
                .flat_map(|&k| {
                    let cols = &parts[k].cols;
                    chunks[k]
                        .iter()
                        .flat_map(move |key| key.iter().zip(cols).map(|(d, c)| c.bind(d)))
                })
                .collect();
            let rows: Vec<mysql_async::Row> = self.read_lookup(sql, params).await?;
            Metrics::add(&self.metrics.lookup_queries, 1);
            for r in rows {
                let key: Key = r.unwrap().into_iter().map(Datum::from_value).collect();
                units.insert(key);
            }
            let mut d = 0;
            loop {
                if d == at.len() {
                    return Ok(());
                }
                at[d] += 1;
                if at[d] < counts[d] {
                    break;
                }
                at[d] = 0;
                d += 1;
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::engine::build::tests::*;
    use crate::engine::build::*;
    use crate::engine::connect::role_dsn_tests::*;
    use crate::engine::connect::*;
    use crate::engine::fence::lock_task_tests::*;
    use crate::engine::fence::*;
    use crate::engine::flush::tests::*;
    use crate::engine::flush::*;
    use crate::engine::indexes::tests::*;
    use crate::engine::indexes::*;
    use crate::engine::lag::tests::*;
    use crate::engine::lag::*;
    use crate::engine::plan::tests::*;
    use crate::engine::plan::*;
    use crate::engine::refresh::*;
    use crate::engine::routes::tests::*;
    use crate::engine::routes::*;
    use crate::engine::slots::tests::*;
    use crate::engine::slots::*;
    use crate::engine::startup::managed_service_tests::*;
    use crate::engine::startup::*;
    use crate::engine::state::tests::*;
    use crate::engine::state::*;
    use crate::engine::stream::clock_tests::*;
    use crate::engine::stream::tests::*;
    use crate::engine::stream::*;
    use crate::engine::*;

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
}
