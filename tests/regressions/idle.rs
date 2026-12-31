use super::*;

use std::sync::{Arc, Mutex};
use std::time::Instant;

use lazyview::source::Position;

/// #853: two idle instances on one source kept each other saving their position.
///
/// Each position save is a small transaction on the source (a `binlog_cursor` rewrite, or the
/// fixed-size pair the price probe sends). The other instance read every one of those saves as
/// activity that forced a save of its own — `txn_foreign` armed `persist_needed` for any
/// transaction that was not THIS engine's own bookkeeping named in ITS OWN schema, and the other
/// instance's `_lazyview_status` row is exactly such a transaction — so each save made the
/// source busy for the other, which answered with a save, one transaction per persist interval
/// and instance, forever: the reporter's "in a test with three engines on one server the control
/// connection never fell quiet, with one engine it always does".
///
/// The fix arms the save only on a transaction that carries a change a view reads
/// (`txn_view_seen`), and saves a position that moved over nothing a view reads at the idle
/// backstop cadence instead (`idle_save_interval`, a floor of [`IDLE_SAVE_FLOOR`]).
///
/// The measure is the engine's own `position_saves` counter (#853): statements of the position
/// that landed on the source. The wait is on the condition itself (the save stream falling
/// quiet), bounded, polled at 50 ms, and fails fast once an engine's counter climbs by
/// [`SAVE_STORM`] with no real work — the climb IS the bug, so red does not burn the whole
/// bound.
const PERSIST_MS: &str = "200";
/// Neutral fixture used by both shapes: `entities (id, grp)` is the same kind of table and column
/// naming the other regression suites use, without the orders/customer/status vocabulary.
const IDLE_DDL: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL)",
    "INSERT INTO entities VALUES (10, 1), (11, 2)",
];
/// Observe three whole persist periods after the engine's own save tail has had one period to
/// drain. These are counts of the engine's configured cadence, not wall-clock settle windows.
const QUIET_PERIODS: u32 = 3;
/// The shared wait's bound is derived from the same configured interval. It is deliberately
/// generous compared with lead-in + three quiet periods + the fail-fast storm allowance.
const QUIET_BOUND_PERIODS: u32 = 64;
/// Climbs this many saves past the idle window's baseline are the bug, not a tail: three cadence
/// ticks with nothing to say.
const SAVE_STORM: u64 = 3;

/// The counters and the engine-owned cadence observed by [`wait_saves_quiet`]. The metrics are
/// owned by the handles so the shared `wait_until` closure can poll without borrowing `&mut`
/// engines across its `FnMut` boundary.
struct SaveQuiet {
    metrics: Vec<Arc<lazyview::Metrics>>,
    labels: Vec<String>,
    periods: Vec<Duration>,
    started: Instant,
    lead_in: bool,
    base: Vec<u64>,
    last: Vec<u64>,
    quiet_since: Vec<Instant>,
}

impl SaveQuiet {
    fn new(engines: &[&Engine]) -> Self {
        let metrics: Vec<Arc<lazyview::Metrics>> =
            engines.iter().map(|e| Arc::clone(&e.metrics)).collect();
        let labels = engines.iter().map(|e| e.label.clone()).collect();
        let periods = engines
            .iter()
            .map(|e| e.cfg.position_persist_interval)
            .collect();
        let base: Vec<u64> = metrics
            .iter()
            .map(|m| m.snapshot().position_saves)
            .collect();
        let started = Instant::now();
        Self {
            metrics,
            labels,
            periods,
            started,
            lead_in: true,
            last: base.clone(),
            base,
            quiet_since: vec![started; engines.len()],
        }
    }

    /// One shared-wait poll. The first period is lead-in: real work that the caller just converged
    /// can still finish a save or a price probe. The measured window then starts at that baseline;
    /// every engine must be flat for three whole periods of ITS OWN configured interval.
    fn poll(&mut self) -> Result<bool> {
        let now: Vec<u64> = self
            .metrics
            .iter()
            .map(|m| m.snapshot().position_saves)
            .collect();
        if self.lead_in {
            let drained = self
                .periods
                .iter()
                .all(|period| self.started.elapsed() >= *period);
            if !drained {
                self.last = now;
                return Ok(false);
            }
            self.base = now.clone();
            self.last = now;
            let at = Instant::now();
            self.quiet_since = vec![at; self.periods.len()];
            self.lead_in = false;
            return Ok(false);
        }

        for (i, n) in now.iter().enumerate() {
            let climbed = n.saturating_sub(self.base[i]);
            let last = self.base[i];
            ensure!(
                climbed < SAVE_STORM,
                "engine {} keeps saving with nothing to apply: position_saves climbed \
                 {last}->{n} ({climbed} since the run settled) with no real work on the source — \
                 something no view reads keeps arming its save: another instance's saves (#853) \
                 or a neighbor's DDL (#982)",
                self.labels[i],
            );
        }
        for (i, n) in now.iter().enumerate() {
            if n != &self.last[i] {
                self.last[i] = *n;
                self.quiet_since[i] = Instant::now();
            }
        }
        Ok(self.periods.iter().enumerate().all(|(i, period)| {
            now[i] == self.last[i] && self.quiet_since[i].elapsed() >= *period * QUIET_PERIODS
        }))
    }
}

/// A neighbor on the same server changing its own schema (#982): one DDL statement per poll of
/// the shared wait, a table no view reads created and dropped in turn — what a neighbor
/// deployment's setup and view builds (CREATE, RENAME, DROP) put in every engine's stream on a
/// shared server.
struct NeighborDdl {
    conn: mysql_async::Conn,
    created: bool,
    statements: u64,
}

impl NeighborDdl {
    async fn step(&mut self) -> Result<()> {
        let stmt = if self.created {
            "DROP TABLE aside"
        } else {
            "CREATE TABLE aside (id INT PRIMARY KEY)"
        };
        exec(&mut self.conn, stmt).await?;
        self.created = !self.created;
        self.statements += 1;
        Ok(())
    }
}

/// The wait of #853: every engine's `position_saves` stays flat for three whole persist periods
/// of its own `LAZYVIEW_POSITION_PERSIST_MS` configuration. The shared bounded condition wait
/// does the polling; a save storm fails fast with the original #853 message once an engine gains
/// [`SAVE_STORM`] saves since the measured idle window began.
async fn wait_saves_quiet(engines: &[&Engine]) -> Result<()> {
    wait_saves_quiet_beside(engines, None).await.map(drop)
}

/// [`wait_saves_quiet`] while `neighbor` changes its schema once per poll, from the first poll of
/// the lead-in to the last of the quiet window (#982). Returns how many statements it ran.
async fn wait_saves_quiet_beside(
    engines: &[&Engine],
    neighbor: Option<NeighborDdl>,
) -> Result<u64> {
    let period = engines
        .iter()
        .map(|e| e.cfg.position_persist_interval)
        .max()
        .context("wait_saves_quiet needs at least one engine")?;
    ensure!(
        !period.is_zero(),
        "the engine persist interval must be non-zero"
    );
    let bound = period * QUIET_BOUND_PERIODS;
    let state = Arc::new(Mutex::new(SaveQuiet::new(engines)));
    let neighbor = Arc::new(tokio::sync::Mutex::new(neighbor));
    wait_until(
        &format!("position_saves to stay flat for {QUIET_PERIODS} whole engine persist periods"),
        bound,
        || {
            let (state, neighbor) = (Arc::clone(&state), Arc::clone(&neighbor));
            async move {
                if let Some(n) = neighbor.lock().await.as_mut() {
                    n.step().await?;
                }
                state.lock().unwrap().poll()
            }
        },
    )
    .await?;
    let statements = neighbor.lock().await.as_ref().map_or(0, |n| n.statements);
    Ok(statements)
}

/// Wait for the engine's own save stream to be quiet within one binlog file.
///
/// A rotation is server-wide freshness work, not a save caused by this test's neighbor. When the
/// saved file changes, rebase the observation without restarting the quiet clock; a same-file save
/// or probe still restarts it. This keeps the wait meaningful beside other tests that flush binlogs.
async fn wait_saved_quiet(db: &Db, engine: &Engine) -> Result<()> {
    let period = engine.cfg.position_persist_interval;
    ensure!(
        !period.is_zero(),
        "the engine persist interval must be non-zero"
    );
    let bound = period * QUIET_BOUND_PERIODS;
    let saved = soakchaos::saved_position(db).await?;
    let saves = engine.snapshot().position_saves;
    let state = Arc::new(Mutex::new((saved, saves, Instant::now())));
    wait_until(
        &format!(
            "saved position and save counter to stay flat within one binlog file for {QUIET_PERIODS} whole engine persist periods"
        ),
        bound,
        || {
            let (state, db, engine) = (Arc::clone(&state), db, engine);
            async move {
                let saved = soakchaos::saved_position(db).await?;
                let saves = engine.snapshot().position_saves;
                let mut state = state.lock().unwrap();
                if saved.file != state.0.file {
                    // A new file is a rotation. Rebase, but do not reset the quiet clock.
                    state.0 = saved;
                    state.1 = saves;
                } else if saved != state.0 || saves != state.1 {
                    state.0 = saved;
                    state.1 = saves;
                    state.2 = Instant::now();
                }
                Ok(state.2.elapsed() >= period * QUIET_PERIODS)
            }
        },
    )
    .await
}

/// The unread DDL must not be saved past in its own binlog file. A later file is a rotation, which
/// is allowed to make the resume point fresh without saying anything about the neighbor's DDL.
fn ensure_saved_not_past_ddl(saved: &Position, ddl_at: &Position, what: &str) -> Result<()> {
    ensure!(
        saved.file != ddl_at.file || saved < ddl_at,
        "{what}: saved {saved}, DDL {ddl_at}; only a later binlog file may pass the unread DDL through rotation"
    );
    Ok(())
}

/// A counter climb is evidence against the test only while the saved file is unchanged. A file
/// change rebases the observation because it is the rotation's own position save.
fn ensure_no_same_file_save(
    before_saves: u64,
    before_saved: &Position,
    after_saves: u64,
    after_saved: &Position,
    what: &str,
) -> Result<()> {
    if before_saved.file == after_saved.file {
        ensure!(
            after_saves == before_saves,
            "{what}: position_saves {before_saves} -> {after_saves} without a binlog rotation (saved {before_saved} -> {after_saved})"
        );
    }
    Ok(())
}

/// One schema, two instances of one lazyview deployment (different `LAZYVIEW_INSTANCE_ID`s).
/// Green before the fix by design: same-schema bookkeeping was already exempt from `txn_foreign`
/// (the exemption covers a transaction in the engine's own schema), so the save-storm loop of
/// #853 never happened in this shape. What this test pins is the other half of the fix: when
/// both instances DO have real work on a view-read table, each must still save its position
/// (asserted below, so the fix cannot be "saves stopped" by over-suppressing). And when the
/// changes stop, the saves stop with them.
#[test]
fn reg_two_instances_one_schema_quiet_when_idle() {
    scenario(
        "reg_two_instances_one_schema_quiet_when_idle",
        |ctx| async move {
            let specs = [ViewSpec::new(
                "r_idle",
                Kind::Incremental,
                "SELECT id, grp FROM entities",
            )];
            let (db, mut a) = setup_views(
                &ctx,
                "reg_853_same",
                IDLE_DDL,
                &specs,
                &[
                    ("LAZYVIEW_INSTANCE_ID", "idle-a"),
                    ("LAZYVIEW_POSITION_PERSIST_MS", PERSIST_MS),
                ],
            )
            .await?;
            // The second instance of the same deployment: same schema, same view, its own instance
            // id (the issue's "two lazyview instances with different instance ids on one otherwise
            // idle source").
            let mut b = ctx.start_engine(
                &db,
                &[
                    ("LAZYVIEW_INSTANCE_ID", "idle-b"),
                    ("LAZYVIEW_POSITION_PERSIST_MS", PERSIST_MS),
                ],
            )?;
            let mut src = db.conn().await?;
            a.wait_caught_up(&mut src, t_ready()).await?;
            b.wait_caught_up(&mut src, t_ready()).await?;
            let a0 = a.snapshot().position_saves;
            let b0 = b.snapshot().position_saves;

            // Drive real work: five inserts, each converged by BOTH instances (the comparison is
            // only honest at convergence, and convergence is what the idle phase then asserts from).
            for k in 0..5u32 {
                let id = 900 + k as i64;
                exec(&mut src, &format!("INSERT INTO entities VALUES ({id}, 1)")).await?;
                a.wait_caught_up(&mut src, t_catchup()).await?;
                b.wait_caught_up(&mut src, t_catchup()).await?;
            }
            let a1 = a.snapshot().position_saves;
            let b1 = b.snapshot().position_saves;
            ensure!(
                a1 > a0 && b1 > b0,
                "real changes did not make the instances save their position: position_saves \
             a {a0}->{a1}, b {b0}->{b1} — idle-quietness achieved by never saving is not the fix"
            );
            ctx.log(format!(
                "real work saved: a {a0}->{a1}, b {b0}->{b1}; now idle"
            ));

            // The idle phase: with the last change converged, nothing may keep saving.
            wait_saves_quiet(&[&a, &b]).await?;
            a.stop().await?;
            b.stop().await?;
            Ok(())
        },
    )
}

/// The reporter's observation itself ("a test with three engines on one server": here two
/// deployments on one server, each with its own schema, its own meta tables and its own
/// instance). Each deployment's every write — its status-row save above all — is foreign to the
/// other, which is the shape that armed the other's save forever. Instance B's view tables see
/// no traffic at all, so B has no reason to save during A's busy phase beyond a startup tail.
#[test]
fn reg_two_deployments_one_server_quiet_when_idle() {
    scenario(
        "reg_two_deployments_one_server_quiet_when_idle",
        |ctx| async move {
            let specs = || {
                vec![ViewSpec::new(
                    "r_idle",
                    Kind::Incremental,
                    "SELECT id, grp FROM entities",
                )]
            };
            let (db_a, mut a) = setup_views(
                &ctx,
                "reg_853_dep_a",
                IDLE_DDL,
                &specs(),
                &[("LAZYVIEW_POSITION_PERSIST_MS", PERSIST_MS)],
            )
            .await?;
            let (db_b, mut b) = setup_views(
                &ctx,
                "reg_853_dep_b",
                IDLE_DDL,
                &specs(),
                &[("LAZYVIEW_POSITION_PERSIST_MS", PERSIST_MS)],
            )
            .await?;
            let mut src_a = db_a.conn().await?;
            let mut src_b = db_b.conn().await?;
            a.wait_caught_up(&mut src_a, t_ready()).await?;
            b.wait_caught_up(&mut src_b, t_ready()).await?;
            let a0 = a.snapshot().position_saves;
            let b0 = b.snapshot().position_saves;

            // Instance A is the busy one: real changes on ITS source, each converged. Instance B
            // reads every one of them (and every one of A's saves) as foreign traffic that touches
            // no table of any of B's views.
            for k in 0..5u32 {
                let id = 900 + k as i64;
                exec(
                    &mut src_a,
                    &format!("INSERT INTO entities VALUES ({id}, 1)"),
                )
                .await?;
                a.wait_caught_up(&mut src_a, t_catchup()).await?;
            }
            let a1 = a.snapshot().position_saves;
            ensure!(
                a1 > a0,
                "sanity: the busy instance never saved its position during real work: {a0}->{a1}"
            );
            b.wait_caught_up(&mut src_b, t_catchup()).await?;
            ctx.log(format!(
                "instance A busy phase done (position_saves {a0}->{a1}); instance B ({b0}->{}) \
             must have stayed quiet through it",
                b.snapshot().position_saves
            ));
            // B had nothing to apply: its row must not have moved beyond its start. A save or two
            // is tolerated (a startup tail, a re-anchor), a stream is the bug.
            let b_saved = b.snapshot().position_saves.saturating_sub(b0);
            ensure!(
                b_saved < SAVE_STORM,
                "the idle instance saved {b_saved} times (from {b0}) while only the OTHER \
             instance's source saw traffic: A's saves (and A's rows) are foreign to B, and a \
             foreign transaction that touches no table of any of B's views must not arm B's \
             save (#853)"
            );

            // Both quiet now, with A's last writes fully converged.
            wait_saves_quiet(&[&a, &b]).await?;
            a.stop().await?;
            b.stop().await?;
            Ok(())
        },
    )
}

/// #982: an idle engine beside a neighbor that changes its own schema. Every statement on the
/// server is in this engine's stream. #901's design (#853) arms the save from a statement only
/// when its re-plan reaches a view, and leaves a position that moved over anything else to the
/// idle cadence; the merged arm stayed unconditional, so a neighbor's DDL made an idle engine save
/// once per persist interval for as long as it ran. The two shapes above went red that way
/// whenever they shared a server and one's idle window met the other's setup or view builds. Here
/// the neighbor's DDL runs through the whole idle window, one statement per poll, on a table no
/// view reads, in a schema of its own.
#[test]
fn reg_idle_engine_quiet_beside_neighbor_ddl() {
    scenario(
        "reg_idle_engine_quiet_beside_neighbor_ddl",
        |ctx| async move {
            let specs = [ViewSpec::new(
                "r_idle",
                Kind::Incremental,
                "SELECT id, grp FROM entities",
            )];
            let (db, mut a) = setup_views(
                &ctx,
                "reg_982_idle",
                IDLE_DDL,
                &specs,
                &[("LAZYVIEW_POSITION_PERSIST_MS", PERSIST_MS)],
            )
            .await?;
            let side = ctx.new_db("reg_982_side").await?;
            let mut src = db.conn().await?;
            let mut neighbor = NeighborDdl {
                conn: side.conn().await?,
                created: false,
                statements: 0,
            };
            // The engine reads the neighbor's statements: it applies past one before the window
            // opens, and past every one after it closes.
            neighbor.step().await?;
            a.wait_caught_up(&mut src, t_catchup()).await?;
            let n = wait_saves_quiet_beside(&[&a], Some(neighbor)).await?;
            a.wait_caught_up(&mut src, t_catchup()).await?;
            ctx.log(format!(
                "the neighbor changed its schema {n} times in the idle window; the engine applied \
                 every statement and saved for none"
            ));
            a.stop().await?;
            Ok(())
        },
    )
}

/// An unread neighbor DDL is replayed after a crash without arming a save or changing a view.
/// The view-read UPDATE before it establishes a known saved position and resets the idle cadence;
/// the two neighbor statements then prove both the first read and the restart's re-read are quiet.
/// Saves made solely because another session rotated the binlog are freshness work, not evidence
/// against this property: same-file saves and same-file positions past the DDL are still refused.
#[test]
fn reg_idle_neighbor_ddl_resume_is_idempotent() {
    scenario("reg_idle_neighbor_ddl_resume", |ctx| async move {
        let specs = [ViewSpec::new(
            "r_idle",
            Kind::Incremental,
            "SELECT id, grp FROM entities",
        )];
        let ov = [("LAZYVIEW_POSITION_PERSIST_MS", "1000")];
        let (db, mut a) = setup_views(&ctx, "reg_idle_resume", IDLE_DDL, &specs, &ov).await?;
        let side = ctx.new_db("reg_idle_resume_side").await?;
        let mut src = db.conn().await?;
        let mut side_c = side.conn().await?;

        // A real view-read write makes the next save due now. Wait for that save, not for a
        // fixed window, and let its tail drain before measuring the unread DDL.
        exec(&mut src, "UPDATE entities SET grp = grp + 1 WHERE id = 10").await?;
        a.wait_caught_up(&mut src, t_catchup()).await?;
        let saved_mark = server_position(&mut src).await?;
        wait_until(
            "the view-read save before the neighbor DDL",
            t_catchup(),
            || {
                let (db, mark) = (&db, saved_mark.clone());
                async move { Ok(soakchaos::saved_position(db).await? >= mark) }
            },
        )
        .await?;
        wait_saved_quiet(&db, &a).await?;
        let before_rows: Vec<(i64, i64)> =
            typed_rows(&mut src, "SELECT id, grp FROM r_idle ORDER BY id").await?;
        let saves0 = a.snapshot().position_saves;
        let saved0 = soakchaos::saved_position(&db).await?;

        exec(&mut side_c, "CREATE TABLE aside (id INT PRIMARY KEY)").await?;
        let ddl_at = server_position(&mut side_c).await?;
        // Applied is the condition for the first read; it is deliberately not a saved-position
        // wait. The unread DDL must not be saved past in its own file, and its counter must stay
        // flat unless a rotation rebased the observation.
        a.wait_applied(&ddl_at, t_catchup()).await?;
        let saves1 = a.snapshot().position_saves;
        let saved1 = soakchaos::saved_position(&db).await?;
        ensure_no_same_file_save(
            saves0,
            &saved0,
            saves1,
            &saved1,
            "the unread DDL armed a position save",
        )?;
        ensure_saved_not_past_ddl(
            &saved1,
            &ddl_at,
            "the unread DDL was saved before the crash",
        )?;
        a.crash().await?;
        let saved_crash = soakchaos::saved_position(&db).await?;
        ensure_saved_not_past_ddl(&saved_crash, &ddl_at, "the crash saved past the unread DDL")?;

        // The restart resumes from saved_crash, so reaching ddl_at proves that it re-read the
        // neighbor's CREATE. A second unread DROP checks the same rule in the new process.
        let mut b = ctx.start_engine(&db, &ov)?;
        b.wait_applied(&ddl_at, t_catchup()).await?;
        let saves_restart = b.snapshot().position_saves;
        let saved_restart = soakchaos::saved_position(&db).await?;
        ensure_saved_not_past_ddl(
            &saved_restart,
            &ddl_at,
            "the restarted read of the unread DDL armed a save",
        )?;
        exec(&mut side_c, "DROP TABLE aside").await?;
        let ddl2_at = server_position(&mut side_c).await?;
        b.wait_applied(&ddl2_at, t_catchup()).await?;
        let saves2 = b.snapshot().position_saves;
        let saved2 = soakchaos::saved_position(&db).await?;
        ensure_no_same_file_save(
            saves_restart,
            &saved_restart,
            saves2,
            &saved2,
            "the restarted unread DDL armed a position save",
        )?;
        ensure_saved_not_past_ddl(&saved2, &ddl2_at, "the restarted unread DROP was saved")?;

        wait_ready(&mut src, &mut b, &["r_idle"], t_ready()).await?;
        verify(&ctx, &mut b, &db, &specs, "after unread DDL replay").await?;
        let after_rows: Vec<(i64, i64)> =
            typed_rows(&mut src, "SELECT id, grp FROM r_idle ORDER BY id").await?;
        ensure!(
            after_rows == before_rows,
            "the neighbor DDL changed the view: before {before_rows:?}, after {after_rows:?}"
        );
        ensure!(
            b.snapshot().full_rebuilds == 0,
            "the unread DDL replay rebuilt a view: {}",
            b.snapshot().full_rebuilds
        );
        let log = std::fs::read_to_string(&b.log_path)?;
        ensure!(
            log.contains("resuming existing materialized table"),
            "the restart did not resume the existing view; log:\n{log}"
        );
        let bad: Vec<&str> = log
            .lines()
            .filter(|line| {
                line.split_whitespace()
                    .any(|field| field == "WARN" || field == "ERROR")
            })
            .collect();
        ensure!(
            bad.is_empty(),
            "WARN/ERROR after the restart: {bad:?}\n{log}"
        );
        ctx.log(format!(
            "unread DDL replay: saves {saves0}->{saves1} before crash, {saves_restart}->{saves2} \
             after restart; saved {saved0} < {ddl_at}; view rows unchanged"
        ));
        b.stop().await?;
        Ok(())
    })
}
