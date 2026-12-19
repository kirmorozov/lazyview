use super::*;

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
/// Poll period of the quiet wait (the harness cap).
const QUIET_POLL: Duration = Duration::from_millis(50);
/// How long after the last real change the save streams must fall quiet: many times the save
/// cadence, so a healthy settle (a flush finishing, a probe in flight) passes and a self-
/// sustaining save loop never does.
const QUIET_SETTLE: Duration = Duration::from_secs(4);
/// The bound of the quiet wait: a loop that never goes quiet fails here even if it somehow
/// stayed under [`SAVE_STORM`] between polls.
const QUIET_BOUND: Duration = Duration::from_secs(30);
/// Climbs this many saves past the last settled reading are the bug, not a tail: three cadence
/// ticks with nothing to say.
const SAVE_STORM: u64 = 3;

/// The wait of #853: every engine's `position_saves` stops moving. Fails fast (naming the
/// climb) once any engine gains [`SAVE_STORM`] saves with no real work, and fails at
/// [`QUIET_BOUND`] otherwise. Every real change the caller made is already converged before
/// this is asked, so an engine with work left is an engine inventing it.
async fn wait_saves_quiet(engines: &[&Engine]) -> Result<()> {
    let started = std::time::Instant::now();
    let base: Vec<u64> = engines
        .iter()
        .map(|e| e.snapshot().position_saves)
        .collect();
    let mut last = base.clone();
    let mut settled = std::time::Instant::now();
    loop {
        tokio::time::sleep(QUIET_POLL).await;
        let now: Vec<u64> = engines
            .iter()
            .map(|e| e.snapshot().position_saves)
            .collect();
        for (i, n) in now.iter().enumerate() {
            ensure!(
                n.saturating_sub(last[i]) < SAVE_STORM,
                "engine {} keeps saving with nothing to apply: position_saves climbed \
                 {last}->{n} ({} since the run settled) with no real work on the source — \
                 each instance is answering the other's saves with a save of its own (#853)",
                engines[i].label,
                n - base[i],
                last = last[i],
            );
            if n != &last[i] {
                settled = std::time::Instant::now();
            }
        }
        if now == last && settled.elapsed() >= QUIET_SETTLE {
            return Ok(());
        }
        last = now;
        ensure!(
            started.elapsed() < QUIET_BOUND,
            "the position saves never fell quiet within {QUIET_BOUND:?}: position_saves \
             {base:?} -> {last:?} (#853 save loop)"
        );
    }
}

/// One schema, two instances of one lazyview deployment (different `LAZYVIEW_INSTANCE_ID`s, the
/// issue's own shape): both keep the same view, each saves its own status row. An otherwise
/// idle source must leave BOTH quiet: each real change is applied and saved by each instance
/// (asserted below, so the fix cannot be "saves stopped"), and when the changes stop the saves
/// stop with them.
#[test]
fn reg_two_instances_one_schema_quiet_when_idle() {
    scenario(
        "reg_two_instances_one_schema_quiet_when_idle",
        |ctx| async move {
            let specs = [ViewSpec::new(
                "r_idle",
                Kind::Incremental,
                "SELECT id, customer_id, status FROM orders WHERE status = 'paid'",
            )];
            let (db, mut a) = setup(
                &ctx,
                "reg_853_same",
                &[],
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
                exec(
                    &mut src,
                    &format!("INSERT INTO orders VALUES ({id}, 1, 'paid')"),
                )
                .await?;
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
                    "SELECT id, customer_id, status FROM orders WHERE status = 'paid'",
                )]
            };
            let (db_a, mut a) = setup(
                &ctx,
                "reg_853_dep_a",
                &[],
                &specs(),
                &[("LAZYVIEW_POSITION_PERSIST_MS", PERSIST_MS)],
            )
            .await?;
            let (db_b, mut b) = setup(
                &ctx,
                "reg_853_dep_b",
                &[],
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
                    &format!("INSERT INTO orders VALUES ({id}, 1, 'paid')"),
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
