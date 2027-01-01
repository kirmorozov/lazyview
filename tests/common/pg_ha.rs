//! The PostgreSQL HA pair the promotion legs drive (the honest proof: a PG17+ failover logical slot
//! resumes across a REAL `pg_promote`, not a simulated one).
//!
//! `pg.rs` points at a single server from `LAZYVIEW_TEST_PG_DSNS`; this points at the two sides of
//! one streaming primary/standby pair — the `pg<major>-ha` services of `docker-compose.test.yml`.
//! The pair is addressed by its OWN env vars so an HA leg is gated and skipped independently of the
//! single-server grid, by CAPABILITY (are the two DSNs published?), never by a flavor name:
//!
//! * `LAZYVIEW_TEST_PG_HA_PRIMARY_DSN` — a connectable DSN for the primary side.
//! * `LAZYVIEW_TEST_PG_HA_STANDBY_DSN` — a connectable DSN for the standby side. The same DSN
//!   addresses the NEW primary after [`HaPair::promote`], because promotion is in place: the
//!   standby's published port keeps hosting the node, now out of recovery.
//! * `LAZYVIEW_TEST_REQUIRE_PG_HA=1` — turns "no pair published" from a printed SKIP into a
//!   failure, exactly as `LAZYVIEW_TEST_REQUIRE_PG` does for `pg::servers_or_skip`; the CI leg that
//!   requires this pair by name always sets it, so a required leg cannot be left green by a skip.
//!
//! Every wait here is a bounded condition on a value the caller controls (the shared 50 ms
//! `wait_until`), never a `pg_stat_*` count and never a fixed sleep: promotion is confirmed by
//! `pg_is_in_recovery()` going false, hand-off by the standby's own `pg_replication_slots` row
//! reporting the failover slot at the position the test advanced it to, and delivery of the gap by
//! the walreceiver's `flushed_lsn` passing a position the test just read from the primary (PG17
//! renamed that column, and FLUSHED is the honest bar anyway: only flushed WAL survives a promote).
//!
//! Two facts about PG17 measured on this pair shaped this file, and each has a method for it: a
//! freshly created idle failover slot can be refused until it has decoded a newer snapshot record
//! on the primary ([`advance_until_synchronized`](Self::advance_until_synchronized)); synchronization
//! remains asynchronous, so a slot need not be consumed before its copy becomes persistent. A
//! promoted node also keeps naming the vanished standby in `synchronized_standby_slots`, which makes
//! logical decoding wait for a confirmation that can never arrive until the entry is cleared
//! ([`clear_synchronized_standby_slots`](Self::clear_synchronized_standby_slots)).

use std::cell::Cell;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use tokio_postgres::Client;

use super::{pg, wait_until};

/// The bounded budget for a server-side wait: generous on a loaded host, finite always. It has to
/// span several slotsync-worker cycles, which were measured at ~30 s apart on an idle pair, so a
/// budget shorter than a minute can lose a hand-off that is merely waiting for the next cycle.
const WAIT: Duration = Duration::from_secs(180);

/// How long a best-effort `pg_sync_replication_slots()` nudge is allowed to run before the SERVER
/// cancels it. The function retries until every failover slot is sync-ready, so with nothing to sync
/// it returns at once and with something to sync it either finishes or is cut off here; either way a
/// nudge never turns a bounded wait into an unbounded one.
const NUDGE: &str = "2s";

/// The SERVER-side budget for a read that could otherwise wait on the other side of the pair (the
/// primary holds a consumer until the standby named in `synchronized_standby_slots` confirms, so a
/// stalled standby would otherwise stall the test). Generous on a loaded host, finite always.
const STATEMENT_BUDGET: &str = "90s";

/// How long after one write-and-consume round of [`HaPair::advance_until_synchronized`] the next one is
/// due. The hand-over runs on the SERVERS' timers (a snapshot record every ~15 s, a sync worker that
/// naps up to ~30 s), not on the number of rounds, so between rounds the standby's row is only read.
const ROUND_EVERY: Duration = Duration::from_secs(1);

/// How many one-row transactions an advance round writes while the standby has no copy of the slot yet;
/// once there is a temporary copy a round writes one. More transactions do not bring the hand-over
/// closer (measured: 3600 of them in 15 s left the slot's horizon where it was); a round only has to
/// give the server a reason to log its next snapshot and the slot something to decode.
const ADVANCE_BURST: i64 = 300;

/// The two sides of one HA pair, each a connectable DSN.
#[derive(Debug, Clone)]
pub struct HaPair {
    pub primary_dsn: String,
    pub standby_dsn: String,
}

/// The pair for a promotion scenario: `Some` when both DSNs are published, `None` after a printed
/// SKIP when not — unless `LAZYVIEW_TEST_REQUIRE_PG_HA=1`, where a missing pair fails instead.
pub fn pair_or_skip(test: &str) -> Option<HaPair> {
    let dsn = |k: &str| {
        std::env::var(k)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    match (
        dsn("LAZYVIEW_TEST_PG_HA_PRIMARY_DSN"),
        dsn("LAZYVIEW_TEST_PG_HA_STANDBY_DSN"),
    ) {
        (Some(primary_dsn), Some(standby_dsn)) => Some(HaPair {
            primary_dsn,
            standby_dsn,
        }),
        _ => {
            if std::env::var("LAZYVIEW_TEST_REQUIRE_PG_HA").is_ok_and(|v| v.trim() == "1") {
                panic!(
                    "{test}: LAZYVIEW_TEST_REQUIRE_PG_HA=1 but no HA pair is published \
                     (need LAZYVIEW_TEST_PG_HA_PRIMARY_DSN and LAZYVIEW_TEST_PG_HA_STANDBY_DSN)"
                );
            }
            super::skip_scenario(
                test,
                "no PostgreSQL HA pair (LAZYVIEW_TEST_PG_HA_PRIMARY_DSN/STANDBY_DSN unset; \
                 LAZYVIEW_TEST_REQUIRE_PG_HA=1 fails instead)",
            );
            None
        }
    }
}

impl HaPair {
    /// A fresh session on the primary side.
    pub async fn primary(&self) -> Result<Client> {
        pg::connect(&self.primary_dsn)
            .await
            .context("connect to the HA primary")
    }

    /// A fresh session on the standby side — and, after [`promote`](Self::promote), on the same node
    /// as the NEW primary (promotion is in place, so the standby's DSN now reaches a primary).
    pub async fn standby(&self) -> Result<Client> {
        pg::connect(&self.standby_dsn)
            .await
            .context("connect to the HA standby")
    }

    /// The timeline the standby's walreceiver is currently following: the pre-promote timeline. One
    /// scalar state read, not a count.
    pub async fn standby_received_tli(&self) -> Result<i64> {
        let c = self.standby().await?;
        let tli: Option<i64> = c
            // `::bigint` because `pg_stat_wal_receiver.received_tli` is `integer` (int4), and asking
            // for an i64 out of an int4 column is a deserialize ERROR, not a widening conversion.
            .query_opt("SELECT received_tli::bigint FROM pg_stat_wal_receiver", &[])
            .await
            .context("read the standby's received_tli")?
            .map(|r| r.get(0));
        tli.context("the standby is not streaming (pg_stat_wal_receiver has no row)")
    }

    /// The primary's current write position — the LSN a following write is inside of, and the thing
    /// the standby's `received_lsn` is then waited on.
    pub async fn primary_wal_lsn(&self) -> Result<String> {
        let c = self.primary().await?;
        let lsn: String = c
            .query_one("SELECT pg_current_wal_lsn()::text", &[])
            .await
            .context("read the primary's current WAL position")?
            .get(0);
        Ok(lsn)
    }

    /// Ask the standby to run a slot-sync cycle NOW instead of on the slotsync worker's next visit.
    /// `pg_sync_replication_slots()` is the documented manual trigger; it retries until the slots that
    /// existed on the primary when it was called are sync-ready, so it is bounded here by the server's
    /// own `statement_timeout` and its outcome is deliberately ignored — the caller still waits on the
    /// standby's own `pg_replication_slots` row. It helps only while no sync worker runs: beside a running
    /// one it fails at once (`cannot synchronize replication slots concurrently`), and the hand-off
    /// comes with the worker's next cycle, up to ~30 s later.
    async fn nudge_slot_sync(&self) {
        if let Ok(c) = self.standby().await {
            let _ = c
                .batch_execute(&format!(
                    "SET statement_timeout = '{NUDGE}'; SELECT pg_sync_replication_slots()"
                ))
                .await;
        }
    }

    /// Makes the failover slot `slot` (created on the primary, whose changes are published through
    /// `publication`) synchronizable and waits until the STANDBY'S OWN ROW says its copy is usable,
    /// returning how many write-and-consume rounds that took. `scratch` is a table the caller created
    /// for this purpose (it takes the rows that push the slot forward).
    ///
    /// This is the step the intuitive recipe gets wrong. Waiting for the copy right after creating the
    /// slot can hang, because a fresh idle failover slot can be REFUSED on every worker cycle —
    /// measured on this pair, repeated every ~30 s:
    /// `LOG: could not synchronize replication slot "..."` / `DETAIL: Synchronization could lead to
    /// data loss, because the remote slot needs WAL at LSN 0/3000060 and catalog xmin 740, but the
    /// standby has LSN 0/3000060 and catalog xmin 743.` The reason: the physical slot the standby
    /// streams through pins a low `catalog_xmin` on the primary, `pg_create_logical_replication_slot`
    /// INHERITS that value, and the copy the standby is about to make is stamped with the standby's own
    /// newest xid — so the remote horizon PRECEDES the local one and copying it would move the local
    /// slot backward. One consume is not enough either (measured: 403 records decoded and the slot was
    /// still at catalog_xmin 740), because the horizon only lifts when the slot decodes a SNAPSHOT RECORD
    /// (`xl_running_xacts`) written after the new xids, and an active primary logs one every ~15 s.
    /// (Measured on pg17: 300 transactions and a drain left it at 740; one `pg_log_standby_snapshot()`,
    /// one transaction and a drain moved it to 1053.)
    /// Hence: write a few rows, consume everything, ask for a sync cycle, repeat until that happened.
    ///
    /// The bound is [`WAIT`], a time, and never a number of rounds: what a round costs is the disk's
    /// business (150 ms on a CI runner, 20 s on a busy host), while the hand-over needs the next snapshot
    /// record and then a worker that may nap ~30 s and keeps the copy only in a LATER cycle. (40 quick
    /// rounds were 6 s of patience, and a healthy pair whose copy was still temporary failed the leg.)
    ///
    /// The gate is the STANDBY's own row and it must exclude `temporary`: while the copy cannot build a
    /// consistent snapshot the worker keeps it as a temporary slot that reports `synced` and then drops
    /// it, so `synced` alone would pass on a copy that is about to vanish. (The primary's `synced` is
    /// no gate either — see `tests/pgsrc_ha.rs`: it renders `false` even beside a perfect copy.)
    pub async fn advance_until_synchronized(
        &self,
        slot: &str,
        publication: &str,
        scratch: &str,
    ) -> Result<u32> {
        let primary = self.primary().await?;
        // The advance drain can wait on the standby (that is what `synchronized_standby_slots` means on
        // the primary: it holds a consumer until the named standby's slot confirms), so it gets a
        // SERVER-side budget rather than the test's patience: a stalled standby arrives as an error.
        primary
            .batch_execute(&format!("SET statement_timeout = '{STATEMENT_BUDGET}'"))
            .await
            .context("bound the advance session's reads")?;
        let standby = self.standby().await?;
        let started = Instant::now();
        let rounds = Cell::new(0_u32);
        let next_round = Cell::new(started);
        let burst = Cell::new(ADVANCE_BURST);
        let waited = wait_until(
            &format!("the standby's row to call its copy of '{slot}' usable"),
            WAIT,
            || async {
                if Instant::now() >= next_round.get() {
                    let round = rounds.get() + 1;
                    rounds.set(round);
                    advance_round(&primary, slot, publication, scratch, round, burst.get()).await?;
                    self.nudge_slot_sync().await;
                    next_round.set(Instant::now() + ROUND_EVERY);
                }
                // No row: no copy yet. `false`: a copy the worker still holds as temporary.
                let usable: Option<bool> = standby
                    .query_opt(
                        "SELECT coalesce(synced AND NOT temporary, false) \
                         FROM pg_replication_slots WHERE slot_name = $1",
                        &[&slot],
                    )
                    .await
                    .context("read the standby's own verdict on its copy of the failover slot")?
                    .map(|r| r.get(0));
                burst.set(if usable.is_some() { 1 } else { ADVANCE_BURST });
                Ok(usable == Some(true))
            },
        )
        .await;
        if let Err(e) = waited {
            let row = self.standby_copy_state(slot).await;
            return Err(e.context(format!(
                "the standby never took a usable copy of the failover slot '{slot}' in {:.1} s and {} \
                 advance round(s); the standby's row says {row}",
                started.elapsed().as_secs_f64(),
                rounds.get()
            )));
        }
        Ok(rounds.get())
    }

    /// The standby's own account of its copy of `slot` — for a failure message that names the reason
    /// the server gave instead of just "it did not happen". Never a verdict, always a description.
    async fn standby_copy_state(&self, slot: &str) -> String {
        match self.standby().await {
            Ok(c) => c
                .query_opt(
                    "SELECT coalesce(synced::text, '-') || '/' || coalesce(temporary::text, '-') \
                           || '/' || coalesce(confirmed_flush_lsn::text, '-') || '||' \
                           || coalesce(invalidation_reason::text, '-') \
                     FROM pg_replication_slots WHERE slot_name = $1",
                    &[&slot],
                )
                .await
                .ok()
                .flatten()
                .map(|r| r.get::<_, String>(0))
                .unwrap_or_else(|| "<no row on the standby>".to_string()),
            Err(e) => format!("<the standby is not readable: {e}>"),
        }
    }

    /// Wait until the standby's usable copy of failover slot `slot` reports `confirmed_flush_lsn` at
    /// or past `x` (the position the caller advanced the primary's slot to). This is the hand-off proof
    /// before promotion: without it, resuming would test a slot that never carried the position. The
    /// copy must still be `NOT temporary` at that position — a temporary copy is one the worker is
    /// about to drop, so its position proves nothing (see [`advance_until_synchronized`](Self::advance_until_synchronized)).
    pub async fn wait_failover_slot_at(&self, slot: &str, x: &str) -> Result<()> {
        let standby = self.standby().await?;
        self.nudge_slot_sync().await;
        wait_until(
            &format!("the standby's copy of '{slot}' to reach confirmed_flush_lsn >= {x}"),
            WAIT,
            || async {
                // The session is BORROWED across polls — `tokio_postgres::Client` is not `Clone`, and
                // one connection for the whole wait is also the cheaper answer (no reconnect per poll).
                let at_or_past: Option<bool> = standby
                    .query_opt(
                        "SELECT coalesce(synced AND NOT temporary \
                                    AND confirmed_flush_lsn >= $1::text::pg_lsn, false) \
                         FROM pg_replication_slots WHERE slot_name = $2",
                        &[&x, &slot],
                    )
                    .await?
                    .map(|r| r.get(0));
                Ok(at_or_past == Some(true))
            },
        )
        .await
    }

    /// Wait until the standby's walreceiver has FLUSHED WAL up to `lsn`. Before a promotion this is
    /// what makes "the gap is readable on the new primary" a claim about delivered WAL rather than
    /// about hope: the rows the test wrote on the primary have to be on the node being promoted, and
    /// only flushed WAL is there to survive the promotion. (PG17 renamed this column from
    /// `received_lsn` — asking for the old name is an ERROR, not a NULL, so a wrong column here fails
    /// the wait loudly instead of quietly.)
    pub async fn wait_standby_flushed(&self, lsn: &str) -> Result<()> {
        let standby = self.standby().await?;
        wait_until(
            &format!("the standby to flush WAL up to {lsn}"),
            WAIT,
            || async {
                // `$1::text::pg_lsn`, not `$1::pg_lsn`: the position arrives as the TEXT the server
                // printed (the repo's convention for LSNs — `src/pgsrc/slot.rs` reads every `pg_lsn`
                // cell with `::text`), and tokio-postgres refuses to serialize a `&str` as `pg_lsn`.
                // Saying the parameter is text and letting PostgreSQL do the cast is one round trip and
                // no client-side codec.
                let got: Option<bool> = standby
                    .query_opt(
                        "SELECT coalesce(flushed_lsn >= $1::text::pg_lsn, false) \
                         FROM pg_stat_wal_receiver",
                        &[&lsn],
                    )
                    .await?
                    .map(|r| r.get(0));
                Ok(got == Some(true))
            },
        )
        .await
    }

    /// Promote the standby to primary (a real `pg_promote`, not a rewrite), then wait until it
    /// reports it is out of recovery. The old primary is left alive: a switchover is enough to prove
    /// the slot resumes on the new primary.
    pub async fn promote(&self) -> Result<()> {
        let c = self.standby().await?;
        // Ask the server to promote and to wait for it; the verdict below comes from fresh sessions.
        let promoted: bool = c
            .query_one("SELECT pg_promote(true, 60)", &[])
            .await
            .context("pg_promote on the standby")?
            .get(0);
        drop(c);
        if !promoted {
            bail!("pg_promote returned false (the standby did not promote)");
        }
        // ONE session for the whole wait (Client is not Clone, and a reconnect per 50 ms poll against a
        // postmaster that is busy promoting itself is churn for nothing): a backend reads the recovery
        // state from shared memory, so the same connection reports the change.
        let probe = self.standby().await?;
        wait_until("the promoted standby to leave recovery", WAIT, || async {
            let in_recovery: bool = probe
                .query_one("SELECT pg_is_in_recovery()", &[])
                .await?
                .get(0);
            Ok(!in_recovery)
        })
        .await
    }

    /// The promoted node's `synchronized_standby_slots` still names the physical slot of the standby
    /// it used to be, and that slot exists on the OLD primary only. While the entry is set, PG17
    /// makes logical decoding of a failover slot WAIT for that standby's flush confirmation — measured
    /// on this pair as a `pg_logical_slot_peek_binary_changes` that sits in wait event
    /// `Client/WaitForStandbyConfirmation` until `statement_timeout` cancels it. So the resumed slot
    /// cannot be read until an operator clears the entry, which is exactly what a HA manager (Patroni,
    /// pgpool) does on promote.
    ///
    /// This clears it the way an operator does — `ALTER SYSTEM` + `pg_reload_conf()`, NO restart —
    /// which works only because the compose init wrote the value with `ALTER SYSTEM` on the primary
    /// before the basebackup: a command-line `-c` beats `postgresql.auto.conf` and would pin the
    /// promoted node until a restart (`pg_settings.source` stays `command line`, measured). Returns
    /// the value's `pg_settings.source`, so the caller can pin THAT too: `configuration file` is what
    /// makes the restart-free fix possible.
    pub async fn clear_synchronized_standby_slots(&self) -> Result<String> {
        clear_guard(&self.standby_dsn, "the promoted node").await
    }

    /// The same entry on the OLD primary, which a switchover leaves alive and writing. After the
    /// promote the standby it names streams from nobody, so its physical slot there never confirms
    /// again, and a walsender decoding a failover slot on the old primary waits for it forever. A
    /// test that needs the old primary to hand out changes past the fork clears it the same way.
    pub async fn clear_old_primary_synchronized_standby_slots(&self) -> Result<String> {
        clear_guard(&self.primary_dsn, "the old primary").await
    }
}

/// `ALTER SYSTEM SET synchronized_standby_slots = ''` + `pg_reload_conf()` on the node `dsn`
/// reaches, then a bounded wait until the node applies it. Returns where the value came from
/// (`pg_settings.source`): only `configuration file` can be cleared without a restart.
async fn clear_guard(dsn: &str, node: &str) -> Result<String> {
    let c = pg::connect(dsn)
        .await
        .with_context(|| format!("connect to {node}"))?;
    let source: String = c
        .query_one(
            "SELECT source FROM pg_settings WHERE name = 'synchronized_standby_slots'",
            &[],
        )
        .await
        .context("read where synchronized_standby_slots came from")?
        .get(0);
    c.execute("ALTER SYSTEM SET synchronized_standby_slots = ''", &[])
        .await
        .with_context(|| format!("clear {node}'s synchronized_standby_slots"))?;
    c.query_one("SELECT pg_reload_conf()", &[])
        .await
        .with_context(|| format!("reload {node}'s configuration"))?;
    drop(c);
    let probe = pg::connect(dsn)
        .await
        .with_context(|| format!("connect to {node}"))?;
    wait_until(
        &format!("{node} to apply the cleared synchronized_standby_slots"),
        WAIT,
        || async {
            let setting: String = probe
                .query_one(
                    "SELECT setting FROM pg_settings \
                     WHERE name = 'synchronized_standby_slots'",
                    &[],
                )
                .await?
                .get(0);
            Ok(setting.is_empty())
        },
    )
    .await?;
    Ok(source)
}

/// One round of [`HaPair::advance_until_synchronized`]: `transactions` new committed transactions and
/// the drain are ONE step. Writing without consuming leaves the rows unconsumed (and steals them from
/// the gap the test later reads), and consuming without writing decodes nothing new, so the horizon
/// never moves. Each statement is its own transaction.
async fn advance_round(
    primary: &Client,
    slot: &str,
    publication: &str,
    scratch: &str,
    round: u32,
    transactions: i64,
) -> Result<()> {
    for i in 0..transactions {
        let id = i64::from(round) * 1_000_000 + i;
        primary
            .execute(
                &format!("INSERT INTO {scratch}(id, v) VALUES ($1, 'x')"),
                &[&id],
            )
            .await
            .with_context(|| format!("write advance round {round} into {scratch}"))?;
    }
    primary
        .query(
            "SELECT count(*) FROM pg_logical_slot_get_binary_changes( \
               $1, NULL, NULL, 'proto_version', '1', 'publication_names', $2)",
            &[&slot, &publication],
        )
        .await
        .with_context(|| format!("advance the failover slot in round {round}"))?;
    Ok(())
}
