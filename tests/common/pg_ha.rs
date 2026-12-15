//! The PostgreSQL HA pair the promotion legs drive (the pg-ha plan's honest H3/H5 proof: a PG17+
//! failover logical slot resumes across a REAL `pg_promote`, not a simulated one).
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
//! the walreceiver's `received_lsn` passing a position the test just read from the primary.
//!
//! Two facts about PG17 measured on this pair shaped this file, and each has a method for it:
//! the failover slot must be *synchronized* before the standby's catalog horizon moves past it
//! ([`wait_failover_slot_synced`](Self::wait_failover_slot_synced)), and a promoted node keeps
//! naming the vanished standby in `synchronized_standby_slots`, which makes logical decoding wait
//! for a confirmation that can never arrive until the entry is cleared
//! ([`clear_synchronized_standby_slots`](Self::clear_synchronized_standby_slots)).

use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio_postgres::Client;

use super::{pg, wait_until};

/// The bounded budget for a server-side wait: generous on a loaded host, finite always.
const WAIT: Duration = Duration::from_secs(120);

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
            .query_opt("SELECT received_tli FROM pg_stat_wal_receiver", &[])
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

    /// Wait until the failover logical slot `slot` (created on the primary) has appeared on the
    /// standby as a SYNCED copy, at ANY position. Call this RIGHT AFTER creating the slot and
    /// BEFORE any catalog churn: once the standby's `catalog_xmin` advances past the slot's, the
    /// sync worker refuses to synchronize it forever ("Synchronization could lead to data loss"), so
    /// the copy has to be established while the standby is still idle. The gate is the STANDBY's own
    /// row — the primary's `synced` column is documented (docs 17 §52.19, and `tests/pgsrc_ha.rs`)
    /// to render `false` even for a perfect configuration, and gating on it hangs the leg.
    pub async fn wait_failover_slot_synced(&self, slot: &str) -> Result<()> {
        let standby = self.standby().await?;
        wait_until(
            &format!("failover slot '{slot}' to synchronize to the standby"),
            WAIT,
            || {
                let (standby, slot) = (standby.clone(), slot);
                async move {
                    let synced: Option<bool> = standby
                        .query_opt(
                            "SELECT synced FROM pg_replication_slots WHERE slot_name = $1",
                            &[&slot],
                        )
                        .await?
                        .map(|r| r.get(0));
                    Ok(synced == Some(true))
                }
            },
        )
        .await
    }

    /// Wait until the standby's synced copy of failover slot `slot` reports `confirmed_flush_lsn` at
    /// or past `x` (the position the caller advanced the primary's slot to). This is the hand-off
    /// proof before promotion: without it, resuming would test a slot that never carried the position.
    pub async fn wait_failover_slot_at(&self, slot: &str, x: &str) -> Result<()> {
        let standby = self.standby().await?;
        wait_until(
            &format!("the standby's copy of '{slot}' to reach confirmed_flush_lsn >= {x}"),
            WAIT,
            || {
                let (standby, slot, x) = (standby.clone(), slot, x);
                async move {
                    let at_or_past: Option<bool> = standby
                        .query_opt(
                            "SELECT synced AND confirmed_flush_lsn >= $1::pg_lsn \
                             FROM pg_replication_slots WHERE slot_name = $2",
                            &[&x, &slot],
                        )
                        .await?
                        .map(|r| r.get(0));
                    Ok(at_or_past == Some(true))
                }
            },
        )
        .await
    }

    /// Wait until the standby's walreceiver has RECEIVED WAL up to `lsn`. Before a promotion this is
    /// what makes "the gap is readable on the new primary" a claim about delivered WAL rather than
    /// about hope: the rows the test wrote on the primary have to be on the node being promoted.
    pub async fn wait_standby_received(&self, lsn: &str) -> Result<()> {
        let standby = self.standby().await?;
        wait_until(
            &format!("the standby to receive WAL up to {lsn}"),
            WAIT,
            || {
                let (standby, lsn) = (standby.clone(), lsn);
                async move {
                    let got: Option<bool> = standby
                        .query_opt(
                            "SELECT coalesce(received_lsn >= $1::pg_lsn, false) \
                             FROM pg_stat_wal_receiver",
                            &[&lsn],
                        )
                        .await?
                        .map(|r| r.get(0));
                    Ok(got == Some(true))
                }
            },
        )
        .await
    }

    /// Promote the standby to primary (a real `pg_promote`, not a rewrite), then wait until it
    /// reports it is out of recovery. The old primary is left alive: a switchover is enough to prove
    /// the slot resumes on the new primary, and the later hard-failover step is
    /// [`stop_primary`](Self::stop_primary).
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
        wait_until(
            "the promoted standby to leave recovery",
            WAIT,
            || async {
                let c = self.standby().await?;
                let in_recovery: bool =
                    c.query_one("SELECT pg_is_in_recovery()", &[]).await?.get(0);
                Ok(!in_recovery)
            },
        )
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
        let c = self.standby().await?;
        let source: String = c
            .query_one(
                "SELECT source FROM pg_settings WHERE name = 'synchronized_standby_slots'",
                &[],
            )
            .await
            .context("read where synchronized_standby_slots came from")?
            .get(0);
        c.execute(
            "ALTER SYSTEM SET synchronized_standby_slots = ''",
            &[],
        )
        .await
        .context("clear the promoted node's synchronized_standby_slots")?;
        c.query_one("SELECT pg_reload_conf()", &[])
            .await
            .context("reload the promoted node's configuration")?;
        drop(c);
        let probe = self.standby().await?;
        wait_until(
            "the promoted node to apply the cleared synchronized_standby_slots",
            WAIT,
            || {
                let probe = probe.clone();
                async move {
                    let setting: String = probe
                        .query_one(
                            "SELECT setting FROM pg_settings \
                             WHERE name = 'synchronized_standby_slots'",
                            &[],
                        )
                        .await?
                        .get(0);
                    Ok(setting.is_empty())
                }
            },
        )
        .await?;
        Ok(source)
    }

    /// Stop the (old) primary so a following promotion is a true FAILOVER and not a switchover. The
    /// command comes from the harness runner (`LAZYVIEW_TEST_PG_HA_STOP_PRIMARY_CMD`), so this file
    /// stays free of container-runtime specifics; unset means "stop is unavailable" and the caller
    /// falls back to [`promote`](Self::promote). Not used by the first (switchover) test.
    #[allow(dead_code)]
    pub fn stop_primary(&self) -> Result<Option<String>> {
        match std::env::var("LAZYVIEW_TEST_PG_HA_STOP_PRIMARY_CMD")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
        {
            Some(cmd) => {
                let out = std::process::Command::new("sh")
                    .arg("-c")
                    .arg(&cmd)
                    .output()
                    .with_context(|| format!("run LAZYVIEW_TEST_PG_HA_STOP_PRIMARY_CMD ({cmd})"))?;
                if !out.status.success() {
                    bail!(
                        "stopping the HA primary failed ({}): {}",
                        out.status,
                        String::from_utf8_lossy(&out.stderr)
                    );
                }
                Ok(Some(String::from_utf8_lossy(&out.stdout).into_owned()))
            }
            None => Ok(None),
        }
    }
}
