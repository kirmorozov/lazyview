//! The PostgreSQL HA pair the promotion legs drive (task pg-ha: the honest H3/H5 proof that a
//! PG17+ failover logical slot resumes across a REAL `pg_promote`, not a simulated one).
//!
//! `pg.rs` points at a single server from `LAZYVIEW_TEST_PG_DSNS`; this points at the two sides of
//! one streaming primary/standby pair — the `pg<major>-ha` services of `docker-compose.test.yml`.
//! The pair is addressed by its OWN env vars so an HA leg is gated and skipped independently of the
//! single-server grid, by CAPABILITY (are the two DSNs published?), never by a flavor name:
//!
//! * `LAZYVIEW_TEST_PG_HA_PRIMARY_DSN` — a connectable DSN for the primary side.
//! * `LAZYVIEW_TEST_PG_HA_STANDBY_DSN` — a connectable DSN for the standby side (the same DSN
//!   addresses the NEW primary after [`HaPair::promote`], because promotion is in place: the
//!   standby's published port keeps hosting the node, now out of recovery).
//! * `LAZYVIEW_TEST_REQUIRE_PG_HA=1` — turns "no pair published" from a printed SKIP into a
//!   failure, exactly as `LAZYVIEW_TEST_REQUIRE_PG` does for `pg::servers_or_skip`; the CI
//!   `integration-pgsrc` HA step always sets it, so a leg required by name cannot be left green by
//!   a skip.
//!
//! Every wait here is a bounded condition on a value the caller controls (the shared 50 ms
//! `wait_until`), never a `pg_stat_*` count and never a fixed sleep: promotion is confirmed by
//! `pg_is_in_recovery()` going false, and slot hand-off by the standby's `pg_replication_slots`
//! row reporting the failover slot `synced` at the position the test itself advanced it to.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use tokio_postgres::Client;

use super::{pg, wait_until};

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

    /// A fresh session on the standby side — and, after [`promote`](Self::promote), on the same
    /// node as the NEW primary (promotion is in place, so the standby's DSN now reaches a primary).
    pub async fn standby(&self) -> Result<Client> {
        pg::connect(&self.standby_dsn)
            .await
            .context("connect to the HA standby")
    }

    /// The timeline the standby's walreceiver is currently following (the pre-promote timeline). A
    /// single scalar state read, not a count.
    pub async fn standby_received_tli(&self) -> Result<i64> {
        let c = self.standby().await?;
        let tli: Option<i64> = c
            .query_opt("SELECT received_tli FROM pg_stat_wal_receiver", &[])
            .await
            .context("read standby received_tli")?
            .map(|r| r.get(0));
        tli.context("the standby is not streaming (pg_stat_wal_receiver has no row)")
    }

    /// Wait until the failover logical slot `slot`, created on the primary, has reached the standby
    /// as a SYNCED copy whose `confirmed_flush_lsn` is at or past `x` (the position the caller
    /// advanced it to). This is the precondition for promotion to be a real resume rather than a test
    /// of a slot that never made it across: without it the failover slot would not exist on the new
    /// primary. The gate is the STANDBY's own row — `pg_replication_slots.synced` on the primary is
    /// documented (docs 17 §52.19, and `tests/pgsrc_ha.rs`) to render `false` even for a perfect
    /// configuration, so it is never a gate here (gating on it is what made the first bring-up hang).
    pub async fn wait_failover_slot_synced(&self, slot: &str, x: &str) -> Result<()> {
        let standby = self.standby().await?;
        wait_until(
            &format!("failover slot '{slot}' synced on the standby at >= {x}"),
            Duration::from_secs(120),
            || {
                let (standby, slot, x) = (standby.clone(), slot, x);
                async move {
                    let on_standby: Option<bool> = standby
                        .query_opt(
                            "SELECT synced AND confirmed_flush_lsn >= $1::pg_lsn \
                             FROM pg_replication_slots WHERE slot_name = $2",
                            &[&x, &slot],
                        )
                        .await?
                        .map(|r| r.get(0));
                    Ok(on_standby == Some(true))
                }
            },
        )
        .await
    }

    /// Promote the standby to primary (a real `pg_promote`, not a rewrite), then wait until it
    /// reports it is out of recovery. The old primary is left alive — a switchover is enough to
    /// prove the slot resumes on the new primary; a hard failover (old primary stopped) is the
    /// later H5 step and is not required to prove resume.
    pub async fn promote(&self) -> Result<()> {
        let c = self.standby().await?;
        // ask the server to promote and to wait for it; then verify from fresh connections.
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
            Duration::from_secs(60),
            || async {
                let c = self.standby().await?;
                let in_recovery: bool = c.query_one("SELECT pg_is_in_recovery()", &[]).await?.get(0);
                Ok(!in_recovery)
            },
        )
        .await
    }

    /// Stop the (old) primary so a following promotion is a true FAILOVER, not a switchover. The
    /// command is supplied by the harness runner (`LAZYVIEW_TEST_PG_HA_STOP_PRIMARY_CMD`), so this
    /// file stays free of container-runtime specifics; unset means "stop is unavailable" and the
    /// caller must fall back to [`promote`](Self::promote). Not used by the first (switchover) test.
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
