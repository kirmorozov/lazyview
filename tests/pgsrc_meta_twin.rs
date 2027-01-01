//! The twelve PostgreSQL twins of `src/meta/postgres.rs` do the same job as their MySQL arms in
//! `src/meta.rs`: the same columns move, the same columns do not, and the same guards hold. A lib
//! test reads back the rendered SQL; only a server proves the statement the rendering sends does
//! what the MySQL arm does to a real row. So this suite runs ONE sequence of accessor calls twice —
//! once through the MySQL twins, once through the PostgreSQL ones — against the same fixed inputs,
//! reads both families back through the shared `meta::load_state` (one mapper, so a row that came
//! out differently is a different `StateRow`), and compares the two answers field by field. Every
//! field that carries meaning (the state, `managed`, `rebuild_served`, the four index records, the
//! descriptive columns, and whether `refreshed_at`/`updated_at`/`last_error` are set) is compared;
//! the wall-clock values are not, because each server runs its own clock and a saved time is not
//! what the twins agree on.
//!
//! The same file carries the PostgreSQL-only proof of the position accessors, which have no
//! cross-family meaning (a MySQL run saves a `file:pos` pair, a PostgreSQL run saves the LSN text
//! alone): the identity a real run carries in `[g=…]` survives a save and a load whole, the
//! half-coordinate forms the source's grammar refuses are refused by the save before the server
//! sees them, and `save_position_pair` moves only the time, under the epoch fence that stops a
//! takeover — the two halves of [`lazyview::meta::save_position_pair`] a live run leans on.
//!
//! Gated like every PostgreSQL suite (`LAZYVIEW_TEST_PG_DSNS`, with
//! `LAZYVIEW_TEST_REQUIRE_PG=1` turning a missing server into a failure). The cross-family test
//! needs a MySQL server too (`LAZYVIEW_TEST_DSNS`, the same `mysql84` the MySQL jobs run); it is
//! named only in the job that boots both, so it never skips its way to green.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use anyhow::{Context, Result};
use common::pg;
use lazyview::meta::postgres;
use lazyview::meta::{self, MetaConn, StateRow, StateUpdate, STATE, STATUS};
use lazyview::stats::{BuiltIndex, CarryIndex, FailedIndex, PendingIndex};
use mysql_async::prelude::Queryable;
use tokio_postgres::Client;

const TEST: &str = "pgsrc_meta_twin";

// The fixed inputs the two families are fed. Every value fits both families' narrowest column
// (name/target 64, hash CHAR(16), mode/route 16, detail 255, a last_error well under the MySQL
// `MEDIUMTEXT` bound), so what each stores is the whole value and the comparison is of equal
// bytes, not of two different truncations of the same text.
const NAME: &str = "lv_twin_v";
const OTHER_NAME: &str = "lv_twin_other";
const TARGET: &str = "mv_a";
const OTHER_TARGET: &str = "mv_b";
const STALE1: &str = "lv_twin_stale1";
const STALE2: &str = "lv_twin_stale2";
const DEF_ID: u64 = 4242;
const OTHER_DEF_ID: u64 = 4243;
const HASH: &str = "0123456789abcdef";
const INSTANCE: &str = "lvn-twin";

fn update<'a>(name: &'a str, target: &'a str, state: &'a str, managed: bool) -> StateUpdate<'a> {
    StateUpdate {
        name,
        target,
        definition_id: DEF_ID,
        hash: HASH,
        mode: "full",
        detail: Some("det"),
        route: Some("rt"),
        access: Some("acc"),
        state,
        error: None,
        managed,
        rebuild_served: 0,
    }
}

// ---------------------------------------------------------------------------------------------
// The adapter: one sequence, the two families
// ---------------------------------------------------------------------------------------------

/// One family's meta connection. The MySQL arm carries the `Conn` the twins take (its database is
/// the fresh schema `ensure` filled) and the PostgreSQL arm carries the driver client plus the
/// schema the tables live in.
enum Fam<'a> {
    Mysql {
        conn: &'a mut mysql_async::Conn,
        db: String,
    },
    Pg {
        client: &'a Client,
        schema: String,
    },
}

impl Fam<'_> {
    async fn ensure(&mut self) -> Result<()> {
        match self {
            // The definitions and the control tables all live in this one fresh database; on a
            // single-schema install that is exactly how they are laid out.
            Fam::Mysql { conn, db } => {
                meta::ensure(MetaConn::Mysql(conn), db, db)
                    .await
                    .context("ensuring the MySQL meta schema")?;
            }
            Fam::Pg { client, schema } => {
                meta::ensure(
                    MetaConn::Postgres {
                        client,
                        schema: schema.as_str(),
                    },
                    schema,
                    schema,
                )
                .await
                .context("ensuring the PostgreSQL meta schema")?;
            }
        }
        Ok(())
    }

    /// Claims the status row the position accessors save against. The MySQL row needs the two
    /// pre-cursor columns filled (they are `NOT NULL`); the PostgreSQL row has none, so only the
    /// key and the default epoch are written — the same fresh row a real first start claims.
    async fn seed_status(&mut self) -> Result<()> {
        match self {
            Fam::Mysql { conn, .. } => {
                conn.exec_drop(
                    "INSERT INTO `_lazyview_status` (`instance_id`, `binlog_file`, `binlog_pos`, \
                     `epoch`) VALUES (?, '', 0, 0)",
                    (INSTANCE,),
                )
                .await
                .context("claiming the MySQL status row")?;
            }
            Fam::Pg { client, schema } => {
                client
                    .execute(
                        &format!(
                            "INSERT INTO {}.{} (\"instance_id\") VALUES ($1)",
                            pg::qid(schema),
                            pg::qid(STATUS)
                        ),
                        &[&INSTANCE.to_string()],
                    )
                    .await
                    .context("claiming the PostgreSQL status row")?;
            }
        }
        Ok(())
    }

    async fn set_state(&mut self, u: StateUpdate<'_>) -> Result<()> {
        let label = u.name.to_string();
        match self {
            Fam::Mysql { conn, .. } => meta::set_state(MetaConn::Mysql(conn), u)
                .await
                .with_context(|| format!("set_state {label}"))?,
            Fam::Pg { client, schema } => postgres::set_state(client, schema, u)
                .await
                .with_context(|| format!("set_state {label}"))?,
        }
        Ok(())
    }

    async fn serve_rebuild(
        &mut self,
        definition_id: u64,
        name: &str,
        targets: &[String],
        served: u64,
    ) -> Result<()> {
        match self {
            Fam::Mysql { conn, .. } => {
                meta::serve_rebuild(MetaConn::Mysql(conn), definition_id, name, targets, served)
                    .await?
            }
            Fam::Pg { client, schema } => {
                postgres::serve_rebuild(client, schema, definition_id, name, targets, served)
                    .await?
            }
        }
        Ok(())
    }

    async fn mark_all_error(&mut self, reason: &str) -> Result<()> {
        match self {
            Fam::Mysql { conn, .. } => meta::mark_all_error(MetaConn::Mysql(conn), reason).await?,
            Fam::Pg { client, schema } => postgres::mark_all_error(client, schema, reason).await?,
        }
        Ok(())
    }

    async fn set_last_error(
        &mut self,
        name: &str,
        target: &str,
        error: Option<&str>,
    ) -> Result<()> {
        match self {
            Fam::Mysql { conn, .. } => {
                meta::set_last_error(MetaConn::Mysql(conn), name, target, error).await?
            }
            Fam::Pg { client, schema } => {
                postgres::set_last_error(client, schema, name, target, error).await?
            }
        }
        Ok(())
    }

    async fn set_pending_indexes(
        &mut self,
        name: &str,
        target: &str,
        list: &[PendingIndex],
    ) -> Result<()> {
        match self {
            Fam::Mysql { conn, .. } => {
                meta::set_pending_indexes(MetaConn::Mysql(conn), name, target, list).await?
            }
            Fam::Pg { client, schema } => {
                meta::set_pending_indexes(
                    MetaConn::Postgres {
                        client,
                        schema: schema.as_str(),
                    },
                    name,
                    target,
                    list,
                )
                .await?
            }
        }
        Ok(())
    }

    async fn set_built_indexes(
        &mut self,
        name: &str,
        target: &str,
        list: &[BuiltIndex],
    ) -> Result<()> {
        match self {
            Fam::Mysql { conn, .. } => {
                meta::set_built_indexes(MetaConn::Mysql(conn), name, target, list).await?
            }
            Fam::Pg { client, schema } => {
                meta::set_built_indexes(
                    MetaConn::Postgres {
                        client,
                        schema: schema.as_str(),
                    },
                    name,
                    target,
                    list,
                )
                .await?
            }
        }
        Ok(())
    }

    async fn set_carry_indexes(
        &mut self,
        name: &str,
        target: &str,
        list: &[CarryIndex],
    ) -> Result<()> {
        match self {
            Fam::Mysql { conn, .. } => {
                meta::set_carry_indexes(MetaConn::Mysql(conn), name, target, list).await?
            }
            Fam::Pg { client, schema } => {
                meta::set_carry_indexes(
                    MetaConn::Postgres {
                        client,
                        schema: schema.as_str(),
                    },
                    name,
                    target,
                    list,
                )
                .await?
            }
        }
        Ok(())
    }

    async fn set_failed_indexes(
        &mut self,
        name: &str,
        target: &str,
        list: &[FailedIndex],
    ) -> Result<()> {
        match self {
            Fam::Mysql { conn, .. } => {
                meta::set_failed_indexes(MetaConn::Mysql(conn), name, target, list).await?
            }
            Fam::Pg { client, schema } => {
                meta::set_failed_indexes(
                    MetaConn::Postgres {
                        client,
                        schema: schema.as_str(),
                    },
                    name,
                    target,
                    list,
                )
                .await?
            }
        }
        Ok(())
    }

    async fn delete_stale_state(&mut self, definition_id: u64, keep: &str) -> Result<()> {
        match self {
            Fam::Mysql { conn, .. } => {
                meta::delete_stale_state(MetaConn::Mysql(conn), definition_id, keep).await?
            }
            Fam::Pg { client, schema } => {
                postgres::delete_stale_state(client, schema, definition_id, keep).await?
            }
        }
        Ok(())
    }

    async fn touch_refreshed(&mut self, names: &[String]) -> Result<()> {
        self.touch_refreshed_at(names, 0).await
    }

    async fn touch_refreshed_at(&mut self, names: &[String], epoch: u64) -> Result<()> {
        match self {
            Fam::Mysql { conn, .. } => {
                meta::touch_refreshed(MetaConn::Mysql(conn), names, INSTANCE, epoch).await?
            }
            Fam::Pg { client, schema } => {
                postgres::touch_refreshed(client, schema, INSTANCE, epoch as i64, names).await?
            }
        }
        Ok(())
    }

    /// Whether each of the three time/error columns is set on one row, read straight from the
    /// columns (they are not part of `StateRow`, and their values are the family's own clock).
    async fn probe(&mut self, name: &str, target: &str) -> Result<(bool, bool, Option<String>)> {
        Ok(match self {
            Fam::Mysql { conn, .. } => conn
                .exec_first(
                    "SELECT `refreshed_at` IS NOT NULL, `updated_at` IS NOT NULL, `last_error` \
                     FROM `_lazyview_state` WHERE `name` = ? AND `target` = ?",
                    (name, target),
                )
                .await
                .with_context(|| format!("probing the MySQL row of {name}/{target}"))?
                .map(|(r, u, e): (i64, i64, Option<String>)| (r != 0, u != 0, e))
                .context("the MySQL row is missing")?,
            Fam::Pg { client, schema } => client
                .query_opt(
                    &format!(
                        "SELECT \"refreshed_at\" IS NOT NULL, \"updated_at\" IS NOT NULL, \
                                \"last_error\" \
                         FROM {}.{} WHERE \"name\" = $1 AND \"target\" = $2",
                        pg::qid(schema.as_str()),
                        pg::qid(STATE)
                    ),
                    &[&name.to_string(), &target.to_string()],
                )
                .await
                .with_context(|| format!("probing the PostgreSQL row of {name}/{target}"))?
                .map(|r| {
                    (
                        r.get::<_, bool>(0),
                        r.get::<_, bool>(1),
                        r.get::<_, Option<String>>(2),
                    )
                })
                .context("the PostgreSQL row is missing")?,
        })
    }
}

/// A row of the snapshot: every field the twins agree on, rendered deterministically. The two
/// families are compared by these strings being equal. `r` is the row the shared `load_state`
/// mapper produced (identical code on both sides); the three probe booleans/text carry the columns
/// `StateRow` does not hold (`refreshed_at`/`updated_at` set-ness and `last_error`).
fn line(
    name: &str,
    target: &str,
    r: &StateRow,
    refreshed_set: bool,
    updated_set: bool,
    last_error: &Option<String>,
) -> String {
    let StateRow {
        definition_id,
        hash,
        state,
        mode,
        managed,
        access,
        rebuild_served,
        failed_indexes,
        pending_indexes,
        built_indexes,
        carry_indexes,
    } = r;
    format!(
        "{name}|{target}|state={state}|mode={mode}|managed={managed}|served={rebuild_served}|hash={hash}\
         |def={definition_id}|access={access:?}|pending={pending_indexes:?}|built={built_indexes:?}\
         |carry={carry_indexes:?}|failed={failed_indexes:?}|refreshed_set={refreshed_set}\
         |updated_set={updated_set}|last_error={last_error:?}"
    )
}

/// Runs the fixed sequence of accessor calls on one family and returns the snapshot: the whole
/// state table, row by row, as the shared `load_state` mapper hands it plus the column probe. The
/// sequence is the same code on both sides — that is what makes the two answers comparable.
async fn run_sequence(fam: &mut Fam<'_>) -> Result<String> {
    fam.ensure().await?;
    fam.seed_status().await?;

    // A `ready` row is INSERTed with `rebuild_served` at its request value (7).
    fam.set_state(StateUpdate {
        rebuild_served: 7,
        ..update(NAME, TARGET, "ready", false)
    })
    .await?;
    // `serve_rebuild` moves `rebuild_served` to 9 for the rows of this definition and name among
    // the listed targets (the `mv_b` target has no row, so it stays untouched).
    fam.serve_rebuild(
        DEF_ID,
        NAME,
        &[TARGET.to_string(), OTHER_TARGET.to_string()],
        9,
    )
    .await?;
    // The four index records, one each.
    fam.set_pending_indexes(
        NAME,
        TARGET,
        &[PendingIndex {
            target: TARGET.into(),
            index: "i_pending".into(),
            since_unix: 100,
        }],
    )
    .await?;
    fam.set_built_indexes(
        NAME,
        TARGET,
        &[BuiltIndex {
            target: TARGET.into(),
            index: "i_built".into(),
        }],
    )
    .await?;
    fam.set_carry_indexes(
        NAME,
        TARGET,
        &[CarryIndex {
            target: TARGET.into(),
            index: "i_carry".into(),
            columns: vec!["c1".into()],
            parts: vec![None],
            unique: false,
            fulltext: false,
        }],
    )
    .await?;
    fam.set_failed_indexes(
        NAME,
        TARGET,
        &[FailedIndex {
            target: TARGET.into(),
            index: "i_failed".into(),
            fingerprint: "ff".into(),
            reason: "boom".into(),
            since_unix: 200,
        }],
    )
    .await?;
    // A late error on the `ready` row, then a refresh tick.
    fam.set_last_error(NAME, TARGET, Some("late failure"))
        .await?;
    fam.touch_refreshed(&[NAME.to_string()]).await?;
    // `managed` is sticky: an update that turns it on and one that tries to turn it off leave it on.
    fam.set_state(update(NAME, TARGET, "ready", true)).await?;
    fam.set_state(update(NAME, TARGET, "ready", false)).await?;
    // The update path never writes `rebuild_served` (serve_rebuild owns it), so it is still 9.
    // An empty owed list records nothing (`NULL`), not an empty array.
    fam.set_pending_indexes(NAME, TARGET, &[]).await?;
    // Two more rows of the same definition under other names — one lazyview-managed, one not —
    // then drop the leftovers that are not managed and not this name.
    fam.set_state(update(STALE1, TARGET, "error", false))
        .await?;
    fam.set_state(update(STALE2, TARGET, "error", true)).await?;
    fam.delete_stale_state(DEF_ID, NAME).await?;
    // A second definition name and id are written after the stale cleanup, so the whole read has a
    // row that the definition-scoped read must exclude without relying on the cleanup rule.
    fam.set_state(StateUpdate {
        definition_id: OTHER_DEF_ID,
        ..update(OTHER_NAME, TARGET, "error", false)
    })
    .await?;
    // Everything that survives is then stopped with one reason.
    fam.mark_all_error("stopped by twin").await?;

    snapshot(fam).await
}

/// The definition-scoped read through the same family dispatch the engine uses.
async fn load_for_definition(
    fam: &mut Fam<'_>,
    name: &str,
) -> Result<HashMap<(String, String), StateRow>> {
    match fam {
        Fam::Mysql { conn, .. } => {
            meta::load_state_for_definition(MetaConn::Mysql(conn), name).await
        }
        Fam::Pg { client, schema } => {
            meta::load_state_for_definition(
                MetaConn::Postgres {
                    client,
                    schema: schema.as_str(),
                },
                name,
            )
            .await
        }
    }
}

/// Reads the whole `_lazyview_state` back through the shared mapper and renders it as sorted
/// snapshot lines, so two families that did the same thing produce the same string.
async fn snapshot(fam: &mut Fam<'_>) -> Result<String> {
    let rows = match fam {
        Fam::Mysql { conn, .. } => meta::load_state(MetaConn::Mysql(conn)).await?,
        Fam::Pg { client, schema } => {
            meta::load_state(MetaConn::Postgres {
                client,
                schema: schema.as_str(),
            })
            .await?
        }
    };
    let narrowed = load_for_definition(fam, NAME).await?;
    assert!(
        narrowed.keys().all(|(name, _)| name.as_str() == NAME),
        "the definition-scoped read returned another definition name: {:?}",
        narrowed.keys().collect::<Vec<_>>()
    );
    // The narrowed side is deliberately unfiltered: filtering both sides would hide a missing
    // WHERE. Only the whole read is filtered here, to NAME, for the comparison.
    let render = |rows: &HashMap<(String, String), StateRow>, filter: Option<&str>| {
        let mut lines = rows
            .iter()
            .filter(|((name, _), _)| filter.is_none_or(|wanted| name.as_str() == wanted))
            .map(|((name, target), r)| line(name, target, r, false, false, &None))
            .collect::<Vec<_>>();
        lines.sort();
        lines
    };
    assert_eq!(
        render(&narrowed, None),
        render(&rows, Some(NAME)),
        "the definition-scoped read must return exactly the whole read's rows for {NAME}"
    );
    assert!(
        rows.keys().any(|(name, _)| name.as_str() == OTHER_NAME),
        "the whole read must still contain the second definition name's rows"
    );
    let mut lines = BTreeMap::new();
    for ((name, target), r) in rows {
        let (refreshed_set, updated_set, last_error) = fam.probe(&name, &target).await?;
        lines.insert(
            format!("{name}\u{1}{target}"),
            line(&name, &target, &r, refreshed_set, updated_set, &last_error),
        );
    }
    Ok(lines.into_values().collect::<Vec<_>>().join("\n"))
}

// ---------------------------------------------------------------------------------------------
// Servers
// ---------------------------------------------------------------------------------------------

/// A fresh MySQL database on the job's `mysql84`: the `Conn` (pointed at the fresh schema), its
/// database name, and the server's base DSN (for the cleanup). `None` when no MySQL server is
/// configured (the cross-family test then skips).
async fn mysql_fam() -> Option<(mysql_async::Conn, String, String)> {
    let servers = common::servers()?;
    let srv = servers
        .iter()
        .find(|s| s.flavor == "mysql84")
        .or_else(|| servers.iter().find(|s| s.flavor.starts_with("mysql")))
        .or_else(|| servers.iter().find(|s| s.flavor.starts_with("percona")))
        .or_else(|| servers.first())?;
    let base_dsn = srv.base_dsn.clone();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let db = format!("lvt_twin_{:x}{:x}", std::process::id(), nanos);
    let mut admin = common::connect(&base_dsn)
        .await
        .context("admin connection to the MySQL server")
        .ok()?;
    admin
        .query_drop(format!(
            "CREATE DATABASE `{db}` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
        ))
        .await
        .ok()?;
    drop(admin);
    let conn = common::connect(&common::dsn_with_db(&base_dsn, &db))
        .await
        .context("connecting to the fresh MySQL twin database")
        .ok()?;
    Some((conn, db, base_dsn))
}

async fn drop_mysql_db(srv_base_dsn: &str, db: &str) {
    if let Ok(mut admin) = common::connect(srv_base_dsn).await {
        let _ = admin
            .query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
            .await;
    }
}

/// The twelve PostgreSQL twins, run live on the target on their own (no MySQL needed): every
/// accessor writes, every guard holds, and the resulting rows are the ones the semantics promise.
/// This is the round-trip every major in the `integration-pgsrc` grid runs; the cross-family test
/// below is the same sequence against MySQL.
#[tokio::test]
async fn pgsrc_meta_twin_accessors_round_trip_on_postgres() {
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    for server in &servers {
        let db = pg::new_pg_db(server, "pgmtwinpg")
            .await
            .expect("a fresh PostgreSQL database on the target");
        let client = db.client().await.expect("a client on the target schema");
        let snap = {
            let mut fam = Fam::Pg {
                client: &client,
                schema: db.schema.clone(),
            };
            run_sequence(&mut fam).await
        };
        pg::drop_dbs(std::slice::from_ref(&db))
            .await
            .expect("the twin database goes away");
        let snap = snap.expect("the PostgreSQL accessor sequence completed");
        check_expected(&snap).expect("the PostgreSQL twins left the rows they promise");
    }
}

// ---------------------------------------------------------------------------------------------
// The cross-family test
// ---------------------------------------------------------------------------------------------

/// The twelve PostgreSQL twins produce the same rows as their MySQL arms, field by field.
#[tokio::test]
async fn pgsrc_meta_twin_matches_mysql_field_by_field() {
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let Some((mut mysql_conn, mysql_db, mysql_base)) = mysql_fam().await else {
        common::skip_scenario(TEST, "no MySQL server (LAZYVIEW_TEST_DSNS unset)");
        return;
    };
    let server = &servers[0];
    let db = pg::new_pg_db(server, "pgmtwin")
        .await
        .expect("a fresh PostgreSQL database on the target");
    let client = db.client().await.expect("a client on the target schema");

    let mysql = {
        let mut fam = Fam::Mysql {
            conn: &mut mysql_conn,
            db: mysql_db.clone(),
        };
        run_sequence(&mut fam).await
    };
    let pg = {
        let mut fam = Fam::Pg {
            client: &client,
            schema: db.schema.clone(),
        };
        run_sequence(&mut fam).await
    };

    let (mysql, pg) = match (mysql, pg) {
        (Ok(m), Ok(p)) => (m, p),
        (Err(e), _) => panic!("the MySQL sequence failed: {e:#}"),
        (_, Err(e)) => panic!("the PostgreSQL sequence failed: {e:#}"),
    };

    drop_mysql_db(&mysql_base, &mysql_db).await;
    pg::drop_dbs(std::slice::from_ref(&db))
        .await
        .expect("the PostgreSQL twin database goes away");

    assert_eq!(
        mysql, pg,
        "the two families answered the same sequence differently"
    );
    check_expected(&mysql).expect("the MySQL snapshot is what the twins promise");
    check_expected(&pg).expect("the PostgreSQL snapshot is what the twins promise");
}

/// The answer the guards are supposed to produce — asserted against both families' snapshots so a
/// sequence that quietly did nothing (or did the wrong thing identically) is still caught.
fn check_expected(snap: &str) -> Result<()> {
    let rows = snap.lines().count();
    anyhow::ensure!(
        rows == 3,
        "expected the kept row, the managed leftover, and the second-name row = 3 rows, got {rows}:\n{snap}"
    );
    anyhow::ensure!(
        snap.contains(&format!("{NAME}|{TARGET}|"))
            && snap.contains("managed=true")
            && snap.contains("served=9")
            && snap.contains("state=error")
            && snap.contains("refreshed_set=true")
            && snap.contains("last_error=Some(\"stopped by twin\")"),
        "the kept row is not what the twins should leave:\n{snap}"
    );
    anyhow::ensure!(
        snap.contains(&format!("{STALE2}|{TARGET}|")) && snap.contains("managed=true"),
        "the managed leftover did not survive delete_stale_state:\n{snap}"
    );
    anyhow::ensure!(
        snap.contains(&format!("{OTHER_NAME}|{TARGET}|")),
        "the second definition name did not survive into the whole-read fixture:\n{snap}"
    );
    anyhow::ensure!(
        !snap.contains(&format!("{STALE1}|{TARGET}|")),
        "delete_stale_state left an unmanaged leftover:\n{snap}"
    );
    anyhow::ensure!(
        snap.contains("pending=[]") && snap.contains("failed=[FailedIndex"),
        "the empty pending write did not clear it, or the failed record was lost:\n{snap}"
    );
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The epoch fence: a stale touch stamps nothing (the twin of #904's own regression leg)
// ---------------------------------------------------------------------------------------------

/// `touch_refreshed` carries the `instance_id`/`epoch` fence into its one statement: a touch
/// from an instance whose epoch has moved writes nothing, on both families. The current owner's
/// touch, on the other hand, stamps its `ready` rows — without this leg the fence would pass
/// vacuously (a statement that never wrote anything looks like a perfect fence).
#[tokio::test]
async fn pgsrc_meta_twin_touch_refreshed_respects_the_epoch_fence() {
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let Some((mut mysql_conn, mysql_db, mysql_base)) = mysql_fam().await else {
        common::skip_scenario(TEST, "no MySQL server (LAZYVIEW_TEST_DSNS unset)");
        return;
    };
    let server = &servers[0];
    let db = pg::new_pg_db(server, "pgmfence")
        .await
        .expect("a fresh PostgreSQL database on the target");
    let client = db.client().await.expect("a client on the target schema");

    // Seed a `ready` row through each family's accessor, clear its refresh timestamp, then claim
    // the status row at epoch 5. A ready-row insert also stamps refreshed_at; leaving that value
    // in place would make the stale-epoch assertion pass or fail for the seed write, not the touch.
    const EPOCH: u64 = 5;
    async fn claim_status(fam: &mut Fam<'_>) -> Result<()> {
        match fam {
            Fam::Mysql { conn, .. } => {
                conn.exec_drop(
                    "UPDATE `_lazyview_state` SET `refreshed_at` = NULL \
                     WHERE `name` = ? AND `target` = ?",
                    (NAME, TARGET),
                )
                .await?;
                conn.exec_drop(
                    "INSERT INTO `_lazyview_status` (`instance_id`, `binlog_file`, `binlog_pos`, \
                     `epoch`) VALUES (?, '', 0, ?)",
                    (INSTANCE, EPOCH),
                )
                .await?;
            }
            Fam::Pg { client, schema } => {
                client
                    .execute(
                        &format!(
                            "UPDATE {}.{} SET \"refreshed_at\" = NULL \
                             WHERE \"name\" = $1 AND \"target\" = $2",
                            pg::qid(schema.as_str()),
                            pg::qid(STATE)
                        ),
                        &[&NAME.to_string(), &TARGET.to_string()],
                    )
                    .await?;
                client
                    .execute(
                        &format!(
                            "INSERT INTO {}.{} (\"instance_id\", \"epoch\") VALUES ($1, $2)",
                            pg::qid(schema.as_str()),
                            pg::qid(STATUS)
                        ),
                        &[&INSTANCE.to_string(), &(EPOCH as i64)],
                    )
                    .await?;
            }
        }
        Ok(())
    }

    // A `ready` row with `refreshed_at` NULL, read back as a boolean.
    async fn refreshed_set(fam: &mut Fam<'_>) -> Result<bool> {
        Ok(match fam {
            Fam::Mysql { conn, .. } => conn
                .exec_first(
                    "SELECT `refreshed_at` IS NOT NULL FROM `_lazyview_state` \
                     WHERE `name` = ? AND `target` = ?",
                    (NAME, TARGET),
                )
                .await?
                .map(|r: (i64,)| r.0 != 0)
                .context("the fence row is missing on MySQL")?,
            Fam::Pg { client, schema } => client
                .query_opt(
                    &format!(
                        "SELECT \"refreshed_at\" IS NOT NULL FROM {}.{} \
                         WHERE \"name\" = $1 AND \"target\" = $2",
                        pg::qid(schema.as_str()),
                        pg::qid(STATE)
                    ),
                    &[&NAME.to_string(), &TARGET.to_string()],
                )
                .await?
                .map(|r| r.get::<_, bool>(0))
                .context("the fence row is missing on PostgreSQL")?,
        })
    }

    let mut mysql = {
        let mut fam = Fam::Mysql {
            conn: &mut mysql_conn,
            db: mysql_db.clone(),
        };
        fam.ensure().await.expect("the MySQL meta schema");
        fam.set_state(update(NAME, TARGET, "ready", false))
            .await
            .expect("seeding the MySQL ready row");
        claim_status(&mut fam)
            .await
            .expect("claiming the MySQL status row");
        fam
    };
    let mut pg = {
        let mut fam = Fam::Pg {
            client: &client,
            schema: db.schema.clone(),
        };
        fam.ensure().await.expect("the PostgreSQL meta schema");
        fam.set_state(update(NAME, TARGET, "ready", false))
            .await
            .expect("seeding the PostgreSQL ready row");
        claim_status(&mut fam)
            .await
            .expect("claiming the PostgreSQL status row");
        fam
    };

    // Both seeds must start unstamped; otherwise the stale-touch assertion below measures the
    // seed write rather than the fence.
    assert!(
        !refreshed_set(&mut mysql)
            .await
            .expect("probing the MySQL seed"),
        "the MySQL seed unexpectedly stamped refreshed_at"
    );
    assert!(
        !refreshed_set(&mut pg)
            .await
            .expect("probing the PostgreSQL seed"),
        "the PostgreSQL seed unexpectedly stamped refreshed_at"
    );

    // 1. A stale epoch (3, while the row holds 5) stamps nothing on either family.
    mysql
        .touch_refreshed_at(&[NAME.to_string()], 3)
        .await
        .expect("a stale-epoch touch on MySQL");
    pg.touch_refreshed_at(&[NAME.to_string()], 3)
        .await
        .expect("a stale-epoch touch on PostgreSQL");
    assert!(
        !refreshed_set(&mut mysql)
            .await
            .expect("probing the MySQL row"),
        "a stale-epoch touch stamped the MySQL row"
    );
    assert!(
        !refreshed_set(&mut pg)
            .await
            .expect("probing the PostgreSQL row"),
        "a stale-epoch touch stamped the PostgreSQL row"
    );

    // 2. The current epoch (5) stamps the row on both families.
    mysql
        .touch_refreshed_at(&[NAME.to_string()], EPOCH)
        .await
        .expect("a current-epoch touch on MySQL");
    pg.touch_refreshed_at(&[NAME.to_string()], EPOCH)
        .await
        .expect("a current-epoch touch on PostgreSQL");
    assert!(
        refreshed_set(&mut mysql)
            .await
            .expect("probing the MySQL row"),
        "the current-epoch touch did not stamp the MySQL row"
    );
    assert!(
        refreshed_set(&mut pg)
            .await
            .expect("probing the PostgreSQL row"),
        "the current-epoch touch did not stamp the PostgreSQL row"
    );

    drop_mysql_db(&mysql_base, &mysql_db).await;
    pg::drop_dbs(std::slice::from_ref(&db))
        .await
        .expect("the fence database goes away");
}

// ---------------------------------------------------------------------------------------------
// The PostgreSQL-only position proof (no cross-family meaning: the grammars differ by design)
// ---------------------------------------------------------------------------------------------

fn q(schema: &str, table: &str) -> String {
    format!("{}.{}", pg::qid(schema), pg::qid(table))
}

/// Saves `text` straight into the column (past the save's guard), for the forms the save itself
/// refuses: what decides them is the read.
async fn set_cursor(client: &Client, schema: &str, text: &str) -> Result<()> {
    client
        .execute(
            &format!(
                "UPDATE {} SET \"binlog_cursor\" = $2 WHERE \"instance_id\" = $1",
                q(schema, STATUS)
            ),
            &[&INSTANCE.to_string(), &text.to_string()],
        )
        .await
        .map(|_| ())
        .with_context(|| format!("writing {text:?} into the cursor directly"))
}

async fn stored_cursor(client: &Client, schema: &str) -> Result<Option<String>> {
    Ok(client
        .query_opt(
            &format!(
                "SELECT \"binlog_cursor\" FROM {} WHERE \"instance_id\" = $1",
                q(schema, STATUS)
            ),
            &[&INSTANCE.to_string()],
        )
        .await
        .context("reading binlog_cursor back")?
        .and_then(|r| r.get::<_, Option<String>>(0)))
}

/// The identity a real run carries — a system identifier and a database name in `[g=…]` — is the
/// whole point of the save and the load on a PostgreSQL source: the save must accept it (the slot
/// codec that judged this before refused every colon, so a first identity-bearing save would have
/// died), and the load must hand back the same bytes the next start will ask the server for.
#[tokio::test]
async fn pgsrc_meta_twin_cursor_identity_survives_save_and_load() {
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    for server in &servers {
        let db = pg::new_pg_db(server, "pgmident")
            .await
            .expect("a fresh PostgreSQL database");
        let client = db.client().await.expect("a client");
        let client = &client;
        let schema = db.schema.as_str();
        let mut fam = Fam::Pg {
            client,
            schema: schema.to_string(),
        };
        fam.ensure().await.expect("the meta schema");
        fam.seed_status().await.expect("the status row");

        // Without an identity: the save canonicalises the LSN and returns exactly that.
        let plain = postgres::save_position(client, schema, INSTANCE, "0/1c298628", 0)
            .await
            .expect("a plain LSN saves");
        assert_eq!(plain, "0/1C298628", "the plain LSN is not canonical");

        // With an identity: the LSN is canonicalised, the `[g=…]` field is carried verbatim.
        let identity = "0/1c298628[g=7001234567890123456:lvtest]";
        let want = "0/1C298628[g=7001234567890123456:lvtest]";
        let saved = postgres::save_position(client, schema, INSTANCE, identity, 0)
            .await
            .expect("an identity-bearing cursor must save");
        assert_eq!(saved, want, "the identity must survive the save whole");
        assert_eq!(
            stored_cursor(client, schema).await.unwrap().as_deref(),
            Some(want),
            "the column does not hold the identity the save reported"
        );
        let loaded = postgres::load_position(client, schema, INSTANCE)
            .await
            .expect("loading the identity-bearing cursor");
        assert_eq!(
            loaded.as_deref(),
            Some(want),
            "the load did not hand back the whole identity"
        );
        // The row read as a whole position: the cursor is the identity-bearing text and there is
        // no pair column, so the second half is the empty position.
        let (cur, pos) = postgres::load_position_row(client, schema, INSTANCE)
            .await
            .expect("reading the row's whole position");
        assert_eq!(cur.as_deref(), Some(want));
        assert_eq!(pos.file, "", "a PostgreSQL source has no binlog_file");
        assert_eq!(pos.pos, 0, "a PostgreSQL source has no binlog_pos");

        // Refused, each before the server sees it, and the row keeps what it held.
        for bad in [
            "binlog.000003:4",
            "1C298628",
            "123456789/0",
            "0/1C298628[g=open",
        ] {
            let err = postgres::save_position(client, schema, INSTANCE, bad, 0)
                .await
                .expect_err("the save must refuse a text the source's grammar refuses");
            let msg = format!("{err:#}");
            assert!(
                msg.contains("LSN") || msg.contains("binlog coordinate"),
                "{bad}: {msg}"
            );
            assert_eq!(
                stored_cursor(client, schema).await.unwrap().as_deref(),
                Some(want),
                "the refused save of {bad} changed the row"
            );
        }

        // Text the grammar refuses, written straight into the column (past the save's guard), is an
        // error on the read — never a fresh start; and the empty text is no position at all. This is
        // the read's half of the guard: the save refuses on the way in, the load refuses on the way
        // out, so a row another build left broken cannot hand the next start a fake resume point.
        set_cursor(client, schema, "nonsense").await.unwrap();
        assert!(
            postgres::load_position(client, schema, INSTANCE)
                .await
                .is_err(),
            "text that is no LSN was read as a position"
        );
        set_cursor(client, schema, "").await.unwrap();
        assert!(
            postgres::load_position(client, schema, INSTANCE)
                .await
                .unwrap()
                .is_none(),
            "an empty cursor was read as a position"
        );

        pg::drop_dbs(std::slice::from_ref(&db))
            .await
            .expect("the identity database goes away");
    }
}

/// `save_position_pair` moves only the row's time, never the cursor, and its epoch fence stops a
/// takeover: a save on a stale epoch re-reads the epoch and stops, writing nothing.
#[tokio::test]
async fn pgsrc_meta_twin_save_position_pair_moves_only_the_time() {
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    for server in &servers {
        let db = pg::new_pg_db(server, "pgmpair")
            .await
            .expect("a fresh PostgreSQL database");
        let client = db.client().await.expect("a client");
        let client = &client;
        let schema = db.schema.as_str();
        let mut fam = Fam::Pg {
            client,
            schema: schema.to_string(),
        };
        fam.ensure().await.expect("the meta schema");
        fam.seed_status().await.expect("the status row");

        // A cursor is on the row; the pair save must not disturb it.
        postgres::save_position(client, schema, INSTANCE, "0/2A", 0)
            .await
            .expect("seeding the cursor");

        // The right epoch moves the time and leaves the cursor whole.
        postgres::save_position_pair(client, schema, INSTANCE, 0)
            .await
            .expect("a pair save on our epoch");
        assert_eq!(
            stored_cursor(client, schema).await.unwrap().as_deref(),
            Some("0/2A"),
            "save_position_pair must never touch binlog_cursor"
        );

        // A stale epoch is refused, loudly. The row is claimed at epoch 0, so a save that believes
        // the epoch is 7 is a takeover and must stop.
        let taken = postgres::save_position_pair(client, schema, INSTANCE, 7)
            .await
            .expect_err("a pair save on a stale epoch must stop");
        assert!(
            format!("{taken:#}").contains("took over"),
            "the takeover refusal reads: {taken:#}"
        );

        pg::drop_dbs(std::slice::from_ref(&db))
            .await
            .expect("the pair database goes away");
    }
}

// ---------------------------------------------------------------------------------------------
// The engine's own store on PostgreSQL (M1b of #57)
// ---------------------------------------------------------------------------------------------

/// A fresh PostgreSQL database with no schema of its own: the engine's setup run is what has to
/// create the one its DSN names. Returns its DSN and name.
async fn bare_pg_db(server: &pg::Server) -> Result<(String, String)> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let name = format!("lvt_m1b_{:x}{:x}", std::process::id(), nanos);
    let admin = pg::connect(&server.base_dsn).await?;
    admin
        .batch_execute(&format!("CREATE DATABASE \"{name}\""))
        .await
        .with_context(|| format!("[{}] CREATE DATABASE {name}", server.flavor))?;
    Ok((common::dsn_with_db(&server.base_dsn, &name), name))
}

async fn drop_pg_db(server: &pg::Server, name: &str) -> Result<()> {
    let admin = pg::connect(&server.base_dsn).await?;
    admin
        .batch_execute(&format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"))
        .await
        .with_context(|| format!("DROP DATABASE {name}"))
}

const M1B_INSTANCE: &str = "lvt-m1b";

/// The relations of `schema`, sorted, as `relname:relkind`.
async fn pg_relations(c: &Client, schema: &str) -> Result<Vec<String>> {
    let rows = c
        .query(
            "SELECT c.relname::text || ':' || c.relkind::text FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relkind IN ('r', 'v') ORDER BY 1",
            &[&schema],
        )
        .await?;
    rows.iter()
        .map(|r| r.try_get::<_, String>(0).context("relation name"))
        .collect()
}

/// One setup run of the engine: MySQL-family source `mysql_dsn`, metadata endpoint `pg_dsn`.
async fn engine_setup_run(mysql_dsn: &str, pg_dsn: &str, schema: &str) -> Result<()> {
    let check = pg::connect(pg_dsn).await?;
    // Another holder of the lock this engine asks for: the same key, on the same store.
    let key = lazyview::coord::advisory_key(schema, M1B_INSTANCE);
    let holder = pg::connect(pg_dsn).await?;
    holder
        .execute("SELECT pg_catalog.pg_advisory_lock($1)", &[&key])
        .await?;
    let mut env = common::in_process_env(mysql_dsn, common::Defaults::Test);
    for (k, v) in [
        ("LAZYVIEW_DSN", mysql_dsn),
        ("LAZYVIEW_TEST_PG_SOURCE", "1"),
        ("LAZYVIEW_TEST_META_DSN", pg_dsn),
        ("LAZYVIEW_SYNC", "false"),
        ("LAZYVIEW_INSTANCE_ID", M1B_INSTANCE),
    ] {
        env.insert(k.into(), v.into());
    }
    let cfg = lazyview::Config::from_lookup(|k| env.get(k).cloned()).context("engine config")?;
    let dir = common::logs_root().join(schema);
    std::fs::create_dir_all(&dir).ok();
    let engine =
        common::Engine::spawn(cfg, format!("{schema}-setup"), dir.join("engine-setup.log"))?;
    let metrics = engine.metrics.clone();
    // The setup's DDL comes before the lock: the run stands by with the tables already made.
    common::wait_until(
        "the setup run standing by for the lock",
        Duration::from_secs(60),
        || {
            let m = metrics.clone();
            async move { Ok(lazyview::Metrics::get(&m.gauges.standby) == 1) }
        },
    )
    .await?;
    let want = [
        "_lazyview:r",
        "_lazyview_overview:v",
        "_lazyview_state:r",
        "_lazyview_status:r",
    ];
    let rels = pg_relations(&check, schema).await?;
    anyhow::ensure!(rels == want, "the schema holds {rels:?}, not {want:?}");
    anyhow::ensure!(
        postgres::epoch_of(&check, schema, M1B_INSTANCE)
            .await?
            .is_none(),
        "an epoch was taken while the lock was held elsewhere"
    );
    holder
        .execute("SELECT pg_catalog.pg_advisory_unlock($1)", &[&key])
        .await?;
    engine
        .wait_finished(Duration::from_secs(60))
        .await?
        .map_err(|e| anyhow::anyhow!(e))?;
    anyhow::ensure!(
        postgres::epoch_of(&check, schema, M1B_INSTANCE).await? == Some(1),
        "the run did not take the lock at epoch 1"
    );
    let free: bool = check
        .query_one("SELECT pg_catalog.pg_try_advisory_lock($1)", &[&key])
        .await?
        .try_get(0)?;
    anyhow::ensure!(free, "the lock is still held after the run ended");
    check
        .execute("SELECT pg_catalog.pg_advisory_unlock($1)", &[&key])
        .await?;
    Ok(())
}

/// The engine's setup run (`LAZYVIEW_SYNC=false`) on a MySQL-family source with its metadata
/// endpoint on PostgreSQL (`LAZYVIEW_TEST_META_DSN`, admitted by `LAZYVIEW_TEST_PG_SOURCE=1`):
/// it creates the schema the DSN names and lazyview's tables in it, stands by while another session
/// holds its leadership lock on that store, takes the lock once the holder lets go (its epoch row
/// is then 1), finishes, and leaves the lock free.
#[tokio::test]
async fn pgsrc_meta_twin_engine_setup_run_builds_its_store_on_postgres() {
    const TEST: &str = "pgsrc_meta_twin_engine_setup_run_builds_its_store_on_postgres";
    let Some(pg_servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let Some((mysql_conn, mysql_db, mysql_base)) = mysql_fam().await else {
        common::skip_scenario(TEST, "no MySQL server (LAZYVIEW_TEST_DSNS unset)");
        return;
    };
    drop(mysql_conn);
    let mysql_dsn = common::dsn_with_db(&mysql_base, &mysql_db);
    let mut failed = Vec::new();
    for server in &pg_servers {
        let (pg_dsn, name) = bare_pg_db(server).await.unwrap();
        if let Err(e) = engine_setup_run(&mysql_dsn, &pg_dsn, &name).await {
            failed.push(format!("[{}] {e:#}", server.flavor));
        }
        drop_pg_db(server, &name).await.unwrap();
    }
    drop_mysql_db(&mysql_base, &mysql_db).await;
    assert!(failed.is_empty(), "{failed:#?}");
}
