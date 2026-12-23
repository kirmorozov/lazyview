mod common;

use anyhow::{ensure, Context};
use common::*;

const SELECT: &str = "SELECT t.id, j.x FROM t, JSON_TABLE((SELECT u.doc FROM u WHERE u.id = 1), '$[*]' COLUMNS (x INT PATH '$')) j WHERE j.x = t.n";
const CONTROL: &str = "SELECT id, n FROM t";

/// A subquery in a JSON_TABLE argument is part of the view's definition: changing `u` must
/// refresh the materialized view even though the planner cannot incrementalize JSON_TABLE.
/// Servers that refuse this definition are tested too: their view must report the server's error
/// without preventing an unrelated view from making progress.
#[test]
fn json_table_subquery_tracks_its_argument_table() {
    scenario(
        "json_table_subquery_tracks_its_argument_table",
        |ctx| async move {
            let ddl = [
                "CREATE TABLE t (id INT NOT NULL PRIMARY KEY, n INT NOT NULL)",
                "CREATE TABLE u (id INT NOT NULL PRIMARY KEY, doc LONGTEXT NOT NULL)",
                "INSERT INTO t VALUES (1, 1), (2, 2)",
                "INSERT INTO u VALUES (1, '[1,2]')",
            ];
            let db = ctx.new_db("json_table_subquery").await?;
            let mut c = db.conn().await?;
            exec_all(&mut c, &ddl).await?;

            // Ask the server, not its lane name, whether this definition is accepted.  Use the
            // engine's own test connection and the same CREATE VIEW operation as the engine: a
            // plain SELECT can succeed while the server refuses the view definition.  The schema
            // owner can accept what the restricted engine account cannot, so the probe must use
            // the account that runs the view.  Its error is the refusal the engine must show.
            let engine_dsn = engine_env(&db.dsn, Defaults::Test)
                .get("LAZYVIEW_DSN")
                .context("the engine DSN is missing")?
                .clone();
            let mut probe_conn = connect(&engine_dsn).await?;
            let probe_name = "_jt_definition_probe";
            let probe = exec(
                &mut probe_conn,
                &format!("CREATE OR REPLACE VIEW {probe_name} AS {SELECT}"),
            )
            .await;
            let cleanup = exec(
                &mut probe_conn,
                &format!("DROP VIEW IF EXISTS {probe_name}"),
            )
            .await;
            if probe.is_ok() {
                cleanup?;
            }
            probe_conn.disconnect().await.ok();
            let accepted = probe.is_ok();
            let refusal = probe.err();
            if let Some(e) = &refusal {
                ctx.log(format!("server refused the definition: {e:#}"));
            } else {
                ctx.log("server accepted the definition");
            }

            let specs = [
                ViewSpec::new("jt_subquery", Kind::Full, SELECT),
                ViewSpec::new("jt_control", Kind::Incremental, CONTROL),
            ];
            ensure_lazyview_table(&mut c).await?;
            add_views(&mut c, &specs).await?;
            let mut eng = ctx.start_engine(&db, &[("LAZYVIEW_FULL_REFRESH_MS", "0")])?;

            if accepted {
                wait_ready(&mut c, &mut eng, &["jt_subquery", "jt_control"], t_ready()).await?;
                verify(&ctx, &mut eng, &db, &specs, "initial").await?;
                exec(&mut c, "UPDATE u SET doc = '[2]' WHERE id = 1").await?;
                verify(&ctx, &mut eng, &db, &specs, "after u changes").await?;
            } else {
                let refusal = refusal.context("the server probe did not refuse the definition")?;
                let code = server_code(&refusal)
                    .context("the server probe failed without a server error")?;
                let refusal_message = refusal
                    .chain()
                    .find_map(|cause| {
                        if let Some(mysql_async::Error::Server(s)) =
                            cause.downcast_ref::<mysql_async::Error>()
                        {
                            Some(s.message.clone())
                        } else {
                            None
                        }
                    })
                    .context("the server probe did not carry its refusal text")?;
                let st = wait_state(&mut c, &mut eng, "jt_subquery", "error", t_ready()).await?;
                let why = st.last_error.clone().unwrap_or_default();
                ensure!(
                    why.contains("view SELECT is invalid"),
                    "the view error does not name the invalid SELECT: {why}"
                );
                ensure!(
                    why.contains(&format!("ERROR {code} (")) && why.contains(&refusal_message),
                    "the view error does not name the server's refusal (error {code}): {why}; \
                     probe: {refusal:#}"
                );
                wait_ready(&mut c, &mut eng, &["jt_control"], t_ready()).await?;
                exec(&mut c, "UPDATE t SET n = n + 10 WHERE id = 1").await?;
                verify(
                    &ctx,
                    &mut eng,
                    &db,
                    std::slice::from_ref(&specs[1]),
                    "control view after the refused definition",
                )
                .await?;
            }
            eng.stop().await?;
            c.disconnect().await.ok();
            Ok(())
        },
    );
}
