mod common;

use common::*;

const SELECT: &str = "SELECT t.id, j.x FROM t, JSON_TABLE((SELECT u.doc FROM u WHERE u.id = 1), '$[*]' COLUMNS (x INT PATH '$')) j WHERE j.x = t.n";

/// A subquery in a JSON_TABLE argument is part of the view's definition: changing `u` must
/// refresh the materialized view even though the planner cannot incrementalize JSON_TABLE.
#[test]
fn json_table_subquery_tracks_its_argument_table() {
    scenario(
        "json_table_subquery_tracks_its_argument_table",
        |ctx| async move {
            let specs = [ViewSpec::new("jt_subquery", Kind::Full, SELECT)];
            let ddl = [
                "CREATE TABLE t (id INT NOT NULL PRIMARY KEY, n INT NOT NULL)",
                "CREATE TABLE u (id INT NOT NULL PRIMARY KEY, doc LONGTEXT NOT NULL)",
                "INSERT INTO t VALUES (1, 1), (2, 2)",
                "INSERT INTO u VALUES (1, '[1,2]')",
            ];
            let (db, mut eng) = setup_views(
                &ctx,
                "json_table_subquery",
                &ddl,
                &specs,
                &[("LAZYVIEW_FULL_REFRESH_MS", "0")],
            )
            .await?;
            let mut c = db.conn().await?;
            exec(&mut c, "UPDATE u SET doc = '[2]' WHERE id = 1").await?;
            verify(&ctx, &mut eng, &db, &specs, "after u changes").await?;
            eng.stop().await?;
            c.disconnect().await.ok();
            Ok(())
        },
    );
}
