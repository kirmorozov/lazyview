use super::*;
use mysql_async::prelude::Queryable;

/// Key / value sources: one value table joined once per (key, scope), each alias pinned by
/// constant equalities. Columns of one table use different integer types. Seeded so that every
/// value row an alias reads exists where needed: (11, 3), (11, 5), (12, 3), (15, 3), (40, 3) for
/// every object, the others for some.
const PIN_DDL: &[&str] = &[
    "CREATE TABLE obj (oid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)",
    "CREATE TABLE obj_link (gid MEDIUMINT UNSIGNED NOT NULL, oid INT UNSIGNED NOT NULL, \
     pos INT NOT NULL, PRIMARY KEY (gid, oid))",
    "CREATE TABLE obj_attr (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
     oid INT UNSIGNED NOT NULL, aid MEDIUMINT UNSIGNED NOT NULL, scope TINYINT NOT NULL, \
     val INT NULL, UNIQUE KEY obj_aid_scope (oid, aid, scope))",
];

fn pin_seed() -> Vec<String> {
    let mut obj = Vec::new();
    let mut link = Vec::new();
    let mut attr = Vec::new();
    for o in 1..=24u32 {
        obj.push(format!("({o}, 'o{o}')"));
        link.push(format!("({}, {o}, {})", 1 + o % 3, o * 10));
        if o % 2 == 0 {
            link.push(format!("(4, {o}, {o})"));
        }
        let mut val = |a: u32, s: u32, v: &str| attr.push(format!("({o}, {a}, {s}, {v})"));
        val(11, 3, &(1 + o % 2).to_string());
        val(11, 5, if o % 3 == 0 { "NULL" } else { "1" });
        val(12, 3, &(1 + o % 4).to_string());
        if o % 4 == 0 {
            val(12, 5, "4");
        }
        if o % 2 == 1 {
            val(13, 3, &(o * 3).to_string());
        }
        if o % 5 == 0 {
            val(14, 3, &(o * 7).to_string());
        }
        val(15, 3, &(o % 7).to_string());
        if o % 2 == 0 {
            val(16, 3, "1");
        }
        val(40, 3, "0");
    }
    vec![
        format!("INSERT INTO obj VALUES {}", obj.join(", ")),
        format!("INSERT INTO obj_link VALUES {}", link.join(", ")),
        format!(
            "INSERT INTO obj_attr (oid, aid, scope, val) VALUES {}",
            attr.join(", ")
        ),
    ]
}

/// The joins of the pinned views: seven aliases of `obj_attr`, pinned in their own ON (also as
/// `literal = col`, `<=>` and an IN list) or, for `s0`, in the WHERE.
const PIN_JOINS: &str = "JOIN obj_attr s0 ON s0.oid = o.oid \
     LEFT JOIN obj_attr s1 ON s1.oid = o.oid AND s1.aid = 11 AND s1.scope = 5 \
     JOIN obj_attr v0 ON v0.oid = o.oid AND v0.aid = 12 AND v0.scope = 3 \
     LEFT JOIN obj_attr v1 ON v1.oid = o.oid AND 12 = v1.aid AND v1.scope <=> 5 \
     LEFT JOIN obj_attr p0 ON p0.oid = o.oid AND p0.aid IN (13, 14) AND p0.scope = 3 \
     LEFT JOIN obj_attr w0 ON w0.oid = o.oid AND w0.aid = 15 AND w0.scope = 3 \
     LEFT JOIN obj_attr n0 ON n0.oid = o.oid AND n0.aid = 16 AND n0.scope = 3 \
     WHERE s0.aid = 11 AND s0.scope = 3";

/// The grouped select list over `PIN_JOINS` (grouped by link group and object).
const PIN_GROUPED: &str = "SELECT c.gid, o.oid, MAX(c.pos) AS pos, COUNT(*) AS n, \
     COALESCE(MAX(s1.val), MAX(s0.val)) AS a1, COALESCE(MAX(v1.val), MAX(v0.val)) AS a2, \
     MAX(p0.val) AS a3, MAX(w0.val) AS a4, MAX(n0.val) AS a5";

fn pin_views() -> Vec<ViewSpec> {
    vec![
        // Grouped by (link group, object): every alias of `obj_attr` is resolved by lookups.
        ViewSpec::new(
            "r_pin_grouped",
            Kind::Incremental,
            &format!(
                "{PIN_GROUPED} FROM obj_link c JOIN obj o ON o.oid = c.oid {PIN_JOINS} \
                 GROUP BY c.gid, o.oid"
            ),
        ),
        // The same view with the joins permuted and the pinning conditions moved between the
        // ON clauses and the WHERE: the same filters per alias.
        ViewSpec::new(
            "r_pin_grouped_perm",
            Kind::Incremental,
            &format!(
                "{PIN_GROUPED} FROM obj_attr v0 JOIN obj_attr s0 ON s0.oid = v0.oid AND s0.aid IN (11) \
                 JOIN obj o ON o.oid = s0.oid JOIN obj_link c ON c.oid = o.oid \
                 LEFT JOIN obj_attr n0 ON n0.oid = o.oid AND n0.scope = 3 AND n0.aid = 16 \
                 LEFT JOIN obj_attr w0 ON w0.oid = o.oid AND 15 = w0.aid AND w0.scope = 3 \
                 LEFT JOIN obj_attr p0 ON p0.oid = o.oid AND p0.scope = 3 AND p0.aid IN (14, 13) \
                 LEFT JOIN obj_attr v1 ON v1.oid = o.oid AND v1.aid = 12 AND v1.scope = 5 \
                 LEFT JOIN obj_attr s1 ON s1.oid = o.oid AND s1.scope = 5 AND s1.aid = 11 \
                 WHERE 3 = s0.scope AND v0.scope = 3 AND v0.aid = 12 \
                 GROUP BY c.gid, o.oid"
            ),
        ),
        // Select/join over the links: the aliases are traced by lineage.
        ViewSpec::new(
            "r_pin_rows",
            Kind::Incremental,
            &format!(
                "SELECT c.gid, c.oid, c.pos, o.label, s0.val AS a1, s1.val AS b1, v0.val AS a2, \
                 v1.val AS b2, p0.aid AS k3, p0.val AS a3, w0.val AS a4, n0.val AS a5 \
                 FROM obj_link c JOIN obj o ON o.oid = c.oid {PIN_JOINS}"
            ),
        ),
        // The same select/join view wrapped in a CTE, with other output names.
        ViewSpec::new(
            "r_pin_rows_cte",
            Kind::Incremental,
            &format!(
                "WITH r AS (SELECT c.gid, c.oid, c.pos, o.label, s0.val AS a1, v0.val AS a2, \
                 p0.val AS a3, n0.val AS a5 FROM obj_link c JOIN obj o ON o.oid = c.oid {PIN_JOINS}) \
                 SELECT gid AS grp, oid AS obj_id, pos, label, a1 AS x1, a2 AS x2, a3, a5 FROM r"
            ),
        ),
        // Grouped by object: the aliases give units straight from the row images.
        ViewSpec::new(
            "r_pin_obj",
            Kind::Incremental,
            &format!(
                "SELECT o.oid, MAX(s0.val) AS a1, MAX(s1.val) AS b1, MAX(v0.val) AS a2, \
                 MAX(v1.val) AS b2, SUM(p0.val) AS a3, MAX(w0.val) AS a4, MAX(n0.val) AS a5 \
                 FROM obj o {PIN_JOINS} GROUP BY o.oid"
            ),
        ),
    ]
}

/// A transaction that changes several values of one object updates several rows of the same
/// value table, and every row change was recorded for every alias of the table, whatever its
/// key / scope constants. Each such transaction then gave images to all seven lookup aliases,
/// more than the lookups combine (`lookback::MAX_TABLES`), and the grouped views were rebuilt
/// instead of refreshed, over and over under ordinary writes. A row an alias's constant filters
/// reject is never that alias's row, so concurrent single-object transactions stay incremental;
/// rows also move into and out of the filters (key and scope changes).
#[test]
fn reg_pinned_aliases_see_only_their_rows() {
    scenario("reg_pinned", |ctx| async move {
        let specs = pin_views();
        let mut ddl: Vec<String> = PIN_DDL.iter().map(|s| s.to_string()).collect();
        ddl.extend(pin_seed());
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let (db, mut eng) = setup(&ctx, "reg_pinned", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let before = eng.snapshot();
        // Concurrent single-object transactions: keys 11 and 12 (scope 3), 11 (scope 5) and a
        // key no view reads, one object per transaction, each writer its own objects.
        let mut writers = Vec::new();
        for w in 0..4u32 {
            let dsn = db.dsn.clone();
            writers.push(tokio::spawn(async move {
                let mut c = connect(&dsn).await?;
                for i in 0..40u32 {
                    let o = 1 + w + 4 * (i % 6);
                    let set = |a: u32, s: u32, v: u32| {
                        format!(
                            "UPDATE obj_attr SET val = {v} WHERE oid = {o} \
                             AND aid = {a} AND scope = {s}"
                        )
                    };
                    let stmts = [
                        "START TRANSACTION".to_string(),
                        set(11, 3, 1 + (i + w) % 2),
                        set(12, 3, 1 + (i * 3 + w) % 4),
                        set(11, 5, 1 + i % 2),
                        set(40, 3, i),
                        "COMMIT".to_string(),
                    ];
                    for s in &stmts {
                        exec(&mut c, s).await?;
                    }
                }
                Ok::<_, anyhow::Error>(())
            }));
        }
        for w in writers {
            w.await.context("writer panicked")??;
        }
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "concurrent single-object transactions",
        )
        .await?;
        let txs = eng.snapshot().since(&before);
        ctx.log(format!("after 160 transactions: {}", fmt_snapshot(&txs)));
        // Rows moving into and out of the aliases' filters.
        let mut c = db.conn().await?;
        let steps: &[(&str, &[&str])] = &[
            (
                "key moves from one alias to another (15 -> 16)",
                &["UPDATE obj_attr SET aid = 16 WHERE oid = 1 AND aid = 15 AND scope = 3"],
            ),
            (
                "key moves out of every alias (16 -> 41)",
                &["UPDATE obj_attr SET aid = 41 WHERE oid = 1 AND aid = 16 AND scope = 3"],
            ),
            (
                "key moves back into an alias (41 -> 15), value changed with it",
                &["UPDATE obj_attr SET aid = 15, val = 42 WHERE oid = 1 AND aid = 41"],
            ),
            (
                "scope moves out of an alias (12: 5 -> 6), another row's value changes in it",
                &[
                    "UPDATE obj_attr SET scope = 6 WHERE oid = 4 AND aid = 12 AND scope = 5",
                    "UPDATE obj_attr SET scope = 5, val = 3 WHERE oid = 8 AND aid = 12 AND scope = 5",
                ],
            ),
            (
                "scope moves back in",
                &["UPDATE obj_attr SET scope = 5 WHERE oid = 4 AND aid = 12 AND scope = 6"],
            ),
            (
                "key moves within an IN list (13 -> 14)",
                &["UPDATE obj_attr SET aid = 14 WHERE oid = 3 AND aid = 13"],
            ),
            (
                "the inner-joined alias's row moves out (object leaves) and back",
                &[
                    "START TRANSACTION",
                    "UPDATE obj_attr SET aid = 10 WHERE oid = 6 AND aid = 11 AND scope = 3",
                    "UPDATE obj_attr SET scope = 7 WHERE oid = 7 AND aid = 11 AND scope = 3",
                    "COMMIT",
                ],
            ),
            (
                "they come back in one transaction with other changes",
                &[
                    "START TRANSACTION",
                    "UPDATE obj_attr SET aid = 11 WHERE oid = 6 AND aid = 10",
                    "UPDATE obj_attr SET scope = 3 WHERE oid = 7 AND aid = 11 AND scope = 7",
                    "UPDATE obj_attr SET val = 5 WHERE oid = 7 AND aid = 12 AND scope = 3",
                    "COMMIT",
                ],
            ),
            (
                "unread keys inserted, changed, deleted",
                &[
                    "INSERT INTO obj_attr (oid, aid, scope, val) VALUES (5, 50, 3, 1), (5, 11, 6, 1)",
                    "UPDATE obj_attr SET val = 2 WHERE oid = 5 AND aid IN (50, 40)",
                    "DELETE FROM obj_attr WHERE oid = 5 AND (aid = 50 OR scope = 6)",
                ],
            ),
            (
                "read rows deleted, re-inserted and re-keyed",
                &[
                    "DELETE FROM obj_attr WHERE oid = 9 AND aid IN (11, 15)",
                    "INSERT INTO obj_attr (oid, aid, scope, val) VALUES (9, 11, 3, 2), (9, 16, 3, 7)",
                    "UPDATE obj_attr SET vid = vid + 100000 WHERE oid = 10 AND aid = 12 AND scope = 3",
                ],
            ),
        ];
        for (what, stmts) in steps {
            exec_all(&mut c, stmts).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
        }
        let d = eng.snapshot().since(&before);
        ctx.log(format!("whole run: {}", fmt_snapshot(&d)));
        ensure_pruned(&d, 10)?;
        ensure!(
            d.full_rebuilds == 0,
            "single-object transactions rebuilt the views ({} rebuilds): {}",
            d.full_rebuilds,
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// Constant filters compare the decoded binlog value with the literal: at the ends of every
/// integer range (signed and unsigned, 8 to 64 bits) a row moving into or out of an alias's
/// filter must be seen by exactly that alias, also through a NULL and a STORED generated column.
#[test]
fn reg_const_filters_at_integer_extremes() {
    scenario("reg_const_int", |ctx| async move {
        let ddl = [
            "CREATE TABLE ks (id INT PRIMARY KEY)",
            "CREATE TABLE kv (id INT PRIMARY KEY, ts TINYINT NULL, tu TINYINT UNSIGNED NULL, \
             ms MEDIUMINT NULL, mu MEDIUMINT UNSIGNED NULL, bs BIGINT NULL, bu BIGINT UNSIGNED NULL, \
             g INT AS (ts + 1) STORED, v INT NOT NULL)",
            "INSERT INTO ks VALUES (1), (2), (3)",
            "INSERT INTO kv (id, ts, tu, ms, mu, bs, bu, v) VALUES (1, 0, 0, 0, 0, 0, 0, 10), \
             (2, -128, 255, -8388608, 16777215, -9223372036854775808, 18446744073709551615, 20), \
             (3, NULL, NULL, NULL, NULL, NULL, NULL, 30)",
        ];
        let specs = vec![ViewSpec::new(
            "r_int_ends",
            Kind::Incremental,
            "SELECT k.id, a.v AS a, b.v AS b, c.v AS c, d.v AS d, f.v AS f, h.v AS h, j.v AS j \
             FROM ks k \
             LEFT JOIN kv a ON a.id = k.id AND a.ts = -128 \
             LEFT JOIN kv b ON b.id = k.id AND b.tu = 255 \
             LEFT JOIN kv c ON c.id = k.id AND c.ms IN (-8388608, 8388607) \
             LEFT JOIN kv d ON d.id = k.id AND d.mu = 16777215 \
             LEFT JOIN kv f ON f.id = k.id AND f.bs <=> -9223372036854775808 \
             LEFT JOIN kv h ON h.id = k.id AND h.bu = 18446744073709551615 \
             LEFT JOIN kv j ON j.id = k.id AND j.g = -127",
        )];
        let (db, mut eng) = setup(&ctx, "reg_const_int", &ddl, &specs, &[]).await?;
        let mut c = db.conn().await?;
        let steps: &[(&str, &str)] = &[
            (
                "row 1 moves into every filter",
                "UPDATE kv SET ts = -128, tu = 255, ms = 8388607, mu = 16777215, \
                 bs = -9223372036854775808, bu = 18446744073709551615, v = 11 WHERE id = 1",
            ),
            (
                "row 2 moves out by one",
                "UPDATE kv SET ts = -127, tu = 254, ms = -8388607, mu = 16777214, \
                 bs = -9223372036854775807, bu = 18446744073709551614, v = 21 WHERE id = 2",
            ),
            (
                "row 3 moves in from NULL",
                "UPDATE kv SET ts = -128, tu = 255, ms = -8388608, mu = 16777215, \
                 bs = -9223372036854775808, bu = 18446744073709551615, v = 31 WHERE id = 3",
            ),
            (
                "row 1 moves out to NULL",
                "UPDATE kv SET ts = NULL, tu = NULL, ms = NULL, mu = NULL, bs = NULL, bu = NULL, \
                 v = 12 WHERE id = 1",
            ),
            (
                "row 2 moves to the other end",
                "UPDATE kv SET ts = 127, tu = 0, ms = 8388607, mu = 0, bs = 9223372036854775807, \
                 bu = 0, v = 22 WHERE id = 2",
            ),
        ];
        for (what, stmt) in steps {
            exec_all(&mut c, &[stmt]).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
        }
        eng.stop().await
    });
}

/// Partial direct units: in a view grouped by (link group, object), an object value alias
/// gives the object part of the unit and a group value alias the group part, through the join
/// equalities. Their changes refresh every unit with that part, with no lookup query and no part
/// in the lookup combinations: concurrent object and group transactions (which also touch more
/// aliases together than the lookups combine) stay incremental without one lookup. A permuted
/// formulation of the view runs alongside.
#[test]
fn reg_partial_units() {
    scenario("reg_partial", |ctx| async move {
        let mut ddl: Vec<String> = PIN_DDL.iter().map(|s| s.to_string()).collect();
        ddl.extend(pin_seed());
        ddl.push(
            "CREATE TABLE grp (gid SMALLINT UNSIGNED PRIMARY KEY, name VARCHAR(20) NOT NULL)"
                .into(),
        );
        ddl.push(
            "CREATE TABLE grp_attr (vid INT AUTO_INCREMENT PRIMARY KEY, \
             gid BIGINT NOT NULL, aid TINYINT UNSIGNED NOT NULL, \
             scope SMALLINT NOT NULL, val INT NULL, \
             UNIQUE KEY grp_aid_scope (gid, aid, scope))"
                .into(),
        );
        ddl.push("INSERT INTO grp VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')".into());
        let mut gi = Vec::new();
        for g in 1..=4 {
            for (a, s) in [(21, 3), (21, 5), (22, 3), (40, 3)] {
                gi.push(format!("({g}, {a}, {s}, {})", (g + a) % 2));
            }
        }
        ddl.push(format!(
            "INSERT INTO grp_attr (gid, aid, scope, val) VALUES {}",
            gi.join(", ")
        ));
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let select = "SELECT c.gid, o.oid, MAX(c.pos) AS pos, COUNT(*) AS n, \
             COALESCE(MAX(s1.val), MAX(s0.val)) AS a1, MAX(v0.val) AS a2, MAX(w0.val) AS a4, \
             COALESCE(MAX(ka1.val), MAX(ka0.val)) AS g1, MAX(kn0.val) AS g2, MAX(k.name) AS gname";
        let specs = vec![
            ViewSpec::new(
                "r_partial",
                Kind::Incremental,
                &format!(
                    "{select} FROM obj_link c JOIN obj o ON o.oid = c.oid \
                     JOIN grp k ON k.gid = c.gid \
                     JOIN obj_attr s0 ON s0.oid = o.oid AND s0.aid = 11 AND s0.scope = 3 \
                     LEFT JOIN obj_attr s1 ON s1.oid = o.oid AND s1.aid = 11 AND s1.scope = 5 \
                     JOIN obj_attr v0 ON v0.oid = c.oid AND v0.aid = 12 AND v0.scope = 3 \
                     LEFT JOIN obj_attr w0 ON w0.oid = o.oid AND w0.aid = 15 AND w0.scope = 3 \
                     JOIN grp_attr ka0 ON ka0.gid = k.gid AND ka0.aid = 21 AND ka0.scope = 3 \
                     LEFT JOIN grp_attr ka1 ON ka1.gid = k.gid AND ka1.aid = 21 AND ka1.scope = 5 \
                     LEFT JOIN grp_attr kn0 ON kn0.gid = c.gid AND kn0.aid = 22 AND kn0.scope = 3 \
                     GROUP BY c.gid, o.oid"
                ),
            ),
            // Permuted joins, carrying equalities and constants in the WHERE, the group key
            // not selected under its own name.
            ViewSpec::new(
                "r_partial_perm",
                Kind::Incremental,
                "SELECT c.gid AS grp_key, o.oid AS obj_key, MAX(c.pos) AS pos, COUNT(*) AS n, \
                 COALESCE(MAX(s1.val), MAX(s0.val)) AS a1, MAX(v0.val) AS a2, MAX(w0.val) AS a4, \
                 COALESCE(MAX(ka1.val), MAX(ka0.val)) AS g1, MAX(kn0.val) AS g2, MAX(k.name) AS gname \
                 FROM obj_attr v0, grp_attr ka0 JOIN grp k ON k.gid = ka0.gid \
                 JOIN obj_link c ON c.gid = k.gid JOIN obj o ON o.oid = c.oid \
                 JOIN obj_attr s0 ON s0.oid = o.oid \
                 LEFT JOIN grp_attr kn0 ON kn0.gid = c.gid AND kn0.aid = 22 AND kn0.scope = 3 \
                 LEFT JOIN obj_attr w0 ON w0.oid = o.oid AND 15 = w0.aid AND w0.scope = 3 \
                 LEFT JOIN grp_attr ka1 ON ka1.gid = k.gid AND ka1.scope = 5 AND ka1.aid = 21 \
                 LEFT JOIN obj_attr s1 ON s1.oid = o.oid AND s1.aid IN (11) AND s1.scope = 5 \
                 WHERE v0.oid = c.oid AND ka0.aid = 21 AND ka0.scope = 3 \
                 AND s0.aid = 11 AND s0.scope = 3 AND v0.aid = 12 AND v0.scope = 3 \
                 GROUP BY c.gid, o.oid",
            ),
        ];
        let (db, mut eng) = setup(&ctx, "reg_partial", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        for s in &specs {
            let mode: Option<String> = typed_exec_first(
                &mut sc,
                "SELECT `mode` FROM _lazyview_state WHERE name = ?",
                (s.name.as_str(),),
            )
            .await?;
            ensure!(
                mode.as_deref() == Some("incremental"),
                "{} is not maintained incrementally: {mode:?}",
                s.name
            );
        }
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let before = eng.snapshot();
        let mut writers = Vec::new();
        for w in 0..4u32 {
            let dsn = db.dsn.clone();
            writers.push(tokio::spawn(async move {
                let mut c = connect(&dsn).await?;
                for i in 0..40u32 {
                    let (table, key, id, attrs): (&str, &str, u32, &[(u32, u32)]) = if i % 3 == 2 {
                        ("grp_attr", "gid", 1 + (w + i) % 4, &[(21, 3), (22, 3), (21, 5), (40, 3)])
                    } else {
                        ("obj_attr", "oid", 1 + w + 4 * (i % 6), &[(11, 3), (12, 3), (11, 5), (15, 3), (40, 3)])
                    };
                    let mut stmts = vec!["START TRANSACTION".to_string()];
                    for (k, (a, s)) in attrs.iter().enumerate() {
                        stmts.push(format!(
                            "UPDATE {table} SET val = {} WHERE {key} = {id} AND aid = {a} AND scope = {s}",
                            (i + w + k as u32) % 3
                        ));
                    }
                    stmts.push("COMMIT".into());
                    for s in &stmts {
                        exec(&mut c, s).await?;
                    }
                }
                Ok::<_, anyhow::Error>(())
            }));
        }
        for w in writers {
            w.await.context("writer panicked")??;
        }
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "concurrent object and group transactions",
        )
        .await?;
        let mut c = db.conn().await?;
        let steps: &[(&str, &[&str])] = &[
            (
                "a group value moves between aliases and scopes",
                &[
                    "UPDATE grp_attr SET aid = 22 WHERE gid = 2 AND aid = 21 AND scope = 5",
                    "UPDATE grp_attr SET scope = 5 WHERE gid = 3 AND aid = 22 AND scope = 3",
                ],
            ),
            (
                "an object value moves to another object, a group value to another group",
                &[
                    "UPDATE obj_attr SET oid = 25 WHERE oid = 2 AND aid = 15 AND scope = 3",
                    "UPDATE grp_attr SET gid = 9 WHERE gid = 4 AND aid = 21 AND scope = 3",
                ],
            ),
            (
                "they move back, with a link and a group change",
                &[
                    "START TRANSACTION",
                    "UPDATE obj_attr SET oid = 2 WHERE oid = 25 AND aid = 15",
                    "UPDATE grp_attr SET gid = 4 WHERE gid = 9",
                    "UPDATE obj_link SET gid = 3 WHERE gid = 2 AND oid = 4",
                    "UPDATE grp SET name = 'bb' WHERE gid = 2",
                    "COMMIT",
                ],
            ),
            (
                "rows deleted and inserted",
                &[
                    "DELETE FROM grp_attr WHERE gid = 1 AND aid = 22",
                    "DELETE FROM obj_attr WHERE oid = 5 AND aid = 11 AND scope = 5",
                    "INSERT INTO grp_attr (gid, aid, scope, val) VALUES (1, 22, 3, 7)",
                    "INSERT INTO obj_link VALUES (1, 7, 3)",
                ],
            ),
        ];
        for (what, stmts) in steps {
            exec_all(&mut c, stmts).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
        }
        let d = eng.snapshot().since(&before);
        ctx.log(format!("whole run: {}", fmt_snapshot(&d)));
        ensure_pruned(&d, 1)?;
        ensure!(
            d.full_rebuilds == 0 && d.lookup_queries == 0,
            "partial units: {} rebuilds, {} lookup queries: {}",
            d.full_rebuilds,
            d.lookup_queries,
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// Cascading-FK parents whose row gives the changed units: a parent read through a partial
/// alias traces its cascades (its own change refreshes every group holding it); a child alias
/// whose partial unit is the FK gets partial keys from the parent's key (ON DELETE CASCADE and
/// SET NULL); a child alias pinned by constant filters on the FK ignores other parent rows, and
/// a pinned parent row finds its units through a presence column of the materialized table; a
/// route the plan cannot derive (a HAVING over a NULL-side pinned alias) still ignores parent
/// keys outside the pins, and follows its pinned key through the cascade map
/// (or the binlog, where the server logs the cascaded rows). Parent deletes and
/// key updates (the children's rows change without binlog events) leave the views exact without
/// a rebuild.
#[test]
fn reg_cascades_derived_from_the_parent() {
    scenario("reg_casc_derived", |ctx| async move {
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE kind (kid SMALLINT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE obj (oid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE obj_link (gid MEDIUMINT UNSIGNED NOT NULL, oid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, oid))"
                .into(),
            "CREATE TABLE obj_attr (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
             oid INT UNSIGNED NOT NULL, aid SMALLINT UNSIGNED NOT NULL, scope TINYINT NOT NULL, \
             val INT NULL, UNIQUE KEY obj_aid_scope (oid, aid, scope), \
             FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (aid) REFERENCES kind (kid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
            "CREATE TABLE obj_tag (tid INT PRIMARY KEY, oid INT UNSIGNED NULL, tag VARCHAR(10) NOT NULL, \
             FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE SET NULL ON UPDATE CASCADE)"
                .into(),
            "INSERT INTO kind VALUES (11, 'a'), (12, 'b'), (40, 'c'), (50, 'd')".into(),
        ];
        let (mut objs, mut links, mut attrs) = (Vec::new(), Vec::new(), Vec::new());
        for o in 1..=12u32 {
            objs.push(format!("({o}, 'o{o}')"));
            links.push(format!("({}, {o}, {})", 1 + o % 3, o * 10));
            for a in [11, 12, 40, 50] {
                attrs.push(format!("({o}, {a}, 3, {})", o + a));
            }
        }
        ddl.push(format!("INSERT INTO obj VALUES {}", objs.join(", ")));
        ddl.push(format!("INSERT INTO obj_link VALUES {}", links.join(", ")));
        ddl.push(format!(
            "INSERT INTO obj_attr (oid, aid, scope, val) VALUES {}",
            attrs.join(", ")
        ));
        ddl.push(
            "INSERT INTO obj_tag VALUES (1, 3, 'x'), (2, 3, 'y'), (3, 4, 'z'), (4, 5, 'w'), (5, NULL, 'v')"
                .into(),
        );
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![
            // Grouped by (group, object), the object read through a partial alias.
            ViewSpec::new(
                "r_casc_grouped",
                Kind::Incremental,
                "SELECT c.gid, o.oid, MAX(c.pos) AS pos, MAX(s.val) AS a1, MAX(t.val) AS a2 \
                 FROM obj_link c JOIN obj o ON o.oid = c.oid \
                 JOIN obj_attr s ON s.oid = o.oid AND s.aid = 11 AND s.scope = 3 \
                 LEFT JOIN obj_attr t ON t.oid = o.oid AND t.aid = 12 AND t.scope = 3 \
                 GROUP BY c.gid, o.oid",
            ),
            // The object not read: the value alias's partial unit is the FK.
            ViewSpec::new(
                "r_casc_noparent",
                Kind::Incremental,
                "SELECT c.gid, c.oid, MAX(c.pos) AS pos, MAX(s.val) AS a1 FROM obj_link c \
                 LEFT JOIN obj_attr s ON s.oid = c.oid AND s.aid = 11 GROUP BY c.gid, c.oid",
            ),
            // Tags whose object is SET NULL by a delete: partial keys from the parent's key.
            ViewSpec::new(
                "r_casc_tags",
                Kind::Incremental,
                "SELECT c.gid, c.oid, COUNT(g.tid) AS tags FROM obj_link c \
                 LEFT JOIN obj_tag g ON g.oid = c.oid GROUP BY c.gid, c.oid",
            ),
            // Select/join anchored on the value table: the object by lineage, the key table by
            // the anchor's pins.
            ViewSpec::new(
                "r_casc_rows",
                Kind::Incremental,
                "SELECT a.vid, a.val, o.label FROM obj_attr a JOIN obj o ON o.oid = a.oid \
                 WHERE a.aid IN (11, 12)",
            ),
            // A HAVING over the NULL-side pinned alias: no presence column, but only its own
            // key can reach the view.
            ViewSpec::new(
                "r_casc_having",
                Kind::Incremental,
                "SELECT c.gid, c.oid, MAX(t.val) AS a3 FROM obj_link c \
                 LEFT JOIN obj_attr t ON t.oid = c.oid AND t.aid = 50 AND t.scope = 3 \
                 GROUP BY c.gid, c.oid HAVING MAX(t.val) IS NULL OR MAX(t.val) > 55",
            ),
        ];
        let (db, mut eng) = setup(&ctx, "reg_casc_derived", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let before = eng.snapshot();
        let mut c = db.conn().await?;
        let steps: &[(&str, &[&str])] = &[
            (
                "a key row no alias reads changes its key, then is deleted (its values follow, \
                 then cascade away)",
                &[
                    "UPDATE kind SET kid = 41 WHERE kid = 40",
                    "DELETE FROM kind WHERE kid = 41",
                ],
            ),
            (
                "objects deleted (values cascade away, tags lose them)",
                &["DELETE FROM obj WHERE oid IN (5, 9)"],
            ),
            (
                "an object's key changes (its values and tags follow by cascade)",
                &["UPDATE obj SET oid = 103 WHERE oid = 3"],
            ),
            (
                "the object comes back under its old key with new values",
                &[
                    "UPDATE obj SET oid = 3 WHERE oid = 103",
                    "UPDATE obj_attr SET val = 77 WHERE oid = 3 AND aid = 11",
                ],
            ),
            (
                "a key row an alias is pinned to changes its key, then is deleted",
                &[
                    "UPDATE kind SET kid = 13 WHERE kid = 12",
                    "DELETE FROM kind WHERE kid = 13",
                ],
            ),
            (
                "an object deleted and its key re-inserted in one transaction",
                &[
                    "START TRANSACTION",
                    "DELETE FROM obj WHERE oid = 7",
                    "INSERT INTO obj VALUES (7, 'again')",
                    "INSERT INTO obj_attr (oid, aid, scope, val) VALUES (7, 11, 3, 5)",
                    "COMMIT",
                ],
            ),
            (
                "a key row an alias is pinned to is deleted",
                &["DELETE FROM kind WHERE kid = 11"],
            ),
        ];
        for (what, stmts) in steps {
            exec_all(&mut c, stmts).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
        }
        let d = eng.snapshot().since(&before);
        ctx.log(format!(
            "parent deletes and key updates: {}",
            fmt_snapshot(&d)
        ));
        ensure!(
            d.full_rebuilds == 0,
            "cascades whose units the parent's row gives rebuilt the views: {}",
            fmt_snapshot(&d)
        );
        // The key the HAVING view pins still reaches it: no derivation there, its rows come
        // back from the cascade map.
        let before = eng.snapshot();
        exec_all(&mut c, &["DELETE FROM kind WHERE kid = 50"]).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the key row the HAVING view pins is deleted",
        )
        .await?;
        let d = eng.snapshot().since(&before);
        // Where the server logs the cascaded child rows (before the parent's row event), they reach
        // the view through the binlog and leave the cache empty under the parent key: nothing to
        // replay from the map.
        let logged = cascades_logged(&mut c).await?;
        ensure!(
            d.full_rebuilds == 0 && (logged || d.cascade_rows > 0),
            "a pinned key of a route the plan cannot derive was not followed through the cascade map: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// Cascades no derivation follows, through the cascade map: the child rows the storage engine
/// deletes or re-keys without binlog events are replayed from the map through every route of
/// the child table. Views keyed by group read the children through link hops: one hop (values
/// pinned to one key, read through the link), two (boxes), three (box items, a cascade of a
/// cascade), a SET NULL child, a select/join view, and equivalent formulations of the one-hop
/// view. Steps: deletes through 1 / 2 / 3 hops, one transaction deleting values, links and their
/// object, a key update (children follow), a link moving between groups, a delete and re-insert
/// of a key in one transaction, rows inserted after the build then cascaded (in a later and in
/// the same window), values moved out of the pinned key before their object goes, a key moved and
/// the new key deleted in one transaction (children found under the key they moved to), a key
/// deleted, re-inserted with new children and deleted again. Every step against the oracle,
/// without a rebuild, refreshing only the groups it touches.
#[test]
fn reg_cascades_through_the_map() {
    scenario("reg_casc_map", |ctx| async move {
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE grp (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE obj (oid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE obj_link (gid INT UNSIGNED NOT NULL, oid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, oid), \
             FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES grp (gid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
            "CREATE TABLE obj_attr (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
             oid INT UNSIGNED NOT NULL, aid SMALLINT UNSIGNED NOT NULL, val INT NULL, \
             UNIQUE KEY obj_aid (oid, aid), \
             FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
            "CREATE TABLE obj_part (pid INT PRIMARY KEY, oid INT UNSIGNED NULL, qty INT NOT NULL, \
             FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE SET NULL ON UPDATE CASCADE)"
                .into(),
            "CREATE TABLE obj_box (bid INT PRIMARY KEY, oid INT UNSIGNED NOT NULL, \
             FOREIGN KEY (oid) REFERENCES obj (oid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
            "CREATE TABLE box_item (iid INT PRIMARY KEY, bid INT NOT NULL, w INT NOT NULL, \
             FOREIGN KEY (bid) REFERENCES obj_box (bid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
        ];
        let groups: Vec<String> = (1..=8u32).map(|g| format!("({g}, 'g{g}')")).collect();
        ddl.push(format!("INSERT INTO grp VALUES {}", groups.join(", ")));
        let (mut objs, mut links, mut attrs, mut parts, mut boxes, mut items) = (
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        );
        for o in 1..=60u32 {
            objs.push(format!("({o}, 'o{o}')"));
            links.push(format!("({}, {o}, {})", 1 + o % 8, o * 10));
            if o % 3 == 0 {
                links.push(format!("({}, {o}, {})", 1 + (o + 3) % 8, o * 10 + 1));
            }
            for a in [11, 12] {
                attrs.push(format!("({o}, {a}, {})", (o * a) % 17));
            }
            parts.push(format!("({o}, {o}, {})", o % 5 + 1));
            boxes.push(format!("({}, {o})", 100 + o));
            for k in 0..2 {
                items.push(format!(
                    "({}, {}, {})",
                    1000 + 2 * o + k,
                    100 + o,
                    o % 7 + k
                ));
            }
        }
        ddl.push(format!("INSERT INTO obj VALUES {}", objs.join(", ")));
        ddl.push(format!("INSERT INTO obj_link VALUES {}", links.join(", ")));
        ddl.push(format!(
            "INSERT INTO obj_attr (oid, aid, val) VALUES {}",
            attrs.join(", ")
        ));
        ddl.push(format!("INSERT INTO obj_part VALUES {}", parts.join(", ")));
        ddl.push(format!("INSERT INTO obj_box VALUES {}", boxes.join(", ")));
        ddl.push(format!("INSERT INTO box_item VALUES {}", items.join(", ")));
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![
            // One hop: the values of one key, through the link.
            ViewSpec::new(
                "r_map_hop1",
                Kind::Incremental,
                "SELECT c.gid, COUNT(*) AS n, SUM(a.val) AS s FROM obj_link c \
                 JOIN obj_attr a ON a.oid = c.oid AND a.aid = 11 GROUP BY c.gid",
            ),
            // ... written another way: permuted, the pin in the WHERE.
            ViewSpec::new(
                "r_map_hop1_permuted",
                Kind::Incremental,
                "SELECT c.gid AS grp_id, SUM(a.val) AS total, COUNT(*) AS cnt FROM obj_attr a \
                 JOIN obj_link c ON c.oid = a.oid WHERE a.aid IN (11) GROUP BY c.gid",
            ),
            // ... comma join, swapped equality.
            ViewSpec::new(
                "r_map_hop1_comma",
                Kind::Incremental,
                "SELECT c.gid, COUNT(*) AS n, SUM(a.val) AS s FROM obj_link c, obj_attr a \
                 WHERE c.oid = a.oid AND 11 = a.aid GROUP BY c.gid",
            ),
            // ... wrapped in a CTE with renamed outputs.
            ViewSpec::new(
                "r_map_hop1_cte",
                Kind::Incremental,
                "WITH w AS (SELECT c.gid AS g, a.val AS v FROM obj_link c \
                 JOIN obj_attr a ON a.oid = c.oid AND a.aid = 11) \
                 SELECT g AS group_key, COUNT(*) AS n, SUM(v) AS s FROM w GROUP BY g",
            ),
            // Two hops (boxes) and three (their items: a cascade of a cascade).
            ViewSpec::new(
                "r_map_hop2",
                Kind::Incremental,
                "SELECT c.gid, COUNT(*) AS n, SUM(b.bid) AS sb FROM obj_link c \
                 JOIN obj_box b ON b.oid = c.oid GROUP BY c.gid",
            ),
            ViewSpec::new(
                "r_map_hop3",
                Kind::Incremental,
                "SELECT c.gid, COUNT(*) AS n, SUM(i.w) AS w FROM obj_link c \
                 JOIN obj_box b ON b.oid = c.oid JOIN box_item i ON i.bid = b.bid GROUP BY c.gid",
            ),
            // A SET NULL child.
            ViewSpec::new(
                "r_map_setnull",
                Kind::Incremental,
                "SELECT c.gid, COUNT(p.pid) AS np, SUM(p.qty) AS q FROM obj_link c \
                 LEFT JOIN obj_part p ON p.oid = c.oid GROUP BY c.gid",
            ),
            // Select/join, keyed by the value row.
            ViewSpec::new(
                "r_map_rows",
                Kind::Incremental,
                "SELECT a.vid, a.val, c.gid, c.pos FROM obj_attr a JOIN obj_link c \
                 ON c.oid = a.oid WHERE a.aid IN (11, 12)",
            ),
        ];
        let (db, mut eng) = setup(&ctx, "reg_casc_map", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let start = eng.snapshot();
        let mut c = db.conn().await?;
        let steps: &[(&str, &[&str])] = &[
            (
                "an object deleted: links, values, boxes and box items cascade away, parts lose it",
                &["DELETE FROM obj WHERE oid = 3"],
            ),
            (
                "one transaction deletes an object's values and links, then the object",
                &[
                    "START TRANSACTION",
                    "DELETE FROM obj_attr WHERE oid = 4",
                    "DELETE FROM obj_link WHERE oid = 4",
                    "DELETE FROM obj WHERE oid = 4",
                    "COMMIT",
                ],
            ),
            (
                "a box deleted: its items cascade away",
                &["DELETE FROM obj_box WHERE oid = 5"],
            ),
            (
                "an object's key changes: its rows follow (parts too)",
                &["UPDATE obj SET oid = 107 WHERE oid = 7"],
            ),
            (
                "a link moves an object to another group",
                &["UPDATE obj_link SET gid = 8 WHERE oid = 8 AND gid = 1"],
            ),
            (
                "an object deleted and its key re-inserted with new rows in one transaction",
                &[
                    "START TRANSACTION",
                    "DELETE FROM obj WHERE oid = 9",
                    "INSERT INTO obj VALUES (9, 'again')",
                    "INSERT INTO obj_link VALUES (1, 9, 90)",
                    "INSERT INTO obj_attr (oid, aid, val) VALUES (9, 11, 5)",
                    "INSERT INTO obj_box VALUES (900, 9)",
                    "INSERT INTO box_item VALUES (9000, 900, 4)",
                    "COMMIT",
                ],
            ),
            (
                "rows inserted after the build",
                &[
                    "INSERT INTO obj VALUES (61, 'new')",
                    "INSERT INTO obj_link VALUES (2, 61, 610)",
                    "INSERT INTO obj_attr (oid, aid, val) VALUES (61, 11, 7)",
                    "INSERT INTO obj_box VALUES (161, 61)",
                    "INSERT INTO box_item VALUES (1161, 161, 3)",
                ],
            ),
            (
                "... their object deleted",
                &["DELETE FROM obj WHERE oid = 61"],
            ),
            (
                "rows inserted and their object deleted in the same window",
                &[
                    "INSERT INTO obj VALUES (62, 'brief')",
                    "INSERT INTO obj_link VALUES (3, 62, 620)",
                    "INSERT INTO obj_attr (oid, aid, val) VALUES (62, 11, 9)",
                    "DELETE FROM obj WHERE oid = 62",
                ],
            ),
            (
                "values moved out of the pinned key, then their object deleted",
                &[
                    "UPDATE obj_attr SET aid = 13 WHERE oid = 10 AND aid = 11",
                    "DELETE FROM obj WHERE oid = 10",
                ],
            ),
            (
                "an object's key changes and the new key is deleted, in one transaction",
                &[
                    "START TRANSACTION",
                    "UPDATE obj SET oid = 120 WHERE oid = 12",
                    "DELETE FROM obj WHERE oid = 120",
                    "COMMIT",
                ],
            ),
            (
                "an object deleted, its key re-inserted with new rows and deleted again",
                &[
                    "START TRANSACTION",
                    "DELETE FROM obj WHERE oid = 13",
                    "INSERT INTO obj VALUES (13, 'twice')",
                    "INSERT INTO obj_link VALUES (4, 13, 130)",
                    "INSERT INTO obj_attr (oid, aid, val) VALUES (13, 11, 3)",
                    "COMMIT",
                    "DELETE FROM obj WHERE oid = 13",
                ],
            ),
            (
                "a box's key changes and the new key is deleted: its items follow, then go",
                &[
                    "START TRANSACTION",
                    "UPDATE obj_box SET bid = 2014 WHERE oid = 14",
                    "DELETE FROM obj_box WHERE bid = 2014",
                    "COMMIT",
                ],
            ),
            (
                "a group deleted: its links cascade away (the unit's own key)",
                &["DELETE FROM grp WHERE gid = 3"],
            ),
        ];
        let mut cascade_replayed = 0u64;
        for (what, stmts) in steps {
            let before = eng.snapshot();
            let vbefore: Vec<ViewStats> = specs
                .iter()
                .map(|sp| eng.stats_of(&db, &sp.name))
                .collect::<Result<_>>()?;
            exec_all(&mut c, stmts).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
            for (sp, s0) in specs.iter().zip(&vbefore) {
                let s = eng.stats_of(&db, &sp.name)?;
                cascade_replayed += s.cascade_rows - s0.cascade_rows;
                ensure!(
                    s.balanced() && s.whole_view_refreshes == s0.whole_view_refreshes,
                    "{what}: view {} not balanced or refreshed whole: {s:?}",
                    sp.name
                );
            }
            let d = eng.snapshot().since(&before);
            // A step touches at most three groups and a few value rows per view.
            ensure!(
                d.full_rebuilds == 0 && d.units_refreshed <= 8 * specs.len() as u64,
                "{what}: more than the touched groups refreshed: {}",
                fmt_snapshot(&d)
            );
        }
        ensure!(
            cascade_replayed > 0,
            "cascades through the map replayed no row in the per-view stats"
        );
        let d = eng.snapshot().since(&start);
        ctx.log(format!("cascades through the map: {}", fmt_snapshot(&d)));
        ensure!(
            d.full_rebuilds == 0 && d.cascade_rows > 0,
            "cascades through the map rebuilt the views, or replayed no row: {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// Restart gap: with a cached route, a parent deleted while the engine is stopped is
/// replayed from before the startup seed, and the cache counts it as a gap. The children the
/// delete took with it cannot be named from the cache, the plan or the binlog, so the gap marks
/// the whole view: at most one whole-view refresh per view per window, and no full rebuild.
/// Outside a gap window such a replay never refreshes the whole view.
#[test]
fn reg_cascade_restart_gap() {
    scenario("reg_casc_gap", |ctx| async move {
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE grp (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE ent (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE ent_link (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES ent (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES grp (gid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
            "CREATE TABLE ent_val (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
             eid INT UNSIGNED NOT NULL, aid SMALLINT UNSIGNED NOT NULL, val INT NULL, \
             UNIQUE KEY ent_aid (eid, aid), \
             FOREIGN KEY (eid) REFERENCES ent (eid) ON DELETE CASCADE ON UPDATE CASCADE)"
                .into(),
        ];
        let groups: Vec<String> = (1..=8u32).map(|g| format!("({g}, 'g{g}')")).collect();
        ddl.push(format!("INSERT INTO grp VALUES {}", groups.join(", ")));
        ddl.push("INSERT INTO ent VALUES (5, 'e5'), (6, 'e6')".into());
        ddl.push("INSERT INTO ent_link VALUES (1, 5, 50), (1, 6, 60), (3, 5, 51)".into());
        ddl.push("INSERT INTO ent_val (eid, aid, val) VALUES (5, 11, 3), (6, 11, 7)".into());
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![ViewSpec::new(
            "r_gap_hop1",
            Kind::Incremental,
            "SELECT l.gid, COUNT(*) AS n, SUM(v.val) AS s FROM ent_link l \
             JOIN ent_val v ON v.eid = l.eid AND v.aid = 11 GROUP BY l.gid",
        )];
        let (db, mut eng) = setup(&ctx, "reg_casc_gap", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        eng.stop().await?;
        // `ent` is the parent of the cached routes (`^ent:map` into ent_link and ent_val); a `grp`
        // delete is a unit route (the view groups by `l.gid`) and never reaches the cache.
        exec_all(&mut sc, &["DELETE FROM ent WHERE eid = 5"]).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        // A new engine counts from zero, so its baseline is its start (#426): a read after
        // `wait_ready` may already hold the replay's counts, or a rebuild of this start.
        let f0 = lazyview::Snapshot::default();
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        // /stats is published at the end of a flush; after the resume the only event is the
        // skipped childless delete, so wait for the periodic flush (position save, 5 s).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        let s = loop {
            if let Some(s) = eng.view_stats(&db, "r_gap_hop1") {
                if s.cascade_gaps >= 1 {
                    break s;
                }
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "the pre-seed delete was never counted in /stats within 15 s"
            );
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        };
        let d = eng.snapshot().since(&f0);
        ensure!(
            s.cascade_gaps >= 1 && s.whole_view_refreshes <= 1 && d.full_rebuilds == 0,
            "the pre-seed delete was not counted, or refreshed the whole view more than once / \
             rebuilt: {s:?} {}",
            fmt_snapshot(&d)
        );
        // The window's whole-view refresh is what healed the groups the delete left stale (they
        // cannot be named from the cache): the writes under each of them only show that a later
        // change is still absorbed incrementally, with no whole-view refresh outside the window.
        let in_window = s.whole_view_refreshes;
        exec_all(
            &mut sc,
            &[
                "UPDATE ent_val SET val = 8 WHERE eid = 6 AND aid = 11",
                "INSERT INTO ent_link VALUES (3, 6, 61)",
            ],
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the stale groups after a write under each",
        )
        .await?;
        let s = eng.stats_of(&db, "r_gap_hop1")?;
        let d = eng.snapshot().since(&f0);
        ensure!(
            s.cascade_gaps >= 1 && s.whole_view_refreshes == in_window && d.full_rebuilds == 0,
            "the write under the refreshed id was not absorbed incrementally, or cost another \
             whole-view refresh: {s:?} {}",
            fmt_snapshot(&d)
        );
        ctx.log(format!("restart gap: {s:?} {}", fmt_snapshot(&d)));
        eng.stop().await
    });
}

/// Restart gap, a CASCADE key update (issue #167): the parent's key changes while the engine is
/// stopped, so the resume replays it from before the startup seed and the cache counts a gap. The
/// storage engine moved the children to the new key, so the lookup under the old one hits nothing:
/// the units under them are refreshed from the cache's new side instead. The view is oracle-exact
/// at once, with no whole-view refresh and no rebuild.
///
/// A MAP route: `entities` is the cascade's parent and no alias of it (an alias of the parent
/// would trace the change itself, `^entities:traced`, and be immune), and its key gives no unit
/// (the group is `l.gid`, which only a child row of `links` carries). The FK value is a view
/// column, so a key update is visible: the groups of the moved rows change and only the cache
/// knows those rows changed (an engine cascade writes no binlog rows).
#[test]
fn reg_cascade_window_parent_update() {
    scenario("reg_casc_win_upd", |ctx| async move {
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)"
                .into(),
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))"
                .into(),
        ];
        ddl.push("INSERT INTO items VALUES (1, 'i1'), (2, 'i2'), (3, 'i3')".into());
        ddl.push("INSERT INTO entities VALUES (5, 'e5'), (6, 'e6')".into());
        ddl.push(
            "INSERT INTO links (gid, eid, pos) VALUES (1, 5, 10), (2, 5, 20), (3, 6, 30)".into(),
        );
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![ViewSpec::new(
            "r_win_upd",
            Kind::Incremental,
            "SELECT l.gid, COUNT(*) AS n, SUM(l.pos) AS s, MAX(l.eid) AS k FROM links l \
             GROUP BY l.gid",
        )];
        let (db, mut eng) = setup(&ctx, "reg_casc_win_upd", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        // The groups of the rows that will move are (1, 5) and (2, 5); the third one stays.
        eng.stop().await?;
        // Both the parent's key update and the ON UPDATE CASCADE that moved links 1 and 2 sit
        // inside the replay window: the startup seed read them already under eid 9.
        exec_all(&mut sc, &["UPDATE entities SET eid = 9 WHERE eid = 5"]).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        // A new engine counts from zero, so its baseline is its start (#426): a read after
        // `wait_ready` may already hold the replay's counts, or a rebuild of this start.
        let f0 = lazyview::Snapshot::default();
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        // /stats is published at the end of a flush; after the resume nothing else writes, so
        // wait for the periodic flush (position save, 5 s) to publish the gap of the replay.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        let _s = loop {
            if let Some(s) = eng.view_stats(&db, "r_win_upd") {
                if s.cascade_gaps >= 1 {
                    break s;
                }
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "the replayed key update was never counted as a gap in /stats within 15 s"
            );
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        };
        // Nothing was written under the moved groups since the resume: they are exact at once.
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the groups the replayed key update moved",
        )
        .await?;
        let s = eng.stats_of(&db, "r_win_upd")?;
        let d = eng.snapshot().since(&f0);
        ensure!(
            s.cascade_gaps >= 1 && s.whole_view_refreshes == 0 && d.full_rebuilds == 0,
            "the replayed key update was not counted as a gap, or refreshed the whole view / \
             rebuilt: {s:?} {}",
            fmt_snapshot(&d)
        );
        ctx.log(format!("gap-window key update: {s:?} {}", fmt_snapshot(&d)));
        eng.stop().await
    });
}

/// Restart gap, a CASCADE delete (issue #167): the parent is deleted while the engine is stopped,
/// so the resume replays it from before the startup seed and the cache counts a gap. The storage
/// engine deleted the children with it, so the lookup under the parent's key hits nothing and no
/// other key holds them: their units cannot be named from the cache, the plan or the binlog. The
/// whole view is refreshed once for the window (`mark_all`, a refresh and not a rebuild), so the
/// row of the group the deleted parent was the only member of is gone at once.
///
/// A MAP route, as in [`reg_cascade_window_parent_update`]: `entities` is the cascade's parent, is
/// not an alias of the view (an alias of it would trace the delete itself and be immune), and its
/// key gives no unit (the group is `l.gid`, which only a child row of `links` carries); the FK
/// value is not a view column, so only the cache knows the row is gone.
#[test]
fn reg_cascade_window_parent_delete() {
    scenario("reg_casc_win_del", |ctx| async move {
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)"
                .into(),
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))"
                .into(),
        ];
        ddl.push("INSERT INTO items VALUES (1, 'i1'), (2, 'i2'), (3, 'i3')".into());
        ddl.push("INSERT INTO entities VALUES (5, 'e5'), (6, 'e6')".into());
        ddl.push(
            "INSERT INTO links (gid, eid, pos) VALUES (1, 5, 10), (2, 5, 20), (3, 6, 30)".into(),
        );
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![ViewSpec::new(
            "r_win_del",
            Kind::Incremental,
            "SELECT l.gid, COUNT(*) AS n, SUM(l.pos) AS s FROM links l GROUP BY l.gid",
        )];
        let (db, mut eng) = setup(&ctx, "reg_casc_win_del", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        // Group 3 has one row, under entity 6: deleting that parent empties the group.
        eng.stop().await?;
        // Both the parent delete and the ON DELETE CASCADE that removed links (3, 6) sit inside
        // the replay window: the startup seed read the row already gone.
        exec_all(&mut sc, &["DELETE FROM entities WHERE eid = 6"]).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        // A new engine counts from zero, so its baseline is its start (#426): a read after
        // `wait_ready` may already hold the replay's counts, or a rebuild of this start.
        let f0 = lazyview::Snapshot::default();
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        // /stats is published at the end of a flush, and the whole-view refresh of the window is
        // applied by that same flush; nothing else writes after the resume, so wait for the
        // periodic flush (position save, 5 s) to publish both the gap and the refresh.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        let _s = loop {
            if let Some(s) = eng.view_stats(&db, "r_win_del") {
                if s.cascade_gaps >= 1 {
                    break s;
                }
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "the replayed parent delete was never counted as a gap in /stats within 15 s"
            );
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        };
        // Nothing was written since the resume: the group the deleted parent was the only member
        // of is gone at once, and the other two are exact.
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the group the replayed parent delete emptied",
        )
        .await?;
        let s = eng.stats_of(&db, "r_win_del")?;
        let d = eng.snapshot().since(&f0);
        ensure!(
            s.cascade_gaps >= 1 && s.whole_view_refreshes <= 1 && d.full_rebuilds == 0,
            "the replayed parent delete was not counted as a gap, or refreshed the whole view \
             more than once, or rebuilt: {s:?} {}",
            fmt_snapshot(&d)
        );
        ctx.log(format!(
            "gap-window parent delete: {s:?} {}",
            fmt_snapshot(&d)
        ));
        eng.stop().await
    });
}

/// Restart gap, a CASCADE delete whose children the view CAN name from the materialized table
/// (issue #408): the parent is deleted while the engine is stopped, so the resume replays it from
/// before the startup seed and the cache counts a gap. The storage engine deleted the children with
/// it, so the cache's lookup under the parent's key hits nothing and the seed never held them. But
/// the view carries the child's FK value in a materialized column, so the vanished children's units
/// are named by ONE bounded read of the materialized table instead of `mark_all`: the view is exact
/// at convergence and the incremental view never falls back to a whole-view refresh
/// (`whole_view_refreshes == 0`).
///
/// The MAP route is `^entities:map` (`entities` is the cascade's parent and no alias of the view);
/// its child `links` is read by the view and its FK `eid` is a selected column, so every materialized
/// row a child under `entities` contributes to carries that child's FK value (the plan fact of the
/// cascade map, issue #408), and no cascade continues out of `links`.
#[test]
fn reg_cascade_window_parent_delete_named() {
    scenario("reg_casc_win_del_named", |ctx| async move {
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)"
                .into(),
            // The FK `eid` is the LEADING primary-key column (row key `(eid, gid)`), so the naming
            // read `WHERE eid = <old>` is a range on the row-key index, not a full scan (#408 R1).
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (eid, gid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))"
                .into(),
        ];
        ddl.push("INSERT INTO items VALUES (1, 'i1'), (2, 'i2'), (3, 'i3')".into());
        ddl.push("INSERT INTO entities VALUES (5, 'e5'), (6, 'e6')".into());
        ddl.push("INSERT INTO links VALUES (1, 5, 10), (2, 5, 20), (3, 6, 30)".into());
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        // A child-only style view: it reads `links` and selects the FK `eid`, so the vanished
        // children's units (the `links` primary keys) are nameable from the materialized table.
        let specs = vec![ViewSpec::new(
            "r_win_del_named",
            Kind::Incremental,
            "SELECT l.gid, l.eid, l.pos FROM links l",
        )];
        let (db, mut eng) = setup(&ctx, "reg_casc_win_del_named", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        // `links (3, 6)` is the only row under entity 6: deleting that parent must drop it.
        eng.stop().await?;
        // Both the parent delete and the ON DELETE CASCADE that removed links (3, 6) sit inside
        // the replay window: the startup seed read the row already gone.
        exec_all(&mut sc, &["DELETE FROM entities WHERE eid = 6"]).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        // A new engine counts from zero, so its baseline is its start (#426): a read after
        // `wait_ready` may already hold the replay's counts, or a rebuild of this start.
        let f0 = lazyview::Snapshot::default();
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        // /stats is published at the end of a flush; nothing else writes after the resume, so wait
        // for the periodic flush (position save, 5 s) to publish the gap of the replay. Polls at the
        // shared 50 ms cadence (`common::wait_until`), not a hand-rolled 200 ms loop (owner rule).
        wait_until(
            "the replayed parent delete counted as a gap in /stats",
            std::time::Duration::from_secs(15),
            || {
                let s = eng.view_stats(&db, "r_win_del_named");
                async move { Ok(s.is_some_and(|s| s.cascade_gaps >= 1)) }
            },
        )
        .await?;
        // Nothing was written since the resume: the row under the deleted parent is gone at once and
        // the other two are exact (the named units were refreshed, not the whole view).
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the rows the replayed parent delete removed",
        )
        .await?;
        let s = eng.stats_of(&db, "r_win_del_named")?;
        let d = eng.snapshot().since(&f0);
        ensure!(
            s.cascade_gaps >= 1
                && s.whole_view_refreshes == 0
                && d.full_rebuilds == 0
                && d.cascade_children_named >= 1
                && d.cascade_gap_mark_all == 0,
            "the replayed parent delete was not counted as a gap, fell back to a whole-view \
             refresh / rebuilt, or did not NAME the vanished children (must name them from the \
             materialized table: cascade_children_named >= 1 and cascade_gap_mark_all == 0, not \
             mark_all): {s:?} {}",
            fmt_snapshot(&d)
        );
        ctx.log(format!(
            "gap-window named parent delete: {s:?} {}",
            fmt_snapshot(&d)
        ));
        eng.stop().await
    });
}

/// Issue #408 R4 — the analyzer's name-ability gate, exercised end to end. Every scenario is the
/// same gap-window parent delete of `reg_cascade_window_parent_delete_named`, but the child table
/// and the view differ so the analyzer's plan fact (`CascadeRoute::name_cols`) lands on a different
/// gate branch. All four assert the same guard — a gap-window parent delete never forces a STREAMED
/// whole-view rebuild (`whole_view_refreshes == 0`; that counter counts only `built(whole = true)`)
/// — and require `cascade_gaps == 1` with the view exact at convergence. Read the mechanism note
/// below before reading `whole_view_refreshes == 0` as "no whole-view read happened".
///
/// The parent's DELETE reaches the engine only through the **cascade cache** — a row the server
/// moves with `ON DELETE CASCADE` never appears on the source's binlog (`docs/views.md:340`,
/// `docs/internals.md:81`), so after the restart the flush replays the parent change from the cache
/// it seeds, not from a child binlog event. Where that cache pins the vanished child's old unit key,
/// the engine refreshes exactly that unit — a targeted refresh, no whole-view read — whether or not
/// the route is nameable; that is what the two non-nameable legs do (measured
/// `cascade_gap_mark_all == 0` on mariadb114). The #408 fix matters on the NAMEABLE route: it names
/// the vanished children with one bounded read of the materialized table under the parent's old key
/// (`cascade_children_named >= 1`, `cascade_gap_mark_all == 0`) instead of falling back.
/// `whole_view_refreshes == 0` (that counter counts only the streamed `built(whole = true)` rebuild)
/// is a guard against a streamed rebuild, on every leg. The per-branch gate decision (`name_cols`
/// Some/None) is pinned deterministically by the `gap_window_*` and `*_nameable` lib tests in
/// `accumulate`, which read the plan directly with no server.
///
/// Fail-before: each leg also asserts the routing counters accumulated since the resume. A nameable
/// leg requires `cascade_children_named >= 1` and `cascade_gap_mark_all == 0`; disabling the naming
/// gate (unfixed `main`) leaves the route unable to name, so the same leg sees `cascade_children_named
/// == 0` and fails — RED before the fix, GREEN after (verified on mariadb114: the three nameable legs
/// are red with the gate disabled, green with it on; CI runs the full flavor matrix). A non-nameable
/// leg asserts the invariant `cascade_children_named == 0` (the gate refused the route, so it is
/// never named) plus correctness — it stays green before and after. `whole_view_refreshes == 0` alone
/// does NOT distinguish the branches, so the counters carry the fail-before.
async fn gap_named_branch(
    ctx: &Ctx,
    id: &str,
    links_ddl: &str,
    view_sql: &str,
    want_whole: u64,
    nameable: bool,
) -> Result<()> {
    let mut ddl: Vec<String> = vec![
        "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
        "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
        links_ddl.into(),
    ];
    ddl.push("INSERT INTO items VALUES (1, 'i1'), (2, 'i2'), (3, 'i3')".into());
    ddl.push("INSERT INTO entities VALUES (5, 'e5'), (6, 'e6')".into());
    ddl.push("INSERT INTO links VALUES (1, 5, 10), (2, 5, 20), (3, 6, 30)".into());
    let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
    let specs = vec![ViewSpec::new(id, Kind::Incremental, view_sql)];
    let (db, mut eng) = setup(ctx, id, &ddl, &specs, &[]).await?;
    let mut sc = db.conn().await?;
    eng.wait_caught_up(&mut sc, t_catchup()).await?;
    // `links (3, 6)` is the only row under entity 6: the parent delete cascades it away.
    eng.stop().await?;
    exec_all(&mut sc, &["DELETE FROM entities WHERE eid = 6"]).await?;
    let mut eng = ctx.start_engine(&db, &[])?;
    wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
    // A new engine counts from zero, so its baseline is its start (#426): a read after
    // `wait_ready` may already hold the replay's counts, or a rebuild of this start.
    let f0 = lazyview::Snapshot::default();
    eng.wait_caught_up(&mut sc, t_catchup()).await?;
    // /stats is published at the end of a flush; nothing else writes after the resume, so wait
    // for the periodic flush (position save, 5 s) to publish the gap of the replay. Polls at the
    // shared 50 ms cadence (`common::wait_until`), not a hand-rolled 200 ms loop (owner rule).
    wait_until(
        "the replayed parent delete counted as a gap in /stats",
        std::time::Duration::from_secs(15),
        || {
            let s = eng.view_stats(&db, id);
            async move { Ok(s.is_some_and(|s| s.cascade_gaps >= 1)) }
        },
    )
    .await?;
    verify(
        ctx,
        &mut eng,
        &db,
        &specs,
        "the rows the replayed parent delete removed",
    )
    .await?;
    let s = eng.stats_of(&db, id)?;
    let d = eng.snapshot().since(&f0);
    ctx.log(format!(
        "[{id}] counters: nameable={nameable} cascade_children_named={} cascade_gap_mark_all={}",
        d.cascade_children_named, d.cascade_gap_mark_all
    ));
    // The fail-before signal rides on the NAMEABLE legs. A nameable route must NAME the vanished
    // children from the materialized table (`cascade_children_named >= 1`) and not fall back
    // (`cascade_gap_mark_all == 0`); with the naming feature off (unfixed `main`) the route cannot
    // name, so the same leg sees `cascade_children_named == 0` and fails — RED before the fix,
    // GREEN after. A non-nameable route must never name (the gate refused it): `cascade_children_named
    // == 0` is an invariant, and these fixtures take a targeted unit refresh (the cascade cache pins
    // the vanished child's old key), so `cascade_gap_mark_all` is 0 here too — they are acceptance
    // legs (exact view, no streamed rebuild), not fail-before witnesses. `whole_view_refreshes == 0`
    // alone does NOT distinguish the branches (see the helper doc).
    let (expect, ok) = if nameable {
        (
            "name the vanished children from the materialized table \
             (cascade_children_named >= 1, cascade_gap_mark_all == 0)",
            d.cascade_children_named >= 1 && d.cascade_gap_mark_all == 0,
        )
    } else {
        (
            "never name the vanished children \
             (the gate refused the route: cascade_children_named == 0)",
            d.cascade_children_named == 0,
        )
    };
    ensure!(
        s.cascade_gaps == 1
            && s.whole_view_refreshes == want_whole
            && d.full_rebuilds == 0
            && ok,
        "expected the {id} gap-window parent-delete to record exactly one cascade gap, take no \
         streamed whole-view rebuild (whole_view_refreshes == {want_whole}), and {expect}; the \
         non-nameable legs resolve the vanished child by a targeted unit refresh (the cascade cache \
         pins its old key), so no whole-view refresh happens (see the helper doc), got {s:?} {}",
        fmt_snapshot(&d)
    );
    ctx.log(format!("{id}: {s:?} {}", fmt_snapshot(&d)));
    eng.stop().await
}

/// #408 R4, nameable: the FK `eid` is projected and the leading primary-key column, so the read is
/// a row-key range and the vanished children are named — `whole_view_refreshes == 0`.
#[test]
fn reg_cascade_window_named_branch_nameable() {
    scenario("reg_casc_named_nameable", |ctx| async move {
        gap_named_branch(
            &ctx,
            "reg_casc_named_nameable",
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (eid, gid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))",
            "SELECT l.gid, l.eid, l.pos FROM links l",
            0u64,
            true,
        )
        .await
    });
}

/// #408 R4, non-nameable (gate branch `name_cols == None` in `build.rs` `name_mapped_cascades`): the
/// view projects neither FK column, so no FK column reaches the projection as a bare column and the
/// route cannot be named. The parent's DELETE, replayed from the cascade cache, then resolves the
/// vanished child by a TARGETED unit refresh — the cache pins the child's old unit key, so the engine
/// refreshes exactly that unit and never reads the whole view (measured `cascade_gap_mark_all == 0`).
/// The leg asserts the route is never named (`cascade_children_named == 0`), `whole_view_refreshes
/// == 0` (the streamed-rebuild guard), `cascade_gaps == 1`, and exact convergence. The gate decision
/// is locked by the lib test `single_alias_view_omitting_the_fk_is_not_nameable`.
#[test]
fn reg_cascade_window_named_branch_omits_fk() {
    scenario("reg_casc_named_omits", |ctx| async move {
        gap_named_branch(
            &ctx,
            "reg_casc_named_omits",
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (eid, gid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))",
            "SELECT l.gid, l.pos FROM links l",
            0u64,
            false,
        )
        .await
    });
}

/// #408 R4, non-nameable (gate branch `name_cols == None` in `build.rs` `name_mapped_cascades`): the
/// FK `eid` is carried as a bare column but the primary key is `(gid, eid)`, so `eid` is not the
/// leading row-key prefix — the bounded `WHERE eid = <old>` read would scan the target unindexed, so
/// the route keeps `name_cols == None`. As in [`reg_cascade_window_named_branch_omits_fk`] the cache
/// pins the vanished child's old unit key and the engine resolves it by a TARGETED unit refresh (no
/// whole-view read, `cascade_gap_mark_all == 0`), so `whole_view_refreshes == 0` is the streamed-rebuild
/// guard; the leg asserts the route is never named (`cascade_children_named == 0`), `cascade_gaps == 1`,
/// and exact convergence. The gate decision is locked by the lib test `non_indexed_fk_column_is_not_nameable`.
#[test]
fn reg_cascade_window_named_branch_fk_not_leading() {
    scenario("reg_casc_named_notlead", |ctx| async move {
        gap_named_branch(
            &ctx,
            "reg_casc_named_notlead",
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))",
            "SELECT l.gid, l.eid, l.pos FROM links l",
            0u64,
            false,
        )
        .await
    });
}

/// #408 R4, nameable through an alias: the FK is projected as `l.eid AS fk`. It is still one bare
/// column of the single alias and a leading row-key prefix, so the route is nameable and `name_cols`
/// carries the materialized name `fk` — the read filters the column the target actually has, so the
/// children are still named: `whole_view_refreshes == 0`.
#[test]
fn reg_cascade_window_named_branch_aliased_fk() {
    scenario("reg_casc_named_aliased", |ctx| async move {
        gap_named_branch(
            &ctx,
            "reg_casc_named_aliased",
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (eid, gid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))",
            "SELECT l.gid, l.eid AS fk, l.pos FROM links l",
            0u64,
            true,
        )
        .await
    });
}

/// One base-table read as the classic `EXPLAIN` plan table describes it, kept as the plain strings
/// the acceptance of [`reg_cascade_window_named_branch_two_col`] needs. A data type on purpose: the
/// acceptance becomes a function, and the unit tests under that pin hold it without a server. Every
/// plan row those tests name was measured on the CI-pinned images with `EXPLAIN FORMAT=TRADITIONAL`
/// — whose answers are byte-identical to the plain `EXPLAIN` on 8.4.13 (`plans-plain-84.txt` /
/// `plans-traditional-84.txt`, beside explain-crossover.out and explain-97-traditional.out in
/// tmp/out/lv-worker-fix-417/).
#[derive(Debug, Clone, PartialEq, Eq)]
struct PlanRead {
    /// The answer really is the plan table: a column named `type` exists. MySQL 9.7's DEFAULT
    /// `EXPLAIN` answers with one tree column and none of these names, and a plan the test cannot
    /// read is never a pass (that is what let #410's pin pass on 9.7 for the wrong reason).
    columns: bool,
    /// `type`: the access method (`range` / `ref` / `index` / `ALL`…), NULL where the optimizer
    /// proved no base-table row is needed at all.
    access: Option<String>,
    /// `key`: the index it chose, by name.
    key: Option<String>,
    /// `key_len`: how much of that index it uses (`8` = the two key columns, `12` = all three).
    key_len: Option<String>,
}

impl PlanRead {
    /// The row-key index of a materialized table, under either name the engine may have given it.
    const ROW_KEYS: &'static [&'static str] = &["PRIMARY", "_lv_row"];

    /// Reads one row of the plan table. `Row::get::<String>` PANICS on a NULL column (the `Option`
    /// is `get`'s own return, the type parameter stays `String`) and the plan table answers `key` /
    /// `key_len` as NULL for an unkeyed read — measured: reading `key` of the control row aborted
    /// the scenario with "Couldn't convert the value `Null`". So `Value`s, mapped by `value_text`.
    fn of(row: &mysql_async::Row) -> Self {
        Self {
            columns: row.columns_ref().iter().any(|c| c.name_str() == "type"),
            access: plan_col(row, "type"),
            key: plan_col(row, "key"),
            key_len: plan_col(row, "key_len"),
        }
    }

    /// The answer carries the plan columns, so whatever the other methods say is about a plan.
    fn readable(&self) -> bool {
        self.columns
    }

    /// The optimizer proved the read needs no base table: the strongest no-scan outcome. Needs the
    /// `type` column to exist and be NULL, and no index claimed either — a MISSING column is an
    /// unreadable answer, not a proof, and a plan with no access method but a key is a shape this
    /// pin does not recognize, so it is refused rather than called eliminated.
    fn eliminated(&self) -> bool {
        self.columns && self.access.is_none() && self.key.is_none()
    }

    /// An index access on the row key. `key_len` is not part of it on purpose (it is logged, and a
    /// range over two of the three key columns is still a row-key lookup, not a scan).
    fn row_key_read(&self) -> bool {
        matches!(
            self.access.as_deref(),
            Some("range") | Some("ref") | Some("eq_ref") | Some("const") | Some("system")
        ) && self
            .key
            .as_deref()
            .is_some_and(|k| Self::ROW_KEYS.contains(&k))
    }

    /// A full table scan: the plan this pin exists to reject.
    fn full_scan(&self) -> bool {
        self.access.as_deref() == Some("ALL") && self.key.is_none()
    }

    /// What the two name-read probes accept.
    fn accepted_name_read(&self) -> bool {
        self.readable() && (self.eliminated() || self.row_key_read())
    }
}

impl std::fmt::Display for PlanRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if !self.columns {
            return write!(
                f,
                "no plan columns in the EXPLAIN answer (not the classic plan table)"
            );
        }
        write!(
            f,
            "type={:?} key={:?} key_len={:?}",
            self.access, self.key, self.key_len
        )
    }
}

/// One `EXPLAIN` column as text, NULL mapped to `None` (see [`PlanRead::of`]).
fn plan_col(row: &mysql_async::Row, name: &str) -> Option<String> {
    row.get::<Option<mysql_async::Value>, _>(name)
        .flatten()
        .and_then(|v| value_text(&v))
}

/// #408 guard item (1) — the READ side of a TWO-column nameable route, against a real server.
///
/// `ch(a, b, seq, val)` has `PRIMARY KEY (a, b, seq)` and a cascade FK `FK (a, b) -> p2 (a, b)`;
/// the child-only view `SELECT a, b, seq, val FROM ch` is therefore nameable with
/// `name_cols == [a, b]` (the FK is the leading row-key SET). This is the shape lv-super asked to
/// exercise end to end: the bounded read of the materialized table `SELECT DISTINCT <units> WHERE
/// (a, b) IN (…)` that `read_materialized` sends (src/target/mysql.rs; the same `MvFilter::Keys`
/// read `lineage_lookup` uses), its 2-position key, and — the point — proof that the read
/// is served by the row-key index on EVERY family, never a full scan. Two probes `EXPLAIN` the read
/// in the FK's declared (forward) order and in the reverse order the SET-equality gate also admits,
/// read out of the CLASSIC plan table (`FORMAT=TRADITIONAL` on the MySQL family, plain on MariaDB:
/// 9.7 made the tree format the default and a tree answer has no `type` column to read), accepting
/// an index access on `PRIMARY` / `_lv_row` (range/ref/eq_ref) or an optimizer-eliminated plan
/// (`type` NULL with the column present) and rejecting any scan (`ALL` / full-index `index`). That
/// acceptance is a pure function, [`PlanRead`], pinned without a server by the unit tests under this
/// pin. A `STATISTICS` read shows the row-key index really leads with `(a, b)`. The materialized
/// table is filled to 306 rows and `ANALYZE`d before the probes — at the six seed rows a full-index
/// scan of the row key beats a range lookup whatever the statement says (#421), so a probe taken
/// there tests nothing — and the plan of a control read that filters `val` instead of the row key
/// has to be readable AND refused, which is what keeps the acceptance from passing vacuously. Then
/// the gap-window parent delete names the vanished
/// children across two parent keys (two 2-position `name_pending` entries), so
/// `cascade_children_named >= 1` and the view is exact.
///
/// The chunk split at `query_chunk.min(MAX_FILTER_PARAMS / cols)` for `cols == 2` is locked by the
/// lib unit test `name_lookups_chunks_by_params_over_columns`; here two parent keys exercise the
/// multi-tuple IN rendering (two tuples, not one).
#[test]
fn reg_cascade_window_named_branch_two_col() {
    scenario("reg_casc_named_2col", |ctx| async move {
        let id = "reg_casc_named_2col";
        let ddl: Vec<&str> = vec![
            "CREATE TABLE p2 (a INT NOT NULL, b INT NOT NULL, label VARCHAR(20) NOT NULL, \
             PRIMARY KEY (a, b))",
            "CREATE TABLE ch (a INT NOT NULL, b INT NOT NULL, seq INT NOT NULL, val INT NOT NULL, \
             PRIMARY KEY (a, b, seq), \
             FOREIGN KEY (a, b) REFERENCES p2 (a, b) ON DELETE CASCADE ON UPDATE CASCADE)",
            "INSERT INTO p2 VALUES (1, 1, 'p11'), (1, 2, 'p12'), (2, 1, 'p21'), (2, 2, 'p22'), \
             (3, 1, 'p31')",
            "INSERT INTO ch VALUES (1, 1, 1, 10), (1, 1, 2, 11), (1, 2, 1, 12), (2, 1, 1, 13), \
             (2, 2, 1, 14), (3, 1, 1, 15)",
            // Fill the child (and with it the materialized table) to 306 rows: the six rows above
            // plus 60 children (`seq` 101..=160) under each of the five parents — fixed, never
            // seed-driven. The EXPLAIN below only tests anything on a table big enough that a full
            // scan is the expensive choice: at six rows MySQL reads the whole row key
            // (`type=index key=PRIMARY key_len=12`) for this covering read whatever the statement
            // says — with or without `DISTINCT`, in either order, as an `IN` tuple or as the OR-form
            // (these five forms of the covering read, measured at 6/16/60/306 rows: the plans are in
            // tmp/out/lv-worker-fix-417/explain-crossover.out; the same read also taking `val` plans
            // `range` at every size, which is what shows the covering scan's cost and not the
            // wording is the lever). From 16 rows it plans `range key_len=8`, firm at 306, where the
            // non-indexed control below still plans `ALL`.
            "INSERT INTO ch (a, b, seq, val) SELECT p.a, p.b, 100 + x.k, x.k FROM p2 p CROSS JOIN \
             (SELECT d1.d + d2.d * 10 + 1 AS k FROM \
             (SELECT 0 AS d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL \
              SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL \
              SELECT 8 UNION ALL SELECT 9) d1, \
             (SELECT 0 AS d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL \
              SELECT 4 UNION ALL SELECT 5) d2 WHERE d1.d + d2.d * 10 + 1 <= 60) x",
        ];
        let specs = vec![ViewSpec::new(
            id,
            Kind::Incremental,
            "SELECT a, b, seq, val FROM ch",
        )];
        let (db, mut eng) = setup(&ctx, id, &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;

        // Show (do not hard-assert) the row-key index columns: the EXPLAIN below is the real proof,
        // but this confirms the row key really leads with the FK (a, b) rather than some other set,
        // so the read filters indexed columns. (A hard `ensure!` here risks brittleness if a family
        // names the index PRIMARY vs _lv_row differently; EXPLAIN settles the index-usage question.)
        let rk = scalar(
            &mut sc,
            &format!(
                "SELECT GROUP_CONCAT(CONCAT(INDEX_NAME,':',SEQ_IN_INDEX,'=',COLUMN_NAME) \
                 ORDER BY INDEX_NAME, SEQ_IN_INDEX) FROM information_schema.STATISTICS \
                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = {} \
                 AND INDEX_NAME IN ('PRIMARY', '_lv_row')",
                q(id)
            ),
        )
        .await?;
        ctx.log(format!("[{id}] two-col row-key index columns: {rk:?}"));

        // A plan is only readable on current optimizer statistics: the fill above lands through the
        // apply path moments before these probes, and InnoDB's persistent statistics can still be
        // the pre-fill ones. Measured on mysql84 against the kept schema of a red leg: the SAME
        // statement planned `type=index key=PRIMARY` (the table estimated tiny) at probe time and
        // `type=range key=PRIMARY key_len=8` after `ANALYZE TABLE`. So refresh the statistics, then
        // log the size the plans were taken at — a plan line without its row count proves nothing.
        exec_all(&mut sc, &[&format!("ANALYZE TABLE `{id}`")]).await?;
        let mv_rows = scalar_i64(&mut sc, &format!("SELECT COUNT(*) FROM `{id}`")).await?;
        ctx.log(format!(
            "[{id}] two-col materialized rows: {mv_rows} (optimizer statistics refreshed)"
        ));
        ensure!(
            mv_rows == 306,
            "the two-column fill must stay deterministic — 6 rows + 5 parents x 60 children = 306, \
             the size every plan measurement of this pin was taken at, got {mv_rows}"
        );

        // EXPLAIN the read the engine issues, in both orders the SET gate admits (forward = the FK's
        // declared order, reverse = the order the SET-equality gate also admits). Each must be served
        // by the row-key index, never a full scan of the materialized table.
        //
        // It probes the READ THE ENGINE ISSUES, verbatim: `read_materialized` (src/target/mysql.rs)
        // sends `SELECT DISTINCT {unit cols} FROM {schema}.{table} WHERE {keys}` for `MvFilter::Keys`
        // (the same read `lineage_lookup` uses), so the probed statement carries that `DISTINCT`: the
        // plan under test is the plan of the statement the engine runs, not of a similar one. It is
        // fidelity, not a plan lever — measured on mysql84, this read plans alike with and without
        // `DISTINCT` at a given size; what decides `range` vs a full-index `index` scan is the size
        // of the materialized table and how fresh its optimizer statistics are, which is why the
        // fixture fills it and the probes analyze first (both above).
        //
        // The plan is read out of the CLASSIC plan table on every flavor: `FORMAT=TRADITIONAL` on the
        // MySQL family, plain `EXPLAIN` on MariaDB. That keyword is not decoration — MySQL 9.7 made
        // the tree format the DEFAULT of `EXPLAIN`, so a plain `EXPLAIN` there answers with ONE
        // column called `EXPLAIN` (`-> Filter: … -> Covering index range scan on mx using PRIMARY …`,
        // measured on the CI pin mysql:9.7.4) and no `type` / `key` column at all. Asking for
        // TRADITIONAL gets the 8.0-era columns back on 9.7 (its plans then match 8.4's exactly:
        // `range PRIMARY 8` for both probe orders, `ALL` for the control below), and MariaDB's plain
        // EXPLAIN has been that same table on every version of the matrix. `PlanRead` rejects an
        // answer without the columns instead of reading its missing values as NULL: that is exactly
        // how this pin passed on 9.7 for the wrong reason before (#410 accepted `type` NULL as
        // "optimizer-eliminated" — on 9.7 it had meant "the test could not see the plan").
        let format = if ctx.server().is_mariadb() {
            ""
        } else {
            "FORMAT=TRADITIONAL "
        };
        for (order, where_) in [
            ("forward", "(a, b) IN ((1, 1), (2, 1), (3, 1))"),
            ("reverse", "(b, a) IN ((1, 1), (1, 2), (1, 3))"),
        ] {
            let sql =
                format!("EXPLAIN {format}SELECT DISTINCT a, b, seq FROM `{id}` WHERE {where_}");
            let plan: Vec<mysql_async::Row> = sc.query(sql.as_str()).await?;
            let row = plan
                .first()
                .with_context(|| format!("no EXPLAIN row for the {order} two-column read"))?;
            let read = PlanRead::of(row);
            ctx.log(format!(
                "[{id}] two-col EXPLAIN {order}: {read} at {mv_rows} rows"
            ));
            ensure!(
                read.accepted_name_read(),
                "the {order} two-column name read must use the row-key index (PRIMARY / _lv_row) \
                 or be optimizer-eliminated (no base-table read), never a scan: {read} at \
                 {mv_rows} rows"
            );
        }

        // Negative control, the teeth of the two probes above: the same classifier must still REJECT
        // a read of this table that does not filter the row key, and it must be able to READ that
        // plan at all. `val` is no part of the row key, so the read plans a full table scan (`ALL`,
        // no key) on every flavor it was measured on (mysql:8.4.13, mysql:9.7.4 with TRADITIONAL,
        // mariadb:12.3.3 — tmp/out/lv-worker-fix-417/explain-crossover.out). What is asserted is
        // that the plan is readable and refused, not the literal word: an optimizer free to answer
        // `type` NULL here would be an answer the probes could not see, and that is the failure this
        // pin has already once been fooled by.
        let ctrl_sql =
            format!("EXPLAIN {format}SELECT DISTINCT a, b, seq FROM `{id}` WHERE val IN (10, 13)");
        let ctrl: Vec<mysql_async::Row> = sc.query(ctrl_sql.as_str()).await?;
        let ctrl_row = ctrl
            .first()
            .context("no EXPLAIN row for the non-indexed control read")?;
        let ctrl = PlanRead::of(ctrl_row);
        ctx.log(format!(
            "[{id}] two-col EXPLAIN control (filters `val`, not the row key): {ctrl} at \
             {mv_rows} rows"
        ));
        ensure!(
            ctrl.readable() && !ctrl.accepted_name_read(),
            "the non-indexed control read must be a plan this pin can read AND refuse (measured: \
             type=ALL, no key) — that is what makes the two probes above a real test and not a \
             tautology: {ctrl} at {mv_rows} rows"
        );

        // Now the gap-window parent delete: two parent keys vanish, so two 2-position name_pending
        // entries; the flush names their children with one bounded read per route.
        eng.stop().await?;
        exec_all(
            &mut sc,
            &["DELETE FROM p2 WHERE (a, b) IN ((1, 1), (1, 2))"],
        )
        .await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        // A new engine counts from zero, so its baseline is its start (#426): a read after
        // `wait_ready` may already hold the replay's counts, or a rebuild of this start.
        let f0 = lazyview::Snapshot::default();
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        wait_until(
            "the replayed two-column parent delete counted as a gap in /stats",
            std::time::Duration::from_secs(15),
            || {
                let s = eng.view_stats(&db, id);
                async move { Ok(s.is_some_and(|s| s.cascade_gaps >= 1)) }
            },
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the rows the replayed two-column parent delete removed",
        )
        .await?;
        let s = eng.stats_of(&db, id)?;
        let d = eng.snapshot().since(&f0);
        ctx.log(format!(
            "[{id}] two-col counters: cascade_children_named={} cascade_gap_mark_all={} \
             whole_view_refreshes={}",
            d.cascade_children_named, d.cascade_gap_mark_all, s.whole_view_refreshes
        ));
        ensure!(
            s.cascade_gaps >= 1
                && s.whole_view_refreshes == 0
                && d.full_rebuilds == 0
                && d.cascade_children_named >= 1
                && d.cascade_gap_mark_all == 0,
            "the two-column nameable route must NAME the vanished children from the materialized \
             table (cascade_children_named >= 1, cascade_gap_mark_all == 0), not fall back and not \
             rebuild: {s:?} {}",
            fmt_snapshot(&d)
        );
        eng.stop().await
    });
}

/// The acceptance of [`reg_cascade_window_named_branch_two_col`] as a table, with no server to ask:
/// which plan of the materialized table the pin lets through and which it refuses. Every row is a
/// plan a CI-pinned server really answered for this fixture (`EXPLAIN FORMAT=TRADITIONAL`, whose
/// answers are the plain `EXPLAIN`'s on 8.4.13 — see tmp/out/lv-worker-fix-417/explain-crossover.out,
/// plans-plain-84.txt / plans-traditional-84.txt and explain-97-traditional.out), so a change to
/// `PlanRead` that quietly widens the accept-list fails here first, on `cargo test --test
/// regressions` alone and on every flavor at once.
#[test]
fn plan_read_accepts_row_key_reads_and_refuses_scans() {
    let p =
        |columns: bool, access: Option<&str>, key: Option<&str>, key_len: Option<&str>| PlanRead {
            columns,
            access: access.map(str::to_string),
            key: key.map(str::to_string),
            key_len: key_len.map(str::to_string),
        };
    for (what, read, want) in [
        (
            "the read at 306 rows on every flavor tested: a range over (a, b) of the row key",
            p(true, Some("range"), Some("PRIMARY"), Some("8")),
            true,
        ),
        (
            "the same read where the row key is the named index",
            p(true, Some("range"), Some("_lv_row"), Some("8")),
            true,
        ),
        (
            "a point lookup on the full row key",
            p(true, Some("const"), Some("PRIMARY"), Some("12")),
            true,
        ),
        (
            "ref / eq_ref on the row key",
            p(true, Some("ref"), Some("PRIMARY"), Some("8")),
            true,
        ),
        (
            "the optimizer reads no base table at all: `type` present and NULL",
            p(true, None, None, None),
            true,
        ),
        (
            // #421: the plan of the SAME statement at six rows, where scanning the whole row key is
            // cheaper than a lookup. Rejecting it is the whole point of the #408 guard, which is why
            // the pin's fixture fills the table instead of admitting this shape.
            "full-index scan of the row key (the plan on the unfilled, 6-row table)",
            p(true, Some("index"), Some("PRIMARY"), Some("12")),
            false,
        ),
        (
            "full table scan — the plan of the control read, and of a real regression",
            p(true, Some("ALL"), None, None),
            false,
        ),
        (
            "an index access on some OTHER index: an index, but not the row key",
            p(true, Some("range"), Some("val_ix"), Some("4")),
            false,
        ),
        (
            "`ALL` that still names the row key (a plan this pin does not accept)",
            p(true, Some("ALL"), Some("PRIMARY"), None),
            false,
        ),
        (
            "no access method but a key: not eliminated, not a lookup",
            p(true, None, Some("PRIMARY"), None),
            false,
        ),
        (
            // What MySQL 9.7's DEFAULT `EXPLAIN` looks like to this code: one `EXPLAIN` tree column,
            // none of the plan columns. It must never read as "eliminated" and pass.
            "a tree-format answer: the plan columns are missing entirely",
            p(false, None, None, None),
            false,
        ),
    ] {
        assert_eq!(read.accepted_name_read(), want, "{what}: {read}");
    }

    // The control's teeth, spelled out: the witness read must be a plan the code can READ and
    // REFUSE. `readable` is what a missing plan column fails on, so a server that changed its
    // default EXPLAIN format cannot make the probes vacuous by saying nothing.
    let scan = p(true, Some("ALL"), None, None);
    assert!(scan.readable() && scan.full_scan(), "measured control plan");
    assert!(
        !scan.accepted_name_read(),
        "the accept-list must refuse the control: {scan}"
    );
    let tree = p(false, None, None, None);
    assert!(!tree.readable(), "a plan without its columns is not a plan");
    assert!(
        !tree.eliminated(),
        "a missing `type` column is not the same answer as a NULL one: {tree}"
    );
    // Display is what the leg log shows next to the flavor and the row count.
    assert_eq!(
        p(true, Some("range"), Some("PRIMARY"), Some("8")).to_string(),
        "type=Some(\"range\") key=Some(\"PRIMARY\") key_len=Some(\"8\")"
    );
}

/// The sessions of `db` whose running statement is the startup seed read of the cascade cache:
/// one SELECT of every kept child row of a cascade (`cascade::seed_sql`), schema-qualified and
/// filtered on the child's own FK columns.
async fn seed_reads(conn: &mut mysql_async::Conn, db: &Db) -> Result<usize> {
    // The engine's own session: a prepared statement, so the list reports it as `Execute`.
    let filter = format!(
        "DB = '{}' AND INFO LIKE 'SELECT%FROM `{}`.`links`%WHERE%IS NOT NULL%'",
        db.name, db.name
    );
    Ok(session_ids(conn, &filter).await?.len())
}

/// The cascade pot [`reg_cascade_window_ends_at_seed`] claims for its engines. The cache's byte
/// budget is ONE pot per process (review R-8), and a CI group runs every flavor of a test in one
/// process at once (up to 7), each seeding the test's whole bulk: ~66 MiB of kept rows (262144 rows
/// of ~264 B; `cascade_cached_bytes` 69206454 on mysql80). Under the default pot (128 MiB on the
/// 1152 MiB fallback total) the first flavor to seed takes the room, and the others are refused and
/// run gap-repaired, a correct arm (the whole-view refresh) but not the one this test is about:
/// CI run 47889134930 kept 0 rows on mysql84 and percona84 and 262147 on mysql80. 1 GiB holds 15
/// flavors' caches, and it is a ceiling, not an allocation. `CASCADE_POT` is the default for every
/// engine in this binary (`tests/regressions.rs`); this explicit override is the same value, so a
/// restart cannot change the process-wide budget.
const SEED_POS_POT: &[(&str, &str)] = CASCADE_POT;

/// Restart gap, where the window ENDS (issue #167; owner 2026-11-26: no source transaction for
/// the seed): the startup seed of the cascade cache is plain reads and the position that closes
/// the gap window is read right after it, so the window is the wide shape: a parent key update
/// that commits while the seed is reading may have been seen by the seed (the children already
/// under the new key), so it counts as a gap and the window's remedy reaches them. The view is
/// exact at convergence either way. A parent key update from BEFORE the seed read is a gap too.
///
/// A MAP route as in [`reg_cascade_window_parent_update`]: `entities` is the cascade's parent, is
/// not an alias of the view, and its key gives no unit. The bulk of `links` under one group is what
/// makes the seed's read long enough to commit a change inside it; the test waits for that read in
/// the process list and requires it to still be running when the change committed, so the timing is
/// observed rather than hoped for. What proves the replay reached the cache is the shape of the
/// source's own log: either the parent's event expands the kept rows (`cascade_rows`) or, on a
/// source that logs the rows its FK cascade moves, the child rows do; `ids_marked` covers both.
#[test]
fn reg_cascade_window_ends_at_seed() {
    scenario("reg_casc_seed_pos", |ctx| async move {
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)"
                .into(),
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, tag VARCHAR(120) NOT NULL DEFAULT '', PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))"
                .into(),
        ];
        ddl.push("INSERT INTO items VALUES (1, 'i1'), (2, 'i2'), (3, 'i3'), (100, 'i100')".into());
        ddl.push("INSERT INTO entities VALUES (5, 'e5'), (6, 'e6'), (1001, 'ebulk')".into());
        ddl.push(
            "INSERT INTO links VALUES (1, 5, 10, 'ta'), (2, 5, 20, 'tb'), (3, 6, 30, 'tc')".into(),
        );
        // 262144 kept child rows of one unit: the seed reads every one of them, and its projection
        // is the map's key and FK columns (the unit column `tag` is one of them), which is what
        // makes the seed's consistent read long enough to commit a change inside it.
        let mut off = 1u32;
        for _ in 0..18 {
            ddl.push(format!(
                "INSERT INTO entities (eid, label) SELECT eid + {off}, 'ebulk' FROM entities \
                 WHERE eid >= 1001"
            ));
            off *= 2;
        }
        ddl.push(
            "INSERT INTO links (gid, eid, pos, tag) SELECT 100, eid, 1, REPEAT('t', 120) \
             FROM entities WHERE eid >= 1001"
                .into(),
        );
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![ViewSpec::new(
            "r_seed_pos",
            Kind::Incremental,
            "SELECT l.gid, l.tag, COUNT(*) AS n, SUM(l.pos) AS s, MAX(l.eid) AS k FROM links l \
             GROUP BY l.gid, l.tag",
        )];
        let (db, mut eng) = setup(&ctx, "reg_casc_seed_pos", &ddl, &specs, SEED_POS_POT).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        eng.stop().await?;

        // (1) The parent key update of the rows that will move (the units (1,'ta') and (2,'tb'))
        // commits WHILE the seed of this restart is reading.
        let mut eng = ctx.start_engine(&db, SEED_POS_POT)?;
        let began = std::time::Instant::now();
        let mut seen = false;
        while began.elapsed() < std::time::Duration::from_secs(30) {
            if seed_reads(&mut sc, &db).await? > 0 {
                seen = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        if !seen {
            let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
            for line in log
                .lines()
                .filter(|l| l.contains("resum") || l.contains("cascade"))
                .take(10)
            {
                ctx.log(format!("engine: {line}"));
            }
        }
        ensure!(
            seen,
            "the startup seed of the cascade cache was never seen in the process list"
        );
        ctx.log(format!(
            "seed read sighted {} ms after the restart",
            began.elapsed().as_millis()
        ));
        exec_all(&mut sc, &["UPDATE entities SET eid = 9 WHERE eid = 5"]).await?;
        let wrote = std::time::Instant::now();
        let mut open_after = false;
        while wrote.elapsed() < std::time::Duration::from_secs(10) {
            if seed_reads(&mut sc, &db).await? > 0 {
                open_after = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        ensure!(
            open_after,
            "the seed read had already ended when the parent change committed: the change missed \
             the window this test is about"
        );
        ctx.log(format!(
            "seed read open {} ms after the restart and still open after the write",
            began.elapsed().as_millis()
        ));
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        // A new engine counts from zero, so its baseline is its start (#426): a read after
        // `wait_ready` may already hold the replay's counts, or a rebuild of this start.
        let f0 = lazyview::Snapshot::default();
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let s = eng.stats_of(&db, "r_seed_pos")?;
        let d = eng.snapshot().since(&f0);
        // The premise first: the seed kept the whole bulk. A refused keep or install (the pot) would
        // run the change gap-repaired instead, which is correct but is another arm, and the shape
        // checks below would then fail as "replayed wrong" without saying why.
        ensure!(
            s.cascade_budget_decisions == 0,
            "the premise broke: the cascade budget refused this view's cache (the pot is shared by \
             every engine of the process; see SEED_POS_POT), so the change was gap-repaired: {s:?} {}",
            fmt_snapshot(&d)
        );
        // The replay reached the cache; the window is the wide shape (the position is read after
        // the seed), so the change counts as one gap. TWO shapes of source reach it, and the
        // `rows_seen` of this one transaction says which one this server is. A source that logs
        // only the parent's own row change (rows_seen 1) is expanded by the parent's event, so it
        // tallies the 2 kept rows. A source that also logs the rows its own FK cascade moved
        // (rows_seen 3: the parent's row and the two children's) feeds those child rows FIRST:
        // `feed_map_with_image` moves them out of the old-key bucket, so the parent's event finds it empty
        // (its remedy, `kept_under_new`, is a gap-window remedy only) and the child rows are what
        // named the units. Either way the view is exact (`verify` below) and `ids_marked` says the
        // units of BOTH moved groups were named, so neither shape passes by doing nothing.
        let want = 1;
        let source_logged_cascade_rows = d.rows_seen >= 3;
        ensure!(
            s.ids_marked >= 2
                && (s.cascade_rows >= 2 || source_logged_cascade_rows)
                && s.cascade_gaps == want
                && s.whole_view_refreshes == 0
                && d.full_rebuilds == 0,
            "the parent change the seed never saw was replayed wrong: counted as {} gap(s) (the \
             wide window counts one), or it named no unit of the moved key \
             and reached neither the parent's expansion nor the cascade's own rows, or it \
             refreshed the whole view or rebuilt: {s:?} {}",
            s.cascade_gaps,
            fmt_snapshot(&d)
        );
        // The two groups it moved are exact at once: the replay of a change the seed did not see
        // needs no window remedy.
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the groups the change made during the seed read moved",
        )
        .await?;
        ctx.log(format!("in-window key update: {s:?} {}", fmt_snapshot(&d)));
        eng.stop().await?;

        // (2) The lower bound: a parent key update from BEFORE the seed's read still opens a gap
        // (the filler keeps the log moving past it, so the window cannot end at the change itself).
        exec_all(
            &mut sc,
            &[
                "UPDATE entities SET eid = 8 WHERE eid = 6",
                "INSERT INTO items VALUES (200, 'i200')",
            ],
        )
        .await?;
        let mut eng = ctx.start_engine(&db, SEED_POS_POT)?;
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        // A new engine counts from zero, so its baseline is its start (#426): a read after
        // `wait_ready` may already hold the replay's counts, or a rebuild of this start.
        let f0 = lazyview::Snapshot::default();
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        // /stats is published at the end of a flush and nothing else writes after the replay, so
        // wait for the periodic flush (position save, 5 s) to publish the gap of the replay.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        let _s = loop {
            if let Some(s) = eng.view_stats(&db, "r_seed_pos") {
                if s.cascade_gaps >= 1 {
                    break s;
                }
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "the parent change from before the seed read was never counted as a gap in /stats"
            );
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        };
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the group the pre-seed key update moved",
        )
        .await?;
        let s = eng.stats_of(&db, "r_seed_pos")?;
        let d = eng.snapshot().since(&f0);
        ensure!(
            s.cascade_budget_decisions == 0,
            "the premise broke: the cascade budget refused this view's cache (see SEED_POS_POT), \
             so the pre-seed change was gap-repaired: {s:?} {}",
            fmt_snapshot(&d)
        );
        ensure!(
            s.cascade_rows >= 1
                && s.cascade_gaps == 1
                && s.whole_view_refreshes == 0
                && d.full_rebuilds == 0,
            "the parent change from before the seed read did not open exactly one gap, or the \
             view was refreshed as a whole / rebuilt: {s:?} {}",
            fmt_snapshot(&d)
        );
        ctx.log(format!(
            "pre-seed key update still a gap: {s:?} {}",
            fmt_snapshot(&d)
        ));
        eng.stop().await
    });
}

/// Per-key delete cases (lazywf §12 / §9.4): a delete through 1 / 2 / 3 hops, an item and
/// its links in one transaction, an explicit ON DELETE CASCADE, a SET NULL, a key move, and
/// a delete + re-insert in one window. Each case is oracle-exact, refreshes no whole view,
/// and the per-view `entities_updated` delta equals the case's known affected keys.
#[test]
fn reg_cascade_deletes_per_key() {
    scenario("reg_casc_del_key", |ctx| async move {
        let ddl: Vec<&str> = vec![
            "CREATE TABLE item (iid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)",
            "CREATE TABLE item_link (child_id INT UNSIGNED NOT NULL, parent_id INT UNSIGNED NOT NULL, \
             PRIMARY KEY (parent_id, child_id), \
             FOREIGN KEY (parent_id) REFERENCES item (iid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (child_id) REFERENCES item (iid) ON DELETE CASCADE ON UPDATE CASCADE)",
            "CREATE TABLE item_value (vid BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
             item_id INT UNSIGNED NOT NULL, key_id SMALLINT UNSIGNED NOT NULL, scope_id TINYINT NOT NULL, \
             val INT NULL, UNIQUE KEY item_key_scope (item_id, key_id, scope_id), \
             FOREIGN KEY (item_id) REFERENCES item (iid) ON DELETE CASCADE ON UPDATE CASCADE)",
            "CREATE TABLE item_child (mid INT PRIMARY KEY, item_id INT UNSIGNED NOT NULL, \
             FOREIGN KEY (item_id) REFERENCES item (iid) ON DELETE CASCADE ON UPDATE CASCADE)",
            "CREATE TABLE child_item (cid INT PRIMARY KEY, mid INT NOT NULL, w INT NOT NULL, \
             FOREIGN KEY (mid) REFERENCES item_child (mid) ON DELETE CASCADE ON UPDATE CASCADE)",
            "CREATE TABLE item_soft (sid INT PRIMARY KEY, item_id INT UNSIGNED NULL, qty INT NOT NULL, \
             FOREIGN KEY (item_id) REFERENCES item (iid) ON DELETE SET NULL ON UPDATE CASCADE)",
            "INSERT INTO item VALUES (1,'g1'),(5,'g5'),(9,'g9'),(2,'a'),(3,'b'),(4,'c'),(6,'d'),\
             (7,'e'),(8,'f'),(10,'h'),(11,'i'),(12,'j')",
            "INSERT INTO item_link VALUES (2,1),(3,1),(4,1),(6,5),(7,5),(8,5),(10,9),(11,9),(12,9)",
            "INSERT INTO item_value (item_id, key_id, scope_id, val) VALUES \
             (2,99,3,20),(3,99,3,30),(4,99,3,40),(6,99,3,60),(7,99,3,70),(8,99,3,80),\
             (10,99,3,100),(11,99,3,110),(12,99,3,120),(2,50,3,2),(6,50,3,6)",
            "INSERT INTO item_child VALUES \
             (102,2),(103,3),(104,4),(106,6),(107,7),(108,8),(110,10),(111,11),(112,12)",
            "INSERT INTO child_item VALUES \
             (1002,102,2),(1003,103,3),(1004,104,4),(1006,106,6),(1007,107,7),\
             (1008,108,8),(1010,110,10),(1011,111,11),(1012,112,12)",
            "INSERT INTO item_soft VALUES \
             (202,2,21),(203,3,31),(204,4,41),(206,6,61),(207,7,71),(208,8,81),\
             (210,10,101),(211,11,111),(212,12,121)",
        ];
        let specs = vec![
            ViewSpec::new(
                "r_del_hop1",
                Kind::Incremental,
                "SELECT l.parent_id AS g, COUNT(*) AS n, \
             SUM(v.val) AS s FROM item_link l JOIN item_value v ON v.item_id = l.child_id \
             AND v.key_id = 99 AND v.scope_id = 3 GROUP BY l.parent_id",
            ),
            ViewSpec::new(
                "r_del_hop2",
                Kind::Incremental,
                "SELECT l.parent_id AS g, COUNT(*) AS n \
             FROM item_link l JOIN item_child c ON c.item_id = l.child_id GROUP BY l.parent_id",
            ),
            ViewSpec::new(
                "r_del_hop3",
                Kind::Incremental,
                "SELECT l.parent_id AS g, COUNT(*) AS n, \
             SUM(ci.w) AS sw FROM item_link l JOIN item_child c ON c.item_id = l.child_id \
             JOIN child_item ci ON ci.mid = c.mid GROUP BY l.parent_id",
            ),
            ViewSpec::new(
                "r_del_soft",
                Kind::Incremental,
                "SELECT l.parent_id AS g, COUNT(s.sid) AS ns, \
             SUM(s.qty) AS q FROM item_link l LEFT JOIN item_soft s ON s.item_id = l.child_id \
             GROUP BY l.parent_id",
            ),
        ];
        let (db, mut eng) = setup(&ctx, "reg_casc_del_key", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let start = eng.snapshot();
        let mut c = db.conn().await?;
        // A deleted item also marks its own id: `item_link.parent_id` cascades from `item` and is
        // the views' unit, so the parent's key is marked from its row (a unit route; no rows
        // under it). Each delete case gives 2: the group plus the deleted item.
        let steps: &[(&str, &[&str], u64)] = &[
            (
                "a delete through 1 / 2 / 3 hops (item 2 under g1)",
                &["DELETE FROM item WHERE iid = 2"],
                2,
            ),
            (
                "an item and its links in one transaction (item 3 under g1)",
                &[
                    "START TRANSACTION",
                    "DELETE FROM item_value WHERE item_id = 3",
                    "DELETE FROM item_child WHERE item_id = 3",
                    "DELETE FROM item WHERE iid = 3",
                    "COMMIT",
                ],
                2,
            ),
            (
                "ON DELETE CASCADE (item 6 under g5)",
                &["DELETE FROM item WHERE iid = 6"],
                2,
            ),
            (
                "SET NULL (item 10 under g9)",
                &["DELETE FROM item WHERE iid = 10"],
                2,
            ),
            (
                "a key move (item 7 from g5 to g9)",
                &["UPDATE item_link SET parent_id = 9 WHERE parent_id = 5 AND child_id = 7"],
                2,
            ),
            (
                "delete + re-insert in one window (item 8 under g5)",
                &[
                    "START TRANSACTION",
                    "DELETE FROM item WHERE iid = 8",
                    "INSERT INTO item VALUES (8, 'again')",
                    "INSERT INTO item_link VALUES (8, 5)",
                    "INSERT INTO item_value (item_id, key_id, scope_id, val) VALUES (8, 99, 3, 88)",
                    "INSERT INTO item_child VALUES (108, 8)",
                    "INSERT INTO child_item VALUES (1008, 108, 9)",
                    "INSERT INTO item_soft VALUES (2080, 8, 88)",
                    "COMMIT",
                ],
                2,
            ),
        ];
        for (what, stmts, want) in steps {
            let vbefore: Vec<ViewStats> = specs
                .iter()
                .map(|sp| eng.stats_of(&db, &sp.name))
                .collect::<Result<_>>()?;
            exec_all(&mut c, stmts).await?;
            verify(&ctx, &mut eng, &db, &specs, what).await?;
            for (sp, s0) in specs.iter().zip(&vbefore) {
                let s = eng.stats_of(&db, &sp.name)?;
                ensure!(
                    s.entities_updated - s0.entities_updated == *want,
                    "{what}: view {} entities_updated delta != {want}: {s:?}",
                    sp.name
                );
                ensure!(
                    s.whole_view_refreshes == 0,
                    "{what}: view {} refreshed whole: {s:?}",
                    sp.name
                );
            }
            let d = eng.snapshot().since(&start);
            ensure!(
                d.full_rebuilds == 0,
                "{what}: a full rebuild: {}",
                fmt_snapshot(&d)
            );
        }
        ctx.log(format!(
            "per-key deletes: {}",
            fmt_snapshot(&eng.snapshot().since(&start))
        ));
        eng.stop().await
    });
}

// ---------------------------------------------------------------------------------------------
// #167 — the replay window after a crash, on the map-cascade route (PR 7, 167-core-refusal-guard)
// ---------------------------------------------------------------------------------------------

/// One exactness check of the replay, the smoke's own pattern (`soak.rs::soak_run`):
/// `quiesce_and_check` pauses the writers (every one joined) and resumes them if they were
/// running; a row that did not pass names itself in `failed`.
#[allow(clippy::too_many_arguments)]
async fn replay_check(
    ctx: &Ctx,
    eng: &mut Engine,
    db: &Db,
    specs: &[ViewSpec],
    writers: &mut crate::common::soakwork::PacedWriters,
    approved: &mut crate::common::soakcheck::Ledger,
    attribution: &mut crate::common::soakcheck::Attribution,
    what: &str,
    failed: &mut Vec<String>,
) -> Result<()> {
    let targets: std::collections::HashMap<String, Db> = std::collections::HashMap::new();
    let row = crate::common::soakcheck::quiesce_and_check(
        ctx,
        eng,
        db,
        &targets,
        specs,
        writers,
        approved,
        attribution,
        crate::common::soakengine::FullViews::Wait,
        what,
    )
    .await?;
    if row.check.pass != Some(true) {
        failed.push(format!("{}: {:?}", row.check.name, row.check));
    }
    Ok(())
}

/// #167, the live finding (owner escalation 2026-11-18): the per-PR soak smoke run 44307858047
/// (mysql84, seed 0x37d9e7d0bd6339ee) left `wc_child_only` and `wc_parts_by_item` — cascade
/// children of `sets` on the map route — holding rows their parent's FK cascade had already
/// deleted server side, after `crash@+104s`. The seed read at resume had moved the window's
/// children out of the cache, and the cache under the parent's key still held the surviving
/// siblings: `feed_mapped_cascade` expanded those and named nothing for the vanished ones, so no
/// refresh ever healed them (the whole-view mark fired only when the cache named *no* child).
///
/// This is the smoke's own replay: the same seed, the same neutral workload, the same schedule
/// (`plan(SEED, 5, 10, false)` is exactly the one `crash` event at +104 s — the test trips if
/// that ever changes), the same checks. Fail-before/pass-after: red on origin/main at d885d74..
/// (the extra `sets_items` rows survive the checks), green with the partial-cache whole-view
/// mark in `feed_mapped_cascade` / `drain`.
///
/// Two things make the replay actually reproducible (#319), and both are load-bearing:
///
/// * **The workload seed is pinned, on purpose.** `SEED` is the shape the live finding left, so it
///   is a `const` and not the harness seed: `LAZYVIEW_TEST_SEED` reaches `Ctx.seed` and the panic
///   text only (`mod.rs::base_seed`), never this scenario, and the number the harness prints as
///   `base seed` for the `regressions` binary is a different one per process. A CI log's base seed
///   is not a key to reproduce this test with — say so in a report rather than chasing it.
/// * **The crash is anchored on the engine, and the window is a batch.** `run_event` quiesces the
///   paced writers, waits for the engine's own caught-up point before the kill, and runs
///   [`crate::common::soakwork::SoakWorkload::cascade_in_window`] while the engine is dead, so the
///   resume window holds a mapped-cascade parent change every run; the writers are turned back on once
///   the restarted engine has reported itself streaming, and before `wait_ready`, which needs them
///   producing. Killing at the wall-clock instant instead made the window a sample of the
///   writers' pace (`soakwork.rs::run_paced` paces against `Instant::now()`), so `cascade_gaps` was 0
///   on a loaded runner and the run was red on nothing but timing. Quiescing for the wait is not
///   optional: that same pacing means a loaded engine is never at the head long enough for the
///   caught-up test to pass, so an unquiesced anchor fails the run instead of anchoring it.
#[test]
fn reg_cascade_refusal_seed_replay() {
    scenario("reg_casc_seed167", |ctx| async move {
        const SEED: u64 = 0x37d9e7d0bd6339ee;
        let events = crate::common::soakchaos::plan(SEED, 5, 10, false);
        ensure!(
            events.len() == 1
                && events[0].0 == std::time::Duration::from_secs(104)
                && matches!(events[0].1, crate::common::soakchaos::Chaos::EngineCrash),
            "the pinned smoke schedule for seed {SEED:#x} changed: {events:?}"
        );
        // #319, said where a reader of a red run looks for a key to reproduce with: the `base seed`
        // this process prints is not one. The harness seed reaches the schema suffix and the panic
        // text only; everything that shapes this replay uses the pinned `SEED`.
        ctx.log(format!(
            "workload pinned to seed {SEED:#x} (harness base seed {:#x}, Ctx.seed {:#x}: neither \
             shapes the workload)",
            crate::common::base_seed(),
            ctx.seed
        ));
        let specs = crate::common::soakwork::soak_views();
        let targets = std::collections::HashMap::new();
        let db = ctx.new_db("reg_casc_seed167").await?;
        let ids =
            crate::common::soakwork::setup_soak(&db, SEED, crate::common::workload::Sizes::tiny())
                .await?;
        // Keep ChaosRun's service defaults; mixing them changes the instance id and causes a seed
        // read. Use the suite's short full-refresh cadence for full-mode waits, not ten minutes.
        let full_refresh_ms = crate::common::test_full_refresh_ms().to_string();
        let ov = [("LAZYVIEW_FULL_REFRESH_MS", full_refresh_ms.as_str())];
        let (mut eng, _) = start_engine_with_views::<Engine>(&ctx, &db, &specs, &ov).await?;
        let n_writers = crate::common::soakwork::soak_writers();
        let per_writer =
            ((crate::common::soakwork::soak_rate() as usize) / n_writers).max(1) as u32;
        let began = std::time::Instant::now();
        let deadline = began + std::time::Duration::from_secs(300);
        let mut approved = crate::common::soakcheck::Ledger::default();
        let mut attribution = crate::common::soakcheck::Attribution::default();
        let mut logs: Vec<std::path::PathBuf> = Vec::new();
        let mut failed: Vec<String> = Vec::new();
        let mut writers =
            crate::common::soakwork::PacedWriters::start(&db, &ids, SEED, n_writers, per_writer)
                .await?;
        let mut next_check = began + std::time::Duration::from_secs(60);
        let mut done = 0usize;
        // The window this replay asserts on (#319). `cascade_in_window` (PR 8) is the seeded #167
        // batch the `EngineStop` chaos event already runs while its engine is stopped: an
        // `ON UPDATE CASCADE` key move, a child delete and the `ON DELETE CASCADE` parent delete,
        // each its own transaction, on ids far above the writers' range. `run_event` runs it after
        // the kill and before the restart, where the dead engine cannot apply it, so the resume
        // replays a mapped-cascade parent change from inside the gap window by construction — which
        // is exactly what `cascade_gaps >= 1` below asserts. Before that, whether the second or so
        // between the kill and the restart held a parent change at all was a question about the
        // host's throughput, and the test was red when it did not.
        let window =
            crate::common::soakwork::SoakWorkload::cascade_in_window(SEED, events[0].0.as_secs());
        // One crash event, then checks every 60 s and a final one — the smoke's loop
        // (`soak.rs::soak_run`) narrowed to this schedule.
        loop {
            if std::time::Instant::now() >= deadline {
                break;
            }
            if let Some((at, kind)) = events
                .get(done)
                .copied()
                .filter(|(at, _)| began + *at <= std::time::Instant::now())
            {
                done += 1;
                let mut run = crate::common::soakchaos::ChaosRun {
                    ctx: &ctx,
                    src: &db,
                    targets: &targets,
                    specs: &specs,
                    writers: &mut writers,
                    ov: &ov,
                    logs: &mut logs,
                    lives: &mut Vec::new(),
                    approved: &mut approved,
                    attribution: &mut attribution,
                    seed: SEED,
                    toxi_i: done - 1,
                    // The #167 window batch, run while the engine is dead, and with it the engine's
                    // own caught-up point as the moment of the kill (#319): the window this test
                    // asserts on is the batch, not a sample of the writers' pace.
                    crash_window: &window,
                    // The kill's anchor and the checks as before: every view caught up and compared.
                    full: crate::common::soakengine::FullViews::Wait,
                };
                let (row, next) =
                    crate::common::soakchaos::run_event(&mut run, eng, kind, at).await?;
                eng = next;
                if row.check.pass != Some(true) {
                    failed.push(format!("{}: {:?}", row.check.name, row.check));
                }
                // The counters of the run that crashed are gone with it; the window's budget is
                // measured on the engine that resumed (`Snapshot::since` would underflow across
                // engines, `soak.rs:310`). The event hands the writers back running.
                continue;
            }
            let soon = events
                .get(done)
                .map_or(next_check, |(at, _)| began + *at)
                .min(next_check);
            if soon > std::time::Instant::now() {
                tokio::time::sleep(soon - std::time::Instant::now()).await;
            }
            if std::time::Instant::now() < next_check {
                continue; // an event became due while waiting
            }
            next_check = std::time::Instant::now() + std::time::Duration::from_secs(60);
            replay_check(
                &ctx,
                &mut eng,
                &db,
                &specs,
                &mut writers,
                &mut approved,
                &mut attribution,
                &format!("scheduled @+{}s", began.elapsed().as_secs()),
                &mut failed,
            )
            .await?;
        }
        // The load stops for good before the final check, which then leaves it stopped.
        writers.pause().await?;
        replay_check(
            &ctx,
            &mut eng,
            &db,
            &specs,
            &mut writers,
            &mut approved,
            &mut attribution,
            "final",
            &mut failed,
        )
        .await?;
        let d = eng.snapshot();
        ensure!(
            failed.is_empty(),
            "the seeded #167 replay (seed {SEED:#x}, crash@+104s) left views stale: {}",
            failed.join(" | ")
        );
        let s = eng.stats_of(&db, "wc_child_only")?;
        // The window is no longer a matter of luck (#319): the seeded batch runs while the engine is
        // dead, so its `sets` parent changes always sit between the saved position and the seed read.
        // A 0 here therefore means the map route replayed them without entering its gap window — an
        // engine finding, not a flavour on which "the reproduction did not fire".
        ensure!(
            s.cascade_gaps >= 1,
            "the seeded window's parent changes were replayed without a single cascade gap on \
             `wc_child_only` (the `cascade_in_window` batch never reached the map route): {s:?}"
        );
        // The remedy is the whole-view refresh of the window, never a rebuild of the view:
        // `wc_child_only` is incremental, so its heal shows up as a `whole` and no build.
        ensure!(
            s.builds == 0,
            "`wc_child_only` was not healed by the window's whole-view refresh (or was rebuilt): \
             {s:?} {}",
            fmt_snapshot(&d)
        );
        let p = eng.stats_of(&db, "wc_parts_by_item")?;
        ensure!(
            p.builds == 0,
            "`wc_parts_by_item` was rebuilt by the window: {p:?}"
        );
        ctx.log(format!(
            "seeded #167 replay exact after crash@+104s: {s:?} / {p:?} {}",
            fmt_snapshot(&d)
        ));
        eng.stop().await
    });
}

/// #167 guard (PR 7): a plan whose static route is Dedup but that carries a map cascade must run
/// on the viewplan executor, and its window must be healed by a refresh, never a rebuild. The
/// core asked `core_refusal` only for plans whose static route is `Dedup` (`exec.rs::sync`), so
/// the refusal line in the engine log names both facts; `stats_of` then shows the window's gap
/// counted and `/stats` the whole run rebuild-free. When `05-cg-core` lands the core's #167
/// fixes it updates this test and the `core_refusal_*` unit tests together (named in its spec).
#[test]
fn reg_cascade_refusal_core_guard() {
    scenario("reg_casc_coreguard", |ctx| async move {
        let ddl: Vec<&str> = vec![
            "CREATE TABLE entities (id INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)",
            "CREATE TABLE items (id INT UNSIGNED PRIMARY KEY, entity_id INT UNSIGNED NOT NULL, \
             qty INT NOT NULL, FOREIGN KEY (entity_id) REFERENCES entities (id) \
             ON DELETE CASCADE ON UPDATE CASCADE)",
            "INSERT INTO entities VALUES (1, 'e1'), (2, 'e2')",
            "INSERT INTO items VALUES (11, 1, 1), (12, 1, 2), (21, 2, 3)",
        ];
        let specs = vec![ViewSpec::new(
            "v_items_direct",
            Kind::Incremental,
            "SELECT id, entity_id, qty FROM items WHERE qty >= 0",
        )];
        let (db, mut eng) = setup(&ctx, "reg_casc_coreguard", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let refused = crate::common::soakchaos::grep_log(
            &eng.log_path,
            "would leave kept rows stale view=v_items_direct",
        )?;
        ensure!(
            refused.is_some(),
            "the map-cascade view on a Dedup-routed plan was not refused by the core guard \
             (no `... would leave kept rows stale view=v_items_direct` line in the engine log): \
             {refused:?}"
        );
        eng.stop().await?;
        // A parent delete in the resume window: the children are gone server side, the seed read
        // never sees them, and the cache under the parent's key is empty — the whole-view refresh
        // of the landed window fix heals it, with no rebuild.
        exec_all(&mut sc, &["DELETE FROM entities WHERE id = 1"]).await?;
        let mut eng = ctx.start_engine(&db, &[])?;
        wait_ready(&mut sc, &mut eng, &names(&specs), t_ready()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the deleted parent's children after the restart",
        )
        .await?;
        let s = eng.stats_of(&db, "v_items_direct")?;
        let d = eng.snapshot();
        ensure!(
            s.cascade_gaps >= 1 && d.full_rebuilds == 0,
            "the window's delete was not counted as a gap, or cost a rebuild: {s:?} {}",
            fmt_snapshot(&d)
        );
        ctx.log(format!(
            "core guard holds; window: {s:?} {}",
            fmt_snapshot(&d)
        ));
        eng.stop().await
    });
}

// ---------------------------------------------------------------------------------------------
// #167 — the replay window in the chaos schedule (PR 8, 167-chaos-window)
// ---------------------------------------------------------------------------------------------

/// #167, the live finding (owner escalation 2026-11-18): the per-PR soak smoke run 44307858047
/// (mysql84, seed 0x37d9e7d0bd6339ee) left `wc_child_only` and `wc_parts_by_item` — cascade
/// children of `sets` — holding rows their parent's FK cascade had already deleted server side,
/// after the scheduled `crash@+104s`. The smoke's replay: the same pinned seed, the same neutral
/// workload and writers (the seeds `soak.rs::start_writers` derives), the same single
/// `EngineCrash` event through the schedule's own `run_event`, and the smoke's closing exactness
/// check. Fails before the fix (the cascade views keep the vanished rows, the check disagrees);
/// passes after it (the window costs at most one whole-view refresh per view, never a rebuild).
///
/// The window is the seeded [`crate::common::soakwork::SoakWorkload::cascade_in_window`] batch, run
/// while the engine is dead (#319): the budget and the "the window ran through the gap path" claim
/// below only mean something if a parent change really was replayed inside the window, and a
/// wall-clock kill never guaranteed that.
#[test]
fn reg_cascade_window_seed_replay() {
    scenario("reg_casc_seedwin", |ctx| async move {
        const SEED: u64 = 0x37d9e7d0bd6339ee;
        // The pinned schedule: the seed's smoke window is exactly the one crash event the live
        // finding ran (this trips, loudly, if the schedule ever moves).
        let events = crate::common::soakchaos::plan(SEED, 5, 10, false);
        ensure!(
            events.len() == 1
                && events[0].0 == std::time::Duration::from_secs(104)
                && matches!(events[0].1, crate::common::soakchaos::Chaos::EngineCrash),
            "the pinned smoke schedule for seed {SEED:#x} changed: {events:?}"
        );
        let specs = crate::common::soakwork::soak_views();
        let targets = std::collections::HashMap::new();
        let db = ctx.new_db("reg_casc_seedwin").await?;
        let ids =
            crate::common::soakwork::setup_soak(&db, SEED, crate::common::workload::Sizes::tiny())
                .await?;
        // Keep the initial engine on the soak's service defaults, matching the restart in
        // `ChaosRun::start_engine`; see the companion refusal replay above. The cadence is the
        // suite's short test setting, not the production default these replays used to inherit.
        let full_refresh_ms = crate::common::test_full_refresh_ms().to_string();
        let ov = [("LAZYVIEW_FULL_REFRESH_MS", full_refresh_ms.as_str())];
        let (eng, _) = start_engine_with_views::<Engine>(&ctx, &db, &specs, &ov).await?;
        // The smoke's writers: same count, same TPS split, same derived seeds.
        let n = crate::common::soakwork::soak_writers();
        let per = ((crate::common::soakwork::soak_rate() as usize) / n).max(1) as u32;
        let mut writers =
            crate::common::soakwork::PacedWriters::start(&db, &ids, SEED, n, per).await?;
        let mut logs = Vec::new();
        let mut approved = crate::common::soakcheck::Ledger::default();
        let mut attribution = crate::common::soakcheck::Attribution::default();
        // The smoke's pacing: the writers run against the live engine until the scheduled
        // minute of the event — the crash must find the same workload shape the live run saw
        // at +104 s, not the schema minutes after setup.
        let began = std::time::Instant::now();
        while began.elapsed() < events[0].0 {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        // The window this replay budgets is the seeded #167 batch, run while the engine is dead
        // (#319). Its budget assertion (`whole_view_refreshes <= 1` per cascade view) and the
        // "the window ran through the gap path" claim below only mean anything if a parent change
        // was in fact replayed inside the window, and a wall-clock kill did not guarantee that.
        let window =
            crate::common::soakwork::SoakWorkload::cascade_in_window(SEED, events[0].0.as_secs());
        let mut run = crate::common::soakchaos::ChaosRun {
            ctx: &ctx,
            src: &db,
            targets: &targets,
            specs: &specs,
            writers: &mut writers,
            ov: &ov,
            logs: &mut logs,
            lives: &mut Vec::new(),
            approved: &mut approved,
            attribution: &mut attribution,
            seed: SEED,
            toxi_i: 0,
            crash_window: &window,
            full: crate::common::soakengine::FullViews::Wait,
        };
        let (row, mut eng) =
            crate::common::soakchaos::run_event(&mut run, eng, events[0].1, events[0].0).await?;
        ensure!(
            row.check.pass != Some(false),
            "the crash@+104s event's own check disagreed: {:?}",
            row.check
        );
        // The smoke's close: pause the writers for good (every one joined), the final exactness
        // check, which leaves them stopped.
        writers.pause().await?;
        let fin = crate::common::soakcheck::quiesce_and_check(
            &ctx,
            &mut eng,
            &db,
            &targets,
            &specs,
            &mut writers,
            &mut approved,
            &mut attribution,
            crate::common::soakengine::FullViews::Wait,
            "seed replay: the check after crash@+104s",
        )
        .await?;
        ensure!(
            fin.check.pass == Some(true),
            "the oracle disagreed after the pinned crash window: {:?}",
            fin.check
        );
        // The window ran through the gap path (the live finding did too), and each cascade view
        // paid at most one whole-view refresh for it — never a rebuild (F5, the ruling of
        // `tmp/out/lvs-cascade-gap/decisions.md`).
        let rows = crate::common::soakcheck::view_rows(&eng, &db, &specs).await?;
        let cascade = crate::common::soakwork::soak_cascade_views();
        for v in rows.iter().filter(|v| cascade.contains(&v.name.as_str())) {
            ensure!(
                v.whole_view_refreshes <= 1,
                "cascade view {} refreshed its whole view {} times in one crash window (budget 1)",
                v.name,
                v.whole_view_refreshes
            );
        }
        ctx.log(format!(
            "seed replay {SEED:#x}: crash@+104s exact, cascade views within budget"
        ));
        eng.stop().await
    });
}

// ---------------------------------------------------------------------------------------------
// Short row images on the cascade path (#58, C-02): an image that omits a column the view reads
// is answered on the streamed path — the cascade feed takes its rebuild (main's answer, the
// `mv::fill` cursor build), the engine's reader guard its #167 whole-view refresh — and the view
// is never left stale. The in-memory whole-view read (`dirty.all`) is closed to new uses until
// the streamed whole-view refresh lands (path-to-green step 1c, the owner's rule), which is why
// these sites keep `dirty.rebuild` rather than `mark_all`. The fail-before
// pair for the rule is `reg_cascade_short_image_minimal`, which every flavor in the entry's list
// runs (both families write MINIMAL and NOBLOB images), and `reg_cascade_partial_child_json`,
// which only the MySQL family can make. `reg_cascade_virtual_only_image` is the guard, not a
// fail-before case, and what it pins is per-statement legality, not a per-flavor layout: the
// measured servers differ on the trailing VIRTUAL column (tmp/out/lvs-virtual/pr1/facts.md
// §F.2) — mysql84 writes it into every image, mariadb114 leaves it out of UPDATE/DELETE images
// and of INSERT under MINIMAL — and `provable_omission` admits exactly the leaving-out (§F.3:
// there is no per-flavour layout constant to assume).

/// The three short-image regressions share one shape: `entities` is the parent of a MAP route
/// into `links` and is not an alias of the view (an alias of it would trace the change itself),
/// so only the cache knows what a parent change moved; `items` pins nothing. `extra` adds one
/// column to `links` beyond the key, the FK and `pos`: a TEXT column MINIMAL and NOBLOB may leave
/// out, or a VIRTUAL column no route reads. `json` adds a JSON column instead, seeded so that
/// updating one key of it is a partial update.
fn short_img_ddl(extra: &str, json: bool) -> Vec<String> {
    let tail = if extra.is_empty() {
        String::new()
    } else {
        format!(", {extra}")
    };
    let links = if json {
        "INSERT INTO links (gid, eid, pos, js) VALUES \
         (1, 5, 10, '{\"k\":\"v1\"}'), (2, 5, 20, '{\"k\":\"v2\"}'), (3, 6, 30, '{\"k\":\"v3\"}')"
            .into()
    } else {
        "INSERT INTO links (gid, eid, pos) VALUES (1, 5, 10), (2, 5, 20), (3, 6, 30)".into()
    };
    vec![
        "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
        "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
        format!(
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL{tail}, PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))"
        ),
        "INSERT INTO items VALUES (1, 'i1'), (2, 'i2'), (3, 'i3')".into(),
        "INSERT INTO entities VALUES (5, 'e5'), (6, 'e6')".into(),
        links,
    ]
}

/// The view over `links` the three regressions keep exact: grouped by `gid`, aggregating the
/// stored `pos`; with `json` it also reads `js`, so the map must store it.
fn short_img_view(name: &str, json: bool) -> ViewSpec {
    let k = if json {
        ", JSON_UNQUOTE(JSON_EXTRACT(l.js, '$.k')) AS k"
    } else {
        ""
    };
    let by = if json {
        ", JSON_UNQUOTE(JSON_EXTRACT(l.js, '$.k'))"
    } else {
        ""
    };
    ViewSpec::new(
        name,
        Kind::Incremental,
        &format!("SELECT l.gid, COUNT(*) AS n, SUM(l.pos) AS s{k} FROM links l GROUP BY l.gid{by}"),
    )
}

/// Waits for `/stats` to publish a view whose short-image counter reached `want` (a flush
/// publishes it, and after a quiet workload only the periodic flush does). The counter is
/// cumulative, so a step asks for its own number and publication lag cannot make it wrong.
/// `since` is the snapshot the scenario took before the write that should produce the count: the
/// failure names the flushes that ran in that window, because the counter is one per view per
/// flush (guard `ViewDirty::short_image`, `src/accumulate.rs:444`) and reaches `/stats` only when a
/// flush publishes it. A red at `flushes <= 1` says the two updates batched into one flush, which is
/// the test's own premise failing, not the charge; a red at many flushes says the fold ran and the
/// count did not arrive, which is the engine's.
async fn wait_short_images(
    eng: &Engine,
    db: &Db,
    view: &str,
    want: u64,
    since: &lazyview::Snapshot,
) -> Result<ViewStats> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        if let Some(s) = eng.view_stats(db, view) {
            if s.cascade_short_images >= want {
                return Ok(s);
            }
        }
        // Named because the two ways a count goes missing are distinguishable only here: the
        // tally can fail to be charged (an engine bug), or it can be charged and never arrive —
        // the fold channel to the aggregator task is bounded and `src/stats.rs:21-24,484-486`
        // drops a batch the full channel refuses, counting it in `batches_dropped`, and this
        // counter is cumulative, so a dropped fold loses its contribution for good. A red with a
        // non-zero `drop` is a publication loss, not a lost charge; the same naming is what
        // `tests/common/soakcheck.rs:898` does for the same reason. `fl` separates the third way:
        // the charge is one per view per flush, so a step that never got a second flush could not
        // publish 2 however correct the engine was.
        let fl = eng.snapshot().since(since).flushes;
        let drop = eng.metrics.view_stats.snapshot().batches_dropped;
        ensure!(
            std::time::Instant::now() < deadline,
            "the unreadable image was never counted in /stats within 20 s ({} short images so \
             far, wanted {want}, {fl} flushes in this step, /stats batches_dropped {drop}){}",
            eng.view_stats(db, view)
                .map_or(0, |s| s.cascade_short_images),
            if drop > 0 {
                " — this count may have been in a dropped batch, not uncharged"
            } else {
                ""
            }
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// `PARTIAL_JSON` (the MySQL family only): a child row the map keeps whose JSON column arrives as
/// a diff is not readable, so the units its cascade changes are unknown — the row goes uncounted
/// never, and the view is never left stale: the unreadable row is counted and leaves the map
/// unable to vouch for what it keeps (`Cache::distrust`), and the parent delete that follows is
/// answered on the streamed path (the distrust rebuild). On MariaDB there is no partial JSON
/// update to make: the same workload runs as an ordinary full image and must cost neither a
/// count nor a distrust-driven rebuild (the flavor-neutral half, asserted rather than skipped).
#[test]
fn reg_cascade_partial_child_json() {
    scenario("reg_casc_part_json", |ctx| async move {
        let ddl = short_img_ddl("js JSON NULL", true);
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![short_img_view("r_part_json", true)];
        let (db, mut eng) = setup(&ctx, "reg_casc_part_json", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let partial = !ctx.flavor().to_ascii_lowercase().contains("maria");
        if partial {
            exec_all(
                &mut sc,
                &["SET SESSION binlog_row_value_options='PARTIAL_JSON'"],
            )
            .await?;
        } else {
            ctx.log(format!(
                "no partial JSON updates on {}: the same workload as a full image",
                ctx.flavor()
            ));
        }
        let s0 = eng.stats_of(&db, "r_part_json")?;
        let f0 = eng.snapshot();
        // The kept row of (1, 5) changes one key of its JSON column: the map must store it, so
        // the row is kept from an image the view cannot read (the diff is not a value).
        exec_all(
            &mut sc,
            &["UPDATE links SET js = JSON_SET(js, '$.k', 'v9') WHERE gid = 1 AND eid = 5"],
        )
        .await?;
        // The parent delete cascades to that row: expanding it is where the unreadable row bites.
        exec_all(&mut sc, &["DELETE FROM entities WHERE eid = 5"]).await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the group after a partial JSON child update",
        )
        .await?;
        let want = u64::from(partial);
        let s = wait_short_images(&eng, &db, "r_part_json", want, &f0).await?;
        let d = eng.snapshot().since(&f0);
        // The unreadable row is counted once, and leaves the map unable to vouch for what it
        // keeps (`Cache::distrust`), so the parent delete that follows is not trusted to the
        // map either: measured on mysql84, the two of them pay the streamed path one rebuild
        // each (feed_map's own site, then the distrust arm before the first build swaps). On
        // MariaDB the workload is a full image and none of this fires (`want` is 0 there).
        ensure!(
            d.full_rebuilds <= want + 1
                && s.cascade_short_images - s0.cascade_short_images == want
                && s.whole_view_refreshes - s0.whole_view_refreshes <= want + 2
                && d.image_refusals == 0,
            "a partial JSON child update cost more rebuilds than the two its unreadable row and \
             its distrusted parent change pay, was not counted, refreshed the whole view beyond \
             one per flush, or was refused as an image layout (#7: a table whose images are the \
             catalog has none to refuse): {s:?} {}",
            fmt_snapshot(&d)
        );
        ctx.log(format!(
            "partial JSON child update ({}): answered on the streamed path within budget, {} \
             short image(s)",
            ctx.flavor(),
            s.cascade_short_images - s0.cascade_short_images
        ));
        eng.stop().await
    });
}

/// A session that overrides `binlog_row_image` (the misconfiguration #58 is made of): a kept child
/// row and a cascade parent that arrive as short images are unreadable, so each is counted once
/// and answered on the streamed path — the feed's sites take their rebuild (main's answer), the
/// engine's reader guard its #167 whole-view refresh — and the view is never left stale. Both
/// server families take the same case: `MINIMAL` and `NOBLOB` exist on both, and both ship the
/// present-column bitmaps the reader's C-02 guard tests, so the short events are answered there,
/// ahead of the cascade feed — and the guard charges what the feed's own sites charge (count and
/// map distrust, `Engine::note_short_image`), which is what this test proves reaches `/stats`.
/// Such an image also leaves the cascade map unable to vouch for the rows it keeps
/// (`Cache::distrust`), so the parent change that follows is answered by the distrust rebuild
/// rather than trusted to the map (which heals it by seeding again): steps (1) and (3)'s parent
/// deletes are the cases that pinned that rule down, whose child rows the map still filed under
/// the keys the unreadable updates should have moved them from.
#[test]
fn reg_cascade_short_image_minimal() {
    scenario("reg_casc_short_min", |ctx| async move {
        let ddl = short_img_ddl("note TEXT NULL", false);
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![short_img_view("r_short_min", false)];
        let (db, mut eng) = setup(&ctx, "reg_casc_short_min", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let s0 = eng.stats_of(&db, "r_short_min")?;
        let f0 = eng.snapshot();
        // (1) A kept child row whose stored `pos` arrives in a MINIMAL image; the parent delete
        // that takes it is a full image, so the refresh is the row's doing (`expand`).
        exec_all(&mut sc, &["SET SESSION binlog_row_image=MINIMAL"]).await?;
        exec_all(
            &mut sc,
            &["UPDATE links SET pos = 42 WHERE gid = 1 AND eid = 5"],
        )
        .await?;
        exec_all(&mut sc, &["SET SESSION binlog_row_image=FULL"]).await?;
        exec_all(&mut sc, &["DELETE FROM entities WHERE eid = 5"]).await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the group after a MINIMAL child update",
        )
        .await?;
        let s = wait_short_images(&eng, &db, "r_short_min", 1, &f0).await?;
        let d = eng.snapshot().since(&f0);
        ensure!(
            d.full_rebuilds <= 1
                && s.cascade_short_images - s0.cascade_short_images >= 1
                && s.whole_view_refreshes - s0.whole_view_refreshes <= 3
                && d.image_refusals == 0,
            "a MINIMAL child update and the parent delete that took it cost more than the one \
             counted short image and the one rebuild its distrusted map pays, more than one \
             whole-view refresh per flush, or an image-layout refusal: {s:?} {}",
            fmt_snapshot(&d)
        );
        // (2) A cascade parent in a MINIMAL image: its key is there and the rest is not, so the
        // units its key update moves are unknown.
        let f1 = eng.snapshot();
        exec_all(&mut sc, &["SET SESSION binlog_row_image=MINIMAL"]).await?;
        exec_all(&mut sc, &["UPDATE entities SET eid = 7 WHERE eid = 6"]).await?;
        exec_all(&mut sc, &["SET SESSION binlog_row_image=FULL"]).await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the group after a MINIMAL parent key update",
        )
        .await?;
        let s = wait_short_images(&eng, &db, "r_short_min", 2, &f1).await?;
        let d = eng.snapshot().since(&f1);
        ensure!(
            d.full_rebuilds <= 1
                && s.cascade_short_images - s0.cascade_short_images >= 2
                && s.whole_view_refreshes - s0.whole_view_refreshes <= 6
                && d.image_refusals == 0,
            "a MINIMAL parent key update cost a rebuild, went uncounted, cost more than one \
             whole-view refresh per flush, or an image-layout refusal: {s:?} {}",
            fmt_snapshot(&d)
        );
        // (3) NOBLOB: the image of a child update leaves the TEXT column out, which no route
        // reads and nothing in the event names: the row is unreadable all the same, because a
        // shorter image packs the values it carries and which column is missing is unknowable.
        let f2 = eng.snapshot();
        exec_all(&mut sc, &["SET SESSION binlog_row_image=NOBLOB"]).await?;
        exec_all(
            &mut sc,
            &["UPDATE links SET pos = 43 WHERE gid = 3 AND eid = 7"],
        )
        .await?;
        exec_all(&mut sc, &["SET SESSION binlog_row_image=FULL"]).await?;
        exec_all(&mut sc, &["DELETE FROM entities WHERE eid = 7"]).await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the group after a NOBLOB child update",
        )
        .await?;
        let s = wait_short_images(&eng, &db, "r_short_min", 3, &f2).await?;
        let d = eng.snapshot().since(&f2);
        ensure!(
            d.full_rebuilds <= 1
                && s.cascade_short_images - s0.cascade_short_images >= 3
                && s.whole_view_refreshes - s0.whole_view_refreshes <= 9
                && d.image_refusals == 0,
            "a NOBLOB child update and the parent delete that took it cost more than the one \
             counted short image and the one rebuild its distrusted map pays, more than one \
             whole-view refresh per flush, or an image-layout refusal (#7: an image that leaves \
             a TEXT column out is a short image, not a layout): {s:?} {}",
            fmt_snapshot(&d)
        );
        ctx.log(format!(
            "session row-image overrides ({}): every unreadable image was counted, the streamed \
             path answered it, and the view never went stale",
            ctx.flavor()
        ));
        eng.stop().await
    });
}

/// A VIRTUAL generated column no route reads is legal, not a limitation, in both image shapes:
/// mysql84 writes a trailing VIRTUAL into every image, mariadb114 leaves it out of UPDATE/DELETE
/// images and of INSERT under MINIMAL (measured per statement and mode, issue #7:
/// `tmp/out/lvs-virtual/pr1/facts.md` §F.2) — carrying it and omitting it are both a full image
/// for the route, because `provable_omission` admits exactly an omission of trailing VIRTUAL
/// columns. So neither the kept child row nor the view is short: no count, no whole-view
/// refresh, and no rebuild, on every flavor. Before the fix this was the column-count test's
/// doing on the flavors that leave VIRTUAL columns out: every kept row incomplete, every parent
/// change a rebuild.
#[test]
fn reg_cascade_virtual_only_image() {
    scenario("reg_casc_virtual", |ctx| async move {
        let ddl = short_img_ddl(
            "tag VARCHAR(32) GENERATED ALWAYS AS (CONCAT('t', pos)) VIRTUAL",
            false,
        );
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let specs = vec![short_img_view("r_virtual", false)];
        let (db, mut eng) = setup(&ctx, "reg_casc_virtual", &ddl, &specs, &[]).await?;
        let mut sc = db.conn().await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let s0 = eng.stats_of(&db, "r_virtual")?;
        let f0 = eng.snapshot();
        exec_all(
            &mut sc,
            &["UPDATE links SET pos = 44 WHERE gid = 1 AND eid = 5"],
        )
        .await?;
        exec_all(&mut sc, &["DELETE FROM entities WHERE eid = 5"]).await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            &specs,
            "the group after a VIRTUAL-column table's change",
        )
        .await?;
        let s = eng.stats_of(&db, "r_virtual")?;
        let d = eng.snapshot().since(&f0);
        ensure!(
            d.full_rebuilds == 0
                && s.cascade_short_images == s0.cascade_short_images
                && s.whole_view_refreshes == s0.whole_view_refreshes,
            "a table whose only generated column is VIRTUAL cost a rebuild, a short-image count \
             or a whole-view refresh: {s:?} {}",
            fmt_snapshot(&d)
        );
        ctx.log(format!(
            "VIRTUAL column read by no route ({}): kept rows complete, no refresh, no rebuild",
            ctx.flavor()
        ));
        eng.stop().await
    });
}

#[test]
fn reg_union_skips_supervised_catch_up() {
    scenario("reg_union_supervisor", |ctx| async move {
        let ddl = [
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL)",
            "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)",
            "INSERT INTO items VALUES (1, 1), (2, 2)",
            "INSERT INTO entities VALUES (1, 'one'), (2, 'two')",
        ];
        let specs = vec![ViewSpec::new(
            "r_union_supervisor",
            Kind::Incremental,
            "SELECT i.id, i.grp FROM items i UNION ALL SELECT e.id, e.id FROM entities e",
        )];
        let db = ctx.new_db("reg_union_supervisor").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, &ddl).await?;
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, &specs).await?;
        let mut eng = ctx.start_engine(
            &db,
            &[
                ("LAZYVIEW_SUPERVISOR", "adaptive"),
                ("LAZYVIEW_TEST_CATCHUP_STALE_REPORT", "r_union_supervisor"),
            ],
        )?;
        wait_ready_tolerant(&mut c, &mut eng, &names(&specs), t_ready()).await?;
        let log = std::fs::read_to_string(&eng.log_path).unwrap_or_default();
        ensure!(
            !log.contains("test hook: sending a build-shaped report"),
            "a UNION plan took the supervised catch-up path: {log}"
        );
        eng.stop().await
    });
}

#[test]
fn reg_union_build_skips_cascade_seed() {
    scenario("reg_union_cache", |ctx| async move {
        let ddl = [
            "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)",
            "CREATE TABLE links (item_id INT NOT NULL, entity_id INT NOT NULL, val INT NOT NULL, \
             PRIMARY KEY (item_id, entity_id), \
             FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE ON UPDATE CASCADE)",
            "INSERT INTO entities VALUES (1, 'one'), (2, 'two')",
            "INSERT INTO links VALUES (1, 1, 10), (2, 2, 20)",
        ];
        let db = ctx.new_db("reg_union_cache").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, &ddl).await?;
        let mut catalog = lazyview::catalog::Catalog::default();
        let mut tables = std::collections::HashMap::new();
        for name in ["entities", "links"] {
            let t = catalog
                .get(&mut c, &db.name, name, ctx.server().is_mariadb())
                .await?
                .with_context(|| format!("table {name}"))?;
            tables.insert((db.name.clone(), name.to_string()), t);
        }
        let def = lazyview::analyze::parse_definition(
            "CREATE VIEW r_union_cache AS SELECT l.item_id, l.entity_id, l.val FROM links l",
        )?;
        let mut plan = lazyview::analyzer::plan(&def, &db.name, &tables)?;
        ensure!(
            plan.cascades.iter().any(|c| c.map.is_some()),
            "the fixture did not produce a mapped cascade route"
        );
        let branch = plan.clone();
        plan.branches = Some(lazyview::analyze::UnionBranches {
            probe_sql: String::new(),
            plans: vec![branch],
        });
        let mut skipped = Vec::new();
        let cache = lazyview::engine::seed_cache_for_test(&mut c, &plan, &mut skipped).await?;
        c.disconnect().await.ok();
        ensure!(
            cache.routes.is_empty() && skipped.is_empty(),
            "a UNION plan seeded the cascade cache: routes={} skipped={skipped:?}",
            cache.routes.len()
        );
        Ok(())
    });
}
