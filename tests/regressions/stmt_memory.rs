use super::*;

/// The engine's server-side prepared statements stay bounded under a burst (m2-cdc #343): a bulk
/// load of parent rows, each touching many rows of wide value tables that several views join
/// under several aliases, made the source session keep up to its driver cache's 32 statements, each
/// a lookup whose changed-rows tables held up to a whole chunk of rows — about 2.2 GB on one
/// session of a 3 GiB server. Measured by the server itself (`performance_schema`, per session):
/// the memory its prepared statements hold once the burst is applied, their high-water mark during
/// the burst, and how many are open. The burst runs at two sizes, each with an engine of its own,
/// and both must stay under the same bounds: what a session keeps may not grow with the burst.
#[test]
fn reg_prepared_statement_memory_is_bounded_under_a_burst() {
    scenario("reg_stmt_mem", |ctx| async move {
        let mut probe = connect(&ctx.servers[0].base_dsn).await?;
        if let Some(why) = statement_memory_unmeasured(&mut probe).await {
            ctx.skip(&why);
            return Ok(());
        }
        let small = burst_and_measure(&ctx, "reg_stmt_mem_s", SMALL_BURST).await?;
        let large = burst_and_measure(&ctx, "reg_stmt_mem_l", SMALL_BURST * 4).await?;
        for (items, m) in [(SMALL_BURST, &small), (SMALL_BURST * 4, &large)] {
            ensure!(
                m.retained <= RETAINED_MAX,
                "burst of {items} items: a session still holds {} bytes of prepared statements \
                 once the burst is applied (bound {RETAINED_MAX}): {m:?}",
                m.retained
            );
            ensure!(
                m.high <= HIGH_MAX,
                "burst of {items} items: a session's prepared statements reached {} bytes during \
                 the burst (bound {HIGH_MAX}): {m:?}",
                m.high
            );
            ensure!(
                m.open <= OPEN_MAX,
                "burst of {items} items: a session holds {} open prepared statements (bound \
                 {OPEN_MAX}): {m:?}",
                m.open
            );
        }
        Ok(())
    });
}

/// Parent rows of the smaller burst; the larger one has four times as many.
const SMALL_BURST: usize = 250;

/// Parent rows per transaction of a burst, as a bulk import commits them.
const BURST_TXN: usize = 250;

/// The most bytes of prepared statements one engine session may still hold once a burst is
/// applied: the driver cache's 32 statements, now only those of at most `PREPARED_PARAMS_KEPT`
/// (64) parameters (src/mv.rs). What the busiest session kept, in MB at 250 / 1,000 rows, on
/// every flavor of the matrix (fixed = this change, measured at 94aca802; main = f4e4bbef's code
/// with this test):
///
/// | flavor         | fixed       | main          |
/// |----------------|-------------|---------------|
/// | mysql80        | 1.95 / 1.95 | 111.8 / 336.6 |
/// | mysql84        | 1.87 / 1.87 | 111.5 / 336.3 |
/// | mysql97        | 1.98 / 2.05 | 111.5 / 336.3 |
/// | mysql2610      | 1.98 / 2.05 | 111.5 / 336.3 |
/// | percona84      | 1.73 / 1.78 | 75.1 / 264.9  |
/// | percona97      | 1.73 / 2.08 | 74.7 / 241.2  |
/// | mariadb106     | 0.52 / 0.75 | 6.06 / 14.4   |
/// | mariadb1011    | 0.56 / 0.82 | 7.04 / 12.8   |
/// | mariadb114     | 0.52 / 0.72 | 8.84 / 13.2   |
/// | mariadb118     | 0.56 / 0.72 | 8.09 / 13.9   |
/// | mariadb123     | 0.52 / 0.65 | 5.90 / 13.7   |
/// | mariadb130     | 0.52 / 0.62 | 8.55 / 12.9   |
/// | mariadb131     | 0.56 / 0.62 | 7.50 / 14.1   |
/// | mariadb132-pre | 0.56 / 0.69 | 8.65 / 14.3   |
///
/// The bound sits in the gap with margin on both sides: twice the most a fixed session keeps
/// (2.08 MB), 1.4 times under the least main keeps at the smaller burst (5.90 MB) and three times
/// under it at the larger one (12.8 MB), so each burst alone fails main on every flavor.
const RETAINED_MAX: u64 = 4 << 20;

/// The most bytes of prepared statements one engine session may hold at any moment of a burst:
/// [`RETAINED_MAX`] and the one large statement in flight, a lookup of at most a chunk of rows per
/// changed alias (`LAZYVIEW_QUERY_CHUNK`), which these views keep under about 40 MB.
const HIGH_MAX: u64 = 64 << 20;

/// The most prepared statements one engine session may hold open: the driver's statement cache
/// (`mysql_async`'s default of 32) and the statement in flight.
const OPEN_MAX: u64 = 33;

/// Why this server cannot measure the memory of each session's prepared statements, or `None`
/// when it can: `performance_schema` with the statement memory and statement-prepare instruments
/// enabled. docker-compose.test.yml turns them on for every MySQL, Percona and MariaDB server of
/// the matrix, so in CI this never skips: a skip there fails the job's skip guard.
async fn statement_memory_unmeasured(c: &mut mysql_async::Conn) -> Option<String> {
    let enabled = scalar_i64(
        c,
        "SELECT COUNT(*) FROM performance_schema.setup_instruments WHERE ENABLED = 'YES' AND \
         NAME IN ('memory/sql/Prepared_statement::main_mem_root', 'statement/com/Prepare')",
    )
    .await;
    match enabled {
        Ok(2) => None,
        Ok(_) => Some(
            "the server measures no per-session prepared-statement memory (performance_schema \
             is off or its statement memory instruments are disabled)"
                .into(),
        ),
        Err(e) => Some(format!(
            "the server has no performance_schema to measure prepared-statement memory with: {e:#}"
        )),
    }
}

/// What the busiest engine sessions held, each figure the largest over the sessions.
#[derive(Debug, Default)]
struct StatementMemory {
    /// Bytes of prepared statements held once the burst is applied.
    retained: u64,
    /// Bytes of prepared statements held at the high-water mark of the session.
    high: u64,
    /// Prepared statements open once the burst is applied.
    open: u64,
    /// Sessions measured.
    sessions: usize,
}

/// A fresh schema and engine, a burst of `items` parent rows, the views checked against their
/// oracles, and what the engine's sessions held.
async fn burst_and_measure(ctx: &Ctx, tag: &str, items: usize) -> Result<StatementMemory> {
    let specs = burst_views();
    let (db, mut eng) = setup_views(ctx, tag, BURST_DDL, &specs, &[]).await?;
    let mut c = db.conn().await?;
    let mut sc = db.conn().await?;
    for lo in (1..=items).step_by(BURST_TXN) {
        let hi = (lo + BURST_TXN - 1).min(items);
        txn(&mut c, &burst_rows(lo, hi), false).await?;
    }
    eng.wait_caught_up(&mut sc, t_catchup()).await?;
    // Measured before the oracles run: their sessions are the test's own.
    let mut probe = db.conn().await?;
    let m = session_statement_memory(&mut probe, &db.name).await?;
    ctx.log(format!("burst of {items} items: {m:?}"));
    verify(
        ctx,
        &mut eng,
        &db,
        &specs,
        &format!("burst of {items} items"),
    )
    .await?;
    eng.stop().await?;
    Ok(m)
}

/// The prepared statements of every session using `schema` but the probe's own, per session, as
/// the server accounts them.
async fn session_statement_memory(
    probe: &mut mysql_async::Conn,
    schema: &str,
) -> Result<StatementMemory> {
    let sql = format!(
        "SELECT t.PROCESSLIST_ID, \
           (SELECT COUNT(*) FROM performance_schema.prepared_statements_instances p \
             WHERE p.OWNER_THREAD_ID = t.THREAD_ID), \
           IFNULL(m.CURRENT_NUMBER_OF_BYTES_USED, 0), IFNULL(m.HIGH_NUMBER_OF_BYTES_USED, 0) \
         FROM performance_schema.threads t \
         LEFT JOIN performance_schema.memory_summary_by_thread_by_event_name m \
           ON m.THREAD_ID = t.THREAD_ID \
           AND m.EVENT_NAME = 'memory/sql/Prepared_statement::main_mem_root' \
         WHERE t.PROCESSLIST_DB = '{schema}' AND t.PROCESSLIST_ID <> CONNECTION_ID()"
    );
    let num = |v: &Option<String>| -> Result<u64> {
        v.as_deref()
            .unwrap_or("0")
            .parse()
            .with_context(|| format!("not a count: {v:?}"))
    };
    let mut out = StatementMemory::default();
    for r in common::rows(probe, &sql).await? {
        out.sessions += 1;
        out.open = out.open.max(num(&r[1])?);
        out.retained = out.retained.max(num(&r[2])?);
        out.high = out.high.max(num(&r[3])?);
    }
    ensure!(out.sessions > 0, "no session of the engine uses {schema}");
    Ok(out)
}

/// Wide value tables of integer and decimal values per (entity, dimension, slot), a parent link,
/// an amount table and a set-membership table; the dimensions, slots and set ancestry the views
/// read.
const BURST_DDL: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, kind TINYINT NOT NULL, label VARCHAR(32) NOT NULL)",
    "CREATE TABLE dims (id INT PRIMARY KEY, label VARCHAR(32) NOT NULL, store VARCHAR(8) NOT NULL, marked TINYINT NOT NULL)",
    "CREATE TABLE slots (id INT PRIMARY KEY, grp INT NOT NULL)",
    "CREATE TABLE val_int (ent_id INT NOT NULL, dim_id INT NOT NULL, slot_id INT NOT NULL, v INT NULL, PRIMARY KEY (ent_id, dim_id, slot_id))",
    "CREATE TABLE val_dec (ent_id INT NOT NULL, dim_id INT NOT NULL, slot_id INT NOT NULL, v DECIMAL(12,4) NULL, PRIMARY KEY (ent_id, dim_id, slot_id))",
    "CREATE TABLE ent_link (child_id INT PRIMARY KEY, parent_id INT NOT NULL, KEY (parent_id))",
    "CREATE TABLE amounts (ent_id INT NOT NULL, bucket_id INT NOT NULL, amt DECIMAL(12,4) NOT NULL, flag TINYINT NOT NULL, PRIMARY KEY (ent_id, bucket_id))",
    "CREATE TABLE members (set_id INT NOT NULL, ent_id INT NOT NULL, pos INT NOT NULL, PRIMARY KEY (set_id, ent_id), KEY (ent_id))",
    "CREATE TABLE set_tree (set_id INT NOT NULL, anc_id INT NOT NULL, PRIMARY KEY (set_id, anc_id))",
    "INSERT INTO dims VALUES (1, 'd1', 'int', 0), (2, 'd2', 'int', 0), (3, 'd3', 'int', 1), (4, 'd4', 'int', 1), \
     (5, 'd5', 'int', 1), (6, 'd6', 'int', 1), (7, 'd7', 'dec', 1), (8, 'd8', 'dec', 1)",
    "INSERT INTO slots VALUES (0, 0), (1, 1), (2, 1)",
    "INSERT INTO set_tree SELECT c.n, c.n FROM (SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 \
     UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8) c",
    "INSERT INTO set_tree SELECT set_id, 100 + set_id % 2 FROM set_tree WHERE set_id = anc_id",
    "INSERT INTO set_tree SELECT set_id, 1000 FROM set_tree WHERE set_id = anc_id",
];

/// Four views of the burst's shape: two dimension indexes that join one value table under six
/// aliases (one pair through the parent link), a grouped amount view over parents and their
/// children, and a grouped membership view over the set ancestry.
fn burst_views() -> Vec<ViewSpec> {
    let dim_index = |name: &str, values: &str, store: &str| {
        ViewSpec::new(
            name,
            Kind::Incremental,
            &format!(
                "SELECT p.id AS ent_id, d.id AS dim_id, s.id AS slot_id, COALESCE(vs.v, vd.v) AS v \
                 FROM entities p \
                 JOIN dims d ON d.store = '{store}' AND d.marked = 1 \
                 JOIN slots s ON s.id <> 0 \
                 LEFT JOIN ent_link l ON l.child_id = p.id \
                 LEFT JOIN {values} vd ON vd.ent_id = p.id AND vd.dim_id = d.id AND vd.slot_id = 0 \
                 LEFT JOIN {values} vs ON vs.ent_id = p.id AND vs.dim_id = d.id AND vs.slot_id = s.id \
                 LEFT JOIN val_int sd ON sd.ent_id = p.id AND sd.dim_id = 1 AND sd.slot_id = 0 \
                 LEFT JOIN val_int ss ON ss.ent_id = p.id AND ss.dim_id = 1 AND ss.slot_id = s.id \
                 LEFT JOIN val_int pd ON pd.ent_id = l.parent_id AND pd.dim_id = 2 AND pd.slot_id = 0 \
                 LEFT JOIN val_int ps ON ps.ent_id = l.parent_id AND ps.dim_id = 2 AND ps.slot_id = s.id \
                 WHERE COALESCE(vs.v, vd.v) IS NOT NULL AND COALESCE(ss.v, sd.v) = 1 \
                 AND (l.parent_id IS NULL OR COALESCE(ps.v, pd.v) > 1)"
            ),
        )
    };
    vec![
        dim_index("v_dim_int", "val_int", "int"),
        dim_index("v_dim_dec", "val_dec", "dec"),
        ViewSpec::new(
            "v_amount",
            Kind::Incremental,
            "SELECT p.id AS ent_id, am.bucket_id, SUM(am.amt) AS amt, MAX(am.flag) AS flag, \
             SUM(IFNULL(cam.amt, 0)) AS child_amt, MAX(csd.v) AS child_v \
             FROM entities p \
             JOIN amounts am ON am.ent_id = p.id \
             JOIN val_int sd ON sd.ent_id = p.id AND sd.dim_id = 1 AND sd.slot_id = 0 AND sd.v = 1 \
             LEFT JOIN ent_link cl ON cl.parent_id = p.id \
             LEFT JOIN amounts cam ON cam.ent_id = cl.child_id AND cam.bucket_id = am.bucket_id \
             LEFT JOIN val_int csd ON csd.ent_id = cl.child_id AND csd.dim_id = 1 AND csd.slot_id = 0 \
             GROUP BY p.id, am.bucket_id",
        ),
        ViewSpec::new(
            "v_member",
            Kind::Incremental,
            "SELECT t.anc_id AS set_id, p.id AS ent_id, MIN(m.pos) AS pos, \
             MAX(COALESCE(vs.v, vd.v)) AS v, MAX(pv.v) AS parent_v \
             FROM members m \
             JOIN entities p ON p.id = m.ent_id \
             JOIN set_tree t ON t.set_id = m.set_id \
             JOIN val_int vd ON vd.ent_id = p.id AND vd.dim_id = 2 AND vd.slot_id = 0 \
             LEFT JOIN val_int vs ON vs.ent_id = p.id AND vs.dim_id = 2 AND vs.slot_id = 1 \
             LEFT JOIN ent_link l ON l.child_id = p.id \
             LEFT JOIN val_int pv ON pv.ent_id = l.parent_id AND pv.dim_id = 2 AND pv.slot_id = 0 \
             GROUP BY t.anc_id, p.id",
        ),
    ]
}

/// The statements of one bulk-load transaction: entities `lo..=hi`, each with its integer values
/// in three slots, its decimals, two amount rows and two set memberships; every entity whose id is
/// not a multiple of 5 is the child of the one that is.
fn burst_rows(lo: usize, hi: usize) -> Vec<String> {
    let ids = || lo..=hi;
    let join = |rows: Vec<String>| rows.join(", ");
    let mut ints = Vec::new();
    let mut decs = Vec::new();
    for i in ids() {
        for d in 1..=6usize {
            for s in 0..=2usize {
                let v = match d {
                    1 => 1,
                    2 => 2 + (i + s) % 3,
                    _ => (i * d + s) % 50,
                };
                ints.push(format!("({i}, {d}, {s}, {v})"));
            }
        }
        for d in 7..=8usize {
            for s in 0..=1usize {
                decs.push(format!(
                    "({i}, {d}, {s}, {}.{:04})",
                    i % 97,
                    (i * d + s) % 10_000
                ));
            }
        }
    }
    let ents = ids().map(|i| format!("({i}, {}, 'e{i}')", i % 3)).collect();
    let links = ids()
        .filter(|i| i % 5 != 0 && *i > 5)
        .map(|i| format!("({i}, {})", i - i % 5))
        .collect();
    let amounts = ids()
        .flat_map(|i| (1..=2).map(move |b| format!("({i}, {b}, {}.5, {})", i % 40, i % 2)))
        .collect();
    let members = ids()
        .flat_map(|i| {
            let first = i % 8 + 1;
            [(first, i), (first % 8 + 1, i + 1)]
                .into_iter()
                .map(move |(set, pos)| format!("({set}, {i}, {pos})"))
        })
        .collect();
    [
        ("entities", ents),
        ("val_int", ints),
        ("val_dec", decs),
        ("ent_link", links),
        ("amounts", amounts),
        ("members", members),
    ]
    .into_iter()
    .filter(|(_, rows)| !rows.is_empty())
    .map(|(table, rows)| format!("INSERT INTO {table} VALUES {}", join(rows)))
    .collect()
}
