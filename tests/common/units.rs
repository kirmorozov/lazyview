use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};

use super::{exec, Db};

/// The analyzer's plan of a named view definition against the live schema.
pub async fn plan_of(db: &Db, name: &str, select: &str) -> Result<lazyview::analyze::ViewPlan> {
    plan_definition(db, &format!("CREATE VIEW {name} AS {select}")).await
}

/// The analyzer's plan of an already spelled view definition against the live schema.
pub async fn plan_definition(db: &Db, definition: &str) -> Result<lazyview::analyze::ViewPlan> {
    let d = lazyview::analyze::parse_definition(definition)?;
    let mut c = db.conn().await?;
    let mut cat = lazyview::catalog::Catalog::default();
    let mut tables: HashMap<lazyview::catalog::TableRef, Arc<lazyview::catalog::TableInfo>> =
        HashMap::new();
    let mut queue: Vec<(lazyview::catalog::TableRef, usize)> =
        lazyview::analyzer::referenced_tables(&d.query, &db.name)
            .into_iter()
            .map(|t| (t, 0))
            .collect();
    let mariadb = db.flavor.contains("mariadb");
    while let Some((t, depth)) = queue.pop() {
        if tables.contains_key(&t) || depth > 8 {
            continue;
        }
        if let Some(info) = cat.get(&mut c, &t.0, &t.1, mariadb).await? {
            queue.extend(info.cascades.iter().map(|f| (f.parent.clone(), depth + 1)));
            tables.insert(t, info);
        }
    }
    c.disconnect().await.ok();
    lazyview::analyzer::plan(&d, &db.name, &tables).context("analyzer plan")
}

/// `units` parents of `per` child rows each, with ids from 1.
pub async fn seed_units(c: &mut mysql_async::Conn, units: usize, per: usize) -> Result<()> {
    let mut vals: Vec<String> = Vec::new();
    for id in 1..=units {
        vals.push(format!("({id}, {})", id % 7));
    }
    exec(
        c,
        &format!("INSERT INTO entities VALUES {}", vals.join(",")),
    )
    .await?;
    vals.clear();
    let mut n = 0usize;
    for id in 1..=units * per {
        vals.push(format!("({id}, {}, {id})", (id - 1) / per + 1));
        n += 1;
        if n.is_multiple_of(500) || n == units * per {
            exec(c, &format!("INSERT INTO links VALUES {}", vals.join(","))).await?;
            vals.clear();
        }
    }
    Ok(())
}
