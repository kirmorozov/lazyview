//! Every kind of statement a view's plan sends to its source, each with the values a flush binds to
//! it, for keys the caller chooses: the checklist the PostgreSQL statement tests run over (the
//! library test of every kind's text, and the live legs that PREPARE and execute each on
//! pg17/pg18/pg19, `tests/pgsrc_source_select.rs`). The statements are the production ones: the
//! plan's finished templates ([`crate::dialect::text::Template`]) filled by the production fillers
//! (`UnitChunk::filter_in`, `LookupRun`, `Derivation`, `Dedup::hop_sql`, `cascade::seed_sql_in`),
//! in the plan's family. Each value goes where its numbered parameter stands: `values[k]` is the
//! value of `$k+1` on PostgreSQL, and of the k-th `?` on the MySQL family.
//!
//! Test support only (`#[doc(hidden)]`): no production path calls it.

use mysql_async::Value;

use super::read::{plain_lookups, LookupRun};
use crate::access::{AccessPlan, Path};
use crate::accumulate::{KeySet, UnitChunk};
use crate::analyze::{Mode, ViewPlan};
use crate::catalog::is_integer_type;
use crate::datum::{Datum, Key};
use crate::exec::Dedup;
use crate::mv::{self, Layout};

/// One statement: its kind (the recorder's names: `full`, `build`, `refresh`, `chunk-units`,
/// `partial`, `units`, `keys`, `presence`, `lookup`, `combination`, `derive`, `hop`, `seed`), its
/// text and its values in bind order.
#[derive(Debug, Clone)]
pub struct Sample {
    pub kind: &'static str,
    pub sql: String,
    pub values: Vec<Value>,
}

fn sample(kind: &'static str, sql: String, values: Vec<Value>) -> Sample {
    Sample { kind, sql, values }
}

/// Every statement of `p` (read with `l`, its layout), with integer keys made of `ints`: a key of
/// `n` columns is `n` times one of them, an image of an alias is one of them in each of its image
/// columns. `Err`: a statement the plan's family cannot say, named (its text is the refusal).
pub fn samples(p: &ViewPlan, l: &Layout, ints: &[i64]) -> anyhow::Result<Vec<Sample>> {
    let mut out = Vec::new();
    if matches!(p.mode, Mode::Full(_)) {
        if let Some(sql) = p.full_select.clone() {
            out.push(sample("full", sql, Vec::new()));
        }
        return Ok(out);
    }
    let key = |n: usize, i: i64| -> Key { (0..n).map(|_| Datum::Int(i)).collect() };
    let keys = |n: usize| -> Vec<Key> { ints.iter().map(|&i| key(n, i)).collect() };
    let kinds = l.unit_kinds();
    out.push(sample("build", l.source_sql(None), Vec::new()));
    let n = p.unit_exprs.len();
    if n > 0 {
        let mut chunks = vec![UnitChunk::Keys(keys(n))];
        // An integer run (literals, no parameter) is what the keys of an integer unit column
        // become; a key of any other column never decodes to integers.
        let integer =
            |&(a, c): &(usize, usize)| is_integer_type(&p.aliases[a].table.columns[c].data_type);
        let reads = p.unit_refs.first();
        if n == 1 && reads.is_some_and(|r| !r.is_empty() && r.iter().all(integer)) {
            chunks.push(UnitChunk::Ints(ints.to_vec()));
        }
        for c in &chunks {
            let (f, values) = c.filter_in(p.family, &p.unit_exprs, &kinds, 1)?;
            out.push(sample("refresh", l.source_sql(Some(&f)), values));
            if mv::streamable(p, l).is_ok() {
                let (sql, values) = mv::chunk_units_sql(p, l, c)?;
                out.push(sample("chunk-units", sql, values));
            }
        }
    }
    for set in &p.partial.sets {
        let c = UnitChunk::partial(set.clone(), UnitChunk::Keys(keys(set.len())));
        let (f, values) = c.filter_in(p.family, &p.unit_exprs, &kinds, 1)?;
        out.push(sample("partial", l.source_sql(Some(&f)), values));
    }
    if let Ok((sql, _)) = mv::units_sql(p, l) {
        out.push(sample("units", sql, Vec::new()));
    }
    for k in &p.lineage {
        let c = UnitChunk::Keys(keys(k.exprs.len()));
        let (f, values) = c.filter_in(p.family, &k.exprs, &[], 1)?;
        out.push(sample("keys", p.key_lookup_sql(&f), values));
    }
    for x in &p.presence {
        let v = Datum::Int(ints.first().copied().unwrap_or_default());
        out.push(sample(
            "presence",
            p.key_lookup_sql(&x.holds(&v)),
            Vec::new(),
        ));
    }
    let plain: Vec<usize> = plain_lookups(p)
        .filter(|&a| {
            let t = &p.aliases[a];
            !t.image_cols.is_empty() && (t.semi.is_some() || t.pos.0 != usize::MAX)
        })
        .collect();
    let images: Vec<KeySet> = p
        .aliases
        .iter()
        .map(|t| keys(t.image_cols.len()).into_iter().collect())
        .collect();
    // Each table alone, then all of them at once.
    let mut sets: Vec<Vec<usize>> = plain.iter().map(|&a| vec![a]).collect();
    if plain.len() > 1 {
        sets.push(plain.clone());
    }
    for set in sets {
        let kind = if set.len() == 1 {
            "lookup"
        } else {
            "combination"
        };
        let parts: Vec<_> = set.iter().map(|&a| (a, &images[a], &[][..])).collect();
        for (sql, values) in LookupRun::new(p, &parts, usize::MAX)? {
            out.push(sample(kind, sql, values));
        }
    }
    for (site, d) in p.sql.derive.iter().enumerate() {
        let (Some(d), Some((t, _))) = (d, p.site(site)) else {
            continue;
        };
        let d = d.as_ref().map_err(|why| anyhow::anyhow!("derive: {why}"))?;
        let rows = keys(d.cols.len());
        out.push(sample(
            "derive",
            d.sql(rows.len()),
            d.params(t, rows.iter()),
        ));
    }
    for o in AccessPlan::of(p).occurrences {
        if let Path::Hop(hop) = o.path {
            let (sql, values) = Dedup::hop_sql(&hop, &keys(hop.partner.len()))?;
            out.push(sample("hop", sql, values));
        }
    }
    for c in &p.cascades {
        if let Some(sql) = crate::cascade::seed_sql_in(p.family, c)? {
            out.push(sample("seed", sql, Vec::new()));
        }
    }
    Ok(out)
}

/// The lookup of the changes `images` of table `alias`, as a flush sends it, and the statement main
/// sent before the join graph was re-rooted at the units (`SELECT DISTINCT` over the whole join),
/// which takes the same values: the oracle of the exactness tests. One chunk (`images` is small).
pub fn lookup_pair(
    p: &ViewPlan,
    alias: usize,
    images: &KeySet,
) -> anyhow::Result<(Sample, String)> {
    let parts = [(alias, images, &[][..])];
    let mut run = LookupRun::new(p, &parts, usize::MAX)?;
    let (sql, values) = run.next().ok_or_else(|| anyhow::anyhow!("no lookup"))?;
    anyhow::ensure!(run.next().is_none(), "one chunk expected");
    let reference = crate::analyze::follow::reference_sql(p, alias, images.len())?;
    Ok((sample("lookup", sql, values), reference))
}
