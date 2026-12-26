//! Interim old-unit resolution for views with several lookup tables that have no lineage key
//! (grouped views; select/join views whose lookup tables lack a primary key): remembered row
//! images. Replaced later by lineage through an internal intermediate table.
//!
//! A lookup replaces one table by the row images of its changed rows and joins them with the
//! *current* state of the other tables. An old row may only have joined old rows of other lookup
//! tables (a customer moved to a region that was deleted in the same transaction). Each of those
//! changes then finds nothing on its own, so every combination of lookup tables is looked up as
//! well, with all of them replaced by their images.
//!
//! The current state can be ahead of the binlog: a change committed after the last event read
//! is already visible to the lookups (the read-ahead window). So the partner change of an image
//! may only be read in a later flush, after the image was resolved against a state that no longer
//! had the partner's old row. Therefore the images of each flush are remembered together with the
//! server's binlog position read right after its lookups (`until`): every change visible to those
//! lookups is before it. Later flushes combine their new images with the remembered ones until the
//! binlog has been read past `until`; then every such change has been combined, and the entry is
//! dropped.
//!
//! Soundness: let an old row `R` of table X join an old row `S` of table Z, both changed since the
//! affected unit was last refreshed. If both images are new in the same flush, the combination
//! {X, Z} with both images finds the unit. If X's image is resolved first (flush k) and Z's change
//! was not visible then, flush k's lookup of X saw `S` and found the unit. If Z's change was
//! visible, it is before `until_k`, so it is read while X's image is still remembered, and the
//! combination of Z's new image with X's remembered one finds the unit. The same holds for more
//! tables. Cost: up to 2^n - 1 lookups for n changed lookup tables per flush, run one after the
//! other (never a rebuild instead, however many). The remembered sets pin the saved binlog
//! position (a restart re-reads them); they are dropped once the binlog is read past their
//! window, so they hold no more than the changes of that window.
//!
//! The version's hop answers live here too ([`HopAnswers`], #330): per link value of an alias
//! whose units its access plan reaches through a hop, the units that hop's chain gives it, kept
//! from one flush to the next so a repeat change of the same link values asks the source nothing.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use crate::access::{AccessPlan, Hop, Path};
use crate::accumulate::{KeySet, UnitSet};
use crate::analyze::ViewPlan;
use crate::binlog::Position;
use crate::catalog::TableRef;
use crate::datum::{Datum, Key};
use crate::dedup::Key as Id;

/// Remembered images of one view version, and its hop answers.
#[derive(Default)]
pub struct Lookback {
    held: Vec<Held>,
    /// `None` until the engine's own lookups first ask for them ([`Lookback::hop_answers`]); a
    /// lookback handed to a catch-up task has none ([`Lookback::drop_hops`]).
    hops: Option<Box<HopAnswers>>,
}

struct Held {
    /// Server binlog position right after the lookups: every change they could see is before it.
    until: Position,
    /// Replay position of the oldest change among the images.
    from: Position,
    /// Per alias.
    images: Vec<KeySet>,
}

/// The lookups to run for one flush (see [`Lookback::combinations`]).
pub struct Combinations {
    /// Per alias: its new images plus the remembered ones.
    pub all: Vec<KeySet>,
    /// The aliases with images, new or remembered.
    with: Vec<usize>,
    /// Bit `b`: `with[b]` has new images.
    fresh: u64,
}

impl Combinations {
    /// Alias sets to replace together, smallest first, each with at least one alias with new
    /// images (the others were looked up before), generated one at a time. A single alias is
    /// looked up with its new images only (remembered ones were looked up on their own when they
    /// were new); a set of several with `all` of each.
    pub fn sets(&self) -> impl Iterator<Item = Vec<usize>> + '_ {
        let n = self.with.len() as u32;
        (1..=n).flat_map(move |k| {
            (1u64..1u64 << n)
                .filter(move |m| m.count_ones() == k && m & self.fresh != 0)
                .map(move |m| {
                    (0..n as usize)
                        .filter(|b| m >> b & 1 == 1)
                        .map(|b| self.with[b])
                        .collect()
                })
        })
    }
}

impl Lookback {
    /// The combinations to look up for the new `images` (per alias) of the lookup tables
    /// `aliases`. Only those with at least one new image: the others were looked up before.
    pub fn combinations(&self, aliases: &[usize], images: &[KeySet]) -> Combinations {
        // Same-plan alias validity is the caller's invariant: every alias indexes `images`.
        debug_assert!(aliases.iter().all(|&a| a < images.len()));
        let n = images.len();
        let fresh = |a: usize| !images[a].is_empty();
        let mut all: Vec<KeySet> = vec![KeySet::default(); n];
        for &a in aliases {
            all[a].extend(images[a].iter().cloned());
            for h in &self.held {
                if let Some(s) = h.images.get(a) {
                    all[a].extend(s.iter().cloned());
                }
            }
        }
        let with: Vec<usize> = aliases
            .iter()
            .copied()
            .filter(|&a| !all[a].is_empty())
            .take(63)
            .collect();
        let fresh = with
            .iter()
            .enumerate()
            .filter(|(_, &a)| fresh(a))
            .fold(0u64, |m, (b, _)| m | 1 << b);
        Combinations { all, with, fresh }
    }

    /// Remembers the new `images` of `aliases`, looked up against a state in which every visible
    /// change is before `until`; `from` is the replay position of the oldest change among them.
    pub fn remember(
        &mut self,
        until: Position,
        from: Position,
        aliases: &[usize],
        images: &[KeySet],
    ) {
        // Same-plan alias validity is the caller's invariant: every alias indexes `images`.
        debug_assert!(aliases.iter().all(|&a| a < images.len()));
        let mut kept = vec![KeySet::default(); images.len()];
        for &a in aliases {
            kept[a] = images[a].clone();
        }
        if kept.iter().any(|s| !s.is_empty()) {
            self.held.push(Held {
                until,
                from,
                images: kept,
            });
        }
    }

    /// Forgets the entries whose read-ahead window the binlog has been read past (`read`): every
    /// change they could see has been combined with them.
    pub fn prune(&mut self, read: &Position) {
        self.held.retain(|h| h.until > *read);
    }

    /// Replay position of the oldest remembered change (the saved position must not pass it).
    pub fn floor(&self) -> Option<&Position> {
        self.held.iter().map(|h| &h.from).min()
    }

    pub fn key_count(&self) -> usize {
        self.held
            .iter()
            .map(|h| h.images.iter().map(HashSet::len).sum::<usize>())
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// Adds `other`'s entries (a new target joined the live version). The hop answers stay this
    /// version's own: `other`'s were kept for another feed.
    pub fn extend(&mut self, other: Lookback) {
        self.held.extend(other.held);
    }

    /// A row of a table a hop's chain reads (or of the parent of a cascade into one) reached this
    /// version: every answer kept so far may name the wrong units now. O(1), from the event's
    /// route (`RouteT::hops`); the answers are dropped at the next lookups that ask for them.
    pub(crate) fn chain_changed(&mut self) {
        if let Some(h) = self.hops.as_mut() {
            h.stale = true;
        }
    }

    /// Drops the hop answers: this lookback leaves the feed that marks them stale (a catch-up
    /// task's, or a route rebuild that may have changed who feeds it).
    pub(crate) fn drop_hops(&mut self) {
        self.hops = None;
    }

    /// The version's hop answers for `plan`, set up on first use and again when the plan changed,
    /// and emptied first when a chain changed since they were kept.
    pub(crate) fn hop_answers(&mut self, plan: &ViewPlan) -> &mut HopAnswers {
        if self.hops.as_ref().is_none_or(|h| h.plan != plan.hash) {
            self.hops = Some(Box::new(HopAnswers::new(plan)));
        }
        let h = self.hops.as_mut().expect("set above");
        if std::mem::take(&mut h.stale) {
            h.clear();
        }
        h
    }
}

/// One cached unit id. Tuple payloads are shared with the `UnitSet` that serves them; integer
/// ids stay inline and allocate nothing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum SharedId {
    Int(u64),
    Tuple(Arc<[Datum]>),
}

impl SharedId {
    fn from_id(id: Id) -> SharedId {
        match id {
            Id::Int(v) => Self::Int(v),
            Id::Tuple(key) => Self::Tuple(Arc::from(key)),
        }
    }
}

/// The result of projecting one image's link and looking up its kept answer.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HopServe<'a> {
    Hit(&'a [SharedId]),
    Miss,
    NoLink,
}

/// The hop of an alias whose changed rows the version's lookups resolve from kept answers.
struct HopUse {
    hop: Hop,
    /// Where each link column sits in the alias's images (`AliasPlan::image_cols` order).
    at: Box<[usize]>,
}

type AnswerMap = HashMap<Key, Vec<SharedId>, foldhash::fast::RandomState>;

/// The hop answers of one view version (#330). The access plan names, for an alias that is
/// neither a unit nor a partial unit of its own, the hop its units come through: the link columns
/// of the alias, and a statement over the chain tables alone that gives the units each link value
/// reaches ([`crate::access::Hop`], the same answers the dedup core keeps). They depend on the
/// chain's rows only, so an answer is good until a row of a chain table changes — the version's
/// routes say so per event ([`Lookback::chain_changed`]) — and every answer is dropped then.
///
/// Used where the lookups would otherwise ask the source for the alias's images: the current
/// rows of a lineage alias (its old rows still come from the materialized table), and the images
/// of the plan's only plain lookup alias. A hop that reaches part of the unit, a plan of another
/// family than MySQL's (the hop statement is that family's text) and several plain aliases (their
/// combinations need the images themselves) keep the statements they had.
///
/// Memory: one process-wide pot ([`set_hop_budget`]), first come: past it nothing more is kept
/// (the answers just read are still used), and what a version keeps goes back to the pot when its
/// answers are dropped.
pub(crate) struct HopAnswers {
    /// The plan hash the uses below were compiled for.
    plan: String,
    /// Per alias of the plan.
    uses: Vec<Option<HopUse>>,
    /// Per alias, link -> the shared ids answered for it.
    cache: Vec<AnswerMap>,
    hop_bytes: Vec<usize>,
    entries: usize,
    bytes: usize,
    #[cfg(test)]
    peak_bytes: usize,
    #[cfg(test)]
    cache_writes: usize,
    /// What this version charged to the pot ([`hop_held_gauge`]).
    held: u64,
    /// A chain changed since the answers were kept.
    stale: bool,
}

impl HopAnswers {
    fn new(plan: &ViewPlan) -> HopAnswers {
        let uses: Vec<Option<HopUse>> = hop_uses(plan)
            .into_iter()
            .map(|u| u.map(|(hop, at)| HopUse { hop, at }))
            .collect();
        let n = uses.len();
        HopAnswers {
            plan: plan.hash.clone(),
            uses,
            cache: (0..n).map(|_| HashMap::default()).collect(),
            hop_bytes: vec![0; n],
            entries: 0,
            bytes: 0,
            #[cfg(test)]
            peak_bytes: 0,
            #[cfg(test)]
            cache_writes: 0,
            held: 0,
            stale: false,
        }
    }

    /// The hop `alias`'s changed rows are resolved through, if its answers are kept.
    pub(crate) fn hop(&self, alias: usize) -> Option<&Hop> {
        self.uses.get(alias)?.as_ref().map(|u| &u.hop)
    }

    /// Projects `image`'s link into the reused `link` buffer and borrows its kept answer.
    /// `Miss` asks for that link; `NoLink` is the plan's fallback case. No id is cloned here.
    pub(crate) fn serve<'a>(
        &'a self,
        alias: usize,
        image: &[Datum],
        link: &mut Vec<Datum>,
    ) -> HopServe<'a> {
        let Some(u) = self.uses.get(alias).and_then(Option::as_ref) else {
            return HopServe::NoLink;
        };
        link.clear();
        for &i in u.at.iter() {
            let Some(d) = image.get(i) else {
                return HopServe::NoLink;
            };
            link.push(d.clone());
        }
        match self.cache[alias].get(link.as_slice()) {
            Some(ids) => HopServe::Hit(ids),
            None => HopServe::Miss,
        }
    }

    /// Starts one bounded statement fill. The link index and started flags are at most
    /// `query_chunk`; no returned-row collection is made.
    pub(crate) fn fill<'a>(&'a mut self, alias: usize, links: &'a [Key]) -> HopFill<'a> {
        assert!(
            alias < self.cache.len(),
            "hop alias {alias} is out of range"
        );
        HopFill::new(self, alias, links)
    }

    /// Every kept answer goes.
    fn clear(&mut self) {
        for map in &mut self.cache {
            map.clear();
        }
        self.hop_bytes.fill(0);
        self.entries = 0;
        self.bytes = 0;
        self.settle();
    }

    /// Brings the pot to what the cache holds now (once per statement or clear, never per link).
    fn settle(&mut self) {
        debug_assert_eq!(
            self.entries,
            self.cache.iter().map(HashMap::len).sum::<usize>()
        );
        for (alias, map) in self.cache.iter().enumerate() {
            let bytes = map
                .iter()
                .map(|(link, ids)| shared_entry_bytes(link, ids))
                .sum::<usize>();
            debug_assert_eq!(self.hop_bytes[alias], bytes);
        }
        debug_assert_eq!(self.bytes, self.hop_bytes.iter().sum::<usize>());
        let now = self.bytes as u64;
        let gauge = hop_held_gauge();
        if now > self.held {
            gauge.charge(now - self.held);
        } else {
            gauge.release(self.held - now);
        }
        self.held = now;
    }

    /// The signed byte delta of one row's first or subsequent cache insertion.
    fn row_cost(&self, alias: usize, link: &Key, first: bool) -> Option<i64> {
        let map = &self.cache[alias];
        if first {
            let old = map.get(link).map_or(0, |ids| shared_entry_bytes(link, ids));
            Some((48 + 40 * link.len() + 24) as i64 - old as i64)
        } else {
            map.get(link)?;
            Some(24)
        }
    }

    /// The signed byte delta of caching an empty answer for `link`.
    fn empty_cost(&self, alias: usize, link: &Key) -> i64 {
        let old = self.cache[alias]
            .get(link)
            .map_or(0, |ids| shared_entry_bytes(link, ids));
        (48 + 40 * link.len()) as i64 - old as i64
    }

    /// Checks the process pot including this cache's un-settled row insertions.
    fn can_cache(&self, gauge: &crate::metrics::HeldGauge, cost: i64) -> bool {
        let other = gauge.held().saturating_sub(self.held) as i128;
        let projected = other + self.bytes as i128 + cost as i128;
        projected <= HOP_BUDGET.load(Ordering::Relaxed) as i128
    }

    fn adjust_bytes(&mut self, alias: usize, old: usize, new: usize) {
        if new >= old {
            let delta = new - old;
            self.bytes += delta;
            self.hop_bytes[alias] += delta;
        } else {
            let delta = old - new;
            self.bytes -= delta;
            self.hop_bytes[alias] -= delta;
        }
        #[cfg(test)]
        {
            self.peak_bytes = self.peak_bytes.max(self.bytes);
        }
    }

    /// Replaces or creates one complete/partial entry, accounting for its old bytes first.
    fn put_entry(&mut self, alias: usize, link: Key, ids: Vec<SharedId>) {
        let (old, new, vacant) = {
            let map = &mut self.cache[alias];
            match map.entry(link) {
                std::collections::hash_map::Entry::Occupied(mut e) => {
                    let old = shared_entry_bytes(e.key(), e.get());
                    let new = shared_entry_bytes(e.key(), &ids);
                    e.insert(ids);
                    (old, new, false)
                }
                std::collections::hash_map::Entry::Vacant(e) => {
                    let new = shared_entry_bytes(e.key(), &ids);
                    e.insert(ids);
                    (0, new, true)
                }
            }
        };
        if vacant {
            self.entries += 1;
        }
        #[cfg(test)]
        {
            self.cache_writes += 1;
        }
        self.adjust_bytes(alias, old, new);
    }

    /// Appends one id to an entry started earlier in this fill.
    fn append_entry(&mut self, alias: usize, link: &Key, id: SharedId) {
        #[cfg(test)]
        {
            self.cache_writes += 1;
        }
        let (old, new) = {
            let ids = self.cache[alias]
                .get_mut(link)
                .expect("a started hop answer has an entry");
            let old = shared_entry_bytes(link, ids);
            ids.push(id);
            let new = shared_entry_bytes(link, ids);
            (old, new)
        };
        self.adjust_bytes(alias, old, new);
    }

    fn remove_entry(&mut self, alias: usize, link: &Key) {
        let Some(ids) = self.cache[alias].remove(link) else {
            return;
        };
        let bytes = shared_entry_bytes(link, &ids);
        self.entries -= 1;
        self.bytes -= bytes;
        self.hop_bytes[alias] -= bytes;
    }
}

impl Drop for HopAnswers {
    fn drop(&mut self) {
        hop_held_gauge().release(self.held);
    }
}

/// One statement's row-by-row cache fill. A budget refusal during rows makes the chunk
/// incomplete, so `finish` discards every partial entry rather than serving a partial answer.
pub(crate) struct HopFill<'a> {
    answers: &'a mut HopAnswers,
    links: &'a [Key],
    alias: usize,
    at: HashMap<Key, usize>,
    started: Vec<bool>,
    caching: bool,
    incomplete: bool,
    invalid: bool,
}

impl<'a> HopFill<'a> {
    fn new(answers: &'a mut HopAnswers, alias: usize, links: &'a [Key]) -> Self {
        let gauge = hop_held_gauge();
        let caching = gauge.held() < HOP_BUDGET.load(Ordering::Relaxed);
        if !caching {
            gauge.decide_n(1);
        }
        let mut at = HashMap::default();
        for (i, link) in links.iter().enumerate() {
            at.entry(link.clone()).or_insert(i);
        }
        Self {
            answers,
            links,
            alias,
            at,
            started: vec![false; links.len()],
            caching,
            incomplete: false,
            invalid: false,
        }
    }

    /// Uses one streamed row for the current units and, while the pot allows it, for the cache.
    pub(crate) fn row(&mut self, link: Key, id: Id, units: &mut UnitSet) {
        let Some(&i) = self.at.get(&link) else {
            self.invalid = true;
            self.caching = false;
            units.insert_id(id);
            return;
        };
        if self.invalid || !self.caching {
            units.insert_id(id);
            return;
        }
        let first = !self.started[i];
        let Some(cost) = self.answers.row_cost(self.alias, &link, first) else {
            self.invalid = true;
            self.caching = false;
            units.insert_id(id);
            return;
        };
        let gauge = hop_held_gauge();
        if !self.answers.can_cache(gauge, cost) {
            self.caching = false;
            self.incomplete = true;
            gauge.decide_n(1);
            units.insert_id(id);
            return;
        }
        let shared = SharedId::from_id(id);
        add_shared_ids(units, std::slice::from_ref(&shared));
        if first {
            self.answers.put_entry(self.alias, link, vec![shared]);
            self.started[i] = true;
        } else {
            self.answers.append_entry(self.alias, &link, shared);
        }
    }

    /// Abandons a fill whose source read failed, dropping every partial entry and settling the pot.
    pub(crate) fn abort(mut self) {
        self.invalid = true;
        self.finish();
    }

    /// Completes empty answers within the pot, or drops a partial/invalid chunk. The gauge is
    /// settled once here, as before; every individual mutation was budget-checked before it ran.
    pub(crate) fn finish(mut self) {
        if self.invalid || self.incomplete {
            for (i, link) in self.links.iter().enumerate() {
                if self.started[i] {
                    self.answers.remove_entry(self.alias, link);
                }
            }
            self.answers.settle();
            return;
        }
        if self.caching {
            let gauge = hop_held_gauge();
            for i in 0..self.links.len() {
                if self.started[i] {
                    continue;
                }
                let cost = self.answers.empty_cost(self.alias, &self.links[i]);
                if !self.answers.can_cache(gauge, cost) {
                    self.caching = false;
                    gauge.decide_n(1);
                    break;
                }
                self.answers
                    .put_entry(self.alias, self.links[i].clone(), Vec::new());
            }
        }
        self.answers.settle();
    }
}

fn shared_entry_bytes(link: &[Datum], ids: &[SharedId]) -> usize {
    48 + 40 * link.len() + 24 * ids.len()
}

/// Adds a borrowed cached answer to the output set. Tuple payloads are shared, not cloned.
pub(crate) fn add_shared_ids(units: &mut UnitSet, ids: &[SharedId]) {
    for id in ids {
        match id {
            SharedId::Int(v) => {
                units.ints.insert(*v);
            }
            SharedId::Tuple(key) => {
                units.insert_shared(key.clone());
            }
        }
    }
}

/// Per alias of `plan`, the hop whose answers resolve its changed rows and where its link
/// columns sit in its images (see [`HopAnswers`] for which aliases get one).
fn hop_uses(plan: &ViewPlan) -> Vec<Option<(Hop, Box<[usize]>)>> {
    let access = AccessPlan::of(plan);
    if plan.family != crate::dialect::Family::Mysql
        || access.occurrences.len() != plan.aliases.len()
    {
        return Vec::new();
    }
    let plain = |a: usize| {
        plan.aliases[a].direct_unit.is_none()
            && plan.lineage_of(a).is_none()
            && plan.partial_of(a).is_none()
    };
    let lone_plain = (0..plan.aliases.len()).filter(|&a| plain(a)).count() == 1;
    access
        .occurrences
        .iter()
        .enumerate()
        .map(|(a, o)| {
            let Path::Hop(hop) = &o.path else {
                return None;
            };
            // The answers are whole units (`exec::Dedup::add_answers`' rule for a hop that
            // reaches every unit part); a partial one names a partial set these lookups do not fill.
            if hop.positions.len() != plan.unit_exprs.len() {
                return None;
            }
            if !(plan.lineage_of(a).is_some() || (lone_plain && plain(a))) {
                return None;
            }
            let image_cols = &plan.aliases[a].image_cols;
            let at = hop
                .link_cols
                .iter()
                .map(|c| image_cols.iter().position(|x| x == c))
                .collect::<Option<Box<[usize]>>>()?;
            Some((hop.clone(), at))
        })
        .collect()
}

/// The tables whose rows change what a kept hop answer of `plan` names: the tables of the chains
/// of the hops [`HopAnswers`] keeps answers for, and the parents of the cascades into them (a
/// cascaded row change never reaches the binlog itself). Empty when no answer is kept. Asked once
/// per route rebuild, so each route of these tables carries the mark (`RouteT::hops`).
pub(crate) fn hop_chain_tables(plan: &ViewPlan) -> HashSet<TableRef> {
    let mut tables: HashSet<TableRef> = HashSet::new();
    for (hop, _) in hop_uses(plan).into_iter().flatten() {
        for &a in &hop.aliases {
            let t = &plan.aliases[a].table;
            tables.insert((t.schema.clone(), t.name.clone()));
        }
    }
    loop {
        let before = tables.len();
        for c in &plan.cascades {
            if tables.contains(&c.child) {
                tables.insert((c.parent.schema.clone(), c.parent.name.clone()));
            }
        }
        if tables.len() == before {
            return tables;
        }
    }
}

/// The hop answers' byte budget (`Config::mem.hop_hold_bytes`), one number for the process like
/// the cascade cache's: set once at engine startup. Zero (no engine started) keeps nothing.
static HOP_BUDGET: AtomicU64 = AtomicU64::new(0);

/// Installs the hop answers' budget and publishes it on the `hop` gauge.
pub(crate) fn set_hop_budget(bytes: u64) {
    HOP_BUDGET.store(bytes, Ordering::Relaxed);
    hop_held_gauge().set_budget(bytes);
}

/// The kind of the hop answers in the shared held-bytes gauge ([`crate::metrics::HeldGauge`]):
/// `/metrics` shows `lazyview_bytes_held{kind="hop"}` and its budget and decisions.
pub(crate) const HOP_HELD_KIND: &str = "hop";

/// The process's `hop` gauge, registered on first use and cached, as the `cascade` one is.
fn hop_held_gauge() -> &'static crate::metrics::HeldGauge {
    static GAUGE: OnceLock<&'static crate::metrics::HeldGauge> = OnceLock::new();
    GAUGE.get_or_init(|| crate::metrics::held_gauge(HOP_HELD_KIND))
}

#[cfg(test)]
mod tests {
    use super::*;

    static HOP_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn pos(p: u64) -> Position {
        Position {
            file: "binlog.000001".into(),
            pos: p,
        }
    }

    fn imgs(sets: &[&[i64]]) -> Vec<KeySet> {
        sets.iter()
            .map(|s| {
                s.iter()
                    .map(|&i| vec![Datum::Int(i)].into_boxed_slice())
                    .collect()
            })
            .collect()
    }

    #[test]
    fn combines_new_with_remembered_images_until_read_past() {
        let mut lb = Lookback::default();
        // Flush k: alias 1 changed (alias 0 has a direct unit, alias 2 had no change).
        let k = imgs(&[&[], &[10], &[]]);
        let c = lb.combinations(&[1, 2], &k);
        assert_eq!(c.sets().collect::<Vec<_>>(), vec![vec![1]]);
        lb.remember(pos(500), pos(100), &[1, 2], &k);
        assert_eq!((lb.floor(), lb.key_count()), (Some(&pos(100)), 1));
        // Flush m: alias 2 changed; its partner's old image is remembered.
        lb.prune(&pos(300));
        let m = imgs(&[&[], &[], &[20]]);
        let c = lb.combinations(&[1, 2], &m);
        assert_eq!(c.sets().collect::<Vec<_>>(), vec![vec![2], vec![1, 2]]);
        assert_eq!(c.all[1].len(), 1);
        lb.remember(pos(900), pos(300), &[1, 2], &m);
        // Read past flush k's window: its entry is dropped, flush m's kept.
        lb.prune(&pos(500));
        assert_eq!((lb.floor(), lb.key_count()), (Some(&pos(300)), 1));
        lb.prune(&pos(900));
        assert!(lb.is_empty() && lb.floor().is_none());
    }

    /// Every combination holds a table with new images, smallest first; however many tables
    /// changed together, all of them are generated (never given up).
    #[test]
    fn combinations_need_a_new_image_and_are_all_generated() {
        let lb = Lookback::default();
        let three = imgs(&[&[1], &[2], &[3]]);
        let sets: Vec<Vec<usize>> = lb.combinations(&[0, 1, 2], &three).sets().collect();
        assert_eq!(sets.len(), 7);
        assert_eq!(sets.last().unwrap(), &vec![0, 1, 2]);
        assert!(sets.windows(2).all(|w| w[0].len() <= w[1].len()));
        let none = imgs(&[&[], &[]]);
        assert_eq!(lb.combinations(&[0, 1], &none).sets().count(), 0);
        let many: Vec<KeySet> = (0..9).map(|i| imgs(&[&[i]]).remove(0)).collect();
        let c = lb.combinations(&(0..9).collect::<Vec<_>>(), &many);
        assert_eq!(c.sets().count(), (1 << 9) - 1);
        // Remembered images only: combined with a new one, never alone.
        let mut lb = Lookback::default();
        lb.remember(pos(900), pos(100), &[0, 1], &imgs(&[&[1], &[2]]));
        let c = lb.combinations(&[0, 1, 2], &imgs(&[&[], &[], &[3]]));
        assert_eq!(
            c.sets().collect::<Vec<_>>(),
            vec![vec![2], vec![0, 2], vec![1, 2], vec![0, 1, 2]]
        );
    }

    /// An item's own value and its parent's: `pv` reaches the unit `i.id` only through the hop
    /// `pv.item_id = l.parent_id`, `l.child_id = i.id` (the gate view of `tests/dedup.rs`).
    const HOP_VIEW: &str = "SELECT i.id, v.val, pv.val AS parent_val FROM items i \
         JOIN item_values v ON v.item_id = i.id AND v.key_id = 99 AND v.scope_id = 0 \
         JOIN item_links l ON l.child_id = i.id \
         JOIN item_values pv ON pv.item_id = l.parent_id AND pv.key_id = 99 AND pv.scope_id = 0";

    fn key(v: &[i64]) -> Key {
        v.iter().map(|&i| Datum::Int(i)).collect()
    }

    fn serve<'a>(
        h: &'a HopAnswers,
        alias: usize,
        image: &[Datum],
        link: &mut Vec<Datum>,
        units: &mut UnitSet,
    ) -> HopServe<'a> {
        let result = h.serve(alias, image, link);
        if let HopServe::Hit(ids) = &result {
            add_shared_ids(units, ids);
        }
        result
    }

    /// #330: the hop alias's answers are kept, served to the next change, dropped once a chain
    /// table changed, charged to the process's pot while kept, and not kept past it.
    #[test]
    fn hop_answers_are_kept_until_a_chain_changes() {
        let _guard = HOP_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let plan = crate::dedup::testkit::plan(HOP_VIEW);
        let pv = plan.aliases.iter().position(|a| a.name == "pv").unwrap();
        assert!(
            plan.lineage_of(pv).is_some(),
            "the hop alias has a lineage key"
        );
        let mut chain: Vec<String> = hop_chain_tables(&plan).into_iter().map(|t| t.1).collect();
        chain.sort();
        assert_eq!(chain, ["item_links", "items"]);

        set_hop_budget(1 << 20);
        let gauge = hop_held_gauge();
        let held0 = gauge.held();
        let mut lb = Lookback::default();
        let h = lb.hop_answers(&plan);
        for a in 0..plan.aliases.len() {
            assert_eq!(h.hop(a).is_some(), a == pv, "alias {a}");
        }
        // An image of `pv` is its primary key (item_id, key_id, scope_id); the link is item_id.
        let image = key(&[7, 99, 0]);
        let (mut link, mut units) = (Vec::new(), UnitSet::default());
        assert_eq!(serve(h, pv, &image, &mut link, &mut units), HopServe::Miss);
        assert_eq!(link, [Datum::Int(7)]);
        // The statement for links 7 and 8: 7 reaches units 70 and 71, 8 none.
        let links = [key(&[7]), key(&[8])];
        let pairs = |ids: &[i64]| -> Vec<(Key, Id)> {
            ids.iter()
                .map(|&u| (key(&[7]), Id::from_parts(key(&[u]))))
                .collect()
        };
        {
            let mut fill = h.fill(pv, &links);
            for (link, id) in pairs(&[70, 71]) {
                fill.row(link, id, &mut units);
            }
            fill.finish();
        }
        assert_eq!(units.len(), 2);
        assert!(gauge.held() > held0, "kept answers are charged to the pot");
        let mut again = UnitSet::default();
        assert!(matches!(
            serve(h, pv, &image, &mut link, &mut again),
            HopServe::Hit(_)
        ));
        assert_eq!(again.len(), 2);
        assert!(
            matches!(
                serve(h, pv, &key(&[8, 99, 0]), &mut link, &mut again),
                HopServe::Hit(_)
            ),
            "an empty answer is kept too"
        );
        assert_eq!(again.len(), 2);

        // A chain table's row: the next lookups find nothing kept, and the pot has its bytes back.
        lb.chain_changed();
        let h = lb.hop_answers(&plan);
        assert_eq!(gauge.held(), held0);
        let mut none = UnitSet::default();
        assert_eq!(serve(h, pv, &image, &mut link, &mut none), HopServe::Miss);

        // A full pot keeps nothing more and counts the decision; the answer is still used.
        set_hop_budget(0);
        let decided = gauge.decisions();
        let mut used = UnitSet::default();
        {
            let mut fill = h.fill(pv, &links[..1]);
            for (link, id) in pairs(&[70]) {
                fill.row(link, id, &mut used);
            }
            fill.finish();
        }
        assert_eq!((used.len(), gauge.decisions() - decided), (1, 1));
        assert_eq!(serve(h, pv, &image, &mut link, &mut none), HopServe::Miss);

        // What a version keeps goes back to the pot with its answers.
        set_hop_budget(1 << 20);
        {
            let mut fill = h.fill(pv, &links[..1]);
            for (link, id) in pairs(&[70]) {
                fill.row(link, id, &mut used);
            }
            fill.finish();
        }
        assert!(gauge.held() > held0);
        lb.drop_hops();
        assert_eq!(gauge.held(), held0);
    }

    #[test]
    fn hop_cache_shares_tuple_payloads() {
        let _guard = HOP_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_hop_budget(1 << 20);
        let plan = crate::dedup::testkit::plan(HOP_VIEW);
        let pv = plan.aliases.iter().position(|a| a.name == "pv").unwrap();
        let mut lb = Lookback::default();
        let h = lb.hop_answers(&plan);
        let links = [key(&[7])];
        let mut units = UnitSet::default();
        {
            let mut fill = h.fill(pv, &links);
            fill.row(links[0].clone(), Id::from_parts(key(&[70, 71])), &mut units);
            fill.finish();
        }
        assert_eq!(units.len(), 1);

        let image = key(&[7, 99, 0]);
        let mut link = Vec::new();
        let mut again = UnitSet::default();
        let HopServe::Hit(ids) = h.serve(pv, &image, &mut link) else {
            panic!("the filled answer was not served");
        };
        let SharedId::Tuple(cached) = &ids[0] else {
            panic!("the fixture needs a tuple id");
        };
        let ptr = std::sync::Arc::as_ptr(cached);
        add_shared_ids(&mut again, ids);
        assert!(again.contains(&key(&[70, 71])));
        assert!(again.keys.iter().any(|key| {
            match key {
                crate::accumulate::UnitKey::Shared(shared) => {
                    std::ptr::addr_eq(std::sync::Arc::as_ptr(shared), ptr)
                }
                _ => false,
            }
        }));
    }

    #[test]
    fn hop_cache_budget_is_checked_before_each_row() {
        let _guard = HOP_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let plan = crate::dedup::testkit::plan(HOP_VIEW);
        let pv = plan.aliases.iter().position(|a| a.name == "pv").unwrap();
        let gauge = hop_held_gauge();
        for n in [1_000usize, 10_000] {
            let mut lb = Lookback::default();
            let h = lb.hop_answers(&plan);
            let held0 = gauge.held();
            let links = [key(&[7])];
            let first_bytes = 48 + 40 * links[0].len() + 24;
            set_hop_budget(held0 + first_bytes as u64);
            let decided = gauge.decisions();
            let mut units = UnitSet::default();
            {
                let mut fill = h.fill(pv, &links);
                for i in 0..n {
                    // The first entry exactly fills the pot; every later append is refused before it runs.
                    fill.row(
                        links[0].clone(),
                        Id::from_parts(key(&[70 + i as i64])),
                        &mut units,
                    );
                }
                fill.finish();
            }
            assert_eq!(
                units.len(),
                n,
                "every streamed row still answers the refresh"
            );
            assert_eq!(h.peak_bytes, first_bytes);
            assert_eq!(h.cache_writes, 1, "only the first row was cached at {n}");
            assert!(held0 + h.peak_bytes as u64 <= HOP_BUDGET.load(Ordering::Relaxed));
            assert_eq!(h.bytes, 0, "the incomplete answer is not cached");
            assert_eq!(gauge.held(), held0);
            assert_eq!(gauge.decisions() - decided, 1);
            let image = key(&[7, 99, 0]);
            let mut link = Vec::new();
            let mut none = UnitSet::default();
            assert_eq!(serve(h, pv, &image, &mut link, &mut none), HopServe::Miss);
            println!(
                "rows={n}: cache writes={}, peak={}, budget={}",
                h.cache_writes, h.peak_bytes, first_bytes
            );
        }
    }
}
