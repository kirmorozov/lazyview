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

use std::collections::{HashMap, HashSet};

use crate::access::{AccessPlan, Hop, Path};
use crate::accumulate::{KeySet, UnitSet};
use crate::analyze::ViewPlan;
use crate::binlog::Position;
use crate::catalog::TableRef;
use crate::datum::Key;

const MAX_HOP_CACHE_ENTRIES: usize = 1_000_000;
const MAX_HOP_CACHE_BYTES: usize = 64 * 1024 * 1024;

struct HopAnswer {
    units: UnitSet,
    bytes: usize,
}

#[derive(Default)]
struct HopCache {
    initialized: bool,
    plan_hash: String,
    hops: HashMap<usize, Hop>,
    /// A chain table and the hop aliases whose answers it can invalidate.
    invalidators: HashMap<TableRef, Vec<usize>>,
    /// Per hop alias, the answer of each link value, including an empty answer.
    entries: HashMap<usize, HashMap<Key, HopAnswer>>,
    alias_bytes: HashMap<usize, usize>,
    bytes: usize,
    count: usize,
}

impl HopCache {
    fn clear_entries(&mut self) {
        self.entries.clear();
        self.alias_bytes.clear();
        self.bytes = 0;
        self.count = 0;
    }

    fn clear_alias(&mut self, alias: usize) {
        if let Some(entries) = self.entries.remove(&alias) {
            self.count -= entries.len();
        }
        if let Some(bytes) = self.alias_bytes.remove(&alias) {
            self.bytes -= bytes;
        }
    }

    fn reset(&mut self, plan: &ViewPlan) {
        self.clear_entries();
        self.initialized = true;
        self.plan_hash = plan.hash.clone();
        self.hops.clear();
        self.invalidators.clear();
        let access = AccessPlan::of(plan);
        for (alias, occurrence) in access.occurrences.iter().enumerate() {
            let Path::Hop(hop) = &occurrence.path else {
                continue;
            };
            self.hops.insert(alias, hop.clone());
            for &chain in &hop.aliases {
                let Some(a) = plan.aliases.get(chain) else {
                    continue;
                };
                let table = (a.table.schema.clone(), a.table.name.clone());
                let aliases = self.invalidators.entry(table).or_default();
                if !aliases.contains(&alias) {
                    aliases.push(alias);
                }
            }
        }
    }

    fn insert(&mut self, alias: usize, link: Key, units: UnitSet) {
        let bytes = hop_answer_bytes(&link, &units);
        // An answer too large for the byte bound is used now, but never retained.
        if bytes > MAX_HOP_CACHE_BYTES {
            return;
        }
        let previous = self
            .entries
            .entry(alias)
            .or_default()
            .insert(link, HopAnswer { units, bytes });
        let old_bytes = previous.as_ref().map_or(0, |a| a.bytes);
        if previous.is_none() {
            self.count += 1;
        }
        self.bytes -= old_bytes;
        self.bytes += bytes;
        let alias_bytes = self.alias_bytes.entry(alias).or_default();
        *alias_bytes -= old_bytes;
        *alias_bytes += bytes;
        if self.count > MAX_HOP_CACHE_ENTRIES || self.bytes > MAX_HOP_CACHE_BYTES {
            // A miss is always safe; dropping the whole cache is the bound's answer.
            self.clear_entries();
        }
    }
}

fn hop_answer_bytes(link: &Key, units: &UnitSet) -> usize {
    48 + 40 * link.len()
        + 16 * units.ints.len() as usize
        + units.keys.iter().map(|k| 32 + 40 * k.len()).sum::<usize>()
}

/// Remembered images of one view version.
#[derive(Default)]
pub struct Lookback {
    held: Vec<Held>,
    hop: HopCache,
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
    /// The hop plan of `alias`, initializing its chain invalidation map once per plan.
    pub(crate) fn prepare_hop(&mut self, plan: &ViewPlan, alias: usize) -> Option<Hop> {
        if !self.hop.initialized || self.hop.plan_hash != plan.hash {
            self.hop.reset(plan);
        }
        self.hop.hops.get(&alias).cloned()
    }

    /// A row of `table` changed: answers of hops whose chain reads it are no longer trusted.
    pub(crate) fn note_table_change(&mut self, table: &TableRef) {
        let aliases = self.hop.invalidators.get(table).cloned();
        if let Some(aliases) = aliases {
            for alias in aliases {
                self.hop.clear_alias(alias);
            }
        }
    }

    pub(crate) fn hop_get(&self, alias: usize, link: &Key) -> Option<&UnitSet> {
        self.hop
            .entries
            .get(&alias)?
            .get(link)
            .map(|answer| &answer.units)
    }

    pub(crate) fn insert_hop(&mut self, alias: usize, link: Key, units: UnitSet) {
        self.hop.insert(alias, link, units);
    }

    /// Drops only the answer cache; the lookback images keep their existing lifetime.
    pub(crate) fn clear_hop_cache(&mut self) {
        self.hop.clear_entries();
    }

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

    /// Adds `other`'s entries (a new target joined the live version).
    pub fn extend(&mut self, other: Lookback) {
        self.held.extend(other.held);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datum::Datum;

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

    #[test]
    fn hop_answers_survive_occurrence_changes_but_not_chain_changes() {
        let plan = crate::dedup::testkit::plan(
            "SELECT i.id, l.child_id FROM items i JOIN item_links l ON l.parent_id = i.kind_id",
        );
        let access = AccessPlan::of(&plan);
        let alias = access
            .occurrences
            .iter()
            .position(|o| matches!(o.path, Path::Hop(_)))
            .expect("the fixture has a hop");
        let mut lb = Lookback::default();
        assert!(lb.prepare_hop(&plan, alias).is_some());
        let link: Key = vec![Datum::Int(7)].into_boxed_slice();
        let mut units = UnitSet::default();
        units.insert_int(9);
        lb.insert_hop(alias, link.clone(), units);
        assert!(lb.hop_get(alias, &link).is_some());

        let unrelated = ("db".to_string(), "item_values".to_string());
        lb.note_table_change(&unrelated);
        assert!(
            lb.hop_get(alias, &link).is_some(),
            "the occurrence's own table does not invalidate its link answer"
        );
        let chain = ("db".to_string(), "item_links".to_string());
        lb.note_table_change(&chain);
        assert!(
            lb.hop_get(alias, &link).is_none(),
            "a chain row invalidates the answer"
        );

        let empty: Key = vec![Datum::Int(8)].into_boxed_slice();
        lb.insert_hop(alias, empty.clone(), UnitSet::default());
        assert!(
            lb.hop_get(alias, &empty).is_some_and(UnitSet::is_empty),
            "an empty answer is cached too"
        );
    }
}
