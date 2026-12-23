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

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::accumulate::KeySet;
use crate::binlog::Position;

/// Running subtree total for one `Lookback` node. A branch's total has a weak link to its
/// parent's total, so a mutation updates every ancestor without walking the tree. The parent owns
/// the branch; the reverse link is weak.
#[derive(Debug, Default)]
struct LookbackTotals {
    count: AtomicUsize,
    parent: Mutex<Weak<LookbackTotals>>,
}

impl LookbackTotals {
    fn parent(&self) -> Option<Arc<LookbackTotals>> {
        self.parent
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade()
    }

    fn set_parent(&self, parent: Option<&Arc<LookbackTotals>>) {
        *self.parent.lock().unwrap_or_else(|e| e.into_inner()) =
            parent.map_or_else(Weak::new, Arc::downgrade);
    }

    fn value(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }

    fn store(&self, count: usize) {
        self.count.store(count, Ordering::Relaxed);
    }

    fn adjust(&self, delta: isize) {
        if delta >= 0 {
            self.count.fetch_add(delta as usize, Ordering::Relaxed);
        } else {
            self.count
                .fetch_sub(delta.unsigned_abs(), Ordering::Relaxed);
        }
        if let Some(parent) = self.parent() {
            parent.adjust(delta);
        }
    }
}

/// Remembered images of one view version.
pub struct Lookback {
    held: Vec<Held>,
    /// A UNION ALL branch's independent lookback. Ordinary plans leave this empty; the synthetic
    /// plan keeps one entry per branch so aliases and remembered images are never mixed.
    branches: Vec<Lookback>,
    /// Running total of this node and its branches. Every node has its own total and a weak parent
    /// link, so `key_count` is an atomic load on a root, a branch, or a nested branch alike.
    totals: Arc<LookbackTotals>,
}

impl Default for Lookback {
    fn default() -> Self {
        Self {
            held: Vec::new(),
            branches: Vec::new(),
            totals: Arc::new(LookbackTotals::default()),
        }
    }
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

    fn ensure_branches(&mut self, count: usize) {
        if self.branches.len() < count {
            let first = self.branches.len();
            self.branches.resize_with(count, Lookback::default);
            for branch in &mut self.branches[first..] {
                branch.totals.set_parent(Some(&self.totals));
            }
        }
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
        let added = kept.iter().map(|s| s.len()).sum::<usize>();
        if added != 0 {
            self.totals.adjust(added as isize);
            #[cfg(test)]
            work::visit(added);
            self.held.push(Held {
                until,
                from,
                images: kept,
            });
        }
    }

    /// The independent lookback of UNION ALL branch `branch`, creating it on first use.
    pub fn branch_mut(&mut self, branch: usize) -> &mut Lookback {
        self.ensure_branches(branch + 1);
        &mut self.branches[branch]
    }

    /// Forgets the entries whose read-ahead window the binlog has been read past (`read`): every
    /// change they could see has been combined with them. UNION branches prune independently;
    /// their vector positions stay stable because they are branch numbers, not a heap of entries.
    pub fn prune(&mut self, read: &Position) {
        let totals = self.totals.clone();
        self.held.retain(|h| {
            let keep = h.until > *read;
            if !keep {
                let removed = h.images.iter().map(HashSet::len).sum::<usize>();
                totals.adjust(-(removed as isize));
                #[cfg(test)]
                work::visit(removed);
            }
            keep
        });
        for branch in &mut self.branches {
            branch.prune(read);
        }
    }

    /// Replay position of the oldest remembered change (the saved position must not pass it).
    /// A UNION's floor is the minimum over every branch, since any one can still owe a lookup.
    pub fn floor(&self) -> Option<&Position> {
        self.held
            .iter()
            .map(|h| &h.from)
            .chain(self.branches.iter().filter_map(Lookback::floor))
            .min()
    }

    fn own_count(&self) -> usize {
        self.held
            .iter()
            .map(|h| h.images.iter().map(HashSet::len).sum::<usize>())
            .sum()
    }

    fn recounted(&self) -> usize {
        self.own_count()
            + self.branches.iter().map(Lookback::recounted).sum::<usize>()
    }

    fn recount_and_link(&mut self, parent: Option<Arc<LookbackTotals>>) -> usize {
        let mut count = self.own_count();
        let totals = self.totals.clone();
        for branch in &mut self.branches {
            count += branch.recount_and_link(Some(totals.clone()));
        }
        self.totals.store(count);
        self.totals.set_parent(parent.as_ref());
        count
    }

    /// Recomputes a moved subtree once, then applies only its root delta to its old parent.
    /// Ordinary inserts and prunes use `LookbackTotals::adjust` and never take this walk.
    fn rebalance(&mut self) {
        let parent = self.totals.parent();
        let old = self.totals.value();
        let new = self.recount_and_link(parent.clone());
        if let Some(parent) = parent {
            parent.adjust(new as isize - old as isize);
        }
    }

    pub fn key_count(&self) -> usize {
        let count = self.totals.value();
        #[cfg(debug_assertions)]
        debug_assert_eq!(count, self.recounted());
        count
    }

    pub fn is_empty(&self) -> bool {
        self.key_count() == 0
    }

    /// Takes this node's subtree out of its parent. The old parent loses exactly this subtree;
    /// the replacement stays linked to that parent with an empty total.
    pub fn take(&mut self) -> Lookback {
        let parent = self.totals.parent();
        let count = self.totals.value();
        let mut out = std::mem::take(self);
        if let Some(parent) = &parent {
            parent.adjust(-(count as isize));
        }
        out.totals.set_parent(None);
        self.totals.set_parent(parent.as_ref());
        out
    }

    /// Moves entries into this node. The caller rebalances once after the complete recursive
    /// merge, so branch totals are linked to their new parents without per-entry accounting.
    fn merge_entries(&mut self, other: Lookback) {
        self.held.extend(other.held);
        if !other.branches.is_empty() {
            self.ensure_branches(other.branches.len());
            for (mine, theirs) in self.branches.iter_mut().zip(other.branches) {
                mine.merge_entries(theirs);
            }
        }
    }

    /// Adds `other`'s entries (a new target joined the live version). Branch entries merge by
    /// branch number: appending a second vector would make branch numbers ambiguous.
    pub fn extend(&mut self, mut other: Lookback) {
        // Detach first: if the incoming node was a branch, its old parent must lose the whole
        // subtree before the destination recount adds those entries to its own tree.
        let detached = other.take();
        self.merge_entries(detached);
        self.rebalance();
    }
}

/// Test-only count of remembered or pruned image keys. Recounts in debug assertions do not use it.
#[cfg(test)]
pub(crate) mod work {
    use std::cell::Cell;

    thread_local! {
        static VISITED: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn visit(n: usize) {
        VISITED.with(|v| v.set(v.get() + n as u64));
    }

    pub(crate) fn take() -> u64 {
        VISITED.with(|v| v.replace(0))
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
    fn union_branches_keep_independent_floors_and_merge_by_number() {
        let mut lb = Lookback::default();
        lb.branch_mut(0)
            .remember(pos(500), pos(100), &[0], &imgs(&[&[10]]));
        lb.branch_mut(1)
            .remember(pos(900), pos(300), &[0], &imgs(&[&[20]]));
        assert_eq!(lb.floor(), Some(&pos(100)));
        assert_eq!(lb.key_count(), 2);
        lb.prune(&pos(500));
        assert_eq!(lb.floor(), Some(&pos(300)));

        let mut incoming = Lookback::default();
        incoming
            .branch_mut(0)
            .remember(pos(800), pos(50), &[0], &imgs(&[&[30]]));
        lb.extend(incoming);
        assert_eq!(lb.floor(), Some(&pos(50)));
        assert_eq!(lb.key_count(), 2);
        lb.prune(&pos(900));
        assert!(lb.is_empty());
    }

    #[test]
    fn lookback_totals_follow_nested_take_and_extend() {
        let mut root = Lookback::default();
        root.branch_mut(0)
            .remember(pos(500), pos(100), &[0], &imgs(&[&[10]]));
        root.branch_mut(0)
            .branch_mut(1)
            .remember(pos(600), pos(200), &[0], &imgs(&[&[20], &[21]]));
        root.branch_mut(1)
            .remember(pos(700), pos(300), &[0], &imgs(&[&[30]]));
        assert_eq!(root.key_count(), 4);
        assert_eq!(root.branch_mut(0).key_count(), 3);

        let mut detached = root.branch_mut(0).take();
        assert_eq!(root.key_count(), 1);
        assert_eq!(detached.key_count(), 3);
        detached
            .branch_mut(1)
            .remember(pos(800), pos(400), &[0], &imgs(&[&[40]]));
        assert_eq!(detached.key_count(), 4);
        assert_eq!(root.key_count(), 1, "a detached subtree must not charge its old root");

        let mut source = Lookback::default();
        source
            .branch_mut(0)
            .remember(pos(900), pos(500), &[0], &imgs(&[&[50]]));
        let incoming = source.branch_mut(0).take();
        assert_eq!(source.key_count(), 0);
        root.extend(incoming);
        assert_eq!(root.key_count(), 2);
        detached.prune(&pos(u64::MAX));
        assert!(detached.is_empty());
        assert_eq!(root.key_count(), 2);
    }

    #[test]
    fn union_lookback_key_count_is_cached_at_two_sizes() {
        use std::hint::black_box;

        for size in [1_000usize, 10_000] {
            let mut lb = Lookback::default();
            work::take();
            for k in 0..size {
                lb.branch_mut(0).remember(
                    pos(1_000 + k as u64),
                    pos(100 + k as u64),
                    &[0],
                    &imgs(&[&[k as i64]]),
                );
            }
            assert_eq!(work::take(), size as u64, "remembered keys at {size}");
            assert_eq!(lb.key_count(), size);
            work::take();
            for _ in 0..10 {
                black_box(lb.key_count());
            }
            assert_eq!(work::take(), 0, "root key checks walked images at {size}");
            {
                let branch = lb.branch_mut(0);
                assert_eq!(branch.key_count(), size);
                work::take();
                for _ in 0..10 {
                    black_box(branch.key_count());
                }
                assert_eq!(
                    work::take(),
                    0,
                    "branch key checks walked images at {size}"
                );
            }

            work::take();
            lb.prune(&pos(u64::MAX));
            assert_eq!(work::take(), size as u64, "pruned keys at {size}");
            assert_eq!(lb.key_count(), 0);
            assert_eq!(lb.branch_mut(0).key_count(), 0);
            assert!(lb.is_empty());
        }
    }
}
