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

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashSet};

use crate::accumulate::KeySet;
use crate::binlog::Position;

/// Remembered images of one view version.
#[derive(Default)]
pub struct Lookback {
    // `extend` merges independently produced sequences, so insertion order does not order
    // `until`. The heap keeps the expiry frontier at the front without scanning retained entries.
    held: BinaryHeap<Reverse<Held>>,
}

struct Held {
    /// Server binlog position right after the lookups: every change they could see is before it.
    until: Position,
    /// Replay position of the oldest change among the images.
    from: Position,
    /// Per alias.
    images: Vec<KeySet>,
}

// The heap needs an ordering, but the images are sets and have no useful order. Entries with
// the same `until` are equivalent for expiry; comparing by `cmp` also keeps `Eq` consistent
// with `Position`'s ordering rather than its string equality.
impl PartialEq for Held {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Held {}

impl PartialOrd for Held {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Held {
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(test)]
        work::compare();
        self.until.cmp(&other.until)
    }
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
                if let Some(s) = h.0.images.get(a) {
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
    /// A non-empty remember is one `BinaryHeap::push`: O(log H) sift-up work per refresh lookup,
    /// where H is the number of held entries before the push.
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
            self.held.push(Reverse(Held {
                until,
                from,
                images: kept,
            }));
        }
    }

    /// Forgets the entries whose read-ahead window the binlog has been read past (`read`): every
    /// change they could see has been combined with them. Only expired entries are removed; the
    /// first retained entry (or the empty heap) is the one final frontier check.
    ///
    /// Cost: with H held entries and K expired, the initial `peek` is O(1). If K = 0, that is
    /// the whole prune; otherwise each of the K pops sifts down in O(log H), for O(K log H)
    /// heap work plus the O(1) final frontier check.
    pub fn prune(&mut self, read: &Position) {
        while let Some(h) = self.held.peek() {
            if h.0.until > *read {
                break;
            }
            self.held.pop();
        }
    }

    /// Replay position of the oldest remembered change (the saved position must not pass it).
    pub fn floor(&self) -> Option<&Position> {
        self.held.iter().map(|h| &h.0.from).min()
    }

    pub fn key_count(&self) -> usize {
        self.held
            .iter()
            .map(|h| h.0.images.iter().map(HashSet::len).sum::<usize>())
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

/// Test-only count of the ordering comparisons made by the heap. Each `Held::cmp` call is one
/// count; the counter is per test thread, so the two sizes can be checked without timing or
/// sharing a global counter.
#[cfg(test)]
pub(crate) mod work {
    use std::cell::Cell;

    thread_local! {
        static COMPARISONS: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn compare() {
        COMPARISONS.with(|v| v.set(v.get() + 1));
    }

    pub(crate) fn take() -> u64 {
        COMPARISONS.with(|v| v.replace(0))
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

    fn heap_with(n: usize) -> Lookback {
        let mut lb = Lookback::default();
        // Reverse insertion also proves that the result does not depend on sorted input.
        for k in (0..n).rev() {
            lb.remember(
                pos(k as u64 + 1),
                pos(k as u64),
                &[0],
                &imgs(&[&[k as i64]]),
            );
        }
        // Setup comparisons are not part of the operation being measured.
        work::take();
        lb
    }

    /// Count heap ordering comparisons, rather than just frontier visits. Each operation starts
    /// with exactly H held entries; the counter is reset after setup and after each measurement.
    #[test]
    fn heap_work_at_two_sizes() {
        const EXPIRED: u64 = 32;
        const C: u64 = 2;
        let mut no_expired = [0; 2];

        for (i, n) in [1_000usize, 10_000].into_iter().enumerate() {
            let levels = (usize::BITS - (n - 1).leading_zeros()) as u64;
            let expired_bound = EXPIRED * (2 * levels + C);
            let remember_bound = levels + C;

            let mut lb = heap_with(n);
            lb.prune(&pos(0));
            let none = work::take();
            no_expired[i] = none;
            assert!(none <= 1, "one peek at H={n} used {none} comparisons");

            lb.prune(&pos(EXPIRED));
            let expired = work::take();
            assert!(
                expired <= expired_bound,
                "K={EXPIRED} prune at H={n} used {expired} comparisons; bound {expired_bound} (c={C})"
            );
            assert_eq!(lb.key_count(), n - EXPIRED as usize);
            assert_eq!(lb.floor(), Some(&pos(EXPIRED)));

            let mut lb = heap_with(n);
            lb.remember(pos(0), pos(0), &[0], &imgs(&[&[n as i64]]));
            let pushed = work::take();
            assert!(
                pushed <= remember_bound,
                "one remember at H={n} used {pushed} comparisons; bound {remember_bound} (c={C})"
            );
            println!(
                "H={n}: no-expired prune={none} compares; K={EXPIRED} prune={expired} compares (bound {expired_bound}); one remember={pushed} compares (bound {remember_bound}); c={C}"
            );
        }
        assert_eq!(
            no_expired[0], no_expired[1],
            "an unexpired prune must have the same constant comparison count at both sizes"
        );
    }

    /// `extend` can interleave two independently ordered sequences; expiry must still find every
    /// expired entry without relying on the concatenation order.
    #[test]
    fn prune_after_extend_handles_interleaved_windows() {
        let mut lb = Lookback::default();
        lb.remember(pos(100), pos(10), &[0], &imgs(&[&[1]]));
        lb.remember(pos(900), pos(90), &[0], &imgs(&[&[2]]));
        let mut incoming = Lookback::default();
        incoming.remember(pos(200), pos(20), &[0], &imgs(&[&[3]]));
        incoming.remember(pos(800), pos(80), &[0], &imgs(&[&[4]]));
        lb.extend(incoming);

        lb.prune(&pos(500));
        assert_eq!(lb.key_count(), 2);
        assert_eq!(lb.floor(), Some(&pos(80)));
        let c = lb.combinations(&[0], &imgs(&[&[5]]));
        assert_eq!(c.all[0].len(), 3);
        lb.prune(&pos(900));
        assert!(lb.is_empty());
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
}
