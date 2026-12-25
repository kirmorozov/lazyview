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
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

use crate::accumulate::KeySet;
use crate::binlog::Position;
use crate::datum::Key;
use foldhash::fast::RandomState;

type SharedKey = Arc<Key>;
type SharedKeySet = HashSet<SharedKey, RandomState>;
type NodeId = usize;
type ChunkId = usize;

#[derive(Clone, Copy)]
struct KeyLocation {
    /// The number of held entries containing this key.
    count: usize,
    /// The stable node in the held chunk list. Chunk compaction moves nodes, not key payloads.
    node: NodeId,
}
type KeyCounts = HashMap<SharedKey, KeyLocation, RandomState>;

struct KeyNode {
    key: SharedKey,
    chunk: ChunkId,
    index: usize,
}

#[derive(Default)]
struct KeyChunk {
    nodes: Vec<NodeId>,
}

/// The distinct held keys of one alias, partitioned into reusable bounded chunks.
///
/// Every chunk except the last is full. Removing a key from a full non-last chunk moves one node
/// from the last chunk into its vacancy, so this invariant is maintained without rescanning the
/// alias. A lookup can therefore ask for a chunk count or slice arithmetically, without visiting
/// any held key. The count map and the nodes share one `Arc` payload with the heap's image sets.
pub struct HeldImages {
    counts: KeyCounts,
    nodes: Vec<Option<KeyNode>>,
    free_nodes: Vec<NodeId>,
    chunks: Vec<Option<KeyChunk>>,
    free_chunks: Vec<ChunkId>,
    /// Active chunk ids, in insertion order. The last active chunk may be under-full.
    active: Vec<ChunkId>,
    chunk_size: usize,
}

impl Default for HeldImages {
    fn default() -> Self {
        Self::new(1024)
    }
}

impl HeldImages {
    fn new(chunk_size: usize) -> Self {
        Self {
            counts: KeyCounts::default(),
            nodes: Vec::new(),
            free_nodes: Vec::new(),
            chunks: Vec::new(),
            free_chunks: Vec::new(),
            active: Vec::new(),
            chunk_size: chunk_size.max(1),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.counts.len()
    }

    pub(crate) fn contains(&self, key: &Key) -> bool {
        self.counts.contains_key(key)
    }

    /// Insert a fresh key, reusing an existing `Arc` when this alias already holds it.
    fn insert_key(&mut self, key: &Key) -> SharedKey {
        if let Some((existing, _)) = self.counts.get_key_value(key) {
            let existing = existing.clone();
            self.counts
                .get_mut(&existing)
                .expect("the existing key has a location")
                .count += 1;
            return existing;
        }
        let shared = Arc::new(key.clone());
        self.insert_shared(shared.clone());
        shared
    }

    /// Insert a key owned by another held entry, canonicalizing it to this aggregate's node.
    fn insert_shared(&mut self, key: SharedKey) -> SharedKey {
        if let Some((existing, _)) = self.counts.get_key_value(&key) {
            let existing = existing.clone();
            self.counts
                .get_mut(&existing)
                .expect("the existing key has a location")
                .count += 1;
            return existing;
        }

        let chunk = match self.active.last().copied() {
            Some(chunk)
                if self.chunks[chunk]
                    .as_ref()
                    .expect("an active chunk exists")
                    .nodes
                    .len()
                    < self.chunk_size =>
            {
                chunk
            }
            _ => self.new_chunk(),
        };
        let node = self.new_node(key.clone(), chunk);
        let index = self.chunks[chunk]
            .as_ref()
            .expect("the new chunk exists")
            .nodes
            .len();
        self.nodes[node]
            .as_mut()
            .expect("the new node exists")
            .index = index;
        self.chunks[chunk]
            .as_mut()
            .expect("the new chunk exists")
            .nodes
            .push(node);
        self.counts
            .insert(key.clone(), KeyLocation { count: 1, node });
        key
    }

    fn new_chunk(&mut self) -> ChunkId {
        let chunk = if let Some(chunk) = self.free_chunks.pop() {
            self.chunks[chunk] = Some(KeyChunk::default());
            chunk
        } else {
            let chunk = self.chunks.len();
            self.chunks.push(Some(KeyChunk::default()));
            chunk
        };
        self.active.push(chunk);
        chunk
    }

    fn new_node(&mut self, key: SharedKey, chunk: ChunkId) -> NodeId {
        let node = KeyNode {
            key,
            chunk,
            index: 0,
        };
        if let Some(node_id) = self.free_nodes.pop() {
            self.nodes[node_id] = Some(node);
            node_id
        } else {
            let node_id = self.nodes.len();
            self.nodes.push(Some(node));
            node_id
        }
    }

    /// Remove one containing entry's reference to `key`. The key remains in the chunks until its
    /// last containing entry expires. Expected work is O(1), including the one-node compaction.
    fn remove(&mut self, key: &SharedKey) {
        let node = {
            let location = self
                .counts
                .get_mut(key)
                .expect("a held entry key has a count");
            location.count -= 1;
            if location.count != 0 {
                return;
            }
            location.node
        };
        let (chunk, index) = {
            let node_ref = self.nodes[node].as_ref().expect("the counted node exists");
            (node_ref.chunk, node_ref.index)
        };
        let is_last = self.active.last().copied() == Some(chunk);

        {
            let nodes = &mut self.chunks[chunk]
                .as_mut()
                .expect("the counted chunk exists")
                .nodes;
            let removed = nodes.swap_remove(index);
            debug_assert_eq!(removed, node);
            if index < nodes.len() {
                let moved = nodes[index];
                self.nodes[moved]
                    .as_mut()
                    .expect("the moved node exists")
                    .index = index;
            }
        }

        if !is_last {
            // The source was full and is now one short. Move the last node of the last chunk into
            // that vacancy; the last chunk remains the only possibly under-full chunk.
            let last = self
                .active
                .last()
                .copied()
                .expect("a non-last chunk has a successor");
            let moved = self.chunks[last]
                .as_mut()
                .expect("the last chunk exists")
                .nodes
                .pop()
                .expect("the last chunk is non-empty");
            let source_len = self.chunks[chunk]
                .as_ref()
                .expect("the source chunk exists")
                .nodes
                .len();
            {
                let moved_ref = self.nodes[moved].as_mut().expect("the moved node exists");
                moved_ref.chunk = chunk;
                moved_ref.index = source_len;
            }
            self.chunks[chunk]
                .as_mut()
                .expect("the source chunk exists")
                .nodes
                .push(moved);
            if self.chunks[last]
                .as_ref()
                .expect("the last chunk exists")
                .nodes
                .is_empty()
            {
                debug_assert_eq!(self.active.pop(), Some(last));
                self.chunks[last] = None;
                self.free_chunks.push(last);
            }
        } else if self.chunks[chunk]
            .as_ref()
            .expect("the last chunk exists")
            .nodes
            .is_empty()
        {
            debug_assert_eq!(self.active.pop(), Some(chunk));
            self.chunks[chunk] = None;
            self.free_chunks.push(chunk);
        }

        self.nodes[node] = None;
        self.free_nodes.push(node);
        self.counts.remove(key);
    }

    /// Number of lookup chunks needed for this held aggregate at `per` keys per statement.
    /// All non-last chunks have `chunk_size` nodes; the last length is read in O(1).
    pub(crate) fn chunk_count(&self, per: usize) -> usize {
        let per = per.max(1);
        let Some(&last) = self.active.last() else {
            return 0;
        };
        let full_chunks = self.active.len() - 1;
        let per_full = self.chunk_size.div_ceil(per);
        full_chunks * per_full
            + self.chunks[last]
                .as_ref()
                .expect("the last chunk exists")
                .nodes
                .len()
                .div_ceil(per)
    }

    /// Borrow one held lookup chunk. This is indexing and slicing, never a walk of the aggregate.
    pub(crate) fn chunk(&self, per: usize, index: usize) -> HeldChunk<'_> {
        let per = per.max(1);
        let full_chunks = self.active.len() - 1;
        let per_full = self.chunk_size.div_ceil(per);
        let full_total = full_chunks * per_full;
        let (position, start) = if index < full_total {
            (index / per_full, (index % per_full) * per)
        } else {
            (full_chunks, (index - full_total) * per)
        };
        let chunk = self.active[position];
        let nodes = &self.chunks[chunk]
            .as_ref()
            .expect("the selected chunk exists")
            .nodes;
        let end = (start + per).min(nodes.len());
        HeldChunk {
            nodes: &nodes[start..end],
            all_nodes: &self.nodes,
        }
    }
}

/// A bounded slice of a precomputed held chunk, borrowed by a lookup run.
pub struct HeldChunk<'a> {
    nodes: &'a [NodeId],
    all_nodes: &'a [Option<KeyNode>],
}

impl HeldChunk<'_> {
    pub(crate) fn len(&self) -> usize {
        self.nodes.len()
    }

    pub(crate) fn for_each(&self, mut f: impl FnMut(&Key)) {
        for &node in self.nodes {
            #[cfg(test)]
            work::held_visit(1);
            let node = self.all_nodes[node].as_ref().expect("a chunk node exists");
            f(node.key.as_ref());
        }
    }
}

/// Remembered images of one view version.
#[derive(Default)]
pub struct Lookback {
    // `extend` merges independently produced sequences, so insertion order does not order
    // `until`. The heap keeps the expiry frontier at the front without scanning retained entries.
    held: BinaryHeap<Reverse<Held>>,
    /// Distinct held keys and their reusable chunks, per alias.
    aggregates: Vec<HeldImages>,
}

struct Held {
    /// Server binlog position right after the lookups: every change they could see is before it.
    until: Position,
    /// Replay position of the oldest change among the images.
    from: Position,
    /// Per alias. These sets share their keys with the aggregate nodes and count map.
    images: Vec<SharedKeySet>,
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

/// The fresh and remembered images of one alias, borrowed without copying either side. The fresh
/// set is present only for an alias in this refresh's `aliases`; the held side is the maintained
/// chunk aggregate, not a per-refresh union.
pub struct AllImages<'a> {
    fresh: Option<&'a KeySet>,
    remembered: Option<&'a HeldImages>,
}

impl<'a> AllImages<'a> {
    fn empty() -> Self {
        Self {
            fresh: None,
            remembered: None,
        }
    }

    fn new(fresh: &'a KeySet, remembered: Option<&'a HeldImages>) -> Self {
        Self {
            fresh: Some(fresh),
            remembered,
        }
    }

    pub(crate) fn fresh(&self) -> Option<&KeySet> {
        self.fresh
    }

    pub(crate) fn held(&self) -> Option<&HeldImages> {
        self.remembered
    }

    /// The number of distinct keys in the union. Only the fresh set is walked: a remembered key
    /// already present in the aggregate needs no per-refresh visit or clone.
    pub fn len(&self) -> usize {
        let mut len = self.remembered.map_or(0, HeldImages::len);
        if let Some(fresh) = self.fresh {
            for key in fresh {
                #[cfg(test)]
                work::visit(1);
                if self.remembered.is_none_or(|held| !held.contains(key)) {
                    len += 1;
                }
            }
        }
        len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains(&self, key: &Key) -> bool {
        self.fresh.is_some_and(|fresh| fresh.contains(key))
            || self.remembered.is_some_and(|held| held.contains(key))
    }
}

/// The lookups to run for one flush (see [`Lookback::combinations`]).
pub struct Combinations<'a> {
    /// Per alias: its new images plus the remembered ones, as a borrowed union.
    pub all: Vec<AllImages<'a>>,
    /// The aliases with images, new or remembered.
    with: Vec<usize>,
    /// Bit `b`: `with[b]` has new images.
    fresh: u64,
}

impl Combinations<'_> {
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
    ///
    /// Cost: O(A + F) work and O(A) allocations for A aliases and F fresh keys. The held
    /// aggregates are read by reference; no held entry, held chunk, or remembered key is walked
    /// or cloned here. `A` is capped at 63 by the existing bit-mask representation.
    pub fn combinations<'a>(&'a self, aliases: &[usize], images: &'a [KeySet]) -> Combinations<'a> {
        // Same-plan alias validity is the caller's invariant: every alias indexes `images`.
        debug_assert!(aliases.iter().all(|&a| a < images.len()));
        let n = images.len();
        let fresh = |a: usize| !images[a].is_empty();
        let mut all: Vec<AllImages<'a>> = (0..n).map(|_| AllImages::empty()).collect();
        for &a in aliases {
            all[a] = AllImages::new(&images[a], self.aggregates.get(a));
        }
        let with: Vec<usize> = aliases
            .iter()
            .copied()
            // `is_empty` walks only this refresh's fresh keys to compute the union cardinality.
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
    /// Cost: `I = images.len()` is the plan's alias count, fixed by `ViewPlan::aliases` and the
    /// per-alias image vector supplied by `Engine::lookups`. A non-empty remember is expected
    /// O(I + K + log H) work and O(I + K) amortized allocations: I alias slots are initialized,
    /// K keys are counted and inserted into the maintained chunks, and the heap push sifts up in
    /// O(log H), where H is the number of held entries before the push. Keys already held by
    /// another entry reuse the same `Arc`, so no second key payload is stored.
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
        let mut non_empty = false;
        for &a in aliases {
            #[cfg(test)]
            work::visit(1);
            kept[a] = images[a].clone();
            non_empty |= !kept[a].is_empty();
        }
        if non_empty {
            self.aggregates.resize_with(kept.len(), HeldImages::default);
            let mut shared = vec![SharedKeySet::default(); kept.len()];
            for (a, set) in kept.iter().enumerate() {
                #[cfg(test)]
                work::visit(1);
                for key in set {
                    #[cfg(test)]
                    work::visit(1);
                    let shared_key = self.aggregates[a].insert_key(key);
                    shared[a].insert(shared_key);
                }
            }
            self.held.push(Reverse(Held {
                until,
                from,
                images: shared,
            }));
        }
    }

    /// Forgets the entries whose read-ahead window the binlog has been read past (`read`): every
    /// change they could see has been combined with them. Only expired entries are removed; the
    /// first retained entry (or the empty heap) is the one final frontier check.
    ///
    /// Cost: `I = self.aggregates.len()` is the plan's alias count, fixed by `ViewPlan::aliases`
    /// for this version. With H held entries, K expired entries and E keys in those entries, the
    /// initial `peek` is O(1). Each of the K pops sifts down in O(log H), each expired entry scans
    /// its I alias slots, and each of the E keys gets an expected-O(1) aggregate update. Thus the
    /// expected work is O(K log H + K*I + E), with O(E) amortized allocations for the reusable
    /// free lists; an unexpired prune has only the O(1) frontier check.
    pub fn prune(&mut self, read: &Position) {
        while let Some(h) = self.held.peek() {
            if h.0.until > *read {
                break;
            }
            let Some(expired) = self.held.pop() else {
                unreachable!("the frontier was just present")
            };
            for (a, set) in expired.0.images.iter().enumerate() {
                #[cfg(test)]
                work::visit(1);
                let aggregate = &mut self.aggregates[a];
                for key in set {
                    #[cfg(test)]
                    work::visit(1);
                    // A key can occur in several held entries. Its aggregate node is removed only
                    // when the last containing entry expires, not when the first one does.
                    aggregate.remove(key);
                }
            }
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

    /// Adds `other`'s entries (a new target joined the live version). This runs once per build
    /// swap: incoming entries are counted into this aggregate and their keys are canonicalized
    /// to the destination's existing `Arc`s where possible. The chunk invariants are maintained
    /// by the same insertion path as `remember`.
    pub fn extend(&mut self, other: Lookback) {
        let aliases = self.aggregates.len().max(other.aggregates.len());
        self.aggregates.resize_with(aliases, HeldImages::default);
        for Reverse(Held {
            until,
            from,
            images,
        }) in other.held
        {
            let mut shared = vec![SharedKeySet::default(); images.len()];
            for (a, set) in images.into_iter().enumerate() {
                for key in set {
                    let shared_key = self.aggregates[a].insert_shared(key);
                    shared[a].insert(shared_key);
                }
            }
            self.held.push(Reverse(Held {
                until,
                from,
                images: shared,
            }));
        }
    }
}

/// Test-only counts of heap comparisons and key visits on the measured paths. Each counter is
/// per test thread, so the two sizes can be checked without timing or sharing a global counter.
#[cfg(test)]
pub(crate) mod work {
    use std::cell::Cell;

    thread_local! {
        static COMPARISONS: Cell<u64> = const { Cell::new(0) };
        static VISITS: Cell<u64> = const { Cell::new(0) };
        static HELD_VISITS: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn compare() {
        COMPARISONS.with(|v| v.set(v.get() + 1));
    }

    pub(crate) fn visit(n: u64) {
        VISITS.with(|v| v.set(v.get() + n));
    }

    pub(crate) fn held_visit(n: u64) {
        HELD_VISITS.with(|v| v.set(v.get() + n));
    }

    pub(crate) fn take() -> u64 {
        COMPARISONS.with(|v| v.replace(0))
    }

    pub(crate) fn take_visits() -> u64 {
        VISITS.with(|v| v.replace(0))
    }

    pub(crate) fn take_held_visits() -> u64 {
        HELD_VISITS.with(|v| v.replace(0))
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

    fn assert_aggregate_invariants(lb: &Lookback) {
        for aggregate in &lb.aggregates {
            let mut total = 0;
            for (position, &chunk_id) in aggregate.active.iter().enumerate() {
                let chunk = aggregate.chunks[chunk_id].as_ref().unwrap();
                if position + 1 < aggregate.active.len() {
                    assert_eq!(chunk.nodes.len(), aggregate.chunk_size);
                }
                assert!(chunk.nodes.len() <= aggregate.chunk_size);
                for (index, &node_id) in chunk.nodes.iter().enumerate() {
                    let node = aggregate.nodes[node_id].as_ref().unwrap();
                    assert_eq!(node.chunk, chunk_id);
                    assert_eq!(node.index, index);
                }
                total += chunk.nodes.len();
            }
            assert_eq!(total, aggregate.counts.len());
        }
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

    fn alias_heap_with(n: usize) -> Lookback {
        let mut lb = Lookback::default();
        for k in (0..n).rev() {
            lb.remember(
                pos(k as u64 + 1),
                pos(k as u64),
                &[0, 2],
                &imgs(&[&[k as i64], &[], &[]]),
            );
        }
        work::take();
        work::take_visits();
        work::take_held_visits();
        lb
    }

    /// The alias-sized part of remember/prune is counted as well as the key work. I=3, A=2,
    /// K=2 for remember and K=32 expired entries with E=32 keys for prune at both heap sizes.
    #[test]
    fn remember_and_prune_count_alias_and_key_work_at_two_sizes() {
        let mut remembered = [0; 2];
        let mut pruned = [0; 2];
        for (i, n) in [1_000usize, 10_000].into_iter().enumerate() {
            let mut lb = alias_heap_with(n);
            work::take_visits();
            lb.remember(
                pos(0),
                pos(0),
                &[0, 2],
                &imgs(&[&[n as i64], &[], &[(n + 1) as i64]]),
            );
            remembered[i] = work::take_visits();
            assert_eq!(remembered[i], 2 + 3 + 2, "A + I + K at H={n}");

            let mut lb = alias_heap_with(n);
            work::take_visits();
            lb.prune(&pos(32));
            pruned[i] = work::take_visits();
            assert_eq!(pruned[i], 32 * 3 + 32, "K*I + E at H={n}");
            assert_eq!(lb.key_count(), n - 32);
            println!(
                "H={n}: remember visits={}; prune visits={}",
                remembered[i], pruned[i]
            );
        }
        assert_eq!(remembered[0], remembered[1]);
        assert_eq!(pruned[0], pruned[1]);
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
        let fresh = imgs(&[&[5]]);
        let c = lb.combinations(&[0], &fresh);
        assert_eq!(c.all[0].len(), 3);
        lb.prune(&pos(900));
        assert!(lb.is_empty());
    }

    #[test]
    fn shared_held_key_survives_until_the_last_entry_expires() {
        let mut lb = Lookback::default();
        lb.remember(pos(100), pos(10), &[0], &imgs(&[&[7]]));
        lb.remember(pos(200), pos(20), &[0], &imgs(&[&[7]]));
        lb.prune(&pos(100));
        assert_eq!(lb.key_count(), 1);
        assert_aggregate_invariants(&lb);

        let empty = imgs(&[&[]]);
        assert_eq!(lb.combinations(&[0], &empty).sets().count(), 0);
        let fresh = imgs(&[&[8]]);
        {
            let c = lb.combinations(&[0], &fresh);
            assert_eq!(c.all[0].len(), 2);
            let seven = Key::from([Datum::Int(7)]);
            let eight = Key::from([Datum::Int(8)]);
            assert!(
                c.all[0].contains(&seven),
                "the shared key must survive while one entry remains"
            );
            assert!(c.all[0].contains(&eight));
        }

        lb.prune(&pos(200));
        assert!(lb.is_empty());
        let c = lb.combinations(&[0], &fresh);
        assert_eq!(c.all[0].len(), 1);
        let seven = Key::from([Datum::Int(7)]);
        assert!(!c.all[0].contains(&seven));
    }

    #[test]
    fn held_chunks_stay_packed_across_expiry_and_reuse() {
        let mut lb = Lookback::default();
        // A small test chunk size exercises compaction and free-list reuse without a large fixture.
        lb.aggregates.push(HeldImages::new(4));
        for k in (0..20).rev() {
            lb.remember(pos(k as u64 + 1), pos(k as u64), &[0], &imgs(&[&[k]]));
        }
        assert_aggregate_invariants(&lb);
        lb.prune(&pos(7));
        assert_aggregate_invariants(&lb);
        assert_eq!(lb.key_count(), 13);

        let fresh = imgs(&[&[100]]);
        let c = lb.combinations(&[0], &fresh);
        assert_eq!(c.all[0].len(), 14);
        for k in 0..20 {
            let key = Key::from([Datum::Int(k)]);
            assert_eq!(c.all[0].contains(&key), k >= 7, "key {k} after first prune");
        }
        drop(c);

        for k in 20..25 {
            lb.remember(
                pos(100 + k as u64),
                pos(100 + k as u64),
                &[0],
                &imgs(&[&[k]]),
            );
            assert_aggregate_invariants(&lb);
        }
        lb.prune(&pos(16));
        assert_aggregate_invariants(&lb);
        assert_eq!(lb.key_count(), 9);
        let c = lb.combinations(&[0], &fresh);
        assert_eq!(c.all[0].len(), 10);
        for k in 0..25 {
            let key = Key::from([Datum::Int(k)]);
            let retained = (16..20).contains(&k) || (20..25).contains(&k);
            assert_eq!(
                c.all[0].contains(&key),
                retained,
                "key {k} after second prune"
            );
        }
    }

    /// The measured call sees the same fresh input at both window sizes. Setup, including the
    /// warm-up, is outside the allocation window; only the visit counter is reset immediately
    /// before that call.
    #[test]
    fn combinations_work_and_allocations_do_not_grow_with_held_window() {
        let mut visits = [0; 2];
        let mut allocations = [0; 2];
        for (i, n) in [1_000usize, 10_000].into_iter().enumerate() {
            let lb = heap_with(n);
            let fresh = imgs(&[&[n as i64, n as i64 + 1, n as i64 + 2]]);
            drop(lb.combinations(&[0], &fresh));
            work::take_visits();
            let (c, allocs) =
                crate::alloc_measure::count(|| std::hint::black_box(lb.combinations(&[0], &fresh)));
            visits[i] = work::take_visits();
            allocations[i] = allocs;
            assert_eq!(c.sets().count(), 1);
            drop(c);
            println!("H={n}: fresh visits={} allocations={allocs}", visits[i]);
        }
        assert_eq!(visits[0], 3, "the fresh input must be walked");
        assert_eq!(visits[0], visits[1]);
        assert!(allocations[0] > 0, "the measurement must include setup");
        assert_eq!(allocations[0], allocations[1]);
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
        let fresh = imgs(&[&[], &[], &[3]]);
        let c = lb.combinations(&[0, 1, 2], &fresh);
        assert_eq!(
            c.sets().collect::<Vec<_>>(),
            vec![vec![2], vec![0, 2], vec![1, 2], vec![0, 1, 2]]
        );
    }
}
