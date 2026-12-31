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
//! The argument only ever needs a combination with a new image in it: one of remembered images
//! alone was looked up in the flush where the newest of them was new (the others were held then,
//! as an entry is only dropped once). So the remembered images are kept per alias as one
//! maintained set ([`HeldImages`], #1002), updated as entries are remembered and dropped, and a
//! flush borrows it in place: it neither walks nor copies the window, and its statements pair a
//! chunk of new images with chunks of new or remembered ones, never remembered chunks alone.
//! The remembered images still have to be bound in those statements: which of them join a new
//! image is decided by the view's join condition, which only the server evaluates.

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use foldhash::fast::RandomState;

use crate::access::{AccessPlan, Hop, Path};
use crate::accumulate::{KeySet, UnitSet};
use crate::analyze::ViewPlan;
use crate::binlog::Position;
use crate::catalog::TableRef;
use crate::datum::{Datum, Key};
use crate::dedup::Key as Id;

/// A remembered image, stored once: the alias's [`HeldImages`] and every entry that holds it
/// share it.
pub type HeldKey = Arc<Key>;

/// The distinct remembered images of one alias.
///
/// `keys` is dense (a removal moves the last key into the gap), so any run of `per` keys of it is
/// a lookup chunk, borrowed as a slice.
#[derive(Default)]
pub struct HeldImages {
    keys: Vec<HeldKey>,
    /// Per key: its index in `keys`, and how many held entries hold it; it is removed when the
    /// last of them is dropped.
    slots: HashMap<HeldKey, Slot, RandomState>,
}

struct Slot {
    index: usize,
    entries: usize,
}

impl HeldImages {
    /// Counts one more entry holding `key`; `new` makes its shared copy when no entry held it.
    /// Expected O(1), plus the copy for a new key.
    pub(crate) fn add(&mut self, key: &Key, new: impl FnOnce() -> HeldKey) -> HeldKey {
        #[cfg(test)]
        work::visit(1);
        if let Some(slot) = self.slots.get_mut(key) {
            slot.entries += 1;
            return self.keys[slot.index].clone();
        }
        let shared = new();
        let slot = Slot {
            index: self.keys.len(),
            entries: 1,
        };
        self.slots.insert(shared.clone(), slot);
        self.keys.push(shared.clone());
        shared
    }

    /// Whether this set already holds `key`, without visiting its dense vector.
    pub(crate) fn contains(&self, key: &Key) -> bool {
        self.slots.contains_key(key)
    }

    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }

    /// Counts one entry holding `key` fewer, and removes the key with its last one. Expected O(1):
    /// the last key moves into the gap and only its index changes.
    fn remove(&mut self, key: &Key) {
        #[cfg(test)]
        work::visit(1);
        let Some(slot) = self.slots.get_mut(key) else {
            unreachable!("every image of a held entry is counted")
        };
        slot.entries -= 1;
        if slot.entries > 0 {
            return;
        }
        let index = slot.index;
        self.slots.remove(key);
        self.keys.swap_remove(index);
        if let Some(moved) = self.keys.get(index) {
            if let Some(slot) = self.slots.get_mut(moved) {
                slot.index = index;
            }
        }
    }

    /// Takes at most `n` distinct keys out of a temporary set, returning owned keys for one
    /// statement chunk. Each removal is O(1): only the key moved into the gap changes index.
    /// The caller uses this for a fresh set whose entries each have count one.
    pub(crate) fn take_chunk(&mut self, n: usize) -> Vec<Key> {
        let n = n.min(self.keys.len());
        let chunk: Vec<Key> = self.keys[..n]
            .iter()
            .map(|key| key.as_ref().clone())
            .collect();
        for key in &chunk {
            debug_assert_eq!(self.slots[key].entries, 1);
            self.remove(key);
        }
        chunk
    }
}

/// Running aggregate for one Lookback node and its UNION descendants.
///
/// A branch's total has a weak link to its parent's total, so remember, prune and extend
/// propagate a delta without walking the branch vector or the heap. The parent owns the branch;
/// the reverse link is weak. A nonzero delta does O(1) local work and then O(D) ancestor updates,
/// where D is the UNION nesting depth of this view (the number of parent links to its root). D is
/// fixed by the plan at planning time, not by held entries or other data. The parent walk allocates
/// nothing.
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
        self.count.load(AtomicOrdering::Relaxed)
    }

    fn adjust(&self, delta: isize) {
        if delta == 0 {
            return;
        }
        if delta > 0 {
            self.count
                .fetch_add(delta as usize, AtomicOrdering::Relaxed);
        } else {
            self.count
                .fetch_sub(delta.unsigned_abs(), AtomicOrdering::Relaxed);
        }
        if let Some(parent) = self.parent() {
            #[cfg(test)]
            work::propagation();
            parent.adjust(delta);
        }
    }
}

/// The exact `from` positions held at each binlog ordering key. The outer map finds the oldest
/// ordering key; the inner map keeps distinct positions whose `Position::cmp` is equal (different
/// file spellings can have the same numeric file sequence), so a removed position cannot leave a
/// stale representative behind.
type FromCounts = BTreeMap<(u64, u64), HashMap<Position, usize>>;

/// Remembered images of one view version.
pub struct Lookback {
    // `extend` merges independently produced sequences, so insertion order does not order
    // `until`. The heap keeps the expiry frontier at the front without scanning retained entries.
    held: BinaryHeap<Reverse<Held>>,
    /// The `from` of every held entry, counted by its ordering key and exact position. The first
    /// outer key and one inner key give an actual held position, so [`Lookback::floor`] does not
    /// scan the H entries. An entry's position is counted when it is remembered and uncounted when
    /// it is pruned.
    froms: FromCounts,
    /// Per alias: the images of all held entries ([`HeldImages`]).
    images: Vec<HeldImages>,
    /// Hop answers are independent of the held-image window: they live until a chain changes or
    /// this lookback leaves the feed that marks those changes.
    hops: Option<Box<HopAnswers>>,
    /// Independent lookbacks for UNION ALL arms. Ordinary plans leave this empty; each element is
    /// a complete Lookback, so aliases and remembered images never mix between branches.
    branches: Vec<Lookback>,
    /// Running total of this node and its UNION branches. Every node has its own total and a weak
    /// parent link, so `key_count` is an atomic load on a root, branch, or nested branch alike.
    totals: Arc<LookbackTotals>,
}

impl Default for Lookback {
    fn default() -> Self {
        Self {
            held: BinaryHeap::new(),
            froms: BTreeMap::new(),
            images: Vec::new(),
            hops: None,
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
    /// Its images: alias and key, the key shared with that alias's [`HeldImages`].
    images: Vec<(usize, HeldKey)>,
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
    /// The aliases with images, new or remembered.
    with: Vec<usize>,
    /// Bit `b`: `with[b]` has new images.
    fresh: u64,
}

impl Combinations {
    /// Alias sets to replace together, smallest first, each with at least one alias with new
    /// images (the others were looked up before), generated one at a time. A single alias is
    /// looked up with its new images only (remembered ones were looked up on their own when they
    /// were new); a set of several with the new and the remembered images of each
    /// ([`Lookback::held`]).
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
    /// Cost: O(P) work and one allocation of at most P entries, for the P = `aliases.len()` plain
    /// lookup aliases of the plan (fixed with it, at most 63 used by the bit mask); whether an
    /// alias has images is the length of its new set and of its [`HeldImages`]. No new or held
    /// image is visited or copied here.
    pub fn combinations(&self, aliases: &[usize], images: &[KeySet]) -> Combinations {
        // Same-plan alias validity is the caller's invariant: every alias indexes `images`.
        debug_assert!(aliases.iter().all(|&a| a < images.len()));
        let with: Vec<usize> = aliases
            .iter()
            .copied()
            .filter(|&a| !images[a].is_empty() || !self.held(a).is_empty())
            .take(63)
            .collect();
        let fresh = with
            .iter()
            .enumerate()
            .filter(|(_, &a)| !images[a].is_empty())
            .fold(0u64, |m, (b, _)| m | 1 << b);
        Combinations { with, fresh }
    }

    /// The remembered images of `alias`, distinct, borrowed in place: O(1).
    pub fn held(&self, alias: usize) -> &[HeldKey] {
        match self.images.get(alias) {
            Some(h) => &h.keys,
            None => &[],
        }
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

    /// The independent lookback of UNION ALL branch `branch`, creating it on first use. Selecting
    /// a branch is O(1); ordinary plans never allocate a branch. The caller supplies an arm of the
    /// current plan, so the branch vector is bounded by that plan rather than by held entries.
    pub fn branch_mut(&mut self, branch: usize) -> &mut Lookback {
        self.ensure_branches(branch + 1);
        &mut self.branches[branch]
    }

    /// Counts one held entry's exact `from` position. The outer lookup uses the same numeric key
    /// as `Position::cmp`; the inner lookup uses `Position`'s exact equality and hash.
    fn count_from(&mut self, from: &Position) {
        let order = crate::source::mysql::position_key(from);
        let positions = self.froms.entry(order).or_default();
        match positions.get_mut(from) {
            Some(n) => *n += 1,
            None => {
                positions.insert(from.clone(), 1);
            }
        }
    }

    /// Uncounts one pruned entry and removes an empty ordering bucket. No position is copied.
    fn uncount_from(&mut self, from: &Position) {
        let order = crate::source::mysql::position_key(from);
        let empty = {
            let positions = self
                .froms
                .get_mut(&order)
                .expect("every held entry's `from` is counted");
            let n = positions
                .get_mut(from)
                .expect("every held entry's exact `from` is counted");
            *n -= 1;
            if *n == 0 {
                positions.remove(from);
            }
            positions.is_empty()
        };
        if empty {
            self.froms.remove(&order);
        }
    }

    /// Remembers the new `images` of `aliases`, looked up against a state in which every visible
    /// change is before `until`; `from` is the replay position of the oldest change among them.
    ///
    /// Cost: expected O(I + P + K + log H + D) work and O(K + log H) allocations, for K new images
    /// (each counted into its alias's [`HeldImages`], and copied once when no entry holds it yet),
    /// P = `aliases.len()`, and H held entries. The heap push and counting `from` into `froms` use
    /// one O(log H) outer ordering-key descent plus an expected-O(1) exact-position hash lookup; a
    /// newly counted exact position also copies `from` and allocates its map nodes/buckets. I =
    /// `images.len()` is the plan's alias count (`ViewPlan::aliases`, fixed when the plan is built);
    /// the per-alias sets are sized to it once per version, so the I term is accounted for by the
    /// first remember only. The totals adjustment is O(1) local work + O(D) ancestor updates, where
    /// D is the UNION nesting depth of this view (fixed at planning time, not data); its parent walk
    /// allocates nothing. The allocations above belong to the new images, heap entry and new index
    /// keys.
    pub fn remember(
        &mut self,
        until: Position,
        from: Position,
        aliases: &[usize],
        images: &[KeySet],
    ) {
        // Same-plan alias validity is the caller's invariant: every alias indexes `images`.
        debug_assert!(aliases.iter().all(|&a| a < images.len()));
        if self.images.len() < images.len() {
            self.images.resize_with(images.len(), HeldImages::default);
        }
        let mut kept = Vec::new();
        for &a in aliases {
            #[cfg(test)]
            work::visit(1);
            kept.reserve(images[a].len());
            let held = &mut self.images[a];
            for key in &images[a] {
                kept.push((a, held.add(key, || Arc::new(key.clone()))));
            }
        }
        if !kept.is_empty() {
            let added = kept.len();
            self.count_from(&from);
            self.held.push(Reverse(Held {
                until,
                from,
                images: kept,
            }));
            self.totals.adjust(added as isize);
        }
    }

    /// Forgets the entries whose read-ahead window the binlog has been read past (`read`): every
    /// change they could see has been combined with them. Only expired entries are removed; the
    /// first retained entry (or the empty heap) is the one final frontier check.
    ///
    /// Cost: with H held entries, X expired entries and E images in them, expected
    /// O(X log H + E) local work at one Lookback: the frontier `peek` is O(1), each of the X pops
    /// sifts down in O(log H) and uncounts its `from` with one O(log H) outer ordering-key lookup
    /// plus an expected-O(1) exact-position hash lookup, and each of the E images is uncounted from
    /// its alias's [`HeldImages`] in expected O(1). An entry lists its images with their aliases, so
    /// no alias slot is scanned; nothing is allocated. Each nonzero totals adjustment at a node is O(1)
    /// local work + O(D) ancestor updates, where D is the UNION nesting depth of this view (fixed
    /// at planning time, not data); the parent walk allocates nothing. The recursive UNION
    /// housekeeping pass adds one O(1) frontier check per visited branch node and applies the same
    /// per-node bound. For A UNION arms, B = A + 1 including the synthetic root, an unexpired
    /// prune is at most B O(1) frontier checks; nested UNION nodes add their own plan-fixed nodes
    /// to B. B is fixed by the plan, never by H or X, and a branch-local prune walks no siblings.
    pub fn prune(&mut self, read: &Position) {
        let mut removed = 0usize;
        while let Some(h) = self.held.peek() {
            #[cfg(test)]
            work::frontier();
            if h.0.until > *read {
                break;
            }
            let Some(Reverse(expired)) = self.held.pop() else {
                unreachable!("the frontier was just present")
            };
            let Held { from, images, .. } = expired;
            self.uncount_from(&from);
            removed += images.len();
            for (a, key) in &images {
                // An image several held entries hold stays until the last of them is dropped.
                self.images[*a].remove(key);
            }
        }
        #[cfg(test)]
        if self.held.is_empty() {
            work::frontier();
        }
        self.totals.adjust(-(removed as isize));
        // A UNION event refreshes one branch through `branch_mut`, so its remember and prune use
        // main's bound for that one Lookback and never walk its siblings. This recursive pass is
        // only the synthetic root's housekeeping prune; its cost is the plan-bounded B above.
        for branch in &mut self.branches {
            branch.prune(read);
        }
    }

    /// Replay position of the oldest remembered change (the saved position must not pass it).
    /// A UNION root takes the minimum over its independent branch floors.
    ///
    /// Cost: per Lookback node the first outer key of `froms` (O(log H) node steps, since there are
    /// at most H distinct ordering keys) and one expected-O(1) inner key lookup; no held entry is
    /// visited. The inner key is an actual held `Position`, even when several exact positions have
    /// the same binlog ordering key. One compare per candidate in the min: at most B candidates for
    /// the B plan-fixed nodes of a UNION (B = 1 without one). The work is logarithmic in H, never a
    /// scan of the held entries, and allocates nothing.
    pub fn floor(&self) -> Option<&Position> {
        let own = self
            .froms
            .first_key_value()
            .and_then(|(_, positions)| positions.keys().next());
        #[cfg(test)]
        work::floor_candidate(u64::from(own.is_some()));
        own.into_iter()
            .chain(self.branches.iter().filter_map(Lookback::floor))
            .min()
    }

    /// Number of remembered images in this node and its UNION branches. The aggregate is
    /// maintained by remember, prune and extend and propagated through weak parent links, so this
    /// is one atomic load: O(1), independent of held entries and branch count.
    pub fn key_count(&self) -> usize {
        self.totals.value()
    }

    /// O(1): the maintained aggregate is zero exactly when no images are held.
    pub fn is_empty(&self) -> bool {
        self.key_count() == 0
    }

    /// Adds `other`'s entries (a new target joined the live version): each image is counted
    /// into this version's [`HeldImages`] and shares its copy where one is held already. Once per
    /// target join, expected O(E + H_o log H) work for `other`'s E images and H_o entries: one heap
    /// push per entry and one outer ordering-key/inner exact-position update per distinct incoming
    /// `from` (at most H_o), with keys moved rather than copied. UNION branches merge by branch
    /// number, recursively moving their entries without recounting their heaps. Each node's nonzero
    /// totals adjustment is O(1) local work + O(D) ancestor updates, where D is the UNION nesting
    /// depth of this view (fixed at planning time, not data); the parent walk allocates nothing.
    /// The recursive branch pass adds only the plan-fixed branch structure; its entries are included
    /// in H_o and E.
    pub fn extend(&mut self, mut other: Lookback) {
        // Detach first: if the incoming node was a branch, its old parent must lose the whole
        // subtree before the destination adds those entries to its own tree.
        let detached = other.take();
        self.extend_detached(detached);
    }

    /// Moves a subtree whose root has already been detached from its old parent. Each node applies
    /// one aggregate delta after moving its local entries; no recursive recount is needed.
    fn extend_detached(&mut self, other: Lookback) {
        if self.images.len() < other.images.len() {
            self.images
                .resize_with(other.images.len(), HeldImages::default);
        }
        let source_totals = other.totals.clone();
        let mut added = 0usize;
        for Reverse(mut entry) in other.held {
            added += entry.images.len();
            for (a, key) in &mut entry.images {
                let shared = key.clone();
                *key = self.images[*a].add(key, || shared);
            }
            self.held.push(Reverse(entry));
        }
        for (order, positions) in other.froms {
            let mine = self.froms.entry(order).or_default();
            for (from, n) in positions {
                *mine.entry(from).or_insert(0) += n;
            }
        }
        // One aggregate adjustment per node keeps ancestor propagation independent of E.
        self.totals.adjust(added as isize);
        source_totals.adjust(-(added as isize));
        self.ensure_branches(other.branches.len());
        for (mine, theirs) in self.branches.iter_mut().zip(other.branches) {
            mine.extend(theirs);
        }
        debug_assert_eq!(source_totals.value(), 0, "the moved subtree is empty");
    }

    /// Takes this node out of its parent. The old parent loses exactly this subtree; the
    /// replacement stays linked to that parent with an empty total. The parent adjustment is O(1)
    /// local work + O(D) ancestor updates for the plan-fixed UNION nesting depth D, and allocates
    /// nothing; dropping the moved subtree's owned entries is separate from that parent walk.
    pub fn take(&mut self) -> Lookback {
        let parent = self.totals.parent();
        let count = self.totals.value();
        let out = std::mem::take(self);
        if let Some(parent) = &parent {
            parent.adjust(-(count as isize));
        }
        out.totals.set_parent(None);
        self.totals.set_parent(parent.as_ref());
        out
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
    /// Cost (guard R3): O(1) gauge settlement from the incremental byte counters. The optional
    /// full recount is debug-only; release hot paths never walk aliases or cached answers.
    fn settle(&mut self) {
        debug_assert_eq!(
            self.entries,
            self.cache.iter().map(HashMap::len).sum::<usize>()
        );
        #[cfg(debug_assertions)]
        {
            for (alias, map) in self.cache.iter().enumerate() {
                let bytes = map
                    .iter()
                    .map(|(link, ids)| shared_entry_bytes(link, ids))
                    .sum::<usize>();
                debug_assert_eq!(self.hop_bytes[alias], bytes);
            }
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
        projected <= HOP_BUDGET.load(AtomicOrdering::Relaxed) as i128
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
        let caching = gauge.held() < HOP_BUDGET.load(AtomicOrdering::Relaxed);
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
///
/// Per cache hit this is O(U) output-set inserts after `HopAnswers::serve`'s O(1) hash lookup.
/// U = `ids.len()` comes from the answer ids cached for this image's projected link. Each tuple id
/// contributes one `Arc` refcount clone and no payload copy; neither other images nor the whole
/// cache are walked.
pub(crate) fn add_shared_ids(units: &mut UnitSet, ids: &[SharedId]) {
    for id in ids {
        #[cfg(test)]
        work::visit(1);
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
/// columns sit in its images (see [`HopAnswers`] for which aliases get one). A UNION ALL plan and
/// its branches keep none: a branch's lookups use the branch's own lookback, and its routes carry
/// no chain mark (`RouteT::hops`), so nothing would tell those answers that a chain changed.
fn hop_uses(plan: &ViewPlan) -> Vec<Option<(Hop, Box<[usize]>)>> {
    if plan.branches.is_some() || plan.branch.is_some() {
        return Vec::new();
    }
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
    HOP_BUDGET.store(bytes, AtomicOrdering::Relaxed);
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

/// Test-only counts of heap comparisons, image visits, frontier checks, totals propagation and
/// floor candidates on the measured paths. Each counter is per test thread, so the two sizes can be checked without
/// timing or sharing a global counter.
#[cfg(test)]
pub(crate) mod work {
    use std::cell::Cell;

    thread_local! {
        static COMPARISONS: Cell<u64> = const { Cell::new(0) };
        static VISITS: Cell<u64> = const { Cell::new(0) };
        static FRONTIERS: Cell<u64> = const { Cell::new(0) };
        static PROPAGATIONS: Cell<u64> = const { Cell::new(0) };
        static FLOOR_CANDIDATES: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn compare() {
        COMPARISONS.with(|v| v.set(v.get() + 1));
    }

    /// One alias slot, image, or cached answer id visited.
    pub(crate) fn visit(n: u64) {
        VISITS.with(|v| v.set(v.get() + n));
    }

    pub(crate) fn take() -> u64 {
        COMPARISONS.with(|v| v.replace(0))
    }

    pub(crate) fn take_visits() -> u64 {
        VISITS.with(|v| v.replace(0))
    }

    pub(crate) fn frontier() {
        FRONTIERS.with(|v| v.set(v.get() + 1));
    }

    pub(crate) fn take_frontiers() -> u64 {
        FRONTIERS.with(|v| v.replace(0))
    }

    /// One parent-link propagation step, excluding the local atomic update.
    pub(crate) fn propagation() {
        PROPAGATIONS.with(|v| v.set(v.get() + 1));
    }

    pub(crate) fn take_propagations() -> u64 {
        PROPAGATIONS.with(|v| v.replace(0))
    }

    /// Positions [`super::Lookback::floor`] took as candidates for its minimum.
    pub(crate) fn floor_candidate(n: u64) {
        FLOOR_CANDIDATES.with(|v| v.set(v.get() + n));
    }

    pub(crate) fn take_floor_candidates() -> u64 {
        FLOOR_CANDIDATES.with(|v| v.replace(0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datum::Datum;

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

    /// The remembered images of `alias` as integers, sorted.
    fn held_ints(lb: &Lookback, alias: usize) -> Vec<i64> {
        let mut v: Vec<i64> = lb
            .held(alias)
            .iter()
            .map(|k| match k[0] {
                Datum::Int(i) => i,
                _ => unreachable!("the tests remember integers"),
            })
            .collect();
        v.sort_unstable();
        v
    }

    /// Every alias's dense keys and slots describe the same set, each key once at its index,
    /// counted by exactly the held entries that hold it.
    fn assert_consistent(lb: &Lookback) {
        // `froms` counts exactly the held entries' exact `from`s at their ordering keys.
        let mut froms = FromCounts::new();
        for e in &lb.held {
            let order = crate::source::mysql::position_key(&e.0.from);
            *froms
                .entry(order)
                .or_default()
                .entry(e.0.from.clone())
                .or_insert(0) += 1;
        }
        assert_eq!(lb.froms, froms);
        for (a, h) in lb.images.iter().enumerate() {
            assert_eq!(h.keys.len(), h.slots.len());
            for (i, k) in h.keys.iter().enumerate() {
                let holders = lb
                    .held
                    .iter()
                    .filter(|e| e.0.images.iter().any(|(b, x)| *b == a && x == k))
                    .count();
                assert_eq!((h.slots[k].index, h.slots[k].entries), (i, holders));
            }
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
        assert_eq!(held_ints(&lb, 1), [10]);
        lb.remember(pos(900), pos(300), &[1, 2], &m);
        // Read past flush k's window: its entry is dropped, flush m's kept.
        lb.prune(&pos(500));
        assert_eq!((lb.floor(), lb.key_count()), (Some(&pos(300)), 1));
        assert_eq!((held_ints(&lb, 1), held_ints(&lb, 2)), (vec![], vec![20]));
        lb.prune(&pos(900));
        assert!(lb.is_empty() && lb.floor().is_none());
        assert!(lb.held(2).is_empty());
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
        // Setup work is not part of the operation being measured.
        work::take();
        work::take_visits();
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

    /// The alias and image work of remember and prune, besides the heap's: a remember visits
    /// its P aliases and K images, a prune the E images of its expired entries, and neither
    /// visits held images or alias slots beyond those (the plan here has I = 3 aliases), at
    /// H = 1 000 and 10 000 held entries (counters reset right before each call). Allocations are
    /// counted too: a remember allocates for its own images, plus, when no held entry has its exact
    /// `from` yet, that position's copy and the index's node/bucket allocations (at most one B-tree
    /// node per level plus the inner hash storage); a prune allocates nothing.
    #[test]
    fn remember_and_prune_work_does_not_grow_with_held_window() {
        const EXPIRED: usize = 32;
        let mut remembered = [(0, 0); 2];
        let mut pruned = [(0, 0); 2];
        for (i, n) in [1_000usize, 10_000].into_iter().enumerate() {
            let window = |lb: &mut Lookback| {
                for k in (0..n).rev() {
                    let img = imgs(&[&[k as i64], &[], &[k as i64]]);
                    lb.remember(pos(k as u64 + 1), pos(k as u64), &[0, 2], &img);
                }
                work::take_visits();
            };
            // P = 2 aliases, K = 2 images. The containers' amortized growth is reserved ahead,
            // so what is counted is the call's own allocations: its entry and the new copies.
            let mut lb = Lookback::default();
            window(&mut lb);
            lb.held.reserve(1);
            for h in &mut lb.images {
                h.keys.reserve(1);
                h.slots.reserve(1);
            }
            // A `from` a held entry already has (the version still holds the same oldest
            // change): counted onto its key, nothing copied.
            let img = imgs(&[&[n as i64], &[], &[n as i64 + 1]]);
            let (until, from) = (pos(n as u64 + 1), pos(n as u64 - 1));
            work::take_visits();
            let ((), allocs) =
                crate::alloc_measure::count(|| lb.remember(until, from, &[0, 2], &img));
            remembered[i] = (work::take_visits(), allocs);
            // The entry's image list, and per new image its key copy and the `Arc` around it.
            assert_eq!(remembered[i].1, 1 + 2 * 2, "allocations at H={n}");
            assert_eq!(remembered[i].0, 2 + 2, "P + K at H={n}");
            assert_consistent(&lb);
            // A new exact `from`: one copy of it, at most one outer B-tree node per level and the
            // inner hash storage for the new position.
            lb.held.reserve(1);
            for h in &mut lb.images {
                h.keys.reserve(1);
                h.slots.reserve(1);
            }
            let img = imgs(&[&[n as i64 + 2], &[], &[n as i64 + 3]]);
            let (until, from) = (pos(n as u64 + 2), pos(n as u64));
            let ((), allocs) =
                crate::alloc_measure::count(|| lb.remember(until, from, &[0, 2], &img));
            let levels = (usize::BITS - n.leading_zeros()) as usize;
            assert!(
                (1 + 2 * 2 + 1..=1 + 2 * 2 + 1 + levels).contains(&allocs),
                "a new `from` at H={n}: {allocs} allocations"
            );
            assert_eq!(work::take_visits(), 2 + 2, "P + K at H={n}");
            assert_eq!(lb.floor(), Some(&pos(0)));
            assert_eq!(
                lb.froms
                    .values()
                    .map(|positions| positions.values().sum::<usize>())
                    .sum::<usize>(),
                lb.held.len()
            );

            // D = 32 expired entries with E = 64 images.
            let mut lb = Lookback::default();
            window(&mut lb);
            let read = pos(EXPIRED as u64);
            work::take_visits();
            let ((), allocs) = crate::alloc_measure::count(|| lb.prune(&read));
            pruned[i] = (work::take_visits(), allocs);
            assert_eq!(
                pruned[i],
                (2 * EXPIRED as u64, 0),
                "E at H={n}, no allocation"
            );
            assert_eq!(lb.key_count(), 2 * (n - EXPIRED));
            assert_eq!(lb.held(0).len(), n - EXPIRED);
            println!(
                "H={n}: remember visits={} allocations={}; prune visits={} allocations={}",
                remembered[i].0, remembered[i].1, pruned[i].0, pruned[i].1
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
        incoming.remember(pos(800), pos(80), &[0, 1], &imgs(&[&[4], &[2]]));
        incoming.remember(pos(850), pos(85), &[0], &imgs(&[&[2]]));
        lb.extend(incoming);
        assert_consistent(&lb);

        lb.prune(&pos(500));
        assert_eq!(lb.key_count(), 4);
        assert_eq!(lb.floor(), Some(&pos(80)));
        assert_eq!(
            (held_ints(&lb, 0), held_ints(&lb, 1)),
            (vec![2, 4], vec![2])
        );
        assert_consistent(&lb);
        lb.prune(&pos(900));
        assert!(lb.is_empty());
        assert!(lb.held(0).is_empty() && lb.held(1).is_empty());
        assert_consistent(&lb);
    }

    /// Two held entries share an image: the first one's expiry leaves it held (and combined with
    /// the next new image), the second one's drops it.
    #[test]
    fn shared_held_image_survives_until_the_last_entry_expires() {
        let mut lb = Lookback::default();
        lb.remember(pos(100), pos(10), &[0, 1], &imgs(&[&[7], &[]]));
        lb.remember(pos(200), pos(20), &[0, 1], &imgs(&[&[7, 8], &[]]));
        assert_eq!(held_ints(&lb, 0), [7, 8]);
        lb.prune(&pos(100));
        assert_eq!((lb.key_count(), held_ints(&lb, 0)), (2, vec![7, 8]));
        assert_consistent(&lb);

        let new = imgs(&[&[], &[30]]);
        let c = lb.combinations(&[0, 1], &new);
        assert_eq!(c.sets().collect::<Vec<_>>(), vec![vec![1], vec![0, 1]]);

        lb.prune(&pos(200));
        assert!(lb.is_empty() && lb.held(0).is_empty());
        assert_consistent(&lb);
        let c = lb.combinations(&[0, 1], &new);
        assert_eq!(c.sets().collect::<Vec<_>>(), vec![vec![1]]);
    }

    /// Removals keep the held images dense and the slots right, whichever key goes: the last
    /// one, one in the middle (the last moves into its gap), and every one.
    #[test]
    fn held_images_stay_dense_across_expiry_and_reuse() {
        let mut lb = Lookback::default();
        for k in (0..20).rev() {
            lb.remember(pos(k as u64 + 1), pos(k as u64), &[0], &imgs(&[&[k]]));
        }
        lb.remember(pos(30), pos(30), &[0], &imgs(&[&[3, 11]]));
        lb.prune(&pos(7));
        assert_consistent(&lb);
        let mut expected: Vec<i64> = (7..20).collect();
        expected.push(3);
        expected.sort_unstable();
        assert_eq!(held_ints(&lb, 0), expected);
        for k in 20..25 {
            lb.remember(pos(100 + k as u64), pos(100), &[0], &imgs(&[&[k]]));
        }
        lb.prune(&pos(16));
        assert_consistent(&lb);
        assert_eq!(
            held_ints(&lb, 0),
            [3, 11, 16, 17, 18, 19, 20, 21, 22, 23, 24]
        );
        lb.prune(&pos(200));
        assert!(lb.held(0).is_empty() && lb.images[0].slots.is_empty());
    }

    /// The measured call sees the same new images at both window sizes, and its work and
    /// allocations are the same: the held images are only measured, never walked. The counters
    /// are reset right before the call.
    #[test]
    fn combinations_work_and_allocations_do_not_grow_with_held_window() {
        let mut measured = [(0, 0); 2];
        for (i, n) in [1_000usize, 10_000].into_iter().enumerate() {
            let mut lb = Lookback::default();
            for k in (0..n).rev() {
                let img = imgs(&[&[], &[k as i64]]);
                lb.remember(pos(k as u64 + 1), pos(k as u64), &[0, 1], &img);
            }
            let fresh = imgs(&[&[n as i64, n as i64 + 1, n as i64 + 2], &[]]);
            work::take_visits();
            let (c, allocs) = crate::alloc_measure::count(|| {
                std::hint::black_box(lb.combinations(&[0, 1], &fresh))
            });
            measured[i] = (work::take_visits(), allocs);
            assert_eq!(c.sets().collect::<Vec<_>>(), vec![vec![0], vec![0, 1]]);
            assert_eq!(lb.held(1).len(), n);
            println!("H={n}: visits={} allocations={allocs}", measured[i].0);
        }
        assert_eq!(measured[0].0, 0, "no image is visited");
        assert!(measured[0].1 > 0, "the measurement must include the call");
        assert_eq!(measured[0], measured[1]);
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
            assert!(held0 + h.peak_bytes as u64 <= HOP_BUDGET.load(AtomicOrdering::Relaxed));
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

    /// A hit visits exactly the ids in its own cached answer, never other images in the cache.
    /// Each cache holds both a small answer and a ten-times-larger one beside many other images.
    #[test]
    fn hop_hit_visits_track_answer_ids_not_cache_size() {
        const SMALL: usize = 2;
        const LARGE: usize = 10 * SMALL;
        let plan = crate::dedup::testkit::plan(HOP_VIEW);
        let pv = plan.aliases.iter().position(|a| a.name == "pv").unwrap();
        let ids = |start: u64, n: usize| {
            (0..n)
                .map(|i| SharedId::Int(start + i as u64))
                .collect::<Vec<_>>()
        };
        let mut measured = [(0u64, 0u64); 2];

        for (i, other_images) in [1_000usize, 10_000].into_iter().enumerate() {
            let mut answers = HopAnswers::new(&plan);
            answers.put_entry(pv, key(&[7]), ids(0, SMALL));
            answers.put_entry(pv, key(&[8]), ids(1_000, LARGE));
            for other in 0..other_images {
                answers.put_entry(
                    pv,
                    key(&[10_000 + other as i64]),
                    vec![SharedId::Int(100_000 + other as u64)],
                );
            }

            let small_image = key(&[7, 99, 0]);
            let large_image = key(&[8, 99, 0]);
            let mut link = Vec::new();
            let mut hit = |image: &Key, expected: usize| {
                let mut units = UnitSet::default();
                work::take_visits();
                let result = serve(&answers, pv, image, &mut link, &mut units);
                assert!(
                    matches!(result, HopServe::Hit(_)),
                    "image was not a cache hit"
                );
                let visits = work::take_visits();
                assert_eq!(visits, expected as u64, "visits for U={expected}");
                assert_eq!(units.len(), expected, "output ids for U={expected}");
                visits
            };
            let small = hit(&small_image, SMALL);
            let large = hit(&large_image, LARGE);
            measured[i] = (small, large);
            println!(
                "other_images={other_images}: small U={SMALL} visits={small}, large U={LARGE} visits={large}"
            );
        }
        assert_eq!(
            measured[0], measured[1],
            "per-hit visits must not grow with other cached images"
        );
    }

    /// A UNION ALL plan keeps no hop answers, nor does any of its branches: a branch's lookups use
    /// that branch's own lookback, which no chain mark reaches (its routes carry `hops: false`),
    /// so an answer kept there would never be told that its chain changed.
    #[test]
    fn hop_answers_are_not_kept_for_a_union_all_branch() {
        let _guard = HOP_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let one = crate::dedup::testkit::plan(HOP_VIEW);
        assert!(
            !hop_chain_tables(&one).is_empty(),
            "the branch's statement alone keeps hop answers"
        );
        // The engine's planner (`analyze::plan`) is the one that gives a UNION ALL branch plans.
        let def = crate::analyze::parse_definition(&format!(
            "CREATE VIEW v AS {HOP_VIEW} UNION ALL {HOP_VIEW}"
        ))
        .unwrap();
        let union = crate::analyze::plan(&def, "db", &crate::dedup::testkit::catalog()).unwrap();
        let branches = union
            .branches
            .as_ref()
            .expect("a UNION ALL plan has branches");
        assert_eq!(branches.plans.len(), 2);
        assert!(hop_chain_tables(&union).is_empty());
        let mut lb = Lookback::default();
        assert!((0..union.aliases.len()).all(|a| lb.hop_answers(&union).hop(a).is_none()));
        for (b, bp) in branches.plans.iter().enumerate() {
            // The stored branch plan alone would keep answers: the guard is what stops them.
            assert!(!hop_chain_tables(bp).is_empty(), "branch {b} has a hop");
            // As the branch refresh borrows it (`Engine::refresh_union`).
            let mut bp = bp.clone();
            bp.branches = None;
            bp.branch = Some(b);
            assert!(hop_chain_tables(&bp).is_empty(), "branch {b}");
            let h = lb.branch_mut(b).hop_answers(&bp);
            assert!(
                (0..bp.aliases.len()).all(|a| h.hop(a).is_none()),
                "branch {b}"
            );
        }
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
    fn lookback_nested_take_and_extend_derive_counts() {
        let mut root = Lookback::default();
        root.branch_mut(0)
            .remember(pos(500), pos(100), &[0], &imgs(&[&[10]]));
        root.branch_mut(0).branch_mut(1).remember(
            pos(600),
            pos(200),
            &[0, 1],
            &imgs(&[&[20], &[21]]),
        );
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
        assert_eq!(root.key_count(), 1, "detaching cannot charge the old root");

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
    fn union_branch_event_and_prune_do_not_walk_siblings() {
        for sibling_size in [1_000usize, 10_000] {
            let mut lb = Lookback::default();
            lb.branch_mut(0)
                .remember(pos(1), pos(1), &[0], &imgs(&[&[10]]));
            for k in 0..sibling_size {
                lb.branch_mut(1).remember(
                    pos(100 + k as u64),
                    pos(100),
                    &[0],
                    &imgs(&[&[k as i64]]),
                );
            }

            // P = 1 alias and K = 1 new image: main's per-branch bound is two visits,
            // irrespective of the sibling's heap size.
            work::take_visits();
            lb.branch_mut(0)
                .remember(pos(200), pos(200), &[0], &imgs(&[&[11]]));
            assert_eq!(work::take_visits(), 2);

            // Two expired entries with one image each: E = 2 visits, again without a sibling walk.
            work::take_visits();
            lb.branch_mut(0).prune(&pos(200));
            assert_eq!(work::take_visits(), 2);
            assert_eq!(lb.branch_mut(0).key_count(), 0);
            assert_eq!(lb.branch_mut(1).key_count(), sibling_size);
        }
    }

    /// Guard R3 (#1004): `floor` is read by the position save and a source DDL's resume claim,
    /// and nothing configured bounds the H held batches it reads over. At H = 10 and 10 000 it
    /// takes one candidate per Lookback node (1 plain, the 2 arms of a UNION root), makes no heap
    /// comparison, visits no image and allocates nothing: the same counts at both sizes. The
    /// oldest `from` is placed at the back of the `until` order, so a front-of-heap answer would
    /// be wrong, and the floor follows a prune that drops it, a shared `from` and an `extend`.
    #[test]
    fn floor_work_does_not_grow_with_held_batches() {
        let mut measured = [[0u64; 5]; 2];
        for (i, n) in [10usize, 10_000].into_iter().enumerate() {
            let window = |lb: &mut Lookback| {
                // Batch k: `until` k + 1, `from` 2n - k: the oldest change has the latest window.
                for k in 0..n {
                    let (until, from) = (pos(k as u64 + 1), pos((2 * n - k) as u64));
                    lb.remember(until, from, &[0], &imgs(&[&[k as i64]]));
                }
            };
            let mut lb = Lookback::default();
            window(&mut lb);
            let mut union = Lookback::default();
            window(union.branch_mut(0));
            window(union.branch_mut(1));
            work::take();
            work::take_visits();
            work::take_floor_candidates();

            let (plain, allocs) = crate::alloc_measure::count(|| lb.floor().map(|p| p.pos));
            let plain_candidates = work::take_floor_candidates();
            let (root, root_allocs) = crate::alloc_measure::count(|| union.floor().map(|p| p.pos));
            let root_candidates = work::take_floor_candidates();
            let (compares, visits) = (work::take(), work::take_visits());
            assert_eq!(plain, Some(n as u64 + 1), "the oldest `from` at H={n}");
            assert_eq!(root, Some(n as u64 + 1), "the UNION root's at H={n}");
            assert_eq!((plain_candidates, root_candidates), (1, 2), "at H={n}");
            assert_eq!(
                (compares, visits, allocs, root_allocs),
                (0, 0, 0, 0),
                "at H={n}"
            );
            measured[i] = [
                plain_candidates,
                root_candidates,
                compares,
                visits,
                (allocs + root_allocs) as u64,
            ];
            println!(
                "H={n}: floor candidates plain={plain_candidates} union-root={root_candidates}; \
                 heap compares={compares} image visits={visits} allocations={}",
                allocs + root_allocs
            );

            // A prune that drops every batch but the oldest-`from` one keeps it as the floor; a
            // second batch with the same `from` keeps it until both are dropped.
            lb.prune(&pos(n as u64 - 1));
            assert_eq!(lb.floor(), Some(&pos(n as u64 + 1)));
            lb.remember(pos(3 * n as u64), pos(n as u64 + 1), &[0], &imgs(&[&[-1]]));
            lb.prune(&pos(n as u64));
            assert_eq!(
                lb.floor(),
                Some(&pos(n as u64 + 1)),
                "the shared `from` stays"
            );
            lb.prune(&pos(3 * n as u64));
            assert_eq!(lb.floor(), None);
            // An `extend` brings its own oldest change.
            let mut incoming = Lookback::default();
            incoming.remember(pos(4 * n as u64), pos(7), &[0], &imgs(&[&[-2]]));
            lb.extend(incoming);
            assert_eq!(lb.floor(), Some(&pos(7)));
            assert_consistent(&lb);
        }
        assert_eq!(measured[0], measured[1]);
    }

    /// `Position::cmp` orders by numeric file sequence and offset, while its derived equality
    /// also compares the file spelling. A floor index must therefore not leave the first spelling
    /// behind after that exact entry is pruned. Exercise both a direct remember and an extend.
    #[test]
    fn floor_keeps_exact_positions_when_order_keys_tie() {
        let first = Position {
            file: "binlog.000001".into(),
            pos: 10,
        };
        let second = Position {
            file: "binlog.1".into(),
            pos: 10,
        };
        assert_ne!(first, second);
        assert_eq!(first.cmp(&second), Ordering::Equal);

        for use_extend in [false, true] {
            let mut lb = Lookback::default();
            lb.remember(pos(100), first.clone(), &[0], &imgs(&[&[1]]));
            if use_extend {
                let mut incoming = Lookback::default();
                incoming.remember(pos(200), second.clone(), &[0], &imgs(&[&[2]]));
                lb.extend(incoming);
            } else {
                lb.remember(pos(200), second.clone(), &[0], &imgs(&[&[2]]));
            }
            assert_consistent(&lb);
            lb.prune(&pos(100));
            assert_eq!(lb.floor(), Some(&second), "extend={use_extend}");
            assert_consistent(&lb);
            lb.prune(&pos(200));
            assert_eq!(lb.floor(), None, "extend={use_extend}");
            assert_consistent(&lb);
        }
    }

    #[test]
    fn union_prune_frontier_work_is_plan_bounded_at_two_sizes() {
        const ARMS: usize = 3;
        const B: u64 = ARMS as u64 + 1; // synthetic root plus UNION arms
        let mut measured = [(0, 0, 0); 2];

        for (i, n) in [1_000usize, 10_000].into_iter().enumerate() {
            let mut lb = Lookback::default();
            for b in 0..ARMS {
                for k in 0..n {
                    lb.branch_mut(b).remember(
                        pos(1_000 + k as u64),
                        pos(k as u64),
                        &[0],
                        &imgs(&[&[k as i64]]),
                    );
                }
            }
            assert_eq!(lb.key_count(), ARMS * n);

            // Counts and emptiness are atomic aggregate reads, not heap or branch walks.
            work::take();
            work::take_visits();
            work::take_frontiers();
            for _ in 0..10 {
                std::hint::black_box(lb.key_count());
                std::hint::black_box(lb.is_empty());
            }
            assert_eq!(work::take(), 0);
            assert_eq!(work::take_visits(), 0);
            assert_eq!(work::take_frontiers(), 0);

            // Every entry is after read: one frontier check at the root and at each arm.
            work::take();
            work::take_visits();
            work::take_frontiers();
            lb.prune(&pos(0));
            let frontiers = work::take_frontiers();
            let comparisons = work::take();
            let visits = work::take_visits();
            assert_eq!(
                frontiers,
                B,
                "root plus {ARMS} UNION arms at H={}",
                ARMS * n
            );
            assert_eq!(
                visits,
                0,
                "unexpired prune visited images at H={}",
                ARMS * n
            );
            measured[i] = (frontiers, comparisons, visits);
            println!(
                "H={}: B={B} unexpired prune frontiers={frontiers} comparisons={comparisons} visits={visits}",
                ARMS * n
            );
            assert_eq!(lb.key_count(), ARMS * n);
            assert!(!lb.is_empty());

            lb.prune(&pos(u64::MAX));
            assert!(lb.is_empty());
            assert_eq!(lb.key_count(), 0);
        }
        assert_eq!(
            measured[0], measured[1],
            "prune work depends on B, not held entries"
        );
    }

    fn nested_leaf_mut(lb: &mut Lookback, depth: usize) -> &mut Lookback {
        match depth {
            0 => lb,
            _ => nested_leaf_mut(lb.branch_mut(0), depth - 1),
        }
    }

    /// A delta at a leaf crosses exactly D parent links, at D = 1 and D = 2. The held window is
    /// 1 000 or 10 000 entries; only the leaf has entries, so the root prune has one nonzero
    /// adjustment and its propagation count is D rather than a walk over the held entries. The
    /// extend calls move a same-sized incoming window and likewise cross only D parent links.
    #[test]
    fn totals_propagation_is_plan_depth_at_two_depths_and_held_sizes() {
        for depth in [1usize, 2] {
            let mut measured = [(0, 0, 0, 0); 2];
            for (i, held) in [1_000usize, 10_000].into_iter().enumerate() {
                let mut root = Lookback::default();
                {
                    let leaf = nested_leaf_mut(&mut root, depth);
                    for k in 0..held {
                        leaf.remember(
                            pos(k as u64 + 1),
                            pos(k as u64),
                            &[0],
                            &imgs(&[&[k as i64]]),
                        );
                    }
                }

                work::take_propagations();
                {
                    let leaf = nested_leaf_mut(&mut root, depth);
                    leaf.remember(
                        pos(held as u64 + 2),
                        pos(held as u64 + 1),
                        &[0],
                        &imgs(&[&[held as i64]]),
                    );
                }
                let remembered = work::take_propagations();
                assert_eq!(
                    remembered, depth as u64,
                    "remember propagation at D={depth}, H={held}"
                );
                assert_eq!(root.key_count(), held + 1);

                work::take_propagations();
                root.prune(&pos(1));
                let pruned = work::take_propagations();
                assert_eq!(
                    pruned, depth as u64,
                    "prune propagation at D={depth}, H={held}"
                );
                assert_eq!(root.key_count(), held);

                let mut incoming = Lookback::default();
                for k in 0..held {
                    let key = held + 1 + k;
                    incoming.remember(
                        pos(key as u64 + 1),
                        pos(key as u64),
                        &[0],
                        &imgs(&[&[key as i64]]),
                    );
                }
                work::take_propagations();
                {
                    let leaf = nested_leaf_mut(&mut root, depth);
                    leaf.extend(incoming);
                }
                let extended = work::take_propagations();
                assert_eq!(
                    extended, depth as u64,
                    "extend propagation at D={depth}, H={held}"
                );
                assert_eq!(root.key_count(), 2 * held);

                let mut incoming = Lookback::default();
                for k in 0..held {
                    let key = 2 * held + 1 + k;
                    incoming.remember(
                        pos(key as u64 + 1),
                        pos(key as u64),
                        &[0],
                        &imgs(&[&[key as i64]]),
                    );
                }
                work::take_propagations();
                {
                    let leaf = nested_leaf_mut(&mut root, depth);
                    leaf.extend_detached(incoming);
                }
                let detached = work::take_propagations();
                assert_eq!(
                    detached, depth as u64,
                    "extend_detached propagation at D={depth}, H={held}"
                );
                assert_eq!(root.key_count(), 3 * held);
                measured[i] = (remembered, pruned, extended, detached);
                println!(
                    "D={depth} H={held}: remember propagation={remembered} prune propagation={pruned} extend propagation={extended} extend_detached propagation={detached}"
                );
            }
            assert_eq!(
                measured[0], measured[1],
                "totals propagation must not grow with held entries at D={depth}"
            );
        }
    }
}
