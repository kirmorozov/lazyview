//! Buffered, de-duplicated change sets per view (hot path: hash/bitmap inserts only).

use std::borrow::Borrow;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::OnceLock;
use std::sync::{Arc, Mutex, Weak};

use crate::analyze::follow::{derive_cols, Derivation};
use crate::analyze::{AliasPlan, CascadeRoute, ConstFilter, Mode, ViewPlan};
use crate::binlog::ImageMap;
use crate::cascade::{self, Readable};
pub use crate::cascade::{kept_image, KeptRow};
use crate::catalog::FkAction;
use crate::datum::{Datum, Key, RowImage};
use crate::dedup::consumer::changed;
use crate::intset::{self, IntSet};
use crate::metrics::unix_now;
use crate::stats::Tally;
use mysql_async::binlog::row::BinlogRow;

/// Hash set of non-integer keys (and row images): std HashSet with the foldhash hasher.
pub type KeySet = HashSet<Key, foldhash::fast::RandomState>;
/// Presence-column marks and holds. These are sets too: their plan-pinned values are distinct,
/// and a set gives insertion, subtraction and merge without scanning the destination.
pub type MarkSet = HashSet<(usize, Datum), foldhash::fast::RandomState>;
/// Pending mapped-cascade names, keyed by `(route, parent key)` with the same hasher as `KeySet`.
pub type NamePendingSet = HashSet<(usize, Key), foldhash::fast::RandomState>;

/// The engine's deterministic memory estimates for one buffered key. These live beside the
/// dirty-buffer accounting so `accumulate` never has to depend on the engine module.
pub(crate) const INT_KEY_BYTES: usize = 16;
pub(crate) const KEY_BYTES: usize = 96;

/// A unit key owns its tuple, or shares the tuple kept by a hop-answer cache.
///
/// The ordinary owned arm is the hot path's existing representation. The shared arm lets a
/// cached answer be handed to a `UnitSet` by cloning only an `Arc`, never the tuple payload.
#[derive(Debug, Clone)]
pub enum UnitKey {
    Owned(Key),
    Shared(Arc<[Datum]>),
}

impl UnitKey {
    fn as_slice(&self) -> &[Datum] {
        match self {
            Self::Owned(key) => key,
            Self::Shared(key) => key,
        }
    }

    fn into_owned(self) -> Key {
        match self {
            Self::Owned(key) => key,
            Self::Shared(key) => key.as_ref().to_vec().into_boxed_slice(),
        }
    }

    /// The key as an `Arc`: a shared one as it is, an owned one moved in (no payload copy).
    fn into_shared(self) -> Arc<[Datum]> {
        match self {
            Self::Owned(key) => Arc::from(key),
            Self::Shared(key) => key,
        }
    }
}

/// The next chunk of at most `n` (≥ 1) non-integer keys of `keys` (`left` of them remain), or
/// `None` when none is left. A chunk takes the next `n` keys whatever they hold, so the number of
/// chunks — and of statements — a set makes is decided by its size alone, never by the order
/// its owned and shared keys come out of the hash set (which differs from one set to the next:
/// a chunk that ended at each change of representation made that count random). A chunk of
/// owned keys stays [`UnitChunk::Keys`]; one that holds a key shared with the hop answers is
/// [`UnitChunk::SharedKeys`], and each owned key of that chunk moves into an `Arc` of its own.
/// Cost: O(n) for the chunk, one Vec of at most `n` keys (two for a chunk that holds both).
fn key_chunk(keys: &mut impl Iterator<Item = UnitKey>, n: usize, left: usize) -> Option<UnitChunk> {
    let cap = n.min(left);
    let mut owned: Vec<Key> = Vec::with_capacity(cap);
    let mut shared: Option<Vec<Arc<[Datum]>>> = None;
    for key in keys.take(n) {
        if let Some(s) = shared.as_mut() {
            s.push(key.into_shared());
            continue;
        }
        match key {
            UnitKey::Owned(k) => owned.push(k),
            UnitKey::Shared(k) => {
                let mut s = Vec::with_capacity(cap);
                s.extend(owned.drain(..).map(Arc::<[Datum]>::from));
                s.push(k);
                shared = Some(s);
            }
        }
    }
    match shared {
        Some(s) => Some(UnitChunk::SharedKeys(s)),
        None if owned.is_empty() => None,
        None => Some(UnitChunk::Keys(owned)),
    }
}

impl PartialEq for UnitKey {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for UnitKey {}

impl Hash for UnitKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

impl Borrow<[Datum]> for UnitKey {
    fn borrow(&self) -> &[Datum] {
        self.as_slice()
    }
}

/// Unit keys. Single-column integer keys live in an `IntSet` (src/intset.rs), everything else
/// in a set of owned or shared tuple keys.
#[derive(Default, Debug, Clone)]
pub struct UnitSet {
    pub ints: IntSet,
    pub keys: HashSet<UnitKey, foldhash::fast::RandomState>,
}

impl UnitSet {
    /// Inserts a key and also returns the byte estimate charged for a new entry. The counted form
    /// is used by `ViewDirty`, whose running key/byte/pending totals are updated at this one site.
    pub(crate) fn insert_counted(&mut self, key: Key) -> (bool, usize) {
        if let [Datum::Int(i)] = &*key {
            (self.ints.insert(intset::from_i64(*i)), INT_KEY_BYTES)
        } else {
            (self.keys.insert(UnitKey::Owned(key)), KEY_BYTES)
        }
    }

    /// Adds a dedup id, moving a tuple into this set when it is not shared already.
    pub(crate) fn insert_id(&mut self, id: crate::dedup::Key) -> bool {
        match id {
            crate::dedup::Key::Int(v) => self.ints.insert(v),
            crate::dedup::Key::Tuple(key) => self.insert(key),
        }
    }

    /// Adds a tuple shared with a hop-answer cache without cloning its payload.
    pub(crate) fn insert_shared(&mut self, key: Arc<[Datum]>) -> bool {
        self.insert_key_counted(UnitKey::Shared(key)).0
    }

    /// [`Self::insert_counted`] for a key that is owned or shared already: it keeps its
    /// representation (a shared tuple is not copied), and a one-column integer goes to `ints`.
    pub(crate) fn insert_key_counted(&mut self, key: UnitKey) -> (bool, usize) {
        if let [Datum::Int(i)] = key.as_slice() {
            (self.ints.insert(intset::from_i64(*i)), INT_KEY_BYTES)
        } else {
            (self.keys.insert(key), KEY_BYTES)
        }
    }

    /// `false`: the key was in the set already.
    pub fn insert(&mut self, key: Key) -> bool {
        self.insert_counted(key).0
    }

    pub(crate) fn insert_int_counted(&mut self, i: i64) -> (bool, usize) {
        (self.ints.insert(intset::from_i64(i)), INT_KEY_BYTES)
    }

    /// `false`: the id was in the set already.
    pub fn insert_int(&mut self, i: i64) -> bool {
        self.insert_int_counted(i).0
    }

    pub(crate) fn insert_datum_counted(&mut self, d: Datum) -> (bool, usize) {
        match d {
            Datum::Int(i) => self.insert_int_counted(i),
            d => (self.keys.insert(UnitKey::Owned(Key::from([d]))), KEY_BYTES),
        }
    }

    /// A one-column key; an integer never builds a `Key` (no per-event allocation).
    pub fn insert_datum(&mut self, d: Datum) -> bool {
        self.insert_datum_counted(d).0
    }

    pub(crate) fn remove_counted(&mut self, key: &[Datum]) -> (bool, usize) {
        if let [Datum::Int(i)] = key {
            (self.ints.remove(intset::from_i64(*i)), INT_KEY_BYTES)
        } else {
            (self.keys.remove(key), KEY_BYTES)
        }
    }

    pub(crate) fn remove_int_counted(&mut self, i: i64) -> (bool, usize) {
        (self.ints.remove(intset::from_i64(i)), INT_KEY_BYTES)
    }

    pub fn len(&self) -> usize {
        self.ints.len() as usize + self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ints.is_empty() && self.keys.is_empty()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.ints.len() as usize * INT_KEY_BYTES + self.keys.len() * KEY_BYTES
    }

    pub fn extend(&mut self, other: UnitSet) {
        self.ints.union_with(other.ints);
        self.keys.extend(other.keys);
    }

    /// Extends and returns the exact changes in the running key and byte totals. The union itself
    /// is the bulk operation; the accounting after it is constant time.
    pub(crate) fn extend_counted(&mut self, other: UnitSet) -> (usize, usize) {
        let before = (self.len(), self.bytes());
        self.extend(other);
        let after = (self.len(), self.bytes());
        (after.0 - before.0, after.1 - before.1)
    }

    /// [`Self::extend`] from a set that stays where it is: a key is copied only if it is new here.
    pub fn extend_from(&mut self, other: &UnitSet) {
        self.ints.union_from(&other.ints);
        for k in &other.keys {
            if !self.keys.contains(k.as_slice()) {
                self.keys.insert(k.clone());
            }
        }
    }

    pub fn contains(&self, key: &[Datum]) -> bool {
        match key {
            [Datum::Int(i)] => self.ints.contains(intset::from_i64(*i)),
            k => self.keys.contains(k),
        }
    }

    /// Splits into chunks of at most `n` keys: sorted integer chunks first, then other keys
    /// (`⌈ints / n⌉ + ⌈keys / n⌉` chunks, see [`key_chunk`]), all of them at once, keeping the set.
    /// Cost (guard R3): O(K) work for K keys and every chunk alive at once — one more copy of the
    /// keys (a shared tuple key only an `Arc` clone). It is for a caller that still needs the set
    /// afterwards (the refresh write loop of src/engine/refresh.rs returns its units); a reader
    /// that is done with the set streams it with [`Self::into_chunks`], one chunk at a time.
    pub fn chunks(&self, n: usize) -> Vec<UnitChunk> {
        let n = n.max(1);
        let mut out = Vec::new();
        let ints = self.ints.to_sorted_vec();
        let mut cur = Vec::with_capacity(n.min(ints.len()));
        for v in ints {
            cur.push(intset::to_i64(v));
            if cur.len() == n {
                out.push(UnitChunk::Ints(std::mem::take(&mut cur)));
            }
        }
        if !cur.is_empty() {
            out.push(UnitChunk::Ints(cur));
        }
        // (An owned key is cloned, a shared one gives an `Arc` clone.)
        let mut left = self.keys.len();
        let mut keys = self.keys.iter().cloned();
        while let Some(c) = key_chunk(&mut keys, n, left) {
            left -= c.len();
            out.push(c);
        }
        #[cfg(test)]
        chunk_work::built(out.len() as u64);
        out
    }

    /// The keys of [`Self::chunks`] in as many chunks of at most `n` keys — integer chunks first,
    /// then the other keys by count — built one at a time, each when the next is asked for, from
    /// the set's own consuming iterators. A lookup needs its keys in no order, so the integer keys
    /// come in the integer set's own order (hash order by default, ascending under the `roaring`
    /// feature) and each integer chunk is sorted within itself ([`UnitChunk::Ints`] is ascending:
    /// its filter folds runs of consecutive keys into `BETWEEN` ranges).
    /// Cost (guard R3): ONE chunk alive at a time, whatever the set's size: no Vec of chunks, no
    /// whole-set sort or sorted cache, and no key copied outside the chunk being built (each key
    /// moves into its chunk). O(n log n) per integer chunk (the sort, bounded by the chunk) and
    /// O(n) per other chunk ([`key_chunk`]); starting the stream walks no key (see
    /// [`intset::IntoIter`] for the integer set's memory). A reader that needs ascending integer
    /// keys across chunks uses [`ChunkCursor`] instead.
    /// The chunked lookups read their keys this way: `lineage_lookup` and `name_lookups` (through
    /// `name_lookup_chunks`), src/engine/read.rs.
    pub fn into_chunks(self, n: usize) -> UnitChunks {
        UnitChunks {
            ints_left: self.ints.len() as usize,
            ints: self.ints.into_iter(),
            keys_left: self.keys.len(),
            keys: self.keys.into_iter(),
            n: n.max(1),
        }
    }
}

/// The chunks of a set, each built when it is asked for ([`UnitSet::into_chunks`]).
pub struct UnitChunks {
    ints: intset::IntoIter,
    ints_left: usize,
    keys: std::collections::hash_set::IntoIter<UnitKey>,
    keys_left: usize,
    n: usize,
}

impl Iterator for UnitChunks {
    type Item = UnitChunk;

    /// The next chunk of at most `n` keys; integer and other keys are never mixed.
    fn next(&mut self) -> Option<UnitChunk> {
        if self.ints_left > 0 {
            let mut v: Vec<i64> = Vec::with_capacity(self.n.min(self.ints_left));
            v.extend(self.ints.by_ref().take(self.n).map(intset::to_i64));
            v.sort_unstable();
            self.ints_left -= v.len();
            #[cfg(test)]
            chunk_work::built(1);
            return Some(UnitChunk::Ints(v));
        }
        let c = key_chunk(&mut self.keys, self.n, self.keys_left)?;
        self.keys_left -= c.len();
        #[cfg(test)]
        chunk_work::built(1);
        Some(c)
    }
}

/// Test-only count of the unit chunks built on this thread, by [`UnitSet::chunks`], [`UnitChunks`]
/// and [`ChunkCursor::next_chunk`]: a reader that has read `r` chunks when `built()` is `b` holds
/// `b - r` of them alive, so the counted tests check that bound at every read, without timing.
#[cfg(test)]
pub(crate) mod chunk_work {
    use std::cell::Cell;

    thread_local! {
        static BUILT: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn built(n: u64) {
        BUILT.with(|v| v.set(v.get() + n));
    }

    /// The chunks built since the last call.
    pub(crate) fn take() -> u64 {
        BUILT.with(|v| v.replace(0))
    }

    /// The chunks built since the last [`take`].
    pub(crate) fn get() -> u64 {
        BUILT.with(Cell::get)
    }
}

/// The dedup core's id set is the same pair of sets: moved, not copied.
impl From<crate::dedup::IdSet> for UnitSet {
    fn from(s: crate::dedup::IdSet) -> UnitSet {
        UnitSet {
            ints: s.ints,
            keys: s.keys.into_iter().map(UnitKey::Owned).collect(),
        }
    }
}

impl From<UnitSet> for crate::dedup::IdSet {
    fn from(u: UnitSet) -> crate::dedup::IdSet {
        crate::dedup::IdSet {
            ints: u.ints,
            keys: u.keys.into_iter().map(UnitKey::into_owned).collect(),
        }
    }
}

/// Consumes a [`UnitSet`] chunk by chunk, materializing each chunk only when it is requested
/// (the chunk size may change from one chunk to the next). Order as in [`UnitSet::chunks`]:
/// sorted integer keys first, then the other keys.
pub struct ChunkCursor {
    ints: IntSet,
    keys: std::collections::hash_set::IntoIter<UnitKey>,
    left: usize,
}

impl ChunkCursor {
    pub fn new(units: UnitSet) -> ChunkCursor {
        let left = units.len();
        ChunkCursor {
            ints: units.ints,
            keys: units.keys.into_iter(),
            left,
        }
    }

    /// Units not yet handed out.
    pub fn remaining(&self) -> usize {
        self.left
    }

    /// The next chunk of at most `n` (≥ 1) keys; integer and other keys are never mixed.
    pub fn next_chunk(&mut self, n: usize) -> Option<UnitChunk> {
        let n = n.max(1);
        if !self.ints.is_empty() {
            let v: Vec<i64> = self
                .ints
                .pop_smallest(n)
                .into_iter()
                .map(intset::to_i64)
                .collect();
            self.left -= v.len();
            #[cfg(test)]
            chunk_work::built(1);
            return Some(UnitChunk::Ints(v));
        }
        let c = key_chunk(&mut self.keys, n, self.left)?;
        self.left -= c.len();
        #[cfg(test)]
        chunk_work::built(1);
        Some(c)
    }

    /// Everything not handed out yet, back as a set (carry-over of an interrupted run).
    pub fn into_rest(self) -> UnitSet {
        UnitSet {
            ints: self.ints,
            keys: self.keys.collect(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum UnitChunk {
    /// Sorted ascending.
    Ints(Vec<i64>),
    Keys(Vec<Key>),
    SharedKeys(Vec<Arc<[Datum]>>),
    /// Keys of some unit positions only (ascending): the chunk is every unit matching one.
    /// The positions are shared by all chunks of one partial set; the inner keys are non-partial,
    /// so a chunk moves on the stack instead of cloning the positions or boxing the inner chunk.
    Partial(Arc<Vec<usize>>, UnitChunkKeys),
    /// A UNION ALL branch scope. `None` means every row of that branch; `Some` scopes the inner
    /// unit chunk as well. The predicate is rendered as a literal branch number, so it needs no
    /// parameter and works unchanged on MySQL and PostgreSQL targets.
    Branch(usize, Option<Box<UnitChunk>>),
}

/// The keys of a non-partial chunk. Keeping this enum non-recursive is what lets a partial chunk
/// carry its inner keys by value: `UnitChunk::Partial` needs no `Box` (or another allocation).
#[derive(Debug, Clone)]
pub enum UnitChunkKeys {
    /// Sorted ascending.
    Ints(Vec<i64>),
    Keys(Vec<Key>),
    SharedKeys(Vec<Arc<[Datum]>>),
}

/// A borrowed view of either non-partial representation, for the shared filter and carry-over
/// implementations. It borrows the vectors; it never clones them.
#[derive(Clone, Copy)]
pub(crate) enum UnitChunkKeysRef<'a> {
    Ints(&'a [i64]),
    Keys(&'a [Key]),
    SharedKeys(&'a [Arc<[Datum]>]),
}

impl From<UnitChunkKeys> for UnitChunk {
    fn from(c: UnitChunkKeys) -> UnitChunk {
        match c {
            UnitChunkKeys::Ints(v) => UnitChunk::Ints(v),
            UnitChunkKeys::Keys(v) => UnitChunk::Keys(v),
            UnitChunkKeys::SharedKeys(v) => UnitChunk::SharedKeys(v),
        }
    }
}

impl From<UnitChunk> for UnitChunkKeys {
    fn from(c: UnitChunk) -> UnitChunkKeys {
        match c {
            UnitChunk::Ints(v) => UnitChunkKeys::Ints(v),
            UnitChunk::Keys(v) => UnitChunkKeys::Keys(v),
            UnitChunk::SharedKeys(v) => UnitChunkKeys::SharedKeys(v),
            UnitChunk::Partial(..) => {
                unreachable!("a partial chunk cannot be nested inside another partial chunk")
            }
            UnitChunk::Branch(..) => {
                unreachable!("a branch chunk cannot be converted to non-partial keys")
            }
        }
    }
}

/// How a unit column's keys must be bound in a filter (see [`UnitChunk::filter_typed`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UnitKind {
    /// Compared as the parameter is bound.
    #[default]
    Plain,
    /// TIMESTAMP: keys are local datetimes of the session's time zone.
    Timestamp,
    /// JSON (MySQL/Percona): keys are JSON texts, compared as JSON values.
    Json,
}

impl UnitChunk {
    /// Scope a chunk to the branch of `plan`, if it is a branch plan. Already scoped chunks are
    /// returned unchanged, which makes the source and target sides safe to share.
    pub fn scoped(plan: &ViewPlan, chunk: Option<UnitChunk>) -> Option<UnitChunk> {
        let Some(branch) = plan.branch else {
            return chunk;
        };
        if matches!(chunk, Some(UnitChunk::Branch(..))) {
            return chunk;
        }
        Some(UnitChunk::Branch(branch, chunk.map(Box::new)))
    }

    /// Builds a partial chunk, sharing no mutable state: `at` is owned by one `Arc` here, and the
    /// inner keys move without a box. The supervisor uses the variant directly with an existing
    /// `Arc` so its per-chunk path does not even allocate that `Arc`.
    pub(crate) fn partial(at: Vec<usize>, chunk: impl Into<UnitChunkKeys>) -> UnitChunk {
        UnitChunk::Partial(Arc::new(at), chunk.into())
    }

    /// The non-partial keys, borrowed without cloning. Partial and branch chunks are handled by
    /// their callers before this view is requested.
    pub(crate) fn keys_ref(&self) -> UnitChunkKeysRef<'_> {
        match self {
            UnitChunk::Ints(v) => UnitChunkKeysRef::Ints(v),
            UnitChunk::Keys(v) => UnitChunkKeysRef::Keys(v),
            UnitChunk::SharedKeys(v) => UnitChunkKeysRef::SharedKeys(v),
            UnitChunk::Partial(..) => unreachable!("partial keys are rendered above"),
            UnitChunk::Branch(..) => unreachable!("branch keys are rendered above"),
        }
    }

    /// Adds the chunk's keys to `set` (carry-over of a failed chunk).
    pub fn insert_into(&self, set: &mut UnitSet) {
        match self {
            UnitChunk::Branch(_, inner) => {
                if let Some(inner) = inner {
                    inner.insert_into(set);
                }
            }
            UnitChunk::Partial(_, c) => c.insert_into(set),
            _ => self.keys_ref().insert_into(set),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            UnitChunk::Partial(_, c) => c.keys_ref().len(),
            UnitChunk::Branch(_, None) => 1,
            UnitChunk::Branch(_, Some(c)) => c.len(),
            _ => self.keys_ref().len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        !matches!(self, UnitChunk::Branch(_, None)) && self.len() == 0
    }

    /// Whole-unit keys, or `None` for a partial or branch-all chunk.
    pub fn whole_keys(&self) -> Option<Vec<Key>> {
        match self {
            UnitChunk::Ints(v) => Some(v.iter().map(|&i| Key::from([Datum::Int(i)])).collect()),
            UnitChunk::Keys(k) => Some(k.to_vec()),
            // The caller owns its result; this is one bounded chunk, not a whole-set conversion.
            UnitChunk::SharedKeys(k) => Some(
                k.iter()
                    .map(|key| key.as_ref().to_vec().into_boxed_slice())
                    .collect(),
            ),
            UnitChunk::Partial(..) | UnitChunk::Branch(_, None) => None,
            UnitChunk::Branch(_, Some(inner)) => inner.whole_keys(),
        }
    }

    /// Predicate over `exprs` matching exactly the chunk's keys, plus its parameters.
    pub fn filter(&self, exprs: &[String]) -> (String, Vec<mysql_async::Value>) {
        self.filter_typed(exprs, &[])
    }

    /// [`Self::filter`] with the unit column kinds. A partial chunk first selects only its shared
    /// positions, then renders the inner keys with the same implementation as a whole chunk.
    ///
    /// Cost (guard R3): one `match` over [`Self::filter_in`] in the MySQL family, which is every
    /// production call of the key filter on this tree; its callers, their frequency and bounds
    /// are listed there.
    pub fn filter_typed(
        &self,
        exprs: &[String],
        kinds: &[UnitKind],
    ) -> (String, Vec<mysql_async::Value>) {
        match self.filter_in(crate::dialect::Family::Mysql, exprs, kinds, 1) {
            Ok(filter) => filter,
            Err(_) => unreachable!("the MySQL family spells every key filter"),
        }
    }

    /// [`Self::filter_typed`] in `family`'s SQL. The shape of the filter (ranges, `IN` lists, the
    /// NULL parts) is the same on every family; its leaves are the family's: the parameter of a key
    /// part ([`crate::dialect::param::write_key`], numbered from `first` where the family numbers
    /// them), the NULL-safe equality ([`crate::dialect::param::null_safe_eq`]) and the TIMESTAMP
    /// window ([`crate::dialect::param::local_time_window`]). `Err`: a key the family has no
    /// certain way to match, named. Writes text only: no tokenizing, parsing or tree walk.
    ///
    /// Cost (guard R3). C = the unit (or row-key) columns of the layout, fixed at plan time;
    /// P = the chunk's keys. One call is O(C + P*C): C expressions parenthesized, then O(1) per
    /// key part (`write_key`, `null_safe_eq`, `local_time_window` are one `match` each). It
    /// allocates the parenthesized expressions, the two partition lists, the filter `String`
    /// (its `IN` list and each NULL-safe leaf sized once, exactly on the MySQL family) and the
    /// bind `Vec`; a partial chunk also its positions' expressions and kinds (O(positions)); a
    /// UNION ALL branch chunk (`UnitChunk::Branch`) one more `String`, its inner filter (or
    /// `TRUE`) wrapped in the literal branch scope, with no parameter.
    /// Two callers pass the plan's own family (`mv::chunk_units_sql`, `Dedup::hop_sql`, clean AST
    /// B2); every plan the engine runs is a MySQL-family plan on this tree (a PostgreSQL source
    /// refuses a build until E3), so the work below is the MySQL family's. Every caller, by
    /// frequency and the bound of P:
    ///
    /// * once per chunk, P <= `query_chunk.min(MAX_FILTER_PARAMS / C)`: `mv::read_source`
    ///   (`src/mv.rs:2282`, from the refresh, sweep, supervisor and source-session chunk reads),
    ///   `mv::chunk_units_sql` (`src/mv.rs:2511`), `mv::read_old` through
    ///   `target::unit_filter` (`src/mv.rs:3155`), and `target::mysql::read_materialized`
    ///   (`src/target/mysql.rs:701`, the name and lineage lookups' chunks, `name_chunk_per`);
    /// * once per DELETE statement, P <= `MAX_PARAMS / C` (`mv::delete_keys`, `src/mv.rs:1484`)
    ///   or `MAX_PARAMS / C / 4` (`mv::delete_vanished_keys`, `src/mv.rs:1586`), both also cut
    ///   at `batch_bytes`, through `target::unit_filter` (`src/target/mysql.rs:79`);
    /// * per item, P = 1: once per delete step of `mv::delete_rows_exact` (`src/mv.rs:1631`,
    ///   steps <= the chunk's surplus row values), once per moved row of `mv::move_rows_exact`
    ///   (`src/mv.rs:3685`, keyless) and of `mv::move_rows` (`src/mv.rs:3839`, keyed, through
    ///   `target::unit_filter`). Each renders one key: O(C), with a filter `String` of O(C)
    ///   bytes and C bind values (three for a local-time TIMESTAMP part), on the statement the
    ///   step or row already sends.
    ///
    /// Measured against main 55890ac5's renderer (verbatim in the tests) for each of these
    /// shapes, at P = 1, 40, 1000 (the default `query_chunk`) and the parameter bound (60000
    /// keys of one column, 20000 of three): the same text and parameters, no more allocations
    /// and no more bytes (`key_filter_allocates_no_more_than_before`).
    pub(crate) fn filter_in(
        &self,
        family: crate::dialect::Family,
        exprs: &[String],
        kinds: &[UnitKind],
        first: usize,
    ) -> Result<(String, Vec<mysql_async::Value>), crate::dialect::Unsupported> {
        if let UnitChunk::Branch(branch, inner) = self {
            let (filter, params) = match inner {
                Some(inner) => inner.filter_in(family, exprs, kinds, first)?,
                None => ("TRUE".to_string(), Vec::new()),
            };
            return Ok((format!("({filter}) AND (_lv_branch = {branch})"), params));
        }
        if let UnitChunk::Partial(at, c) = self {
            let exprs: Vec<String> = at.iter().map(|&u| exprs[u].clone()).collect();
            let kinds: Vec<UnitKind> = at
                .iter()
                .map(|&u| kinds.get(u).copied().unwrap_or_default())
                .collect();
            return c.keys_ref().filter_in(family, &exprs, &kinds, first);
        }
        self.keys_ref().filter_in(family, exprs, kinds, first)
    }
}

impl UnitChunkKeys {
    pub(crate) fn keys_ref(&self) -> UnitChunkKeysRef<'_> {
        match self {
            UnitChunkKeys::Ints(v) => UnitChunkKeysRef::Ints(v),
            UnitChunkKeys::Keys(v) => UnitChunkKeysRef::Keys(v),
            UnitChunkKeys::SharedKeys(v) => UnitChunkKeysRef::SharedKeys(v),
        }
    }

    pub fn insert_into(&self, set: &mut UnitSet) {
        self.keys_ref().insert_into(set);
    }

    pub fn filter_typed(
        &self,
        exprs: &[String],
        kinds: &[UnitKind],
    ) -> (String, Vec<mysql_async::Value>) {
        self.keys_ref().filter_typed(exprs, kinds)
    }
}

impl UnitChunkKeysRef<'_> {
    /// Adds the chunk's keys to `set` (carry-over of a failed chunk).
    fn insert_into(self, set: &mut UnitSet) {
        match self {
            UnitChunkKeysRef::Ints(v) => {
                for &i in v {
                    set.insert_int(i);
                }
            }
            UnitChunkKeysRef::Keys(v) => {
                for k in v {
                    set.insert(k.clone());
                }
            }
            UnitChunkKeysRef::SharedKeys(v) => {
                for k in v {
                    set.insert_shared(Arc::clone(k));
                }
            }
        }
    }

    fn len(self) -> usize {
        match self {
            UnitChunkKeysRef::Ints(v) => v.len(),
            UnitChunkKeysRef::Keys(v) => v.len(),
            UnitChunkKeysRef::SharedKeys(v) => v.len(),
        }
    }

    /// [`Self::filter_in`] in the MySQL family's SQL.
    fn filter_typed(
        self,
        exprs: &[String],
        kinds: &[UnitKind],
    ) -> (String, Vec<mysql_async::Value>) {
        match self.filter_in(crate::dialect::Family::Mysql, exprs, kinds, 1) {
            Ok(filter) => filter,
            Err(_) => unreachable!("the MySQL family spells every key filter"),
        }
    }

    /// Renders the non-partial keys. Integer runs become `BETWEEN` ranges and inline literals (no
    /// parameters), NULL key components `IS NULL` literals. Every expression is parenthesized: a
    /// unit can be `NOT a`, `a OR b` or `a BETWEEN b AND c`.
    ///
    /// `kinds[i]` (default [`UnitKind::Plain`]) tells how the keys of `exprs[i]` are bound:
    ///
    /// * [`UnitKind::Timestamp`]: the keys are local datetimes of the session's time zone,
    ///   matched by local time within an hour around the key: in a DST fall-back hour one local
    ///   time is two instants, and an index lookup of `ts = ?` finds only the first of them (a
    ///   scan compares local times and finds both).
    /// * [`UnitKind::Json`]: the keys are JSON texts, bound as `CAST(? AS JSON)`. MySQL groups
    ///   JSON-equal values (`{"a": 1}` with `{"a": 1.0}`) and compares a JSON column with a plain
    ///   string parameter as text, so a plain `doc IN (?)` never finds the group's rows. On
    ///   MariaDB JSON is LONGTEXT and never of this kind. A composite key with a JSON part is
    ///   matched key by key (`(g) <=> ? AND (doc) <=> CAST(? AS JSON)`), never in the row IN:
    ///   MySQL compares JSON by representation in a row IN list of two or more tuples.
    ///
    /// Written in `family`'s SQL, parameters numbered from `first` (see [`UnitChunk::filter_in`]).
    ///
    /// Cost (guard R3): O(C + P*C) per call and the allocations listed at
    /// [`UnitChunk::filter_in`]. Its callers are that function's (every call on this tree) and
    /// [`Self::filter_typed`], which only `UnitChunkKeys::filter` / `filter_typed` reach, and no
    /// code calls those on this tree.
    fn filter_in(
        self,
        family: crate::dialect::Family,
        exprs: &[String],
        kinds: &[UnitKind],
        first: usize,
    ) -> Result<(String, Vec<mysql_async::Value>), crate::dialect::Unsupported> {
        let exprs: Vec<String> = exprs.iter().map(|e| format!("({e})")).collect();
        match self {
            UnitChunkKeysRef::Ints(v) => {
                let e = &exprs[0];
                let mut singles = Vec::new();
                let mut parts = Vec::new();
                let mut i = 0;
                while i < v.len() {
                    let mut j = i;
                    while j + 1 < v.len() && v[j + 1] == v[j] + 1 {
                        j += 1;
                    }
                    if j - i >= 3 {
                        parts.push(format!("{e} BETWEEN {} AND {}", v[i], v[j]));
                    } else {
                        singles.extend(v[i..=j].iter().map(|x| x.to_string()));
                    }
                    i = j + 1;
                }
                if !singles.is_empty() {
                    parts.push(format!("{e} IN ({})", singles.join(",")));
                }
                Ok((or_join(parts), Vec::new()))
            }
            UnitChunkKeysRef::Keys(keys) => filter_key_slices_in(
                keys.iter().map(|k| k.as_ref()),
                family,
                &exprs,
                kinds,
                first,
            ),
            UnitChunkKeysRef::SharedKeys(keys) => filter_key_slices_in(
                keys.iter().map(|k| k.as_ref()),
                family,
                &exprs,
                kinds,
                first,
            ),
        }
    }
}

/// Render either representation of a multi-column key with the same family-aware filter.
fn filter_key_slices_in<'a>(
    keys: impl Iterator<Item = &'a [Datum]>,
    family: crate::dialect::Family,
    exprs: &[String],
    kinds: &[UnitKind],
    first: usize,
) -> Result<(String, Vec<mysql_async::Value>), crate::dialect::Unsupported> {
    use crate::dialect::param::{key_len, local_time_window, null_safe_eq, write_key};
    let kind = |i: usize| kinds.get(i).copied().unwrap_or_default();
    let json = |i: usize| kind(i) == UnitKind::Json;
    let local = |i: usize, d: &Datum| {
        kind(i) == UnitKind::Timestamp && matches!(d, Datum::Date(y, m, ..) if *y != 0 || *m != 0)
    };
    // The parameter of a key part of unit `i`, and the number of the next one.
    let mut next = first;
    let param = |out: &mut String, i: usize, next: &mut usize| {
        write_key(family, json(i), *next, out);
        *next += 1;
    };
    let mut params = Vec::new();
    let mut parts = Vec::new();
    let tupled = exprs.len() != 1;
    // Keys with a NULL need a null-safe match. So do TIME keys: on MySQL an `IN` list
    // of two or more TIME(fsp > 0) parameters matches nothing. So does a composite key with a
    // JSON part: MySQL compares JSON by value in `(doc) <=> CAST(? AS JSON)` and in a one-column
    // `IN`, but by representation in a row-constructor `IN` of two or more tuples, which misses
    // the rows of a JSON-equal group spelled otherwise (`{"a": 1.0}` for the key `{"a": 1}`).
    let (null_safe, plain): (Vec<&[Datum]>, Vec<&[Datum]>) = keys.partition(|k| {
        k.iter().enumerate().any(|(i, d)| {
            matches!(d, Datum::Null | Datum::Time(..)) || local(i, d) || (tupled && json(i))
        })
    });
    if !plain.is_empty() {
        let lhs = if exprs.len() == 1 {
            exprs[0].clone()
        } else {
            format!("({})", exprs.join(", "))
        };
        // `?` / `(?,?)` per key, comma-separated, in one buffer sized once: exactly
        // on the MySQL family, by the widest parameter number where they are numbered.
        let widest = first + plain.len() * exprs.len();
        let tuple = (0..exprs.len())
            .map(|i| key_len(family, json(i), widest))
            .sum::<usize>()
            + exprs.len().saturating_sub(1)
            + 2 * usize::from(tupled);
        let mut items = String::with_capacity(plain.len() * (tuple + 1) - 1);
        for j in 0..plain.len() {
            if j > 0 {
                items.push(',');
            }
            if tupled {
                items.push('(');
            }
            for i in 0..exprs.len() {
                if i > 0 {
                    items.push(',');
                }
                param(&mut items, i, &mut next);
            }
            if tupled {
                items.push(')');
            }
        }
        parts.push(format!("{lhs} IN ({items})"));
        for k in &plain {
            params.extend(k.iter().map(Datum::to_value));
        }
    }
    for k in null_safe {
        let mut conj = Vec::with_capacity(exprs.len());
        for (i, (e, d)) in exprs.iter().zip(k.iter()).enumerate() {
            if matches!(d, Datum::Null) {
                // A literal, never `<=> ?` bound to NULL: MySQL-family servers run
                // that prepared comparison on a NULLable UNIQUE index as a one-row
                // lookup and miss the other NULL rows.
                conj.push(format!("{e} IS NULL"));
            } else if local(i, d) {
                // The MySQL family's form: the window is refused on any other.
                local_time_window(family)?;
                conj.push(format!(
                    "{e} BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR \
                     AND CAST({e} AS DATETIME(6)) = ?"
                ));
                next += 3;
                params.extend([d.to_value(), d.to_value(), d.to_value()]);
            } else {
                let eq = null_safe_eq(family);
                let len = e.len() + eq.len() + key_len(family, json(i), next);
                let mut c = String::with_capacity(len);
                c.push_str(e);
                c.push_str(eq);
                param(&mut c, i, &mut next);
                conj.push(c);
                params.push(d.to_value());
            }
        }
        parts.push(format!("({})", conj.join(" AND ")));
    }
    Ok((or_join(parts), params))
}

/// Main 55890ac5's key filter, verbatim: the reference of the test
/// `key_filter_allocates_no_more_than_before`. `UnitChunk::filter_typed` (src/accumulate.rs:285-299
/// of that commit) and the renderer it calls, `UnitChunkKeysRef::filter_typed` (:373-464), renamed
/// `filter_typed_main`. The one other change: a partial chunk's inner keys are rendered by
/// `c.keys_ref().filter_typed_main(..)`, where main called `UnitChunkKeys::filter_typed`, whose
/// whole body is `self.keys_ref().filter_typed(..)`.
#[cfg(test)]
impl UnitChunk {
    fn filter_typed_main(
        &self,
        exprs: &[String],
        kinds: &[UnitKind],
    ) -> (String, Vec<mysql_async::Value>) {
        if let UnitChunk::Partial(at, c) = self {
            let exprs: Vec<String> = at.iter().map(|&u| exprs[u].clone()).collect();
            let kinds: Vec<UnitKind> = at
                .iter()
                .map(|&u| kinds.get(u).copied().unwrap_or_default())
                .collect();
            return c.keys_ref().filter_typed_main(&exprs, &kinds);
        }
        self.keys_ref().filter_typed_main(exprs, kinds)
    }
}

#[cfg(test)]
impl UnitChunkKeysRef<'_> {
    fn filter_typed_main(
        self,
        exprs: &[String],
        kinds: &[UnitKind],
    ) -> (String, Vec<mysql_async::Value>) {
        let exprs: Vec<String> = exprs.iter().map(|e| format!("({e})")).collect();
        match self {
            UnitChunkKeysRef::Ints(v) => {
                let e = &exprs[0];
                let mut singles = Vec::new();
                let mut parts = Vec::new();
                let mut i = 0;
                while i < v.len() {
                    let mut j = i;
                    while j + 1 < v.len() && v[j + 1] == v[j] + 1 {
                        j += 1;
                    }
                    if j - i >= 3 {
                        parts.push(format!("{e} BETWEEN {} AND {}", v[i], v[j]));
                    } else {
                        singles.extend(v[i..=j].iter().map(|x| x.to_string()));
                    }
                    i = j + 1;
                }
                if !singles.is_empty() {
                    parts.push(format!("{e} IN ({})", singles.join(",")));
                }
                (or_join(parts), Vec::new())
            }
            UnitChunkKeysRef::Keys(keys) => {
                filter_key_slices_main(keys.iter().map(|k| k.as_ref()), &exprs, kinds)
            }
            UnitChunkKeysRef::SharedKeys(keys) => {
                filter_key_slices_main(keys.iter().map(|k| k.as_ref()), &exprs, kinds)
            }
        }
    }
}

#[cfg(test)]
fn filter_key_slices_main<'a>(
    keys: impl Iterator<Item = &'a [Datum]>,
    exprs: &[String],
    kinds: &[UnitKind],
) -> (String, Vec<mysql_async::Value>) {
    let kind = |i: usize| kinds.get(i).copied().unwrap_or_default();
    let local = |i: usize, d: &Datum| {
        kind(i) == UnitKind::Timestamp && matches!(d, Datum::Date(y, m, ..) if *y != 0 || *m != 0)
    };
    // Parameter placeholder for a key of unit `i`.
    let param = |i: usize| match kind(i) {
        UnitKind::Json => "CAST(? AS JSON)",
        _ => "?",
    };
    let mut params = Vec::new();
    let mut parts = Vec::new();
    // Keys with a NULL need a null-safe match. So do TIME keys: on MySQL an `IN` list
    // of two or more TIME(fsp > 0) parameters matches nothing.
    let (null_safe, plain): (Vec<&[Datum]>, Vec<&[Datum]>) = keys.partition(|k| {
        k.iter()
            .enumerate()
            .any(|(i, d)| matches!(d, Datum::Null | Datum::Time(..)) || local(i, d))
    });
    if !plain.is_empty() {
        let holders: Vec<&str> = (0..exprs.len()).map(param).collect();
        let tuple = if exprs.len() == 1 {
            holders[0].to_string()
        } else {
            format!("({})", holders.join(","))
        };
        let lhs = if exprs.len() == 1 {
            exprs[0].clone()
        } else {
            format!("({})", exprs.join(", "))
        };
        let items: Vec<String> = plain.iter().map(|_| tuple.clone()).collect();
        parts.push(format!("{lhs} IN ({})", items.join(",")));
        for k in &plain {
            params.extend(k.iter().map(Datum::to_value));
        }
    }
    for k in null_safe {
        let mut conj = Vec::with_capacity(exprs.len());
        for (i, (e, d)) in exprs.iter().zip(k.iter()).enumerate() {
            if matches!(d, Datum::Null) {
                // A literal, never `<=> ?` bound to NULL: MySQL-family servers run
                // that prepared comparison on a NULLable UNIQUE index as a one-row
                // lookup and miss the other NULL rows.
                conj.push(format!("{e} IS NULL"));
            } else if local(i, d) {
                conj.push(format!(
                    "{e} BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR \
                     AND CAST({e} AS DATETIME(6)) = ?"
                ));
                params.extend([d.to_value(), d.to_value(), d.to_value()]);
            } else {
                conj.push(format!("{e} <=> {}", param(i)));
                params.push(d.to_value());
            }
        }
        parts.push(format!("({})", conj.join(" AND ")));
    }
    (or_join(parts), params)
}

fn or_join(parts: Vec<String>) -> String {
    match parts.len() {
        0 => "FALSE".to_string(),
        1 => parts.into_iter().next().unwrap(),
        _ => format!("({})", parts.join(" OR ")),
    }
}

/// Running totals for one `ViewDirty` subtree. A branch's totals have a weak link to its parent's
/// totals, so an insert or removal in a branch updates the root aggregate without walking either
/// the branch or the root. The link is weak: the parent owns the branch, never the other way round.
#[derive(Debug, Default)]
pub(crate) struct DirtyTotals {
    keys: AtomicUsize,
    bytes: AtomicUsize,
    pending: AtomicUsize,
    parent: Mutex<Weak<DirtyTotals>>,
}

impl DirtyTotals {
    fn parent(&self) -> Option<Arc<DirtyTotals>> {
        self.parent
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade()
    }

    fn set_parent(&self, parent: Option<&Arc<DirtyTotals>>) {
        *self.parent.lock().unwrap_or_else(|e| e.into_inner()) =
            parent.map_or_else(Weak::new, Arc::downgrade);
    }

    fn values(&self) -> (usize, usize, usize) {
        (
            self.keys.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
            self.pending.load(Ordering::Relaxed),
        )
    }

    fn store(&self, keys: usize, bytes: usize, pending: usize) {
        self.keys.store(keys, Ordering::Relaxed);
        self.bytes.store(bytes, Ordering::Relaxed);
        self.pending.store(pending, Ordering::Relaxed);
    }

    fn adjust_one(value: &AtomicUsize, delta: isize) {
        if delta >= 0 {
            value.fetch_add(delta as usize, Ordering::Relaxed);
        } else {
            value.fetch_sub(delta.unsigned_abs(), Ordering::Relaxed);
        }
    }

    /// Applies a signed delta to this subtree and, recursively, to its ancestors. Bulk
    /// rebalancing uses `store` below and applies only the root delta to the ancestors.
    fn adjust(&self, keys: isize, bytes: isize, pending: isize) {
        Self::adjust_one(&self.keys, keys);
        Self::adjust_one(&self.bytes, bytes);
        Self::adjust_one(&self.pending, pending);
        if let Some(parent) = self.parent() {
            parent.adjust(keys, bytes, pending);
        }
    }
}

/// Why an incremental view owes a whole-view rebuild.
///
/// The boolean `ViewDirty::rebuild` remains the fast path used by the refresh and floor code. This
/// sidecar records the cause without changing that decision: it is a small bit set, so marking or
/// merging a reason is O(1), and a buffer can retain more than one cause when events coalesce.
/// There is no lookup-overflow variant on this revision: lookup bounds are answered by chunking,
/// and no production setter turns one into `ViewDirty::rebuild`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RebuildReason {
    CascadingForeignKey,
    UnreadableImage,
    DerivationFailure,
    CascadeLayout,
    CascadeCacheDistrust,
    UntracedChange,
    BlindCascadeRoute,
    ShapeStaleReplacement,
    CoreUnknown,
    XaRowBudget,
    XaTableDrop,
    InFlightReplan,
    InFlightHandoff,
    BuildFailure,
    SwapLockWait,
    LagHandback,
    DefinitionChange,
    SourceSchemaChange,
    UpstreamReplaced,
    OperatorRequest,
    FullModeCadence,
    Startup,
    BinlogIncident,
    BinlogPurged,
    ViewTableLost,
    IndexRebuild,
    PlanRetry,
    /// A row image omitted a column that a route reads by position.
    ShortImage,
    /// Defensive compatibility for a legacy direct boolean write. Production setters use
    /// [`ViewDirty::mark_rebuild`], so this is an alarm rather than a silently guessed cause.
    Unknown,
}

impl RebuildReason {
    pub const ALL: [RebuildReason; 29] = [
        RebuildReason::CascadingForeignKey,
        RebuildReason::UnreadableImage,
        RebuildReason::DerivationFailure,
        RebuildReason::CascadeLayout,
        RebuildReason::CascadeCacheDistrust,
        RebuildReason::UntracedChange,
        RebuildReason::BlindCascadeRoute,
        RebuildReason::ShapeStaleReplacement,
        RebuildReason::CoreUnknown,
        RebuildReason::XaRowBudget,
        RebuildReason::XaTableDrop,
        RebuildReason::InFlightReplan,
        RebuildReason::InFlightHandoff,
        RebuildReason::BuildFailure,
        RebuildReason::SwapLockWait,
        RebuildReason::LagHandback,
        RebuildReason::DefinitionChange,
        RebuildReason::SourceSchemaChange,
        RebuildReason::UpstreamReplaced,
        RebuildReason::OperatorRequest,
        RebuildReason::FullModeCadence,
        RebuildReason::Startup,
        RebuildReason::BinlogIncident,
        RebuildReason::BinlogPurged,
        RebuildReason::ViewTableLost,
        RebuildReason::IndexRebuild,
        RebuildReason::PlanRetry,
        RebuildReason::ShortImage,
        RebuildReason::Unknown,
    ];

    /// Stable label used by logs, `/stats`, and Prometheus reason labels.
    pub const fn as_str(self) -> &'static str {
        match self {
            RebuildReason::CascadingForeignKey => "cascading-foreign-key",
            RebuildReason::UnreadableImage => "unreadable-image",
            RebuildReason::DerivationFailure => "derivation-failure",
            RebuildReason::CascadeLayout => "cascade-layout",
            RebuildReason::CascadeCacheDistrust => "cascade-cache-distrust",
            RebuildReason::UntracedChange => "untraced-change",
            RebuildReason::BlindCascadeRoute => "blind-cascade-route",
            RebuildReason::ShapeStaleReplacement => "shape-stale-replacement",
            RebuildReason::CoreUnknown => "core-unknown",
            RebuildReason::XaRowBudget => "xa-row-budget",
            RebuildReason::XaTableDrop => "xa-table-drop",
            RebuildReason::InFlightReplan => "in-flight-replan",
            RebuildReason::InFlightHandoff => "in-flight-handoff",
            RebuildReason::BuildFailure => "build-failure",
            RebuildReason::SwapLockWait => "swap-lock-wait",
            RebuildReason::LagHandback => "lag-handback",
            RebuildReason::DefinitionChange => "definition-change",
            RebuildReason::SourceSchemaChange => "source-schema-change",
            RebuildReason::UpstreamReplaced => "upstream-replaced",
            RebuildReason::OperatorRequest => "operator-request",
            RebuildReason::FullModeCadence => "full-mode-cadence",
            RebuildReason::Startup => "startup",
            RebuildReason::BinlogIncident => "binlog-incident",
            RebuildReason::BinlogPurged => "binlog-purged",
            RebuildReason::ViewTableLost => "view-table-lost",
            RebuildReason::IndexRebuild => "index-rebuild",
            RebuildReason::PlanRetry => "plan-retry",
            RebuildReason::ShortImage => "short-row-image",
            RebuildReason::Unknown => "unknown",
        }
    }
}

/// Test-only count of entries visited by the counted dirty-buffer mutation helpers. The full
/// recounts used by debug assertions deliberately do not call this counter.
#[cfg(test)]
pub(crate) mod dirty_work {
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

impl std::fmt::Display for RebuildReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A constant-size set of [`RebuildReason`] values.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct RebuildReasons(u64);

impl RebuildReasons {
    pub const fn one(reason: RebuildReason) -> Self {
        Self(1_u64 << reason as u8)
    }

    pub fn insert(&mut self, reason: RebuildReason) {
        self.0 |= 1_u64 << reason as u8;
    }

    pub fn contains(self, reason: RebuildReason) -> bool {
        self.0 & (1_u64 << reason as u8) != 0
    }

    pub fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub fn iter(self) -> impl Iterator<Item = RebuildReason> {
        RebuildReason::ALL
            .into_iter()
            .filter(move |reason| self.contains(*reason))
    }

    /// Formatting is done only when a build is started, never on the row hot path.
    pub fn labels(self) -> String {
        self.iter()
            .map(|reason| reason.as_str())
            .collect::<Vec<_>>()
            .join(",")
    }
}

impl std::ops::BitOrAssign for RebuildReasons {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

/// A fixed-size source coordinate for a rebuild reason. Names are resolved only when the
/// whole-refresh log line is written; no table string is allocated on the event path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RebuildTable {
    Plan(u16),
    Alias(u16),
    CascadeParent(u16),
    CascadeChild(u16),
    Unknown,
}

/// Buffered changes for one view (one plan version).
#[derive(Default, Debug)]
pub struct ViewDirty {
    pub units: UnitSet,
    /// Per alias: row images (membership columns) whose units still need a lookup query.
    pub images: Vec<KeySet>,
    /// Per derivation site ([`derive_site`]): rows of base-column values ([`derive_cols`]) of
    /// images whose layout left out a STORED generated column the site reads (a unit, an image
    /// column, a cascade's parent unit; C-01, #7). The refresh computes the missing values from
    /// them with one chunked statement per chunk (`Engine::derive_pending`) and then marks the
    /// units, or looks the images up, as usual. One `Key` per row, as every other set holds.
    pub derive: Vec<KeySet>,
    /// Per set of `ViewPlan::partial`: partial unit keys (every unit matching one is refreshed).
    pub partial: Vec<UnitSet>,
    /// Pinned cascade children (see `CascadeRoute::pinned`) whose parent key changed, as
    /// (presence column, FK value): `marks` asks the materialized table for the units holding
    /// such rows (the parent's old key), `holds` the sources (a key update into a pinned value).
    pub marks: MarkSet,
    pub holds: MarkSet,
    /// Mapped cascade children that vanished in a gap window but the refresh can NAME from the
    /// materialized table (see `CascadeRoute::name_cols`), as (route, the parent's old key): the
    /// refresh reads `SELECT DISTINCT <units> ... WHERE <name_cols> IN (<old keys>)` (an index
    /// range on the row-key index) and marks those units — one chunked read per (view, route) per
    /// flush, not one per key — instead of the whole-view refresh `mark_all` would cost.
    /// Deduplicated per (route, key), so a flush pays at most one bounded read per route.
    pub name_pending: NamePendingSet,
    /// Gap-window parent changes whose vanished children the route could NOT name (no
    /// `name_cols`), so the whole-view refresh stood (`ViewDirty::mark_all_gap`). A plain fact the
    /// feed reports on the buffer, of the same kind as [`Self::cascade_budget_events`]: kept by
    /// [`Self::take`] (a flush's copy is cleared by `finish_refresh` before the engine reads it, so
    /// a decision that rode along was erased before anyone could publish it) and taken by the
    /// engine's two publishers — `Engine::live_end` when the flush it decided completed, and
    /// `Engine::publish_stats` for the decisions made after the last refresh of the flush — each
    /// with a `take`, so the one decision is published exactly once. [`Self::merge`] deliberately
    /// does not carry it: a refresh that failed and merged its buffer back must not count the same
    /// decision again, and its retry pays (and counts) the read again on its own.
    pub gap_mark_all: u64,
    /// Full views: rebuild needed. Global views: recompute the single row.
    pub all: bool,
    /// Incremental views: affected units unknown; rebuild in the background.
    pub rebuild: bool,
    /// The typed causes of `rebuild`. Kept beside the boolean so existing fast-path checks stay
    /// unchanged; [`Self::mark_rebuild`] is the only production way to set the boolean.
    pub rebuild_reasons: RebuildReasons,
    /// First cause of the whole-view refresh, with its fixed-size source coordinate.
    pub(crate) all_cause: Option<(RebuildReason, RebuildTable)>,
    /// First cause of the background rebuild, retained when UNION converts it to a branch read.
    pub(crate) rebuild_cause: Option<(RebuildReason, RebuildTable)>,
    /// Marks counted for the view's statistics (stays with the buffer on [`Self::take`], not
    /// carried by [`Self::merge`]; folded and reset once per flush).
    pub tally: Tally,
    /// Per-version cascade cache (`crate::cascade`): kept by `take`, dropped by `merge`.
    pub cache: crate::cascade::Cache,
    /// Estimated bytes the kept child rows of `cache` occupy (review R-01, budget PR M4):
    /// maintained by the put/child/parent call sites below (`cache_child`, `cache_parent`) so the
    /// byte budget `Config::mem.cascade_hold_bytes` has a bound that acts. Not malloc accounting:
    /// `kept_entry_bytes` is a deterministic estimate over the stored values, so a removal
    /// subtracts exactly what the insertion of the same entry added (the entry is looked up by
    /// key before removal). Kept with `cache` by `take`; not carried by `merge` (the `cache`
    /// rule). Cost: per kept row event, two hash lookups and one size walk over the row's datums
    /// — no allocation; per parent change, one pass over the moved FK bucket, which
    /// `Cache::parent` pays anyway; per flush and process, nothing: the shared `cascade` gauge
    /// (`crate::metrics::HeldGauge`) is charged by [`KeptBytes`] at the moment the bytes are kept
    /// and given back the moment they leave, so publishing them is one atomic load at scrape time
    /// and no pass at all per flush (review R-7.2 / #599).
    pub cache_bytes: KeptBytes,
    /// Per mapped cascade route: the byte budget stopped keeping its rows, so the map cannot
    /// vouch that it names every child under a parent key (rows skipped at keep time, and the
    /// build's seed read skipped rows too). A parent change on such a route does not trust the
    /// map alone: the route names the units from the materialized table where it can
    /// (`name_cascade`), else the whole view is refreshed in place (`mark_all_gap`) — a refresh,
    /// never a rebuild (owner rule), and `all` coalesces so N parent changes in one flush cost
    /// one refresh. The latch heals when the route is seeded again (a build), never while it
    /// keeps rows the budget has not accounted for. Kept with `cache` by `take`; not carried by
    /// `merge`.
    pub cascade_budget_gap: Vec<bool>,
    /// Times the byte budget made a decision on `cache` since the last report (a skipped keep,
    /// or a gap-forced name read / whole-view refresh at a parent change): a fact on the buffer
    /// that the engine reports into the `decisions` of the `cascade` kind of the shared
    /// `crate::metrics::HeldGauge` in `publish_stats`, never counted in accumulate itself (the
    /// `gap_mark_all` pattern). Kept with `tally` by `take`; not carried by `merge`.
    pub cascade_budget_events: u64,
    /// Per-branch dirty buffers of a UNION ALL view. Empty for an ordinary plan; a synthetic
    /// UNION plan keeps one buffer per analyzer branch so a table event can feed only the branches
    /// that read it.
    pub branches: Vec<ViewDirty>,
    /// Running totals for this subtree. Kept private: collection fields are mutated through the
    /// counted helpers below (or rebalanced after a bulk refresh), and debug builds check the
    /// totals against a full recount.
    pub(crate) totals: Arc<DirtyTotals>,
}

fn for_each_bounded<T>(iter: impl Iterator<Item = T>, left: &mut usize, mut f: impl FnMut(T)) {
    for value in iter {
        if *left == 0 {
            break;
        }
        f(value);
        *left -= 1;
    }
}

/// Removes only the claimed keys. Both sides are sets with the foldhash hasher, so this is
/// O(claimed) lookups and never walks the destination's remaining entries.
fn remove_claimed<T: Eq + std::hash::Hash>(
    values: &mut HashSet<T, foldhash::fast::RandomState>,
    claimed: &HashSet<T, foldhash::fast::RandomState>,
) -> usize {
    let mut removed = 0;
    for value in claimed {
        if values.remove(value) {
            removed += 1;
        }
    }
    removed
}

impl ViewDirty {
    /// An empty buffer for a plan with `aliases` aliases.
    pub fn for_aliases(aliases: usize) -> ViewDirty {
        ViewDirty {
            images: vec![KeySet::default(); aliases],
            ..Default::default()
        }
    }

    /// A buffer for a plan, including one nested buffer per UNION ALL branch.
    pub fn for_plan(plan: &ViewPlan) -> ViewDirty {
        let mut out = ViewDirty::for_aliases(plan.aliases.len());
        if let Some(branches) = &plan.branches {
            out.branches = branches
                .plans
                .iter()
                .map(|p| ViewDirty::for_aliases(p.aliases.len()))
                .collect();
        }
        // All branches are empty at construction; this only links their running totals to the root.
        out.rebalance();
        out
    }

    /// Marks an incremental whole-view rebuild and records its cause.
    ///
    /// Cost (guard R3): O(1) at every call site — one boolean store and one shift/bit-OR in the
    /// fixed `u64` sidecar. `RebuildReason` is a Copy enum, so passing it allocates nothing; the
    /// marking itself issues no query and walks no collection. The enclosing feed's row/key work
    /// and its plan-time collection bounds are stated at that site, not hidden in this helper.
    #[inline]
    pub fn mark_rebuild(&mut self, reason: RebuildReason) {
        self.mark_rebuild_at(reason, RebuildTable::Unknown);
    }

    /// Marks a rebuild and records its first source coordinate. Cost: O(1), one fixed-size
    /// first-cause store only while unset and one bit OR; no allocation or collection walk.
    #[inline]
    pub fn mark_rebuild_at(&mut self, reason: RebuildReason, table: RebuildTable) {
        if !self.rebuild {
            self.rebuild_cause = None;
        }
        self.rebuild = true;
        self.rebuild_reasons.insert(reason);
        if self.rebuild_cause.is_none() {
            self.rebuild_cause = Some((reason, table));
        }
    }

    /// Marks a whole-view refresh and records its first cause without changing rebuild debt.
    /// Cost: O(1), one fixed-size first-cause store only while unset; no allocation.
    #[inline]
    pub(crate) fn mark_all_with_reason(
        &mut self,
        reason: RebuildReason,
        table: RebuildTable,
    ) {
        if !self.all {
            self.all_cause = None;
        }
        self.all = true;
        if self.all_cause.is_none() {
            self.all_cause = Some((reason, table));
        }
    }

    /// The plan-aware form, retaining the global aggregate's one-row tally.
    #[inline]
    pub(crate) fn mark_all_plan_with_reason(
        &mut self,
        plan: &ViewPlan,
        reason: RebuildReason,
        table: RebuildTable,
    ) {
        if matches!(plan.mode, Mode::Global) {
            self.tally.id(!self.all);
        }
        self.mark_all_with_reason(reason, table);
    }

    /// Carries an existing whole-view cause into a branch without inventing a new trigger.
    #[inline]
    pub(crate) fn inherit_all_cause(&mut self, cause: Option<(RebuildReason, RebuildTable)>) {
        let was_all = self.all;
        self.all = true;
        if !was_all && self.all_cause.is_none() {
            self.all_cause = cause;
        }
    }

    /// Converts branch rebuild debt to a branch whole read, retaining its first cause.
    #[inline]
    pub(crate) fn convert_rebuild_to_all(&mut self) {
        let cause = self.rebuild_cause;
        let was_all = self.all;
        self.rebuild = false;
        self.rebuild_reasons = RebuildReasons::default();
        self.rebuild_cause = None;
        self.all = true;
        if !was_all && self.all_cause.is_none() {
            self.all_cause = cause;
        }
    }

    /// Clears the whole-view debt and its refresh-log cause, leaving background rebuild debt.
    #[inline]
    pub(crate) fn clear_all(&mut self) {
        self.all = false;
        self.all_cause = None;
    }

    /// Restores a whole-view ask saved before a failed refresh, including its first cause.
    #[inline]
    pub(crate) fn restore_all(
        &mut self,
        all: bool,
        cause: Option<(RebuildReason, RebuildTable)>,
    ) {
        if all && !self.all {
            self.all_cause = cause;
        }
        self.all |= all;
    }

    /// Carries an already-owed rebuild without inventing a new cause. This is used when a round
    /// cannot start its build yet or when a build hands its debt to the next version.
    #[inline]
    pub fn inherit_rebuild(&mut self, other: &ViewDirty) {
        if other.rebuild {
            let was_rebuild = self.rebuild;
            self.rebuild = true;
            self.rebuild_reasons |= other.reasons_for_build();
            if !was_rebuild {
                self.rebuild_cause = other.rebuild_cause;
            }
        }
    }

    /// Reasons to report for a build. A legacy boolean with no sidecar is explicitly `unknown`,
    /// never silently relabelled as a row-level cause. A buffer with no rebuild owes no reason,
    /// even if an older propagation path left a sidecar behind.
    pub fn reasons_for_build(&self) -> RebuildReasons {
        if !self.rebuild {
            RebuildReasons::default()
        } else if self.rebuild_reasons.is_empty() {
            RebuildReasons::one(RebuildReason::Unknown)
        } else {
            self.rebuild_reasons
        }
    }

    /// Clones at most `limit` keyed entries, leaving the rest of the source untouched. UNION lag
    /// debt uses this at a refresh or retry boundary: the unrecorded keys stay in the source buffer
    /// and are offered on a later round. The insertion helpers maintain the new buffer's totals and
    /// supply the test-only work count; no full source collection is cloned or walked.
    pub(crate) fn clone_keys_bounded(&self, limit: usize) -> ViewDirty {
        let mut out = ViewDirty::for_aliases(self.images.len());
        out.all = self.all;
        out.rebuild = self.rebuild;
        out.rebuild_reasons = self.rebuild_reasons;
        out.all_cause = self.all_cause;
        out.rebuild_cause = self.rebuild_cause;
        let mut left = limit.max(1);
        self.clone_keys_bounded_into(&mut out, &mut left);
        out.rebalance();
        out
    }

    /// Builds an ordinary lag retry buffer from at most `limit` entries of its whole and partial
    /// unit sets. The source sets stay untouched, and one shared bound covers both shapes, so a
    /// retry never copies the target's whole pending debt. The insertion helpers maintain the new
    /// buffer's totals and supply the test-only work count.
    pub(crate) fn from_units_bounded(
        units: &UnitSet,
        partial: &[UnitSet],
        aliases: usize,
        limit: usize,
    ) -> ViewDirty {
        let mut out = ViewDirty::for_aliases(aliases);
        let mut left = limit.max(1);
        for_each_bounded(units.ints.iter(), &mut left, |v| {
            out.insert_unit_int(crate::intset::to_i64(v));
        });
        for_each_bounded(units.keys.iter(), &mut left, |key| {
            out.insert_unit_key(key.clone());
        });
        for (set, partial) in partial.iter().enumerate() {
            for_each_bounded(partial.ints.iter(), &mut left, |v| {
                out.insert_partial_int(set, crate::intset::to_i64(v));
            });
            for_each_bounded(partial.keys.iter(), &mut left, |key| {
                out.insert_partial_key(set, key.clone());
            });
        }
        out.rebalance();
        out
    }

    /// Clones every keyed entry and flag: O(the entries of `self`), never of a buffer the copy is
    /// later merged into. A lagging UNION target's share of one refresh's resolved branch set.
    pub(crate) fn clone_keys(&self) -> ViewDirty {
        self.clone_keys_bounded(usize::MAX)
    }

    fn clone_keys_bounded_into(&self, out: &mut ViewDirty, left: &mut usize) {
        for_each_bounded(self.units.ints.iter(), left, |v| {
            out.insert_unit_int(crate::intset::to_i64(v));
        });
        for_each_bounded(self.units.keys.iter(), left, |key| {
            out.insert_unit_key(key.clone());
        });
        for (set, partial) in self.partial.iter().enumerate() {
            for_each_bounded(partial.ints.iter(), left, |v| {
                out.insert_partial_int(set, crate::intset::to_i64(v));
            });
            for_each_bounded(partial.keys.iter(), left, |key| {
                out.insert_partial_key(set, key.clone());
            });
        }
        for (alias, keys) in self.images.iter().enumerate() {
            for_each_bounded(keys.iter(), left, |key| {
                out.insert_image(alias, (*key).clone());
            });
        }
        for (site, keys) in self.derive.iter().enumerate() {
            for_each_bounded(keys.iter(), left, |key| {
                out.insert_derive(site, (*key).clone());
            });
        }
        for_each_bounded(self.marks.iter(), left, |mark| {
            if out.marks.insert(mark.clone()) {
                out.account_insert(KEY_BYTES, false);
            }
        });
        for_each_bounded(self.holds.iter(), left, |hold| {
            if out.holds.insert(hold.clone()) {
                out.account_insert(KEY_BYTES, false);
            }
        });
        for_each_bounded(self.name_pending.iter(), left, |name| {
            if out.name_pending.insert(name.clone()) {
                out.account_insert(KEY_BYTES, false);
            }
        });
        for (branch, source) in self.branches.iter().enumerate() {
            if out.branches.len() <= branch {
                out.branches.resize_with(branch + 1, ViewDirty::default);
            }
            let target = &mut out.branches[branch];
            if target.images.len() < source.images.len() {
                target
                    .images
                    .resize_with(source.images.len(), KeySet::default);
            }
            target.all = source.all;
            target.rebuild = source.rebuild;
            target.rebuild_reasons = source.rebuild_reasons;
            target.all_cause = source.all_cause;
            target.rebuild_cause = source.rebuild_cause;
            source.clone_keys_bounded_into(target, left);
        }
    }

    /// Removes exactly the keyed entries in `claimed` from this buffer. This is the counterpart of
    /// [`Self::clone_keys_bounded`], so a bounded retry can leave every later key owed. Running
    /// totals are adjusted at each removal rather than recomputed over the remaining buffer.
    pub(crate) fn subtract_keys(&mut self, claimed: &ViewDirty) {
        for v in claimed.units.ints.iter() {
            self.remove_unit_int(crate::intset::to_i64(v));
        }
        for key in &claimed.units.keys {
            self.remove_unit(key.as_slice());
        }
        for (set, partial) in claimed.partial.iter().enumerate() {
            for v in partial.ints.iter() {
                self.remove_partial_int(set, crate::intset::to_i64(v));
            }
            for key in &partial.keys {
                self.remove_partial(set, key.as_slice());
            }
        }
        for (alias, keys) in claimed.images.iter().enumerate() {
            for key in keys {
                self.remove_image(alias, key);
            }
        }
        for (site, keys) in claimed.derive.iter().enumerate() {
            for key in keys {
                self.remove_derive(site, key);
            }
        }
        let removed = remove_claimed(&mut self.marks, &claimed.marks);
        self.account_vec_removal(removed);
        let removed = remove_claimed(&mut self.holds, &claimed.holds);
        self.account_vec_removal(removed);
        let removed = remove_claimed(&mut self.name_pending, &claimed.name_pending);
        self.account_vec_removal(removed);
        if claimed.all {
            self.clear_all();
            self.rebuild = false;
            self.rebuild_cause = None;
        } else {
            self.rebuild &= !claimed.rebuild;
            if !self.rebuild {
                self.rebuild_cause = None;
            }
        }
        if claimed.all || claimed.rebuild {
            self.rebuild_reasons = RebuildReasons::default();
            self.rebuild_cause = None;
        }
        for (branch, claimed) in claimed.branches.iter().enumerate() {
            if let Some(dirty) = self.branches.get_mut(branch) {
                dirty.subtract_keys(claimed);
            }
        }
    }

    fn account_vec_removal(&self, removed: usize) {
        if removed == 0 {
            return;
        }
        self.account(-(removed as isize), -((removed * KEY_BYTES) as isize), 0);
        #[cfg(test)]
        dirty_work::visit(removed);
    }

    /// Builds debt for exactly one failed refresh batch. The batch is borrowed because several
    /// targets can fail on the same `Arc`'d chunk; only its keys are copied, never the branch's
    /// other owed collections. Partial chunks retain their partial-set position.
    pub(crate) fn from_batch(batch: &UnitChunk, plan: &ViewPlan) -> ViewDirty {
        let mut out = ViewDirty::for_aliases(plan.aliases.len());
        out.insert_batch(batch, plan, None);
        out.rebalance();
        out
    }

    fn insert_keys_batch(&mut self, batch: UnitChunkKeysRef<'_>, partial: Option<usize>) {
        match batch {
            UnitChunkKeysRef::Ints(values) => {
                for &value in values {
                    if let Some(set) = partial {
                        self.insert_partial_int(set, value);
                    } else {
                        self.insert_unit_int(value);
                    }
                }
            }
            UnitChunkKeysRef::Keys(keys) => {
                for key in keys {
                    if let Some(set) = partial {
                        self.insert_partial(set, key.clone());
                    } else {
                        self.insert_unit(key.clone());
                    }
                }
            }
            UnitChunkKeysRef::SharedKeys(keys) => {
                for key in keys {
                    let key = UnitKey::Shared(Arc::clone(key));
                    if let Some(set) = partial {
                        self.insert_partial_key(set, key);
                    } else {
                        self.insert_unit_key(key);
                    }
                }
            }
        }
    }

    fn insert_batch(&mut self, batch: &UnitChunk, plan: &ViewPlan, partial: Option<usize>) {
        match batch {
            UnitChunk::Ints(values) => {
                self.insert_keys_batch(UnitChunkKeysRef::Ints(values), partial);
            }
            UnitChunk::Keys(keys) => {
                self.insert_keys_batch(UnitChunkKeysRef::Keys(keys), partial);
            }
            UnitChunk::SharedKeys(keys) => {
                self.insert_keys_batch(UnitChunkKeysRef::SharedKeys(keys), partial);
            }
            UnitChunk::Partial(at, inner) => {
                let set = plan
                    .partial
                    .sets
                    .iter()
                    .position(|candidate| candidate.as_slice() == at.as_slice())
                    .expect("a refresh partial chunk must name a plan partial set");
                self.insert_keys_batch(inner.keys_ref(), Some(set));
            }
            UnitChunk::Branch(_, inner) => {
                if let Some(inner) = inner {
                    self.insert_batch(inner, plan, partial);
                } else {
                    // A whole-branch chunk is not an incremental key batch. Keep it conservative
                    // rather than dropping debt if such a chunk ever reaches this helper.
                    self.all = true;
                }
            }
        }
    }

    fn ensure_branches(&mut self, count: usize) {
        if self.branches.len() < count {
            let first = self.branches.len();
            self.branches.resize_with(count, ViewDirty::default);
            let totals = self.totals.clone();
            for branch in &mut self.branches[first..] {
                branch.totals.set_parent(Some(&totals));
            }
        }
    }

    /// The dirty buffer of one UNION ALL branch, growing it if this is the first event for it.
    /// New branches are linked to the root's running totals; existing branches need no invalidation.
    pub fn branch_mut(&mut self, branch: usize, aliases: usize) -> &mut ViewDirty {
        self.ensure_branches(branch + 1);
        let d = &mut self.branches[branch];
        if d.images.len() < aliases {
            d.images.resize_with(aliases, KeySet::default);
        }
        d
    }

    /// Takes one branch out of its parent without leaving its totals attached to the old root.
    /// The root aggregate loses exactly this subtree; the detached buffer keeps its own totals.
    pub(crate) fn take_branch(&mut self, branch: usize) -> ViewDirty {
        self.ensure_branches(branch + 1);
        let out = std::mem::take(&mut self.branches[branch]);
        let (keys, bytes, pending) = out.totals.values();
        self.totals
            .adjust(-(keys as isize), -(bytes as isize), -(pending as isize));
        out.totals.set_parent(None);
        let totals = self.totals.clone();
        self.branches[branch].totals.set_parent(Some(&totals));
        out
    }

    /// Put a refreshed branch buffer back without overwriting changes merged while it ran.
    pub fn put_branch(&mut self, branch: usize, other: ViewDirty) {
        self.ensure_branches(branch + 1);
        self.branches[branch].merge(other);
    }

    /// Merge only UNION branch buffers into the live root. Root tally/cache facts are deliberately
    /// not duplicated by this operation. The whole merge is rebalanced once, not once per branch.
    pub fn merge_branch_buffers(&mut self, other: &mut ViewDirty) {
        if other.branches.is_empty() {
            return;
        }
        let count = other.branches.len();
        self.ensure_branches(count);
        for (b, live) in self.branches.iter_mut().enumerate().take(count) {
            let branch = other.take_branch(b);
            live.merge_uncounted(branch);
        }
        other.branches.clear();
        self.rebalance();
    }

    /// Pending unit keys in this subtree, including branch buffers. This is a running total, not a
    /// walk of `units` or `partial` on a flush check.
    pub fn pending_count(&self) -> usize {
        let count = self.totals.pending.load(Ordering::Relaxed);
        #[cfg(debug_assertions)]
        debug_assert_eq!(count, self.recounted().2);
        count
    }

    /// Whether this buffer subtree has an unresolved key shape: an image, derivation row, cascade
    /// mark/hold, or pending cascade name, rather than a whole/partial unit key.
    ///
    /// The running totals satisfy `keys = units + partial + unresolved` and
    /// `pending = units + partial`, including UNION branch buffers. Comparing them therefore needs
    /// two atomic loads in release, not walks of `images`, `derive`, `partial`, or any key set.
    /// UNION branches are included deliberately: an unresolved branch must not be classified as
    /// traceable unit debt. Debug builds retain the full recount as an invariant assertion.
    pub fn has_unresolved(&self) -> bool {
        let keys = self.totals.keys.load(Ordering::Relaxed);
        let pending = self.totals.pending.load(Ordering::Relaxed);
        #[cfg(debug_assertions)]
        {
            let recounted = self.recounted();
            debug_assert_eq!(keys, recounted.0, "key total");
            debug_assert_eq!(pending, recounted.2, "pending total");
        }
        keys != pending
    }

    /// Pending counts for a synthetic plan. The analyzer branch list is fixed at plan time; each
    /// branch reads its own running total, and a Global branch adds its one-row flag.
    pub fn pending_for_branches(&self, plans: &[ViewPlan]) -> u64 {
        let mut total = 0u64;
        for (b, plan) in plans.iter().enumerate() {
            let Some(dirty) = self.branches.get(b) else {
                continue;
            };
            total += dirty.pending_count() as u64
                + u64::from(dirty.all && matches!(plan.mode, Mode::Global));
        }
        total
    }

    fn own_counts(&self) -> (usize, usize, usize) {
        let keys = self.units.len()
            + self.images.iter().map(HashSet::len).sum::<usize>()
            + self.derive.iter().map(HashSet::len).sum::<usize>()
            + self.partial.iter().map(UnitSet::len).sum::<usize>()
            + self.marks.len()
            + self.holds.len()
            + self.name_pending.len();
        let bytes = self.units.bytes()
            + (self.images.iter().map(HashSet::len).sum::<usize>()
                + self.derive.iter().map(HashSet::len).sum::<usize>()
                + self.marks.len()
                + self.holds.len()
                + self.name_pending.len())
                * KEY_BYTES
            + self.partial.iter().map(UnitSet::bytes).sum::<usize>();
        let pending = self.units.len() + self.partial.iter().map(UnitSet::len).sum::<usize>();
        (keys, bytes, pending)
    }

    /// A full recount used only by debug assertions and by explicit bulk-mutation boundaries.
    /// It does not go through the counted mutation helpers, so it cannot inflate their work count.
    fn recounted(&self) -> (usize, usize, usize) {
        let (mut keys, mut bytes, mut pending) = self.own_counts();
        for branch in &self.branches {
            let (k, b, p) = branch.recounted();
            keys += k;
            bytes += b;
            pending += p;
        }
        (keys, bytes, pending)
    }

    fn recount_and_link(&mut self, parent: Option<Arc<DirtyTotals>>) -> (usize, usize, usize) {
        let (mut keys, mut bytes, mut pending) = self.own_counts();
        let totals = self.totals.clone();
        for branch in &mut self.branches {
            let (k, b, p) = branch.recount_and_link(Some(totals.clone()));
            keys += k;
            bytes += b;
            pending += p;
        }
        self.totals.store(keys, bytes, pending);
        self.totals.set_parent(parent.as_ref());
        (keys, bytes, pending)
    }

    /// Recomputes every cached total after a bulk assignment or merge, then applies only the root
    /// delta to the old parent. This is a once-per-merge/refresh boundary, never a per-item read.
    pub(crate) fn rebalance(&mut self) {
        let parent = self.totals.parent();
        let old = self.totals.values();
        let new = self.recount_and_link(parent.clone());
        if let Some(parent) = parent {
            parent.adjust(
                new.0 as isize - old.0 as isize,
                new.1 as isize - old.1 as isize,
                new.2 as isize - old.2 as isize,
            );
        }
    }

    fn has_whole_debt(&self) -> bool {
        self.all || self.rebuild || self.branches.iter().any(ViewDirty::has_whole_debt)
    }

    /// Empty means no keyed debt and no whole-branch/rebuild flag. Key totals are O(1); only the
    /// analyzer's fixed branch list is inspected for those two flags, never its key collections.
    pub fn is_empty(&self) -> bool {
        !self.has_whole_debt() && self.key_count() == 0
    }

    /// O(1) running key count. The debug-only recount checks the invariant without entering the
    /// test work counter; release builds perform just the atomic load.
    pub fn key_count(&self) -> usize {
        let count = self.totals.keys.load(Ordering::Relaxed);
        #[cfg(debug_assertions)]
        debug_assert_eq!(count, self.recounted().0);
        count
    }

    /// O(1) running byte estimate for this subtree, including all branch buffers.
    pub fn buffer_bytes(&self) -> usize {
        let count = self.totals.bytes.load(Ordering::Relaxed);
        #[cfg(debug_assertions)]
        debug_assert_eq!(count, self.recounted().1);
        count
    }

    fn account(&self, keys: isize, bytes: isize, pending: isize) {
        self.totals.adjust(keys, bytes, pending);
    }

    fn account_insert(&self, bytes: usize, pending: bool) {
        self.account(1, bytes as isize, isize::from(pending));
        #[cfg(test)]
        dirty_work::visit(1);
    }

    fn account_remove(&self, bytes: usize, pending: bool) {
        self.account(-1, -(bytes as isize), -isize::from(pending));
        #[cfg(test)]
        dirty_work::visit(1);
    }

    /// Counted mutation helpers keep the running totals exact at the point an entry comes or goes.
    pub fn insert_unit(&mut self, key: Key) -> bool {
        let (new, bytes) = self.units.insert_counted(key);
        if new {
            self.account_insert(bytes, true);
        }
        new
    }

    /// [`Self::insert_unit`] for a key that keeps its representation (a shared tuple is not
    /// copied): the bounded clones of a buffer and a failed batch of shared keys.
    pub(crate) fn insert_unit_key(&mut self, key: UnitKey) -> bool {
        let (new, bytes) = self.units.insert_key_counted(key);
        if new {
            self.account_insert(bytes, true);
        }
        new
    }

    pub fn insert_unit_int(&mut self, i: i64) -> bool {
        let (new, bytes) = self.units.insert_int_counted(i);
        if new {
            self.account_insert(bytes, true);
        }
        new
    }

    pub fn insert_unit_datum(&mut self, d: Datum) -> bool {
        let (new, bytes) = self.units.insert_datum_counted(d);
        if new {
            self.account_insert(bytes, true);
        }
        new
    }

    pub fn insert_partial(&mut self, set: usize, key: Key) -> bool {
        if self.partial.len() <= set {
            self.partial.resize_with(set + 1, UnitSet::default);
        }
        let (new, bytes) = self.partial[set].insert_counted(key);
        if new {
            self.account_insert(bytes, true);
        }
        new
    }

    /// [`Self::insert_partial`] for a key that keeps its representation ([`Self::insert_unit_key`]).
    pub(crate) fn insert_partial_key(&mut self, set: usize, key: UnitKey) -> bool {
        if self.partial.len() <= set {
            self.partial.resize_with(set + 1, UnitSet::default);
        }
        let (new, bytes) = self.partial[set].insert_key_counted(key);
        if new {
            self.account_insert(bytes, true);
        }
        new
    }

    pub fn insert_partial_int(&mut self, set: usize, i: i64) -> bool {
        if self.partial.len() <= set {
            self.partial.resize_with(set + 1, UnitSet::default);
        }
        let (new, bytes) = self.partial[set].insert_int_counted(i);
        if new {
            self.account_insert(bytes, true);
        }
        new
    }

    pub fn insert_partial_datum(&mut self, set: usize, d: Datum) -> bool {
        if self.partial.len() <= set {
            self.partial.resize_with(set + 1, UnitSet::default);
        }
        let (new, bytes) = self.partial[set].insert_datum_counted(d);
        if new {
            self.account_insert(bytes, true);
        }
        new
    }

    pub fn extend_partial(&mut self, set: usize, other: UnitSet) {
        if self.partial.len() <= set {
            self.partial.resize_with(set + 1, UnitSet::default);
        }
        #[cfg(test)]
        let visited = other.len();
        let (keys, bytes) = self.partial[set].extend_counted(other);
        self.account(keys as isize, bytes as isize, keys as isize);
        #[cfg(test)]
        dirty_work::visit(visited);
    }

    pub fn remove_unit(&mut self, key: &[Datum]) -> bool {
        let (removed, bytes) = self.units.remove_counted(key);
        if removed {
            self.account_remove(bytes, true);
        }
        removed
    }

    pub fn remove_unit_int(&mut self, i: i64) -> bool {
        let (removed, bytes) = self.units.remove_int_counted(i);
        if removed {
            self.account_remove(bytes, true);
        }
        removed
    }

    pub fn remove_partial(&mut self, set: usize, key: &[Datum]) -> bool {
        let Some(partial) = self.partial.get_mut(set) else {
            return false;
        };
        let (removed, bytes) = partial.remove_counted(key);
        if removed {
            self.account_remove(bytes, true);
        }
        removed
    }

    pub fn remove_partial_int(&mut self, set: usize, i: i64) -> bool {
        let Some(partial) = self.partial.get_mut(set) else {
            return false;
        };
        let (removed, bytes) = partial.remove_int_counted(i);
        if removed {
            self.account_remove(bytes, true);
        }
        removed
    }

    pub fn extend_units(&mut self, other: UnitSet) {
        #[cfg(test)]
        let visited = other.len();
        let (keys, bytes) = self.units.extend_counted(other);
        self.account(keys as isize, bytes as isize, keys as isize);
        #[cfg(test)]
        dirty_work::visit(visited);
    }

    /// Extends alias images without recounting the destination. The incoming sets are consumed;
    /// only newly inserted keys change the running totals.
    pub(crate) fn extend_image_sets(&mut self, other: Vec<KeySet>) {
        if self.images.len() < other.len() {
            self.images.resize_with(other.len(), KeySet::default);
        }
        let mut added = 0usize;
        #[cfg(test)]
        let mut visited = 0usize;
        for (mine, theirs) in self.images.iter_mut().zip(other) {
            #[cfg(test)]
            {
                visited += theirs.len();
            }
            let before = mine.len();
            mine.extend(theirs);
            added += mine.len() - before;
        }
        self.account(added as isize, (added * KEY_BYTES) as isize, 0);
        #[cfg(test)]
        dirty_work::visit(visited);
    }

    /// Extends derivation keys with the same incremental accounting as alias images.
    pub(crate) fn extend_derive_sets(&mut self, other: Vec<KeySet>) {
        if self.derive.len() < other.len() {
            self.derive.resize_with(other.len(), KeySet::default);
        }
        let mut added = 0usize;
        #[cfg(test)]
        let mut visited = 0usize;
        for (mine, theirs) in self.derive.iter_mut().zip(other) {
            #[cfg(test)]
            {
                visited += theirs.len();
            }
            let before = mine.len();
            mine.extend(theirs);
            added += mine.len() - before;
        }
        self.account(added as isize, (added * KEY_BYTES) as isize, 0);
        #[cfg(test)]
        dirty_work::visit(visited);
    }

    pub fn insert_image(&mut self, alias: usize, key: Key) -> bool {
        if self.images.len() <= alias {
            self.images.resize_with(alias + 1, KeySet::default);
        }
        let new = self.images[alias].insert(key);
        if new {
            self.account_insert(KEY_BYTES, false);
        }
        new
    }

    pub fn insert_derive(&mut self, site: usize, key: Key) -> bool {
        if self.derive.len() <= site {
            self.derive.resize_with(site + 1, KeySet::default);
        }
        let new = self.derive[site].insert(key);
        if new {
            self.account_insert(KEY_BYTES, false);
        }
        new
    }

    pub fn remove_image(&mut self, alias: usize, key: &Key) -> bool {
        let Some(set) = self.images.get_mut(alias) else {
            return false;
        };
        let removed = set.remove(key);
        if removed {
            self.account(-1, -(KEY_BYTES as isize), 0);
            #[cfg(test)]
            dirty_work::visit(1);
        }
        removed
    }

    pub fn remove_derive(&mut self, site: usize, key: &Key) -> bool {
        let Some(set) = self.derive.get_mut(site) else {
            return false;
        };
        let removed = set.remove(key);
        if removed {
            self.account(-1, -(KEY_BYTES as isize), 0);
            #[cfg(test)]
            dirty_work::visit(1);
        }
        removed
    }

    pub fn clear_derive(&mut self, site: usize) {
        let Some(set) = self.derive.get_mut(site) else {
            return;
        };
        let n = set.len();
        set.clear();
        if n != 0 {
            self.account(-(n as isize), -((n * KEY_BYTES) as isize), 0);
            #[cfg(test)]
            dirty_work::visit(n);
        }
    }

    /// Takes a derivation set without collecting a whole-`Vec`, keeping the running totals exact.
    pub fn take_derive_set(&mut self, site: usize) -> KeySet {
        let Some(set) = self.derive.get_mut(site) else {
            return KeySet::default();
        };
        let n = set.len();
        let taken = std::mem::take(set);
        if n != 0 {
            self.account(-(n as isize), -((n * KEY_BYTES) as isize), 0);
            #[cfg(test)]
            dirty_work::visit(n);
        }
        taken
    }

    /// Restores derivation keys from any iterator, charging only newly inserted entries.
    pub fn extend_derive_iter(&mut self, site: usize, rows: impl IntoIterator<Item = Key>) {
        for key in rows {
            self.insert_derive(site, key);
        }
    }

    pub fn take_derive(&mut self, site: usize) -> Vec<Key> {
        self.take_derive_set(site).into_iter().collect()
    }

    pub fn extend_derive(&mut self, site: usize, rows: Vec<Key>) {
        self.extend_derive_iter(site, rows);
    }

    pub fn push_mark(&mut self, mark: (usize, Datum)) {
        let before = self.marks.len();
        self.marks.insert(mark);
        let added = self.marks.len() - before;
        if added != 0 {
            self.account(added as isize, (added * KEY_BYTES) as isize, 0);
            #[cfg(test)]
            dirty_work::visit(added);
        }
    }

    pub fn push_hold(&mut self, hold: (usize, Datum)) {
        let before = self.holds.len();
        self.holds.insert(hold);
        let added = self.holds.len() - before;
        if added != 0 {
            self.account(added as isize, (added * KEY_BYTES) as isize, 0);
            #[cfg(test)]
            dirty_work::visit(added);
        }
    }

    pub fn push_name(&mut self, name: (usize, Key)) {
        let before = self.name_pending.len();
        self.name_pending.insert(name);
        let added = self.name_pending.len() - before;
        if added != 0 {
            self.account(added as isize, (added * KEY_BYTES) as isize, 0);
            #[cfg(test)]
            dirty_work::visit(added);
        }
    }

    /// Adds everything buffered in `other` (e.g. to retry after a failed refresh).
    ///
    /// The counters come back with the buffer ([`Tally::merge_round`]). They are not debt — `tally` is
    /// the round's own record of what it saw, and the engine's `publish_stats` reports the live
    /// version's tally and then zeroes it — so a merge that skipped them un-reports the round for
    /// good: the `reg_cascade_short_image_minimal` CI red at seed 340338447087 was a parent key update
    /// charged `ViewDirty::short_image` on its round, answered by this branch's streamed rebuild, and
    /// the round came back here. A charge nobody reports is indistinguishable from a row that was
    /// never unreadable, and that counter is the operator's only signal that the binlog is delivering
    /// images this view cannot read. `cache` is NOT folded here on purpose: its routes are a keyed
    /// structure, not a sum, and the arms that must not lose it keep it in the buffer (the rule of
    /// the engine's `kept_after_no_target_round`) instead.
    /// Merges UNION branch debt without a destination-wide rebalance. Every incoming key set is
    /// consumed and only its new keys are accounted; marks, holds and pending names use the same
    /// incremental set path as units/images/derive, and nested branches are merged recursively.
    /// Thus a large destination is never walked, including for callers outside the usual
    /// unit/partial-only invariant. The tally rule of the conservative `merge` fallback is kept:
    /// it is folded only for the shapes that used to take that fallback.
    pub(crate) fn merge_union_debt(&mut self, other: ViewDirty) {
        self.merge_union_debt_inner(other, false);
    }

    fn merge_union_debt_inner(&mut self, other: ViewDirty, fold_tally: bool) {
        let fold_tally = fold_tally
            || !other.marks.is_empty()
            || !other.holds.is_empty()
            || !other.name_pending.is_empty()
            || !other.branches.is_empty();
        self.extend_units(other.units);
        for (set, partial) in other.partial.into_iter().enumerate() {
            self.extend_partial(set, partial);
        }
        self.extend_image_sets(other.images);
        self.extend_derive_sets(other.derive);
        let mut added = 0;
        added += extend_set_counted(&mut self.marks, other.marks);
        added += extend_set_counted(&mut self.holds, other.holds);
        added += extend_set_counted(&mut self.name_pending, other.name_pending);
        self.account(added as isize, (added * KEY_BYTES) as isize, 0);
        if !self.all && other.all {
            self.all_cause = other.all_cause;
        }
        if !self.rebuild && other.rebuild {
            self.rebuild_cause = other.rebuild_cause;
        }
        self.all |= other.all;
        self.rebuild |= other.rebuild;
        self.rebuild_reasons |= other.rebuild_reasons;
        if fold_tally {
            self.tally.merge_round(&other.tally);
        }
        if !other.branches.is_empty() {
            self.ensure_branches(other.branches.len());
            for (mine, theirs) in self.branches.iter_mut().zip(other.branches) {
                mine.merge_union_debt_inner(theirs, fold_tally);
            }
        }
    }

    pub fn merge(&mut self, other: ViewDirty) {
        self.merge_uncounted(other);
        self.rebalance();
    }

    /// Bulk merge without accounting. The caller rebalances once after the complete operation;
    /// nested branch merges therefore do not repeatedly walk the whole tree.
    fn merge_uncounted(&mut self, other: ViewDirty) {
        self.units.extend(other.units);
        if self.images.len() < other.images.len() {
            self.images.resize(other.images.len(), KeySet::default());
        }
        for (mine, theirs) in self.images.iter_mut().zip(other.images) {
            mine.extend(theirs);
        }
        if self.derive.len() < other.derive.len() {
            self.derive.resize(other.derive.len(), KeySet::default());
        }
        for (mine, theirs) in self.derive.iter_mut().zip(other.derive) {
            mine.extend(theirs);
        }
        extend_partial(&mut self.partial, other.partial);
        extend_set(&mut self.marks, other.marks);
        extend_set(&mut self.holds, other.holds);
        extend_set(&mut self.name_pending, other.name_pending);
        if !self.all && other.all {
            self.all_cause = other.all_cause;
        }
        if !self.rebuild && other.rebuild {
            self.rebuild_cause = other.rebuild_cause;
        }
        self.all |= other.all;
        self.rebuild |= other.rebuild;
        self.rebuild_reasons |= other.rebuild_reasons;
        self.tally.merge_round(&other.tally);
        if !other.branches.is_empty() {
            self.ensure_branches(other.branches.len());
            for (mine, theirs) in self.branches.iter_mut().zip(other.branches) {
                mine.merge_uncounted(theirs);
            }
        }
    }

    /// Marks the target id `key`.
    #[inline]
    pub fn mark(&mut self, key: Key) {
        let new = self.insert_unit(key);
        self.tally.id(new);
    }

    /// Marks the whole view (full and global views); a global view's one row counts as an id.
    #[inline]
    pub fn mark_all(&mut self, plan: &ViewPlan) {
        if matches!(plan.mode, Mode::Global) {
            self.tally.id(!self.all);
        }
        if !self.all {
            self.all_cause = None;
        }
        self.all = true;
    }

    /// The gap-window whole-view fallback: mapped-cascade children vanished and the route cannot
    /// NAME them (see [`Self::name_cascade`]), so the in-place whole refresh stands. Same as
    /// [`Self::mark_all`] (`all` coalesces, one refresh per flush) plus a counted fact the engine
    /// reports as `cascade_gap_mark_all`; counted apart so the naming path and the fallback are
    /// distinguishable to tests. Step 1c will make the fallback the counted streamed refresh.
    #[inline]
    pub fn mark_all_gap(&mut self, plan: &ViewPlan) {
        self.gap_mark_all += 1;
        self.mark_all(plan);
    }

    /// Records a nameable mapped cascade whose children vanished in a gap window: the refresh
    /// names their units from the materialized table under the parent's old key (see
    /// [`ViewDirty::name_pending`]) instead of the whole-view refresh [`Self::mark_all`] would
    /// cost. Deduplicated per (route, key), so a window pays at most one bounded read per route.
    #[inline]
    pub fn name_cascade(&mut self, route: usize, old: Key) {
        self.push_name((route, old));
    }

    /// Counts one row image the view cannot read (a short image, a partial JSON update): the
    /// view cannot be maintained from it, so this counts the view, not the row — however many
    /// rows of one flush are unreadable, the answer (and the counter) is one. The sites that
    /// charge it answer with the streamed rebuild (their `dirty.rebuild`, as on main), or, at
    /// the engine's reader guard, with its #167 whole-view refresh.
    #[inline]
    pub fn short_image(&mut self) {
        if self.tally.cascade_short_images == 0 {
            self.tally.cascade_short_images = 1;
        }
    }

    /// Takes the whole buffer and leaves an empty one with the old rebuild flag. This is the
    /// accounting counterpart of replacing a `ViewDirty` with `Default`: the old subtree is
    /// detached, and a branch's parent aggregate is adjusted without a later recursive walk.
    pub(crate) fn take_and_clear(&mut self) -> ViewDirty {
        let rebuild = self.rebuild;
        let rebuild_reasons = self.rebuild_reasons;
        let rebuild_cause = self.rebuild_cause;
        let rest = self.take();
        self.images = Vec::new();
        self.clear_all();
        self.rebuild = rebuild;
        self.rebuild_reasons = rebuild_reasons;
        self.rebuild_cause = if rebuild { rebuild_cause } else { None };
        self.tally = Default::default();
        self.cache = Default::default();
        self.cache_bytes = Default::default();
        self.cascade_budget_gap = Vec::new();
        self.cascade_budget_events = 0;
        self.gap_mark_all = 0;
        rest
    }

    /// Clears a completed whole-refresh buffer while preserving its alias count and the requested
    /// rebuild flag.
    pub(crate) fn reset_after_whole_refresh(&mut self, rebuild: bool) {
        let n = self.images.len();
        let _old = self.take_and_clear();
        self.images = vec![KeySet::default(); n];
        self.rebuild = rebuild;
    }

    pub fn take(&mut self) -> ViewDirty {
        let n = self.images.len();
        // The byte-budget bookkeeping belongs to the cache, which this buffer keeps (below):
        // save the four fields, hand everything else to the flush, give the cache's record back.
        // [`KeptBytes::absorb`] is what moves the count rather than copying it: the flush's buffer
        // leaves with nothing charged, so the process's `cascade` gauge never sees these bytes
        // twice (a plain move would have had the flush's copy release them at its drop).
        // `gap_mark_all` rides with them for the same reason as `cascade_budget_events`, and for
        // one more: a flush's buffer is CLEARED on the way to its answer (`finish_refresh` and the
        // sweep's arm both write `*dirty = ViewDirty { ..Default::default() }` before `live_end`
        // runs), so a decision handed to the flush would be erased before anyone could publish
        // it. The decision belongs to the view's buffer until a publisher takes it.
        let (cache_bytes, budget_gap, budget_events, gap_mark_all) = (
            std::mem::take(&mut self.cache_bytes),
            std::mem::take(&mut self.cascade_budget_gap),
            std::mem::take(&mut self.cascade_budget_events),
            std::mem::take(&mut self.gap_mark_all),
        );
        let parent = self.totals.parent();
        let (keys, bytes, pending) = self.totals.values();
        let mut out = std::mem::take(self);
        // `out` owns the old subtree and its totals. The remaining buffer is empty but stays
        // linked to the same parent when `take` was called on a branch rather than on the root.
        if let Some(parent) = &parent {
            parent.adjust(-(keys as isize), -(bytes as isize), -(pending as isize));
        }
        out.totals.set_parent(None);
        self.totals.set_parent(parent.as_ref());
        self.images = vec![KeySet::default(); n];
        self.tally = std::mem::take(&mut out.tally);
        self.cache = std::mem::take(&mut out.cache);
        self.cache_bytes.absorb(cache_bytes);
        self.cascade_budget_gap = budget_gap;
        self.cascade_budget_events = budget_events;
        self.gap_mark_all = gap_mark_all;
        if out.images.len() < n {
            out.images.resize(n, KeySet::default());
        }
        out
    }
}

#[cfg(test)]
mod merge_work {
    use std::cell::Cell;

    thread_local! {
        static VISITED: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn visit(n: usize) {
        VISITED.with(|v| v.set(v.get() + n as u64));
    }

    pub(super) fn take() -> u64 {
        VISITED.with(|v| v.replace(0))
    }
}

/// Consumes an incoming set into an incremental UNION-debt destination. The counter records the
/// incoming entries examined, not the destination's size; the return value is the number of new
/// keys for the running totals.
fn extend_set_counted<T: Eq + std::hash::Hash>(
    into: &mut HashSet<T, foldhash::fast::RandomState>,
    other: HashSet<T, foldhash::fast::RandomState>,
) -> usize {
    #[cfg(test)]
    let visited = other.len();
    let before = into.len();
    into.extend(other);
    #[cfg(test)]
    dirty_work::visit(visited);
    into.len() - before
}

/// The ordinary `merge`'s set union: one expected O(1) insertion per incoming entry, so the
/// destination is never walked here (`merge` still rebalances its cached totals once after the
/// complete operation, at its refresh/retry boundary).
fn extend_set<T: Eq + std::hash::Hash>(
    into: &mut HashSet<T, foldhash::fast::RandomState>,
    other: HashSet<T, foldhash::fast::RandomState>,
) {
    #[cfg(test)]
    merge_work::visit(other.len());
    into.extend(other);
}

/// Adds partial unit keys (per set of the plan's partial units) to `into`.
pub fn extend_partial(into: &mut Vec<UnitSet>, from: Vec<UnitSet>) {
    if into.len() < from.len() {
        into.resize_with(from.len(), UnitSet::default);
    }
    for (mine, theirs) in into.iter_mut().zip(from) {
        mine.extend(theirs);
    }
}

/// [`extend_partial`] from sets that stay where they are ([`UnitSet::extend_from`]).
pub fn extend_partial_from(into: &mut Vec<UnitSet>, from: &[UnitSet]) {
    if into.len() < from.len() {
        into.resize_with(from.len(), UnitSet::default);
    }
    for (mine, theirs) in into.iter_mut().zip(from) {
        mine.extend_from(theirs);
    }
}

/// Outcome of feeding one row change into one view.
#[derive(Debug, PartialEq, Eq)]
pub enum Fed {
    Skipped,
    Recorded,
}

/// One row of a change event, from either source family, as the buffered feeds see it.
///
/// Every feed below takes its rows as `Option<R>` for an `R: FeedRow` and asks each one for its
/// [`RowImage`] — the two arms the core reads through ([`RowImage::Binlog`] for a MySQL-family
/// binlog image, [`RowImage::Pg`] for a pgoutput `Tuple` decoded into catalog order). That is the
/// whole of what a feed knows about where a row came from: no feed has a per-family arm, and the
/// layout question (catalog order, or a compacted one with a map) is answered once per row by the
/// route's owner, exactly as it is for the binlog family by the reader's `TABLE_MAP` handler
/// (issue #7 / C-01). PR S2j routes a `PgItem::Row` through this same surface, so the row type
/// appears in the engine at the one place that turns a relation's id into its image
/// ([`crate::pgsrc::relation`]) and nowhere in the feed.
///
/// Cost: `Copy`, one register; `image()` is the identity for a [`RowImage`] and one enum wrap for
/// a `&BinlogRow`, which is what the call sites already built by hand — the source plan's "one
/// enum wrap + tag read" budget for this pair, and no allocation on either side.
pub(crate) trait FeedRow<'a>: Copy {
    /// The image this row is: the shape the core reads a column of it by.
    fn image(self) -> RowImage<'a>;
}

impl<'a> FeedRow<'a> for &'a BinlogRow {
    #[inline]
    fn image(self) -> RowImage<'a> {
        RowImage::Binlog(self)
    }
}

impl<'a> FeedRow<'a> for RowImage<'a> {
    #[inline]
    fn image(self) -> RowImage<'a> {
        self
    }
}

/// The image slot that holds catalog column `c` of an image laid out by `image` (C-01, #7).
///
/// A server that logs generated columns out of the image shifts every column after the first
/// generated one — the map, built once per (table, image layout) in the reader, turns the catalog
/// ordinal into the slot that actually holds the value. One array index per value, no allocation;
/// `None` keeps the plain positional read (an unmapped table, the identity layout, or a pgoutput
/// tuple in catalog order — [`crate::pgsrc::relation`] answers which of the two a relation is,
/// and hands out this same [`ImageMap`] for a published list that leaves columns out).
/// `None` here means this layout leaves the column out; the caller reads that as "no value",
/// never as its neighbour's.
#[inline]
fn slot_of(image: Option<&ImageMap>, c: usize) -> Option<usize> {
    image.map_or(Some(c), |m| m.slot_of(c))
}

/// Catalog column `c` of image `r` as the [`Datum`] the feed keys and binds it by. The value at
/// its slot, or `Datum::Null` when the layout has no slot for the column — the same answer
/// [`RowImage::datum`] gives for a cell past the image's end, which is the shape
/// [`Datum::from_binlog`] answers `None` for: "missing" and "NULL" stay deliberately
/// undistinguished, for both families (PR S2j: this is the one place a fed row's value is read,
/// and neither family's row type appears in it).
#[inline]
fn datum_at(
    r: RowImage<'_>,
    image: Option<&ImageMap>,
    c: usize,
    col: &crate::catalog::Column,
) -> Datum {
    slot_of(image, c).map_or(Datum::Null, |s| r.datum(s, col))
}

/// [`crate::dedup::consumer::changed`] over image slots (C-01, #7): with no map it *is*
/// the copy-set comparator, untouched; under a map a column the image does not carry is
/// compared through what the image does carry, where that is exact: a STORED generated column
/// whose base columns all have slots ([`derivable`]; `table` names them) changed exactly when
/// one of them did — a STORED expression is deterministic, so equal bases store equal values.
/// Any other column the layout leaves out (no `table`, deps unknown or generated themselves)
/// could have changed without the change being visible, so its absence counts as changed.
/// Cost: one slot compare per base column of such a column, no allocation and no derivation;
/// what still counts as changed costs an incremental alias one derivation row and one unit
/// refresh per UPDATE of the table (a full view: its refresh). Mirrored only for the mapped
/// case, so the consumer keeps its untouched status.
pub(crate) fn changed_mapped(
    before: RowImage<'_>,
    after: RowImage<'_>,
    mask: &[bool],
    image: Option<&ImageMap>,
    table: Option<&crate::catalog::TableInfo>,
) -> bool {
    let Some(m) = image else {
        return changed(before, after, mask);
    };
    let differs = |s: usize| !before.same_at(after, s) || after.partial_at(s);
    mask.iter().enumerate().any(|(c, &on)| {
        on && match m.slot_of(c) {
            Some(s) => differs(s),
            None => match table.filter(|t| derivable(t, c, m)) {
                Some(t) => t.columns[c]
                    .generated
                    .iter()
                    .flat_map(|g| g.deps.iter().flatten())
                    .filter_map(|&k| m.slot_of(k))
                    .any(differs),
                // In no image of this layout and not computable from it: invisible either way.
                None => true,
            },
        }
    })
}

/// [`ConstFilter::passes`] over image slots (C-01, #7): with no map it *is* the
/// copy-set comparator, untouched; under a map the filtered column is read at the slot
/// this layout puts it in, and a column the layout leaves out passes (the same
/// conservative rule as a value missing from the image). The full image is the layout's
/// width, not the catalog's: a compacted image is complete for its layout, and only a row
/// that is not as wide as it passes unread, as a short image does unmapped.
fn const_passes(
    filters: &[ConstFilter],
    row: RowImage<'_>,
    table: &crate::catalog::TableInfo,
    image: Option<&ImageMap>,
) -> bool {
    let Some(m) = image else {
        return ConstFilter::passes(filters, row, table);
    };
    filters.is_empty()
        || row.len() != m.len()
        || filters.iter().all(|f| match m.slot_of(f.col) {
            None => true,
            Some(s) => {
                !row.present_at(s) || f.values.contains(&row.datum(s, &table.columns[f.col]))
            }
        })
}

/// [`crate::analyze::MapPlan::keeps`] over image slots (C-01, #7): a row is kept when it
/// passes some alias's constant filters, compared at the slots this layout uses.
fn map_keeps(
    m: &crate::analyze::MapPlan,
    row: RowImage<'_>,
    table: &crate::catalog::TableInfo,
    image: Option<&ImageMap>,
) -> bool {
    m.filters.is_empty() || m.filters.iter().any(|f| const_passes(f, row, table, image))
}

/// [`crate::cascade::kept`] over image slots (C-01, #7): with no map it *is* the
/// copy-set comparator, untouched; under a map the kept key, FK and stored columns are
/// read at the slots this layout uses, and a stored column the layout leaves out marks
/// the row incomplete (the documented safety net: a parent cascade over it rebuilds)
/// instead of reading its neighbour's value.
fn kept_mapped(
    c: &CascadeRoute,
    r: RowImage<'_>,
    image: Option<&ImageMap>,
) -> Option<(Key, KeptRow)> {
    let Some(im) = image else {
        return cascade::kept(c, r);
    };
    let m = c.map.as_ref()?;
    let t = &c.child_table;
    let datum = |r: RowImage<'_>, k: usize| datum_at(r, Some(im), k, &t.columns[k]);
    if !map_keeps(m, r, t, Some(im)) {
        return None;
    }
    let fk: Key = c.child_cols.iter().map(|&k| datum(r, k)).collect();
    if fk.iter().any(Datum::is_null) {
        return None;
    }
    // A stored column this layout leaves out is not carried: the row is incomplete, so
    // a parent cascade over it rebuilds instead of propagating a neighbour's value.
    let mut complete = true;
    let values = m
        .cols
        .iter()
        .map(
            |&k| match slot_of(Some(im), k).filter(|&s| r.readable_at(s)) {
                None => {
                    complete = false;
                    None
                }
                Some(s) => Some(r.datum(s, &t.columns[k])),
            },
        )
        .collect();
    let key = m.key.iter().map(|&k| datum(r, k)).collect();
    Some((
        key,
        KeptRow {
            fk,
            values,
            complete,
        },
    ))
}

/// C-01 (#7): whether catalog column `c` of `t`, which layout `m` leaves out of its images, can
/// be computed from what the layout carries: a STORED generated column whose expression reads
/// base columns only, each in a slot of `m`. The feed then buffers those base values
/// ([`derive_cols`]) and the refresh computes the column from them ([`Derivation`]), never
/// reading a neighbour's value. Setup refuses every plan that would need anything else
/// ([`derive_refusal`]), so `false` here is the window between an ALTER and the view's re-plan.
/// A few integer compares, no allocation.
fn derivable(t: &crate::catalog::TableInfo, c: usize, m: &ImageMap) -> bool {
    t.columns[c].generated.as_ref().is_some_and(|g| {
        g.stored
            && g.deps.as_ref().is_some_and(|d| {
                d.iter().all(|&k| {
                    t.columns.get(k).is_some_and(|x| x.generated.is_none())
                        && m.slot_of(k).is_some()
                })
            })
    })
}

/// Where the rows a derivation site buffers go once the refresh has computed them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeriveSink {
    /// The computed values are units ([`ViewDirty::units`]).
    Units,
    /// The computed values are images of this alias ([`ViewDirty::images`]), looked up as usual.
    Images(usize),
}

/// Derivation site `site` of `plan` (see [`ViewDirty::derive`], [`ViewPlan::site`]) and where its
/// values go. `None`: no such site.
pub(crate) fn derive_site(
    plan: &ViewPlan,
    site: usize,
) -> Option<(&crate::catalog::TableInfo, &[usize], DeriveSink)> {
    let (t, cols) = plan.site(site)?;
    let sink = match plan.aliases.get(site) {
        Some(a) if a.direct_unit.is_none() => DeriveSink::Images(site),
        _ => DeriveSink::Units,
    };
    Some((t, cols, sink))
}

impl Derivation {
    /// The parameters of `rows` (each the values at [`Self::cols`]), as each column's
    /// placeholder takes them ([`crate::catalog::Column::bind`]). A one-row chunk is bound twice,
    /// matching [`Self::sql`].
    ///
    /// Cost (guard R3): once per derive chunk, the iterator walks r rows and C = `self.cols.len()`
    /// plan-time columns, binding each key/column once, except that a one-key chunk is bound twice
    /// into the collected parameter Vec. `Column::bind` allocates once per value, so work and
    /// allocations are O(r*C); the caller bounds r by per = (MAX_FILTER_PARAMS / C.max(1)).clamp(1,
    /// query_chunk), and no query is issued here.
    pub(crate) fn params<'k>(
        &self,
        t: &crate::catalog::TableInfo,
        rows: impl Iterator<Item = &'k Key>,
    ) -> Vec<mysql_async::Value> {
        let mut rows = rows.peekable();
        let Some(first) = rows.next() else {
            return Vec::new();
        };
        if rows.peek().is_none() {
            return std::iter::once(first)
                .chain(std::iter::once(first))
                .flat_map(|k| k.iter().zip(&self.cols).map(|(d, &c)| t.columns[c].bind(d)))
                .collect();
        }
        std::iter::once(first)
            .chain(rows)
            .flat_map(|k| k.iter().zip(&self.cols).map(|(d, &c)| t.columns[c].bind(d)))
            .collect()
    }
}

/// C-01 (#7), the setup decision for [`Derivation`]: why `plan` must be refused on a server
/// whose layouts leave STORED generated columns out of some images (`any_stored_omitted`), or
/// `None`. A site the feed derives at refresh ([`derive_site`]) must be computable exactly; a
/// lineage alias's key and a cascade map's parent key are read per row with no refresh in
/// between (the lineage lookup binds the key as it is, the map is addressed by it as the event
/// arrives), so a STORED column there has no keyed answer and is refused. `server` names the
/// server in the reason. One decision per plan, never per row. Every such refusal also names the
/// remedy: the view is refused on this release only, and a MariaDB release that logs every
/// column maintains it — a narrow server quirk is a documented known limitation, issue #462. The
/// base-only releases the message lists come from `source::MEASURED_BASE_ONLY`, never from a
/// second copy of the versions in prose.
pub(crate) fn derive_refusal(
    plan: &ViewPlan,
    any_stored_omitted: bool,
    server: &str,
) -> Option<String> {
    if !any_stored_omitted || !matches!(plan.mode, Mode::Spj | Mode::Grouped) {
        return None;
    }
    let stored = |t: &crate::catalog::TableInfo, c: usize| {
        t.columns[c].generated.as_ref().is_some_and(|g| g.stored)
    };
    // The remedy, named in every refusal of this kind: a release that logs every column keeps
    // the view, so the operator's choice is the server, not a rebuild. The base-only releases
    // come from `source::MEASURED_BASE_ONLY` — the one list, never a second copy in prose
    // (issue #462: the documented known limitation).
    let releases = crate::source::measured_base_only_releases().join(", ");
    let refuse = |t: &crate::catalog::TableInfo, c: usize, why: &str| {
        Some(format!(
            "view `{}` reads `{}`.`{}`, a STORED generated column that {server} may leave out of its \
             UPDATE and DELETE row images (issue #7), {why}: the view is refused on this release \
             (the measured base-only releases: {releases}); a MariaDB release that logs every \
             column maintains it (see issue #462)",
            plan.name, t.name, t.columns[c].name
        ))
    };
    for (ai, a) in plan.aliases.iter().enumerate() {
        if plan.lineage_of(ai).is_some() {
            if let Some(&c) = a.image_cols.iter().find(|&&c| stored(&a.table, c)) {
                return refuse(
                    &a.table,
                    c,
                    "as part of the key that traces its rows into the view (no image names an \
                     old row by it)",
                );
            }
            continue;
        }
        // The images arm is reached by aliases with neither units nor partial units.
        let targets = match &a.direct_unit {
            Some(cols) => cols.as_slice(),
            None if plan.partial_of(ai).is_none() => a.image_cols.as_slice(),
            None => continue,
        };
        for &c in targets.iter().filter(|&&c| stored(&a.table, c)) {
            if let Err(why) = Derivation::of(&a.table, &[c], plan.family) {
                return refuse(
                    &a.table,
                    c,
                    &format!(
                        "and its value cannot be computed exactly from the base columns: {why}"
                    ),
                );
            }
        }
    }
    for c in &plan.cascades {
        let Some(&k) = c.parent_cols.iter().find(|&&k| stored(&c.parent, k)) else {
            continue;
        };
        match &c.unit_from_parent {
            Some(pcols) if !c.derived => {
                for &p in pcols.iter().filter(|&&p| stored(&c.parent, p)) {
                    if let Err(why) = Derivation::of(&c.parent, &[p], plan.family) {
                        return refuse(
                            &c.parent,
                            p,
                            &format!(
                                "and the parent key of the cascade into `{}` cannot be computed \
                                 exactly from the base columns: {why}",
                                c.child.1
                            ),
                        );
                    }
                }
            }
            _ if c.map.is_some() && !c.derived => {
                return refuse(
                    &c.parent,
                    k,
                    &format!(
                        "as the parent key the cascade map into `{}` is addressed by as each \
                         event arrives",
                        c.child.1
                    ),
                );
            }
            _ => {}
        }
    }
    None
}

/// C-01 (#7): records one row change of a site whose image leaves out a column the site reads,
/// as rows of base values ([`derive_cols`]) the refresh computes the site's values from. The
/// old row is kept when `keep_old` says it can name another unit or image than the new one.
/// One `Key` per buffered row; counted as an image (`Tally::image`): the refresh resolves it, as
/// a lookup resolves an image, and the units it yields count as resolved.
#[allow(clippy::too_many_arguments)]
fn buffer_derived(
    dirty: &mut ViewDirty,
    site: usize,
    t: &crate::catalog::TableInfo,
    cols: &[usize],
    m: &ImageMap,
    before: Option<RowImage<'_>>,
    after: Option<RowImage<'_>>,
    keep_old: impl FnOnce(&Key, Option<&Key>) -> bool,
) -> Fed {
    let row = |r: RowImage<'_>| -> Key {
        derive_cols(t, cols)
            .map(|k| datum_at(r, Some(m), k, &t.columns[k]))
            .collect()
    };
    let new = after.map(row);
    let old = before.map(row).filter(|o| keep_old(o, new.as_ref()));
    for k in [old, new].into_iter().flatten() {
        let fresh = dirty.insert_derive(site, k);
        dirty.tally.image(fresh);
    }
    Fed::Recorded
}

/// C-01 (#7): a column the image's layout leaves out that the feed cannot compute
/// ([`derivable`]) — only between an ALTER and the view's re-plan, since setup refuses every plan
/// that would meet one for good ([`derive_refusal`]). The streamed rebuild reads the source,
/// with a WARN at most once a minute; nothing is guessed from a neighbour's slot.
fn underivable(plan: &ViewPlan, table: &str, dirty: &mut ViewDirty) -> Fed {
    static LAST: AtomicU64 = AtomicU64::new(0);
    warn_throttled(&LAST, || {
        tracing::warn!(
            view = %plan.name,
            table,
            "a row image left out a column the view reads that cannot be computed from the columns it carries (issue #7; a table altered under a live view): rebuilding the view from the source until it is planned again"
        );
    });
    // Cost (guard R3): one throttled-WARN check and O(1) reason marking (a Copy enum plus one
    // u64 bit OR). The marking allocates nothing, issues no query, and walks no collection; WARN
    // formatting, when due, is the existing log path. The caller's image/column work is bounded by
    // the plan's columns and the current row, not by the number of buffered keys.
    dirty.mark_rebuild(RebuildReason::DerivationFailure);
    Fed::Recorded
}

fn project(row: RowImage<'_>, image: Option<&ImageMap>, a: &AliasPlan, cols: &[usize]) -> Key {
    cols.iter()
        .map(|&c| datum_at(row, image, c, &a.table.columns[c]))
        .collect()
}

/// Records the effect of one row change of `alias` on `plan`.
pub(crate) fn feed_with_image(
    plan: &ViewPlan,
    alias: usize,
    dirty: &mut ViewDirty,
    before: Option<RowImage<'_>>,
    after: Option<RowImage<'_>>,
    image: Option<&ImageMap>,
) -> Fed {
    let a = &plan.aliases[alias];
    if let (Some(b), Some(af)) = (before, after) {
        if !changed_mapped(b, af, &a.referenced, image, Some(&a.table)) {
            return Fed::Skipped;
        }
    }
    // A side failing the alias's constant filters is never its row (an alias pinned by constant
    // filters ignores the rows of the others): the change is an insert, a delete, or nothing to it.
    let filters = plan.filters_of(alias);
    let before = before.filter(|r| const_passes(filters, *r, &a.table, image));
    let after = after.filter(|r| const_passes(filters, *r, &a.table, image));
    if before.is_none() && after.is_none() {
        return Fed::Skipped;
    }
    if !matches!(plan.mode, Mode::Spj | Mode::Grouped) {
        dirty.mark_all(plan);
        return Fed::Recorded;
    }
    if let Some(cols) = &a.direct_unit {
        // C-01 (#7): a unit column the layout leaves out of the image (a STORED generated
        // column under a base-only layout, which a server that writes one does for every UPDATE
        // and DELETE: MariaDB 13.0.2 and 11.4.13, measured). The image carries the base
        // columns it is computed from, old and new, so those are
        // buffered and the refresh computes the units from them (`Engine::derive_pending`) —
        // the old unit of an UPDATE and of a DELETE included, which no re-read could name.
        if let Some(m) = image.filter(|m| cols.iter().any(|&c| m.slot_of(c).is_none())) {
            if !cols
                .iter()
                .all(|&c| m.slot_of(c).is_some() || derivable(&a.table, c, m))
            {
                return underivable(plan, &a.table.name, dirty);
            }
            // An update that keeps every base value keeps its units: one row.
            return buffer_derived(dirty, alias, &a.table, cols, m, before, after, |o, n| {
                n != Some(o)
            });
        }
        if let [c] = cols[..] {
            // One-column unit: compare the Datums, an integer never builds a `Key`.
            let datum = |row: RowImage<'_>| datum_at(row, image, c, &a.table.columns[c]);
            let new = after.map(datum);
            let old = before.map(datum).filter(|o| new.as_ref() != Some(o));
            for x in [old, new].into_iter().flatten() {
                let fresh = dirty.insert_unit_datum(x);
                dirty.tally.id(fresh);
            }
            return Fed::Recorded;
        }
        // An update that keeps its unit marks it once.
        let new = after.map(|row| project(row, image, a, cols));
        let old = before
            .map(|row| project(row, image, a, cols))
            .filter(|o| new.as_ref() != Some(o));
        for key in [old, new].into_iter().flatten() {
            dirty.mark(key);
        }
        return Fed::Recorded;
    }
    if let Some((set, cols)) = plan.partial_of(alias) {
        // C-01 (#7): every partial unit column has a slot in every layout. The analyzer builds
        // partial units from columns that are not generated (`partial_units`:
        // `col.generated.is_none()`, see `analyze::filter_or_key_column` for the cascade side),
        // and a layout leaves out generated columns only (`source::Skip`): no slot can be
        // missing here, so no fallback is kept for it.
        debug_assert!(
            image.is_none_or(|m| cols.iter().all(|&c| m.slot_of(c).is_some())),
            "a partial unit column of `{}` has no slot: partial units never use a generated column",
            a.table.name
        );
        if let [c] = cols[..] {
            // One-column partial unit: as above, but into the partial set.
            let datum = |row: RowImage<'_>| datum_at(row, image, c, &a.table.columns[c]);
            let new = after.map(datum);
            let old = before.map(datum).filter(|o| new.as_ref() != Some(o));
            for x in [old, new].into_iter().flatten() {
                let fresh = dirty.insert_partial_datum(set, x);
                dirty.tally.id(fresh);
            }
            return Fed::Recorded;
        }
        // As for units: an update that keeps its key marks it once.
        let new = after.map(|row| project(row, image, a, cols));
        let old = before
            .map(|row| project(row, image, a, cols))
            .filter(|o| new.as_ref() != Some(o));
        for key in [old, new].into_iter().flatten() {
            let fresh = dirty.insert_partial(set, key);
            dirty.tally.id(fresh);
        }
        return Fed::Recorded;
    }
    let membership_changed = match (before, after) {
        (Some(b), Some(af)) => changed_mapped(b, af, &a.membership, image, Some(&a.table)),
        _ => true,
    };
    // C-01 (#7): an image column the layout leaves out (a STORED membership column of a lookup
    // alias): its value is computed at refresh from the base columns the image carries (they
    // are membership too: `Usage::mark`), and the computed image is looked up as any other. A
    // lineage alias's key never gets here for good: setup refuses a STORED key part
    // (`derive_refusal`).
    if let Some(m) = image.filter(|m| a.image_cols.iter().any(|&c| m.slot_of(c).is_none())) {
        if !a
            .image_cols
            .iter()
            .all(|&c| m.slot_of(c).is_some() || derivable(&a.table, c, m))
        {
            return underivable(plan, &a.table.name, dirty);
        }
        // As below: the old image also when only its membership changed.
        return buffer_derived(
            dirty,
            alias,
            &a.table,
            &a.image_cols,
            m,
            before,
            after,
            |o, n| membership_changed || n != Some(o),
        );
    }
    let new = after.map(|af| project(af, image, a, &a.image_cols));
    if let Some(b) = before {
        // Also when only the image changed: a lineage image is the primary key, and the
        // materialized rows still carry the old one.
        let old = project(b, image, a, &a.image_cols);
        if membership_changed || new.as_ref() != Some(&old) {
            let fresh = dirty.insert_image(alias, old);
            dirty.tally.image(fresh);
        }
    }
    if let Some(new) = new {
        let fresh = dirty.insert_image(alias, new);
        dirty.tally.image(fresh);
    }
    Fed::Recorded
}

/// Records the effect of a parent-row change that the storage engine cascades into a child
/// table the view reads (cascade `ci` of the plan).
pub(crate) fn feed_cascade_with_image(
    plan: &ViewPlan,
    ci: usize,
    dirty: &mut ViewDirty,
    before: Option<RowImage<'_>>,
    after: Option<RowImage<'_>>,
    image: Option<&ImageMap>,
) -> Fed {
    let c = &plan.cascades[ci];
    let Some(b) = before else { return Fed::Skipped };
    let action = match after {
        None => c.on_delete,
        Some(a) => {
            if !key_moved(&c.parent, &c.parent_cols, b, a, image) {
                return Fed::Skipped;
            }
            c.on_update
        }
    };
    if action == FkAction::Restrict {
        return Fed::Skipped;
    }
    // A key no alias of the child pins: none of its child rows is read, before or after (the
    // new key of a CASCADE update, or NULL). A short image or an absent value may reach it; a
    // full image is as wide as its layout (the catalog's width unmapped, the map's under #7).
    if let Some((pc, values)) = &c.reach {
        let width = image.map_or(c.parent.columns.len(), ImageMap::len);
        let reaches = |r: RowImage<'_>| {
            r.len() != width
                || slot_of(image, *pc).is_none_or(|s| !r.present_at(s))
                || values.contains(&datum_at(r, image, *pc, &c.parent.columns[*pc]))
        };
        let moved = after.filter(|_| action == FkAction::Cascade);
        if !reaches(b) && !moved.is_some_and(reaches) {
            return Fed::Skipped;
        }
    }
    if !matches!(plan.mode, Mode::Spj | Mode::Grouped) {
        dirty.mark_all(plan);
        return Fed::Recorded;
    }
    if c.derived {
        return feed_derived_cascade(plan, c, action, dirty, b, after, image);
    }
    let Some(pcols) = &c.unit_from_parent else {
        if c.map.is_some() {
            return feed_mapped_cascade(plan, c, ci, action, dirty, b, after, image);
        }
        // Cost (guard R3): the enclosing key/action checks are bounded by the plan's parent key
        // and pinned-value lists and the current old/new row. This arm adds only O(1) reason
        // marking (Copy enum + u64 bit OR): zero allocation, zero queries, and no collection walk
        // for the fixed-size sidecar; child/unit refresh work is deferred to flush.
        dirty.mark_rebuild(RebuildReason::CascadingForeignKey);
        return Fed::Recorded;
    };
    // The children's FK after the change is NULL (SET NULL, or an update the action does not
    // carry into them): their units hold NULL there.
    let nulls = match after {
        Some(_) => action != FkAction::Cascade,
        None => action == FkAction::SetNull,
    };
    // C-01 (#7): a parent unit column the layout leaves out (a STORED key column under a
    // base-only layout): as for an alias's unit, the old and the new key are computed at
    // refresh from the base columns the image carries (derivation site `aliases.len() + ci`).
    if let Some(m) = image.filter(|m| pcols.iter().any(|&p| m.slot_of(p).is_none())) {
        if !pcols
            .iter()
            .all(|&p| m.slot_of(p).is_some() || derivable(&c.parent, p, m))
        {
            return underivable(plan, &c.parent.name, dirty);
        }
        let moved = after.filter(|_| action == FkAction::Cascade);
        let site = plan.aliases.len() + ci;
        buffer_derived(dirty, site, &c.parent, pcols, m, Some(b), moved, |o, n| {
            n != Some(o)
        });
        if nulls {
            dirty.mark(pcols.iter().map(|_| Datum::Null).collect());
        }
        return Fed::Recorded;
    }
    let unit = |row: RowImage<'_>| -> Key {
        pcols
            .iter()
            .map(|&p| datum_at(row, image, p, &c.parent.columns[p]))
            .collect()
    };
    dirty.mark(unit(b));
    if let Some(a) = after.filter(|_| action == FkAction::Cascade) {
        dirty.mark(unit(a));
    }
    if nulls {
        dirty.mark(pcols.iter().map(|_| Datum::Null).collect());
    }
    Fed::Recorded
}

/// Whether an UPDATE moved the parent key `cols` of `t` (C-01, #7). A key column the layout
/// leaves out moved exactly when a base column it is computed from moved ([`derivable`]: the
/// value is a function of them); one that cannot be computed counts as moved. A few compares,
/// no allocation.
fn key_moved(
    t: &crate::catalog::TableInfo,
    cols: &[usize],
    b: RowImage<'_>,
    a: RowImage<'_>,
    image: Option<&ImageMap>,
) -> bool {
    let moved = |k: usize| match slot_of(image, k) {
        Some(s) => !b.same_at(a, s),
        None => false,
    };
    cols.iter().any(|&p| match image {
        Some(m) if m.slot_of(p).is_none() => {
            !derivable(t, p, m)
                || t.columns[p]
                    .generated
                    .iter()
                    .flat_map(|g| g.deps.iter().flatten())
                    .any(|&k| moved(k))
        }
        _ => moved(p),
    })
}

/// A derived cascade (see `CascadeRoute::derived`): partial unit keys from the parent's old key
/// (and its new key, or NULLs, as the action sets the children's FK), and for each pinned alias
/// whose values hold the old or new key, the presence lookups that give the units of those
/// child rows. A parent row the view cannot read (a short image that omits a column the route
/// reads, or a partial JSON update of one) takes one counted streamed rebuild
/// ([`ViewDirty::rebuild`]), with a warning: those units are unknown, and a build from the source
/// is exact for all of them. A key column the layout leaves out (C-01, #7) is not such a row: the
/// route reads no value of it (see below).
fn feed_derived_cascade(
    plan: &ViewPlan,
    c: &CascadeRoute,
    action: FkAction,
    dirty: &mut ViewDirty,
    b: RowImage<'_>,
    after: Option<RowImage<'_>>,
    image: Option<&ImageMap>,
) -> Fed {
    // Cost per parent event (old side, plus new side when present): `need` is a lazy chain over
    // `parent_cols`, `pinned` and `partial_from_parent`, all plan-fixed, so it allocates no Vec.
    // Readability walks the parent catalog (schema bound) without a map or only those needed
    // positions with one; Pg's existing slot lookup is bounded by image width. The NoSlot check
    // walks the same plan lists. Pinned matching walks each `Pinned::values` list (plan-fixed),
    // `marks`/`holds` are foldhash sets with expected O(1) insertion; their distinct values are
    // bounded by the plan's pinned values. Partial-unit handling walks `partial_from_parent` and each
    // `pcols` list (plan-fixed), builds one boxed key per old/new side (plus datum bytes), and may
    // grow `dirty.partial` and its hash sets. No SQL query is issued here; refresh queries are
    // deferred to flush.
    // The parent columns the route reads: the key, the pinned ones, and the ones the partial
    // unit keys are made of, read on the layout the image is in ([`cascade::readable`]).
    // Built lazily per image read, as main passed it to `cascade::carries`: no allocation per
    // parent row event (guard R3).
    let need = || {
        c.parent_cols
            .iter()
            .copied()
            .chain(c.pinned.iter().map(|p| p.parent_col))
            .chain(
                c.partial_from_parent
                    .iter()
                    .flat_map(|(_, ps)| ps.iter().copied()),
            )
    };
    let read = |r: RowImage<'_>| cascade::readable(&c.parent, r, image, need());
    // The children's FK after the change: the new key (CASCADE update) or NULL (SET NULL).
    let new_key = after.filter(|_| action == FkAction::Cascade);
    let worst = read(b).max(new_key.map_or(Readable::Yes, read));
    if worst == Readable::Short {
        // #321's counted short image, answered by the streamed rebuild (`mark_all` is closed to
        // new uses until the whole-view refresh lands: path-to-green step 1c, the owner's rule).
        partial_parent_image(&plan.name, &c.parent.name);
        dirty.short_image();
        // Cost (guard R3): beyond the existing short-image/WARN path, this arm adds O(1) reason
        // marking (Copy enum + u64 bit OR), with no allocation, query, or collection walk for the
        // sidecar. The enclosing per-parent-event bounds above cover the plan-fixed key, pinned,
        // and partial lists and the old/new row keys; refresh SQL remains deferred to flush.
        dirty.mark_rebuild(RebuildReason::UnreadableImage);
        return Fed::Recorded;
    }
    if let (Readable::NoSlot, Some(m)) = (worst, image) {
        // C-01 (#7): a parent key column the layout leaves out (a STORED one). The route reads
        // values only at the pinned and partial-unit columns, which the analyzer never takes
        // from a generated column (`analyze::filter_or_key_column`), and whether the key moved
        // was settled from the base columns it is computed from (`key_moved`): the route stays
        // keyed by what the image carries. A value column with no slot is the residual of an
        // ALTER under a live view.
        let mut values = c.pinned.iter().map(|p| p.parent_col).chain(
            c.partial_from_parent
                .iter()
                .flat_map(|(_, ps)| ps.iter().copied()),
        );
        if values.any(|p| m.slot_of(p).is_none()) {
            return underivable(plan, &c.parent.name, dirty);
        }
    }
    let datum = |r: RowImage<'_>, p: usize| datum_at(r, image, p, &c.parent.columns[p]);
    let mut fed = Fed::Skipped;
    for pin in &c.pinned {
        let key = |r: RowImage<'_>| {
            let v = datum(r, pin.parent_col);
            pin.values
                .iter()
                .find(|(x, _)| *x == v)
                .map(|(x, k)| (*k, x.clone()))
        };
        if let Some(m) = key(b) {
            dirty.push_mark(m);
            fed = Fed::Recorded;
        }
        if let Some(h) = new_key.and_then(key) {
            dirty.push_hold(h);
            fed = Fed::Recorded;
        }
    }
    if c.partial_from_parent.is_empty() {
        return fed;
    }
    for (set, pcols) in &c.partial_from_parent {
        let key = |r: RowImage<'_>| -> Key { pcols.iter().map(|&p| datum(r, p)).collect() };
        let new = match new_key {
            Some(a) => Some(key(a)),
            None if action == FkAction::SetNull => {
                Some(pcols.iter().map(|_| Datum::Null).collect())
            }
            None => None,
        };
        for k in std::iter::once(key(b)).chain(new) {
            let fresh = dirty.insert_partial(*set, k);
            dirty.tally.id(fresh);
        }
    }
    Fed::Recorded
}

/// A cascade the map follows: the parent's old key, and the children's new FK (the new key of a
/// CASCADE update, NULLs for SET NULL; none when they are deleted), for the next refresh to
/// resolve. A parent row the view cannot read is handled as in [`feed_derived_cascade`]: one
/// counted streamed rebuild.
#[allow(clippy::too_many_arguments)] // feed_mapped_cascade: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
fn feed_mapped_cascade(
    plan: &ViewPlan,
    c: &CascadeRoute,
    ci: usize,
    action: FkAction,
    dirty: &mut ViewDirty,
    b: RowImage<'_>,
    after: Option<RowImage<'_>>,
    image: Option<&ImageMap>,
) -> Fed {
    // Cost per parent event: up to two readability checks over `parent_cols` (the plan's key
    // list; schema-bounded catalog walk without a map, O(parent_cols) with one). Building old/new
    // keys walks `parent_cols` and allocates one boxed key per side (plus datum bytes). Gap helpers
    // walk only the old/new FK bucket, bounded by the live kept-child count under that key (not a
    // constant), and price each row's values with the `m.cols` bound; `kept_under_new`'s nested
    // walk is bounded by `child_cols` × `m.cols` (plan lists) and clones selected rows/keys, and
    // `expand` walks the returned rows and replays them through plan aliases/routes, allocating
    // kept images/replay buffers per row. Cache access is by hash key, not a full cache scan;
    // `cascade_budget_gap` is indexed by the plan's cascade count and `old.clone` is gap-only.
    // The optional naming path's `name_pending` is a foldhash set: duplicate parent keys do not
    // grow it, insertion is expected O(1), and its size is distinct pending parent keys. No SQL query
    // is issued here; the naming read and whole-view work are deferred to flush.
    // The route reads the parent's key, and nothing else of it — on the layout the image is in
    // ([`cascade::readable`]): a compacted parent image whose key has a slot is read, not charged.
    // The transitive `expand` -> `replay_with_image` walk is bounded by the plan's alias/cascade
    // lists and, at each visited route, the old/new FK buckets; it allocates only for returned
    // kept rows and issues no SQL itself. Each route's bucket bounds its row work, rather than a
    // whole-cache scan.
    let read =
        |r: RowImage<'_>| cascade::readable(&c.parent, r, image, c.parent_cols.iter().copied());
    let worst = read(b).max(after.map_or(Readable::Yes, read));
    if worst != Readable::Yes {
        // The change is not recorded, so the rows the map keeps under the parent's old key are
        // no longer known to belong to it: the map is distrusted until it is seeded again.
        dirty.cache.distrust = true;
        // A short image is #321's counted one, answered by the streamed rebuild as on main (see
        // the derived-cascade site for why `mark_all` is closed to new uses until step 1c).
        if worst == Readable::Short {
            partial_parent_image(&plan.name, &c.parent.name);
            dirty.short_image();
            // Cost (guard R3): the existing short-image/distrust updates plus O(1) reason marking
            // (Copy enum + u64 bit OR) are the only added work here: the reason allocates nothing,
            // issues no query, and walks no collection. The enclosing cost note above bounds the
            // cache/gap/row work by the plan route and current parent/kept rows; SQL is deferred.
            dirty.mark_rebuild(RebuildReason::UnreadableImage);
            return Fed::Recorded;
        }
        // C-01 (#7): a parent key the layout has no slot for (a STORED key column). The map is
        // addressed by that key as the event arrives, so no refresh can compute it in time:
        // setup refuses such a plan (`derive_refusal`), and what still gets here is the window
        // between an ALTER and the re-plan — the same distrust and rebuild, with its WARN and
        // without #321's count.
        return underivable(plan, &c.parent.name, dirty);
    }
    let key = |r: RowImage<'_>| -> Key {
        c.parent_cols
            .iter()
            .map(|&p| datum_at(r, image, p, &c.parent.columns[p]))
            .collect()
    };
    let new = match (after, action) {
        (Some(a), FkAction::Cascade) => Some(key(a)),
        (None, FkAction::Cascade) => None,
        _ => Some(c.parent_cols.iter().map(|_| Datum::Null).collect()),
    };
    let old = key(b);
    // A map that cannot vouch for its kept rows (see `Cache::distrust`: an image it had to keep,
    // or a parent change it could not read) cannot name the units this change moves: whatever it
    // holds, the whole view is refreshed for it. `parent` below still moves what the map does
    // hold, and the cost stays one refresh of the view per flush.
    let distrust = dirty.cache.distrust;
    if dirty.cache.gap {
        dirty.tally.cascade_gaps += 1;
        cascade_gap(&plan.name, &c.parent.name, &old, &mut dirty.cache.warned_at);
    }
    // A gap window (a restart): the seed read already moved the children, so `by_fk[old]` holds
    // nothing and the units under them would stay stale. Read the NEW side and expand it as if
    // their FK were still `old` (the shape of the normal path). Nothing outside a gap window.
    let moved = match (&new, dirty.cache.gap, action) {
        (Some(n), true, FkAction::Cascade) => kept_under_new(c, &dirty.cache, ci, &old, n),
        _ => Vec::new(),
    };
    // A route the byte budget stopped (see `ViewDirty::cascade_budget_gap`): the map cannot
    // vouch that it names every child under `old` — rows the budget skipped were never kept,
    // and the seed read skipped its share too — so whatever the map below answers, the units of
    // the rows it is missing are unknown. Decide after `old` moves into the arms; the clone is
    // paid only while the route is gapped, on a parent change (never per row event).
    let budget_gap = dirty.cascade_budget_gap.get(ci).copied().unwrap_or(false);
    let old_for_gap = budget_gap.then(|| old.clone());
    let fed = match cache_parent(dirty, ci, &old, new.as_ref()) {
        // Logged while seeding: `drain` expands it once the cache is installed, so the
        // version must hold this change's position until then.
        None => Fed::Recorded,
        // No kept child row under `old` (none exists) nor under `new` (a gap healed by the
        // read above): no unit can change, and Recorded would pin the version's replay position
        // with nothing left to refresh it. Inside a gap window one case is not healable at all:
        // a vanished child (a delete, or SET NULL / SET DEFAULT) is gone from the source and from
        // the cache, so its units cannot be named from either. Mark the whole view: one refresh of
        // it per window (`all` coalesces), not a rebuild.
        Some(rows) if rows.is_empty() && moved.is_empty() => {
            if dirty.cache.gap && children_vanish(new.as_ref()) {
                // Name the vanished children from the materialized table when the plan says the
                // route can (one bounded read by the old key); otherwise the whole-view refresh.
                if c.name_cols.is_some() {
                    dirty.name_cascade(ci, old)
                } else {
                    dirty.mark_all_gap(plan);
                }
                Fed::Recorded
            } else {
                Fed::Skipped
            }
        }
        Some(rows) => {
            let mut fed = if rows.is_empty() {
                Fed::Skipped
            } else {
                expand(plan, ci, rows, new.as_ref(), dirty)
            };
            if !moved.is_empty() && expand(plan, ci, moved, new.as_ref(), dirty) == Fed::Recorded {
                fed = Fed::Recorded;
            }
            // A partial cache inside a gap window (the live #167 finding, soak seed
            // 0x37d9e7d0bd6339ee): the seed read already moved the window's children, so `rows`
            // can name only *some* of the children kept under `old`, and the marks on those
            // cannot heal the vanished ones (a delete, or SET NULL / SET DEFAULT leaves them at
            // no nameable FK). Mark the whole view as in the all-vanished case above — `all`
            // coalesces, so the window costs at most one refresh per flush, and the marks of the
            // kept rows above stand. A `moved` side is a CASCADE key update (the children did
            // not vanish), whose new-side read above is exact, so this arm cannot reach there.
            if dirty.cache.gap && children_vanish(new.as_ref()) {
                if c.name_cols.is_some() {
                    dirty.name_cascade(ci, old)
                } else {
                    dirty.mark_all_gap(plan);
                }
                fed = Fed::Recorded;
            }
            fed
        }
    };
    // A distrusted map names nothing: the units this parent change moved are unknown whatever the
    // cache says, so the view is rebuilt (the streamed answer, as on main; the marks and
    // expansions above stand). Rebuilding seeds the cache again, which heals the distrust.
    if distrust {
        // Cost (guard R3): after the bounded cache/expand work described above, this arm adds one
        // Copy-enum pass and one u64 bit OR. The reason sidecar allocates nothing, queries nothing,
        // and walks no collection; cache/row collections remain bounded by the plan route and the
        // current parent/kept rows, with refresh SQL deferred to flush.
        dirty.mark_rebuild(RebuildReason::CascadeCacheDistrust);
        return Fed::Recorded;
    }
    // The budget-gap answer of the note above, in the one routine `drain`'s replay runs too
    // ([`answer_budget_gap`]): the bounded naming read for a delete on a route that can name, else
    // one in-place whole-view refresh — a refresh, never a rebuild (owner rule); `all` and the
    // pending names coalesce, so the parent changes of one flush cost one refresh.
    // (`a_key_move_on_a_budget_gapped_nameable_route_pays_the_refresh_not_the_naming_read` is the
    // pin of the key move: it is what the chaos scenario's fifth view caught, the view's rows
    // missing after `UPDATE entities SET id = 40`.)
    if let Some(old) = old_for_gap {
        answer_budget_gap(plan, c, ci, old, new.as_ref(), dirty);
        return Fed::Recorded;
    }
    fed
}

// --- The cascade cache's byte budget (review R-01, budget PR M4) -------------------------
//
// The counter and the stop-keep live here, at the call sites, and `src/cascade.rs` itself is
// untouched: the cache stays plain data with no accounting of its own. The budget arrives
// once at engine startup (`set_cascade_budget`, beside the other budgets resolved from
// `Config::mem`): what the hot path pays per event that touches a cached route is one relaxed
// atomic load and one deterministic size estimate — no allocation, and nothing at all for the
// events that touch no cached route (these wrappers run only where the cache ran before). The
// budget is ONE process-wide pot (review R-8), not a per-version ceiling: the keep site reads the
// shared `cascade` gauge beside its own counter, so the bound is the aggregate over every view and
// version — one extra relaxed load on a keep with a budget set, and nothing more. Past
// the budget nothing more is kept (the `put` is skipped) and the route is latched as a gap;
// parent changes on a gapped route pay the bounded name read or one whole-view refresh (see
// `feed_mapped_cascade`), a refresh and never a rebuild. No kept entry is ever evicted (a
// half-evicted map would lie about what it holds), so the cache sits at budget + one entry's
// overshoot, which is why the gauge may read a hair above the budget and stays there.

/// The cascade cache's byte budget (`Config::mem.cascade_hold_bytes`), stored once at engine
/// startup like the other M1 budgets — the hot path reads a number, it resolves nothing.
/// 0 means unbounded: the default for unit tests and library use, the pre-budget behaviour.
static CASCADE_BUDGET: AtomicU64 = AtomicU64::new(0);

/// Records the cascade cache's byte budget (see [`CASCADE_BUDGET`]).
///
/// Not `pub`, and one caller: the engine's startup (`Engine::start`, beside the other budgets
/// resolved from `Config::mem`). `Engine` is a private type with a single construction site, in that
/// same function, and `start` is `pub(super)` with one caller (`run`), so building an engine without
/// this running is not a path — and the `debug_assert` at the construction site says so in the build
/// that could otherwise take the shortcut, because 0 here means the whole bound is off. Every unit
/// test that sets it goes through `CascadeBudgetGuard`, which restores what it found.
///
/// One static for the process, and it IS the pot every live version shares (review R-8): the
/// counter each version carries (`KeptBytes`) charges the shared `cascade` gauge, and the keep site
/// ([`cache_child`]) compares the gauge's aggregate — every version's bytes at once — against this
/// number, not one version's own total. What it shares with the total it was derived from is the
/// *process* (the cgroup limit, or `LAZYVIEW_MEMORY_BUDGET_BYTES`, and
/// `LAZYVIEW_TEST_CASCADE_HOLD_BYTES`, which is process env too), so every engine in a process
/// resolves the same number and the last startup is a no-op for the others. Where that is not true —
/// a fixture with two engines and two configs — the last startup wins for every engine, so it says
/// so once here instead of leaving it silent. See the body of #592 for why a static and not the
/// per-instance field `exec::Dedup::new` takes.
pub(crate) fn set_cascade_budget(bytes: u64) {
    let previous = CASCADE_BUDGET.swap(bytes, Ordering::Relaxed);
    // The shared gauge publishes the budget beside the bytes held, from this one call: an operator
    // reading `lazyview_bytes_held{kind="cascade"}` on `/metrics` sees the number the bound enforces
    // next to it, and the two cannot disagree because only here either of them is written.
    cascade_held_gauge().set_budget(bytes);
    if previous != 0 && bytes != 0 && previous != bytes {
        tracing::warn!(
            previous,
            bytes,
            "the cascade cache's byte budget is one process-wide number: the last engine to start set it for every engine in this process (engines that share a process normally resolve the same value, since the memory total and LAZYVIEW_TEST_CASCADE_HOLD_BYTES are both per process)"
        );
    }
}

pub(crate) fn cascade_budget() -> u64 {
    CASCADE_BUDGET.load(Ordering::Relaxed)
}

/// The label of this cache's kind in the shared held-bytes gauge ([`crate::metrics::HeldGauge`],
/// review R-7.2): `/metrics` shows `lazyview_bytes_held{kind="cascade"}` and
/// `lazyview_budget_decisions_total{kind="cascade"}`. A name, not a type — the XA rows of a
/// prepared transaction register their own kind through the same function.
pub(crate) const CASCADE_HELD_KIND: &str = "cascade";

/// The process's `cascade` gauge, registered on first use and cached so the charge path takes no
/// lock. Process-wide like [`CASCADE_BUDGET`] for the same reason: the bytes the caches of a process
/// hold are one fact about that process's memory, resolved from one cgroup limit, and a test binary
/// that runs several engines must render what the process holds rather than one engine's view of it.
pub(crate) fn cascade_held_gauge() -> &'static crate::metrics::HeldGauge {
    static GAUGE: OnceLock<&'static crate::metrics::HeldGauge> = OnceLock::new();
    GAUGE.get_or_init(|| crate::metrics::held_gauge(CASCADE_HELD_KIND))
}

/// One owner's record of the bytes it keeps out of a byte-bounded buffer: for the cascade cache it
/// is one live version's share of the one process-wide `cascade` pot (review R-8), and the only
/// thing that charges that gauge; its second user is the engine's XA hold, where one record belongs
/// to one unresolved transaction
/// ([`crate::engine::stream`]'s `XaTxn::bytes`, [`crate::metrics::XA_HELD_KIND`]). Both are held by
/// the same two rules, which are why this is a type rather than the plain `u64` one of them was.
///
/// Two rules make the shared reading honest, and both are why this is a type rather than the plain
/// `u64` it was (review R-7.2, issue #599):
///
/// * Every change reaches the gauge as a **delta** ([`crate::metrics::HeldGauge::charge`] /
///   [`crate::metrics::HeldGauge::release`]) — never as a total a caller computed about itself and
///   stored, which is the shape #599 filed: a plain store of a locally computed value can land
///   behind another thread's and publish bytes the real counter gave back.
/// * [`Drop`] gives the remainder back, so the process's number follows the *cache's* lifetime and
///   not the last time a flush happened to look. `ViewDirty::merge` drops a cache, a build replaces
///   a version, a slot goes when its view does: none of those paths can be forgotten, because there
///   is nothing to remember — the record itself is what owes the bytes.
///
/// What it holds is the same deterministic estimate as before ([`kept_entry_bytes`]), and it is this
/// version's contribution to the one pot: the budget is compared against the shared gauge's
/// aggregate — every live version's bytes at once, `gauge().held()` — and this record's `value` is
/// what `cache_child` subtracts back out of that aggregate so a version is charged only for the room
/// IT would take (review R-8). The per-version `value` is still the number a live view publishes
/// (`/stats`, and the counter the map is checked against); the pot it lives in is the gauge.
#[derive(Debug, Default)]
pub struct KeptBytes {
    value: u64,
    /// The counter these bytes are charged to, in the shared registry
    /// ([`crate::metrics::HeldGauge`]). `None` is the engine's own `cascade` kind
    /// ([`CASCADE_HELD_KIND`]), resolved through the cached static so the charge path takes no lock;
    /// `Some` is a caller's own gauge, resolved ONCE here for the same reason — the XA hold is the
    /// engine's second user of this record ([`crate::metrics::XA_HELD_KIND`], review R-7.2) and its
    /// charge path runs per kept row image, so it must not pay the registry's mutex per event. A
    /// test of the mechanics below uses the same field with its own kind, whose assertions are exact
    /// and therefore must not race with every other test of this binary that keeps rows.
    gauge: Option<&'static crate::metrics::HeldGauge>,
}

impl KeptBytes {
    /// A record that charges the kind `kind` instead of the engine's `cascade` kind, resolving the
    /// name through the registry ([`crate::metrics::held_gauge`]). Its users are the tests of the
    /// mechanics below, whose assertions are exact and therefore must not race with every other
    /// test of this binary that keeps rows, and any other once-per-process site: the registry costs
    /// a mutex and a scan, so a record created per kept row image or per XA transaction takes
    /// [`Self::in_gauge`] with the cached gauge instead (the `xa` hold's `XA START` arm does). The
    /// gauge is resolved here, once, and stored: see [`Self::gauge`].
    pub fn in_kind(kind: &'static str) -> Self {
        Self {
            value: 0,
            gauge: Some(crate::metrics::held_gauge(kind)),
        }
    }

    /// A record charged to a counter the caller already resolved — the same stored `&'static` as
    /// [`Self::in_kind`], without the trip through the registry that resolves a name to one. Where
    /// the record is created once per process, `in_kind` is right: the registry's mutex and its
    /// scan of the kinds are the price of naming the kind, and nothing else. Where it is created on
    /// a path that runs again and again, it is not, and the caller passes the cached gauge instead:
    /// this is how the engine's `XA START` arm charges the `xa` pot
    /// ([`crate::metrics::xa_held_gauge`], [`crate::engine::stream`] — guard R3, PR #588 round 8),
    /// exactly as the charge path of every kept row image already does.
    #[inline]
    pub fn in_gauge(gauge: &'static crate::metrics::HeldGauge) -> Self {
        Self {
            value: 0,
            gauge: Some(gauge),
        }
    }

    /// The counter these bytes are charged to.
    #[inline]
    pub(crate) fn gauge(&self) -> &'static crate::metrics::HeldGauge {
        match self.gauge {
            None => cascade_held_gauge(),
            Some(g) => g,
        }
    }

    /// The bytes this version's cache holds (the number the budget is compared against).
    #[inline]
    pub fn get(&self) -> u64 {
        self.value
    }

    /// Keeps `bytes` more: charges the counter and the shared gauge by exactly that delta.
    #[inline]
    pub fn add(&mut self, bytes: u64) {
        if bytes != 0 {
            self.value += bytes;
            self.gauge().charge(bytes);
        }
    }

    /// Frees `bytes` the counter holds: the exact counterpart of [`Self::add`], for the case where
    /// the caller already knows what the entry it is dropping was worth (`kept_entry_bytes` of the
    /// entry looked up by key before removal, so the two cancel exactly). What goes back to the
    /// process is what THIS record was holding and never more: a release larger than the record is
    /// its owner's bug (a debug build says so), and the published number is not allowed to pay for
    /// it by dropping below what the rest of the process really holds.
    #[inline]
    pub fn sub(&mut self, bytes: u64) {
        let had = self.value;
        let back = had.min(bytes);
        if back != 0 {
            self.value = had - back;
            self.gauge().release(back);
        }
        debug_assert!(
            back == bytes,
            "released {bytes} bytes a cascade cache was not holding (it had {had}): the accounting \
             of the call site is unbalanced",
        );
    }

    /// Moves the record to `bytes` exactly, charging or releasing the difference: for the callers
    /// that compute the new total from the map rather than from one entry — a build installing a
    /// whole seeded cache, and a parent key update that re-prices a whole FK bucket by the
    /// difference of its key sizes. Still one delta on the gauge, never an absolute store.
    pub fn set(&mut self, bytes: u64) {
        if bytes == self.value {
            return;
        }
        if bytes > self.value {
            self.gauge().charge(bytes - self.value);
        } else {
            self.gauge().release(self.value - bytes);
        }
        self.value = bytes;
    }

    /// Takes over the bytes `src` was holding (it comes away empty, so its own drop owes nothing):
    /// the one way a count moves between two buffers without the process seeing them twice —
    /// `ViewDirty::take` hands the record back from the flush's copy to the buffer that keeps the
    /// cache, and installing a built version moves the new version's count into the live one. The
    /// two records are of one kind in the engine (it has one); should a caller ever mix them, the
    /// bytes leave the source's kind as they enter the target's, which the `debug_assert` below
    /// makes a test failure rather than a silent skew of two operators' numbers.
    pub fn absorb(&mut self, mut src: KeptBytes) {
        let moved = std::mem::take(&mut src.value);
        let from = src.gauge;
        let same = match (from, self.gauge) {
            (None, None) => true,
            (Some(a), Some(b)) => std::ptr::eq(a, b),
            _ => false,
        };
        if same {
            // Same kind — the engine's one path per buffer (the process has a single `cascade` kind
            // and a single `xa` kind). `src`'s
            // `moved` bytes are ALREADY on the shared gauge: `src` charged them on the way in, and it
            // comes away empty (`value` taken above) so its `Drop` gives nothing back. Fold them into
            // this record's value WITHOUT charging again — the gauge already holds them. The old code
            // called `self.set(moved)`, which charges `moved - self.value` and counted those bytes a
            // second time; a per-version reader never saw it (it reads THIS record's `value`, right
            // either way), but the aggregate bound (review R-8) measures the shared gauge, so every
            // flush `take` and every build swap would have inflated the one pot by the version's whole
            // cache and pushed it past the budget the pot exists to enforce. Additive (`+=`), so a
            // caller that ever absorbs into a non-empty record keeps its own bytes on the books too.
            self.value += moved;
            return;
        }
        // The count moves between kinds: what this record held goes back to the kind it was charged
        // to and what `src` held is given up THERE and charged HERE, so no kind ends up counting
        // bytes the other one holds. The engine has one kind per buffer, so this is the cross-kind
        // path (a test's own kind, or a record that changed hands between the two buffers); the
        // same-kind path above is the hot one.
        let mine = std::mem::take(&mut self.value);
        self.gauge().release(mine);
        src.gauge().release(moved);
        self.gauge = from;
        self.value = 0;
        self.set(moved);
    }
}

impl Drop for KeptBytes {
    fn drop(&mut self) {
        // The lifecycle half of R-7.2: whatever this record still stands for goes back to the
        // process's number here, so a cache that left with its buffer (merged away, replaced by a
        // build, dropped with its view) cannot leave the gauge holding bytes nothing holds. The same
        // delta path as every other change, never a stored total.
        if self.value != 0 {
            self.gauge().release(self.value);
            self.value = 0;
        }
    }
}

/// Estimated bytes of one stored value: the same value always gives the same number, which is
/// what makes an insertion and the removal of that same entry cancel exactly (a removal looks
/// the entry up by key before dropping it). Not malloc accounting: the `Datum` word is taken
/// inline and only `Bytes` adds heap — the same direction of undercount as the engine's
/// `KEY_BYTES` estimate ("wide images count low"), which the sizing rule prices in.
fn datum_bytes(d: &Datum) -> usize {
    match d {
        Datum::Bytes(b) => b.len(),
        _ => 0,
    }
}

fn key_bytes(k: &Key) -> usize {
    k.len() * std::mem::size_of::<Datum>() + k.iter().map(datum_bytes).sum::<usize>()
}

/// The estimate for one kept child row that carries `fk` as its FK: its key, that FK, and its
/// stored column values (the `HashMap` slot overhead stays uncounted, as `KEY_BYTES` leaves it: a
/// known low estimate the sizing rule multiplies, not a leak).
///
/// The FK is a parameter rather than read from the row because the parent-change accounting has to
/// price a row it has NOT moved yet at the FK the move will give it ([`Cache::parent`] re-puts each
/// row of the bucket with `fk = new`, including the all-NULL key of a SET NULL / SET DEFAULT, which
/// is why the fee cannot be read off `children_vanish`: what vanishes there is the FK's NAMEABILITY
/// for a refresh, not the map's rows).
fn kept_entry_bytes_at(key: &Key, fk: &Key, values: &[Option<Datum>]) -> usize {
    #[cfg(test)]
    work::rows(1);
    kept_entry_bytes_at_walk(key, fk, values)
}

/// [`kept_entry_bytes_at`], uncounted: the whole-cache walks — [`cache_bytes`], the check of the
/// kept sums against the map — price every stored row through this, so the count of [`work`] is the
/// pricing the per-keep path does and nothing else (the split `IdSet::bytes` / `IdSet::walk_bytes`
/// makes for the same reason).
fn kept_entry_bytes_at_walk(key: &Key, fk: &Key, values: &[Option<Datum>]) -> usize {
    key_bytes(key)
        + key_bytes(fk)
        + std::mem::size_of_val(values)
        + values.iter().flatten().map(datum_bytes).sum::<usize>()
}

/// Test-only count of the rows the byte estimate prices ([`kept_entry_bytes_at`]), counted at the
/// estimator itself the way `crate::dedup::buffer::work` counts the ids its byte estimate walks
/// (#607/#614): the keep path prices the ONE row it is putting, whatever the cache or the process's
/// aggregate holds, and a count is what pins that — not a timer.
#[cfg(test)]
pub(crate) mod work {
    use std::cell::Cell;

    thread_local! {
        static PRICED: Cell<u64> = const { Cell::new(0) };
    }

    /// `n` rows priced by the estimator.
    pub(crate) fn rows(n: usize) {
        PRICED.with(|v| v.set(v.get() + n as u64));
    }

    /// The rows priced on this thread since the last call.
    pub(crate) fn take() -> u64 {
        PRICED.with(|v| v.replace(0))
    }
}

/// The estimate for one kept child row as it stands (see [`kept_entry_bytes_at`]).
pub(crate) fn kept_entry_bytes(key: &Key, row: &KeptRow) -> usize {
    kept_entry_bytes_at(key, &row.fk, &row.values)
}

/// The kept bytes of a whole cache (the estimate above): the two places a cache arrives whole
/// rather than row by row account with this one walk — a build installing its seeded cache (the
/// seed read enforced the budget as it filled), and the rare `restore_lost_caches`. Once per
/// build or sync, never per event. It prices through the uncounted
/// [`kept_entry_bytes_at_walk`], so a check of the kept sums never appears in the per-keep count
/// of [`work`].
pub(crate) fn cache_bytes(cache: &cascade::Cache) -> u64 {
    cache
        .routes
        .iter()
        .flat_map(|r| r.rows.iter())
        .map(|(k, row)| kept_entry_bytes_at_walk(k, &row.fk, &row.values) as u64)
        .sum()
}
/// Latches route `ci`'s budget gap (see [`ViewDirty::cascade_budget_gap`]), warns once per
/// latch (a transition, not per event: the same cache warns again only when it heals and gaps
/// afresh) and counts the decision into the report fact.
pub(crate) fn note_cascade_over_budget(dirty: &mut ViewDirty, ci: usize) {
    if dirty.cascade_budget_gap.len() <= ci {
        dirty.cascade_budget_gap.resize(ci + 1, false);
    }
    dirty.cascade_budget_events += 1;
    if !dirty.cascade_budget_gap[ci] {
        dirty.cascade_budget_gap[ci] = true;
        tracing::warn!(
            route = ci,
            budget = cascade_budget(),
            held = dirty.cache_bytes.get(),
            "the cascade cache reached its byte budget: this route stops keeping child rows, and a parent change on it costs a bounded name read or a whole-view refresh (the memory budget of the process, and so this budget, is set by LAZYVIEW_MEMORY_BUDGET_BYTES)"
        );
    }
}

/// `Cache::child` at the byte budget: accounts `ViewDirty::cache_bytes` exactly on both sides
/// (the entry leaving is looked up by key, the entry entering is estimated with the same
/// function), and past the budget keeps the removal only — which frees memory — skipping the
/// keep and latching the route's gap. While the cache is seeding the change is logged for
/// `drain`, which accounts it then (the rows map does not move here).
fn cache_child(dirty: &mut ViewDirty, ci: usize, old: Option<Key>, new: Option<(Key, KeptRow)>) {
    if dirty.cache.is_seeding() {
        dirty.cache.child(ci, old, new);
        return;
    }
    // What leaves the map, counted in the three parts a refusal separates: `removed` is the entry
    // under `old`, which `Cache::child` deletes on BOTH paths; `add` is what the put writes;
    // `replaced` is the entry the put OVERWRITES under the new key, which leaves the map ONLY when
    // the put runs. The put runs on every accept, including the same-key case — `feed_map_with_image` /
    // `feed_mapped_cascade` pass `old = None` for an update that keeps the child's key or moves
    // only the FK, and the row is already in the map — so the overwritten entry is measured
    // whenever a put is on the table, not only when the key moved. Skipping it there charged a
    // same-key update as a fresh insert (the record drifted above the map by one entry and the
    // later release tripped `KeptBytes::sub`'s canary). When `old` is that same key the put does
    // not run: `remove_row` already deleted the entry, and the refusal path below releases
    // `removed` alone, which is the same number.
    let mut removed: u64 = 0;
    if let Some(k) = old.as_ref() {
        if let Some(r) = dirty.cache.rows(ci).and_then(|rt| rt.rows.get(k)) {
            removed += kept_entry_bytes(k, r) as u64;
        }
    }
    let add = new
        .as_ref()
        .map(|(k, row)| kept_entry_bytes(k, row) as u64)
        .unwrap_or(0);
    let mut replaced: u64 = 0;
    if let Some((nk, _)) = new.as_ref() {
        if let Some(r) = dirty.cache.rows(ci).and_then(|rt| rt.rows.get(nk)) {
            replaced += kept_entry_bytes(nk, r) as u64;
        }
    }
    let after = dirty
        .cache_bytes
        .get()
        .saturating_sub(removed)
        .saturating_sub(replaced)
        .saturating_add(add);
    let budget = cascade_budget();
    // R-8: ONE process-wide pot, shared by every view and every live version. The bound to respect
    // is not this version's own `after` but the aggregate the shared `cascade` gauge carries once
    // THIS version's bytes are taken back out of it: `others + after <= budget`, where `others` is
    // every other version's charge on the same gauge. The read is one relaxed load, and it happens
    // only on a keep (`add > 0`) with a budget set (`budget > 0`) — a pure removal, or a view under
    // the library's unbounded default, pays nothing extra. First-come and no fairness beyond that:
    // whichever views keep first take the room, the rest are refused here and run gap-repaired
    // (correct, slower), which is what `crate::mem`'s module docs promise.
    if add > 0 && budget > 0 {
        let others = dirty
            .cache_bytes
            .gauge()
            .held()
            .saturating_sub(dirty.cache_bytes.get());
        if others.saturating_add(after) > budget {
            // Stop keeping: apply the removals only, and make the route a gap. No eviction of kept
            // rows, and no silently stale view: a parent change on the route takes the name read or
            // the whole-view refresh (`feed_mapped_cascade`), and a build seeds the route again. The
            // counter pays `removed` and nothing else — the entry under the new key is still in the map
            // (the image the refused put would have replaced it with never arrived, and the route's gap
            // latch is what keeps that kept row from being trusted for a parent change), so its bytes
            // leaving the counter would have the counter understate the map for good: the bound stops
            // binding while the gauge that reads this same counter still reports room
            // (`cascade_budget_counter_is_the_maps_own_bytes`).
            dirty.cache.child(ci, old, None);
            dirty.cache_bytes.sub(removed);
            note_cascade_over_budget(dirty, ci);
            return;
        }
    }
    dirty.cache.child(ci, old, new);
    dirty.cache_bytes.set(after);
}

/// `Cache::parent` with the accounting, which mirrors the map's two branches exactly:
///
/// * `new` is `None` (a CASCADE delete): the bucket's rows leave the map, so their bytes leave the
///   record — [`KeptBytes::sub`] of the bucket's own total.
/// * `new` is `Some(nk)` — a CASCADE key update, **and a SET NULL / SET DEFAULT as well**, whose
///   key is all NULLs: `Cache::parent` re-puts every row with `fk = nk`, so the rows STAY in the
///   map and only their FK changes. The record pays the sum of the per-row differences, each row
///   priced by the same estimator with its old FK and then with `nk` (the buckets key rows by that
///   FK, so every moved row really did carry `old` — but the rows are what the record counts, so
///   the rows are what it prices).
///
/// The bucket is sized before the call because `Cache::parent` returns the old images and consumes
/// the bucket; one O(bucket) pass beside the one `Cache::parent` itself pays.
///
/// Under R-8 this site is deliberately NOT pot-gated, and the reason is that it never brings a row
/// INTO the map: it re-prices rows [`cache_child`] already admitted (a key update changes their FK)
/// or lets their bytes go (the delete branch). The record has to stay equal to what the map holds,
/// and a refusal here would leave rows in the map that the counter does not count — the one failure
/// that makes the bound stop binding (`cascade_budget_counter_is_the_maps_own_bytes`), while the
/// gauge every later keep is measured against went on reporting room. Growth therefore has exactly
/// one door, the keep in [`cache_child`], and the parent side cannot widen it: a bucket exists only
/// for a parent the kept children point at, so what it can hold is bounded by the keeps the pot
/// already gates.
///
/// What this step is NOT allowed to do is pay for what happens LATER. A SET NULL's rows do leave
/// the map, one step later and by another door: [`expand`] replays the change as the child's own
/// row event, `feed_map_with_image` drops a row whose FK became NULL (a row no parent change can
/// ever find is not worth keeping), and that removal releases the bytes through `cache_child`.
/// Reading [`children_vanish`] here — the question the MARKS arms ask, "can a refresh still NAME
/// these children?", which is not the question the byte accounting asks — as "the rows are gone"
/// released them at both doors, and the second release tripped [`KeptBytes::sub`]'s canary (CI run
/// 1890: "released 192 bytes a cascade cache was not holding (it had 96)").
/// `a_set_null_parent_change_releases_the_moved_rows_once_and_no_more` is the pin.
fn cache_parent(
    dirty: &mut ViewDirty,
    ci: usize,
    old: &Key,
    new: Option<&Key>,
) -> Option<Vec<KeptRow>> {
    let bucket = dirty
        .cache
        .rows(ci)
        .and_then(|rt| rt.by_fk.get(old))
        .map(|keys| {
            let mut kept: u64 = 0;
            let mut moved: i64 = 0;
            for k in keys {
                if let Some(r) = dirty.cache.rows(ci).and_then(|rt| rt.rows.get(k)) {
                    let now = kept_entry_bytes(k, r) as i64;
                    kept += now as u64;
                    // What this row will weigh once the move gives it `new` as its FK: `Cache::parent`
                    // re-puts it (with `fk = new`) for ANY `Some(new)`, so the price of a SET NULL's
                    // step here is the price of a CASCADE key update — the NULL key changes, the entry
                    // stays for now. Its leaving is a later event (the child's own replay), and that
                    // one pays its own way in `cache_child`.
                    if let Some(nk) = new {
                        moved += kept_entry_bytes_at(k, nk, &r.values) as i64 - now;
                    }
                }
            }
            (kept, moved)
        })
        .unwrap_or((0, 0));
    let rows = dirty.cache.parent(ci, old, new);
    if rows.is_some() {
        // The map's two branches, priced by the same estimator the keep side uses, from the rows
        // as they stood: `Cache::parent` DELETES the bucket only when `new` is `None` (a CASCADE
        // delete), and re-PUTS every row under `new` otherwise (a CASCADE key update, and a SET
        // NULL / SET DEFAULT alike — their key is all NULLs, which is a key like any other, and
        // the rows are in the map afterwards).
        if new.is_none() {
            dirty.cache_bytes.sub(bucket.0);
        } else {
            let had = dirty.cache_bytes.get() as i64;
            debug_assert!(
                had + bucket.1 >= 0,
                "the parent move of {old:?} would take the cascade record below zero (it holds \
                 {had}, the bucket's rows move by {}): the accounting of the call site is unbalanced",
                bucket.1,
            );
            dirty.cache_bytes.set((had + bucket.1).max(0) as u64);
        }
    }
    rows
}

/// Whether the units of a parent change's children can still be NAMED from what the cascade map
/// keeps — the question the marks arms ask, and NOT the question the byte accounting asks (see
/// [`cache_parent`], which follows the map instead). `new` is the FK the children get: `None` (a
/// CASCADE delete) leaves nothing anywhere; all NULLs (SET NULL, and SET DEFAULT, which parses as
/// SET NULL) leave the rows in the map under a key no parent change will ever name them by, and
/// the source has no row with that FK either — so a lookup can name neither side, and the view is
/// owed the bounded name read or the whole-view refresh. A CASCADE key update is not: its children
/// sit under a real `new`, and [`kept_under_new`] reads them from there.
fn children_vanish(new: Option<&Key>) -> bool {
    new.is_none_or(|n| n.iter().all(Datum::is_null))
}

/// The budget-gap answer to a parent change on route `ci` (see [`ViewDirty::cascade_budget_gap`]):
/// the ONE routine both sites run, the live parent change in [`feed_mapped_cascade`] and the
/// seeding-log replay in [`drain`] (a refused install leaves every route in this arm just before
/// that replay, `src/engine/build.rs`), so the two cannot drift apart again (they once did: the
/// replay asked `name_cols` alone and paid the naming read for a key move). Counts the decision.
///
/// The bounded read of the materialized table is the COMPLETE answer for one shape only: a CASCADE
/// delete (`new` is `None`, the only way it is). The children are then gone from the source (the
/// server deleted them) and from the materialized table (which is behind), so the target's own rows
/// under `old` are exactly the set the refresh must drop, and there is no other side to name.
/// Whatever else reaches this arm — a CASCADE key update, or a SET NULL / SET DEFAULT that re-keys
/// the children under NULL — MOVES them onto units the target has never seen: a read of the target
/// under the OLD key cannot name a row that is not in it yet, and the map, which normally answers
/// the new side, is precisely what a budget-latched route has stopped vouching for. Those take the
/// in-place whole-view refresh ([`ViewDirty::mark_all_gap`]), which reads the source for both sides,
/// so the moved rows reach the target; a route without `name_cols` takes it for a delete too. Never
/// a rebuild (owner rule), and `all` coalesces: N parent changes of one flush cost one refresh.
///
/// Deliberately NARROWER than [`children_vanish`], which the marks arms ask instead: that one wants
/// to know whether a lookup can still NAME the children (a SET NULL's all-NULL `new` qualifies,
/// since no parent change will ever name them by it), while this one wants to know whether a read of
/// the TARGET suffices — and a SET NULL's new side is rows the target has never had.
fn answer_budget_gap(
    plan: &ViewPlan,
    c: &CascadeRoute,
    ci: usize,
    old: Key,
    new: Option<&Key>,
    dirty: &mut ViewDirty,
) {
    if c.name_cols.is_some() && new.is_none() {
        dirty.name_cascade(ci, old);
    } else {
        dirty.mark_all_gap(plan);
    }
    dirty.cascade_budget_events += 1;
}

/// The kept rows of route `ci` under the parent's NEW key `new`, as [`expand`] wants them: clones
/// that read as the child row BEFORE the key update, so the replay marks the units of both sides.
/// Their stored FK value and their `KeptRow::fk` say `old` (`kept_image` reads the stored value,
/// not `fk`), while `expand` gives the after image `new`. Rows the cache still counts under `old`
/// are left to the normal path. Read it before `Cache::parent` moves the rows.
fn kept_under_new(
    c: &CascadeRoute,
    cache: &cascade::Cache,
    ci: usize,
    old: &Key,
    new: &Key,
) -> Vec<KeptRow> {
    let (Some(route), Some(m)) = (cache.rows(ci), c.map.as_ref()) else {
        return Vec::new();
    };
    // Where the FK columns sit among the stored columns (a stored FK column is the image's value
    // of it; `KeptRow::fk` is only what `kept` read at the event).
    let fk_at: Vec<(usize, usize)> = c
        .child_cols
        .iter()
        .enumerate()
        .filter_map(|(j, &k)| m.cols.iter().position(|&x| x == k).map(|at| (at, j)))
        .collect();
    let under_old = route.by_fk.get(old);
    route
        .by_fk
        .get(new)
        .map(|keys| {
            keys.iter()
                .filter(|k| under_old.as_ref().is_none_or(|o| !o.contains(*k)))
                .filter_map(|k| route.rows.get(k).cloned())
                .map(|mut row| {
                    for &(at, j) in &fk_at {
                        if row.values[at].is_some() {
                            row.values[at] = Some(old[j].clone());
                        }
                    }
                    row.fk = old.clone();
                    row
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The kept child rows of a parent change, expanded into child row changes at event time: a
/// complete row replays through the map (`replay`) with its kept image before, and after
/// carrying the new FK (none when the children are deleted); an incomplete row (a column the map
/// stores that the image does not carry as a value) warns and takes one counted streamed
/// rebuild (`ViewDirty::rebuild`), which seeds the cache again and heals its distrust.
fn expand(
    plan: &ViewPlan,
    ci: usize,
    rows: Vec<KeptRow>,
    new: Option<&Key>,
    dirty: &mut ViewDirty,
) -> Fed {
    let c = &plan.cascades[ci];
    dirty.tally.cascade_rows += rows.len() as u64;
    // Kept rows whose replay buffers nothing (none of them reaches a unit, e.g. rows of a level
    // the view does not read with no kept rows below) only changed the cache: skipped.
    let mut fed = Fed::Skipped;
    for row in &rows {
        if !row.complete {
            incomplete_cascade_row(&plan.name, &c.child.1);
            dirty.short_image();
            // The map holds a row whose stored columns it cannot read: what it keeps is no longer
            // known, so the route is distrusted until the cache is seeded again. The streamed
            // rebuild is both the answer and that seeding (as on main; see the derived-cascade
            // site for why `mark_all` is closed to new uses until step 1c).
            dirty.cache.distrust = true;
            // Cost (guard R3): per incomplete kept row, the existing warning/short-image path plus
            // O(1) reason marking (Copy enum + u64 bit OR); the reason allocates nothing, issues
            // no query, and walks no collection. `expand` is bounded by its input rows and the
            // plan's replay routes; complete-row replay allocations are per returned row, and SQL
            // is deferred to flush.
            dirty.mark_rebuild(RebuildReason::UnreadableImage);
            fed = Fed::Recorded;
            continue;
        }
        let before = kept_image(c, row, None);
        let after = new.map(|fk| kept_image(c, row, Some(fk)));
        // The kept rows are re-laid out at catalog positions by `kept_image`,
        // so they replay unmapped (identity) whatever layout the live images use.
        if replay_with_image(
            plan,
            &c.child,
            dirty,
            Some(RowImage::Binlog(&before)),
            after.as_ref().map(RowImage::Binlog),
            None,
        ) == Fed::Recorded
        {
            fed = Fed::Recorded;
        }
    }
    fed
}

/// Records a change of a child row of cascade `ci` for its map (see `MapPlan`): the row entering
/// or changing in the map, or leaving it (deleted, a new key, a NULL FK, or no alias's filters
/// pass any more). An update of no stored column, or of a row the map does not keep, is
/// skipped. Whether the image can be read at a column the map decides with is asked on the
/// layout the image is in ([`cascade::readable`]): an image the source wrote short (a non-FULL session,
/// a partial JSON diff) cannot be classified at all, so it costs one counted streamed rebuild
/// (`ViewDirty::short_image`, `dirty.rebuild`, `dirty.cache.distrust`, as on main until the
/// streamed whole-view refresh lands) on every layout; under a compacted layout (`image` is
/// `Some`, #7 / C-01) a column the layout leaves out has no slot to read, which is the
/// layout's own fact and answered as such below.
pub(crate) fn feed_map_with_image(
    plan: &ViewPlan,
    ci: usize,
    dirty: &mut ViewDirty,
    before: Option<RowImage<'_>>,
    after: Option<RowImage<'_>>,
    image: Option<&ImageMap>,
) -> Fed {
    let c = &plan.cascades[ci];
    let Some(m) = &c.map else {
        return Fed::Skipped;
    };
    // Cost per child row side (before and after): the lazy `need` chain walks only `m.key`,
    // `c.child_cols` and `m.cols` (plan-fixed), with `readable`'s schema-bounded no-map cost or
    // O(needed) mapped cost and no iterator allocation. The slot checks walk those same plan lists;
    // the update comparison walks `m.cols` and uses the existing slot-bounded row comparisons.
    // `kept_mapped` walks the map's filters and their constant-value lists, key, FK and stored
    // columns (all plan-fixed), and allocates the kept key and values Vec (plus datum bytes) per
    // kept side; `old_key` may clone one boxed key. `cache_child` does old/new hash lookups and
    // one remove/put pair, or one seeding log entry; `ensure_route` grows only to the plan's
    // cascade count, and byte estimates are bounded by that row's key/stored columns.
    // No SQL query is issued here; seeding and refresh work are deferred.
    // #321, on every layout ([`cascade::readable`]): an image that cannot be read at a column the map
    // decides with (the session left it out of the image, or updated it as a partial JSON
    // diff) cannot say whether the map keeps the row at all (its key may be absent too, so it
    // cannot be recovered by key either). It costs one counted streamed rebuild, and what the
    // map holds can no longer be trusted to name the units a parent change moves: distrusted
    // until seeded again (the streamed rebuild is both the answer and that seeding). Never a
    // row filed with a value it does not have: with no charge and no distrust, a map whose
    // parent changes the server logs itself (no `expand` ever reads `complete`) would vouch
    // for it for good.
    let short = |r: RowImage<'_>| {
        let need = m
            .key
            .iter()
            .copied()
            .chain(c.child_cols.iter().copied())
            .chain(m.cols.iter().copied());
        cascade::readable(&c.child_table, r, image, need) == Readable::Short
    };
    if before.is_some_and(short) || after.is_some_and(short) {
        incomplete_cascade_row(&plan.name, &c.child.1);
        dirty.short_image();
        dirty.cache.distrust = true;
        // Cost (guard R3): this arm adds the existing short-image/distrust updates and O(1) reason
        // marking (Copy enum + u64 bit OR), with no allocation, query, or collection walk for the
        // sidecar. The enclosing per-child-row-side work is bounded by `m.key`, `c.child_cols`, and
        // `m.cols` (plan-fixed); kept-row allocations are described above and no SQL is issued here.
        dirty.mark_rebuild(RebuildReason::UnreadableImage);
        return Fed::Recorded;
    }
    // C-01 (#7): the layout's own facts — a needed column it has no slot for, the same for every
    // row of the layout.
    if let Some(im) = image {
        // C-01 (#7), R1: the PLAN-TIME decision for this condition is `Dedup::map_refusal`
        // (exec.rs, reached from the engine's `refuse_for_source`): a view whose map key or
        // FK is a generated column is refused at plan time on a server that logs them out of
        // its images, so this arm never decides a permanent condition per row. What can still
        // arrive here is bounded: rows that reached the live version between an ALTER making
        // a kept column generated and the view's re-plan refusing it. A key or FK this layout
        // leaves out has no slot — the map cannot address the row. That is a layout fact of
        // this mechanism, not a source-side omission #321 can prove from the image, so it
        // costs a rebuild and nothing on #321's short-image counter (four tests pin that
        // counter to an exact number).
        if c.child_cols
            .iter()
            .chain(m.key.iter())
            .any(|&k| im.slot_of(k).is_none())
        {
            // Cost (guard R3): the preceding slot check walks only the plan-fixed `c.child_cols`
            // and `m.key` lists. This arm adds O(1) reason marking (Copy enum + u64 bit OR), with
            // zero allocation, zero queries, and no collection walk for the fixed-size sidecar.
            dirty.mark_rebuild(RebuildReason::CascadeLayout);
            return Fed::Recorded;
        }
        // A stored column the map replays that this layout leaves out (a STORED generated
        // column) would be cached silently incomplete — the class #214 and #321 exist to
        // catch, and #321's own `readable` counts `m.cols` too. `map_refusal` refuses such
        // a plan at plan time; what reaches here is bounded to the window between an ALTER
        // making the column generated and the view's re-plan. Refuse it on a named line,
        // rebuild, and distrust the map; never cache a row the layout cannot fill.
        if m.cols.iter().any(|&k| im.slot_of(k).is_none()) {
            incomplete_cascade_row(&plan.name, &c.child.1);
            dirty.cache.distrust = true;
            // Cost (guard R3): the preceding slot check walks only the plan-fixed `m.cols` list;
            // the existing warning/distrust path is unchanged. The reason marking is O(1) (Copy
            // enum + u64 bit OR), allocates nothing, issues no query, and walks no collection;
            // the enclosing child-row work remains bounded by the plan's map columns.
            dirty.mark_rebuild(RebuildReason::CascadeLayout);
            return Fed::Recorded;
        }
    }
    if let (Some(b), Some(a)) = (before, after) {
        // Under a layout that does not carry every stored column, an update of a
        // stored column could be invisible in the image: compare only a layout
        // that carries the whole catalog, and never skip on a partial one.
        let invisible = image.is_some_and(|im| im.len() != c.child_table.columns.len());
        if !invisible
            && !m.cols.iter().any(|&k| match slot_of(image, k) {
                Some(s) => !b.same_at(a, s) || a.partial_at(s),
                None => false,
            })
        {
            return Fed::Skipped;
        }
    }
    let old = before.and_then(|r| kept_mapped(c, r, image));
    let new = after.and_then(|r| kept_mapped(c, r, image));
    if old.is_none() && new.is_none() {
        return Fed::Skipped;
    }
    let old_key = old
        .as_ref()
        .map(|(k, _)| k.clone())
        .filter(|k| new.as_ref().is_none_or(|(nk, _)| nk != k));
    let seeding = dirty.cache.is_seeding();
    cache_child(dirty, ci, old_key, new);
    // A ready cache changes in memory only: nothing is buffered to refresh and a restart seeds
    // the cache again, so no replay position is held (Recorded would pin the version's `since`
    // on an empty buffer, e.g. a row of a level the view does not read). While seeding, the
    // change is logged for `drain` and held until then.
    if seeding {
        Fed::Recorded
    } else {
        Fed::Skipped
    }
}

/// Feeds a change of a row of `table` to every route of `plan` that reads it, as the binlog loop
/// does for a logged row (`Engine::rebuild_routes`): its aliases, the cascades out of it, and the
/// maps that keep its rows. Replays the child rows a mapped cascade changed (`crate::cascade`).
/// `Recorded` when some route buffered the change for a refresh.
pub(crate) fn replay_with_image(
    plan: &ViewPlan,
    table: &(String, String),
    dirty: &mut ViewDirty,
    before: Option<RowImage<'_>>,
    after: Option<RowImage<'_>>,
    image: Option<&ImageMap>,
) -> Fed {
    let is = |schema: &str, name: &str| (schema, name) == (table.0.as_str(), table.1.as_str());
    let mut fed = Fed::Skipped;
    for (ai, a) in plan.aliases.iter().enumerate() {
        if is(&a.table.schema, &a.table.name)
            && feed_with_image(plan, ai, dirty, before, after, image) == Fed::Recorded
        {
            fed = Fed::Recorded;
        }
    }
    for (ci, c) in plan.cascades.iter().enumerate() {
        if !c.traced
            && is(&c.parent.schema, &c.parent.name)
            && feed_cascade_with_image(plan, ci, dirty, before, after, image) == Fed::Recorded
        {
            fed = Fed::Recorded;
        }
        if c.map.is_some()
            && c.child == *table
            && feed_map_with_image(plan, ci, dirty, before, after, image) == Fed::Recorded
        {
            fed = Fed::Recorded;
        }
    }
    fed
}

/// Drains the seeding log of `dirty.cache` (from `Cache::install`), re-applying each event in
/// binlog order to the now-ready cache: children straight, parents re-run and their kept rows
/// expanded; a missed binlog range (a gap) warns at most once a minute per view.
pub fn drain(plan: &ViewPlan, dirty: &mut ViewDirty, log: Vec<cascade::Logged>) {
    for entry in log {
        match entry {
            cascade::Logged::Child { route, old, new } => cache_child(dirty, route, old, new),
            cascade::Logged::Parent { route, old, new } => {
                let c = &plan.cascades[route];
                if dirty.cache.gap {
                    cascade_gap(&plan.name, &c.parent.name, &old, &mut dirty.cache.warned_at);
                }
                // A gap window: as in `feed_mapped_cascade`, a key update's children are already
                // kept under `new`, so expand that side too (a logged `new` of a non-CASCADE
                // action is NULLs, which keeps nothing).
                let moved = match &new {
                    Some(n)
                        if dirty.cache.gap
                            && c.on_update == FkAction::Cascade
                            && !n.iter().any(Datum::is_null) =>
                    {
                        kept_under_new(c, &dirty.cache, route, &old, n)
                    }
                    _ => Vec::new(),
                };
                if let Some(rows) = cache_parent(dirty, route, &old, new.as_ref()) {
                    if rows.is_empty()
                        && moved.is_empty()
                        && dirty.cache.gap
                        && children_vanish(new.as_ref())
                    {
                        // A gap window, as in `feed_mapped_cascade`: the children are gone from
                        // the source and the cache. Name them from the materialized table when the
                        // route can (one bounded read by the old key); otherwise the whole view is
                        // refreshed once for the window.
                        if c.name_cols.is_some() {
                            dirty.name_cascade(route, old.clone())
                        } else {
                            dirty.mark_all_gap(plan);
                        }
                    } else {
                        expand(plan, route, rows, new.as_ref(), dirty);
                        // A partial cache inside a gap window, as in `feed_mapped_cascade`: the
                        // seed read already moved the window's children, so `rows` can name only
                        // some of the children kept under `old` and the marks on those cannot
                        // heal the vanished ones; name them (or mark the whole view too — one
                        // refresh per flush at most, `all` coalesces). `moved` is non-empty only
                        // for a CASCADE key update, whose children have not vanished.
                        if dirty.cache.gap && children_vanish(new.as_ref()) {
                            if c.name_cols.is_some() {
                                dirty.name_cascade(route, old.clone())
                            } else {
                                dirty.mark_all_gap(plan);
                            }
                        }
                    }
                }
                if !moved.is_empty() {
                    expand(plan, route, moved, new.as_ref(), dirty);
                }
                // The budget-gap answer, the same routine as `feed_mapped_cascade`'s arm: a route
                // whose kept rows the byte budget stopped cannot name every child this parent change
                // moved, so the units the map is missing stand for the name read (a delete) or the
                // whole-view refresh (a key move or SET NULL: it reads the moved rows from the
                // source). This is the arm a refused install (`src/engine/build.rs`) leaves every
                // route in, just before the seeding log is replayed here.
                if dirty
                    .cascade_budget_gap
                    .get(route)
                    .copied()
                    .unwrap_or(false)
                {
                    answer_budget_gap(plan, c, route, old, new.as_ref(), dirty);
                }
            }
        }
    }
}

/// The once-a-minute throttle of the warnings below: `Some(now)` (unix seconds) when at least
/// 60 s have passed since `last`, the time of the previous warning, else `None`; the caller
/// stores `now` as its new `last`.
fn warn_due(last: u64) -> Option<u64> {
    let now = unix_now();
    (now.saturating_sub(last) >= 60).then_some(now)
}

/// Runs `warn` at most once a minute on the process-wide clock `last` (see [`warn_due`]).
pub(crate) fn warn_throttled(last: &AtomicU64, warn: impl FnOnce()) {
    if let Some(now) = warn_due(last.load(Ordering::Relaxed)) {
        last.store(now, Ordering::Relaxed);
        warn();
    }
}

/// Warns (at most once a minute, on the view's own `warned_at` clock) that the cascade cache of
/// `view` missed binlog events (a gap): the kept child rows under the parent key `old` of table
/// `parent` may be stale until a row under them changes again (no recovery, no rebuild).
fn cascade_gap(view: &str, parent: &str, old: &Key, warned_at: &mut u64) {
    if let Some(now) = warn_due(*warned_at) {
        *warned_at = now;
        tracing::warn!(
            view,
            parent,
            ?old,
            "the cascade cache missed binlog events (gap); the kept rows under this parent key may be stale"
        );
    }
}

/// Warns (at most once a minute) that a child row the cascade map keeps lacked a column the map
/// stores (an image that omits it, or a partial JSON update of it), so the units its cascade
/// changes are unknown and the view is refreshed as a whole: the operator fixes the server
/// (`binlog_row_image` FULL, no `PARTIAL_JSON` row value option) or accepts the refresh.
pub fn incomplete_cascade_row(view: &str, child: &str) {
    static LAST: AtomicU64 = AtomicU64::new(0);
    warn_throttled(&LAST, || {
        tracing::warn!(
            view,
            child,
            "a cascaded child row was kept without a column the view reads (binlog_row_image must be FULL, without partial JSON updates): the units its cascade changes are unknown, rebuilding the view from the source"
        );
    });
}

/// Warns (at most once a minute) that a cascade parent's row image omitted a column the route
/// reads (a session `binlog_row_image` other than FULL, or a server leaving a generated column
/// out of the image), so the units its cascade changes are unknown and the view is rebuilt from
/// the source.
fn partial_parent_image(view: &str, parent: &str) {
    static LAST: AtomicU64 = AtomicU64::new(0);
    warn_throttled(&LAST, || {
        tracing::warn!(
            view,
            parent,
            "a cascade parent's row image omits a column the view reads (binlog_row_image must be FULL): the units its cascade changes are unknown, rebuilding the view from the source"
        );
    });
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    // The fixtures below build `BinlogRow`s cell by cell; the top-level import went when the feed
    // helpers stopped naming a binlog type (PR S2j), and this is the only place that still does.
    use mysql_async::binlog::value::BinlogValue;

    // ---- the tests speak the binlog family's row type (PR S2j) -------------------------------
    //
    // The feed helpers' parameters became neutral `RowImage` when a pgoutput tuple started flowing
    // through them, while every fixture here still builds a `mysql_async` `BinlogRow` (the helpers
    // below). These adapters let the ~150 fixture sites keep saying `Some(&row)`: they wrap with
    // the same `RowImage::Binlog` the identity entries at the top of this file apply, and decide
    // nothing — the assertions all run against `super`'s real feed, the one the engine calls.
    fn feed_with_image(
        plan: &ViewPlan,
        alias: usize,
        dirty: &mut ViewDirty,
        before: Option<&BinlogRow>,
        after: Option<&BinlogRow>,
        image: Option<&ImageMap>,
    ) -> Fed {
        super::feed_with_image(
            plan,
            alias,
            dirty,
            before.map(RowImage::Binlog),
            after.map(RowImage::Binlog),
            image,
        )
    }

    fn feed_cascade_with_image(
        plan: &ViewPlan,
        ci: usize,
        dirty: &mut ViewDirty,
        before: Option<&BinlogRow>,
        after: Option<&BinlogRow>,
        image: Option<&ImageMap>,
    ) -> Fed {
        super::feed_cascade_with_image(
            plan,
            ci,
            dirty,
            before.map(RowImage::Binlog),
            after.map(RowImage::Binlog),
            image,
        )
    }

    fn feed_map_with_image(
        plan: &ViewPlan,
        ci: usize,
        dirty: &mut ViewDirty,
        before: Option<&BinlogRow>,
        after: Option<&BinlogRow>,
        image: Option<&ImageMap>,
    ) -> Fed {
        super::feed_map_with_image(
            plan,
            ci,
            dirty,
            before.map(RowImage::Binlog),
            after.map(RowImage::Binlog),
            image,
        )
    }

    fn replay_with_image(
        plan: &ViewPlan,
        table: &(String, String),
        dirty: &mut ViewDirty,
        before: Option<&BinlogRow>,
        after: Option<&BinlogRow>,
        image: Option<&ImageMap>,
    ) -> Fed {
        super::replay_with_image(
            plan,
            table,
            dirty,
            before.map(RowImage::Binlog),
            after.map(RowImage::Binlog),
            image,
        )
    }

    fn changed_mapped(
        before: &BinlogRow,
        after: &BinlogRow,
        mask: &[bool],
        image: Option<&ImageMap>,
        table: Option<&crate::catalog::TableInfo>,
    ) -> bool {
        super::changed_mapped(
            RowImage::Binlog(before),
            RowImage::Binlog(after),
            mask,
            image,
            table,
        )
    }

    fn project(row: &BinlogRow, image: Option<&ImageMap>, a: &AliasPlan, cols: &[usize]) -> Key {
        super::project(RowImage::Binlog(row), image, a, cols)
    }

    fn const_passes(
        filters: &[ConstFilter],
        row: &BinlogRow,
        table: &crate::catalog::TableInfo,
        image: Option<&ImageMap>,
    ) -> bool {
        super::const_passes(filters, RowImage::Binlog(row), table, image)
    }

    #[test]
    fn warnings_are_throttled_to_one_a_minute() {
        let now = warn_due(0).expect("a zero clock is due");
        assert_eq!(warn_due(now), None);
        let last = AtomicU64::new(0);
        let mut runs = 0;
        warn_throttled(&last, || runs += 1);
        warn_throttled(&last, || runs += 1);
        assert_eq!(runs, 1);
        assert!(last.load(Ordering::Relaxed) >= now);
    }

    fn ints(v: &[i64]) -> UnitChunk {
        UnitChunk::Ints(v.to_vec())
    }

    /// A row image whose image columns change records its old image too, even when no
    /// membership column changed: with lineage the image is the primary key, and the old key is
    /// what finds the materialized rows (a key change followed by a delete of the new key).
    #[test]
    fn changed_images_keep_the_old_one() {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        use mysql_async::Value;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, TableInfo};

        let table = |name: &str, cols: &[(&str, &str)]| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns: cols.iter().map(|(n, ty)| Column::simple(n, ty)).collect(),
                pk: vec![0],
                unique_keys: vec![],
                cascades: vec![],
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        let tables: std::collections::HashMap<_, _> = [
            table(
                "r",
                &[("id", "int"), ("e", "varchar"), ("label", "varchar")],
            ),
            table("t", &[("id", "bigint"), ("e", "varchar"), ("v", "int")]),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition(
                "CREATE VIEW v AS SELECT r.id, r.label, t.id AS tid FROM r LEFT JOIN t ON t.e = r.e",
            )
            .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let a = &p.aliases[1];
        assert!(a.direct_unit.is_none(), "t is resolved by lookups");
        let row = |id: i64, e: &str| {
            let cols: Arc<[mysql_async::Column]> = (0..3)
                .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG))
                .collect();
            BinlogRow::new(
                vec![
                    Some(BinlogValue::Value(Value::Int(id))),
                    Some(BinlogValue::Value(Value::Bytes(e.as_bytes().to_vec()))),
                    Some(BinlogValue::Value(Value::Int(1))),
                ],
                cols,
            )
        };
        let mut dirty = ViewDirty::for_aliases(p.aliases.len());
        let (before, after) = (row(-1, "x"), row(-3, "x"));
        assert_eq!(
            feed_with_image(&p, 1, &mut dirty, Some(&before), Some(&after), None),
            Fed::Recorded
        );
        // Both images are buffered (one entry when they are equal).
        let images = |b: &BinlogRow, af: &BinlogRow| {
            [
                project(b, None, a, &a.image_cols),
                project(af, None, a, &a.image_cols),
            ]
        };
        let [old, new] = images(&before, &after);
        assert!(dirty.images[1].contains(&old) && dirty.images[1].contains(&new));
        assert_eq!(dirty.images[1].len(), if old != new { 2 } else { 1 });
        // A membership column changes (the key stays): both images again.
        let mut dirty = ViewDirty::for_aliases(p.aliases.len());
        let moved = row(-1, "y");
        feed_with_image(&p, 1, &mut dirty, Some(&before), Some(&moved), None);
        let [old, new] = images(&before, &moved);
        assert!(dirty.images[1].contains(&old) && dirty.images[1].contains(&new));
        // Each buffered image is counted, a repeat as absorbed.
        let same = u64::from(old == new);
        assert_eq!(
            (dirty.tally.images_marked, dirty.tally.images_absorbed),
            (2, same)
        );
        feed_with_image(&p, 1, &mut dirty, Some(&before), Some(&moved), None);
        assert_eq!(
            (dirty.tally.images_marked, dirty.tally.images_absorbed),
            (4, 2 + same)
        );

        // Alias r carries the unit: an update that keeps it marks it once, a repeat is absorbed
        // by the buffer, an update that moves it marks the old and the new unit.
        assert!(p.aliases[0].direct_unit.is_some());
        let mut dirty = ViewDirty::for_aliases(p.aliases.len());
        feed_with_image(
            &p,
            0,
            &mut dirty,
            Some(&row(1, "x")),
            Some(&row(1, "y")),
            None,
        );
        feed_with_image(
            &p,
            0,
            &mut dirty,
            Some(&row(1, "y")),
            Some(&row(1, "z")),
            None,
        );
        feed_with_image(&p, 0, &mut dirty, None, Some(&row(2, "x")), None);
        feed_with_image(
            &p,
            0,
            &mut dirty,
            Some(&row(2, "x")),
            Some(&row(3, "x")),
            None,
        );
        assert_eq!((dirty.tally.ids_marked, dirty.tally.ids_absorbed), (5, 2));
        assert_eq!(dirty.units.len(), 3);
        // The counters stay with the buffer when its changes are taken, and a merge (a failed
        // refresh) does not count them again.
        let taken = dirty.take();
        assert_eq!((taken.units.len(), taken.tally), (3, Tally::default()));
        assert_eq!(dirty.tally.ids_marked, 5);
        dirty.merge(taken);
        assert_eq!((dirty.units.len(), dirty.tally.ids_marked), (3, 5));
    }

    /// A single-column unit key takes `feed`'s fast path: an integer lands in `UnitSet::ints`
    /// (no `Key` built per event), a `Bytes` one in `UnitSet::keys`; the tally is as before.
    #[test]
    fn single_column_units_skip_the_key() {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        use mysql_async::Value;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, TableInfo};

        let table = |name: &str, cols: &[(&str, &str)]| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns: cols.iter().map(|(n, ty)| Column::simple(n, ty)).collect(),
                pk: vec![0],
                unique_keys: vec![],
                cascades: vec![],
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };

        // One-column integer unit: an insert, an update that keeps it, an update that moves it.
        let tables: std::collections::HashMap<_, _> =
            [table("ent", &[("id", "int"), ("label", "varchar")])]
                .into_iter()
                .collect();
        let p = plan(
            &parse_definition("CREATE VIEW v AS SELECT id, label FROM ent").unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let a = &p.aliases[0];
        assert!(a.direct_unit.is_some());
        let row = |id: i64, label: &str| {
            let cols: Arc<[mysql_async::Column]> = [
                ColumnType::MYSQL_TYPE_LONG,
                ColumnType::MYSQL_TYPE_VAR_STRING,
            ]
            .into_iter()
            .map(mysql_async::Column::new)
            .collect();
            BinlogRow::new(
                vec![
                    Some(BinlogValue::Value(Value::Int(id))),
                    Some(BinlogValue::Value(Value::Bytes(label.as_bytes().to_vec()))),
                ],
                cols,
            )
        };
        let mut dirty = ViewDirty::for_aliases(p.aliases.len());
        feed_with_image(&p, 0, &mut dirty, None, Some(&row(1, "x")), None);
        feed_with_image(
            &p,
            0,
            &mut dirty,
            Some(&row(1, "x")),
            Some(&row(1, "y")),
            None,
        );
        feed_with_image(
            &p,
            0,
            &mut dirty,
            Some(&row(1, "y")),
            Some(&row(2, "y")),
            None,
        );
        assert_eq!((dirty.tally.ids_marked, dirty.tally.ids_absorbed), (4, 2));
        assert_eq!(dirty.units.ints.len(), 2);
        assert!(dirty.units.keys.is_empty());
        assert!(dirty.units.contains(&[Datum::Int(1)]) && dirty.units.contains(&[Datum::Int(2)]));

        // One-column Bytes unit: it lands in `keys`.
        let tables: std::collections::HashMap<_, _> =
            [table("tag", &[("name", "varchar"), ("value", "int")])]
                .into_iter()
                .collect();
        let p = plan(
            &parse_definition("CREATE VIEW w AS SELECT name, value FROM tag").unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        assert!(p.aliases[0].direct_unit.is_some());
        let row = |name: &str, value: i64| {
            let cols: Arc<[mysql_async::Column]> = [
                ColumnType::MYSQL_TYPE_VAR_STRING,
                ColumnType::MYSQL_TYPE_LONG,
            ]
            .into_iter()
            .map(mysql_async::Column::new)
            .collect();
            BinlogRow::new(
                vec![
                    Some(BinlogValue::Value(Value::Bytes(name.as_bytes().to_vec()))),
                    Some(BinlogValue::Value(Value::Int(value))),
                ],
                cols,
            )
        };
        let mut dirty = ViewDirty::for_aliases(p.aliases.len());
        feed_with_image(&p, 0, &mut dirty, None, Some(&row("a", 1)), None);
        assert_eq!((dirty.tally.ids_marked, dirty.tally.ids_absorbed), (1, 0));
        assert!(dirty.units.ints.is_empty());
        assert!(dirty.units.contains(&[Datum::Bytes(b"a".to_vec())]));
    }

    /// Rows failing an alias's constant filters are not its rows: a change with both sides
    /// failing is skipped, one with a side failing is recorded as the insert or delete of the
    /// other side, for unit, lineage and lookup aliases alike.
    #[test]
    #[allow(clippy::type_complexity)] // constant_filters_prune_rows: each case pairs before/after images with the expected keys.
    fn constant_filters_prune_rows() {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        use mysql_async::Value;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, TableInfo};

        let int = |n: &str, ct: &str| {
            Column::new(
                n,
                ct.split(' ').next().unwrap(),
                ct,
                None,
                None,
                None,
                false,
            )
        };
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns,
                pk,
                unique_keys: vec![],
                cascades: vec![],
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        let tables: std::collections::HashMap<_, _> = [
            table("ent", vec![int("id", "int unsigned")], vec![0]),
            table(
                "link",
                vec![int("gid", "int"), int("eid", "int unsigned")],
                vec![0, 1],
            ),
            table(
                "attrs",
                vec![
                    int("id", "int"),
                    int("e", "int unsigned"),
                    int("aid", "smallint unsigned"),
                    int("scope", "smallint"),
                    int("v", "int"),
                ],
                vec![0],
            ),
        ]
        .into_iter()
        .collect();
        let view = |sql: &str| {
            plan(
                &parse_definition(&format!("CREATE VIEW v AS {sql}")).unwrap(),
                "db",
                &tables,
            )
            .unwrap()
        };
        let row = |id: i64, e: i64, aid: Option<i64>, scope: i64| {
            let cols: Arc<[mysql_async::Column]> = (0..5)
                .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG))
                .collect();
            let v = |x: i64| Some(BinlogValue::Value(Value::Int(x)));
            BinlogRow::new(
                vec![
                    v(id),
                    v(e),
                    Some(BinlogValue::Value(aid.map_or(Value::NULL, Value::Int))),
                    v(scope),
                    v(id * 10),
                ],
                cols,
            )
        };
        let (pass, pass2) = (row(1, 1, Some(7), 0), row(2, 2, Some(7), -1));
        let (other, null) = (row(3, 3, Some(9), 0), row(4, 4, None, 0));
        let other_scope = row(5, 5, Some(7), 1);
        // Lookup alias (grouped by link group): the images of the passing side only.
        let p = view(
            "SELECT c.gid, MAX(a.v) AS v FROM link c JOIN ent e ON e.id = c.eid \
             JOIN attrs a ON a.e = e.id AND a.aid = 7 AND a.scope IN (0, -1) GROUP BY c.gid",
        );
        assert!(
            p.aliases[2].direct_unit.is_none()
                && p.lineage_of(2).is_none()
                && p.partial_of(2).is_none()
        );
        let a = &p.aliases[2];
        let img = |r: &BinlogRow| project(r, None, a, &a.image_cols);
        // (before, after, expected images; None: skipped)
        let cases: [(Option<&BinlogRow>, Option<&BinlogRow>, Option<Vec<Key>>); 9] = [
            (
                Some(&pass),
                Some(&pass2),
                Some(vec![img(&pass), img(&pass2)]),
            ),
            (Some(&other), Some(&null), None),
            (Some(&other_scope), Some(&other), None),
            (Some(&other), Some(&pass), Some(vec![img(&pass)])),
            (Some(&pass), Some(&other_scope), Some(vec![img(&pass)])),
            (None, Some(&other), None),
            (None, Some(&pass), Some(vec![img(&pass)])),
            (Some(&null), None, None),
            (Some(&pass2), None, Some(vec![img(&pass2)])),
        ];
        for (i, (b, af, want)) in cases.iter().enumerate() {
            let mut d = ViewDirty::for_aliases(p.aliases.len());
            let fed = feed_with_image(&p, 2, &mut d, *b, *af, None);
            match want {
                None => {
                    assert_eq!(fed, Fed::Skipped, "case {i}");
                    assert!(d.is_empty(), "case {i}: {d:?}");
                }
                Some(want) => {
                    assert_eq!(fed, Fed::Recorded, "case {i}");
                    let want: KeySet = want.iter().cloned().collect();
                    assert_eq!(d.images[2], want, "case {i}");
                    assert!(d.units.is_empty(), "case {i}");
                }
            }
        }
        // Lineage alias (select/join): the key of the passing side; a filter in the WHERE.
        let p = view(
            "SELECT c.gid, c.eid, a.v FROM link c JOIN attrs a ON a.e = c.eid AND a.aid = 7 \
             WHERE a.scope = 0",
        );
        assert!(p.lineage_of(1).is_some());
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_with_image(&p, 1, &mut d, Some(&other), Some(&null), None),
            Fed::Skipped
        );
        assert_eq!(
            feed_with_image(&p, 1, &mut d, Some(&pass2), Some(&other), None),
            Fed::Skipped
        );
        assert!(d.is_empty());
        assert_eq!(
            feed_with_image(&p, 1, &mut d, Some(&pass), Some(&other), None),
            Fed::Recorded
        );
        assert_eq!(
            d.images[1],
            KeySet::from_iter([Key::from([Datum::Int(1)])]),
            "the key of the row that left"
        );
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_with_image(&p, 1, &mut d, Some(&other_scope), Some(&pass), None),
            Fed::Recorded
        );
        assert_eq!(d.images[1], KeySet::from_iter([Key::from([Datum::Int(1)])]));
        // Unit alias (grouped by entity): units of the passing side only.
        let p = view(
            "SELECT e.id, MAX(a.v) AS v FROM ent e LEFT JOIN attrs a ON a.e = e.id AND a.aid = 7 \
             AND a.scope = 0 GROUP BY e.id",
        );
        assert!(p.aliases[1].direct_unit.is_some());
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_with_image(&p, 1, &mut d, Some(&other), Some(&other_scope), None),
            Fed::Skipped
        );
        assert_eq!(
            feed_with_image(&p, 1, &mut d, None, Some(&null), None),
            Fed::Skipped
        );
        assert!(d.is_empty());
        assert_eq!(
            feed_with_image(&p, 1, &mut d, Some(&other), Some(&pass), None),
            Fed::Recorded
        );
        assert_eq!(
            feed_with_image(&p, 1, &mut d, Some(&pass2), None, None),
            Fed::Skipped
        );
        assert_eq!(
            (d.units.len(), d.units.contains(&[Datum::Int(1)])),
            (1, true),
            "entity 1 (moved in), not 3 (its old row) nor 2 (another scope)"
        );
        // Rows that are not full images pass (their values are not known).
        let short = BinlogRow::new(
            vec![Some(BinlogValue::Value(Value::Int(6)))],
            (0..1)
                .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG))
                .collect(),
        );
        assert_eq!(
            feed_with_image(&p, 1, &mut d, None, Some(&short), None),
            Fed::Recorded
        );
        // Without filters nothing changes: every alias of the table sees every row.
        let p =
            view("SELECT e.id, MAX(a.v) AS v FROM ent e JOIN attrs a ON a.e = e.id GROUP BY e.id");
        assert!(p.filters_of(1).is_empty());
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_with_image(&p, 1, &mut d, Some(&other), Some(&null), None),
            Fed::Recorded
        );
    }

    /// A partial chunk constrains only its unit positions, with their kinds.
    #[test]
    fn partial_chunks_filter_their_positions() {
        let exprs: [String; 3] = ["`g`.`gid`".into(), "`o`.`oid`".into(), "ts".into()];
        let c = UnitChunk::partial(vec![1], ints(&[5, 6, 7, 8, 11]));
        assert_eq!(c.len(), 5);
        assert_eq!(
            c.filter(&exprs).0,
            "((`o`.`oid`) BETWEEN 5 AND 8 OR (`o`.`oid`) IN (11))"
        );
        let k = UnitChunk::partial(
            vec![0, 2],
            UnitChunk::Keys(vec![Box::new([
                Datum::Int(1),
                Datum::Date(2021, 10, 31, 2, 30, 0, 0),
            ])]),
        );
        let (f, p) = k.filter_typed(
            &exprs,
            &[UnitKind::Plain, UnitKind::Plain, UnitKind::Timestamp],
        );
        assert_eq!(
            f,
            "((`g`.`gid`) <=> ? AND (ts) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR \
             AND CAST((ts) AS DATETIME(6)) = ?)"
        );
        assert_eq!(p.len(), 4);
        // Buffered partial keys merge per set.
        let mut a = ViewDirty::for_aliases(1);
        let mut b = ViewDirty::for_aliases(1);
        b.insert_partial_int(1, 3);
        assert!(a.is_empty() && !b.is_empty());
        a.merge(b);
        assert_eq!((a.partial.len(), a.key_count()), (2, 1));
        assert!(a.take().partial[1].contains(&[Datum::Int(3)]) && a.is_empty());
    }

    /// A partial alias records the unit part its passing images carry, nothing else.
    #[test]
    fn partial_aliases_record_unit_parts() {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        use mysql_async::Value;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, TableInfo};

        let int = |n: &str| Column::new(n, "int", "int unsigned", None, None, None, false);
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns,
                pk,
                unique_keys: vec![],
                cascades: vec![],
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        let tables: std::collections::HashMap<_, _> = [
            table("link", vec![int("gid"), int("eid")], vec![0, 1]),
            table("ent", vec![int("id")], vec![0]),
            table(
                "attrs",
                vec![int("id"), int("e"), int("aid"), int("scope"), int("v")],
                vec![0],
            ),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition(
                "CREATE VIEW v AS SELECT c.gid, e.id, MAX(a.v) AS v FROM link c JOIN ent e ON e.id = c.eid \
                 JOIN attrs a ON a.e = e.id AND a.aid = 7 GROUP BY c.gid, e.id",
            )
            .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        assert_eq!(
            p.partial_of(2).map(|(s, c)| (s, c.to_vec())),
            Some((0, vec![1]))
        );
        let row = |id: i64, e: i64, aid: i64| {
            let cols: Arc<[mysql_async::Column]> = (0..5)
                .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG))
                .collect();
            let v = |x: i64| Some(BinlogValue::Value(Value::Int(x)));
            BinlogRow::new(vec![v(id), v(e), v(aid), v(0), v(id * 10)], cols)
        };
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_with_image(
                &p,
                2,
                &mut d,
                Some(&row(1, 7, 9)),
                Some(&row(1, 7, 8)),
                None
            ),
            Fed::Skipped
        );
        assert!(d.is_empty());
        assert_eq!(
            feed_with_image(
                &p,
                2,
                &mut d,
                Some(&row(1, 7, 7)),
                Some(&row(1, 8, 7)),
                None
            ),
            Fed::Recorded
        );
        assert_eq!(
            feed_with_image(
                &p,
                2,
                &mut d,
                Some(&row(2, 9, 9)),
                Some(&row(2, 10, 7)),
                None
            ),
            Fed::Recorded
        );
        assert!(d.units.is_empty() && d.images.iter().all(HashSet::is_empty));
        let got: Vec<i64> = d.partial[0]
            .ints
            .to_sorted_vec()
            .into_iter()
            .map(intset::to_i64)
            .collect();
        assert_eq!(got, vec![7, 8, 10], "entity 9 only had another key");
        // Each partial key counts as a marked id.
        assert_eq!((d.tally.ids_marked, d.tally.ids_absorbed), (3, 0));
        feed_with_image(&p, 2, &mut d, None, Some(&row(3, 8, 7)), None);
        assert_eq!((d.tally.ids_marked, d.tally.ids_absorbed), (4, 1));
    }

    /// A derived cascade: a parent row failing every pinned child alias's filters is skipped,
    /// one passing them marks the units its presence column names, and a parent whose key is a
    /// child alias's partial unit gives partial keys (old and new key on a cascaded key update).
    /// An untraced route whose child aliases are all pinned skips every other key.
    #[test]
    fn derived_cascades_use_the_parent_key() {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        use mysql_async::Value;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, FkAction, ForeignKey, TableInfo};

        let int = |n: &str, ct: &str| {
            Column::new(
                n,
                ct.split(' ').next().unwrap(),
                ct,
                None,
                None,
                None,
                false,
            )
        };
        let fk = |parent: &str, child_col: usize, parent_col: &str| ForeignKey {
            parent: ("db".into(), parent.into()),
            child_cols: vec![child_col],
            parent_cols: vec![parent_col.into()],
            on_delete: FkAction::Cascade,
            on_update: FkAction::Cascade,
        };
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>, cascades| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns,
                pk,
                unique_keys: vec![],
                cascades,
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        let tables: std::collections::HashMap<_, _> = [
            table(
                "kind",
                vec![int("kid", "smallint unsigned")],
                vec![0],
                vec![],
            ),
            table("obj", vec![int("oid", "int unsigned")], vec![0], vec![]),
            table(
                "link",
                vec![int("gid", "int"), int("oid", "int unsigned")],
                vec![0, 1],
                vec![],
            ),
            table(
                "attrs",
                vec![
                    int("id", "int"),
                    int("oid", "int unsigned"),
                    int("aid", "smallint unsigned"),
                    int("val", "int"),
                ],
                vec![0],
                vec![fk("obj", 1, "oid"), fk("kind", 2, "kid")],
            ),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition(
                "CREATE VIEW v AS SELECT c.gid, c.oid, MAX(a.val) AS x FROM link c \
                 JOIN attrs a ON a.oid = c.oid AND a.aid = 7 GROUP BY c.gid, c.oid",
            )
            .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let ci = |parent: &str| {
            p.cascades
                .iter()
                .position(|c| c.parent.name == parent)
                .unwrap()
        };
        let (kind, obj) = (ci("kind"), ci("obj"));
        assert!(p.cascades[kind].derived && p.cascades[obj].derived);
        let row = |v: i64| {
            BinlogRow::new(
                vec![Some(BinlogValue::Value(Value::Int(v)))],
                Arc::from(vec![mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG)]),
            )
        };
        // A key no alias reads: nothing to do.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_cascade_with_image(&p, kind, &mut d, Some(&row(50)), None, None),
            Fed::Skipped
        );
        assert_eq!(
            feed_cascade_with_image(&p, kind, &mut d, Some(&row(50)), Some(&row(51)), None),
            Fed::Skipped
        );
        assert!(d.is_empty());
        // The pinned key: the units the presence column marks; a key update into it: the
        // units holding such rows now; out of it: the marked ones. Never a rebuild.
        assert_eq!(
            feed_cascade_with_image(&p, kind, &mut d, Some(&row(7)), None, None),
            Fed::Recorded
        );
        assert_eq!(
            (d.marks.clone(), d.holds.clone()),
            (MarkSet::from_iter([(0, Datum::Int(7))]), MarkSet::default())
        );
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        feed_cascade_with_image(&p, kind, &mut d, Some(&row(50)), Some(&row(7)), None);
        assert_eq!(
            (d.marks.clone(), d.holds.clone()),
            (MarkSet::default(), MarkSet::from_iter([(0, Datum::Int(7))]))
        );
        feed_cascade_with_image(&p, kind, &mut d, Some(&row(7)), Some(&row(51)), None);
        feed_cascade_with_image(&p, kind, &mut d, Some(&row(7)), None, None);
        assert_eq!(
            d.marks,
            MarkSet::from_iter([(0, Datum::Int(7))]),
            "one lookup per key and flush"
        );
        assert!(!d.rebuild);
        // The partial unit from the parent's key: deleted key, old and new key on an update.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_cascade_with_image(&p, obj, &mut d, Some(&row(5)), None, None),
            Fed::Recorded
        );
        feed_cascade_with_image(&p, obj, &mut d, Some(&row(6)), Some(&row(9)), None);
        assert!(!d.rebuild && d.units.is_empty());
        let got: Vec<i64> = d.partial[0]
            .ints
            .to_sorted_vec()
            .into_iter()
            .map(intset::to_i64)
            .collect();
        assert_eq!(got, vec![5, 6, 9]);
        // Not derived (a HAVING over the NULL-side pinned alias), but bounded by the pins: a
        // key outside them is skipped; the pinned key, or a key update into or out of it, is
        // resolved through the cascade map; a short image is the safety net (a counted streamed
        // rebuild).
        let p = plan(
            &parse_definition(
                "CREATE VIEW v AS SELECT c.gid, c.oid, MAX(b.val) AS y FROM link c \
                 LEFT JOIN attrs b ON b.oid = c.oid AND b.aid = 8 GROUP BY c.gid, c.oid \
                 HAVING MAX(b.val) IS NULL",
            )
            .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let kind = p
            .cascades
            .iter()
            .position(|c| c.parent.name == "kind")
            .unwrap();
        assert!(!p.cascades[kind].derived && p.cascades[kind].reach.is_some());
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_cascade_with_image(&p, kind, &mut d, Some(&row(50)), None, None),
            Fed::Skipped
        );
        assert_eq!(
            feed_cascade_with_image(&p, kind, &mut d, Some(&row(50)), Some(&row(51)), None),
            Fed::Skipped
        );
        assert!(d.is_empty() && !d.rebuild);
        assert!(p.cascades[kind].map.is_some());
        for (b, a) in [
            (row(8), None),
            (row(50), Some(row(8))),
            (row(8), Some(row(50))),
        ] {
            let mut d = ViewDirty::for_aliases(p.aliases.len());
            feed_cascade_with_image(&p, kind, &mut d, Some(&b), a.as_ref(), None);
            assert!(!d.rebuild && d.cache.rows(kind).is_none(), "{b:?} -> {a:?}");
        }
        // A parent image the view cannot read costs one counted streamed rebuild: the answer
        // main gives it (path-to-green step 1c closes the in-memory whole-view read to new uses).
        let short = BinlogRow::new(vec![], Arc::from(Vec::new()));
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        feed_cascade_with_image(&p, kind, &mut d, Some(&short), None, None);
        assert!(
            d.rebuild && !d.all && d.tally.cascade_short_images == 1,
            "an unreadable parent image must cost one counted streamed rebuild: {d:?}"
        );
        assert!(d.cache.rows(kind).is_none());
    }

    /// The cascade map's side of the feed: child rows kept where an alias's filters pass,
    /// moved on FK updates, removed on deletes and when leaving the filters; updates of other
    /// columns skipped. A parent change becomes a pending resolution (no rebuild), and a kept
    /// row replays as the image the logged delete would have given: the same images and units.
    #[test]
    fn mapped_cascades_keep_and_replay_child_rows() {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        use mysql_async::Value;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, FkAction, ForeignKey, TableInfo};

        let int = |n: &str, ct: &str| {
            Column::new(
                n,
                ct.split(' ').next().unwrap(),
                ct,
                None,
                None,
                None,
                false,
            )
        };
        let fk = |parent: &str, child_col: usize, parent_col: &str| ForeignKey {
            parent: ("db".into(), parent.into()),
            child_cols: vec![child_col],
            parent_cols: vec![parent_col.into()],
            on_delete: FkAction::Cascade,
            on_update: FkAction::Cascade,
        };
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>, cascades| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns,
                pk,
                unique_keys: vec![],
                cascades,
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        let tables: std::collections::HashMap<_, _> = [
            table("grp", vec![int("gid", "int unsigned")], vec![0], vec![]),
            table("obj", vec![int("oid", "int unsigned")], vec![0], vec![]),
            table(
                "link",
                vec![int("gid", "int unsigned"), int("oid", "int unsigned")],
                vec![0, 1],
                vec![fk("obj", 1, "oid")],
            ),
            table(
                "attrs",
                vec![
                    int("id", "bigint unsigned"),
                    int("oid", "int unsigned"),
                    int("aid", "smallint unsigned"),
                    int("val", "int"),
                ],
                vec![0],
                vec![fk("obj", 1, "oid")],
            ),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition(
                "CREATE VIEW v AS SELECT g.gid, COUNT(*) AS n, MAX(a.val) AS x FROM grp g \
                 JOIN link c ON c.gid = g.gid JOIN attrs a ON a.oid = c.oid AND a.aid = 7 \
                 GROUP BY g.gid",
            )
            .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let ci = |child: &str| p.cascades.iter().position(|c| c.child.1 == child).unwrap();
        let (to_attrs, to_link) = (ci("attrs"), ci("link"));
        assert!(p.cascades[to_attrs].map.is_some() && p.cascades[to_link].map.is_some());
        let row = |vals: &[i64]| {
            BinlogRow::new(
                vals.iter()
                    .map(|&v| Some(BinlogValue::Value(Value::Int(v))))
                    .collect(),
                Arc::from(
                    vals.iter()
                        .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG))
                        .collect::<Vec<_>>(),
                ),
            )
        };
        let a = p.aliases.iter().position(|a| a.name == "a").unwrap();
        let fk10: Key = vec![Datum::Int(10)].into();
        let fk11: Key = vec![Datum::Int(11)].into();
        let fk12: Key = vec![Datum::Int(12)].into();
        // Kept: a row the alias's filter passes; not kept: another key value. A ready cache
        // changes in memory only, so both are skipped (the alias route records the row).
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        let r1 = row(&[1, 10, 7, 5]);
        assert_eq!(
            feed_map_with_image(&p, to_attrs, &mut d, None, Some(&r1), None),
            Fed::Skipped
        );
        assert!(d.is_empty() && d.cache.under(to_attrs, &fk10).len() == 1);
        assert_eq!(
            feed_map_with_image(&p, to_attrs, &mut d, None, Some(&row(&[2, 10, 8, 5])), None),
            Fed::Skipped
        );
        let kept = d.cache.under(to_attrs, &fk10)[0].clone();
        assert_eq!(
            (kept.fk.to_vec(), kept.complete),
            (vec![Datum::Int(10)], true)
        );
        // An update of a column no route takes values from: skipped, the kept row stands.
        assert_eq!(
            feed_map_with_image(
                &p,
                to_attrs,
                &mut d,
                Some(&r1),
                Some(&row(&[1, 10, 7, 6])),
                None
            ),
            Fed::Skipped
        );
        assert_eq!(d.cache.under(to_attrs, &fk10).len(), 1);
        // A new FK: kept under it (same key, no removal); out of the filter: removed; deleted:
        // removed.
        feed_map_with_image(
            &p,
            to_attrs,
            &mut d,
            Some(&r1),
            Some(&row(&[1, 11, 7, 5])),
            None,
        );
        assert!(d.cache.under(to_attrs, &fk10).is_empty());
        assert_eq!(d.cache.under(to_attrs, &fk11)[0].fk, fk11);
        feed_map_with_image(
            &p,
            to_attrs,
            &mut d,
            Some(&row(&[1, 11, 7, 5])),
            Some(&row(&[1, 11, 9, 5])),
            None,
        );
        assert!(d.cache.under(to_attrs, &fk11).is_empty());
        feed_map_with_image(&p, to_attrs, &mut d, Some(&row(&[3, 12, 7, 5])), None, None);
        assert!(d.cache.under(to_attrs, &fk12).is_empty());
        // A short image cannot say whether the map keeps the row at all: the row is not
        // classified, and the view takes one counted streamed rebuild.
        let short = BinlogRow::new(
            vec![
                Some(BinlogValue::Value(Value::Int(4))),
                Some(BinlogValue::Value(Value::Int(10))),
            ],
            Arc::from(vec![
                mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG);
                2
            ]),
        );
        let mut d2 = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_map_with_image(&p, to_attrs, &mut d2, None, Some(&short), None),
            Fed::Recorded
        );
        assert!(
            !d2.all && d2.rebuild && d2.cache.distrust && d2.tally.cascade_short_images == 1,
            "an unreadable child row must cost one counted streamed rebuild: {d2:?}"
        );
        assert!(
            d2.cache.rows(to_attrs).is_none(),
            "an unreadable child row is not classified into the map: {:?}",
            d2.cache.rows(to_attrs)
        );
        // The parent change that follows cannot be named by a map that lost the row: it takes
        // the streamed rebuild too (the regression the stale-group finding is made of — the map
        // kept the row under a key its unreadable change should have moved it from).
        d2.rebuild = false;
        assert_eq!(
            feed_cascade_with_image(&p, to_attrs, &mut d2, Some(&row(&[10])), None, None),
            Fed::Recorded
        );
        assert!(
            d2.rebuild,
            "a parent change of a distrusted map must cost the streamed rebuild: {d2:?}"
        );
        // The parent's delete / key update on a ready cache: kept children resolve, no rebuild.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        feed_map_with_image(&p, to_attrs, &mut d, None, Some(&r1), None);
        assert_eq!(
            feed_cascade_with_image(&p, to_attrs, &mut d, Some(&row(&[10])), None, None),
            Fed::Recorded
        );
        assert!(!d.rebuild && d.cache.rows(to_attrs).unwrap().rows.is_empty());
        // A parent with no kept children: irrelevant, so it holds no replay position.
        assert_eq!(
            feed_cascade_with_image(
                &p,
                to_attrs,
                &mut d,
                Some(&row(&[20])),
                Some(&row(&[21])),
                None
            ),
            Fed::Skipped
        );
        assert!(!d.rebuild && d.cache.rows(to_attrs).unwrap().rows.is_empty());
        // A gap: a parent delete whose children went with it is counted, rebuilds nothing, and
        // marks the whole view once for the window (no kept child names the units it left, so a
        // refresh of the view is the only generic remedy) and holds the view's replay position
        // until that refresh. Further deletes in the same window coalesce into the one mark;
        // outside a gap window the same delete holds nothing.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        d.cache.gap = true;
        assert_eq!(
            feed_cascade_with_image(&p, to_attrs, &mut d, Some(&row(&[10])), None, None),
            Fed::Recorded
        );
        assert!(d.all && !d.rebuild && d.units.is_empty());
        assert_eq!(d.tally.cascade_gaps, 1);
        assert_eq!(
            feed_cascade_with_image(&p, to_attrs, &mut d, Some(&row(&[11])), None, None),
            Fed::Recorded
        );
        assert!(d.all && d.tally.cascade_gaps == 2);
        // A partial cache inside the window (the live #167 finding, per-PR soak seed
        // 0x37d9e7d0bd6339ee on mysql84): the seed read already moved the window's children,
        // so the cache under `old` keeps only some of them and `expand` cannot name the units
        // the vanished ones left. The kept row is marked and the whole view is marked too — a
        // refresh of the view, never a rebuild.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        feed_map_with_image(&p, to_attrs, &mut d, None, Some(&r1), None);
        d.cache.gap = true;
        assert_eq!(
            feed_cascade_with_image(&p, to_attrs, &mut d, Some(&row(&[10])), None, None),
            Fed::Recorded
        );
        assert!(
            d.all && !d.rebuild,
            "partial-cache gap must mark the view: {d:?}"
        );
        assert_eq!(d.tally.cascade_gaps, 1);
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_cascade_with_image(&p, to_attrs, &mut d, Some(&row(&[10])), None, None),
            Fed::Skipped
        );
        assert!(d.is_empty() && d.cache.rows(to_attrs).is_none());
        // While seeding (a build's cache), the parent is logged for `drain`: recorded.
        let mut s = ViewDirty::for_aliases(p.aliases.len());
        s.cache = crate::cascade::Cache::seeding();
        assert_eq!(
            feed_cascade_with_image(&p, to_attrs, &mut s, Some(&row(&[10])), None, None),
            Fed::Recorded
        );
        // Replayed: the same images (and cache removal) as the logged delete of that row.
        let c = &p.cascades[to_attrs];
        let mut logged = ViewDirty::for_aliases(p.aliases.len());
        feed_map_with_image(&p, to_attrs, &mut logged, None, Some(&r1), None);
        replay_with_image(&p, &c.child, &mut logged, Some(&r1), None, None);
        let mut replayed = ViewDirty::for_aliases(p.aliases.len());
        feed_map_with_image(&p, to_attrs, &mut replayed, None, Some(&r1), None);
        let image = kept_image(c, &kept, None);
        replay_with_image(&p, &c.child, &mut replayed, Some(&image), None, None);
        assert!(!logged.images[a].is_empty());
        assert_eq!(replayed.images, logged.images);
        assert!(logged.cache.under(to_attrs, &fk10).is_empty());
        assert_eq!(
            replayed.cache.under(to_attrs, &fk10),
            logged.cache.under(to_attrs, &fk10)
        );
        // ... and the FK update the storage engine made (CASCADE update): old and new images.
        let mut moved = ViewDirty::for_aliases(p.aliases.len());
        let new_fk: Key = vec![Datum::Int(30)].into();
        let after = kept_image(c, &kept, Some(&new_fk));
        replay_with_image(&p, &c.child, &mut moved, Some(&image), Some(&after), None);
        assert_eq!(moved.images[a].len(), 2);
        assert!(moved.cache.under(to_attrs, &fk10).is_empty());
        assert_eq!(moved.cache.under(to_attrs, &new_fk)[0].fk, new_fk);
        // The link table's kept row replays to its unit (the group) directly.
        let l = &p.cascades[to_link];
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        feed_map_with_image(&p, to_link, &mut d, None, Some(&row(&[4, 10])), None);
        let kept = d.cache.under(to_link, &fk10)[0].clone();
        let mut r = ViewDirty::for_aliases(p.aliases.len());
        replay_with_image(
            &p,
            &l.child,
            &mut r,
            Some(&kept_image(l, &kept, None)),
            None,
            None,
        );
        assert!(
            r.units.contains(&[Datum::Int(4)])
                || r.partial.iter().any(|s| s.contains(&[Datum::Int(4)]))
        );
    }

    /// A round that comes back to the buffer brings its counters with it. `ViewDirty::take` leaves the
    /// tally in the live version and hands the round a zeroed one, so every charge the round earns
    /// after that — the `short_image()` of a parent key update arriving in a MINIMAL image — exists
    /// only in the round. `publish_stats` reads the LIVE tally and zeroes it, so a `merge` that
    /// skipped the tally's fields un-reported the round for good: that is the
    /// `reg_cascade_short_image_minimal` CI red at seed 340338447087 (mysql80 and mysql2610 in shard
    /// B, and the mariadb and advisory groups with it), whose charge went out with a round answered
    /// by the streamed rebuild and came back through `take_back` → `merge`.
    #[test]
    fn a_round_merged_back_brings_its_counters() {
        let mut live = ViewDirty::for_aliases(1);
        let mut round = ViewDirty::for_aliases(1);
        round.short_image();
        round.tally.cascade_rows = 7;
        round.rebuild = true;
        live.merge(round);
        assert_eq!(
            live.tally.cascade_short_images, 1,
            "the round's unreadable image is still counted after it is merged back: {live:?}"
        );
        assert_eq!(
            live.tally.cascade_rows, 7,
            "the sums of a merged round add, they do not vanish: {live:?}"
        );
        assert!(
            live.rebuild,
            "the round still asks for its rebuild: {live:?}"
        );
        // And the one-per-flush rule survives the merge: two rounds that each saw an unreadable image
        // are still one flush's answer, because one flush of unreadable rows costs the view exactly
        // one streamed rebuild — `short_image`'s own contract, and what accumulate.rs's other tests
        // assert of a single round.
        let mut again = ViewDirty::for_aliases(1);
        again.short_image();
        live.merge(again);
        assert_eq!(
            live.tally.cascade_short_images, 1,
            "merging two rounds must not report two short images for one flush: {live:?}"
        );
    }

    #[test]
    fn cache_only_cascade_changes_hold_no_replay_position() {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        use mysql_async::Value;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, FkAction, ForeignKey, TableInfo};

        // grp -> mid -> leaf, both ON DELETE / UPDATE CASCADE; the view reads only leaf, so mid
        // is a level it does not read: its rows are kept with no alias route on mid.
        let int = |n: &str| Column::new(n, "int", "int", None, None, None, false);
        let fk = |parent: &str, child_col: usize| ForeignKey {
            parent: ("db".into(), parent.into()),
            child_cols: vec![child_col],
            parent_cols: vec!["id".into()],
            on_delete: FkAction::Cascade,
            on_update: FkAction::Cascade,
        };
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>, cascades| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns,
                pk,
                unique_keys: vec![],
                cascades,
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        let tables: std::collections::HashMap<_, _> = [
            table("grp", vec![int("id")], vec![0], vec![]),
            table(
                "mid",
                vec![int("id"), int("gid")],
                vec![0],
                vec![fk("grp", 1)],
            ),
            table(
                "leaf",
                vec![int("mid_id"), int("seq"), int("qty")],
                vec![0, 1],
                vec![fk("mid", 0)],
            ),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition("CREATE VIEW v AS SELECT mid_id, seq, qty FROM leaf WHERE qty >= 0")
                .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let ci = |child: &str| p.cascades.iter().position(|c| c.child.1 == child).unwrap();
        let (to_mid, to_leaf) = (ci("mid"), ci("leaf"));
        assert!(p.cascades[to_mid].map.is_some() && p.cascades[to_leaf].map.is_some());
        let row = |vals: &[i64]| {
            BinlogRow::new(
                vals.iter()
                    .map(|&v| Some(BinlogValue::Value(Value::Int(v))))
                    .collect(),
                Arc::from(
                    vals.iter()
                        .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG))
                        .collect::<Vec<_>>(),
                ),
            )
        };
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        // A new row of the level the view does not read: kept, nothing to refresh, skipped.
        assert_eq!(
            feed_map_with_image(&p, to_mid, &mut d, None, Some(&row(&[5, 1])), None),
            Fed::Skipped
        );
        assert!(d.is_empty() && d.cache.rows(to_mid).is_some_and(|r| r.rows.len() == 1));
        // Its parent deleted: the kept mid row replays, but no leaf row is kept under it, so
        // nothing is buffered: skipped, not rebuilt.
        assert_eq!(
            feed_cascade_with_image(&p, to_mid, &mut d, Some(&row(&[1])), None, None),
            Fed::Skipped
        );
        assert!(d.is_empty() && d.cache.rows(to_mid).unwrap().rows.is_empty());
        // With a kept leaf row below: its units are buffered, recorded.
        feed_map_with_image(&p, to_mid, &mut d, None, Some(&row(&[6, 2])), None);
        feed_map_with_image(&p, to_leaf, &mut d, None, Some(&row(&[6, 1, 3])), None);
        assert!(d.is_empty());
        assert_eq!(
            feed_cascade_with_image(&p, to_mid, &mut d, Some(&row(&[2])), None, None),
            Fed::Recorded
        );
        assert!(!d.is_empty() && !d.rebuild);
        // While seeding, the change is logged for `drain`: recorded (held until the drain).
        let mut s = ViewDirty::for_aliases(p.aliases.len());
        s.cache = crate::cascade::Cache::seeding();
        assert_eq!(
            feed_map_with_image(&p, to_mid, &mut s, None, Some(&row(&[5, 1])), None),
            Fed::Recorded
        );
    }

    /// The counter a live version carries and the shared gauge it charges are one story from first
    /// keep to last drop (review R-7.2, issue #599): every change is a delta, a buffer that goes
    /// away gives its remainder back, and `take` hands the count over without the process ever
    /// seeing it twice.
    ///
    /// The records are charged to a kind of the test's own, so every assertion below is exact: the
    /// `cascade` kind is the process's sum over every cache in this binary, and a dozen other tests
    /// here keep rows on their own threads. The production binding — the field `ViewDirty` carries
    /// charges the engine's `cascade` kind — is the first assertion, and the integration half of the
    /// same story is `chaos_cascade_budget_bounds_and_repairs`, which reads the gauge while three
    /// real views hold bytes in it. A second kind lives alongside the first throughout: the
    /// anti-vacuity partner of the extraction, proving the two count and are read independently
    /// (`metrics::tests` proves the same of the type alone; this is the pair with the engine's
    /// caller in it).
    #[test]
    fn the_shared_gauge_follows_the_counter_in_and_out() {
        let kept = crate::metrics::held_gauge("test-kept-bytes");
        let other = crate::metrics::held_gauge("test-other-buffer");
        let (base, base_decided) = (kept.held(), kept.decisions());
        let (other_base, other_decided) = (other.held(), other.decisions());

        // The binding the engine depends on: the field a live version carries is charged to the
        // kind `/metrics` renders as `cascade`, and it is the one gauge of that kind.
        let production = ViewDirty::for_aliases(1);
        assert!(
            std::ptr::eq(production.cache_bytes.gauge(), cascade_held_gauge()),
            "a live version's record charges the engine's kind, not another counter"
        );
        assert_eq!(cascade_held_gauge().kind(), CASCADE_HELD_KIND);
        drop(production);

        // A keep charges the kind through the type the call sites use.
        let mut d = ViewDirty::for_aliases(1);
        d.cache_bytes = KeptBytes::in_kind("test-kept-bytes");
        d.cache_bytes.add(4096);
        assert_eq!(
            kept.held(),
            base + 4096,
            "a keep charges the process's number"
        );
        assert_eq!(other.held(), other_base, "and no other kind moves");

        // The flush's copy: `take` hands the record back to the buffer that keeps the cache, so the
        // count stands once and the flush carries nothing that owes bytes.
        let flushed = d.take();
        assert_eq!(kept.held(), base + 4096, "take does not double-charge");
        assert_eq!(
            flushed.cache_bytes.get(),
            0,
            "the flush's copy owns nothing"
        );
        assert_eq!(
            d.cache_bytes.get(),
            4096,
            "the buffer that kept the cache owns the bytes"
        );

        // Re-pricing the whole record — a build installing a seeded cache, a parent key update that
        // re-prices a whole FK bucket — is still one delta on the gauge, never a stored total.
        d.cache_bytes.set(1024);
        assert_eq!(kept.held(), base + 1024, "the difference, not the value");
        d.cache_bytes.set(1024);
        assert_eq!(
            kept.held(),
            base + 1024,
            "a set that changes nothing charges nothing"
        );

        // The budget's decisions, reported per flush by `publish_stats`, are this kind's too.
        kept.decide_n(2);
        assert_eq!(kept.decisions(), base_decided + 2);
        assert_eq!(other.decisions(), other_decided, "and not the other kind's");

        // `merge` consumes the other buffer and drops its cache (the `cache` rule): its bytes come
        // back with it, and the survivor keeps counting its own.
        let mut keep = ViewDirty::for_aliases(1);
        keep.cache_bytes = KeptBytes::in_kind("test-kept-bytes");
        keep.cache_bytes.add(2048);
        let mut loser = ViewDirty::for_aliases(1);
        loser.cache_bytes = KeptBytes::in_kind("test-kept-bytes");
        loser.cache_bytes.add(1024);
        let held = kept.held();
        keep.merge(loser);
        assert_eq!(
            kept.held(),
            held - 1024,
            "a merged-away cache pays its bytes back, not the flush that dropped it"
        );
        assert_eq!(
            keep.cache_bytes.get(),
            2048,
            "the survivor keeps its own count"
        );

        // And the case #599 is about: a version replaced or a view dropped leaves no bytes behind
        // on the number an operator reads, because there is nothing to remember to publish.
        let owed = d.cache_bytes.get() + keep.cache_bytes.get();
        drop(d);
        drop(keep);
        assert_eq!(
            kept.held(),
            base,
            "the process is back to what it holds ({owed} bytes went with the two buffers)"
        );
        assert_eq!(other.held(), other_base, "the other kind never moved");
    }

    /// R-8's accounting-exactness requirement, and the bug the aggregate bound would trip. The
    /// engine's `ViewDirty::take` (every live refresh round) and its build swap both `absorb` a whole
    /// record into a freshly-empty record of the SAME kind (the process has one `cascade` kind). The
    /// same-kind arm used to call `set(moved)`, which re-charged the shared gauge for bytes the source
    /// had already charged on the way in and would not give back (the source leaves empty). A
    /// per-version reader never saw the double — it reads the record's own `value`, right either way
    /// — but the aggregate bound (R-8) measures the shared gauge, so every `take` and swap inflated
    /// the one pot by the version's whole cache and pushed it past the budget the pot exists to
    /// enforce. That is exactly the `held_gauge("cascade").held() <= budget` the chaos bound now
    /// asserts. The engine's records are all one kind; this pins that arm on an isolated kind so the
    /// number is exact and no other test of this binary can perturb it.
    #[test]
    fn absorb_into_the_same_kind_does_not_double_charge_the_gauge() {
        let g = crate::metrics::held_gauge("test-absorb-same-kind");
        let base = g.held();
        let mut a = KeptBytes::in_kind("test-absorb-same-kind");
        let mut b = KeptBytes::in_kind("test-absorb-same-kind");
        a.add(3000);
        b.add(2000);
        assert_eq!(g.held(), base + 5000, "both records charge the shared kind");

        // The `take`/swap shape: a whole record moves into a freshly-empty one of the same kind.
        let mut dst = KeptBytes::in_kind("test-absorb-same-kind");
        dst.absorb(b);
        assert_eq!(dst.get(), 2000, "the target owns the moved bytes");
        assert_eq!(
            g.held(),
            base + 5000,
            "absorb must NOT re-charge the gauge for bytes the source already charged"
        );

        // And the general same-kind fold into a NON-empty target: the target keeps its own bytes too,
        // and the shared gauge still counts both records exactly once (no double, no drop).
        dst.absorb(a);
        assert_eq!(dst.get(), 5000, "the target now stands for both records");
        assert_eq!(
            g.held(),
            base + 5000,
            "still no double charge after folding both in"
        );
        drop(dst);
        assert_eq!(
            g.held(),
            base,
            "the whole pot is given back exactly when the record dies (Drop, not a stored total)"
        );
    }

    /// R-8's cost question, measured (review ruling 2026-12-06): the shared-pot keep check adds ONE
    /// relaxed atomic load (the `cascade` gauge's `held()`) over the per-version check it replaced,
    /// and no allocation. Both checks are a handful of `saturating_*` ops on values already in hand;
    /// the only new memory traffic is that single load. So the honest measure is (a) the added op
    /// priced against the load the check already made and a bare load of the same gauge, and (b) the
    /// decision's allocation count. Timings are the median of 5 reps on this (shared) host; the
    /// asserts are RELATIVE — the added cost bounded by a small multiple of one measured atomic,
    /// never absolute ns — so a loaded neighbour cannot flake them, while a regression that walked
    /// the map, took a lock or allocated on the keep would blow the bound. The end-to-end keep is the
    /// same `Cache::child` + `KeptBytes::set` as before (one delta on the gauge); the new branch is
    /// the compare below, and this pins that it costs an atomic, not more.
    #[test]
    fn shared_pot_check_adds_one_atomic_and_no_allocation() {
        use std::hint::black_box;
        use std::time::Instant;

        const REPS: usize = 5;
        const N: u64 = 2_000_000;
        // The median of `reps` timings of `f`, as ns per iteration (median, not mean: one scheduling
        // blip on this shared host must not set the number).
        fn median_ns(reps: usize, n: u64, mut f: impl FnMut()) -> u128 {
            let mut runs = Vec::with_capacity(reps);
            for _ in 0..reps {
                let t = Instant::now();
                for _ in 0..n {
                    f();
                }
                runs.push(t.elapsed().as_nanos());
            }
            runs.sort_unstable();
            runs[reps / 2] / n as u128
        }

        let g = crate::metrics::held_gauge("bench-pot-add");
        let mut mine = KeptBytes::in_kind("bench-pot-add");
        mine.add(4096);
        let budget: u64 = 16 * 4096;

        // (a) The op the per-version check made: read this record's own total and compare.
        let per_version_ns = median_ns(REPS, N, || {
            let m = black_box(mine.get());
            let after = m.saturating_add(128);
            black_box(after > budget);
        });
        // The op the pot check adds on top: the shared gauge's `held()`, folded into the same
        // compare. Every other line is identical to the one above, so the delta IS that load.
        let pot_ns = median_ns(REPS, N, || {
            let m = black_box(mine.get());
            let after = m.saturating_add(128);
            let others = black_box(g.held()).saturating_sub(m);
            black_box(others.saturating_add(after) > budget);
        });
        // A bare load of the same gauge, to price one atomic on this host right now.
        let one_load_ns = median_ns(REPS, N, || {
            black_box(g.held());
        });

        println!(
            "cascade pot cost: per-version check {per_version_ns} ns/keep, shared-pot check \
             {pot_ns} ns/keep, one gauge load {one_load_ns} ns (median of {REPS} reps of {N} keeps)"
        );

        // The added cost is at most a small number of atomic loads over the version-local check.
        let added = pot_ns.saturating_sub(per_version_ns);
        let load = one_load_ns.max(1);
        assert!(
            added <= 8 * load,
            "the shared-pot check cost {added} ns over the per-version check — more than ~8 relaxed \
             atomic loads ({one_load_ns} ns each). The bound is meant to add ONE load (the gauge \
             `held()`) plus a few `saturating_*` ops and nothing else. medians/keep: per-version \
             {per_version_ns} ns, pot {pot_ns} ns, one load {one_load_ns} ns"
        );

        // (b) The decision allocates nothing: the refusal branch is a compare and the accept path is
        // the same charge it was, so the new code adds no heap traffic. Counted on this thread only,
        // so no other test's keeps perturb the number.
        let ((), allocs) = crate::alloc_measure::count(|| {
            for _ in 0..N {
                let m = black_box(mine.get());
                let after = m.saturating_add(128);
                let others = black_box(g.held()).saturating_sub(m);
                if others.saturating_add(after) > budget {
                    // Refused: the real site calls `Cache::child(..None)` + `KeptBytes::sub` (a
                    // release), no allocation. Nothing to do in this arithmetic-only probe.
                }
            }
        });
        assert_eq!(
            allocs, 0,
            "the shared-pot decision allocated {allocs} times over {N} keeps: the keep path must \
             stay allocation-free (the budget is a relaxed load, not a heap op)"
        );
    }

    /// The guard's R3 / S6.4(d) on #592: the cost the aggregate pot check adds to a keep is proven
    /// by COUNTED work, not by the median-ns timer above (a timer says this host was fast the day it
    /// ran; a count says the code reads ONE number). `N` live versions, and `10 * N` of them — the
    /// shape the process has, where every version's [`KeptBytes`] charges the one `cascade` gauge —
    /// each keeping rows through the one keep site, [`cache_child`]. The work one keep does is the
    /// same at both sizes: ONE read of the shared aggregate
    /// ([`crate::metrics::HeldGauge::held`], the load `cache_child`'s pot check pays) and ONE row
    /// priced by the estimator ([`kept_entry_bytes_at`]) — while the aggregate that read returns is
    /// ten times bigger at the second size.
    ///
    /// What this therefore pins is the three ways the read could quietly grow: a `held()` that summed
    /// the owners' own records instead of holding one aggregate, an estimator that walked the cache
    /// to price the one row it is putting, or a bound read in a loop over the versions. Each moves a
    /// count here, and moves it only at the second size.
    ///
    /// The keep site is driven directly rather than through `feed_map_with_image` because the
    /// question is what [`cache_child`]'s accounting and bound cost, and driving it keeps the fixture
    /// to the row itself. The kind is the tests' own seam ([`KeptBytes::in_kind`]) and not the
    /// engine's `cascade` kind for one reason: this binary keeps rows on the shared kind from other
    /// tests, in parallel, and these counts are exact. The code charged is the one the engine's
    /// versions take.
    #[test]
    fn the_pot_read_costs_one_load_and_one_row_whatever_the_owners() {
        const OWNERS: usize = 100;
        const ROWS_EACH: usize = 4;

        // (aggregate loads, rows priced, bytes the kind held) per size.
        let mut measured = Vec::new();
        for (factor, kind) in [(1usize, "pot-read-cost-n"), (10, "pot-read-cost-10n")] {
            let owners = OWNERS * factor;
            let keeps = owners * ROWS_EACH;
            // A budget SET (the pot arm of `cache_child` runs only with one) and far above what this
            // leg holds, so every keep is admitted: a refused keep takes the other branch.
            let guard = CascadeBudgetGuard::unbounded();
            guard.set(1 << 40);
            let gauge = crate::metrics::held_gauge(kind);
            let base = gauge.held();
            let mut vs: Vec<ViewDirty> = (0..owners)
                .map(|_| {
                    let mut d = ViewDirty::for_aliases(1);
                    d.cache_bytes = KeptBytes::in_kind(kind);
                    d
                })
                .collect();
            let fk = Key::from(vec![Datum::Bytes(vec![b'f'; 64])]);
            // The row every keep puts: same size in both legs, so the aggregate is exactly `owners ×`
            // what one owner holds and the tenfold leg is the same load, ten times bigger.
            let row = || KeptRow {
                fk: fk.clone(),
                values: vec![Some(Datum::Int(5)), Some(Datum::Bytes(vec![b'v'; 24]))],
                complete: true,
            };
            // The two counters bracket the keeps and nothing else: the recounts below price through
            // the uncounted estimator, and the gauge is read after the two takes below it.
            crate::metrics::work::take();
            work::take();
            for round in 0..ROWS_EACH {
                for (i, d) in vs.iter_mut().enumerate() {
                    let key = Key::from(vec![Datum::Int(i as i64), Datum::Int(round as i64)]);
                    cache_child(d, 0, None, Some((key, row())));
                }
            }
            let (loads, rows) = (crate::metrics::work::take(), work::take());
            // ONE aggregate read and ONE priced row per keep — so the same per keep at 100 owners as
            // at 1000, whatever number the read answers with.
            assert_eq!(
                loads, keeps as u64,
                "{owners} owners x {ROWS_EACH} rows: {keeps} keeps paid {loads} aggregate reads — a \
                 keep pays exactly one `held()` (the pot check of `cache_child`); a read per owner, \
                 or a second read in the keep path, moves this number"
            );
            assert_eq!(
                rows, keeps as u64,
                "{owners} owners x {ROWS_EACH} rows: {keeps} keeps priced {rows} rows — a keep \
                 prices the ONE row it puts; an estimator that walked the cache to price it would \
                 count the cache here, which grows with the owners"
            );
            // Nothing was refused: this is the cost of the keep that was admitted (a real refusal is
            // `cascade_budget_counter_is_the_maps_own_bytes`'s subject).
            for (i, d) in vs.iter().enumerate() {
                assert_eq!(
                    d.cascade_budget_events, 0,
                    "version {i} met the budget ({}) although the pot is open: the leg would be \
                     measuring the refused keep",
                    d.cascade_budget_events,
                );
            }
            // The recount, at BOTH sizes: each owner's record is its map's own bytes, and what the
            // shared kind carries is the sum of the owners' bytes — the number the next keep's
            // compare reads, so it has to be the truth about every owner.
            let mut sum = 0u64;
            for (i, d) in vs.iter().enumerate() {
                assert_eq!(
                    d.cache_bytes.get(),
                    cache_bytes(&d.cache),
                    "version {i}: the record is not its map's own bytes, so the number the pot \
                     check compares is not what the caches hold"
                );
                sum += d.cache_bytes.get();
            }
            let held = gauge.held() - base;
            assert_eq!(
                held, sum,
                "the {owners} owners' records add up to {sum} while the shared kind carries {held}: \
                 the aggregate the bound reads is not the owners' bytes"
            );
            measured.push((loads / keeps as u64, rows / keeps as u64, held));
            // And the bytes come back: the pot is a room in the process, and an owner that left
            // without paying its bytes back would tighten every keep that comes after it.
            drop(vs);
            assert_eq!(
                gauge.held(),
                base,
                "the {owners} versions' `Drop` did not return what they charged the kind"
            );
        }
        // COUNTED work per keep, constant across a tenfold number of owners: the guard's claim, in
        // the two numbers it asked for (the `let (loads, rows)` asserts above are what make them
        // exact per keep; this is the constancy stated as its own fact).
        assert_eq!(
            (measured[0].0, measured[0].1),
            (measured[1].0, measured[1].1),
            "the work one keep pays grew with the number of owners charging the kind: \
             {OWNERS} owners = ({} loads, {} rows) per keep, {} owners = ({} loads, {} rows)",
            measured[0].0,
            measured[0].1,
            OWNERS * 10,
            measured[1].0,
            measured[1].1,
        );
        // Non-vacuity: the second leg really read an aggregate ten times as big, so the constancy
        // above is O(1) in the owners and not two runs of a load too small to matter.
        assert!(
            measured[0].2 > 0,
            "the first size held nothing: the read counted above answered an empty aggregate"
        );
        assert_eq!(
            measured[1].2,
            10 * measured[0].2,
            "at {OWNERS} owners the kind carried {} bytes and at {} owners {}, so the second leg was \
             not the same load ten times bigger and the constancy above proved nothing",
            measured[0].2,
            OWNERS * 10,
            measured[1].2,
        );
        println!(
            "cascade pot read, counted: {OWNERS} owners -> ({} aggregate loads, {} rows priced) per \
             keep over {} keeps, {} owners -> ({} aggregate loads, {} rows priced) per keep over \
             {} keeps; the aggregate read was {} B and {} B",
            measured[0].0,
            measured[0].1,
            OWNERS * ROWS_EACH,
            OWNERS * 10,
            measured[1].0,
            measured[1].1,
            OWNERS * ROWS_EACH * 10,
            measured[0].2,
            measured[1].2,
        );
    }

    /// The budget is one process-wide static (`set_cascade_budget`), so the tests that set it hold
    /// this and restore the value they found on the way out.
    static CASCADE_BUDGET_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Sets the cascade cache's byte budget for one test and restores what it found (see
    /// [`CASCADE_BUDGET_LOCK`]). A test that wants a refusal makes its OWN kept rows big rather than
    /// its budget small: every other test of this binary keeps a handful of rows of a few hundred
    /// bytes, so it stays far below whatever budget is set here, whatever order the threads run in.
    struct CascadeBudgetGuard {
        _serial: Option<std::sync::MutexGuard<'static, ()>>,
        previous: u64,
    }

    impl CascadeBudgetGuard {
        fn unbounded() -> Self {
            let serial = CASCADE_BUDGET_LOCK
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let previous = cascade_budget();
            set_cascade_budget(u64::MAX);
            Self {
                _serial: Some(serial),
                previous,
            }
        }

        /// Raises the process-wide budget for the test holding the guard. Tests that assert on the
        /// shared `cascade` gauge do not need this: they assert on a kind of their own, see
        /// `the_shared_gauge_follows_the_counter_in_and_out`.
        fn set(&self, bytes: u64) {
            set_cascade_budget(bytes);
        }
    }

    impl Drop for CascadeBudgetGuard {
        fn drop(&mut self) {
            set_cascade_budget(self.previous);
            drop(self._serial.take());
        }
    }

    /// The counter the budget decides with IS the map's own bytes (the review of #592, finding A):
    /// after keeps that fit, keeps the budget refused, replacements of an entry the put would have
    /// overwritten, and the parent moves of a mapped cascade, `ViewDirty::cache_bytes` equals the
    /// full walk of the cache. The shape that drifted is a refused keep whose put would have
    /// REPLACED an entry: a refusal applies the removals only (`Cache::child(ci, old, None)`), which
    /// removes `old` and nothing else, so the bytes of the entry under the NEW key never leave the
    /// map and must not leave the counter either. `feed_map_with_image` passes `old = None` for the
    /// ordinary case of an update that keeps the child's key (and for one that moves only the FK), so
    /// every such refusal used to lose that entry's bytes from the counter for good: the bound
    /// stopped binding, and invisibly, because the `cascade` kind of the shared held-bytes gauge
    /// reads this same counter. The
    /// integration evidence is `chaos_cascade_budget_bounds_and_repairs`; this is the unit pin, and a
    /// red here is the proof that the counter drifted.
    #[test]
    fn cascade_budget_counter_is_the_maps_own_bytes() {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        use mysql_async::Value;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, FkAction, ForeignKey, TableInfo};

        let int = |n: &str| Column::new(n, "int", "int", None, None, None, false);
        let txt = |n: &str| Column::new(n, "varchar", "varchar", None, None, None, false);
        let fk = |parent: &str, child_col: usize, parent_col: &str| ForeignKey {
            parent: ("db".into(), parent.into()),
            child_cols: vec![child_col],
            parent_cols: vec![parent_col.into()],
            on_delete: FkAction::Cascade,
            on_update: FkAction::Cascade,
        };
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>, cascades| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns,
                pk,
                unique_keys: vec![],
                cascades,
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        // grp(id) <- mid(id varchar, gid) <- leaf(seq, mid_id varchar, qty, tag), the leaf's PK the
        // pair (seq, tag) so its FK is NOT part of its key: an update that moves only the FK keeps
        // the key, which is the shape `cache_child` sees as `old = None`. The FK is a string and its
        // value is the bulk of a kept row (the map stores the key, the FK and what a predicate
        // reads), so a few rows reach the budget, and a parent key update moves a whole bucket for a
        // price the estimator has to get right. The view reads only `leaf`, so `mid` is a level the
        // view does not read and both routes are mapped (the shape of
        // `cache_only_cascade_changes_hold_no_replay_position` above).
        let tables: std::collections::HashMap<_, _> = [
            table("grp", vec![int("id")], vec![0], vec![]),
            table(
                "mid",
                vec![txt("id"), int("gid")],
                vec![0],
                vec![fk("grp", 1, "id")],
            ),
            table(
                "leaf",
                vec![int("seq"), txt("mid_id"), int("qty"), int("tag")],
                vec![0, 3],
                vec![fk("mid", 1, "id")],
            ),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition(
                "CREATE VIEW v AS SELECT seq, mid_id, qty, tag FROM leaf WHERE qty >= 0",
            )
            .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let ci = |child: &str| p.cascades.iter().position(|c| c.child.1 == child).unwrap();
        let (to_mid, to_leaf) = (ci("mid"), ci("leaf"));
        assert!(
            p.cascades[to_mid].map.is_some() && p.cascades[to_leaf].map.is_some(),
            "a route with no map keeps nothing, and this test would assert nothing"
        );
        let (ty_int, ty_txt) = (
            ColumnType::MYSQL_TYPE_LONG,
            ColumnType::MYSQL_TYPE_VAR_STRING,
        );
        let row = |vals: Vec<Option<BinlogValue<'static>>>, kinds: &[ColumnType]| {
            BinlogRow::new(
                vals,
                Arc::from(
                    kinds
                        .iter()
                        .map(|&k| mysql_async::Column::new(k))
                        .collect::<Vec<_>>(),
                ),
            )
        };
        let txt_v = |v: &str| Some(BinlogValue::Value(Value::Bytes(v.as_bytes().to_vec())));
        let int_v = |v: i64| Some(BinlogValue::Value(Value::Int(v)));
        let leaf_row = |seq: i64, mid_id: &str, qty: i64, tag: i64| {
            row(
                vec![int_v(seq), txt_v(mid_id), int_v(qty), int_v(tag)],
                &[ty_int, ty_txt, ty_int, ty_int],
            )
        };
        let mid_row = |id: &str, gid: i64| row(vec![txt_v(id), int_v(gid)], &[ty_txt, ty_int]);
        let grp_row = |id: i64| row(vec![int_v(id)], &[ty_int]);
        // A kept row costs about twice its FK value (the key holds it, the FK and the stored column
        // too), so with a 64 KiB FK the whole budget is a couple of rows — and the budget itself
        // stays far above anything another test of this binary can hold.
        let bulk = 64 << 10;
        let fk_of = |len: usize| -> String { "a".repeat(len) };
        let guard = CascadeBudgetGuard::unbounded();
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        // The pot read (`cache_child`'s `gauge().held()`) must be this test's alone: this is the one
        // cascade-budget unit test that sets a TIGHT budget and so depends on accept/refuse being
        // exact, and the lib test binary runs its tests in parallel on the shared `cascade` gauge.
        // Charging an isolated kind makes `others` (the aggregate minus this record) exactly zero, so
        // the pot check reduces to `after <= budget` and stays deterministic against every other
        // test's keeps. The shared-pot behaviour itself is pinned by
        // `the_shared_gauge_follows_the_counter_in_and_out` and, end to end, by
        // `chaos_cascade_budget_bounds_and_repairs`.
        d.cache_bytes = KeptBytes::in_kind("cascade-budget-counter-map-bytes");
        let check = |d: &ViewDirty, step: &str| {
            assert_eq!(
                d.cache_bytes.get(),
                cache_bytes(&d.cache),
                "step `{step}`: the budget's counter is not the map's own bytes"
            );
        };
        // One row with the budget open, to read the price of an entry off the map itself.
        let fk = fk_of(bulk);
        assert_eq!(
            feed_map_with_image(
                &p,
                to_leaf,
                &mut d,
                None,
                Some(&leaf_row(1, &fk, 5, 7)),
                None
            ),
            Fed::Skipped
        );
        let entry = cache_bytes(&d.cache);
        assert!(
            entry >= 2 * bulk as u64,
            "the FK value is the entry's bulk: {entry}"
        );
        // The budget now holds exactly two such rows.
        guard.set(2 * entry);
        check(&d, "one kept row");

        // 1. A second row still fits: the counter gains exactly its bytes.
        assert_eq!(
            feed_map_with_image(
                &p,
                to_leaf,
                &mut d,
                None,
                Some(&leaf_row(2, &fk, 5, 7)),
                None
            ),
            Fed::Skipped
        );
        check(&d, "keep that fits");
        assert_eq!(d.cache_bytes.get(), 2 * entry);

        // 2. A third does not: the keep is refused and the route latched as a gap. The map keeps
        //    what it had (nothing is ever evicted), so the counter must too.
        let events = d.cascade_budget_events;
        assert_eq!(
            feed_map_with_image(
                &p,
                to_leaf,
                &mut d,
                None,
                Some(&leaf_row(3, &fk, 5, 7)),
                None
            ),
            Fed::Skipped
        );
        check(&d, "keep the budget refused");
        assert_eq!(
            d.cache_bytes.get(),
            2 * entry,
            "a refused keep neither adds nor drops bytes"
        );
        assert_eq!(d.cache.rows(to_leaf).unwrap().rows.len(), 2);
        assert!(d.cascade_budget_gap[to_leaf], "the route is a gap");
        assert!(d.cascade_budget_events > events, "the decision is counted");

        // 3. THE SHAPE FINDING A IS ABOUT: an update that keeps the child's key (here it moves the
        //    FK to a longer value, so the keep does not fit) reaches `cache_child` with `old = None`
        //    while the row IS in the map. The put it skips would have replaced that entry; it stays
        //    in the map, so its bytes stay in the counter.
        let grown = fk_of(bulk + 3);
        let events = d.cascade_budget_events;
        assert_eq!(
            feed_map_with_image(
                &p,
                to_leaf,
                &mut d,
                Some(&leaf_row(1, &fk, 5, 7)),
                Some(&leaf_row(1, &grown, 5, 7)),
                None,
            ),
            Fed::Skipped
        );
        check(
            &d,
            "refused replacement of a kept row (old = None, the key stays)",
        );
        assert!(d.cascade_budget_events > events);

        // 4. The same shape through the other `old = None` entry point: a keep of a key the map
        //    already holds, whose put would have overwritten the entry it still holds.
        assert_eq!(
            feed_map_with_image(
                &p,
                to_leaf,
                &mut d,
                None,
                Some(&leaf_row(2, &grown, 5, 7)),
                None
            ),
            Fed::Skipped
        );
        check(
            &d,
            "refused keep over an entry it would have replaced (old = None, insert)",
        );
        assert_eq!(
            d.cache.rows(to_leaf).unwrap().rows.len(),
            2,
            "and nothing was evicted"
        );

        // 5. A replacement that FITS: here the put really does replace the entry, so the bytes of
        //    what it held do leave the counter — the pair the refusal arms above must agree with.
        assert_eq!(
            feed_map_with_image(
                &p,
                to_leaf,
                &mut d,
                Some(&leaf_row(1, &fk, 5, 7)),
                Some(&leaf_row(1, &fk, 6, 7)),
                None,
            ),
            Fed::Skipped
        );
        check(&d, "replacement that fits");

        // 6. And one that fits while shrinking the row: the replaced entry's bytes leave, the
        //    smaller new entry's arrive.
        let half = fk_of(bulk / 2);
        assert_eq!(
            feed_map_with_image(
                &p,
                to_leaf,
                &mut d,
                Some(&leaf_row(2, &fk, 5, 7)),
                Some(&leaf_row(2, &half, 5, 7)),
                None,
            ),
            Fed::Skipped
        );
        check(&d, "replacement that fits and shrinks");
        assert!(
            d.cache_bytes.get() < 2 * entry,
            "the smaller row is cheaper: {} < {}",
            d.cache_bytes.get(),
            2 * entry
        );

        // 7. A parent's key update (ON UPDATE CASCADE) re-puts the bucket under the new key: the
        //    counter pays n × (key_bytes(new) − key_bytes(old)) for the rows it moves.
        feed_cascade_with_image(
            &p,
            to_leaf,
            &mut d,
            Some(&mid_row(&fk, 1)),
            Some(&mid_row(&grown, 1)),
            None,
        );
        check(
            &d,
            "parent CASCADE key update (the bucket moves under the new fk)",
        );
        assert!(
            !d.rebuild,
            "the repair of a gapped route is never a rebuild"
        );

        // 8. The parent deleted: its children's bytes really leave with them.
        feed_cascade_with_image(&p, to_leaf, &mut d, Some(&mid_row(&grown, 1)), None, None);
        check(&d, "parent delete (the bucket vanishes)");
        feed_cascade_with_image(&p, to_leaf, &mut d, Some(&mid_row(&half, 1)), None, None);
        check(&d, "second parent delete (the rest of the map)");
        assert_eq!(
            d.cache_bytes.get(),
            0,
            "the map is empty, so the counter is too"
        );
        assert!(d.cache.rows(to_leaf).unwrap().rows.is_empty());

        // 9. The level the view does not read, on its own route: a keep, then its parent's delete
        //    dropping it (`cache_parent` of a second route, the same invariant).
        feed_map_with_image(&p, to_mid, &mut d, None, Some(&mid_row(&fk, 2)), None);
        check(&d, "keep of the unread level");
        assert!(
            d.cache_bytes.get() > 0,
            "and it kept something to account for"
        );
        feed_cascade_with_image(&p, to_mid, &mut d, Some(&grp_row(2)), None, None);
        check(&d, "grandparent delete drops the unread level's rows");
        assert_eq!(d.cache_bytes.get(), 0);
    }

    /// The catalog of the two parent/keep accounting legs below: `grp(id)` ← `kid(kid_id, gid,
    /// note)`, where the kid's PK is its own column and does NOT contain the FK — so an update
    /// that moves the FK keeps the key, which is the shape `feed_map_with_image` reports as `old = None` —
    /// and the view reads only the kid, so the route is mapped and keeps rows. `on_delete` is a
    /// parameter because the map's parent branches differ and the record has to follow both.
    fn parent_child_plan(on_delete: FkAction) -> ViewPlan {
        use std::sync::Arc;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, ForeignKey, TableInfo};

        let int = |n: &str| Column::new(n, "int", "int", None, None, None, false);
        let txt = |n: &str| Column::new(n, "varchar", "varchar", None, None, None, false);
        let table =
            |name: &str, columns: Vec<Column>, pk: Vec<usize>, cascades: Vec<ForeignKey>| {
                (
                    ("db".to_string(), name.to_string()),
                    Arc::new(TableInfo {
                        schema: "db".into(),
                        name: name.into(),
                        columns,
                        pk,
                        unique_keys: vec![],
                        cascades,
                        is_view: false,
                        view_bases: vec![],
                    }),
                )
            };
        let tables: std::collections::HashMap<_, _> = [
            table("grp", vec![int("id")], vec![0], vec![]),
            table(
                "kid",
                vec![int("kid_id"), int("gid"), txt("note")],
                vec![0],
                vec![ForeignKey {
                    parent: ("db".into(), "grp".into()),
                    child_cols: vec![1],
                    parent_cols: vec!["id".into()],
                    on_delete,
                    on_update: FkAction::Cascade,
                }],
            ),
        ]
        .into_iter()
        .collect();
        plan(
            &parse_definition(
                "CREATE VIEW v AS SELECT kid_id, gid, note FROM kid WHERE kid_id > 0",
            )
            .unwrap(),
            "db",
            &tables,
        )
        .unwrap()
    }

    fn row(
        vals: Vec<Option<BinlogValue<'static>>>,
        kinds: &[mysql_async::consts::ColumnType],
    ) -> BinlogRow {
        BinlogRow::new(
            vals,
            std::sync::Arc::from(
                kinds
                    .iter()
                    .map(|&k| mysql_async::Column::new(k))
                    .collect::<Vec<_>>(),
            ),
        )
    }

    fn kid_row(id: i64, gid: i64, note: &str) -> BinlogRow {
        use mysql_async::consts::ColumnType as T;
        use mysql_async::Value;
        let int_v = |v: i64| Some(BinlogValue::Value(Value::Int(v)));
        row(
            vec![
                int_v(id),
                int_v(gid),
                Some(BinlogValue::Value(Value::Bytes(note.as_bytes().to_vec()))),
            ],
            &[
                T::MYSQL_TYPE_LONG,
                T::MYSQL_TYPE_LONG,
                T::MYSQL_TYPE_VAR_STRING,
            ],
        )
    }

    fn grp_row(id: i64) -> BinlogRow {
        use mysql_async::consts::ColumnType as T;
        use mysql_async::Value;
        row(
            vec![Some(BinlogValue::Value(Value::Int(id)))],
            &[T::MYSQL_TYPE_LONG],
        )
    }

    /// The record is the map's bytes through an update that keeps the child's key and moves only
    /// its FK. `feed_map_with_image` passes `old = None` for exactly this row (its key did not move), so the
    /// entry the put overwrites is invisible to a `removed` term alone: measuring only `removed`
    /// charged the update as an INSERT and the record drifted one entry above the map per such
    /// update, until some later release asked for bytes the record did not have and
    /// [`KeptBytes::sub`]'s canary said so (`targets_fan_out_and_retarget`, mysql84, run 1890:
    /// "released 192 bytes a cascade cache was not holding (it had 96)" — 96 too many on the
    /// record). The `check` below is the whole assertion: the record and the map's own walk agree
    /// after the update, and the map still holds ONE entry.
    #[test]
    fn an_update_that_keeps_the_key_is_not_charged_as_an_insert() {
        let p = parent_child_plan(FkAction::Cascade);
        let ci = p
            .cascades
            .iter()
            .position(|c| c.child.1 == "kid")
            .expect("the kid's mapped route");
        assert!(
            p.cascades[ci].map.is_some(),
            "an unmapped route keeps nothing"
        );
        let _guard = CascadeBudgetGuard::unbounded();
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        let check = |d: &ViewDirty, step: &str| {
            assert_eq!(
                d.cache_bytes.get(),
                cache_bytes(&d.cache),
                "step `{step}`: the budget's counter is not the map's own bytes"
            );
        };
        feed_map_with_image(&p, ci, &mut d, None, Some(&kid_row(1, 7, "first")), None);
        check(&d, "keep");
        let one = d.cache_bytes.get();
        assert!(one > 0, "and it kept something to account for");
        // Same key (`kid_id` unchanged), FK 7 → 8, same note: the put replaces the entry, it does
        // not add one. Both FKs are one INT, so the entry's price does not change either.
        feed_map_with_image(
            &p,
            ci,
            &mut d,
            Some(&kid_row(1, 7, "first")),
            Some(&kid_row(1, 8, "first")),
            None,
        );
        check(&d, "the update that kept its key and moved only the FK");
        assert_eq!(
            d.cache.rows(ci).unwrap().rows.len(),
            1,
            "the map holds one entry"
        );
        assert_eq!(
            d.cache_bytes.get(),
            one,
            "and the record charges it once, not twice (a missing `replaced` term made this 2×)"
        );
        // And the key move still accounts both sides, for completeness of the same path.
        feed_map_with_image(
            &p,
            ci,
            &mut d,
            Some(&kid_row(1, 8, "first")),
            Some(&kid_row(2, 8, "first")),
            None,
        );
        check(&d, "a real key move: old entry out, new entry in");
        assert_eq!(d.cache.rows(ci).unwrap().rows.len(), 1);
        assert_eq!(d.cache_bytes.get(), one);
    }

    /// A parent change whose FK action is SET NULL, priced the way the map actually behaves.
    ///
    /// `cache_parent` used to ask [`children_vanish`] — the question the MARKS arms ask, "can a
    /// refresh still name these children?" — and release the bucket for `Some(all-NULL)` as if the
    /// rows had left the map. They had not left it yet: `Cache::parent` re-puts every row of the
    /// bucket with `fk = new`, and a NULL key is a key like any other. The rows leave one step
    /// later, when [`expand`] replays the change as the child's own row event and
    /// `feed_map_with_image` drops a row whose FK became NULL (a row no parent change can ever
    /// find is not worth keeping). So the release happens, exactly once, on the removal path — and
    /// doing it in `cache_parent` too released the same bytes twice:
    /// `KeptBytes::sub`'s canary, "released 192 bytes a cascade cache was not holding (it had 96)"
    /// (`targets_fan_out_and_retarget`, CI run 1890), is one such double release.
    ///
    /// The kid of a SECOND parent stands beside the moved one so a partial release is visible as a
    /// wrong level, not just as a panic.
    #[test]
    fn a_set_null_parent_change_releases_the_moved_rows_once_and_no_more() {
        let p = parent_child_plan(FkAction::SetNull);
        let ci = p
            .cascades
            .iter()
            .position(|c| c.child.1 == "kid")
            .expect("the kid's mapped route");
        assert!(
            p.cascades[ci].map.is_some(),
            "an unmapped route keeps nothing"
        );
        assert_eq!(
            p.cascades[ci].on_delete,
            FkAction::SetNull,
            "the test is about the SET NULL branch of `cache_parent`"
        );
        let _guard = CascadeBudgetGuard::unbounded();
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        let check = |d: &ViewDirty, step: &str| {
            assert_eq!(
                d.cache_bytes.get(),
                cache_bytes(&d.cache),
                "step `{step}`: the budget's counter is not the map's own bytes"
            );
        };
        feed_map_with_image(&p, ci, &mut d, None, Some(&kid_row(1, 7, "moved")), None);
        feed_map_with_image(&p, ci, &mut d, None, Some(&kid_row(2, 8, "stands")), None);
        check(&d, "both kids kept");
        let both = d.cache_bytes.get();
        assert!(both > 0, "and there is something to account for");
        // Parent 7 deleted; ON DELETE SET NULL gives its kid a NULL FK. Parent 8's kid is the
        // control: whatever the accounting does with the moved bucket, this entry must survive on
        // the record at its full price.
        feed_cascade_with_image(&p, ci, &mut d, Some(&grp_row(7)), None, None);
        check(&d, "the SET NULL parent delete");
        let rows = d.cache.rows(ci).expect("the route exists");
        assert_eq!(
            rows.rows.keys().cloned().collect::<Vec<_>>(),
            vec![Key::from([Datum::Int(2)])],
            "the map holds the kid of the parent that was not touched: the moved row left with \
             its NULL FK, on the removal path, and by then the record had followed it"
        );
        assert!(
            d.cache_bytes.get() > 0 && d.cache_bytes.get() < both,
            "the record holds the surviving kid and nothing else ({} of {both})",
            d.cache_bytes.get(),
        );
        // And what is left can still leave: a release of an entry the record really holds must not
        // trip the canary, which it did when the SET NULL had already spent those bytes.
        feed_map_with_image(&p, ci, &mut d, Some(&kid_row(2, 8, "stands")), None, None);
        check(&d, "the surviving kid is deleted");
        assert_eq!(
            d.cache_bytes.get(),
            0,
            "the map is empty, so the record is too"
        );
    }

    #[test]
    fn int_dedup_and_order() {
        let mut s = UnitSet::default();
        for _ in 0..30 {
            s.insert(Box::new([Datum::Int(42)]));
        }
        s.insert(Box::new([Datum::Int(-5)]));
        s.insert(Box::new([Datum::Int(7)]));
        s.insert(Box::new([Datum::Bytes(b"x".to_vec())]));
        s.insert(Box::new([Datum::Bytes(b"x".to_vec())]));
        assert_eq!(s.len(), 4);
        let c = s.chunks(2);
        assert_eq!(c.len(), 3);
        assert!(matches!(&c[0], UnitChunk::Ints(v) if v == &vec![-5, 7]));
        assert!(matches!(&c[1], UnitChunk::Ints(v) if v == &vec![42]));
        assert!(s.contains(&[Datum::Int(-5)]));
    }

    /// Shared tuple keys remain Arc-backed in bounded chunks and in cursor carry-over.
    #[test]
    fn shared_chunks_stay_arc_backed_and_bounded() {
        let keys = [
            Arc::<[Datum]>::from(vec![Datum::Bytes(vec![1]), Datum::Int(1)]),
            Arc::<[Datum]>::from(vec![Datum::Bytes(vec![2]), Datum::Int(2)]),
            Arc::<[Datum]>::from(vec![Datum::Bytes(vec![3]), Datum::Int(3)]),
        ];
        let mut set = UnitSet::default();
        for key in &keys {
            set.keys.insert(UnitKey::Shared(Arc::clone(key)));
        }
        let chunks = set.chunks(2);
        assert!(chunks.iter().all(|c| c.len() <= 2));
        let mut seen = 0;
        for chunk in &chunks {
            let UnitChunk::SharedKeys(shared) = chunk else {
                panic!("shared keys were converted to owned keys");
            };
            for key in shared {
                assert!(keys.iter().any(|original| Arc::ptr_eq(original, key)));
                seen += 1;
            }
        }
        assert_eq!(seen, keys.len());

        let mut cursor = ChunkCursor::new(set);
        let mut cursor_chunks = 0;
        while let Some(chunk) = cursor.next_chunk(1) {
            assert!(matches!(chunk, UnitChunk::SharedKeys(_)));
            cursor_chunks += 1;
        }
        assert_eq!(cursor_chunks, keys.len());
    }

    /// A set of owned and shared keys makes ⌈keys / n⌉ chunks whatever order the hash set gives
    /// them in, through `chunks` and the cursor alike: the statement count of a refresh is the
    /// same for the same units (a split at each change of representation made it random).
    #[test]
    fn mixed_key_chunks_count_by_size_alone() {
        let key = |i: u8| vec![Datum::Bytes(vec![i]), Datum::Int(i64::from(i))];
        let shared: Vec<Arc<[Datum]>> = (0..3).map(|i| Arc::from(key(i))).collect();
        let mut set = UnitSet::default();
        for k in &shared {
            set.keys.insert(UnitKey::Shared(Arc::clone(k)));
        }
        for i in 3..6 {
            set.insert(key(i).into_boxed_slice());
        }
        for n in 1..=7 {
            let chunks = set.chunks(n);
            assert_eq!(chunks.len(), 6usize.div_ceil(n), "chunks({n})");
            let mut cursor = ChunkCursor::new(set.clone());
            let mut from_cursor = Vec::new();
            while let Some(c) = cursor.next_chunk(n) {
                from_cursor.push(c);
            }
            assert_eq!(from_cursor.len(), 6usize.div_ceil(n), "cursor({n})");
            for c in chunks.iter().chain(&from_cursor) {
                assert!(c.len() <= n);
                // A chunk holding a shared key keeps that key's `Arc`.
                if let UnitChunk::SharedKeys(v) = c {
                    for k in v.iter().filter(|k| shared.iter().any(|s| s[..] == k[..])) {
                        assert!(shared.iter().any(|s| Arc::ptr_eq(s, k)));
                    }
                }
            }
            let mut all: Vec<Key> = chunks.iter().flat_map(chunk_keys).collect();
            all.sort();
            assert_eq!(
                all,
                (0..6)
                    .map(|i| key(i).into_boxed_slice())
                    .collect::<Vec<_>>()
            );
        }
        // Owned keys alone keep the owned chunk.
        let mut owned = UnitSet::default();
        for i in 0..4 {
            owned.insert(key(i).into_boxed_slice());
        }
        assert!(owned
            .chunks(3)
            .iter()
            .all(|c| matches!(c, UnitChunk::Keys(_))));
    }

    fn chunk_keys(c: &UnitChunk) -> Vec<Key> {
        match c {
            UnitChunk::Ints(v) => v.iter().map(|&i| Key::from([Datum::Int(i)])).collect(),
            UnitChunk::Keys(v) => v.clone(),
            UnitChunk::SharedKeys(v) => v
                .iter()
                .map(|key| key.as_ref().to_vec().into_boxed_slice())
                .collect(),
            UnitChunk::Partial(_, c) => match c {
                UnitChunkKeys::Ints(v) => v.iter().map(|&i| Key::from([Datum::Int(i)])).collect(),
                UnitChunkKeys::Keys(v) => v.clone(),
                UnitChunkKeys::SharedKeys(v) => v
                    .iter()
                    .map(|key| key.as_ref().to_vec().into_boxed_slice())
                    .collect(),
            },
            UnitChunk::Branch(_, inner) => inner.as_deref().map(chunk_keys).unwrap_or_default(),
        }
    }

    /// Random unit sets chunk disjointly and completely for every chunk size sequence, and an
    /// interrupted cursor returns exactly the keys not handed out. Streamed (`into_chunks`), they
    /// make the same number of chunks, integer chunks first, each sorted within itself.
    #[test]
    fn cursor_chunks_disjoint_and_complete() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut rnd = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for round in 0..200 {
            let mut s = UnitSet::default();
            let n = (rnd() % 600) as usize;
            for _ in 0..n {
                match rnd() % 4 {
                    0 => {
                        s.insert(Box::new([Datum::Bytes(
                            format!("k{}", rnd() % 300).into_bytes(),
                        )]));
                    }
                    1 => {
                        s.insert(Box::new([Datum::Int((rnd() % 50) as i64), Datum::Null]));
                    }
                    _ => {
                        s.insert_int((rnd() % 1000) as i64 - 500);
                    }
                }
            }
            let all: HashSet<Key> = {
                let mut v = HashSet::new();
                for c in s.chunks(7) {
                    v.extend(chunk_keys(&c));
                }
                v
            };
            assert_eq!(all.len(), s.len());
            let total = s.len();
            let mut cur = ChunkCursor::new(s.clone());
            let mut seen: HashSet<Key> = HashSet::new();
            let stop_after = if round % 3 == 0 {
                Some((rnd() % 5) as usize)
            } else {
                None
            };
            let mut handed = 0;
            let mut i = 0;
            while let Some(c) = cur.next_chunk(1 + (rnd() % 40) as usize) {
                assert!(!c.is_empty());
                if let UnitChunk::Ints(v) = &c {
                    assert!(v.windows(2).all(|w| w[0] < w[1]), "sorted");
                }
                for k in chunk_keys(&c) {
                    assert!(seen.insert(k), "a unit is in exactly one chunk");
                }
                handed += c.len();
                assert_eq!(cur.remaining(), total - handed);
                i += 1;
                if stop_after == Some(i) {
                    break;
                }
            }
            let rest = cur.into_rest();
            for k in all.iter() {
                assert!(
                    seen.contains(k) != rest.contains(k),
                    "every unit is either handed out or left over, never both"
                );
            }
            assert_eq!(seen.len() + rest.len(), total);
            let mut back = UnitSet::default();
            for k in &seen {
                back.insert(k.clone());
            }
            back.extend(rest);
            assert_eq!(back.len(), total);

            let k = 1 + (rnd() % 40) as usize;
            let int_chunks = (s.ints.len() as usize).div_ceil(k);
            let chunks: Vec<UnitChunk> = s.clone().into_chunks(k).collect();
            assert_eq!(chunks.len(), int_chunks + s.keys.len().div_ceil(k));
            let mut streamed: HashSet<Key> = HashSet::new();
            for (i, c) in chunks.iter().enumerate() {
                assert!(!c.is_empty() && c.len() <= k);
                assert_eq!(matches!(c, UnitChunk::Ints(_)), i < int_chunks);
                if let UnitChunk::Ints(v) = c {
                    assert!(v.windows(2).all(|w| w[0] < w[1]), "sorted within the chunk");
                }
                for key in chunk_keys(c) {
                    assert!(
                        streamed.insert(key),
                        "a unit is in exactly one streamed chunk"
                    );
                }
            }
            assert_eq!(streamed, all);
        }
    }

    /// The key filter writes the same text and parameters as main 55890ac5's (`filter_typed_main`,
    /// verbatim) and allocates no more, in count or in bytes, for the shape of every caller listed
    /// at [`UnitChunk::filter_in`] (guard R3): one key (a delete step of `mv::delete_rows_exact`, a
    /// moved row of `mv::move_rows_exact` or `mv::move_rows`) of one and of three columns of each
    /// kind, an integer key, and chunks of 40 keys, of the default `query_chunk` (1000) and of the
    /// parameter bound `MAX_FILTER_PARAMS / C` (60000 keys of one column, 20000 of three), whole
    /// and partial. `--nocapture` prints both numbers of every shape.
    #[test]
    fn key_filter_allocates_no_more_than_before() {
        let one = |i: i64| -> Key { vec![Datum::Int(i)].into() };
        let three = |d: Datum| -> Key { vec![Datum::Int(1), d, Datum::Int(3)].into() };
        let ts = Datum::Date(2024, 11, 3, 1, 30, 0, 0);
        let tm = Datum::Time(false, 0, 1, 2, 3, 0);
        // The middle column takes each NULL-safe kind in turn, every fourth key a plain one.
        let mixed = |i: i64| -> Key {
            let mid = match i % 4 {
                0 => Datum::Null,
                1 => tm.clone(),
                2 => ts.clone(),
                _ => Datum::Int(i),
            };
            vec![Datum::Int(i), mid, Datum::Int(3)].into()
        };
        let keys = |n: i64, f: &dyn Fn(i64) -> Key| UnitChunk::Keys((0..n).map(f).collect());
        let c1: Vec<String> = vec!["`id`".into()];
        let c3: Vec<String> = vec!["a".into(), "t".into(), "c OR d".into()];
        let k3 = vec![UnitKind::Plain, UnitKind::Timestamp];
        let plain = Vec::<UnitKind>::new;
        let json = || vec![UnitKind::Json];
        let cases: Vec<(&str, UnitChunk, Vec<String>, Vec<UnitKind>)> = vec![
            // Per item (P = 1): a delete step or a moved row renders its unit's one key.
            ("1 key x 1 col", keys(1, &one), c1.clone(), plain()),
            ("1 key x 1 JSON col", keys(1, &one), c1.clone(), json()),
            (
                "1 key x 3 cols",
                keys(1, &|_: i64| three(Datum::Int(2))),
                c3.clone(),
                k3.clone(),
            ),
            (
                "1 key x 3 cols, NULL",
                keys(1, &|_: i64| three(Datum::Null)),
                c3.clone(),
                k3.clone(),
            ),
            (
                "1 key x 3 cols, TIME",
                keys(1, &|_: i64| three(tm.clone())),
                c3.clone(),
                k3.clone(),
            ),
            (
                "1 key x 3 cols, TIMESTAMP",
                keys(1, &|_: i64| three(ts.clone())),
                c3.clone(),
                k3.clone(),
            ),
            (
                "1 integer key",
                UnitChunk::Ints(vec![7]),
                c1.clone(),
                plain(),
            ),
            (
                "1 key x 0 cols",
                UnitChunk::Keys(vec![Key::default()]),
                Vec::new(),
                plain(),
            ),
            // Per chunk or per DELETE statement.
            ("40 keys x 1 col", keys(40, &one), c1.clone(), plain()),
            ("40 keys x 1 JSON col", keys(40, &one), c1.clone(), json()),
            (
                "5 keys x 3 cols, mixed",
                keys(5, &mixed),
                c3.clone(),
                k3.clone(),
            ),
            ("1000 keys x 1 col", keys(1000, &one), c1.clone(), plain()),
            (
                "1000 keys x 1 JSON col",
                keys(1000, &one),
                c1.clone(),
                json(),
            ),
            (
                "1000 keys x 3 cols, mixed",
                keys(1000, &mixed),
                c3.clone(),
                k3.clone(),
            ),
            (
                "1000 integers, runs and gaps",
                UnitChunk::Ints((0..1000).map(|i| i * 3 / 2).collect()),
                c1.clone(),
                plain(),
            ),
            (
                "partial, 1000 keys at 2 of 3 positions",
                UnitChunk::partial(
                    vec![1, 2],
                    keys(1000, &|i: i64| -> Key {
                        let t = if i % 2 == 0 {
                            ts.clone()
                        } else {
                            Datum::Int(i)
                        };
                        vec![t, Datum::Int(i)].into()
                    }),
                ),
                c3.clone(),
                k3.clone(),
            ),
            (
                "60000 keys x 1 col",
                keys(60_000, &one),
                c1.clone(),
                plain(),
            ),
            (
                "20000 keys x 3 cols",
                keys(20_000, &|i: i64| -> Key {
                    vec![Datum::Int(i), Datum::Int(i), Datum::Int(3)].into()
                }),
                c3.clone(),
                plain(),
            ),
        ];
        for (what, c, exprs, kinds) in &cases {
            let _ = (
                c.filter_typed(exprs, kinds),
                c.filter_typed_main(exprs, kinds),
            );
            let (now, after, after_bytes) =
                crate::alloc_measure::count_bytes(|| c.filter_typed(exprs, kinds));
            let (was, before, before_bytes) =
                crate::alloc_measure::count_bytes(|| c.filter_typed_main(exprs, kinds));
            assert_eq!(now, was, "{what}: the same filter, byte for byte");
            let main = format!("main 55890ac5 {before}; bytes {after_bytes}, main {before_bytes}");
            crate::alloc_measure::report(&format!("key filter, {what}"), after, &main);
            assert!(
                after <= before && after_bytes <= before_bytes,
                "{what}: {after} allocations of {after_bytes} bytes, {main}"
            );
        }
    }

    #[test]
    fn int_filters_use_ranges() {
        let (f, p) = ints(&[1, 2, 3, 4, 5, 9, 11, 12]).filter(&["u".into()]);
        assert_eq!(f, "((u) BETWEEN 1 AND 5 OR (u) IN (9,11,12))");
        assert!(p.is_empty());
        assert_eq!(ints(&[3]).filter(&["u".into()]).0, "(u) IN (3)");
    }

    /// Unit expressions are operands: `NOT a IN (...)` would be `NOT (a IN (...))`, and
    /// `a AND b IN (...)` would be `a AND (b IN (...))`.
    #[test]
    fn filters_parenthesize_expressions() {
        let e = ["NOT a".to_string()];
        assert_eq!(ints(&[0, 1]).filter(&e).0, "(NOT a) IN (0,1)");
        assert_eq!(
            ints(&[1, 2, 3, 4]).filter(&["a OR b".into()]).0,
            "(a OR b) BETWEEN 1 AND 4"
        );
        let k = UnitChunk::Keys(vec![
            Box::new([Datum::Int(1), Datum::Bytes(b"x".to_vec())]),
            Box::new([Datum::Null, Datum::Bytes(b"y".to_vec())]),
        ]);
        let (f, _) = k.filter(&["a BETWEEN 1 AND 2".into(), "b AND c".into()]);
        assert_eq!(
            f,
            "(((a BETWEEN 1 AND 2), (b AND c)) IN ((?,?)) OR ((a BETWEEN 1 AND 2) IS NULL AND (b AND c) <=> ?))"
        );
    }

    /// TIME keys never go into an `IN` list (MySQL matches none of two or more TIME(fsp > 0)
    /// parameters there).
    #[test]
    fn time_keys_use_null_safe_equality() {
        let t = |s| Datum::Time(false, 0, 1, 2, s, 500_000);
        let k = UnitChunk::Keys(vec![
            Box::new([t(3)]),
            Box::new([t(4)]),
            Box::new([Datum::Bytes(b"z".to_vec())]),
        ]);
        let (f, p) = k.filter(&["tm".into()]);
        assert_eq!(f, "((tm) IN (?) OR ((tm) <=> ?) OR ((tm) <=> ?))");
        assert_eq!(p.len(), 3);
        let k = UnitChunk::Keys(vec![
            Box::new([Datum::Int(1), t(3)]),
            Box::new([Datum::Int(2), t(4)]),
        ]);
        let (f, p) = k.filter(&["a".into(), "tm".into()]);
        assert_eq!(
            f,
            "(((a) <=> ? AND (tm) <=> ?) OR ((a) <=> ? AND (tm) <=> ?))"
        );
        assert_eq!(p.len(), 4);
    }

    /// TIMESTAMP keys (local datetimes) match by local time within an hour of the key, so both
    /// instants of a DST fall-back hour are found with or without an index.
    #[test]
    fn timestamp_keys_match_local_time() {
        let dt = Datum::Date(2021, 10, 31, 2, 30, 0, 250_000);
        let k = UnitChunk::Keys(vec![
            Box::new([Datum::Int(1), dt.clone()]),
            Box::new([Datum::Int(2), Datum::Null]),
            Box::new([Datum::Int(3), Datum::Date(0, 0, 0, 0, 0, 0, 0)]),
        ]);
        let (f, p) = k.filter_typed(
            &["g".into(), "ts".into()],
            &[UnitKind::Plain, UnitKind::Timestamp],
        );
        assert_eq!(
            f,
            "(((g), (ts)) IN ((?,?)) OR ((g) <=> ? AND (ts) BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR \
             AND CAST((ts) AS DATETIME(6)) = ?) OR ((g) <=> ? AND (ts) IS NULL))"
        );
        assert_eq!(p.len(), 2 + 4 + 1);
        assert_eq!(p[3], dt.to_value());
        // Without types (and for DATETIME columns) nothing changes.
        assert_eq!(
            k.filter(&["g".into(), "ts".into()]).0,
            "(((g), (ts)) IN ((?,?),(?,?)) OR ((g) <=> ? AND (ts) IS NULL))"
        );
    }

    #[test]
    fn key_filters_null_safe() {
        let k = UnitChunk::Keys(vec![
            Box::new([Datum::Int(1), Datum::Bytes(b"a".to_vec())]),
            Box::new([Datum::Null, Datum::Bytes(b"b".to_vec())]),
        ]);
        let (f, p) = k.filter(&["a".into(), "b".into()]);
        assert_eq!(f, "(((a), (b)) IN ((?,?)) OR ((a) IS NULL AND (b) <=> ?))");
        assert_eq!(p.len(), 3);
    }

    /// NULL components are `IS NULL` literals without a parameter (G6: a prepared `col <=> ?`
    /// bound to NULL finds one row of a NULLable UNIQUE index on MySQL-family servers); the
    /// parameters of the other components shift accordingly.
    #[test]
    fn null_components_are_literals() {
        let b = |s: &str| Datum::Bytes(s.as_bytes().to_vec());
        let k = UnitChunk::Keys(vec![Box::new([Datum::Null])]);
        let (f, p) = k.filter(&["code".into()]);
        assert_eq!(f, "((code) IS NULL)");
        assert!(p.is_empty());
        let k = UnitChunk::Keys(vec![
            Box::new([Datum::Null, b("x")]),
            Box::new([Datum::Int(3), Datum::Null]),
            Box::new([Datum::Null, Datum::Null]),
            Box::new([Datum::Int(4), b("y")]),
        ]);
        let (f, p) = k.filter(&["a".into(), "b".into()]);
        assert_eq!(
            f,
            "(((a), (b)) IN ((?,?)) OR ((a) IS NULL AND (b) <=> ?) OR ((a) <=> ? AND (b) IS NULL) \
             OR ((a) IS NULL AND (b) IS NULL))"
        );
        assert_eq!(
            p,
            vec![
                Datum::Int(4).to_value(),
                b("y").to_value(),
                b("x").to_value(),
                Datum::Int(3).to_value()
            ]
        );
    }

    /// JSON keys are bound as JSON values (a plain string parameter compares as text and never
    /// finds a JSON-equal group), in the `IN` tuple as well as in the null-safe branch.
    #[test]
    fn json_keys_bind_as_json() {
        let j = |s: &str| Datum::Bytes(s.as_bytes().to_vec());
        let k = UnitChunk::Keys(vec![
            Box::new([j(r#"{"a":1.0}"#)]),
            Box::new([j(r#"{"b":2}"#)]),
            Box::new([Datum::Null]),
        ]);
        let (f, p) = k.filter_typed(&["doc".into()], &[UnitKind::Json]);
        assert_eq!(
            f,
            "((doc) IN (CAST(? AS JSON),CAST(? AS JSON)) OR ((doc) IS NULL))"
        );
        assert_eq!(p.len(), 2);
        assert_eq!(p[0], j(r#"{"a":1.0}"#).to_value());
        // Composite units bind per position, key by key: MySQL compares JSON by representation
        // in a row IN of two or more tuples, so a JSON part never stands in one.
        let composite = vec![
            vec![Datum::Int(1), j("[1, 2]")],
            vec![Datum::Int(2), j("[3]")],
            vec![Datum::Int(3), Datum::Null],
            vec![Datum::Null, j("4")],
        ];
        let k = UnitChunk::Keys(composite.iter().map(|d| d.clone().into()).collect());
        let (f, p) = k.filter_typed(
            &["g".into(), "doc".into()],
            &[UnitKind::Plain, UnitKind::Json],
        );
        assert_eq!(
            f,
            "(((g) <=> ? AND (doc) <=> CAST(? AS JSON)) \
             OR ((g) <=> ? AND (doc) <=> CAST(? AS JSON)) \
             OR ((g) <=> ? AND (doc) IS NULL) OR ((g) IS NULL AND (doc) <=> CAST(? AS JSON)))"
        );
        assert_eq!(
            p,
            vec![
                Datum::Int(1).to_value(),
                j("[1, 2]").to_value(),
                Datum::Int(2).to_value(),
                j("[3]").to_value(),
                Datum::Int(3).to_value(),
                j("4").to_value()
            ]
        );
        // The keys shared with the hop answers render the same filter.
        let shared = UnitChunk::SharedKeys(composite.into_iter().map(Arc::from).collect());
        assert_eq!(
            shared.filter_typed(
                &["g".into(), "doc".into()],
                &[UnitKind::Plain, UnitKind::Json]
            ),
            (f, p)
        );
        // Plain kinds (MariaDB, where JSON is LONGTEXT) are unchanged.
        assert_eq!(
            k.filter_typed(
                &["g".into(), "doc".into()],
                &[UnitKind::Plain, UnitKind::Plain]
            )
            .0,
            k.filter(&["g".into(), "doc".into()]).0
        );
    }

    /// One table `items(id int)` under schema `db`; the plan of `def` over it.
    fn plan_for(def: &str) -> ViewPlan {
        use std::sync::Arc;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, TableInfo};

        let t = TableInfo {
            schema: "db".into(),
            name: "items".into(),
            columns: vec![Column::simple("id", "int")],
            pk: vec![0],
            unique_keys: vec![],
            cascades: vec![],
            is_view: false,
            view_bases: vec![],
        };
        let tables: std::collections::HashMap<_, _> =
            [(("db".to_string(), "items".to_string()), Arc::new(t))]
                .into_iter()
                .collect();
        plan(&parse_definition(def).unwrap(), "db", &tables).unwrap()
    }

    /// A failed chunk's keys come back into the set (ints, keys, nested partials); every
    /// empty shape is empty.
    #[test]
    fn chunk_insert_into_and_is_empty() {
        let mut set = UnitSet::default();
        UnitChunk::Ints(vec![5, 9]).insert_into(&mut set);
        UnitChunk::Keys(vec![vec![Datum::UInt(1), Datum::Int(2)].into()]).insert_into(&mut set);
        UnitChunk::partial(vec![0], ints(&[7])).insert_into(&mut set);
        assert_eq!(set.len(), 4);
        assert!(set.contains(&[Datum::Int(5)]));
        assert!(set.contains(&[Datum::Int(7)]));
        assert!(set.contains(&[Datum::UInt(1), Datum::Int(2)]));
        assert!(UnitChunk::Ints(vec![]).is_empty());
        assert!(UnitChunk::Keys(vec![]).is_empty());
        assert!(UnitChunk::partial(vec![], ints(&[])).is_empty());
        assert!(!UnitChunk::Ints(vec![1]).is_empty());
    }

    /// The disjunction of one part is the part itself, of no parts is FALSE.
    #[test]
    fn or_join_renders_zero_one_and_many_parts() {
        assert_eq!(or_join(vec![]), "FALSE");
        assert_eq!(or_join(vec!["a".into()]), "a");
        assert_eq!(or_join(vec!["a".into(), "b".into()]), "(a OR b)");
    }

    #[test]
    fn for_aliases_sizes_the_image_sets() {
        let d = ViewDirty::for_aliases(3);
        assert_eq!(d.images.len(), 3);
        assert!(d.is_empty());
    }

    #[test]
    fn key_count_adds_every_buffered_kind() {
        let mut d = ViewDirty::for_aliases(2);
        d.insert_unit_int(1);
        d.insert_unit_int(2);
        d.insert_image(0, vec![Datum::UInt(9)].into());
        d.insert_image(1, vec![Datum::UInt(8)].into());
        d.insert_image(1, vec![Datum::UInt(7)].into());
        let mut p = UnitSet::default();
        p.insert_int(10);
        d.extend_partial(0, p);
        d.push_mark((0, Datum::Int(5)));
        d.push_mark((1, Datum::Int(6)));
        d.push_hold((0, Datum::Int(7)));
        assert_eq!(d.key_count(), 2 + 3 + 1 + 2 + 1);
        assert_eq!(ViewDirty::for_aliases(1).key_count(), 0);
    }

    /// Running key, byte and pending totals do not walk the dirty collections on a check. The
    /// counted mutation work is one entry per inserted or removed key at both sizes; aggregate
    /// reads add zero visited entries, including through a UNION branch's parent link.
    #[test]
    fn dirty_totals_have_constant_counted_work_at_two_sizes() {
        use std::hint::black_box;

        for size in [1_000usize, 10_000] {
            let mut dirty = ViewDirty::for_aliases(0);
            dirty_work::take();
            for i in 0..size {
                dirty.branch_mut(0, 0).insert_unit_int(i as i64);
            }
            assert_eq!(dirty_work::take(), size as u64, "inserts at {size}");
            assert_eq!(dirty.key_count(), size);
            assert_eq!(dirty.buffer_bytes(), size * INT_KEY_BYTES);
            assert_eq!(dirty.pending_count(), size);

            dirty_work::take();
            for _ in 0..10 {
                black_box(dirty.key_count());
                black_box(dirty.buffer_bytes());
                black_box(dirty.pending_count());
                black_box(dirty.is_empty());
            }
            assert_eq!(
                dirty_work::take(),
                0,
                "aggregate checks walked entries at {size}"
            );

            dirty_work::take();
            for i in 0..size {
                dirty.branch_mut(0, 0).remove_unit_int(i as i64);
            }
            assert_eq!(dirty_work::take(), size as u64, "removals at {size}");
            assert_eq!(dirty.key_count(), 0);
            assert_eq!(dirty.buffer_bytes(), 0);
            assert_eq!(dirty.pending_count(), 0);
            assert!(dirty.is_empty());
        }
    }

    /// A failed K-key batch is copied as K debt entries even when the branch owes N or 10N
    /// keys. The other owed keys are deliberately present only in `all`, never in the batch.
    #[test]
    fn failed_batch_debt_cost_is_independent_of_owed_total() {
        let plan = plan_for("CREATE VIEW v AS SELECT id FROM items");
        for owed in [1_000usize, 10_000] {
            let mut all = ViewDirty::for_aliases(plan.aliases.len());
            for i in 0..owed {
                all.insert_unit_int(i as i64);
            }
            let batch = UnitChunk::Ints((0..32).collect());
            dirty_work::take();
            let debt = ViewDirty::from_batch(&batch, &plan);
            assert_eq!(
                dirty_work::take(),
                32,
                "failed batch copied more than its keys with {owed} owed"
            );
            assert_eq!(debt.key_count(), 32);
            assert_eq!(all.key_count(), owed);
        }
    }

    /// The incremental image/derive merge path visits the incoming chunk, not the destination's
    /// existing N or 10N entries. The lag fan-out that uses this merge is counted in
    /// `engine::lag::tests::union_lag_fanout_work_is_independent_of_owed_total`.
    #[test]
    fn union_image_derive_merge_work_is_independent_at_two_sizes() {
        const CHUNK: usize = 32;
        let key = |i: usize| -> Key { vec![Datum::Int(i as i64)].into() };

        for size in [1_000usize, 10_000] {
            let mut destination = ViewDirty::for_aliases(1);
            for i in 0..size {
                destination.insert_image(0, key(i));
                destination.insert_derive(0, key(i));
            }
            let mut incoming = ViewDirty::for_aliases(1);
            for i in 0..CHUNK {
                incoming.insert_image(0, key(size + i));
                incoming.insert_derive(0, key(size + i));
            }

            dirty_work::take();
            destination.merge_union_debt(incoming);
            assert_eq!(
                dirty_work::take(),
                (2 * CHUNK) as u64,
                "image/derive merge walked the destination at size {size}"
            );
            assert_eq!(destination.images[0].len(), size + CHUNK);
            assert_eq!(destination.derive[0].len(), size + CHUNK);
            assert_eq!(destination.key_count(), 2 * (size + CHUNK));
        }
    }

    /// A retry claim's subtraction (`subtract_keys`, called by `Engine::lag_subtract_branches`) is
    /// counted with marks, holds and pending names beside N and 10N destination entries. Only the
    /// fixed claimed keys are visited (one set lookup and removal each); the counter is not reset
    /// after the subtraction.
    #[test]
    fn union_claim_subtraction_is_independent_at_two_sizes() {
        const CHUNK: usize = 32;
        let key = |i: usize| -> Key { vec![Datum::Int(i as i64)].into() };

        for size in [1_000usize, 10_000] {
            let mut resolved = ViewDirty::for_aliases(0);
            for i in 0..size {
                resolved.push_mark((0, Datum::Int(i as i64)));
                resolved.push_hold((1, Datum::Int(i as i64)));
                resolved.push_name((2, key(i)));
            }
            let mut claimed = ViewDirty::for_aliases(0);
            for i in 0..CHUNK {
                claimed.push_mark((0, Datum::Int(i as i64)));
                claimed.push_hold((1, Datum::Int(i as i64)));
                claimed.push_name((2, key(i)));
            }

            dirty_work::take();
            resolved.subtract_keys(&claimed);
            assert_eq!(
                dirty_work::take(),
                (3 * CHUNK) as u64,
                "subtraction walked the destination at size {size}"
            );
            assert_eq!(resolved.marks.len(), size - CHUNK);
            assert_eq!(resolved.holds.len(), size - CHUNK);
            assert_eq!(resolved.name_pending.len(), size - CHUNK);
            assert_eq!(resolved.key_count(), 3 * (size - CHUNK));
        }
    }

    /// A debt merge with every key shape and a nested branch visits the incoming entries, not the
    /// destination's existing N or 10N entries. This covers the former conservative fallback and
    /// its recursive branch path with one counted operation at both sizes.
    #[test]
    fn union_debt_merge_visits_only_incoming_shapes_at_two_sizes() {
        const CHUNK: usize = 32;
        let key = |i: usize| -> Key { vec![Datum::Int(i as i64)].into() };

        for size in [1_000usize, 10_000] {
            let mut destination = ViewDirty::for_aliases(1);
            {
                let branch = destination.branch_mut(0, 1);
                for i in 0..size {
                    branch.insert_unit_int(i as i64);
                    branch.insert_image(0, key(i));
                    branch.insert_derive(0, key(i));
                    branch.push_mark((0, Datum::Int(i as i64)));
                    branch.push_hold((1, Datum::Int(i as i64)));
                    branch.push_name((2, key(i)));
                }
            }
            for i in 0..size {
                destination.insert_image(0, key(i));
                destination.insert_derive(0, key(i));
                destination.push_mark((0, Datum::Int(i as i64)));
                destination.push_hold((1, Datum::Int(i as i64)));
                destination.push_name((2, key(i)));
            }

            let mut incoming = ViewDirty::for_aliases(1);
            {
                let branch = incoming.branch_mut(0, 1);
                for i in 0..CHUNK {
                    branch.insert_unit_int((size + i) as i64);
                    branch.insert_image(0, key(size + i));
                    branch.insert_derive(0, key(size + i));
                    branch.push_mark((0, Datum::Int((size + i) as i64)));
                    branch.push_hold((1, Datum::Int((size + i) as i64)));
                    branch.push_name((2, key(size + i)));
                }
            }
            for i in 0..CHUNK {
                incoming.insert_image(0, key(size + i));
                incoming.insert_derive(0, key(size + i));
                incoming.push_mark((0, Datum::Int((size + i) as i64)));
                incoming.push_hold((1, Datum::Int((size + i) as i64)));
                incoming.push_name((2, key(size + i)));
            }

            dirty_work::take();
            destination.merge_union_debt(incoming);
            assert_eq!(
                dirty_work::take(),
                (11 * CHUNK) as u64,
                "debt merge walked the destination at size {size}"
            );
            assert_eq!(destination.images[0].len(), size + CHUNK);
            assert_eq!(destination.derive[0].len(), size + CHUNK);
            assert_eq!(destination.marks.len(), size + CHUNK);
            assert_eq!(destination.holds.len(), size + CHUNK);
            assert_eq!(destination.name_pending.len(), size + CHUNK);
            let branch = &destination.branches[0];
            assert_eq!(branch.units.len(), size + CHUNK);
            assert_eq!(branch.images[0].len(), size + CHUNK);
            assert_eq!(branch.derive[0].len(), size + CHUNK);
            assert_eq!(branch.marks.len(), size + CHUNK);
            assert_eq!(branch.holds.len(), size + CHUNK);
            assert_eq!(branch.name_pending.len(), size + CHUNK);
            assert_eq!(destination.key_count(), 11 * (size + CHUNK));
        }
    }

    #[test]
    fn branch_totals_survive_detach_take_and_merge() {
        let mut root = ViewDirty::for_aliases(0);
        root.branch_mut(0, 0).insert_unit_int(1);
        root.branch_mut(1, 0).insert_unit_int(2);
        assert_eq!(root.key_count(), 2);

        let mut branch = root.take_branch(0);
        assert_eq!(root.key_count(), 1);
        assert_eq!(branch.key_count(), 1);
        branch.insert_unit_int(3);
        assert_eq!(
            root.key_count(),
            1,
            "a detached branch must not charge its old root"
        );
        root.put_branch(0, branch);
        assert_eq!(root.key_count(), 3);

        let taken = root.take();
        assert_eq!(taken.key_count(), 3);
        assert!(root.is_empty());
        root.merge(taken);
        assert_eq!(root.key_count(), 3);
        assert_eq!(root.buffer_bytes(), 3 * INT_KEY_BYTES);
    }

    /// A failed refresh's buffer goes back: nothing lost or dropped, images grown to the
    /// bigger side, all/rebuild or-ed, a repeated mark pushed once.
    #[test]
    fn merge_keeps_everything_of_both_buffers() {
        let mut a = ViewDirty::for_aliases(2);
        let mut b = ViewDirty::for_aliases(4);
        let k11: Key = vec![Datum::UInt(11)].into();
        let k99: Key = vec![Datum::UInt(99)].into();
        a.insert_unit_int(1);
        a.insert_image(0, k11.clone());
        b.insert_image(3, k99.clone());
        b.all = true;
        b.rebuild = true;
        b.push_mark((0, Datum::Int(5)));
        a.merge(b);
        assert_eq!(a.images.len(), 4);
        assert!(a.images[0].contains(&k11));
        assert!(a.images[3].contains(&k99));
        assert!(a.all && a.rebuild);
        assert_eq!(a.units.len(), 1);
        assert_eq!(a.marks.len(), 1);
        // The bigger buffer's surplus images survive a merge with a smaller one.
        let mut c = ViewDirty::for_aliases(4);
        let mut d = ViewDirty::for_aliases(2);
        let k88: Key = vec![Datum::UInt(88)].into();
        c.insert_image(3, k88.clone());
        d.push_mark((0, Datum::Int(5)));
        c.merge(d);
        assert_eq!(c.images.len(), 4);
        assert!(c.images[3].contains(&k88));
        assert_eq!(c.marks.len(), 1);

        let mut a = ViewDirty::for_aliases(1);
        let mut b = ViewDirty::for_aliases(1);
        a.marks.insert((0, Datum::Int(5)));
        b.marks
            .extend([(0, Datum::Int(5)), (0, Datum::Int(6)), (0, Datum::Int(6))]);
        a.merge(b);
        assert_eq!(a.marks.len(), 2);
        assert!(a.marks.contains(&(0, Datum::Int(5))));
        assert!(a.marks.contains(&(0, Datum::Int(6))));
    }

    /// The held-round merge is counted, not timed: at 1k and 10k distinct marks on each side, only
    /// the n incoming marks are visited (one set insertion each); the destination is never walked.
    #[test]
    fn merge_work_is_linear_at_two_sizes() {
        for n in [1_000usize, 10_000] {
            let mut a = ViewDirty::for_aliases(1);
            let mut b = ViewDirty::for_aliases(1);
            for i in 0..n {
                a.marks.insert((0, Datum::Int(i as i64)));
                b.marks.insert((0, Datum::Int((i + n) as i64)));
            }
            merge_work::take();
            a.merge(b);
            let visited = merge_work::take();
            assert_eq!(a.marks.len(), 2 * n, "both rounds survive at {n}");
            assert_eq!(
                visited, n as u64,
                "merge visited more than its incoming marks at {n}"
            );
        }
    }

    /// A global view's one row counts as an id: the first mark_all records it, a repeat
    /// absorbs.
    #[test]
    fn mark_all_tallies_the_global_id_once() {
        let p = plan_for("CREATE VIEW v AS SELECT COUNT(*) FROM items");
        assert!(matches!(p.mode, Mode::Global));
        let mut d = ViewDirty::for_aliases(1);
        d.mark_all(&p);
        assert!(d.all);
        assert_eq!((d.tally.ids_marked, d.tally.ids_absorbed), (1, 0));
        d.mark_all(&p);
        assert_eq!((d.tally.ids_marked, d.tally.ids_absorbed), (2, 1));
    }

    /// take hands over the buffer and leaves a fresh one of the same image size; merging it
    /// back loses nothing.
    #[test]
    fn take_resets_the_buffer_and_back() {
        let mut d = ViewDirty::for_aliases(2);
        let k3: Key = vec![Datum::UInt(3)].into();
        d.insert_unit_int(1);
        d.insert_image(1, k3.clone());
        d.all = true;
        let taken = d.take();
        assert_eq!(taken.units.len(), 1);
        assert!(taken.all);
        assert!(taken.images[1].contains(&k3));
        assert_eq!(d.images.len(), 2);
        assert!(d.is_empty());
        d.merge(taken);
        assert_eq!(d.units.len(), 1);
        assert!(d.all);
        assert!(d.images[1].contains(&k3));
    }

    /// changed sees only the masked columns: an unmasked difference is not a change, and
    /// equal rows never are.
    #[test]
    fn changed_follows_the_column_mask() {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        use mysql_async::Value;

        let cols: Arc<[mysql_async::Column]> = (0..2)
            .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG))
            .collect();
        let row = |a: i64, b: i64| {
            BinlogRow::new(
                vec![
                    Some(BinlogValue::Value(Value::Int(a))),
                    Some(BinlogValue::Value(Value::Int(b))),
                ],
                cols.clone(),
            )
        };
        assert!(changed(
            RowImage::Binlog(&row(1, 2)),
            RowImage::Binlog(&row(4, 2)),
            &[true, false]
        ));
        assert!(!changed(
            RowImage::Binlog(&row(1, 2)),
            RowImage::Binlog(&row(1, 9)),
            &[true, false]
        ));
        assert!(!changed(
            RowImage::Binlog(&row(1, 2)),
            RowImage::Binlog(&row(1, 2)),
            &[true, true]
        ));
    }

    /// drain re-applies the child events the next cache logged while seeding: they are not
    /// there until drain runs, and after it they are kept.
    #[test]
    fn drain_reapplies_the_seeding_log() {
        let p = plan_for("CREATE VIEW v AS SELECT id FROM items");
        let mut dirty = ViewDirty::for_aliases(1);
        dirty.cache = cascade::Cache::seeding();
        let key: Key = vec![Datum::UInt(4)].into();
        let row = KeptRow {
            fk: key.clone(),
            values: vec![],
            complete: true,
        };
        dirty.cache.child(0, None, Some((key.clone(), row.clone())));
        let log = dirty.cache.install(cascade::Cache::default());
        assert!(!dirty.cache.is_seeding());
        drain(&p, &mut dirty, log);
        assert!(dirty.cache.rows(0).unwrap().rows.contains_key(&key));
        assert_eq!(dirty.cache.rows(0).unwrap().rows.get(&key), Some(&row));
    }

    /// A binlog row of `n` INT columns; `None` is an absent column (it decodes to NULL).
    fn part_row(vals: &[Option<i64>]) -> BinlogRow {
        BinlogRow::new(
            vals.iter()
                .map(|v| v.map(|v| BinlogValue::Value(mysql_async::Value::Int(v))))
                .collect(),
            std::sync::Arc::from(
                vals.iter()
                    .map(|_| {
                        mysql_async::Column::new(mysql_async::consts::ColumnType::MYSQL_TYPE_LONG)
                    })
                    .collect::<Vec<_>>(),
            ),
        )
    }

    /// [`part_row`] with every column present.
    fn full_row(vals: &[i64]) -> BinlogRow {
        part_row(&vals.iter().map(|&v| Some(v)).collect::<Vec<_>>())
    }

    /// An image that carries every column, `None` standing for a SQL NULL (a server `SET NULL`
    /// of the FK) — as opposed to [`part_row`], whose `None` is a column the image does not
    /// carry at all, which no image of this table can be and which the view cannot read.
    fn null_row(vals: &[Option<i64>]) -> BinlogRow {
        BinlogRow::new(
            vals.iter()
                .map(|v| {
                    Some(BinlogValue::Value(match v {
                        Some(v) => mysql_async::Value::Int(*v),
                        None => mysql_async::Value::NULL,
                    }))
                })
                .collect(),
            std::sync::Arc::from(
                vals.iter()
                    .map(|_| {
                        mysql_async::Column::new(mysql_async::consts::ColumnType::MYSQL_TYPE_LONG)
                    })
                    .collect::<Vec<_>>(),
            ),
        )
    }

    /// The #167 gap fixtures for `feed_mapped_cascade` and [`drain`]: `ent` is a parent the view
    /// does not read, with a two-column key; `notes` hangs under it on one of its columns and
    /// `subs` on both. Both routes are cascade maps (the child has a key, nothing pins the FK),
    /// so both sites see them as a mapped cascade.
    fn gap_plan() -> ViewPlan {
        use std::sync::Arc;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, FkAction, ForeignKey, TableInfo};

        let int = |n: &str| Column::new(n, "int", "int unsigned", None, None, None, false);
        let fk =
            |child_cols: Vec<usize>, parent_cols: &[&str], on_delete: &str, on_update: &str| {
                ForeignKey {
                    parent: ("db".into(), "ent".into()),
                    child_cols,
                    parent_cols: parent_cols.iter().map(|s| (*s).to_string()).collect(),
                    // The server's referential rule text, as the catalog decodes it: SET DEFAULT
                    // arrives as SetNull (`FkAction::parse`), the same no-nameable-FK shape.
                    on_delete: FkAction::parse(on_delete),
                    on_update: FkAction::parse(on_update),
                }
            };
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>, cascades| {
            (
                ("db".to_string(), name.to_string()),
                Arc::new(TableInfo {
                    schema: "db".into(),
                    name: name.into(),
                    columns,
                    pk,
                    unique_keys: vec![],
                    cascades,
                    is_view: false,
                    view_bases: vec![],
                }),
            )
        };
        let tables: std::collections::HashMap<_, _> = [
            table("grp", vec![int("gid")], vec![0], vec![]),
            table("ent", vec![int("id"), int("ver")], vec![0], vec![]),
            // The bridge the view reads the children through, joined on their FK columns: a
            // change of those columns is then a change of the alias's image, so a kept row that
            // vanishes or moves is a change the replay can buffer.
            table(
                "link",
                vec![int("gid"), int("eid"), int("ver")],
                vec![0, 1, 2],
                vec![],
            ),
            table(
                "notes",
                vec![int("nid"), int("eid"), int("val")],
                vec![0],
                vec![fk(vec![1], &["id"], "SET DEFAULT", "SET NULL")],
            ),
            table(
                "subs",
                vec![int("sid"), int("eid"), int("ver"), int("val")],
                vec![0],
                vec![fk(vec![1, 2], &["id", "ver"], "CASCADE", "CASCADE")],
            ),
        ]
        .into_iter()
        .collect();
        plan(
            &parse_definition(
                "CREATE VIEW v AS SELECT g.gid, COUNT(*) AS n, MAX(w.val) AS x, MAX(v.val) AS y \
                 FROM grp g JOIN link c ON c.gid = g.gid JOIN notes w ON w.eid = c.eid \
                 JOIN subs v ON v.eid = c.eid AND v.ver = c.ver GROUP BY g.gid",
            )
            .unwrap(),
            "db",
            &tables,
        )
        .unwrap()
    }

    /// The route of these fixtures' mapped cascade, with the shape the mark's arm depends on
    /// pinned (a map, not unit / traced / derived, no bound on the keys that reach the view).
    fn gap_route(p: &ViewPlan, child: &str, cols: usize) -> usize {
        let ci = p
            .cascades
            .iter()
            .position(|c| c.child.1 == child)
            .unwrap_or_else(|| panic!("{}: {:?}", child, p.cascades));
        let c = &p.cascades[ci];
        assert!(
            matches!(p.mode, Mode::Grouped)
                && c.map.is_some()
                && !c.traced
                && !c.derived
                && c.unit_from_parent.is_none()
                && c.reach.is_none()
                && c.child_cols.len() == cols
                && c.parent_cols == (0..cols).collect::<Vec<_>>(),
            "{child}: these cases pin the cascade-MAP arm: {c:?} ({:?})",
            p.mode
        );
        ci
    }

    /// The gap-window mark covers every way the children vanish from where the cascade map keeps
    /// them — a parent delete leaves them no new FK at all, the SET NULL / SET DEFAULT the fix's
    /// comment names leaves them a new FK of all NULLs, and these are different arms of
    /// `feed_mapped_cascade`'s `new` — at both sites that decide it. Each case holds a child
    /// under the old key, so the marks on the kept rows alone would leave the vanished ones
    /// stale: the whole view is marked, never rebuilt.
    #[test]
    fn gap_window_marks_the_view_for_every_way_children_vanish() {
        let p = gap_plan();
        let notes = gap_route(&p, "notes", 1);
        let fk10: Key = vec![Datum::Int(10)].into();
        let nulls: Key = vec![Datum::Null].into();
        let kept = |p: &ViewPlan, d: &mut ViewDirty| {
            assert_eq!(
                feed_map_with_image(p, notes, d, None, Some(&full_row(&[1, 10, 5])), None),
                Fed::Skipped,
                "the child is kept under the old FK (a ready cache is in memory only)"
            );
            d.cache.gap = true;
        };
        // The feed site, a parent KEY update under SET NULL.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        kept(&p, &mut d);
        assert_eq!(
            feed_cascade_with_image(
                &p,
                notes,
                &mut d,
                Some(&full_row(&[10, 1])),
                Some(&full_row(&[11, 1])),
                None,
            ),
            Fed::Recorded
        );
        assert!(
            d.all && !d.rebuild,
            "SET NULL on update must mark the whole view: {d:?}"
        );
        assert_eq!(d.tally.cascade_gaps, 1);
        // The feed site, a parent DELETE under SET DEFAULT: the children are set to NULL rather
        // than deleted, so they are gone from the cache without a key to name them by.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        kept(&p, &mut d);
        assert_eq!(
            feed_cascade_with_image(&p, notes, &mut d, Some(&full_row(&[10, 1])), None, None),
            Fed::Recorded
        );
        assert!(
            d.all && !d.rebuild,
            "SET DEFAULT on delete must mark the whole view: {d:?}"
        );
        // The drain site: the same vanishings re-applied to the installed cache, with a child
        // kept under the old key and with none (the all-vanished arm of the two it takes).
        for (what, keep) in [
            ("a child kept under the old key", true),
            ("none kept", false),
        ] {
            let mut d = ViewDirty::for_aliases(p.aliases.len());
            if keep {
                kept(&p, &mut d);
            } else {
                d.cache.gap = true;
            }
            drain(
                &p,
                &mut d,
                vec![cascade::Logged::Parent {
                    route: notes,
                    old: fk10.clone(),
                    new: Some(nulls.clone()),
                }],
            );
            assert!(
                d.all && !d.rebuild,
                "drain, {what}: SET NULL must mark the whole view: {d:?}"
            );
        }
    }

    /// The same mark is one decision over the WHOLE cascade key, and it must not fire where the
    /// children are still nameable. On the two-column route (`ent`.`id` + `ver`): an all-NULL
    /// new FK marks the view, a partly-NULL one does not (`children_vanish` is `all(is_null)`,
    /// not `any`: a partly-NULL key still names its rows), and a CASCADE key update whose
    /// children the seed already moved under the new key must not cost the whole-view refresh
    /// the fix's comment says this arm cannot reach.
    #[test]
    fn gap_mark_follows_the_whole_composite_cascade_key() {
        let p = gap_plan();
        let subs = gap_route(&p, "subs", 2);
        // An all-NULL new FK: gone from both columns of the key, so no lookup names what they
        // left behind.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_map_with_image(
                &p,
                subs,
                &mut d,
                None,
                Some(&full_row(&[1, 10, 2, 5])),
                None
            ),
            Fed::Skipped
        );
        d.cache.gap = true;
        assert_eq!(
            feed_cascade_with_image(
                &p,
                subs,
                &mut d,
                Some(&full_row(&[10, 2])),
                Some(&null_row(&[None, None])),
                None,
            ),
            Fed::Recorded
        );
        assert!(
            d.all && !d.rebuild && d.tally.cascade_short_images == 0,
            "an all-NULL composite key must mark the view, from the vanishing FK and not from \
             an unreadable image: {d:?}"
        );
        // A partly-NULL new FK: the children are still under a nameable key, so the marks on the
        // kept rows heal them and the whole view must NOT be refreshed.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_map_with_image(
                &p,
                subs,
                &mut d,
                None,
                Some(&full_row(&[1, 10, 2, 5])),
                None
            ),
            Fed::Skipped
        );
        d.cache.gap = true;
        assert_eq!(
            feed_cascade_with_image(
                &p,
                subs,
                &mut d,
                Some(&full_row(&[10, 2])),
                Some(&null_row(&[Some(11), None])),
                None,
            ),
            Fed::Recorded
        );
        assert!(
            !d.all && !d.rebuild && d.tally.cascade_short_images == 0,
            "a partly-NULL key still names its rows: {d:?}"
        );
        assert!(!d.is_empty(), "the kept rows are marked: {d:?}");
        // A CASCADE key update the seed already moved under the new key: the new-side read is
        // exact, so the arm that marks the whole view cannot be reached — the children did not
        // vanish, and refreshing the whole view for it would be a spurious cost.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_map_with_image(
                &p,
                subs,
                &mut d,
                None,
                Some(&full_row(&[1, 11, 2, 5])),
                None
            ),
            Fed::Skipped
        );
        d.cache.gap = true;
        assert_eq!(
            feed_cascade_with_image(
                &p,
                subs,
                &mut d,
                Some(&full_row(&[10, 2])),
                Some(&full_row(&[11, 2])),
                None,
            ),
            Fed::Recorded
        );
        assert!(
            !d.all && !d.rebuild,
            "a CASCADE key update must not mark the whole view: {d:?}"
        );
        assert!(!d.is_empty(), "the moved rows are marked: {d:?}");
        assert_eq!(d.tally.cascade_gaps, 1);
    }

    /// A `Spj` view over a single alias (one materialized row per child row) whose only FK is a
    /// projected column AND a leading prefix of the child's row key (so the naming read is index-
    /// served): the shape whose vanished cascade children the refresh can NAME from the materialized
    /// table (see [`CascadeRoute::name_cols`]). `ent` is a parent the view does not read; `notes`
    /// hangs under it on `eid` (a CASCADE delete), `eid` being the leading column of the primary
    /// key `(eid, seq)` and a projected column.
    pub(crate) fn name_plan() -> ViewPlan {
        use crate::catalog::Column;
        let int = |n: &str| Column::new(n, "int", "int unsigned", None, None, None, false);
        gate_plan(
            vec![int("eid"), int("seq"), int("val")],
            vec![0, 1],
            vec![0],
            "CREATE VIEW v AS SELECT eid, seq, val FROM notes",
        )
    }

    /// The nameable route: `Spj`, a map, and the projected FK `eid` gives its materialized column
    /// name — the fact the fix turns a gap-window `mark_all` into one bounded nameable read.
    pub(crate) fn name_route(p: &ViewPlan) -> usize {
        let ci = p
            .cascades
            .iter()
            .position(|c| c.child.1 == "notes")
            .unwrap_or_else(|| panic!("no notes route: {:?}", p.cascades));
        let c = &p.cascades[ci];
        assert!(
            matches!(p.mode, Mode::Spj)
                && c.map.is_some()
                && !c.traced
                && !c.derived
                && c.unit_from_parent.is_none(),
            "the fixture must be a mapped cascade of a select/join: {c:?} ({:?})",
            p.mode
        );
        assert_eq!(
            c.name_cols.as_deref(),
            Some(&["eid".to_string()][..]),
            "the projected FK `eid` names the route from the materialized table: {c:?}"
        );
        ci
    }

    /// Builds the `ent`/`notes` plan for the gate-branch tests: `notes` hangs under `ent` on
    /// `fk_child_cols` (a CASCADE delete), and the view is `view_sql` over the single alias `notes`.
    fn gate_plan(
        notes_cols: Vec<crate::catalog::Column>,
        notes_pk: Vec<usize>,
        fk_child_cols: Vec<usize>,
        view_sql: &str,
    ) -> ViewPlan {
        use std::sync::Arc;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, FkAction, ForeignKey, TableInfo};

        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>, cascades| {
            (
                ("db".to_string(), name.to_string()),
                Arc::new(TableInfo {
                    schema: "db".into(),
                    name: name.into(),
                    columns,
                    pk,
                    unique_keys: vec![],
                    cascades,
                    is_view: false,
                    view_bases: vec![],
                }),
            )
        };
        let int = |n: &str| Column::new(n, "int", "int unsigned", None, None, None, false);
        let tables: std::collections::HashMap<_, _> = [
            table("ent", vec![int("id"), int("ver")], vec![0], vec![]),
            table(
                "notes",
                notes_cols,
                notes_pk,
                vec![ForeignKey {
                    parent: ("db".into(), "ent".into()),
                    child_cols: fk_child_cols,
                    parent_cols: vec!["id".to_string()],
                    on_delete: FkAction::Cascade,
                    on_update: FkAction::Cascade,
                }],
            ),
        ]
        .into_iter()
        .collect();
        plan(&parse_definition(view_sql).unwrap(), "db", &tables).unwrap()
    }

    fn notes_route_name_cols(p: &ViewPlan) -> Option<Vec<String>> {
        p.cascades
            .iter()
            .find(|c| c.child.1 == "notes")
            .unwrap_or_else(|| panic!("no notes route: {:?}", p.cascades))
            .name_cols
            .clone()
    }

    /// Gate branch: the single-alias view does NOT project the FK column. `map_cols` would name it
    /// from a hidden unit column only, and the gate requires it as a projected bare column — so the
    /// route keeps `mark_all` (`name_cols` stays `None`). Over-invalidating never risks correctness,
    /// but naming from a column the read cannot reach is not done.
    #[test]
    fn single_alias_view_omitting_the_fk_is_not_nameable() {
        use crate::catalog::Column;
        let int = |n: &str| Column::new(n, "int", "int unsigned", None, None, None, false);
        let p = gate_plan(
            vec![int("eid"), int("seq"), int("val")],
            vec![0, 1],
            vec![0],
            "CREATE VIEW v AS SELECT seq, val FROM notes",
        );
        assert!(
            notes_route_name_cols(&p).is_none(),
            "a view that omits the FK column is not nameable: {:?}",
            p.cascades
        );
    }

    /// Gate branch: the FK column is projected but is NOT a leading prefix of the child's row key
    /// (`map.key`). Here the primary key is `(seq, eid)` so `eid` is the SECOND key column: the
    /// bounded read `WHERE eid = old` would be an unindexed full scan of the materialized table
    /// (the target indexes only the row-key leading prefix `_lv_row`/PRIMARY), costing more than the
    /// whole-view refresh — so the route keeps `mark_all`.
    #[test]
    fn non_indexed_fk_column_is_not_nameable() {
        use crate::catalog::Column;
        let int = |n: &str| Column::new(n, "int", "int unsigned", None, None, None, false);
        // Primary key (seq, eid): `seq` is the leading key column, the FK `eid` is not a prefix.
        let p = gate_plan(
            vec![int("seq"), int("eid"), int("val")],
            vec![0, 1],
            vec![1],
            "CREATE VIEW v AS SELECT seq, eid, val FROM notes",
        );
        let c = p.cascades.iter().find(|c| c.child.1 == "notes").unwrap();
        assert!(
            c.map.is_some(),
            "still a mapped cascade (a map route is required to name)"
        );
        assert!(
            c.name_cols.is_none(),
            "an FK that is not a leading prefix of the row key would scan unindexed: {c:?}"
        );
    }

    /// Gate branch: the FK column is projected under an `AS` alias (`eid AS fk`). It is still one
    /// bare column of the single alias, so the route stays nameable — and `name_cols` must carry the
    /// name the MATERIALIZED table gives the column (the alias `fk`), not the source column name, so
    /// the bounded read filters the column the target actually has.
    #[test]
    fn aliased_fk_column_is_nameable_under_its_output_name() {
        use crate::catalog::Column;
        let int = |n: &str| Column::new(n, "int", "int unsigned", None, None, None, false);
        let p = gate_plan(
            vec![int("eid"), int("seq"), int("val")],
            vec![0, 1],
            vec![0],
            "CREATE VIEW v AS SELECT eid AS fk, seq, val FROM notes",
        );
        assert_eq!(
            notes_route_name_cols(&p).as_deref(),
            Some(&["fk".to_string()][..]),
            "the read names the materialized column by its alias, not the source FK name"
        );
    }

    /// Gate branch, positive: the FK reaches the projection through a PASSTHROUGH CTE (a plain
    /// projection, no grouping). The analyzer flattens such a CTE into the same `Spj` select/join,
    /// so a materialized row is still one child row and the FK is still a bare leading row-key
    /// column — the route stays nameable, `name_cols == Some(["eid"])`. The gate keys on the
    /// flattened projection + row key, not on the SQL text, so a renaming wrapper does not defeat it.
    #[test]
    fn fk_through_a_passthrough_cte_is_nameable() {
        use crate::catalog::Column;
        let int = |n: &str| Column::new(n, "int", "int unsigned", None, None, None, false);
        let p = gate_plan(
            vec![int("eid"), int("seq"), int("val")],
            vec![0, 1],
            vec![0],
            "CREATE VIEW v AS WITH t AS (SELECT eid, seq, val FROM notes) \
             SELECT eid, seq, val FROM t",
        );
        assert!(
            matches!(p.mode, Mode::Spj),
            "a passthrough CTE flattens to a select/join: mode={:?}",
            p.mode
        );
        assert_eq!(
            notes_route_name_cols(&p).as_deref(),
            Some(&["eid".to_string()][..]),
            "the flattened CTE still carries the FK as a bare leading row-key column"
        );
    }

    /// Gate branch: the CTE GROUPs, so the view is not a `Spj` select/join (one materialized row is
    /// no longer one child row), so there is nothing per-child to name: `name_cols` stays `None` and
    /// the window keeps its whole-view refresh.
    #[test]
    fn grouped_cte_is_not_nameable() {
        use crate::catalog::Column;
        let int = |n: &str| Column::new(n, "int", "int unsigned", None, None, None, false);
        let p = gate_plan(
            vec![int("eid"), int("seq"), int("val")],
            vec![0, 1],
            vec![0],
            "CREATE VIEW v AS WITH t AS (SELECT eid, COUNT(*) AS n FROM notes GROUP BY eid) \
             SELECT eid, n FROM t",
        );
        assert!(
            !matches!(p.mode, Mode::Spj) && p.cascades.iter().all(|c| c.name_cols.is_none()),
            "a grouping CTE is not a `Spj` select/join, so it has no nameable map route: \
             mode={:?} cascades={:?}",
            p.mode,
            p.cascades
        );
    }

    /// Issue #408, the mechanism: in a gap window a parent delete whose CASCADE children the cache
    /// never held no longer refreshes the whole view when the route can name them — every `mark_all`
    /// arm (feed site, both shapes; drain site, both shapes) records a pending (route, old key)
    /// for the refresh to resolve with one bounded read instead. The kept child is still marked
    /// incrementally; nothing is lost.
    #[test]
    fn gap_window_names_the_children_from_the_target_when_the_fk_is_carried() {
        let p = name_plan();
        let ci = name_route(&p);
        // Arm 1 (all vanished): no kept row under the deleted parent; the route's cache stays
        // alive through a child under another FK, so `mark_all` used to be the only recourse.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_map_with_image(&p, ci, &mut d, None, Some(&full_row(&[7, 99, 5])), None),
            Fed::Skipped,
            "a child under a different FK keeps the route cached without naming the deleted parent"
        );
        d.cache.gap = true;
        assert_eq!(
            feed_cascade_with_image(&p, ci, &mut d, Some(&full_row(&[10, 1])), None, None),
            Fed::Recorded
        );
        assert!(
            !d.all && !d.rebuild,
            "a nameable route must not refresh the whole view: {d:?}"
        );
        assert_eq!(
            d.name_pending.len(),
            1,
            "the vanished children are named once: {d:?}"
        );
        let (route, old) = d.name_pending.iter().next().expect("one pending name");
        assert_eq!(*route, ci);
        assert_eq!(old.len(), 1, "one FK column: {d:?}");
        assert!(!old[0].is_null(), "the parent's old key, not a NULL: {d:?}");
        assert_eq!(d.tally.cascade_gaps, 1);
        // Arm 2 (partial cache): a kept child under the old key is marked directly AND the whole
        // set is named for the vanished ones — no whole-view refresh either way.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_map_with_image(&p, ci, &mut d, None, Some(&full_row(&[10, 1, 5])), None),
            Fed::Skipped
        );
        d.cache.gap = true;
        assert_eq!(
            feed_cascade_with_image(&p, ci, &mut d, Some(&full_row(&[10, 1])), None, None),
            Fed::Recorded
        );
        assert!(
            !d.all && !d.rebuild,
            "a nameable route must not refresh the whole view: {d:?}"
        );
        assert_eq!(
            d.name_pending.len(),
            1,
            "the vanished children are named once: {d:?}"
        );
        assert!(
            !d.units.is_empty(),
            "the kept child is still marked incrementally: {d:?}"
        );
        // The drain site, with and without a child kept under the old key.
        for (what, keep) in [
            ("a child kept under the old key", true),
            ("none kept", false),
        ] {
            let mut d = ViewDirty::for_aliases(p.aliases.len());
            if keep {
                assert_eq!(
                    feed_map_with_image(&p, ci, &mut d, None, Some(&full_row(&[10, 1, 5])), None),
                    Fed::Skipped
                );
            }
            d.cache.gap = true;
            drain(
                &p,
                &mut d,
                vec![cascade::Logged::Parent {
                    route: ci,
                    old: vec![Datum::Int(10)].into(),
                    new: None,
                }],
            );
            assert!(
                !d.all && !d.rebuild,
                "drain, {what}: a nameable route must not refresh the whole view: {d:?}"
            );
            assert_eq!(
                d.name_pending.len(),
                1,
                "drain, {what}: the vanished children are named once: {d:?}"
            );
        }
    }

    /// The budget latch's arm on a route that CAN name (`name_cols` set): the bounded read of the
    /// materialized table is a complete answer only for the children that are GONE. A CASCADE key
    /// update moves them onto units the target has never seen, and a read of the target under the
    /// OLD key cannot name a row that is not in it yet — the map normally answers the new side, and
    /// a latched route is exactly the map that may not vouch for its rows. So the move pays the
    /// in-place whole-view refresh, which reads both sides, and the delete keeps the cheap arm.
    /// (The chaos scenario's fifth view, `w_items_only`, lost the moved rows in this shape — its
    /// rows were missing after `UPDATE entities SET id = 40` — before the arm asked `new`.)
    #[test]
    fn a_key_move_on_a_budget_gapped_nameable_route_pays_the_refresh_not_the_naming_read() {
        let p = name_plan();
        let ci = name_route(&p);
        assert!(
            p.cascades[ci].name_cols.is_some(),
            "the route is nameable: this is the arm that would otherwise name it"
        );
        assert_eq!(
            p.cascades[ci].on_update,
            FkAction::Cascade,
            "the test moves the parent's key, which only a CASCADE update carries into the children"
        );
        let _guard = CascadeBudgetGuard::unbounded();
        // A CASCADE key update: the parent's id goes 10 -> 11, so the map's `new` is `Some([11])`.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        note_cascade_over_budget(&mut d, ci);
        assert!(
            d.cascade_budget_gap[ci],
            "the route is a permanent budget gap"
        );
        let ev = d.cascade_budget_events;
        assert_eq!(
            feed_cascade_with_image(
                &p,
                ci,
                &mut d,
                Some(&full_row(&[10, 1])),
                Some(&full_row(&[11, 1])),
                None,
            ),
            Fed::Recorded
        );
        assert!(
            d.name_pending.is_empty(),
            "naming a MOVE reads the target for rows it cannot have: {d:?}"
        );
        assert_eq!(
            d.gap_mark_all, 1,
            "the whole-view refresh stood, once, for the move: {d:?}"
        );
        assert!(d.all, "and the answer is the in-place read (`all`): {d:?}");
        assert!(
            !d.rebuild,
            "a refresh, never a rebuild (the owner rule): {d:?}"
        );
        assert_eq!(
            d.cascade_budget_events,
            ev + 1,
            "the decision is counted, whichever arm answered it"
        );
        // The same route, the same latch, a CASCADE DELETE: the children are gone from the source
        // (the server deleted them) and from the target, so the target's own rows under the old key
        // ARE the whole answer, and the cheap arm still runs where it is complete.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        note_cascade_over_budget(&mut d, ci);
        assert_eq!(
            feed_cascade_with_image(&p, ci, &mut d, Some(&full_row(&[10, 1])), None, None),
            Fed::Recorded
        );
        assert_eq!(
            d.name_pending.len(),
            1,
            "the vanished children are named by the bounded read: {d:?}"
        );
        assert_eq!(
            d.gap_mark_all, 0,
            "and the expensive arm stayed out of it: {d:?}"
        );
        assert!(!d.all, "no whole-view read for a delete: {d:?}");
    }

    /// The replay path's copy of that arm, which the review found had drifted from it: it asked
    /// `name_cols.is_some()` alone, so a REPLAYED key move or SET NULL paid the naming read the live
    /// arm refuses and left the view short of the moved rows. Same three shapes, driven through
    /// [`drain`] on a route latched as a budget gap. This arm is the one a version answers every key
    /// move in its seeding log with, and R-8 made it the common case: a refused install latches
    /// EVERY route immediately before this replay (`src/engine/build.rs`). The cache is left empty on
    /// purpose — with no bucket under `old`, `cache_parent` returns `None`, the marks arms stay out
    /// of it, and what is observed is this arm's decision alone.
    #[test]
    fn drain_replays_a_parent_change_on_a_budget_gapped_nameable_route_the_same_way() {
        let p = name_plan();
        let ci = name_route(&p);
        assert!(
            p.cascades[ci].name_cols.is_some(),
            "the route is nameable: this is the arm that would otherwise name it"
        );
        let _guard = CascadeBudgetGuard::unbounded();

        // A CASCADE key update (the log's `new` is the parent's new key) and a SET NULL / SET
        // DEFAULT (its `new` is all NULLs): both MOVE the children onto units the target has never
        // seen, so the bounded read cannot be the whole answer and the refresh must stand.
        let moves: [(&str, Option<Key>); 2] = [
            ("a CASCADE key update", Some(vec![Datum::Int(11)].into())),
            ("a SET NULL", Some(vec![Datum::Null].into())),
        ];
        for (what, new) in moves {
            let mut d = ViewDirty::for_aliases(p.aliases.len());
            note_cascade_over_budget(&mut d, ci);
            let ev = d.cascade_budget_events;
            drain(
                &p,
                &mut d,
                vec![cascade::Logged::Parent {
                    route: ci,
                    old: vec![Datum::Int(10)].into(),
                    new,
                }],
            );
            assert!(
                d.name_pending.is_empty(),
                "drain, {what}: naming a MOVE reads the target for rows it cannot have: {d:?}"
            );
            assert!(
                d.all && !d.rebuild,
                "drain, {what}: the in-place whole-view refresh answers it — a refresh, never a \
                 rebuild (the owner rule): {d:?}"
            );
            assert_eq!(
                d.gap_mark_all, 1,
                "drain, {what}: exactly one whole-view read stood for the window: {d:?}"
            );
            assert_eq!(
                d.cascade_budget_events,
                ev + 1,
                "drain, {what}: the decision is counted, whichever arm answered it"
            );
        }

        // A CASCADE delete: the children are gone from the source (the server deleted them) and from
        // the target, so the target's own rows under the old key ARE the whole answer, and the cheap
        // arm still runs where it is complete.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        note_cascade_over_budget(&mut d, ci);
        let ev = d.cascade_budget_events;
        drain(
            &p,
            &mut d,
            vec![cascade::Logged::Parent {
                route: ci,
                old: vec![Datum::Int(10)].into(),
                new: None,
            }],
        );
        assert_eq!(
            d.name_pending.len(),
            1,
            "drain, a delete: the vanished children are named by the bounded read: {d:?}"
        );
        let (route, old) = d.name_pending.iter().next().expect("one pending name");
        assert_eq!(*route, ci, "the latched route answers for itself: {d:?}");
        assert_eq!(old.len(), 1, "one FK column: {d:?}");
        assert!(
            !d.all,
            "drain, a delete: no whole-view read where the bounded one is complete: {d:?}"
        );
        assert_eq!(
            d.cascade_budget_events,
            ev + 1,
            "drain, a delete: the decision is counted, as the live arm counts it"
        );
    }

    /// A cascade child grouped BY its FK (the `wc_notes_by_set` shape: `sets_notes` under a
    /// `SET NULL` parent, `GROUP BY set_id`) is a UNIT route, not a map route — the group key IS
    /// the FK, so `unit_from_parent` is `Some` and the parent's change marks the old and NULL
    /// groups directly (see `feed_cascade_with_image`). It therefore never reaches `feed_mapped_cascade` or
    /// the nameable read; the fix's `map.is_some()` gate leaves it alone. This pins why the gate
    /// does not need to cover it, and that a grouped view is never nameable.
    #[test]
    fn cascade_child_grouped_by_its_fk_is_a_unit_route_not_a_map() {
        use std::sync::Arc;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, FkAction, ForeignKey, TableInfo};

        let int = |n: &str| Column::new(n, "int", "int", None, None, None, false);
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>, cascades| {
            (
                ("db".to_string(), name.to_string()),
                Arc::new(TableInfo {
                    schema: "db".into(),
                    name: name.into(),
                    columns,
                    pk,
                    unique_keys: vec![],
                    cascades,
                    is_view: false,
                    view_bases: vec![],
                }),
            )
        };
        let tables: std::collections::HashMap<_, _> = [
            table("sets", vec![int("id")], vec![0], vec![]),
            table(
                "sets_notes",
                vec![int("id"), int("set_id"), Column::simple("body", "varchar")],
                vec![0],
                vec![ForeignKey {
                    parent: ("db".into(), "sets".into()),
                    child_cols: vec![1],
                    parent_cols: vec!["id".to_string()],
                    on_delete: FkAction::SetNull,
                    on_update: FkAction::Restrict,
                }],
            ),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition("CREATE VIEW wc_notes_by_set AS SELECT set_id, COUNT(*) AS n FROM sets_notes GROUP BY set_id")
                .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let ci = p
            .cascades
            .iter()
            .position(|c| c.child.1 == "sets_notes")
            .expect("a route from sets to sets_notes");
        let c = &p.cascades[ci];
        assert!(
            c.unit_from_parent.is_some() && c.map.is_none() && c.name_cols.is_none(),
            "a child grouped by its FK is a unit route, never a map route and never nameable: {c:?}"
        );
    }

    /// The other half of #408: where the FK is NOT carried in a materialized column (a grouped
    /// view), the plan fact is false and the gap window KEEPS its whole-view refresh — the fix must
    /// not under-name (which would silently leave stale rows), only avoid the refresh where naming
    /// is complete.
    #[test]
    fn gap_window_keeps_mark_all_when_the_fk_is_not_carried() {
        let p = gap_plan();
        let notes = gap_route(&p, "notes", 1);
        assert!(
            p.cascades[notes].name_cols.is_none(),
            "a grouped view carries no nameable FK column: {:?}",
            p.cascades[notes]
        );
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_map_with_image(&p, notes, &mut d, None, Some(&full_row(&[1, 10, 5])), None),
            Fed::Skipped
        );
        d.cache.gap = true;
        assert_eq!(
            feed_cascade_with_image(
                &p,
                notes,
                &mut d,
                Some(&full_row(&[10, 1])),
                Some(&full_row(&[11, 1])),
                None,
            ),
            Fed::Recorded
        );
        assert!(
            d.all && !d.rebuild,
            "a non-nameable route keeps mark_all: {d:?}"
        );
        assert!(
            d.name_pending.is_empty(),
            "a non-nameable route records nothing to name from the target: {d:?}"
        );
    }

    /// A row image of INTEGER slots, all NOT NULL: the shape the layout probes of
    /// C-01 (#7) measure on the server.
    fn image_slots(slots: &[i64]) -> BinlogRow {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        let cols: Arc<[mysql_async::Column]> = (0..slots.len())
            .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG))
            .collect();
        BinlogRow::new(
            slots
                .iter()
                .map(|v| Some(BinlogValue::Value(mysql_async::Value::Int(*v))))
                .collect(),
            cols,
        )
    }

    /// A table of INTEGER columns with column `gen` STORED generated (a VIRTUAL column
    /// is the same shape with `stored: false`): the catalog shape a base-only image
    /// (MariaDB 13.0.2, 11.4.13) leaves out.
    fn generated_table(names: &[&str], gen: usize) -> crate::catalog::TableInfo {
        use crate::catalog::{Column, Generated};
        let mut columns = names
            .iter()
            .map(|n| Column::simple(n, "int"))
            .collect::<Vec<_>>();
        columns[gen].generated = Some(Generated {
            expr: format!("(`{}` + 1)", names[gen - 1]),
            stored: false,
            deps: None,
        });
        crate::catalog::TableInfo {
            schema: "db".into(),
            name: "t".into(),
            columns,
            pk: vec![0],
            unique_keys: vec![],
            cascades: vec![],
            is_view: false,
            view_bases: vec![],
        }
    }

    fn slot_value(
        row: &BinlogRow,
        image: Option<&ImageMap>,
        c: usize,
    ) -> Option<mysql_async::Value> {
        // The same read the feeds make ([`slot_of`], the one place a layout is consulted): the
        // value of the slot this layout holds column `c` in, or nothing when it has no slot.
        slot_of(image, c)
            .and_then(|s| row.as_ref(s))
            .and_then(|v| match v {
                BinlogValue::Value(v) => Some(v.clone()),
                _ => None,
            })
    }

    /// C-01 (#7), the acceptance case: a real column after a VIRTUAL one reads its own
    /// value through the map. The catalog is (id, name, g VIRTUAL, base, extra) and the
    /// image carries (id, name, base, extra): the positional read finds `extra` where
    /// `base` lives, the mapped read finds `base`.
    #[test]
    fn value_at_reads_through_the_image_map() {
        use mysql_async::Value;
        let t = generated_table(&["id", "name", "g", "base", "extra"], 2);
        assert_eq!(t.columns.len(), 5);
        // A base-only UPDATE/DELETE image (MariaDB 13.0.2, 11.4.13): id, name, base, extra.
        let row = image_slots(&[1, 9, 42, 7]);
        let map = ImageMap::new(vec![0, 1, 3, 4]);

        assert_eq!(
            Some(Value::Int(42)),
            slot_value(&row, Some(&map), 3),
            "base column after a VIRTUAL reads its own value, not the neighbor's"
        );
        assert_eq!(
            Some(Value::Int(7)),
            slot_value(&row, Some(&map), 4),
            "the last column keeps its own value too"
        );
        assert_eq!(
            None,
            slot_value(&row, Some(&map), 2),
            "the VIRTUAL column is in no image: nothing is read for it"
        );
        // Without the map the same read is the neighbour's value or nothing at all:
        // that is C-01 (#7).
        assert_eq!(
            Some(Value::Int(7)),
            slot_value(&row, None, 3),
            "unmapped, the positional read is one slot off"
        );
        assert_eq!(
            None,
            slot_value(&row, None, 4),
            "and past the end for the column after it"
        );
        assert_eq!(t.columns[3].name, "base");
    }

    /// A column the layout leaves out of the image could have changed without the change
    /// being visible, so under a map its absence counts as changed (C-01, #7).
    #[test]
    fn a_column_the_image_omits_counts_as_changed() {
        let a = image_slots(&[1, 9, 42, 7]);
        let b = image_slots(&[1, 9, 42, 7]);
        let map = ImageMap::new(vec![0, 1, 3, 4]);
        // Catalog column 2 (the VIRTUAL one) is in no image of this layout.
        let reads_it = [true, true, true, true, true];
        let skips_it = [true, true, false, true, true];
        assert!(
            !changed_mapped(&b, &a, &skips_it, None, None),
            "an identical pair is unchanged when nothing hidden is read"
        );
        assert!(
            !changed_mapped(&b, &a, &skips_it, Some(&map), None),
            "the omitted column is not read: its absence changes nothing"
        );
        assert!(
            !changed_mapped(&b, &a, &reads_it, None, None),
            "unmapped, every column is visible: an identical pair is unchanged"
        );
        assert!(
            changed_mapped(&b, &a, &reads_it, Some(&map), None),
            "catalog column 2 is in no image: it could have changed"
        );
        let full = ImageMap::new(vec![0, 1, 2, 3, 4]);
        assert!(
            !changed_mapped(&b, &a, &reads_it, Some(&full), None),
            "a layout carrying every column compares like the positional one"
        );
        let moved = image_slots(&[1, 9, 43, 7]);
        assert!(
            changed_mapped(&b, &moved, &skips_it, Some(&map), None),
            "a visible change is still a change"
        );
    }

    /// R3 of r3c: a STORED column the layout leaves out is compared through its base columns
    /// when they all have slots — exact (equal bases store equal values), with no derivation —
    /// so an UPDATE of a column nothing reads costs the view nothing. A STORED column whose
    /// expression reads another generated column, or one with unknown deps, still counts as
    /// changed (it could have changed unseen).
    #[test]
    fn a_stored_column_the_image_omits_is_compared_through_its_base_columns() {
        use crate::catalog::{Column, Generated, TableInfo};
        let gen = |n: &str, stored: bool, deps: Option<Vec<usize>>| {
            let mut c = Column::simple(n, "int");
            c.generated = Some(Generated {
                expr: "(`a` + 2)".into(),
                stored,
                deps,
            });
            c
        };
        // (id, a, g VIRTUAL, s STORED (a), x, s2 STORED (s), su STORED (unknown deps))
        let t = TableInfo {
            schema: "db".into(),
            name: "t".into(),
            columns: vec![
                Column::simple("id", "int"),
                Column::simple("a", "int"),
                gen("g", false, Some(vec![1])),
                gen("s", true, Some(vec![1])),
                Column::simple("x", "int"),
                gen("s2", true, Some(vec![3])),
                gen("su", true, None),
            ],
            pk: vec![0],
            unique_keys: vec![],
            cascades: vec![],
            is_view: false,
            view_bases: vec![],
        };
        // The base-only layout: id, a, x.
        let map = ImageMap::new(vec![0, 1, 4]);
        let img = |a, x| image_slots(&[1, a, x]);
        let reads = |c: usize| {
            let mut m = [false; 7];
            m[c] = true;
            m
        };
        let s = reads(3);
        assert!(
            !changed_mapped(&img(3, 10), &img(3, 11), &s, Some(&map), Some(&t)),
            "only `x` changed: `s` = a + 2 kept its value"
        );
        assert!(
            changed_mapped(&img(3, 10), &img(4, 10), &s, Some(&map), Some(&t)),
            "`a` changed: `s` may have"
        );
        assert!(
            changed_mapped(&img(3, 10), &img(3, 11), &s, Some(&map), None),
            "without the table nothing names its base: counted as changed"
        );
        for c in [5, 6, 2] {
            assert!(
                changed_mapped(&img(3, 10), &img(3, 11), &reads(c), Some(&map), Some(&t)),
                "`{}` is not computable from the slots: counted as changed",
                t.columns[c].name
            );
        }
    }

    /// Constant filters are compared at the slots the image really uses (C-01, #7). A
    /// row that is not a full image passes, as [`ConstFilter::passes`] does.
    #[test]
    fn const_filters_read_mapped_slots() {
        use crate::datum::Datum;
        let t = generated_table(&["id", "a", "b", "c", "k"], 2);
        let filters = [ConstFilter {
            col: 4,
            values: vec![Datum::Int(42)],
        }];
        // A full-width image whose slots the map reorders: catalog 4 lives in slot 3.
        let row = image_slots(&[1, 5, 6, 42, 9]);
        let map = ImageMap::new(vec![0, 1, 2, 4, 3]);
        assert!(
            const_passes(&filters, &row, &t, Some(&map)),
            "slot 3 holds the filtered column"
        );
        assert!(
            !const_passes(&filters, &row, &t, None),
            "unmapped, the same read finds 9 and drops the row"
        );
        let partial = image_slots(&[1, 5, 42, 9]);
        assert!(
            const_passes(&filters, &partial, &t, Some(&map)),
            "an image that is not the whole catalog passes, as before"
        );
    }

    /// The map route of the #321 regressions (`pinned::reg_cascade_*`): `ent` is the parent of
    /// a map into `links` and no alias of the view, so only the map knows what a parent change
    /// moves. The view groups by `pos` too, so the map stores it (a unit column; an aggregated
    /// one would not be: `MapPlan::cols`), as the regression's view stores its JSON column.
    /// `ent` carries a STORED generated column after its key, the shape a base-only layout (MariaDB 13.0.2, 11.4.13) logs out
    /// of UPDATE/DELETE images. Returns the plan and the map's cascade.
    fn links_map_plan() -> (ViewPlan, usize) {
        use std::sync::Arc;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, FkAction, ForeignKey, Generated, TableInfo};

        let col = |n: &str| Column::new(n, "int", "int unsigned", None, None, None, false);
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>, cascades| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns,
                pk,
                unique_keys: vec![],
                cascades,
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        let mut s = col("s");
        s.generated = Some(Generated {
            expr: "(`eid` + 1)".into(),
            stored: true,
            deps: Some(vec![0]),
        });
        let tables: std::collections::HashMap<_, _> = [
            table("ent", vec![col("eid"), s], vec![0], vec![]),
            table(
                "links",
                vec![col("gid"), col("eid"), col("pos")],
                vec![0, 1],
                vec![ForeignKey {
                    parent: ("db".into(), "ent".into()),
                    child_cols: vec![1],
                    parent_cols: vec!["eid".into()],
                    on_delete: FkAction::Cascade,
                    on_update: FkAction::Cascade,
                }],
            ),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition(
                "CREATE VIEW v AS SELECT l.gid, l.pos, COUNT(*) AS n FROM links l \
                 GROUP BY l.gid, l.pos",
            )
            .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let ci = p
            .cascades
            .iter()
            .position(|c| c.child.1 == "links")
            .unwrap();
        assert!(
            p.cascades[ci]
                .map
                .as_ref()
                .is_some_and(|m| m.cols.contains(&2)),
            "a map route storing `pos`: {:?}",
            p.cascades[ci]
        );
        (p, ci)
    }

    fn values_row(vals: Vec<BinlogValue<'static>>) -> BinlogRow {
        use std::sync::Arc;

        use mysql_async::consts::ColumnType;
        let cols: Arc<[mysql_async::Column]> = (0..vals.len())
            .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONG))
            .collect();
        BinlogRow::new(vals.into_iter().map(Some).collect(), cols)
    }

    /// #321 x #7: a child row the map cannot read at a column it stores — a partial JSON diff,
    /// whose value is not in the event — costs the counted short image, the map's distrust and
    /// the streamed rebuild, and never replaces the row the map holds, on EVERY layout. The
    /// reader once handed a MySQL-family table the identity map, and under a map the row was
    /// filed with that column unread and nothing charged (`pinned::reg_cascade_partial_child_json`,
    /// red on mysql97 / mysql2610 / percona97: the server logs the cascaded child changes itself
    /// there, so no `expand` ever looked at the row's `complete`).
    #[test]
    fn a_child_row_the_map_cannot_read_is_charged_on_every_layout() {
        use mysql_async::Value;
        let (p, ci) = links_map_plan();
        let int = |v: i64| BinlogValue::Value(Value::Int(v));
        let full = values_row(vec![int(1), int(5), int(10)]);
        // The variant is what the rule reads; which column type carries it does not matter.
        let diff = values_row(vec![int(1), int(5), BinlogValue::JsonDiff(Vec::new())]);
        let fk: Key = vec![Datum::Int(5)].into();
        // `None`: what the reader hands a table it never compacts; the identity map: what it
        // handed a MySQL-family table before.
        let identity = ImageMap::new(vec![0, 1, 2]);
        for image in [None, Some(&identity)] {
            let mut d = ViewDirty::for_aliases(p.aliases.len());
            feed_map_with_image(&p, ci, &mut d, None, Some(&full), image);
            assert_eq!(
                d.cache.under(ci, &fk).len(),
                1,
                "{image:?}: the row is kept"
            );
            assert_eq!(
                feed_map_with_image(&p, ci, &mut d, Some(&full), Some(&diff), image),
                Fed::Recorded,
                "{image:?}: an unreadable row is recorded, never skipped"
            );
            assert!(
                d.rebuild && d.cache.distrust && d.tally.cascade_short_images == 1,
                "{image:?}: the counted short image, the distrust and the rebuild: {d:?}"
            );
            let kept = d.cache.under(ci, &fk);
            assert!(
                kept.len() == 1 && kept[0].complete,
                "{image:?}: the map still holds the row it could read, not the diff's: {kept:?}"
            );
        }
    }

    /// C-01 (#7): a parent image the server compacted (a base-only layout, MariaDB 13.0.2 and 11.4.13, leaves the STORED `s`
    /// out of an UPDATE/DELETE image) is read through its map: the key has a slot, so the
    /// parent change is followed like any other — no short image counted, no distrust, no
    /// rebuild. Read by catalog positions (#321's `carries`), the same image cannot be told from
    /// a short one: a STORED column rules every shortening out, so EVERY parent change of such a
    /// table cost a counted rebuild.
    #[test]
    fn a_compacted_parent_image_is_read_through_its_map() {
        let (p, ci) = links_map_plan();
        let base_only = ImageMap::new(vec![0]);
        let parent = image_slots(&[5]);
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_cascade_with_image(&p, ci, &mut d, Some(&parent), None, Some(&base_only)),
            Fed::Skipped,
            "no kept child row under eid 5: nothing to move"
        );
        assert!(
            !d.rebuild && !d.cache.distrust && d.tally.cascade_short_images == 0,
            "read through the map: {d:?}"
        );
        // The same row with no map is a short image of the catalog: #321's answer, unchanged.
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        feed_cascade_with_image(&p, ci, &mut d, Some(&parent), None, None);
        assert!(d.rebuild && d.cache.distrust && d.tally.cascade_short_images == 1);
    }

    /// R4 (C-01, #7): tables whose generated columns sit BEFORE the columns the views read. `t`
    /// is `a`, the STORED `g`, a composite key `(k1, k2)`, a BIGINT UNSIGNED `big`, a DECIMAL
    /// `amount`, the STORED `s = a + 2` and the STORED `s2 = s + 1`; `u` is a plain partner. A
    /// base-only UPDATE/DELETE image of `t` (MariaDB 13.0.2 writes them) carries (a, k1, k2,
    /// big, amount), so every column after `g` sits one slot left of its catalog position, and
    /// `s` / `s2` are in no slot at all. Returns the plan of `def`.
    fn shifted_plan(def: &str) -> ViewPlan {
        use std::sync::Arc;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, Generated, TableInfo};

        let col = |n: &str, dt: &str, ct: &str| Column::new(n, dt, ct, None, None, None, false);
        let stored = |n: &str, expr: &str, deps: Vec<usize>| {
            let mut c = col(n, "int", "int");
            c.generated = Some(Generated {
                expr: expr.into(),
                stored: true,
                deps: Some(deps),
            });
            c
        };
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns,
                pk,
                unique_keys: vec![],
                cascades: vec![],
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        let tables: std::collections::HashMap<_, _> = [
            table(
                "t",
                vec![
                    col("a", "int", "int"),
                    stored("g", "(`a` * 2)", vec![0]),
                    col("k1", "int", "int"),
                    col("k2", "int", "int"),
                    col("big", "bigint", "bigint unsigned"),
                    col("amount", "decimal", "decimal(10,2)"),
                    stored("s", "(`a` + 2)", vec![0]),
                    stored("s2", "(`s` + 1)", vec![6]),
                ],
                vec![2, 3],
            ),
            table(
                "u",
                vec![col("id", "int", "int"), col("name", "int", "int")],
                vec![0],
            ),
        ]
        .into_iter()
        .collect();
        plan(&parse_definition(def).unwrap(), "db", &tables).unwrap()
    }

    /// The base-only layout of `shifted_plan`'s `t`: (a, k1, k2, big, amount).
    fn shifted_map() -> ImageMap {
        ImageMap::new(vec![0, 2, 3, 4, 5])
    }

    /// A base-only image of `t`: `big` as the binlog decodes a BIGINT UNSIGNED (the bits of an
    /// i64), `amount` as DECIMAL text.
    fn shifted_image(a: i64, k1: i64, k2: i64, big: u64, amount: &str) -> BinlogRow {
        use mysql_async::Value;
        values_row(vec![
            BinlogValue::Value(Value::Int(a)),
            BinlogValue::Value(Value::Int(k1)),
            BinlogValue::Value(Value::Int(k2)),
            BinlogValue::Value(Value::Int(big as i64)),
            BinlogValue::Value(Value::Bytes(amount.as_bytes().to_vec())),
        ])
    }

    /// R4: a composite unit positioned after a generated column is read at the slots the map
    /// gives; by catalog position the same image names `(k2, big)` instead.
    #[test]
    fn a_composite_unit_after_a_gap_is_read_through_the_map() {
        let p =
            shifted_plan("CREATE VIEW v AS SELECT k1, k2, COUNT(*) AS n FROM t GROUP BY k1, k2");
        assert_eq!(p.aliases[0].direct_unit.as_deref(), Some(&[2, 3][..]));
        let (b, a) = (
            shifted_image(3, 7, 8, 1, "1.00"),
            shifted_image(3, 7, 9, 1, "1.00"),
        );
        let key = |x: i64, y: i64| -> Key { vec![Datum::Int(x), Datum::Int(y)].into() };
        let mut d = ViewDirty::for_aliases(1);
        let map = shifted_map();
        feed_with_image(&p, 0, &mut d, Some(&b), Some(&a), Some(&map));
        assert!(
            d.units.len() == 2 && d.units.contains(&key(7, 8)) && d.units.contains(&key(7, 9)),
            "the old and the new key: {:?}",
            d.units
        );
        assert!(!d.all && !d.rebuild && d.derive.iter().all(KeySet::is_empty));
        let mut wrong = ViewDirty::for_aliases(1);
        feed_with_image(&p, 0, &mut wrong, Some(&b), Some(&a), None);
        assert!(
            !wrong.units.contains(&key(7, 8)) && !wrong.units.contains(&key(7, 9)),
            "by position the slots are one off: {:?}",
            wrong.units
        );
    }

    /// R4: a BIGINT UNSIGNED unit past the gap keeps its full range through the map (2^64 - 1
    /// and 2^63 arrive as the bits of a negative i64); by position the slot is `amount`'s.
    #[test]
    fn a_bigint_unsigned_unit_after_a_gap_is_read_through_the_map() {
        let p = shifted_plan("CREATE VIEW v AS SELECT big, COUNT(*) AS n FROM t GROUP BY big");
        assert_eq!(p.aliases[0].direct_unit.as_deref(), Some(&[4][..]));
        let (b, a) = (
            shifted_image(1, 1, 1, u64::MAX, "1.00"),
            shifted_image(1, 1, 1, 1 << 63, "1.00"),
        );
        let unit = |v: u64| -> Key { vec![Datum::uint(v)].into() };
        let mut d = ViewDirty::for_aliases(1);
        feed_with_image(&p, 0, &mut d, Some(&b), Some(&a), Some(&shifted_map()));
        assert!(
            d.units.len() == 2
                && d.units.contains(&unit(u64::MAX))
                && d.units.contains(&unit(1 << 63)),
            "{:?}",
            d.units
        );
        let mut wrong = ViewDirty::for_aliases(1);
        feed_with_image(&p, 0, &mut wrong, Some(&b), Some(&a), None);
        assert!(!wrong.units.contains(&unit(u64::MAX)), "{:?}", wrong.units);
    }

    /// R4: a DECIMAL unit, the last base column, is read through the map; by position its slot
    /// is past the end of the image (NULL).
    #[test]
    fn a_decimal_unit_after_a_gap_is_read_through_the_map() {
        let p =
            shifted_plan("CREATE VIEW v AS SELECT amount, COUNT(*) AS n FROM t GROUP BY amount");
        assert_eq!(p.aliases[0].direct_unit.as_deref(), Some(&[5][..]));
        let (b, a) = (
            shifted_image(1, 1, 1, 1, "12.50"),
            shifted_image(1, 1, 1, 1, "0.05"),
        );
        let unit = |v: &str| -> Key { vec![Datum::Bytes(v.as_bytes().to_vec())].into() };
        let mut d = ViewDirty::for_aliases(1);
        feed_with_image(&p, 0, &mut d, Some(&b), Some(&a), Some(&shifted_map()));
        assert!(
            d.units.len() == 2
                && d.units.contains(&unit("12.50"))
                && d.units.contains(&unit("0.05")),
            "{:?}",
            d.units
        );
        let mut wrong = ViewDirty::for_aliases(1);
        feed_with_image(&p, 0, &mut wrong, Some(&b), Some(&a), None);
        assert!(
            wrong.units.is_empty(),
            "by position the slot is past the image, so the change is not even seen: {:?}",
            wrong.units
        );
    }

    /// C-01 (#7), option 2: a STORED unit no slot holds (`GROUP BY s`, `s = a + 2`) is derived,
    /// never marked as the whole view. An UPDATE of `a` from 3 to 15 owes groups 5 and 17; the
    /// image names neither, but it carries `a` before and after, which is what is buffered. A
    /// DELETE buffers the old `a`. The refresh computes `s` from them with the column's own
    /// expression and conversion, one statement per chunk.
    #[test]
    fn a_stored_unit_the_image_leaves_out_is_derived_from_its_base_columns() {
        use mysql_async::Value;
        let p = shifted_plan("CREATE VIEW v AS SELECT s, COUNT(*) AS n FROM t GROUP BY s");
        assert_eq!(p.aliases[0].direct_unit.as_deref(), Some(&[6][..]));
        let map = shifted_map();
        let row = |a: i64| shifted_image(a, 1, 1, 1, "1.00");
        let base = |a: i64| -> Key { vec![Datum::Int(a)].into() };
        let mut d = ViewDirty::for_aliases(1);
        assert_eq!(
            feed_with_image(&p, 0, &mut d, Some(&row(3)), Some(&row(15)), Some(&map)),
            Fed::Recorded
        );
        assert!(
            !d.all && !d.rebuild && d.units.is_empty(),
            "keyed, no whole-view refresh: {d:?}"
        );
        assert_eq!(
            d.derive[0],
            [base(3), base(15)].into_iter().collect::<KeySet>()
        );
        assert_eq!(
            d.tally.images_marked, 2,
            "counted as images the refresh resolves"
        );
        let mut del = ViewDirty::for_aliases(1);
        feed_with_image(&p, 0, &mut del, Some(&row(3)), None, Some(&map));
        assert!(!del.all && !del.rebuild);
        assert_eq!(del.derive[0], [base(3)].into_iter().collect::<KeySet>());
        // An update that keeps `a` keeps `s`, the only column the view reads: compared through
        // `a` (r3c, R3), nothing changed — no derivation row, no unit, no refresh.
        let mut same = ViewDirty::for_aliases(1);
        let moved_key = shifted_image(3, 1, 2, 1, "1.00");
        assert_eq!(
            feed_with_image(
                &p,
                0,
                &mut same,
                Some(&row(3)),
                Some(&moved_key),
                Some(&map),
            ),
            Fed::Skipped
        );
        assert!(
            same.derive.iter().all(KeySet::is_empty)
                && same.units.is_empty()
                && !same.all
                && !same.rebuild,
            "{same:?}"
        );
        // The full-catalog INSERT image carries `s` itself and is read as before.
        let full = values_row(
            [3, 6, 1, 1, 1, 0, 5, 6]
                .into_iter()
                .map(|v| BinlogValue::Value(Value::Int(v)))
                .collect(),
        );
        let mut ins = ViewDirty::for_aliases(1);
        feed_with_image(&p, 0, &mut ins, None, Some(&full), None);
        assert!(ins.units.contains(&[Datum::Int(5)]) && ins.derive.iter().all(KeySet::is_empty));
        // What the refresh runs for the buffered rows.
        let t = &p.aliases[0].table;
        let dv = Derivation::of(t, &[6], p.family).unwrap();
        assert_eq!(dv.cols, vec![0]);
        let sql = dv.sql(2);
        let ph = t.columns[0].param.mysql();
        assert!(
            sql.starts_with("SELECT ")
                && sql.contains("`_lv_d`.`a` + 2")
                && sql.contains("AS SIGNED")
                && sql.ends_with(&format!(
                    " FROM (SELECT {ph} AS `a` UNION ALL SELECT {ph}) AS `_lv_d`"
                )),
            "{sql}"
        );
        let rows = [base(3), base(15)];
        assert_eq!(
            dv.params(t, rows.iter()),
            vec![Value::Int(3), Value::Int(15)]
        );
        // A composite target binds its base columns in catalog order within each row. R2 repeats
        // the one-key row too; derive_pending's set consumers make that duplicate harmless.
        let both = Derivation::of(t, &[6, 2], p.family).unwrap();
        assert_eq!(both.cols, vec![0, 2]);
        assert!(both.sql(1).ends_with(&format!(
            " FROM (SELECT {ph} AS `a`, {ph} AS `k1` UNION ALL SELECT {ph}, {ph}) AS `_lv_d`"
        )));
        let row: Key = vec![Datum::Int(3), Datum::Int(7)].into();
        assert_eq!(
            both.params(t, std::iter::once(&row)),
            vec![Value::Int(3), Value::Int(7), Value::Int(3), Value::Int(7)]
        );
        assert_eq!(derive_site(&p, 0).map(|s| s.2), Some(DeriveSink::Units));
    }

    /// R2: a one-key chunk must not leave a one-row derived table of parameters. The row and its
    /// bound values are repeated together.
    #[test]
    fn derivation_repeats_a_single_parameter_row() {
        use mysql_async::Value;

        let p = shifted_plan("CREATE VIEW v AS SELECT s, COUNT(*) AS n FROM t GROUP BY s");
        let t = &p.aliases[0].table;
        let dv = Derivation::of(t, &[6], p.family).unwrap();
        let ph = t.columns[0].param.mysql();
        let sql = dv.sql(1);
        assert!(
            sql.ends_with(&format!(
                " FROM (SELECT {ph} AS `a` UNION ALL SELECT {ph}) AS `_lv_d`"
            )),
            "{sql}"
        );
        let row: Key = vec![Datum::Int(3)].into();
        let params = dv.params(t, std::iter::once(&row));
        assert_eq!(params, vec![Value::Int(3), Value::Int(3)]);
        // Every placeholder of the statement is bound, at one row and at several.
        assert_eq!(sql.matches('?').count(), params.len(), "{sql}");
        let rows: Vec<Key> = (1..=3).map(|i| vec![Datum::Int(i)].into()).collect();
        let (sql3, params3) = (dv.sql(rows.len()), dv.params(t, rows.iter()));
        assert_eq!(sql3.matches('?').count(), params3.len(), "{sql3}");
    }

    /// C-01 (#7), option 2 for a lookup alias: a STORED membership column (`ON t.s = u.id`) no
    /// slot holds is derived with the base columns it reads (membership too), and the computed
    /// images are looked up as any other.
    #[test]
    fn a_stored_membership_column_the_image_leaves_out_is_derived() {
        let p = shifted_plan(
            "CREATE VIEW v AS SELECT u.name, COUNT(*) AS n FROM u JOIN t ON t.s = u.id \
             GROUP BY u.name",
        );
        let ti = p.aliases.iter().position(|a| a.table.name == "t").unwrap();
        let a = &p.aliases[ti];
        assert!(
            a.direct_unit.is_none() && p.partial_of(ti).is_none() && p.lineage_of(ti).is_none()
        );
        assert_eq!(a.image_cols, vec![0, 6], "`s` and the `a` it reads");
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        let row = |a: i64| shifted_image(a, 1, 1, 1, "1.00");
        feed_with_image(
            &p,
            ti,
            &mut d,
            Some(&row(3)),
            Some(&row(15)),
            Some(&shifted_map()),
        );
        assert!(
            !d.all && !d.rebuild && d.images.iter().all(KeySet::is_empty),
            "{d:?}"
        );
        let base = |a: i64| -> Key { vec![Datum::Int(a)].into() };
        assert_eq!(
            d.derive[ti],
            [base(3), base(15)].into_iter().collect::<KeySet>()
        );
        assert_eq!(
            derive_site(&p, ti).map(|s| s.2),
            Some(DeriveSink::Images(ti))
        );
        let dv = Derivation::of(&a.table, &a.image_cols, p.family).unwrap();
        let sql = dv.sql(1);
        // R2: the one-key form repeats its parameter row as well as its values.
        assert!(
            sql.starts_with("SELECT `_lv_d`.`a`, (CAST(")
                && sql.contains("`_lv_d`.`a` + 2")
                && sql.ends_with(&format!(
                    "(SELECT {} AS `a` UNION ALL SELECT {}) AS `_lv_d`",
                    a.table.columns[0].param.mysql(),
                    a.table.columns[0].param.mysql()
                )),
            "the image over (a, s): {sql}"
        );
    }

    /// C-01 (#7), option 2 at setup: a STORED column the feed would derive is checked once per
    /// plan. Computable: built. Read through another generated column, or a lineage key part:
    /// refused, naming the view, the table, the column and the server, and naming what the
    /// operator can do about it — the measured base-only releases it is refused on and the
    /// release kind that maintains the view (issue #462). Where no layout leaves a STORED
    /// column out, nothing is refused.
    #[test]
    fn derive_refusal_names_what_cannot_be_derived() {
        let server = "the server (13.0.2-MariaDB)";
        let by_s = shifted_plan("CREATE VIEW v AS SELECT s, COUNT(*) AS n FROM t GROUP BY s");
        assert_eq!(derive_refusal(&by_s, true, server), None);
        let by_s2 = shifted_plan("CREATE VIEW v2 AS SELECT s2, COUNT(*) AS n FROM t GROUP BY s2");
        let why = derive_refusal(&by_s2, true, server).expect("s2 reads s");
        for part in ["`v2`", "`t`.`s2`", server, "#7", "generated column `s`"] {
            assert!(why.contains(part), "{part} in: {why}");
        }
        // The remedy, in the same message: which releases this is (the measured table's list,
        // not a second copy of the versions) and that a release logging every column keeps the
        // view, with the issue that documents the limitation.
        let releases = crate::source::measured_base_only_releases();
        assert!(!releases.is_empty(), "the measured table names no release");
        for r in &releases {
            assert!(why.contains(r), "the refused release {r} in: {why}");
        }
        for part in [
            "the view is refused on this release",
            "a MariaDB release that logs every column maintains it",
            "#462",
        ] {
            assert!(why.contains(part), "{part} in: {why}");
        }
        assert_eq!(derive_refusal(&by_s2, false, server), None);
        // `t`'s key is (k1, k2), base columns: a select/join view traces `t` by them.
        let lineage =
            shifted_plan("CREATE VIEW vl AS SELECT u.id, t.s FROM u JOIN t ON t.k1 = u.name");
        let ti = lineage
            .aliases
            .iter()
            .position(|a| a.table.name == "t")
            .unwrap();
        assert!(lineage.lineage_of(ti).is_some());
        assert_eq!(derive_refusal(&lineage, true, server), None);
    }

    /// A lineage alias whose primary key holds a STORED column is refused at setup: no image of
    /// a base-only layout names the old row's key (no runtime fallback).
    #[test]
    fn derive_refusal_refuses_a_stored_lineage_key() {
        use std::sync::Arc;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, Generated, TableInfo};
        let col = |n: &str| Column::new(n, "int", "int", None, None, None, false);
        let mut id = col("id");
        id.generated = Some(Generated {
            expr: "(`a` + 1)".into(),
            stored: true,
            deps: Some(vec![0]),
        });
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns,
                pk,
                unique_keys: vec![],
                cascades: vec![],
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        let tables: std::collections::HashMap<_, _> = [
            table("w", vec![col("a"), id, col("v")], vec![1]),
            table("u", vec![col("id"), col("name")], vec![0]),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition("CREATE VIEW vw AS SELECT u.id, w.v FROM u JOIN w ON w.v = u.name")
                .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let wi = p.aliases.iter().position(|a| a.table.name == "w").unwrap();
        assert!(p.lineage_of(wi).is_some(), "{p:?}");
        let why = derive_refusal(&p, true, "the server (13.0.2-MariaDB)").expect("refused");
        for part in ["`vw`", "`w`.`id`", "13.0.2-MariaDB", "key"] {
            assert!(why.contains(part), "{part} in: {why}");
        }
        assert_eq!(
            derive_refusal(&p, false, "the server"),
            None,
            "no layout leaves STORED out: nothing refused"
        );
        // A keyless table is traced by its whole row (the integration test's `w`): its STORED
        // column is a key part too.
        let mut s = col("s");
        s.generated = Some(Generated {
            expr: "(`a` + 1)".into(),
            stored: true,
            deps: Some(vec![0]),
        });
        let tables: std::collections::HashMap<_, _> = [
            table("w", vec![col("a"), s, col("v")], vec![]),
            table("u", vec![col("id"), col("k")], vec![0]),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition(
                "CREATE VIEW v_uw AS SELECT u.id, w.v, w.s FROM u JOIN w ON w.v = u.k",
            )
            .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let wi = p.aliases.iter().position(|a| a.table.name == "w").unwrap();
        assert!(p.lineage_of(wi).is_some(), "{p:?}");
        let why = derive_refusal(&p, true, "the server").expect("whole-row lineage refused");
        assert!(why.contains("`w`.`s`") && why.contains("key"), "{why}");
    }

    /// The parent of a cascade whose key is a STORED column (`p.id = a + 1`), and a grouped
    /// view over the child by its FK: the parent's unit is `id`. Returns the plan and the route.
    fn stored_parent_plan() -> (ViewPlan, usize) {
        use std::sync::Arc;

        use crate::analyze::{parse_definition, plan};
        use crate::catalog::{Column, FkAction, ForeignKey, Generated, TableInfo};
        let col = |n: &str| Column::new(n, "int", "int", None, None, None, false);
        let mut id = col("id");
        id.generated = Some(Generated {
            expr: "(`a` + 1)".into(),
            stored: true,
            deps: Some(vec![0]),
        });
        let table = |name: &str, columns: Vec<Column>, pk: Vec<usize>, cascades| {
            let t = TableInfo {
                schema: "db".into(),
                name: name.into(),
                columns,
                pk,
                unique_keys: vec![],
                cascades,
                is_view: false,
                view_bases: vec![],
            };
            (("db".to_string(), name.to_string()), Arc::new(t))
        };
        let tables: std::collections::HashMap<_, _> = [
            table("p", vec![col("a"), id, col("note")], vec![1], vec![]),
            table(
                "c",
                vec![col("cid"), col("pid")],
                vec![0],
                vec![ForeignKey {
                    parent: ("db".into(), "p".into()),
                    child_cols: vec![1],
                    parent_cols: vec!["id".into()],
                    on_delete: FkAction::Cascade,
                    on_update: FkAction::Cascade,
                }],
            ),
        ]
        .into_iter()
        .collect();
        let p = plan(
            &parse_definition("CREATE VIEW vc AS SELECT pid, COUNT(*) AS n FROM c GROUP BY pid")
                .unwrap(),
            "db",
            &tables,
        )
        .unwrap();
        let ci = p
            .cascades
            .iter()
            .position(|c| c.parent.name == "p")
            .unwrap();
        (p, ci)
    }

    /// C-01 (#7), option 2 for a cascade: the parent's STORED key is in no slot of its base-only
    /// images, so the old key of a DELETE and both keys of a key UPDATE are buffered as `a` and
    /// computed at refresh; an UPDATE that keeps `a` keeps the key and moves nothing (exact,
    /// from the base column the key is computed from). Never NULL read from an absent slot.
    #[test]
    fn a_stored_parent_key_is_derived_for_its_cascade() {
        let (p, ci) = stored_parent_plan();
        let c = &p.cascades[ci];
        assert!(
            !c.derived && c.unit_from_parent.as_deref() == Some(&[1][..]),
            "{c:?}"
        );
        let site = p.aliases.len() + ci;
        assert_eq!(derive_site(&p, site).map(|s| s.2), Some(DeriveSink::Units));
        assert_eq!(derive_refusal(&p, true, "the server"), None);
        let map = ImageMap::new(vec![0, 2]);
        let base = |a: i64| -> Key { vec![Datum::Int(a)].into() };
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        feed_cascade_with_image(
            &p,
            ci,
            &mut d,
            Some(&image_slots(&[4, 0])),
            None,
            Some(&map),
        );
        assert!(!d.all && !d.rebuild && d.units.is_empty(), "{d:?}");
        assert_eq!(d.derive[site], [base(4)].into_iter().collect::<KeySet>());
        let mut d = ViewDirty::for_aliases(p.aliases.len());
        assert_eq!(
            feed_cascade_with_image(
                &p,
                ci,
                &mut d,
                Some(&image_slots(&[4, 0])),
                Some(&image_slots(&[4, 9])),
                Some(&map)
            ),
            Fed::Skipped,
            "`a` kept: the key did not move"
        );
        assert_eq!(
            feed_cascade_with_image(
                &p,
                ci,
                &mut d,
                Some(&image_slots(&[4, 0])),
                Some(&image_slots(&[6, 0])),
                Some(&map)
            ),
            Fed::Recorded
        );
        assert_eq!(
            d.derive[site],
            [base(4), base(6)].into_iter().collect::<KeySet>()
        );
    }
}
