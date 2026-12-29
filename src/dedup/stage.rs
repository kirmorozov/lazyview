//! Transaction boundaries and staging of the dedup core (proposal §5). Host-neutral (H2): std,
//! `super::{buffer, key}` only.
//!
//! Direct mode (`stage_txns == false`, lazyview): the ids of a normal transaction go straight into
//! the targets' buffers; the stage keeps the boundary (where a restart re-reads the open
//! transaction) and the targets the transaction reached. Nothing is staged per id.
//!
//! With `stage_txns == true` (an embedding program's choice), normal transactions are staged too
//! and released at COMMIT (one more insert and one union per id).

use std::hash::Hash;

use super::buffer::IdSet;
use super::key::{Item, Key, SpaceId};

/// Ids and items staged per target slot.
#[derive(Debug)]
pub struct Staged<U> {
    per: Vec<(usize, Vec<IdSet>, Vec<Item<U>>)>,
}

impl<U: Hash + Eq + Clone> Staged<U> {
    /// An empty stage: no target has staged ids or items.
    #[allow(clippy::new_without_default)] // `Default` is not part of this PR's API
    pub fn new() -> Self {
        Self { per: Vec::new() }
    }

    /// Stages id `k` of space `s` for target `t` (`spaces`: the target's space count). `true`: new.
    pub fn mark(&mut self, t: usize, spaces: usize, s: SpaceId, k: Key) -> bool {
        self.entry(t, spaces).1[s.index()].insert(k)
    }

    pub fn item(&mut self, t: usize, spaces: usize, i: Item<U>) -> bool {
        let items = &mut self.entry(t, spaces).2;
        if items.contains(&i) {
            false
        } else {
            items.push(i);
            true
        }
    }

    pub fn is_empty(&self) -> bool {
        self.per
            .iter()
            .all(|(_, ids, items)| ids.iter().all(IdSet::is_empty) && items.is_empty())
    }

    pub fn drop_target(&mut self, t: usize) {
        if let Ok(i) = self.per.binary_search_by(|(slot, _, _)| slot.cmp(&t)) {
            self.per.remove(i);
        }
    }

    /// Per target: its ids per space and its items.
    pub fn into_parts(self) -> Vec<(usize, Vec<IdSet>, Vec<Item<U>>)> {
        self.per
    }

    /// The entry of target `t`, inserted at its sorted place with `spaces` empty sets and no
    /// items when absent.
    fn entry(&mut self, t: usize, spaces: usize) -> &mut (usize, Vec<IdSet>, Vec<Item<U>>) {
        match self.per.binary_search_by(|(slot, _, _)| slot.cmp(&t)) {
            Ok(i) => &mut self.per[i],
            Err(i) => {
                self.per
                    .insert(i, (t, vec![IdSet::default(); spaces], Vec::new()));
                &mut self.per[i]
            }
        }
    }
}

/// What the end of a staged transaction releases.
#[derive(Debug)]
pub struct Release<P, U> {
    /// Where a restart re-reads the transaction (the boundary before it).
    pub origin: P,
    pub staged: Staged<U>,
}

#[derive(Debug)]
struct Open<U> {
    staged: Staged<U>,
}

/// The transaction state of a core.
#[derive(Debug)]
pub struct Stage<P, U> {
    boundary: P,
    stage_txns: bool,
    open: Option<Open<U>>,
    touched: Vec<usize>,
}

impl<P: Ord + Clone, U: Hash + Eq + Clone> Stage<P, U> {
    pub fn new(boundary: P, stage_txns: bool) -> Self {
        Self {
            boundary,
            stage_txns,
            open: None,
            touched: Vec::new(),
        }
    }

    /// The replay position of the open transaction (the last boundary).
    pub fn boundary(&self) -> &P {
        &self.boundary
    }

    /// The boundary, the open transaction's staging (`None`: ids go to the buffers) and the list of
    /// targets it reached, borrowed together. Opens a staged transaction in `stage_txns` mode.
    pub fn parts(&mut self) -> (&P, Option<&mut Staged<U>>, &mut Vec<usize>) {
        if self.stage_txns && self.open.is_none() {
            self.open = Some(Open {
                staged: Staged::new(),
            });
        }
        let Self {
            boundary,
            open,
            touched,
            ..
        } = self;
        (boundary, open.as_mut().map(|o| &mut o.staged), touched)
    }

    /// COMMIT, or any other boundary, at `end`; `settle == false` keeps the boundary (a transaction
    /// of the caller's own tables only). Releases a staged open transaction.
    pub fn commit(&mut self, end: P, settle: bool) -> Option<Release<P, U>> {
        let r = self.open.take().map(|o| Release {
            origin: self.boundary.clone(),
            staged: o.staged,
        });
        if settle {
            self.boundary = end;
        }
        r
    }

    /// The targets the transaction that just ended reached (cleared).
    pub fn take_touched(&mut self) -> Vec<usize> {
        std::mem::take(&mut self.touched)
    }

    /// The targets list of the open transaction.
    pub fn touched_mut(&mut self) -> &mut Vec<usize> {
        &mut self.touched
    }

    /// The reader restarted at `to`: the open transaction is forgotten (it is read again).
    pub fn rewound(&mut self, to: P) {
        self.open = None;
        self.touched.clear();
        self.boundary = to;
    }

    /// Drops target `t`'s staged ids everywhere.
    pub fn drop_target(&mut self, t: usize) {
        if let Some(o) = self.open.as_mut() {
            o.staged.drop_target(t);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::NoItem;
    use super::*;

    type S = Stage<u64, NoItem>;

    /// Stages id `v` of the full space for target `t` through the open transaction and records
    /// the target as reached.
    fn stage(st: &mut S, t: usize, v: u64) {
        let (_, staged, touched) = st.parts();
        assert!(staged.unwrap().mark(t, 1, SpaceId::FULL, Key::Int(v)));
        touched.push(t);
    }

    #[test]
    fn direct_mode_stages_nothing() {
        let mut st = S::new(0, false);
        assert!(st.parts().1.is_none());
        assert!(st.commit(5, true).is_none());
        assert_eq!(st.boundary(), &5);
    }

    #[test]
    fn settle_false_keeps_the_boundary() {
        let mut st = S::new(0, true);
        assert!(st.commit(5, false).is_none());
        assert_eq!(st.boundary(), &0);
        stage(&mut st, 0, 1);
        let r = st.commit(9, false).unwrap();
        assert_eq!(r.origin, 0);
        assert_eq!(st.boundary(), &0);
    }

    #[test]
    fn rewound_forgets_the_open_transaction() {
        let mut st = S::new(0, true);
        stage(&mut st, 0, 1);
        st.rewound(4);
        assert_eq!(st.boundary(), &4);
        assert!(st.take_touched().is_empty());
        assert!(st.commit(4, true).is_none());
    }
}
