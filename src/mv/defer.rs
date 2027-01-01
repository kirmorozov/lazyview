//! #661 — a write the target refused for a duplicate key while the chunk still has writes that
//! free its value: the target, not the client's comparison, is the authority on equal values.
//!
//! [`super::order`] gives a chunk the one order of its writes in which no row takes a unique value
//! another row still holds, and it decides "the same value" itself: lower case, trailing spaces
//! trimmed ([`super::order::fold`]). No client comparison can finish that job. MySQL 8's default
//! collation `utf8mb4_0900_ai_ci` deems `'café'` and `'cafe'` one value (and `'ß'` and `'ss'`),
//! MariaDB's `uca1400_ai_ci` the same way, and a nondeterministic ICU collation of a PostgreSQL
//! target deems spellings equal that differ at all. Such a value moving from one row to another is
//! two different values to the plan, so the take is written first, the target refuses it (1062 /
//! 23505), and the answer used to be the declared UNIQUE retired for good — in a healthy,
//! default-configured deployment, which for a UNIQUE is a lazyview bug (owner rule).
//!
//! So the refusal is not the last word, it is a question back to the schedule: the write that was
//! refused for a duplicate key **waits** and is written again after the chunk's other statements,
//! which is exactly when the writes that free its value have run. What still meets the server's
//! refusal after that is a value nothing in the chunk can free — the cycle [`super::order`] names
//! when its own comparison sees the equality, and which no order of autocommit statements applies
//! without a transaction either; it retires the index with the existing one ERROR
//! ([`super::Diff::explain`], `Engine::declared_collision`). The comparison stays: it keeps the
//! refusal off the common path altogether, and where the plan does order a chunk the deferral costs
//! nothing, because it is never asked.
//!
//! Two rules keep the two invariants of the write path:
//!
//! * **#399 — a unit is never emptied by the wait.** A new row waits only when the chunk deletes no
//!   row of its unit ([`Parked::may_wait`], [`super::Diff::locked_units`]): such a unit keeps its old
//!   rows through the whole wait, exactly as it does when the chunk simply writes its new copies last.
//!   A unit the chunk only fills is not emptied by waiting — it is a new row arriving when its
//!   statement runs, which is what a chunk always does — and a chunk whose statements are replayed
//!   (the changes kept for a target that is behind) replays the waiting write with the statements that
//!   freed its value, because both are the same chunk. A take of an existing row (an upsert, a move)
//!   does not remove its row — the statement simply has not run yet — and the chunk's own deletes
//!   cannot reach it: a moved or upserted row is one its unit keeps, so no vanished key and no
//!   surplus value names it. The one shape left out is a keyed move whose row key holds a NULL: two
//!   units can carry the same key bytes then (a unique index never compares NULLs), so another unit's
//!   vanished key can match the row that has not moved yet, and such a move meets the refusal as it
//!   did before #661.
//! * **The one lock order of #331.** A pass runs the writes that wait in the order the chunk would
//!   have written them, and every statement of the chunk is its own autocommit that releases its
//!   locks at once, so a pass can only ever queue behind a statement of another chunk that is
//!   already ahead of it in that order.
//!
//! Cost (owner rule: nothing per event, guard R3): on the normal path, nothing — the writers ask
//! the target only after a statement of an ordered write failed. On a refusal, the refused
//! statement's rows go one at a time (the statement rolled back as a whole, so every row of it is
//! written again; the same shape as `insert_new_rows`' #469 fallback), and the flush repeats its
//! pass while a pass still writes a row: at most as many passes as the chunk has refused writes, all
//! of them the price of a refusal and never of a chunk that converges. No target transaction, no
//! intermediate state a reader could see (#399), and nothing here that knows a collation, a product
//! or an index name: the target decides equality, here as everywhere else.

use std::collections::HashSet;

use anyhow::Error;
use mysql_async::Value;

use super::{to_datums, Diff, Layout, Move};
use crate::datum::{key_has_null, Key};
use crate::metrics::Metrics;
use crate::target::Kind;

/// One row-level write the target refused for a duplicate key, in the form its writer runs it
/// again: the writer's own statement shape, so a retry sends what it sent the first time.
#[derive(Clone)]
pub(crate) enum Write {
    /// A row written by the upsert statement of its kind ([`Diff::inserts`], and
    /// [`Diff::inserts_new`] on PostgreSQL, whose conflict target is the row key alone).
    Upsert(Vec<Value>),
    /// A row written by a plain INSERT: [`Diff::inserts_new`] of the MySQL family (a new key,
    /// #463) or a keyless chunk's surplus new copy.
    Insert(Vec<Value>),
    /// A changed row rewritten in place ([`Diff::moves`], keyed or keyless).
    Move(Move),
}

/// One refused write and the refusal that put it here. A pass of the flush runs these in the
/// chunk's own order; what refuses again is pushed back with its new refusal.
pub(crate) struct Waiting {
    /// The write to run again.
    pub(crate) write: Write,
    /// The target's refusal, kept for the error of a chunk that cannot free the value.
    pub(crate) error: Error,
}

/// The writes of one chunk that wait for the chunk's other statements, in the order the chunk
/// would have written them, and what a deferral may not cross (see the module docs). A chunk of a
/// table without a declared UNIQUE never builds one that accepts anything: its writers then behave
/// exactly as they did before #661.
pub(crate) struct Parked<'a> {
    /// Whether this table has a declared UNIQUE ([`Layout::declared_unique`]): without one no
    /// refusal of a write can retire anything, and the whole mechanism stays out of the way.
    on: bool,
    /// Whether the target is the MySQL family, whose 1062 names the row's OWN key when the table
    /// already holds a collation-equal spelling of it — the #469 case, never a matter of order.
    mysql: bool,
    /// A keyless chunk (`by_unit`), whose moves find their row by its values, not by a row key.
    keyless: bool,
    /// [`Diff::locked_units`]: the units whose rows one of the chunk's writes deletes.
    locked: &'a HashSet<Key>,
    /// Costs the counter of what a refusal cost ([`crate::metrics::Metrics::mv_writes_deferred`]):
    /// one per write that waits. A chunk whose every statement was accepted never reaches this
    /// code, so the counter is the whole evidence that the deferral is free until the target says
    /// otherwise.
    metrics: &'a Metrics,
    waiting: Vec<Waiting>,
}

impl<'a> Parked<'a> {
    /// For the chunk `d` of one table written by the family `kind`: built once per chunk by the
    /// writers of both families.
    pub(crate) fn new(layout: &Layout, d: &'a Diff, kind: Kind, metrics: &'a Metrics) -> Self {
        Parked {
            on: !layout.declared_unique.is_empty(),
            mysql: kind == Kind::Mysql,
            keyless: d.by_unit,
            locked: &d.locked_units,
            metrics,
            waiting: Vec::new(),
        }
    }

    /// Whether no write waits: what the flush asks before it sends a single statement.
    pub(crate) fn empty(&self) -> bool {
        self.waiting.is_empty()
    }

    /// Whether the failed statement `e` is the target refusing a value another row holds, which is
    /// the only refusal that can be a matter of order. The index the server names
    /// ([`crate::target::decls::collision_index`], the one classifier of both families) must not be
    /// the row's own key: that refusal is the collation-equal key of #469, which the writer answers
    /// by writing the row in place, never by waiting.
    pub(crate) fn is_refusal(&self, layout: &Layout, e: &Error) -> bool {
        self.on
            && crate::target::decls::collision_index(e).is_some()
            && !(self.mysql && crate::target::mysql::row_key_collision(layout, e))
    }

    /// Defers the refused write to the flush, keeping its refusal for the error of a chunk that
    /// cannot free the value. `Some(e)` is the failure the write met before #661: `e` is not a
    /// refusal by a value another row holds, or the write may not wait ([`Parked::may_wait`]).
    pub(crate) fn wait(&mut self, layout: &Layout, write: Write, e: Error) -> Option<Error> {
        if !self.is_refusal(layout, &e) || !self.may_wait(layout, &write) {
            return Some(e);
        }
        Metrics::add(&self.metrics.mv_writes_deferred, 1);
        self.waiting.push(Waiting { write, error: e });
        None
    }

    /// Whether the write may wait for the chunk's other statements (see the module docs): a new row
    /// of a unit the chunk empties would leave that unit absent until the flush (#399), and a keyed
    /// move whose row key holds a NULL can be taken by another unit's vanished delete while it
    /// waits. A row the table already holds stays where it is while its statement waits, so an
    /// upsert and any other move always wait.
    fn may_wait(&self, layout: &Layout, write: &Write) -> bool {
        match write {
            Write::Upsert(_) => true,
            Write::Move(m) => self.keyless || !key_has_null(&m.from),
            Write::Insert(r) => !self.locked.contains(&unit_of(layout, r)),
        }
    }

    /// The writes that wait, in the chunk's own order: one pass of the flush (the writers of each
    /// family run it — [`super::write_tx_mysql`] and `PgConn::write_tx`). A write the pass could
    /// not write comes back through [`Parked::wait`], with the refusal that says so again, so the
    /// list of the next pass is the writes that are still held.
    pub(crate) fn pass(&mut self) -> Vec<Waiting> {
        std::mem::take(&mut self.waiting)
    }

    /// The error of a pass that wrote nothing: nothing left in the chunk can free these values, so
    /// the target's own refusal answers, as it did before #661, and the engine retires the index
    /// with the one ERROR. The refusal the chunk met first is the one it answers with.
    pub(crate) fn first(again: Vec<Waiting>) -> Error {
        again
            .into_iter()
            .next()
            .expect("internal: a pass that wrote nothing wrote no write")
            .error
    }
}

/// The unit a new row belongs to, exactly as [`super::group`] and [`super::order`] name it, so the
/// guard of [`Parked::may_wait`] and the plan's barriers speak of one unit. Asked only for a write
/// the target refused, never for a row that is written.
fn unit_of(layout: &Layout, row: &[Value]) -> Key {
    layout.unit_key(&to_datums(layout, row))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datum::Datum;
    use crate::mv::{MvCol, UniqueCols};
    use crate::target::MY_KEY_BYTES;
    use anyhow::anyhow;

    fn col(name: &str, ty: &str) -> MvCol {
        MvCol {
            name: name.into(),
            src_name: name.into(),
            column_type: ty.into(),
            data_type: ty.into(),
            charset: None,
            collation: None,
            nullable: false,
        }
    }

    /// `t(id, code)`: the unit and the row key are `id`, the declared UNIQUE is `code` — the
    /// table of the issue, small enough to reason about in one line.
    fn layout(keyless: bool, primary: bool, declared: bool) -> Layout {
        Layout {
            cols: vec![col("id", "int"), col("code", "varchar(16)")],
            n_visible: 2,
            hidden: Vec::new(),
            unit_pos: vec![0],
            primary,
            lineage: Vec::new(),
            epoch: Vec::new(),
            reads: Default::default(),
            identity: if keyless { Vec::new() } else { vec![0] },
            partial: Vec::new(),
            key_budget: MY_KEY_BYTES,
            declared_unique: if declared {
                vec![UniqueCols {
                    name: "u_code".into(),
                    pos: vec![1],
                }]
            } else {
                Vec::new()
            },
            unique_proof: Default::default(),
            decl_pk: None,
            union: None,
        }
    }

    fn diff(keyless: bool, locked: Vec<i64>) -> Diff {
        Diff {
            by_unit: keyless,
            locked_units: locked
                .into_iter()
                .map(|id| [Datum::Int(id)].into_iter().collect())
                .collect(),
            ..Default::default()
        }
    }

    /// The server's own refusal, with the index it names (`t.u_code`, `t._lv_row`, …).
    fn refused(key: &str) -> Error {
        anyhow::Error::from(mysql_async::Error::Server(mysql_async::ServerError {
            code: 1062,
            message: format!("Duplicate entry 'cafe-1' for key '{key}'"),
            state: "23000".into(),
        }))
    }

    fn row(id: i64, code: &str) -> Vec<Value> {
        vec![Value::Int(id), Value::Bytes(code.as_bytes().to_vec())]
    }

    fn move_(id: i64, code: &str, from: Vec<Datum>) -> Move {
        Move {
            from: from.into(),
            row: row(id, code),
        }
    }

    /// Only a refusal of a value another row holds is a matter of order: the same statement
    /// failing any other way, and a table with no declared UNIQUE to retire, is the failure the
    /// write met before #661.
    #[test]
    fn only_a_refusal_by_a_declared_index_waits() {
        let l = layout(false, false, true);
        let d = diff(false, vec![]);
        let m = Metrics::default();
        let mut p = Parked::new(&l, &d, Kind::Mysql, &m);
        assert!(p.is_refusal(&l, &refused("t.u_code")));
        assert!(p.is_refusal(&l, &refused("u_code")));
        // The row's own key: the #469 case, which the writer answers by upserting the row in
        // place — waiting for it would only lose the write. `PRIMARY` for a table whose row key
        // is its declared primary key, `_lv_row` for one whose row key is the engine's.
        let pk = layout(false, true, true);
        let pkp = Parked::new(&pk, &d, Kind::Mysql, &m);
        assert!(p.is_refusal(&l, &refused("t.PRIMARY")));
        assert!(!pkp.is_refusal(&pk, &refused("t.PRIMARY")));
        assert!(!p.is_refusal(&l, &refused("t._lv_row")));
        // A lock wait, a lost connection, a message that names no index, and a table with no
        // declared UNIQUE are never deferrals.
        assert!(!p.is_refusal(&l, &anyhow!("Lock wait timeout exceeded")));
        assert!(!p.is_refusal(&l, &refused_nowhere()));
        let plain = layout(false, false, false);
        let off = Parked::new(&plain, &d, Kind::Mysql, &m);
        assert!(!off.is_refusal(&plain, &refused("t.u_code")));
        // And nothing of it is a question when the writer asks: the error comes back as it was.
        let e = anyhow!("lost connection");
        assert!(p.wait(&l, Write::Upsert(row(1, "cafe")), e).is_some());
        assert!(p.empty());
    }

    fn refused_nowhere() -> Error {
        anyhow::Error::from(mysql_async::Error::Server(mysql_async::ServerError {
            code: 1062,
            message: "Duplicate entry 'cafe-1'".into(),
            state: "23000".into(),
        }))
    }

    /// A refused write waits only while its unit provably keeps a row of its own (#399), and a
    /// row the table already holds always waits: a take removes nothing, the statement has
    /// simply not run yet.
    #[test]
    fn a_write_waits_only_while_its_unit_keeps_a_row() {
        let l = layout(false, false, true);
        let k = layout(true, false, true);
        let d = diff(false, vec![7]);
        let dk = diff(true, vec![7]);
        let m = Metrics::default();
        let mut p = Parked::new(&l, &d, Kind::Mysql, &m);
        let mut kp = Parked::new(&k, &dk, Kind::Mysql, &m);
        let id = |id: i64| vec![Datum::Int(id)];

        // An upsert and a move of a row the table holds: always.
        assert!(p
            .wait(&l, Write::Upsert(row(7, "cafe")), refused("t.u_code"))
            .is_none());
        assert!(p
            .wait(
                &l,
                Write::Move(move_(7, "cafe", id(7))),
                refused("t.u_code")
            )
            .is_none());
        // A new row of a unit the chunk empties: the write meets the refusal as before, because
        // its unit has no row of its own to keep while it waits.
        assert!(p
            .wait(&l, Write::Insert(row(7, "cafe")), refused("t.u_code"))
            .is_some());
        // The same row of a unit the chunk leaves alone: it waits.
        assert!(p
            .wait(&l, Write::Insert(row(3, "cafe")), refused("t.u_code"))
            .is_none());
        // A keyed move whose old key holds a NULL can be taken by another unit's vanished key,
        // so it does not wait; a keyless move matches its row by its whole values, so it does.
        let nul = || vec![Datum::Int(7), Datum::Null];
        assert!(p
            .wait(
                &l,
                Write::Move(move_(7, "cafe", nul())),
                refused("t.u_code")
            )
            .is_some());
        assert!(kp
            .wait(
                &k,
                Write::Move(move_(7, "cafe", nul())),
                refused("t.u_code")
            )
            .is_none());
        assert_eq!(
            p.waiting.len(),
            3,
            "the refused new row of a locked unit is not one"
        );
        assert_eq!(kp.waiting.len(), 1);
        // What a refusal cost is the writes that wait, and nothing else: the two writes that met
        // the refusal and did not wait (`Some(e)`) are the chunk's failure, not a deferral.
        assert_eq!(
            m.snapshot().mv_writes_deferred,
            4,
            "the writes that wait, counted once each: what a refusal costs is this one counter"
        );
    }

    /// The flush's own mechanics: the order of the chunk is the order of a pass, and a pass that
    /// wrote nothing answers with the refusal the chunk met first — the target's own word, with
    /// the cycle the plan named attached to it by `Diff::explain`.
    #[test]
    fn a_pass_runs_the_writes_in_the_chunks_order_and_the_first_refusal_answers() {
        let l = layout(false, false, true);
        let d = diff(false, vec![]);
        let m = Metrics::default();
        let mut p = Parked::new(&l, &d, Kind::Mysql, &m);
        assert!(p.empty());
        for (id, code) in [(1, "cafe"), (2, "café")] {
            assert!(p
                .wait(&l, Write::Upsert(row(id, code)), refused("t.u_code"))
                .is_none());
        }
        assert!(!p.empty());
        let pass = p.pass();
        assert!(p.empty(), "a pass takes the whole list");
        assert_eq!(pass.len(), 2);
        let first = match &pass[0].write {
            Write::Upsert(r) => r.clone(),
            _ => panic!("the write parked as an upsert comes back as one"),
        };
        assert_eq!(first, row(1, "cafe"), "the chunk wrote this row first");
        // The pass wrote nothing, so the flush puts every write back with the refusal that says
        // so again — the way a refused write comes back at all — and answers with the first one.
        for wt in pass {
            assert!(p.wait(&l, wt.write, refused("t.u_code")).is_none());
        }
        let err = Parked::first(p.pass());
        assert!(
            format!("{err:#}").contains("Duplicate entry 'cafe-1' for key 't.u_code'"),
            "{err:#}"
        );
        assert!(p.empty(), "the answer takes the last refusal with it");
    }
}
