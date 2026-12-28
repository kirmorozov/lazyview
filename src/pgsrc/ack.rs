//! The slot ack waits for the replicated status save (failover finding E, lv-super's S5 ruling of
//! 2026-12-28).
//!
//! When lazyview's own tables live on the source cluster (the control store unset, the default),
//! the save of position `S` is itself WAL, written after `S`. The ack of `S` used to follow the
//! save's local commit at once. A guarded failover slot (`synchronized_standby_slots`) only keeps
//! the standby ahead of what the walsender SENT: the standby can hold `S` — enough for its copy of
//! the slot to carry `confirmed_flush_lsn = S` — while the save's own record has not reached it.
//! Measured on pg17/pg18/pg19: the promoted node then held the previous save while its copy of the
//! slot was at `S`, and the restart stopped with `Recreated` (a slot ahead of the saved cursor) after
//! a healthy, guarded failover.
//!
//! The rule: on such a store the save reports where the server's WAL stood once it was committed
//! ([`crate::meta::save_position_at`]), and the ack of `S` waits until the stream has read up to
//! that position. Every position the walsender sends is on the guarded standby first, so a stream
//! that has read up to it proves the save is on the standby too: a promoted node's status row is
//! then never older than its copy of the slot. The strict admission gate
//! ([`super::slot::ResumeVerdict::Recreated`]) is untouched and stays the backstop.
//!
//! A meta store elsewhere (the MySQL family, another server) needs none of it: the saved cursor does
//! not move with a source promote, so acks follow saves as before, and the engine does not use this
//! type for it.
//!
//! What it costs: per save, one copy of two numbers into two slots; per flush, at most two
//! comparisons against the stream's WAL end, which the walsender session already keeps in an
//! atomic; nothing per event. The ack trails the saved cursor by at most one save: in steady state
//! each flush acks the save before its own, so the slot keeps the WAL of one persist interval longer.

/// The saves whose ack waits, newest and the one before it: `(saved position, WAL position the
/// server stood at once that save was committed)`.
///
/// Two are enough. A flush saves first and acks second, so at the ack its own save is the newest
/// and is almost never read back yet (it was committed a moment ago), while the save of the flush
/// before has had a whole persist interval to come back through the stream. Keeping only the newest
/// would hold every ack on a busy source, where each flush brings a newer save. A third would never
/// be acked ahead of the second: positions and WAL positions both rise from one save to the next,
/// so whichever is read back first, the newer one covers it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AckHold {
    newest: Option<(u64, u64)>,
    older: Option<(u64, u64)>,
}

impl AckHold {
    /// A save of `pos` was committed, and the server's WAL stood at `wal` afterwards. Saves arrive
    /// in order; one that does not move the position past the newest is a re-save of it and moves
    /// nothing but its WAL position, which only makes its ack wait for the later record.
    pub fn saved(&mut self, pos: u64, wal: u64) {
        match self.newest {
            Some((n, w)) if pos <= n => self.newest = Some((n, wal.max(w))),
            Some(prev) => {
                self.older = Some(prev);
                self.newest = Some((pos, wal));
            }
            None => self.newest = Some((pos, wal)),
        }
    }

    /// The saved position the slot may be acked to now that the stream has read up to `read` (the
    /// highest `wal_end` the session has heard), and forgets it with everything older. `None`: no
    /// save has come back through the stream yet, so nothing may be acked.
    pub fn ackable(&mut self, read: u64) -> Option<u64> {
        match (self.newest, self.older) {
            (Some((pos, wal)), _) if wal <= read => {
                *self = Self::default();
                Some(pos)
            }
            (_, Some((pos, wal))) if wal <= read => {
                self.older = None;
                Some(pos)
            }
            _ => None,
        }
    }

    /// The newest save whose ack still waits, if any: what the flush says once per held ack.
    pub fn held(&self) -> Option<(u64, u64)> {
        self.newest
    }

    /// Forgets every waiting save. The stream session changed (a reconnect, possibly to another
    /// node of the cluster after a promote): a WAL position the old session's server reported says
    /// nothing about what the new one has read, and a save that was never read back may not be on
    /// the node the new session reaches. Its ack is given up rather than guessed; the next save
    /// brings the next ack.
    pub fn clear(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::AckHold;

    /// The ack of a save waits until the stream has read up to the WAL position the save reported,
    /// and is given at that position (the server sends `wal_end` values that are record ends, so
    /// reading up to the save's position is reading the save).
    #[test]
    fn an_ack_waits_for_the_stream_to_read_its_save_back() {
        let mut hold = AckHold::default();
        hold.saved(100, 500);
        assert_eq!(hold.ackable(0), None, "nothing read yet");
        assert_eq!(hold.ackable(499), None, "the save's record is not read yet");
        assert_eq!(hold.held(), Some((100, 500)));
        assert_eq!(hold.ackable(500), Some(100), "read up to the save");
        assert_eq!(hold.ackable(10_000), None, "an ack is given once");
        assert_eq!(hold.held(), None);
    }

    /// Acks follow saves: what the hold hands out is always a position that was saved, never the
    /// stream's own read position, and never a position past the newest save — however far the
    /// stream has read.
    #[test]
    fn an_ack_is_always_a_saved_position() {
        let mut hold = AckHold::default();
        assert_eq!(hold.ackable(u64::MAX), None, "no save, no ack");
        hold.saved(100, 500);
        hold.saved(200, 900);
        assert_eq!(
            hold.ackable(u64::MAX),
            Some(200),
            "the newest save, not the read position"
        );
        assert_eq!(hold.ackable(u64::MAX), None);
    }

    /// The steady state of a busy source: each flush saves, then acks. Its own save is not read back
    /// yet, the one before is, so each flush acks the previous save and the slot never stops.
    #[test]
    fn a_busy_source_acks_the_save_before_the_newest() {
        let mut hold = AckHold::default();
        hold.saved(100, 500);
        assert_eq!(hold.ackable(450), None);
        hold.saved(200, 900);
        assert_eq!(hold.ackable(880), Some(100), "the older save came back");
        assert_eq!(hold.held(), Some((200, 900)), "the newest still waits");
        hold.saved(300, 1300);
        assert_eq!(hold.ackable(1250), Some(200));
        hold.saved(400, 1700);
        assert_eq!(hold.ackable(1699), Some(300));
        assert_eq!(hold.ackable(1700), Some(400));
    }

    /// Two saves past the last ack while the stream reads nothing (a stalled guard): the older of
    /// the two kept is the newer of them, and both stay held until the stream reads them.
    #[test]
    fn a_stalled_stream_acks_nothing() {
        let mut hold = AckHold::default();
        hold.saved(100, 500);
        hold.saved(200, 900);
        hold.saved(300, 1300);
        assert_eq!(hold.ackable(499), None, "the stall holds every save");
        assert_eq!(
            hold.ackable(900),
            Some(200),
            "a covered older save is dropped, the newer one covers it"
        );
        assert_eq!(hold.ackable(1299), None);
        assert_eq!(hold.ackable(1300), Some(300));
    }

    /// A save that does not move the position (a forced save at shutdown, a re-save of the same
    /// cursor) keeps the position and waits for the later WAL record.
    #[test]
    fn a_resave_of_the_same_position_waits_for_its_own_record() {
        let mut hold = AckHold::default();
        hold.saved(100, 500);
        hold.saved(100, 700);
        assert_eq!(
            hold.ackable(600),
            None,
            "the re-save's record is not read yet"
        );
        assert_eq!(hold.ackable(700), Some(100));
    }

    /// A new stream session forgets what the old one was waiting for: the next save brings the next
    /// ack, and nothing the old server reported is compared with the new one's positions.
    #[test]
    fn a_new_session_forgets_the_waiting_saves() {
        let mut hold = AckHold::default();
        hold.saved(100, 500);
        hold.saved(200, 900);
        hold.clear();
        assert_eq!(hold.ackable(u64::MAX), None);
        hold.saved(300, 1300);
        assert_eq!(hold.ackable(1300), Some(300));
    }
}
