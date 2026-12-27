//! Serial numbers wrap at 32 bits. Allocation lengths and local counts do not.
use crate::{Error, Update, Version};

pub const INITIAL_GRANT: u32 = 1 << 18;

#[derive(Debug)]
pub struct SendWindow {
    version: Version,
    written: u32,
    peer: Update,
}
impl SendWindow {
    pub fn new(version: Version) -> Self {
        Self {
            version,
            written: 0,
            peer: Update {
                consumed: 0,
                window: INITIAL_GRANT,
            },
        }
    }
    /// False means stale. An equal acknowledgement can change the window.
    pub fn update(&mut self, peer: Update) -> Result<bool, Error> {
        if self.version == Version::V1 {
            return Err(Error::UpdateOnV1);
        }
        if (peer.consumed.wrapping_sub(self.peer.consumed) as i32) < 0 {
            return Ok(false);
        }
        self.peer = peer;
        Ok(true)
    }
    pub fn available(&self) -> Result<u32, Error> {
        if self.version == Version::V1 {
            return Ok(u32::MAX);
        }
        let flight = self.written.wrapping_sub(self.peer.consumed) as i32;
        if flight < 0 {
            return Err(Error::ConsumedAhead);
        }
        // Mirror the signed subtraction of the pinned writer, including high-bit windows.
        Ok((self.peer.window as i32).wrapping_sub(flight).max(0) as u32)
    }
    /// Commit only payload actually accepted by the writer, including target bytes.
    pub fn commit(&mut self, n: u16) -> Result<(), Error> {
        self.commit_group(u32::from(n))
    }

    /// Charge all payload bytes in a group of already validated PSH frames.
    pub fn commit_group(&mut self, n: u32) -> Result<(), Error> {
        if n > self.available()? {
            return Err(Error::Credit);
        }
        self.written = self.written.wrapping_add(n);
        Ok(())
    }
}

/// The protocol can charge a whole PSH with one token remaining. Physical
/// storage is accounted independently and must still fit its hard budget.
#[derive(Debug)]
pub struct Bucket {
    limit: u32,
    used: u32,
}
impl Bucket {
    pub fn new(limit: u32) -> Result<Self, Error> {
        if limit == 0 || limit > i32::MAX as u32 {
            return Err(Error::Limits);
        }
        Ok(Self { limit, used: 0 })
    }
    pub fn remaining(&self) -> i64 {
        i64::from(self.limit) - i64::from(self.used)
    }
    pub fn used(&self) -> u32 {
        self.used
    }
    pub fn admit(&mut self, len: u16) -> Result<(), Error> {
        if len != 0 && self.used >= self.limit {
            return Err(Error::Credit);
        }
        self.used = self.used.checked_add(u32::from(len)).ok_or(Error::Limits)?;
        Ok(())
    }
    /// True iff a blocked reader can resume.
    pub fn release(&mut self, n: u32) -> Result<bool, Error> {
        let blocked = self.used >= self.limit;
        self.used = self.used.checked_sub(n).ok_or(Error::Credit)?;
        Ok(blocked && self.used < self.limit)
    }
}

#[derive(Debug)]
pub struct ReceiveWindow {
    version: Version,
    ceiling: u32,
    bucket: u32,
    grant: u32,
    consumed: u32,
    since: u32,
    threshold: u32,
    adaptive: bool,
    tight: bool,
}
impl ReceiveWindow {
    /// Secure ordinary non-LAN, non-batched, framed policy only.
    pub fn ordinary(version: Version, stream: u32, bucket: u32) -> Result<Self, Error> {
        if stream == 0 || stream > bucket || bucket > i32::MAX as u32 {
            return Err(Error::Limits);
        }
        let ceiling = stream.min(INITIAL_GRANT.max(bucket - bucket / 4));
        let adaptive = version == Version::V2 && ceiling >= INITIAL_GRANT;
        Ok(Self {
            version,
            ceiling,
            bucket,
            grant: ceiling.min(INITIAL_GRANT),
            consumed: 0,
            since: 0,
            threshold: if adaptive { 257 } else { ceiling / 2 },
            adaptive,
            tight: false,
        })
    }
    /// Advertise response credit before the first read on a managed stream.
    /// Keep the first consumption threshold for the normal pressure check.
    pub fn early_credit(&mut self, free: i64) -> Option<Update> {
        if !self.adaptive || self.since != 0 || free < i64::from(self.bucket / 2) {
            return None;
        }
        let window = self.ceiling.min(self.bucket / 2).min(2 << 20);
        if window <= self.grant {
            return None;
        }
        self.grant = window;
        Some(Update {
            consumed: self.consumed,
            window,
        })
    }

    /// Supply the free bucket sampled immediately before returning this read.
    pub fn consume(&mut self, n: u32, free_before: i64) -> Result<Option<Update>, Error> {
        self.consume_shared(n, free_before, 1)
    }
    /// Reserve headroom when several live streams compete for a bucket.
    pub fn consume_shared(
        &mut self,
        n: u32,
        free_before: i64,
        streams: usize,
    ) -> Result<Option<Update>, Error> {
        if n == 0 || self.version == Version::V1 {
            return Ok(None);
        }
        if n > self.bucket + 65534 || free_before > i64::from(self.bucket) || free_before < -65534 {
            return Err(Error::Limits);
        }
        let first = self.consumed == 0;
        self.since = self.since.checked_add(n).ok_or(Error::Limits)?;
        self.consumed = self.consumed.wrapping_add(n);
        if self.since < self.threshold && (!first || self.adaptive) {
            return Ok(None);
        }
        // Require two low-headroom updates. Withhold at most the bytes
        // consumed since our last grant so its right edge never retreats.
        let previous = self.grant;
        let tight = free_before < i64::from(self.bucket / 4);
        let floor = INITIAL_GRANT.max(self.bucket / 4);
        if tight && self.tight && self.grant > floor {
            self.grant -= self.since.min(self.grant - floor);
            self.adaptive = true;
        }
        self.tight = tight;
        if self.adaptive && free_before >= i64::from(self.bucket / 2) {
            // Reserve a quarter for competing streams. Grow beyond half
            // only after a sustained read with that much headroom.
            let mut next = self.ceiling.min(self.bucket / 2);
            if !first && free_before >= i64::from(self.ceiling) {
                next = self.ceiling;
            }
            self.grant = self.grant.max(next);
            self.adaptive = self.grant < self.ceiling;
        }
        // Never retract the previously advertised right edge. A quiet
        // bucket lets one active stream recover even with many idle peers.
        // Concurrent small first reads can all observe an empty bucket
        // before any of the advertised responses arrive. Share that first
        // increase too, then allow sustained readers to grow on a quiet link.
        if streams > 1 && (first || free_before < i64::from(self.bucket - self.bucket / 4)) {
            let share = (self.bucket - self.bucket / 4) / streams.min(u32::MAX as usize) as u32;
            let cap = share
                .max(INITIAL_GRANT)
                .max(previous.saturating_sub(self.since));
            self.grant = self.grant.min(cap);
            self.adaptive = self.grant < self.ceiling && self.ceiling >= INITIAL_GRANT;
        }
        self.since = 0;
        self.threshold = if self.grant >= 1 << 20 {
            self.grant / 4
        } else {
            self.grant / 2
        };
        Ok(Some(Update {
            consumed: self.consumed,
            window: self.grant,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receive_window_enforces_each_limit_independently() {
        let max_bucket = i32::MAX as u32;
        assert_eq!(
            ReceiveWindow::ordinary(Version::V2, 0, 4).unwrap_err(),
            Error::Limits
        );
        assert_eq!(
            ReceiveWindow::ordinary(Version::V2, 5, 4).unwrap_err(),
            Error::Limits
        );
        assert_eq!(
            ReceiveWindow::ordinary(Version::V2, 4, max_bucket + 1).unwrap_err(),
            Error::Limits
        );
        let mut w = ReceiveWindow::ordinary(Version::V2, max_bucket, max_bucket).unwrap();
        let max_read = max_bucket + 65534;
        for (read, free) in [
            (max_read + 1, 0),
            (1, i64::from(max_bucket) + 1),
            (1, -65535),
        ] {
            assert_eq!(w.consume(read, free), Err(Error::Limits));
        }
        assert_eq!(
            w.consume(max_read, -65534).unwrap().unwrap().consumed,
            max_read
        );
        assert_eq!(w.consume(0, i64::from(max_bucket)), Ok(None));
    }

    #[test]
    fn receive_credit_uses_inclusive_headroom_thresholds() {
        const MIB: u32 = 1 << 20;
        let mut early = ReceiveWindow::ordinary(Version::V2, 2 * MIB, 2 * MIB).unwrap();
        assert_eq!(early.early_credit(i64::from(MIB)).unwrap().window, MIB);
        let mut w = ReceiveWindow::ordinary(Version::V2, 4 * MIB, 4 * MIB).unwrap();
        assert_eq!(
            w.consume(257, i64::from(2 * MIB)).unwrap().unwrap().window,
            2 * MIB
        );
        assert_eq!(
            w.consume(MIB / 2, i64::from(3 * MIB))
                .unwrap()
                .unwrap()
                .window,
            3 * MIB
        );
        // Exactly one quarter free is not a low-headroom sample.
        for free in [MIB - 1, MIB, MIB - 1] {
            assert_eq!(
                w.consume(3 * MIB / 4, i64::from(free))
                    .unwrap()
                    .unwrap()
                    .window,
                3 * MIB
            );
        }
        assert_eq!(
            w.consume(3 * MIB / 4, i64::from(MIB - 1))
                .unwrap()
                .unwrap()
                .window,
            9 * MIB / 4
        );
    }

    #[test]
    fn shared_credit_recovers_at_the_exact_quiet_bucket_boundary() {
        const MIB: u32 = 1 << 20;
        let mut w = ReceiveWindow::ordinary(Version::V2, 3 * MIB, 4 * MIB).unwrap();
        assert_eq!(
            w.consume_shared(257, i64::from(4 * MIB), 4)
                .unwrap()
                .unwrap()
                .window,
            3 * MIB / 4
        );
        for free in [3 * MIB - 1, 3 * MIB] {
            let update = w
                .consume_shared(3 * MIB / 8, i64::from(free), 4)
                .unwrap()
                .unwrap();
            assert_eq!(
                update.window,
                if free < 3 * MIB { 3 * MIB / 4 } else { 3 * MIB }
            );
        }
        let mut w = ReceiveWindow::ordinary(Version::V2, 3 * MIB, 4 * MIB).unwrap();
        assert_eq!(
            w.consume(257, i64::from(4 * MIB)).unwrap().unwrap().window,
            2 * MIB
        );
    }

    #[test]
    fn early_response_credit_obeys_pressure_and_stream_limits() {
        let mut v1 = ReceiveWindow::ordinary(Version::V1, 1 << 20, 2 << 20).unwrap();
        assert_eq!(v1.early_credit(2 << 20), None);
        let mut small = ReceiveWindow::ordinary(Version::V2, 65536, 2 << 20).unwrap();
        assert_eq!(small.early_credit(2 << 20), None);
        let mut w = ReceiveWindow::ordinary(Version::V2, 1 << 20, 4 << 20).unwrap();
        assert_eq!(w.early_credit((2 << 20) - 1), None);
        let u = w.early_credit(2 << 20).unwrap();
        assert_eq!((u.consumed, u.window), (0, 1 << 20));
        assert_eq!(w.early_credit(2 << 20), None);
        assert_eq!(w.consume(257, 0).unwrap().unwrap().window, u.window);
    }

    #[test]
    fn grouped_credit_matches_individual_frames_and_is_atomic_on_failure() {
        let mut grouped = SendWindow::new(Version::V2);
        let mut individual = SendWindow::new(Version::V2);
        grouped.commit_group(131072).unwrap();
        for n in [32768; 4] {
            individual.commit(n).unwrap();
        }
        assert_eq!(grouped.available(), individual.available());
        let remaining = grouped.available().unwrap();
        assert_eq!(grouped.commit_group(remaining + 1), Err(Error::Credit));
        assert_eq!(grouped.available().unwrap(), remaining);
        grouped.commit_group(remaining).unwrap();
        assert_eq!(grouped.available(), Ok(0));
    }

    #[test]
    fn serial_wrap_and_equal_ack() {
        let mut w = SendWindow {
            version: Version::V2,
            written: u32::MAX,
            peer: Update {
                consumed: u32::MAX - 1,
                window: 8,
            },
        };
        w.commit(2).unwrap();
        assert_eq!(w.available(), Ok(5));
        assert!(
            w.update(Update {
                consumed: 0,
                window: 1
            })
            .unwrap()
        );
        assert_eq!(w.available(), Ok(0));
        assert!(
            w.update(Update {
                consumed: 0,
                window: 9
            })
            .unwrap()
        );
        assert!(
            !w.update(Update {
                consumed: u32::MAX,
                window: 0
            })
            .unwrap()
        );
        assert_eq!(w.available(), Ok(8));
        w.update(Update {
            consumed: 2,
            window: 9,
        })
        .unwrap();
        assert_eq!(w.available(), Err(Error::ConsumedAhead));
    }
    #[test]
    fn signed_peer_window_matches_go() {
        let mut w = SendWindow::new(Version::V2);
        w.update(Update {
            consumed: 0,
            window: u32::MAX,
        })
        .unwrap();
        assert_eq!(w.available(), Ok(0));
        w.update(Update {
            consumed: 0,
            window: 8,
        })
        .unwrap();
        w.commit(1).unwrap();
        w.update(Update {
            consumed: 0,
            window: 1 << 31,
        })
        .unwrap();
        assert_eq!(w.available(), Ok(i32::MAX as u32));
    }
    #[test]
    fn first_shared_update_reserves_headroom_but_active_readers_can_grow() {
        let mut w = ReceiveWindow::ordinary(Version::V2, 2 << 20, 4 << 20).unwrap();
        let initial = w.consume_shared(512, 4 << 20, 4).unwrap().unwrap();
        assert_eq!(initial.window, 768 << 10);
        let sustained = w.consume_shared(384 << 10, 4 << 20, 4).unwrap().unwrap();
        assert_eq!(sustained.window, 2 << 20);
        let mut early = ReceiveWindow::ordinary(Version::V2, 2 << 20, 4 << 20).unwrap();
        let previous = early.early_credit(4 << 20).unwrap();
        let shared = early.consume_shared(512, 4 << 20, 4).unwrap().unwrap();
        assert_eq!(shared.consumed + shared.window, previous.window);
    }

    #[test]
    fn shared_pressure_limits_growth_and_restores_solo_credit() {
        let mut w = ReceiveWindow::ordinary(Version::V2, 16 << 20, 32 << 20).unwrap();
        let a = w.consume_shared(257, 20 << 20, 8).unwrap().unwrap();
        assert_eq!(a.window, 3 << 20);
        let b = w.consume_shared(1 << 20, 1 << 20, 32).unwrap().unwrap();
        assert_eq!(b.consumed + b.window, a.consumed + a.window);
        let c = w.consume_shared(1 << 20, 31 << 20, 1).unwrap().unwrap();
        assert_eq!(c.window, 16 << 20);
    }
    #[test]
    fn bulk_credit_requires_free_space_and_stays_bounded() {
        let mut w = ReceiveWindow::ordinary(Version::V2, 4 << 20, 4 << 20).unwrap();
        assert_eq!(w.consume(257, 4 << 20).unwrap().unwrap().window, 2 << 20);
        assert_eq!(w.consume(1 << 19, 0).unwrap().unwrap().window, 2 << 20);
        assert_eq!(
            w.consume(1 << 19, 3 << 20).unwrap().unwrap().window,
            3 << 20
        );
        assert_eq!(w.consume(1 << 19, 4 << 20).unwrap(), None);
        assert_eq!(
            w.consume(1 << 18, 4 << 20).unwrap().unwrap().window,
            3 << 20
        );
    }
    #[test]
    fn pressure_reclaims_credit_without_revoking_in_flight_bytes() {
        let mut w = ReceiveWindow::ordinary(Version::V2, 4 << 20, 4 << 20).unwrap();
        w.consume(257, 4 << 20).unwrap().unwrap();
        w.consume(1 << 19, 4 << 20).unwrap().unwrap();
        let mut prev = w.consume(3 << 18, 0).unwrap().unwrap();
        assert_eq!(prev.window, 3 << 20);
        for _ in 0..8 {
            let next = w.consume(prev.window / 4, 0).unwrap().unwrap();
            assert!(next.consumed + next.window >= prev.consumed + prev.window);
            prev = next;
        }
        assert_eq!(prev.window, 1 << 20);
        assert_eq!(
            w.consume(1 << 18, 4 << 20).unwrap().unwrap().window,
            3 << 20
        );
    }
    #[test]
    fn zero_after_wrap_is_an_update() {
        let mut w = ReceiveWindow::ordinary(Version::V2, 128, 256).unwrap();
        w.consumed = u32::MAX - 63;
        assert_eq!(w.consume(64, 0).unwrap().unwrap().consumed, 0);
    }

    #[test]
    fn small_window_updates_after_half_its_credit_is_consumed() {
        let mut w = ReceiveWindow::ordinary(Version::V2, 64, 256).unwrap();
        assert_eq!(w.consume(1, 0).unwrap().unwrap().window, 64);
        assert_eq!(w.consume(31, 0), Ok(None));
        assert_eq!(
            w.consume(1, 0),
            Ok(Some(Update {
                consumed: 33,
                window: 64
            }))
        );
    }
    #[test]
    fn headroom_and_half_window() {
        let mut w = ReceiveWindow::ordinary(Version::V2, 1 << 21, 1 << 21).unwrap();
        assert_eq!(w.consume(256, 0), Ok(None));
        assert_eq!(w.consume(1, 0).unwrap().unwrap().window, INITIAL_GRANT);
        assert_eq!(w.consume(INITIAL_GRANT / 2 - 1, 1 << 20), Ok(None));
        assert_eq!(w.consume(1, 1 << 20).unwrap().unwrap().window, 1 << 20);
        assert_eq!(w.consume(1 << 19, -1).unwrap().unwrap().window, 1 << 20);
    }
    #[test]
    fn v1_has_no_upd_and_session_debt_is_bounded() {
        let mut r = ReceiveWindow::ordinary(Version::V1, 1, 1).unwrap();
        let mut w = SendWindow::new(Version::V1);
        assert_eq!(r.consume(1, 1), Ok(None));
        assert_eq!(
            w.update(Update {
                consumed: 0,
                window: 1
            }),
            Err(Error::UpdateOnV1)
        );
        let mut b = Bucket::new(1).unwrap();
        assert_eq!(b.used(), 0);
        b.admit(u16::MAX).unwrap();
        assert_eq!(b.used(), u32::from(u16::MAX));
        assert_eq!(b.remaining(), -65534);
        assert_eq!(b.admit(1), Err(Error::Credit));
        assert_eq!(b.release(65536), Err(Error::Credit));
        assert!(!b.release(65534).unwrap());
        assert!(b.release(1).unwrap());
        assert_eq!(b.used(), 0);
    }
}
