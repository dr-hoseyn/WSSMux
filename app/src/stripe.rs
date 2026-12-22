//! Optional two-carrier relay. Target metadata always stays on lane zero.
use super::*;
use std::collections::HashMap;
use tokio::sync::{OwnedSemaphorePermit, oneshot};
use tokio::time::{Instant, timeout_at};

// A bounded per-listener cache. Evicted histories remain valid for in-flight relays.
#[derive(Default)]
pub(super) struct Histories(std::collections::VecDeque<(std::net::IpAddr, Arc<History>)>);
impl Histories {
    pub fn get(&mut self, ip: std::net::IpAddr) -> Arc<History> {
        let history = if let Some(index) = self.0.iter().position(|(key, _)| *key == ip) {
            self.0.remove(index).unwrap().1
        } else {
            if self.0.len() >= 256 {
                self.0.pop_front();
            }
            Arc::new(History::default())
        };
        self.0.push_back((ip, history.clone()));
        history
    }
}

#[derive(Default)]
pub(super) struct History {
    recent: std::sync::atomic::AtomicU8,
    first_used: std::sync::atomic::AtomicBool,
    trials: std::sync::atomic::AtomicU8,
    slow_trial: std::sync::atomic::AtomicBool,
    single_rate: std::sync::atomic::AtomicU32,
    paired_rate: std::sync::atomic::AtomicU32,
}

impl History {
    pub fn should_pair(&self, first: bool) -> bool {
        if first
            && !self
                .first_used
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            return true;
        }
        self.expects_bulk()
    }
    pub fn expects_bulk(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let recent = self.recent.load(Relaxed);
        let trial = self.slow_trial.swap(false, Relaxed);
        if recent != 7 {
            return trial;
        }
        let ticket = self.trials.fetch_add(1, Relaxed) % 8;
        let single = u64::from(self.single_rate.load(Relaxed));
        let paired = u64::from(self.paired_rate.load(Relaxed));
        // Keep a single-lane control sample, and occasionally retry a pair
        // after an unfavorable comparison to follow changing routes.
        ticket == 0 || (ticket < 4 && single > 0 && paired * 4 >= single * 5)
    }

    pub fn record(&self, bytes: u64, elapsed: Duration, paired: bool) {
        use std::sync::atomic::Ordering::Relaxed;
        let bulk = bytes >= 2 * 1024 * 1024 && elapsed >= Duration::from_millis(300);
        // One early trial for a long, slow single-lane transfer. Keep the
        // normal comparison gate once we have measured a paired response.
        self.slow_trial.store(
            bulk && !paired
                && elapsed >= Duration::from_secs(8)
                && bytes / elapsed.as_secs() < (1 << 20)
                && self.paired_rate.load(Relaxed) == 0,
            Relaxed,
        );
        let _ = self
            .recent
            .try_update(Relaxed, Relaxed, |v| Some((v << 1 | u8::from(bulk)) & 7));
        if bytes >= 2 * 1024 * 1024 && !elapsed.is_zero() {
            let rate = (u128::from(bytes) * 1000 / elapsed.as_millis().max(1))
                .min(u128::from(u32::MAX)) as u32;
            let sample = if paired {
                &self.paired_rate
            } else {
                &self.single_rate
            };
            let _ = sample.try_update(Relaxed, Relaxed, |v| {
                Some(if v == 0 { rate } else { v.midpoint(rate) })
            });
        }
    }
}

pub(super) type Key = [u8; 16];
pub(super) type Lane = (Stream, OwnedSemaphorePermit, u8, Stop);
type Waiters = HashMap<Key, Option<oneshot::Sender<Lane>>>;

// Shared only by authenticated carriers of one control generation.
#[derive(Default)]
pub(super) struct Pairs(Mutex<Waiters>, Mutex<HashMap<Key, oneshot::Sender<Lane>>>);
struct BulkPending<'a>(&'a Pairs, Key);
impl Drop for BulkPending<'_> {
    fn drop(&mut self) {
        self.0.1.lock().unwrap().remove(&self.1);
    }
}

struct Pending<'a> {
    pairs: &'a Pairs,
    key: Key,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.pairs.0.lock().unwrap().remove(&self.key);
    }
}

// Both endpoints count only download payload. The dialer writes the
// decision byte only when there is data beyond the first MiB.
pub(super) const OFFER: usize = 512 * 1024;
pub(super) const SWITCH: usize = 1024 * 1024;
pub(super) async fn start_bulk(first: &Stream) -> Result<Key> {
    use ring::rand::{SecureRandom, SystemRandom};
    let mut key = [0; 16];
    SystemRandom::new()
        .fill(&mut key)
        .map_err(|_| "bulk ID unavailable")?;
    bulk_header(first, key, 4).await?;
    Ok(key)
}
pub(super) async fn bulk_header(st: &Stream, key: Key, role: u8) -> Result<()> {
    let mut header = [0; 19];
    header[2] = role;
    header[3..].copy_from_slice(&key);
    st.write_relay(&header).await?;
    Ok(())
}
pub(super) enum Backend<'a> {
    Single,
    Pair(&'a Stream, bool),
    Bulk(oneshot::Receiver<Lane>),
}
pub(super) async fn prefix(first: &Stream, second: &Stream, duplex: bool) -> Result<()> {
    use ring::rand::{SecureRandom, SystemRandom};
    // A zero-length target is invalid in the legacy protocol.
    let mut header = [0; 19];
    SystemRandom::new()
        .fill(&mut header[3..])
        .map_err(|_| "stripe ID unavailable")?;
    header[2] = if duplex { 2 } else { 0 };
    first.write_relay(&header).await?;
    header[2] |= 1;
    second.write_relay(&header).await?;
    if !duplex {
        second.close_write().await?;
    }
    Ok(())
}

pub(super) async fn serve(
    app: &App,
    stream: Stream,
    permit: OwnedSemaphorePermit,
    stop: Stop,
    pairs: &Pairs,
    capabilities: (bool, bool),
    allow_upload: bool,
) -> Result<()> {
    let limit = Instant::now() + Duration::from_secs(15);
    let mut len = [0; 2];
    timeout_at(limit, relay::exact(&stream, &mut len)).await??;
    if len != [0; 2] {
        return relay::backend(app, &stream, stop, len, Backend::Single, limit).await;
    }
    if !capabilities.0 {
        return Err("unnegotiated stripe".into());
    }
    let mut header = [0; 17];
    timeout_at(limit, relay::exact(&stream, &mut header)).await??;
    let role = header[0];
    if capabilities.1 && matches!(role, 4 | 5) {
        let key: Key = header[1..].try_into()?;
        if role == 5 {
            if timeout_at(limit, stream.read(&mut [0])).await?? != 0 {
                return Err("secondary upload".into());
            }
            // A late offer after primary completion is harmless.
            if let Some(tx) = pairs.1.lock().unwrap().remove(&key) {
                let _ = tx.send((stream, permit, role, stop));
            }
            return Ok(());
        }
        let (tx, rx) = oneshot::channel();
        {
            let mut map = pairs.1.lock().unwrap();
            let std::collections::hash_map::Entry::Vacant(slot) = map.entry(key) else {
                return Err("duplicate bulk key".into());
            };
            slot.insert(tx);
        }
        let _pending = BulkPending(pairs, key);
        timeout_at(limit, relay::exact(&stream, &mut len)).await??;
        return relay::backend(app, &stream, stop, len, Backend::Bulk(rx), limit).await;
    }
    let duplex = role & 2 != 0;
    if role > 3 || (duplex && !allow_upload) {
        return Err("unknown stripe lane".into());
    }
    let key: Key = header[1..].try_into()?;
    let rx = {
        let mut map = pairs.0.lock().unwrap();
        if let Some(slot) = map.get_mut(&key) {
            let tx = slot.take().ok_or("stripe already joined")?;
            return tx
                .send((stream, permit, role, stop))
                .map_err(|_| "stripe expired".into());
        }
        let (tx, rx) = oneshot::channel();
        map.insert(key, Some(tx));
        rx
    };
    let _pending = Pending { pairs, key };
    let (other, _other_permit, other_role, mut partner) = timeout_at(limit, rx).await??;
    if role ^ other_role != 1 {
        return Err("duplicate stripe lane".into());
    }
    let (first, second) = if role & 1 == 0 {
        (stream, other)
    } else {
        (other, stream)
    };
    partner
        .until(async {
            if !duplex && timeout_at(limit, second.read(&mut [0])).await?? != 0 {
                return Err("unexpected secondary upload".into());
            }
            timeout_at(limit, relay::exact(&first, &mut len)).await??;
            relay::backend(
                app,
                &first,
                stop,
                len,
                Backend::Pair(&second, duplex),
                limit,
            )
            .await
        })
        .await?
}

// Alternate fixed-size runs, independent of application read boundaries.
// Neither side waits for a full run before forwarding a short response.
pub(super) struct Cursor<'a> {
    lanes: [&'a Stream; 2],
    left: usize,
}

impl<'a> Cursor<'a> {
    pub const RUN: usize = 64 * 1024;

    pub fn new(first: &'a Stream, second: Option<&'a Stream>) -> Self {
        Self {
            lanes: [first, second.unwrap_or(first)],
            left: if second.is_some() {
                Self::RUN
            } else {
                usize::MAX
            },
        }
    }

    pub fn current(&self) -> &'a Stream {
        self.lanes[0]
    }

    pub fn cap(&self, n: usize) -> usize {
        self.left.min(n)
    }

    pub fn advance(&mut self, n: usize) {
        if self.left != usize::MAX {
            self.left -= n;
            if self.left == 0 {
                self.lanes.swap(0, 1);
                self.left = Self::RUN;
            }
        }
    }

    pub async fn finish(&self) -> Result<()> {
        if self.left != usize::MAX && self.lanes[1].read(&mut [0]).await? != 0 {
            return Err("unexpected stripe tail".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_trial_is_opt_in_and_consumed_once() {
        let h = History::default();
        assert!(!h.should_pair(false));
        assert!(h.should_pair(true));
        assert!(!h.should_pair(true));
    }
    #[test]
    fn slow_download_allows_one_early_trial() {
        let history = History::default();
        history.record(2 << 20, Duration::from_secs(9), false);
        assert!(history.expects_bulk());
        assert!(!history.expects_bulk());
        history.record(2 << 20, Duration::from_secs(10), true);
        assert!(!history.expects_bulk());
    }
    #[test]
    fn isolate_sources_and_bound_history() {
        let mut cache = Histories::default();
        let first = cache.get([10, 0, 0, 1].into());
        for _ in 0..3 {
            first.record(2 << 20, Duration::from_secs(1), false);
        }
        assert!(!cache.get([10, 0, 0, 2].into()).expects_bulk());
        assert!(cache.get([10, 0, 0, 1].into()).expects_bulk());
        for i in 0..=255 {
            cache.get([10, 0, 1, i].into());
        }
        assert_eq!(cache.0.len(), 256);
        assert!(!Arc::ptr_eq(&first, &cache.get([10, 0, 0, 1].into())));
    }
    #[test]
    fn require_streak_and_rate_gain_before_frequent_pairing() {
        let history = History::default();
        for _ in 0..3 {
            assert!(!history.expects_bulk());
            history.record(2 << 20, Duration::from_secs(1), false);
        }
        assert_eq!((0..8).filter(|_| history.expects_bulk()).count(), 1);
        history.record(2 << 20, Duration::from_millis(500), true);
        assert_eq!((0..8).filter(|_| history.expects_bulk()).count(), 4);
        history.record(1 << 20, Duration::from_secs(2), false);
        assert!(!history.expects_bulk());
    }

    #[test]
    fn slow_pairs_get_only_probe_traffic() {
        let history = History::default();
        for _ in 0..2 {
            history.record(2 << 20, Duration::from_secs(1), false);
        }
        history.record(2 << 20, Duration::from_secs(2), true);
        assert_eq!((0..16).filter(|_| history.expects_bulk()).count(), 2);
        history.record(200, Duration::from_secs(1), false);
        assert!(!history.expects_bulk());
    }
}
