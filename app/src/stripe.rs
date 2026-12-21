//! Optional two-carrier download. The upload and target stay on lane zero.
use super::*;
use std::collections::HashMap;
use tokio::sync::{OwnedSemaphorePermit, oneshot};
use tokio::time::{Instant, timeout_at};

// One bounded history per mapped listener. Learn only from clean downloads.
#[derive(Default)]
pub(super) struct History(std::sync::atomic::AtomicU8);

impl History {
    pub fn expects_bulk(&self) -> bool {
        let recent = self.0.load(std::sync::atomic::Ordering::Relaxed);
        recent & 1 != 0 && recent.count_ones() >= 2
    }

    pub fn record(&self, bytes: u64, elapsed: Duration) {
        use std::sync::atomic::Ordering::Relaxed;
        let bulk = bytes >= 1024 * 1024 && elapsed >= Duration::from_millis(200);
        let _ = self
            .0
            .fetch_update(Relaxed, Relaxed, |v| Some((v << 1 | u8::from(bulk)) & 7));
    }
}

type Key = [u8; 16];
type Lane = (Stream, OwnedSemaphorePermit, u8, Stop);
type Waiters = HashMap<Key, Option<oneshot::Sender<Lane>>>;

// Shared only by authenticated carriers of one control generation.
#[derive(Default)]
pub(super) struct Pairs(Mutex<Waiters>);

struct Pending<'a> {
    pairs: &'a Pairs,
    key: Key,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.pairs.0.lock().unwrap().remove(&self.key);
    }
}

pub(super) async fn prefix(first: &Stream, second: &Stream) -> Result<()> {
    use ring::rand::{SecureRandom, SystemRandom};
    // A zero-length target is invalid in the legacy protocol.
    let mut header = [0; 19];
    SystemRandom::new()
        .fill(&mut header[3..])
        .map_err(|_| "stripe ID unavailable")?;
    first.write_relay(&header).await?;
    header[2] = 1;
    second.write_relay(&header).await?;
    second.close_write().await?;
    Ok(())
}

pub(super) async fn serve(
    app: &App,
    stream: Stream,
    permit: OwnedSemaphorePermit,
    stop: Stop,
    pairs: &Pairs,
    enabled: bool,
) -> Result<()> {
    let limit = Instant::now() + Duration::from_secs(15);
    let mut len = [0; 2];
    timeout_at(limit, relay::exact(&stream, &mut len)).await??;
    if len != [0; 2] {
        return relay::backend(app, &stream, stop, len, None, limit).await;
    }
    if !enabled {
        return Err("unnegotiated stripe".into());
    }
    let mut header = [0; 17];
    timeout_at(limit, relay::exact(&stream, &mut header)).await??;
    let role = header[0];
    if role > 1 {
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
    if role == other_role {
        return Err("duplicate stripe lane".into());
    }
    let (first, second) = if role == 0 {
        (stream, other)
    } else {
        (other, stream)
    };
    partner
        .until(async {
            if timeout_at(limit, second.read(&mut [0])).await?? != 0 {
                return Err("unexpected secondary upload".into());
            }
            timeout_at(limit, relay::exact(&first, &mut len)).await??;
            relay::backend(app, &first, stop, len, Some(&second), limit).await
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
    const RUN: usize = 64 * 1024;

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
