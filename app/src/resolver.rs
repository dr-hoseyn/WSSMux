use std::{
    io,
    net::{SocketAddr, ToSocketAddrs},
    sync::{Arc, Mutex},
    thread,
};
use tokio::sync::{mpsc, oneshot};
use wssmux_transport::Deadline;

const MAX_WORKERS: usize = 16;

struct Lookup {
    host: String,
    budget: Deadline,
    reply: oneshot::Sender<io::Result<Vec<SocketAddr>>>,
}

#[derive(Default)]
pub(super) struct Resolver(Mutex<Option<mpsc::Sender<Lookup>>>);

impl Resolver {
    pub(super) async fn lookup(
        &self,
        host: &str,
        backend_parallel: usize,
        budget: Deadline,
    ) -> io::Result<Vec<SocketAddr>> {
        let queue = {
            let mut queue = self.0.lock().unwrap();
            if queue.is_none() {
                *queue = Some(Self::start(backend_parallel.min(MAX_WORKERS))?);
            }
            queue.as_ref().unwrap().clone()
        };
        let (reply, result) = oneshot::channel();
        queue
            .send(Lookup {
                host: host.to_owned(),
                budget,
                reply,
            })
            .await
            .map_err(io::Error::other)?;
        result.await.map_err(io::Error::other)?
    }

    fn start(workers: usize) -> io::Result<mpsc::Sender<Lookup>> {
        let (queue, receiver) = mpsc::channel::<Lookup>(workers);
        let receiver = Arc::new(Mutex::new(receiver));
        for index in 0..workers {
            let receiver = receiver.clone();
            // The system resolver cannot be interrupted. Detached workers don't
            // occupy Tokio's blocking pool or extend its shutdown.
            let worker = thread::Builder::new()
                .name("wssmux-dns".into())
                .spawn(move || {
                    loop {
                        let job = receiver.lock().unwrap().blocking_recv();
                        let Some(Lookup {
                            host,
                            reply,
                            budget,
                        }) = job
                        else {
                            break;
                        };
                        // The caller may not have polled its timeout yet.
                        if !reply.is_closed() && !budget.remaining().is_zero() {
                            let addresses = host.to_socket_addrs().map(Iterator::collect);
                            let _ = reply.send(addresses);
                        }
                    }
                });
            if let Err(error) = worker {
                if index == 0 {
                    return Err(error);
                }
                // Keep using the workers that already started.
                break;
            }
        }
        Ok(queue)
    }
}

#[test]
fn worker_skips_expired_jobs_with_a_live_receiver() {
    use std::time::Duration;
    let queue = Resolver::start(1).unwrap();
    for duration in [Duration::ZERO, Duration::from_secs(10)] {
        let (reply, result) = oneshot::channel();
        queue
            .blocking_send(Lookup {
                host: "127.0.0.1:80".into(),
                budget: Deadline::after(duration).unwrap(),
                reply,
            })
            .unwrap();
        if duration.is_zero() {
            assert!(result.blocking_recv().is_err());
        } else {
            assert_eq!(
                result.blocking_recv().unwrap().unwrap(),
                ["127.0.0.1:80".parse::<SocketAddr>().unwrap()]
            );
        }
    }
}
