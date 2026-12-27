use std::{
    io,
    net::{SocketAddr, ToSocketAddrs},
    sync::{Arc, Mutex},
    thread,
};
use tokio::sync::{mpsc, oneshot};

const MAX_WORKERS: usize = 16;

struct Lookup {
    host: String,
    reply: oneshot::Sender<io::Result<Vec<SocketAddr>>>,
}

#[derive(Default)]
pub(super) struct Resolver(Mutex<Option<mpsc::Sender<Lookup>>>);

impl Resolver {
    pub(super) async fn lookup(
        &self,
        host: &str,
        backend_parallel: usize,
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
                        let Some(Lookup { host, reply }) = job else {
                            break;
                        };
                        if !reply.is_closed() {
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
