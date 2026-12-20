use wssmux_engine::{
    buffer::{Budget, Payload},
    config::SessionLimits,
    protocol::*,
    session::*,
};
fn session(role: Role, generation: u64) -> Session {
    Session::ordinary(
        CarrierId(generation.try_into().unwrap()),
        role,
        Version::V2,
        SessionLimits::new(4, 3, 1024, 262144, 262144).unwrap(),
    )
    .unwrap()
}
fn data(b: &Budget, n: usize) -> Payload {
    b.try_buffer(n).unwrap().freeze(n).unwrap()
}
#[test]
fn pressure_clears_only_when_both_gates_are_open() {
    let b = Budget::new(8).unwrap();
    let mut s = Session::ordinary(
        CarrierId(1.try_into().unwrap()),
        Role::Server,
        Version::V1,
        SessionLimits::new(1, 2, 8, 2, 2).unwrap(),
    )
    .unwrap();
    let k = s.open().unwrap();
    s.push(k.id(), data(&b, 1)).unwrap();
    s.push(k.id(), data(&b, 4)).unwrap();
    assert!(!s.read(k, 1).unwrap().unwrap().resumed);
    assert!(!s.read(k, 2).unwrap().unwrap().resumed);
    assert!(s.read(k, 1).unwrap().unwrap().resumed);
    s.abort();
    assert_eq!(b.used(), 0);
}
#[test]
fn queued_work_does_not_transfer_to_reopened_peer_id() {
    use wssmux_engine::{
        channel::{Write, channel},
        config::RuntimeConfig,
        runtime::build,
    };
    build(RuntimeConfig::new(1, 1).unwrap())
        .unwrap()
        .block_on(async {
            let mut s = session(Role::Client, 1);
            let b = Budget::new(8).unwrap();
            let (tx, mut rx) = channel(2, 8).unwrap();
            let key = s.accept(StreamId(3)).unwrap().unwrap();
            tx.try_send(Write {
                key,
                data: data(&b, 8),
            })
            .unwrap();
            s.retire(key).unwrap();
            let next = s.accept(key.id()).unwrap().unwrap();
            let stale = rx.recv().await.unwrap();
            assert_eq!(s.write_limit(stale.key), Err(StateError::Unknown));
            assert!(s.write_limit(next).is_ok());
            drop(stale);
            assert_eq!(b.used(), 0);
        });
}

#[test]
fn carrier_hands_off_capabilities_without_shared_lock() {
    let (r, _remote) = tokio::io::duplex(8);
    let (read, write) = tokio::io::split(r);
    let c = Carrier::new(session(Role::Server, 1), read, write);
    let (mut owner, _input, _output) = c.into_parts();
    assert_eq!(owner.open().unwrap().id(), StreamId(3));
}
#[test]
fn ids_and_stale_callbacks() {
    let mut client = session(Role::Client, 1);
    assert_eq!(client.open(), Err(StateError::WrongRole));
    let id = StreamId(0);
    let original = client.accept(id).unwrap().unwrap();
    assert_eq!(client.accept(id), Ok(None));
    client.retire(original).unwrap();
    let now = client.accept(id).unwrap().unwrap();
    assert_ne!(original, now);
    assert_eq!(client.retire(original), Err(StateError::Unknown));
    assert!(client.stream(now).is_some());
    let mut replacement = session(Role::Client, 2);
    let fresh = replacement.accept(id).unwrap().unwrap();
    assert_eq!(replacement.finish_write(original), Err(StateError::Unknown));
    assert!(!replacement.stream(fresh).unwrap().local_fin());
    let mut server = session(Role::Server, 1);
    assert_eq!(server.accept(StreamId(2)), Err(StateError::WrongRole));
    assert_eq!(Ids::new(Role::Client).allocate(), Ok(StreamId(2)));
}
#[test]
fn half_close_both_orders_and_draining() {
    for peer_first in [true, false] {
        let b = Budget::new(300).unwrap();
        let mut s = session(Role::Server, 5);
        let k = s.open().unwrap();
        assert!(matches!(s.push(k.id(), data(&b, 257)), Ok(Ingress::Queued)));
        s.drain();
        assert_eq!(s.open(), Err(StateError::Inactive));
        if peer_first {
            assert!(s.peer_fin(k.id()).unwrap());
            assert!(!s.peer_fin(k.id()).unwrap());
            assert_eq!(s.write_limit(k), Ok(1024));
            s.wrote(k, 1).unwrap();
        }
        assert!(s.finish_write(k).unwrap());
        assert!(!s.finish_write(k).unwrap());
        assert_eq!(s.write_limit(k), Err(StateError::WriteClosed));
        if !peer_first {
            assert!(s.peer_fin(k.id()).unwrap());
        }
        assert!(matches!(
            s.push(k.id(), data(&b, 3)),
            Ok(Ingress::Discarded)
        ));
        assert_eq!(s.stream(k).unwrap().unread(), 257);
        let partial = s.read(k, 256).unwrap().unwrap();
        assert_eq!(partial.update, None);
        assert_eq!(s.buffered(), 1);
        assert_eq!(s.phase(), Phase::Draining);
        let last = s.read(k, 1).unwrap().unwrap();
        assert_eq!(s.phase(), Phase::Closed);
        assert_eq!((s.len(), s.buffered(), b.used()), (0, 0, 257));
        drop((last, partial));
        assert_eq!(b.used(), 0);
    }
}
#[test]
fn interrupted_session_only_keeps_completed_tail() {
    let b = Budget::new(200).unwrap();
    let mut s = session(Role::Server, 1);
    let a = s.open().unwrap();
    let z = s.open().unwrap();
    for k in [a, z] {
        s.schedule(k).unwrap();
        s.push(k.id(), data(&b, 100)).unwrap();
    }
    s.peer_fin(a.id()).unwrap();
    assert_eq!(s.interrupt(), Ok(1));
    assert_eq!(s.phase(), Phase::Interrupted);
    assert!(s.stream(z).is_none());
    assert_eq!(s.next_ready(), None);
    assert_eq!(s.buffered(), 100);
    assert_eq!(b.used(), 100);
    assert_eq!(s.read(a, 100).unwrap().unwrap().data.as_ref().len(), 100);
    assert_eq!(s.phase(), Phase::Closed);
    assert_eq!(b.used(), 0);
}
#[test]
fn scheduler_is_bounded_coalesced_and_rotates() {
    let mut s = session(Role::Server, 1);
    let peers: Vec<_> = (0..4).map(|_| s.open().unwrap()).collect();
    assert_eq!(s.open(), Err(StateError::Capacity));
    for k in &peers {
        assert!(s.schedule(*k).unwrap());
        assert!(!s.schedule(*k).unwrap())
    }
    for i in 0..4096 {
        let k = s.next_ready().unwrap();
        assert_eq!(k, peers[i % 4]);
        s.schedule(k).unwrap();
    }
    s.retire(peers[0]).unwrap();
    assert_eq!(s.next_ready(), Some(peers[1]));
    let next = s.open().unwrap();
    assert_eq!(next.id(), StreamId(11));
    s.abort();
    assert!(s.is_empty());
    assert_eq!(s.next_ready(), None);
}
#[test]
fn limits_and_ownership_under_repeated_pressure() {
    let b = Budget::new(8).unwrap();
    let mut s = session(Role::Server, 1);
    for _ in 0..1024 {
        let k = s.open().unwrap();
        for _ in 0..3 {
            assert!(matches!(s.push(k.id(), data(&b, 1)), Ok(Ingress::Queued)))
        }
        let Ingress::Blocked(held) = s.push(k.id(), data(&b, 1)).unwrap() else {
            panic!()
        };
        assert!(s.read(k, 1).unwrap().unwrap().resumed);
        assert!(matches!(s.push(k.id(), held), Ok(Ingress::Queued)));
        s.retire(k).unwrap();
        assert_eq!((s.buffered(), s.len(), b.used()), (0, 0, 0));
    }
}
#[test]
fn signed_debt_and_physical_reservations_are_independent() {
    let b = Budget::new(65536).unwrap();
    let mut s = Session::ordinary(
        CarrierId(1.try_into().unwrap()),
        Role::Server,
        Version::V1,
        SessionLimits::new(2, 8, 2, 1, 1).unwrap(),
    )
    .unwrap();
    let a = s.open().unwrap();
    let z = s.open().unwrap();
    s.push(a.id(), data(&b, 65535)).unwrap();
    let Ingress::Blocked(retry) = s.push(z.id(), data(&b, 1)).unwrap() else {
        panic!()
    };
    assert_eq!(s.buffered(), 65535);
    assert!(!s.read(a, 65534).unwrap().unwrap().resumed);
    assert!(s.read(a, 1).unwrap().unwrap().resumed);
    s.push(z.id(), retry).unwrap();
    assert_eq!(
        s.update(
            z.id(),
            Update {
                consumed: 0,
                window: 1
            }
        ),
        Err(StateError::Wire(Error::UpdateOnV1))
    );
    s.abort();
    assert_eq!((s.buffered(), b.used()), (0, 0));
}
#[test]
fn updates_and_partial_writes_use_committed_payload() {
    let mut s = session(Role::Server, 1);
    let k = s.open().unwrap();
    assert_eq!(s.wrote(k, 1025), Err(StateError::Range));
    s.wrote(k, 9).unwrap();
    let upd = Update {
        consumed: 1,
        window: 10,
    };
    assert!(s.update(k.id(), upd).unwrap());
    assert_eq!(s.write_limit(k), Ok(2));
    assert!(
        !s.update(
            k.id(),
            Update {
                consumed: 0,
                window: 20
            }
        )
        .unwrap()
    );
    s.wrote(k, 2).unwrap();
    assert_eq!(s.write_limit(k), Ok(0));
    assert!(
        s.update(
            k.id(),
            Update {
                consumed: 11,
                window: 8000
            }
        )
        .unwrap()
    );
    assert_eq!(s.write_limit(k), Ok(1024));
}
#[cfg(feature = "diagnostics")]
#[test]
fn diagnostics_sample_the_owner_on_demand() {
    use wssmux_engine::{
        channel::{Write, channel},
        diagnostics::Counters,
    };
    let b = Budget::new(8).unwrap();
    let (tx, _rx) = channel(2, 8).unwrap();
    let mut s = session(Role::Server, 1);
    let k = s.open().unwrap();
    s.push(k.id(), data(&b, 2)).unwrap();
    tx.try_send(Write {
        key: k,
        data: data(&b, 3),
    })
    .unwrap();
    let mut obs = Counters::default();
    obs.backpressure();
    obs.recovered();
    let snap = obs.snapshot(&s, &tx, &b);
    assert_eq!(
        (
            snap.streams,
            snap.buffered,
            snap.queue_items,
            snap.queue_bytes,
            snap.reserved
        ),
        (1, 2, 1, 3, 5)
    );
    assert_eq!((snap.recoveries, snap.pressure), (1, 1));
    assert_eq!(obs.stream(&s, k), Some((false, false, 2)));
    s.abort();
    assert!(obs.stream(&s, k).is_none());
}
