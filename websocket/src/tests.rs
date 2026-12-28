use super::*;
use std::time::Duration;
use wssmux_transport::{Deadline, Listener, RuntimeConfig, Supervisor, Tcp, runtime};

pub(super) fn run(f: impl Future<Output = ()>) {
    runtime(cfg()).unwrap().block_on(f);
}
pub(super) fn cfg() -> RuntimeConfig {
    RuntimeConfig::new(2, 8).unwrap()
}
pub(super) fn scope(g: &Supervisor, ms: u64) -> Scope {
    Scope::new(
        g.token(),
        Deadline::after(Duration::from_millis(ms)).unwrap(),
    )
}
pub(super) async fn pair(s: &mut Scope) -> (Tcp, Tcp) {
    let l = Listener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let c = Tcp::connect(l.local_addr().unwrap(), s).await.unwrap();
    (c, l.accept(s).await.unwrap())
}
async fn fixture(tail: &[u8], limits: Limits, s: &mut Scope) -> (Socket, Rx, Tx) {
    let (a, b) = pair(s).await;
    let (r, w) = a.split();
    let (rx, tx) = b.split();
    (Socket::open(r, tail, w, false, limits), rx, tx)
}
#[test]
fn fragmentation_utf8_controls_and_eof() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 3000);
        let (mut x, mut r, mut w) = fixture(
            b"\x01\x01\xf0\x89\x01!\x00\x02\x9f\x98\x80\x01\x80\x82\x04a",
            Limits::DATA,
            &mut s,
        )
        .await;
        let mut b = [0; 125];
        for (k, v, end) in [
            (Kind::Text, &[240][..], false),
            (Kind::Ping, b"!", true),
            (Kind::Text, &[159, 152], false),
            (Kind::Text, &[128], true),
            (Kind::Binary, b"a", false),
        ] {
            let part = x.next(&mut b, &mut s).await.unwrap();
            assert_eq!((part.kind, &b[..part.len], part.message_end), (k, v, end));
        }
        let mut pos = 0;
        while pos < 7 {
            let n = r.read(&mut b[pos..7], &mut s).await.unwrap();
            assert!(n > 0);
            pos += n
        }
        let (h, size) = Header::parse(&b[..7], true).unwrap().unwrap();
        assert_eq!(h.kind, Kind::Pong);
        assert_eq!(size, 6);
        xor(&mut b[6..7], h.mask.unwrap(), 0);
        assert_eq!(b[6], b'!');
        w.finish(&mut s).await.unwrap();
        assert!(matches!(
            x.next(&mut b, &mut s).await,
            Err(Error::Truncated)
        ));
        assert!(matches!(x.next(&mut b, &mut s).await, Err(Error::Closed)))
    })
}
#[test]
fn bad_sequences_and_declared_lengths_fail_before_body() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 3000);
        let small = Limits::new(4, 5).unwrap();
        let mut out = [0; 125];
        for (tail, good, code) in [
            (&b"\x80\x00"[..], 0, 1002),
            (&b"\x02\x00\x81\x00"[..], 1, 1002),
            (b"\x82\x05", 0, 1009),
            (b"\x02\x03abc\x80\x03", 1, 1009),
            (b"\x82\x7f\x7f\xff\xff\xff\xff\xff\xff\xff", 0, 1009),
            (b"\x81\x01\xf0", 0, 1007),
            (b"\x01\x01\xe2\x80\x01X", 1, 1007),
            (b"\x81\x02\xc0\xaf", 0, 1007),
            (b"\x88\x03\x03\xe8\xff", 0, 1007),
            (b"\x88\x02\x03\xed", 0, 1002),
            (b"\x88\x01", 0, 1002),
        ] {
            let (mut x, _r, _w) = fixture(tail, small, &mut s).await;
            for _ in 0..good {
                x.next(&mut out, &mut s).await.unwrap();
            }
            assert!(matches!(x.next(&mut out,&mut s).await,Err(Error::Protocol(k)) if k==code));
            assert!(matches!(
                x.writer.send(Kind::Binary, true, b"bad", &mut s).await,
                Err(Error::Closed)
            ));
        }
    })
}
#[test]
fn binary_path_handles_empty_fragments_and_rejects_text() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 3000);
        let (mut x, _r, _w) = fixture(
            b"\x82\0\x02\0\x8a\0\x80\x01a\x82\x01b\x81\x01X",
            Limits::DATA,
            &mut s,
        )
        .await;
        assert!(matches!(
            x.binary(&mut [0; 124], &mut s).await,
            Err(Error::InvalidBuffer)
        ));
        let mut b = [0; 125];
        for v in *b"ab" {
            assert_eq!(x.binary(&mut b, &mut s).await.unwrap(), 1);
            assert_eq!(b[0], v)
        }
        assert!(matches!(
            x.binary(&mut b, &mut s).await,
            Err(Error::Protocol(1003))
        ))
    })
}
#[test]
fn retry_partial_read_keeps_offset_and_control_prefix() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 3000);
        for (tail, rest) in [
            (&[0x89][..], &[3, 65, 66, 67][..]),
            (&[0x89, 3, 65][..], &[66, 67][..]),
        ] {
            let (mut x, _r, mut w) = fixture(tail, Limits::DATA, &mut s).await;
            let mut b = [0; 125];
            assert!(
                matches!(x.next(&mut b,&mut scope(&g,25)).await,Err(Error::Io(e)) if e.kind()==io::ErrorKind::TimedOut)
            );
            all(&mut w, rest, &mut s).await.unwrap();
            let part = x.next(&mut b, &mut s).await.unwrap();
            assert_eq!((part.kind, &b[..part.len]), (Kind::Ping, &b"ABC"[..]));
        }
    })
}
#[test]
fn writer_validation_does_not_commit_invalid_frames() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 3000);
        let (mut x, _r, _w) = fixture(&[], Limits::new(3, 5).unwrap(), &mut s).await;
        for (k, fin, b) in [
            (Kind::Close, true, &[3][..]),
            (Kind::Ping, false, b"bad"),
            (Kind::Pong, true, &[0; 126]),
            (Kind::Continuation, true, b""),
            (Kind::Binary, true, b"1234"),
        ] {
            assert!(matches!(
                x.writer.send(k, fin, b, &mut s).await,
                Err(Error::Protocol(_))
            ));
        }
        x.writer
            .send(Kind::Text, false, b"a\xe2", &mut s)
            .await
            .unwrap();
        assert!(matches!(
            x.writer
                .send(Kind::Continuation, true, b"bad", &mut s)
                .await,
            Err(Error::Protocol(1007))
        ));
        x.writer
            .send(Kind::Continuation, true, b"\x82\xac", &mut s)
            .await
            .unwrap();
        x.writer.close(1000, "ok", &mut s).await.unwrap();
        assert!(matches!(
            x.writer.close(1000, "", &mut s).await,
            Err(Error::Closed)
        ))
    })
}
#[test]
fn stage_two_payloads_over_real_upgrades_and_simultaneous_close() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 8000);
        let mut t = scope(&g, 8000);
        let (a, b) = pair(&mut s).await;
        let server = tokio::spawn(async move {
            let mut x = accept(Link::plain(b), "token", Options::default(), &mut t)
                .await
                .unwrap()
                .admit(true, &mut t)
                .await
                .unwrap()
                .framed()
                .unwrap();
            let mut count = 0;
            let mut data = [0; 125];
            while count < 4 {
                let p = x.next(&mut data, &mut t).await.unwrap();
                assert_eq!(p.kind, Kind::Binary);
                x.writer
                    .send(Kind::Binary, true, &data[..p.len], &mut t)
                    .await
                    .unwrap();
                if p.message_end {
                    count += 1
                }
            }
            x.shutdown(1000, &mut t).await.unwrap()
        });
        let mut y = connect(
            Link::plain(a),
            "test.local",
            "/tunnel/local",
            "token",
            Options::default(),
            &mut s,
        )
        .await
        .unwrap()
        .framed()
        .unwrap();
        let mut count = 0;
        for line in include_str!("../../fixtures/go.tsv")
            .lines()
            .filter(|l| l.starts_with("T\tframed"))
        {
            let hex = line.split('\t').nth(4).unwrap();
            let data: Vec<_> = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect();
            y.writer
                .send(Kind::Binary, false, &data[..1], &mut s)
                .await
                .unwrap();
            y.writer
                .send(Kind::Continuation, true, &data[1..], &mut s)
                .await
                .unwrap();
            let mut out = [0; 128];
            let mut received = Vec::new();
            while received.len() < data.len() {
                let n = y.binary(&mut out, &mut s).await.unwrap();
                assert!(n > 0);
                received.extend_from_slice(&out[..n])
            }
            assert_eq!(received, data);
            count += 1;
        }
        assert_eq!(count, 4);
        y.shutdown(1000, &mut s).await.unwrap();
        server.await.unwrap();
    })
}
#[test]
fn cancelled_started_write_is_terminal() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 3000);
        let (mut x, _r, _w) = fixture(&[], Limits::DATA, &mut s).await;
        let b = vec![5; 32 << 20];
        {
            let mut f = std::pin::pin!(x.writer.send(Kind::Binary, true, &b, &mut s));
            std::future::poll_fn(|cx| {
                assert!(f.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
        }
        assert!(matches!(
            x.writer.send(Kind::Binary, true, b"X", &mut s).await,
            Err(Error::Closed)
        ));
    })
}

#[test]
fn masked_copy_preserves_offsets_and_tail() {
    let src: Vec<_> = (0..32769).map(|i| i as u8).collect();
    let key = [73, 128, 0, 255];
    for n in [0, 1, 2, 3, 4, 5, 125, 126, 16383, 16384, 32769] {
        for offset in (0..8).chain([u64::MAX - 1, u64::MAX]) {
            let mut dst = vec![0; n];
            frame::copy_masked(&mut dst, &src[..n], key, offset);
            for (i, &v) in dst.iter().enumerate() {
                assert_eq!(v, src[i] ^ key[((offset % 4) as usize + i) % 4]);
            }
            xor(&mut dst, key, offset);
            assert_eq!(dst, src[..n]);
        }
    }
}

#[test]
fn buffered_mask_continues_across_direct_reads() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 3000);
        let (a, b) = pair(&mut s).await;
        let (rx, tx) = a.split();
        let (_peer_rx, mut peer) = b.split();
        let payload: Vec<_> = (0..512).map(|i| i as u8).collect();
        let mut wire = vec![0x82, 0xfe, 2, 0, 7, 11, 13, 17];
        for (i, &v) in payload.iter().enumerate() {
            wire.push(v ^ [7, 11, 13, 17][i % 4]);
        }
        let (prefix, rest) = wire.split_at(8 + 259);
        let mut socket = Socket::open(rx, prefix, tx, true, Limits::DATA);
        let mut buf = [0; 125];
        for (start, n) in [(0, 125), (125, 125), (250, 9)] {
            let part = socket.reader.receive(&mut buf, &mut s).await.unwrap();
            assert_eq!(part.len, n);
            assert!(!part.frame_end);
            assert_eq!(buf[..n], payload[start..start + n]);
        }
        all(&mut peer, rest, &mut s).await.unwrap();
        peer.flush(&mut s).await.unwrap();
        let mut pos = 259;
        while pos < payload.len() {
            let part = socket.reader.receive(&mut buf, &mut s).await.unwrap();
            assert!(part.len > 0);
            assert_eq!(buf[..part.len], payload[pos..pos + part.len]);
            pos += part.len;
            assert_eq!(part.message_end, pos == payload.len());
        }
    })
}

async fn socket_pair(s: &mut Scope, limits: Limits) -> (Socket, Socket) {
    let (a, b) = pair(s).await;
    let socket = |tcp: Tcp, server| {
        let (rx, tx) = tcp.split();
        Socket::open(rx, &[], tx, server, limits)
    };
    (socket(a, false), socket(b, true))
}

#[test]
fn control_buffers_fit_maximum_messages_and_pipelined_upgrade_bytes() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 3000);
        let (mut client, mut server) = socket_pair(&mut s, Limits::CONTROL).await;
        let mut buf = [0; 1024];
        for (src, dst) in [
            (&mut client.writer, &mut server.reader),
            (&mut server.writer, &mut client.reader),
        ] {
            assert_eq!(dst.input.buf.len(), 2048);
            src.send(Kind::Binary, true, &[99; 1024], &mut s)
                .await
                .unwrap();
            assert!(src.scratch.len() <= 2048);
            let mut n = 0;
            loop {
                let part = dst.receive(&mut buf, &mut s).await.unwrap();
                assert!(buf[..part.len].iter().all(|&b| b == 99));
                n += part.len;
                if part.message_end {
                    break;
                }
            }
            assert_eq!(n, 1024);
        }
        let tail = [0x82, 1, 42].repeat(800);
        let (mut socket, _r, _w) = fixture(&tail, Limits::CONTROL, &mut s).await;
        for _ in 0..800 {
            let part = socket.next(&mut buf, &mut s).await.unwrap();
            assert!(part.message_end);
            assert_eq!(&buf[..part.len], &[42]);
        }
    })
}

#[test]
fn packed_buffers_grow_only_for_payloads() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 3000);
        let (mut client, mut server) = socket_pair(&mut s, Limits::DATA).await;
        for (src, dst) in [
            (&mut client.writer, &mut server.reader),
            (&mut server.writer, &mut client.reader),
        ] {
            src.pack_prefix();
            assert_eq!(src.scratch.len(), SMALL_FRAME);
            for (n, capacity) in [
                (8, SMALL_FRAME),
                (256, SMALL_FRAME),
                (257, SMALL_FRAME),
                (512, STEP),
                (STEP, 2 * STEP),
                (2 * STEP, 4 * STEP),
                (4 * STEP, PACKED_FRAME),
                (8, PACKED_FRAME),
            ] {
                let payload = vec![0x55; n];
                src.send(Kind::Binary, true, &payload, &mut s)
                    .await
                    .unwrap();
                assert_eq!(src.scratch.len(), capacity);
                let mut buf = [0; 4096];
                let mut received = Vec::new();
                loop {
                    let part = dst.receive(&mut buf, &mut s).await.unwrap();
                    received.extend_from_slice(&buf[..part.len]);
                    if part.message_end {
                        break;
                    }
                }
                assert_eq!(received, payload);
            }
            src.trim_idle_scratch();
            assert_eq!(src.scratch.len(), STEP);
            for n in [0, 125, 126, 4095, 4096, 16384, 65520, 65536] {
                let payload: Vec<_> = (0..n).map(|i| i as u8).collect();
                let (first, rest) = payload.split_at(n.min(13));
                let (second, tail) = rest.split_at(rest.len() / 2);
                src.send_parts([first, second, tail], &mut s).await.unwrap();
                let mut got = Vec::new();
                let mut buf = [0; 4096];
                loop {
                    let part = dst.receive(&mut buf, &mut s).await.unwrap();
                    got.extend_from_slice(&buf[..part.len]);
                    if part.message_end {
                        break;
                    }
                }
                assert_eq!(got, payload);
            }
            assert_eq!(src.scratch.len() > STEP, src.client);
            src.trim_idle_scratch();
            assert_eq!(src.scratch.len(), STEP);
        }
    })
}

#[test]
fn binary_batches_validate_lengths_and_preserve_frame_boundaries() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 3000);
        let (mut client, mut server) = socket_pair(&mut s, Limits::DATA).await;
        for (src, dst) in [
            (&mut client.writer, &mut server.reader),
            (&mut server.writer, &mut client.reader),
        ] {
            src.pack_prefix();
            for len in [2, 4] {
                assert!(matches!(
                    src.send_binary_parts(len, [b"abc".as_slice()], &mut s)
                        .await,
                    Err(Error::InvalidBuffer)
                ));
            }
            assert!(matches!(
                src.send_binary_parts(65537, [], &mut s).await,
                Err(Error::Protocol(1009))
            ));
            for (n, chunk) in [(0, 1), (125, 9), (126, 11), (32736, 8185), (65536, 8192)] {
                let payload: Vec<_> = (0..n).map(|i| i as u8).collect();
                src.send_binary_parts(n, payload.chunks(chunk), &mut s)
                    .await
                    .unwrap();
                let mut buf = [0; 4096];
                let mut got = Vec::new();
                loop {
                    let part = dst.receive(&mut buf, &mut s).await.unwrap();
                    assert_eq!(part.kind, Kind::Binary);
                    got.extend_from_slice(&buf[..part.len]);
                    if part.frame_end {
                        assert!(part.message_end);
                        break;
                    }
                }
                assert_eq!(got, payload);
            }
        }
    })
}
