use wssmux_protocol::{
    Body, Error, Frame, ReceiveWindow, StreamId, Update, Version, negotiate, parse_target,
};

fn hex(s: &str) -> Vec<u8> {
    assert!(s.len().is_multiple_of(2));
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn version(s: &str) -> Version {
    Version::try_from(s.parse::<u8>().unwrap()).unwrap()
}
fn header(s: &str) -> Option<&str> {
    (s != "absent").then_some(s)
}
fn replay(t: &[&str], step: usize) {
    let raw = hex(t[4]);
    let v = version(t[3]);
    let mut pending = Vec::new();
    let mut reconstructed = Vec::new();
    let mut expected = t[5].split('|');
    let mut window = ReceiveWindow::ordinary(v, 262144, 33554432).unwrap();
    let mut last_update = None;
    let mut first_data = true;
    for piece in raw.chunks(step) {
        pending.extend_from_slice(piece);
        loop {
            let (frame, tail) = match Frame::parse(v, &pending) {
                Ok(pair) => pair,
                Err(Error::Need(_)) => break,
                Err(e) => panic!("{t:?} {e:?}"),
            };
            let fields: Vec<_> = expected.next().unwrap().split(',').collect();
            assert_eq!(frame.id, StreamId(fields[1].parse().unwrap()));
            let len = fields[2].parse::<usize>().unwrap();
            let data;
            let want = match fields[0] {
                "SYN" => Body::Syn,
                "FIN" => Body::Fin,
                "NOP" => Body::Nop,
                "UPD" => Body::Update(Update {
                    consumed: fields[3].parse().unwrap(),
                    window: fields[4].parse().unwrap(),
                }),
                "PSH" => {
                    data = hex(fields[3]);
                    if t[2] == "server" {
                        if first_data {
                            assert_eq!(parse_target(&data).unwrap(), (&b"8080"[..], &[][..]));
                            first_data = false
                        }
                        if len == 248 {
                            assert_eq!(window.consume(247, 30000000), Ok(None));
                            last_update = window.consume(1, 30000000).unwrap();
                        } else {
                            assert_eq!(window.consume(len as u32, 30000000), Ok(None))
                        }
                    }
                    Body::Push(&data)
                }
                _ => panic!("unexpected Go command"),
            };
            assert_eq!(frame.body, want);
            let mut encoded = vec![0; 8 + len];
            assert_eq!(frame.encode(v, &mut encoded), Ok(8 + len));
            reconstructed.extend(encoded);
            let used = pending.len() - tail.len();
            pending.drain(..used);
        }
    }
    if t[1] == "framed2" && t[2] == "server" {
        assert_eq!(
            last_update,
            Some(Update {
                consumed: 257,
                window: 262144
            })
        );
    }
    assert!(pending.is_empty() && expected.next().is_none());
    assert_eq!(raw, reconstructed);
}
#[test]
fn sealed_go_inputs() {
    let mut counts = [0; 3];
    for line in include_str!("../../fixtures/go.tsv").lines() {
        let t: Vec<_> = line.split('\t').collect();
        match t[0] {
            "N" => {
                let pin = if t[2] == "0" {
                    None
                } else {
                    Some(version(t[2]))
                };
                let result = negotiate(pin, header(t[3]), header(t[4]));
                match t[5] {
                    "accept" => {
                        let v = result.unwrap();
                        assert_eq!(v.version, version(t[6]));
                        assert_eq!(v.floor.unwrap_or(0), t[7].parse::<u32>().unwrap());
                    }
                    "reject" => assert!(result.is_err(), "{}", t[1]),
                    _ => panic!("unexpected outcome"),
                }
                counts[0] += 1;
            }
            "P" => {
                let wire = hex(t[3]);
                for split in [1, 2, 7, 8, 65535] {
                    let mut read = Vec::new();
                    let mut result = Error::Need(8);
                    for chunk in wire.chunks(split) {
                        read.extend_from_slice(chunk);
                        result = Frame::parse(version(t[2]), &read).unwrap_err();
                        if !matches!(result, Error::Need(_)) {
                            break;
                        }
                    }
                    assert_eq!(
                        matches!(result, Error::Need(_)),
                        t[4] == "truncated",
                        "{}",
                        t[1]
                    );
                    counts[1] += 1;
                }
            }
            "T" => {
                for split in [1, 2, 3, 4, 5, 6, 7, 8, 32768] {
                    replay(&t, split);
                    counts[2] += 1;
                }
            }
            _ => panic!("unknown fixture"),
        }
    }
    assert_eq!(counts, [36, 100, 54]);
}
