use wssmux_protocol::*;
#[test]
fn target_is_big_endian() {
    for n in [0, 1, 255, 256, 65535] {
        let data = vec![0x37; n];
        let mut raw = target_prefix(&data).unwrap().to_vec();
        assert_eq!(raw, (n as u16).to_be_bytes());
        raw.extend(&data);
        assert_eq!(parse_target(&raw[..raw.len() - 1]), Err(Error::Need(1)));
        raw.push(42);
        assert_eq!(parse_target(&raw).unwrap(), (data.as_slice(), &[42][..]));
    }
    assert_eq!(target_prefix(&vec![0; 65536]), Err(Error::Length));
}
#[test]
fn all_lengths_and_opcodes() {
    for version in [Version::V1, Version::V2] {
        for len in 0..=u16::MAX {
            let id = StreamId(u32::from(len) * 65537);
            let h = Header::new(version, Command::Push, id, usize::from(len)).unwrap();
            assert_eq!(Header::parse(version, &h.encode()), Ok(h));
        }
        for op in 0..=u8::MAX {
            let input = [version as u8, op, 0, 0, 0, 0, 0, 0];
            assert_eq!(Header::parse(version, &input).is_ok(), op <= 3);
        }
    }
}
#[test]
fn all_prefixes_preserve_incomplete_input_and_short_output() {
    let data = vec![0x7f; MAX_BODY];
    let frame = Frame {
        id: StreamId(u32::MAX),
        body: Body::Push(&data),
    };
    let mut raw = vec![99; 8 + MAX_BODY];
    assert_eq!(
        frame.encode(Version::V2, &mut raw[..MAX_BODY]),
        Err(Error::Need(8))
    );
    assert!(raw.iter().all(|n| *n == 99));
    frame.encode(Version::V2, &mut raw).unwrap();
    for i in 0..raw.len() {
        assert!(matches!(
            Frame::parse(Version::V2, &raw[..i]),
            Err(Error::Need(_))
        ));
    }
    assert_eq!(Frame::parse(Version::V2, &raw).unwrap().0, frame);
    assert_eq!(
        Header::new(Version::V1, Command::Push, StreamId(0), usize::MAX),
        Err(Error::Length)
    );
}
#[test]
fn reproducible_untrusted_input_is_panic_free() {
    let mut state = 0x9a71_d230_u32;
    for len in 0..40000 {
        let mut raw = [0; 48];
        for b in &mut raw {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            *b = (state >> 16) as u8;
        }
        if len % 3 == 0 {
            raw[0] = 2;
            raw[1] = 2;
            raw[2] = (len % 32) as u8;
            raw[3] = 0
        }
        let bytes = &raw[..len % 49];
        if let Ok((f, rest)) = Frame::parse(Version::V2, bytes) {
            let mut out = [0; 48];
            let n = f.encode(Version::V2, &mut out).unwrap();
            assert_eq!(&out[..n], &bytes[..bytes.len() - rest.len()]);
        }
    }
}
