#![no_main]
use libfuzzer_sys::fuzz_target;
use wssmux_protocol::{Frame, HEADER_LEN, Header, Version, parse_target};

fuzz_target!(|data: &[u8]| {
    for version in [Version::V1, Version::V2] {
        let mut input = data;
        while let Ok(header) = Header::parse(version, input) {
            assert_eq!(header.encode(), input[..HEADER_LEN]);
            let size = HEADER_LEN + header.body_len();
            let Ok((frame, rest)) = Frame::parse(version, input) else {
                assert!(input.len() < size);
                break;
            };
            assert_eq!(rest, &input[size..]);
            assert_eq!(frame.header(version).unwrap(), header);
            let mut encoded = vec![0; size];
            assert_eq!(frame.encode(version, &mut encoded).unwrap(), size);
            assert_eq!(encoded, input[..size]);
            input = rest;
        }
    }
    if let Ok((target, rest)) = parse_target(data) {
        assert_eq!(target, &data[2..2 + target.len()]);
        assert_eq!(rest, &data[2 + target.len()..]);
    }
});
