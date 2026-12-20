use wssmux_websocket::{
    frame::{Header, xor},
    *,
};

#[test]
fn lengths_and_incomplete_headers() {
    for mask in [None, Some([255, 0, 9, 83])] {
        for len in [
            0,
            1,
            124,
            125,
            126,
            127,
            255,
            256,
            65534,
            65535,
            65536,
            1 << 32,
            i64::MAX as u64,
        ] {
            let mut b = [0; 14];
            let h = Header {
                kind: Kind::Binary,
                fin: true,
                len,
                mask,
            };
            let n = h.encode(&mut b).unwrap();
            assert_eq!(
                n,
                match len {
                    0..=125 => 2,
                    126..=65535 => 4,
                    _ => 10,
                } + 4 * usize::from(mask.is_some())
            );
            for end in 0..n {
                assert_eq!(Header::parse(&b[..end], mask.is_some()).unwrap(), None)
            }
            assert_eq!(Header::parse(&b, mask.is_some()).unwrap(), Some((h, n)));
            assert!(Header::parse(&b, mask.is_none()).is_err())
        }
    }
}
#[test]
fn all_flag_and_opcode_bytes() {
    for first in 0u8..=255 {
        let expected = matches!(first,0..=2|128..=130|136..=138);
        assert_eq!(
            Header::parse(&[first, 0], false).is_ok(),
            expected,
            "{first:#x}"
        );
    }
    for b in [
        &[130, 126, 0, 125][..],
        &[130, 127, 0, 0, 0, 0, 0, 0, 255, 255],
        &[130, 127, 128],
        &[136, 1],
        &[137, 126],
        &[138, 127],
    ] {
        assert!(matches!(
            Header::parse(b, false),
            Err(Error::Protocol(1002))
        ))
    }
    for (kind, len, fin) in [
        (Kind::Ping, 0, false),
        (Kind::Pong, 126, true),
        (Kind::Close, 1, true),
        (Kind::Binary, 1 << 63, true),
    ] {
        assert!(
            Header {
                kind,
                len,
                fin,
                mask: None
            }
            .encode(&mut [0; 14])
            .is_err()
        )
    }
}
#[test]
fn close_code_space_and_reasons() {
    assert_eq!(close_code(&[]).unwrap(), None);
    for n in 0u16..=u16::MAX {
        assert_eq!(
            close_code(&n.to_be_bytes()).is_ok(),
            matches!(n,1000..=1003|1007..=1013|3000..=4999)
        );
    }
    assert_eq!(close_code(b"\x03\xe8thanks").unwrap(), Some(1000));
    assert!(matches!(
        close_code(&[3, 232, 0xed, 0xa0, 0x80]),
        Err(Error::Protocol(1007))
    ));
    assert!(close_code(&[3]).is_err());
    assert!(close_code(&[12; 126]).is_err())
}
#[test]
fn rfc_mask_and_chunk_offsets() {
    let key = [0x37, 0xfa, 0x21, 0x3d];
    let mut text = *b"Hello";
    xor(&mut text, key, 0);
    assert_eq!(text, [0x7f, 0x9f, 0x4d, 0x51, 0x58]);
    let src: Vec<u8> = (0..=255).cycle().take(65545).collect();
    for size in [1, 2, 3, 7, 125, 256, 16375, 16384, 65544] {
        let mut data = src.clone();
        for (i, c) in data.chunks_mut(size).enumerate() {
            xor(c, key, (i * size) as u64)
        }
        for (i, v) in data.iter().enumerate() {
            assert_eq!(*v, src[i] ^ key[i % 4])
        }
        xor(&mut data, key, 0);
        assert_eq!(data, src);
    }
}
