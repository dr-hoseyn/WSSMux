use super::*;
use crate::tests::{cfg, pair, run, scope};
use wssmux_transport::Supervisor;
const SAMPLE: &str = "GET /tunnel/x HTTP/1.1\r\nHost: test.local\r\nAuthorization: Bearer token\r\nConnection: keep-alive, Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: binary\r\n";
#[test]
fn server_auth_and_header_ambiguity() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 5000);
        let (a, _b) = pair(&mut s).await;
        let link = Link::plain(a);
        for (from, to) in [
            ("token", "wrong"),
            ("Bearer token", ""),
            ("GET", "POST"),
            ("1.1", "1.0"),
            ("/tunnel", "/unknown"),
            ("test.local", "bad host"),
            ("13", "12"),
            ("keep-alive, Upgrade", "not-upgrade"),
            ("websocket", "websocket2"),
            ("binary", "other"),
            ("dGhlIHNhbXBsZSBub25jZQ==", "AAAA"),
            ("Host", "Bad"),
            ("binary", "binary\r\nTransfer-Encoding: chunked"),
            ("binary", "binary\r\nContent-Length: 1"),
            ("binary", "binary\r\nAuthorization: token"),
            ("binary", "binary\r\nHost: two"),
            ("binary", "binary\r\nX-Backpack-Mux-Versions: 1,3"),
            (
                "binary",
                "binary\r\nX-Backpack-Mux-Versions: 2\r\nX-Backpack-Mux-Pool: 0",
            ),
        ] {
            let bad = format!("{}\r\n", SAMPLE.replace(from, to));
            assert!(
                response(&link.handshake, bad.as_bytes(), "token", Options::default()).is_err(),
                "accepted {to}"
            )
        }
        let good = format!("{SAMPLE}Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n");
        let (head, _, raw, _) = response(
            &link.handshake,
            good.as_bytes(),
            "token",
            Options::default(),
        )
        .unwrap();
        assert!(!raw && !head.contains("Extensions"));
        assert!(head.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo="));
        assert!(lines(b"HTTP/1.1 101\n\r\n").is_err());
        assert!(route("/tunnel\r\nx").is_err());
        assert!(!host_ok("a\r\n"));
    })
}
#[test]
fn bounded_header_and_early_data() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 5000);
        for n in [HTTP_LIMIT, HTTP_LIMIT + 1] {
            let (a, b) = pair(&mut s).await;
            let mut h = format!("{SAMPLE}X-Fill: ");
            h.push_str(&"X".repeat(n - h.len() - 4));
            h.push_str("\r\n\r\n");
            let mut t = scope(&g, 5000);
            let job = tokio::spawn(async move {
                let (_r, mut w) = a.split();
                all(&mut w, h.as_bytes(), &mut t).await.unwrap()
            });
            let res = accept(Link::plain(b), "token", Options::default(), &mut s).await;
            assert_eq!(res.is_ok(), n == HTTP_LIMIT);
            job.await.unwrap()
        }
        let (a, b) = pair(&mut s).await;
        let (_r, mut w) = a.split();
        all(&mut w, format!("{SAMPLE}\r\nextra").as_bytes(), &mut s)
            .await
            .unwrap();
        assert!(matches!(
            accept(Link::plain(b), "token", Options::default(), &mut s).await,
            Err(Error::Handshake)
        ));
    })
}
#[test]
fn client_response_selection_and_proofs() {
    let key = "dGhlIHNhbXBsZSBub25jZQ==";
    let ok = format!(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {}\r\n",
        accept_key(key)
    );
    let decode = |s: &str, path: Route, opts: Options, proof: Option<&str>| {
        validate_response(
            s.as_bytes(),
            key,
            path,
            opts,
            proof.map(ServerProof::Expected),
            true,
        )
    };
    let opts = Options::default();
    let framed = format!("{ok}Sec-WebSocket-Protocol: binary\r\n\r\n");
    let raw = format!("{ok}\r\n");
    assert!(decode(&framed, Route::Data, opts, None).is_ok());
    assert!(decode(&framed, Route::Control, opts, None).is_err());
    assert!(decode(&raw, Route::Data, opts, None).is_err());
    let fast = Options {
        heartbeat_3s: true,
        ..opts
    };
    let mux = Options {
        data_heartbeat_4s: true,
        ..opts
    };
    let data = format!(
        "{ok}Sec-WebSocket-Protocol: binary\r\nX-Backpack-Mux-Version: 2\r\nX-Backpack-Mux-Heartbeat: 4\r\n\r\n"
    );
    let reset = Options {
        stream_reset: true,
        ..opts
    };
    let flag = data.replace("Heartbeat: 4", "Reset: 1");
    assert!(
        decode(&flag, Route::Data, reset, None)
            .unwrap()
            .0
            .stream_reset
    );
    assert!(
        !decode(&flag, Route::Data, mux, None)
            .unwrap()
            .0
            .stream_reset
    );
    assert!(
        !decode(&data, Route::Data, reset, None)
            .unwrap()
            .0
            .stream_reset
    );
    let duplicate = flag.replace("Reset: 1", "Reset: 1\r\nX-Backpack-Mux-Reset: 1");
    assert!(decode(&duplicate, Route::Data, reset, None).is_err());
    let selected_mux = |s: &str, o| decode(s, Route::Data, o, None).unwrap().0.data_heartbeat_4s;
    assert!(selected_mux(&data, mux));
    let repeated = data.replace(
        "Heartbeat: 4",
        "Heartbeat: 4\r\nX-Backpack-Mux-Heartbeat: 4",
    );
    assert!(decode(&repeated, Route::Data, mux, None).is_err());
    assert!(!selected_mux(&data, opts));
    assert!(!selected_mux(&framed, mux));
    assert!(!selected_mux(&data.replace(": 4", ": 3"), mux));
    assert!(
        !validate_response(data.as_bytes(), key, Route::Data, mux, None, false)
            .unwrap()
            .0
            .data_heartbeat_4s
    );
    let offer = format!("{ok}X-Backpack-Control-Heartbeat: 3\r\n\r\n");
    let selected = |s: &str, o| decode(s, Route::Control, o, None).unwrap().0.heartbeat_3s;
    assert!(selected(&offer, fast));
    assert!(!selected(&raw, fast));
    assert!(!selected(&offer, opts));
    assert!(!selected(&offer.replace(": 3", ": 5"), fast));
    assert!(
        !validate_response(offer.as_bytes(), key, Route::Control, fast, None, false)
            .unwrap()
            .0
            .heartbeat_3s
    );
    assert!(decode(&raw, Route::Probe, opts, None).is_err());
    assert!(
        decode(
            &raw,
            Route::Data,
            Options {
                allow_raw: true,
                ..opts
            },
            None
        )
        .unwrap()
        .1
    );
    assert!(matches!(
        decode(&framed, Route::Data, opts, Some("secret")),
        Err(Error::Authentication)
    ));
    for (from, to) in [
        ("binary", "ignored"),
        ("101", "200"),
        ("Upgrade:", "Other:"),
        ("Connection:", "Other:"),
        ("s3pPL", "wrong"),
        ("binary", "binary\r\nSec-WebSocket-Extensions: gzip"),
    ] {
        assert!(decode(&framed.replace(from, to), Route::Data, opts, None).is_err())
    }
    for limited in [true, false] {
        let header = if limited {
            "X-Backpack-Mux-Capacity: exhausted\r\n"
        } else {
            ""
        };
        let e = decode(
            &format!("HTTP/1.1 503 Busy\r\n{header}\r\n"),
            Route::Data,
            opts,
            None,
        )
        .unwrap_err();
        assert!(matches!(
            (limited, e),
            (true, Error::Capacity) | (false, Error::Unavailable)
        ));
    }
}
#[test]
fn raw_input_only_buffers_the_upgrade_tail() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 5000);
        for tail in [b"".as_slice(), b"abc"] {
            let (a, b) = pair(&mut s).await;
            let (rx, _tx) = a.split();
            let (_rx, mut tx) = b.split();
            let mut input = Input::raw(rx, tail);
            assert_eq!(input.buf.len(), tail.len());
            all(&mut tx, b"z", &mut s).await.unwrap();
            let mut out = [0; 1];
            for &byte in tail.iter().chain(b"z") {
                assert_eq!(input.read(&mut out, &mut s).await.unwrap(), 1);
                assert_eq!(out[0], byte);
            }
        }
    })
}

#[test]
fn client_keeps_prefetched_payload() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 5000);
        for raw in [true, false] {
            let (a, b) = pair(&mut s).await;
            let mut t = scope(&g, 5000);
            let job = tokio::spawn(async move {
                let (mut rx, mut tx) = b.split();
                let (head, _) = head(&mut rx, &mut t).await.unwrap();
                let request = std::str::from_utf8(&head).unwrap();
                let key = request
                    .lines()
                    .find_map(|s| s.strip_prefix("Sec-WebSocket-Key: "))
                    .unwrap();
                assert!(valid_key(key));
                let protocol = if raw {
                    ""
                } else {
                    "Sec-WebSocket-Protocol: binary\r\n"
                };
                let mut data=format!("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {}\r\n{protocol}\r\n",accept_key(key)).into_bytes();
                if !raw {
                    data.extend_from_slice(&[130, 3])
                }
                data.extend_from_slice(b"abc");
                all(&mut tx, &data, &mut t).await.unwrap();
            });
            let c = connect(
                Link::plain(a),
                "test.local",
                "/tunnel",
                "token",
                Options {
                    allow_raw: true,
                    ..Options::default()
                },
                &mut s,
            )
            .await
            .unwrap();
            let mut out = [0; 125];
            let mut bytes = Vec::new();
            match c.carrier {
                Carrier::Raw(mut r, _) => {
                    assert!(raw);
                    assert_eq!(r.buf.len(), r.pending().len());
                    while bytes.len() < 3 {
                        let n = r.read(&mut out, &mut s).await.unwrap();
                        assert!(n > 0);
                        bytes.extend_from_slice(&out[..n])
                    }
                }
                Carrier::Framed(mut ws) => {
                    assert!(!raw);
                    while bytes.len() < 3 {
                        let n = ws.binary(&mut out, &mut s).await.unwrap();
                        assert!(n > 0);
                        bytes.extend_from_slice(&out[..n])
                    }
                }
            }
            assert_eq!(bytes, b"abc");
            job.await.unwrap()
        }
    })
}

#[test]
fn credit_preference_preserves_legacy_offers_and_pins() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 5000);
        let (a, _b) = pair(&mut s).await;
        let mut link = Link::plain(a);
        link.handshake.secure = true;
        link.handshake.binding = Some([7; 32]);
        let base = SAMPLE.replace(
            "Bearer token",
            &format!("Bearer {}", proof("token", &[7; 32], false)),
        );
        for (offer, pin, resume, want) in [
            ("2,1", None, true, Version::V2),
            ("1,2", None, true, Version::V1),
            ("2,1", None, false, Version::V1),
            ("2,1", Some(Version::V1), true, Version::V1),
            ("1,2", Some(Version::V2), true, Version::V2),
            ("1", None, true, Version::V1),
        ] {
            let req = format!(
                "{base}{MUX}Versions: {offer}\r\n{MUX}Admission: 1\r\n{MUX}Heartbeat: 4\r\n{RESUME}: 1\r\n\r\n"
            );
            let opts = Options {
                version: pin,
                resume,
                admission: true,
                data_heartbeat_4s: true,
                ..Default::default()
            };
            let (_, info, _, _) = response(&link.handshake, req.as_bytes(), "token", opts).unwrap();
            assert_eq!(info.version, want);
        }
    })
}

#[test]
fn wsmux_negotiates_resume_only_on_data() {
    run(async {
        let g = Supervisor::new(cfg());
        for path in ["/channel", "/tunnel/example", "/probe"] {
            let mut s = scope(&g, 5000);
            let mut t = scope(&g, 5000);
            let (a, b) = pair(&mut s).await;
            let opts = Options {
                version: Some(Version::V2),
                stripe: true,
                stripe_upload: true,
                stream_reset: true,
                admission: true,
                data_heartbeat_4s: true,
                heartbeat_3s: true,
                probe_payload: true,
                resume: true,
                ..Default::default()
            };
            let server = tokio::spawn(async move {
                accept(Link::wsmux(b), "shared", opts, &mut t)
                    .await
                    .unwrap()
                    .admit(true, &mut t)
                    .await
                    .unwrap()
            });
            let c = connect(Link::wsmux(a), "ws.test", path, "shared", opts, &mut s)
                .await
                .unwrap();
            let b = server.await.unwrap();
            for info in [c.info, b.info] {
                assert_eq!(info.ticket.is_some(), info.route == Route::Data);
                match info.route {
                    Route::Data => assert!(
                        info.stripe
                            && info.stripe_upload
                            && info.stream_reset
                            && info.admission
                            && info.data_heartbeat_4s
                    ),
                    Route::Control => assert!(info.heartbeat_3s),
                    Route::Probe => assert!(info.probe_payload),
                }
            }
        }
    })
}

#[test]
fn immediate_probe_requires_an_offer_and_acceptance() {
    run(async {
        let g = Supervisor::new(cfg());
        for (client, server, payload, path) in [
            (true, true, true, "/probe"),
            (true, false, true, "/probe"),
            (false, true, true, "/probe"),
            (false, false, true, "/probe"),
            (true, true, false, "/probe"),
            (true, true, true, "/channel"),
            (true, true, true, "/tunnel/test"),
        ] {
            let mut s = scope(&g, 5000);
            let mut t = scope(&g, 5000);
            let (a, b) = pair(&mut s).await;
            let opts = Options {
                probe_payload: payload,
                ..Default::default()
            };
            let link = |tcp, push| {
                let l = Link::wsmux(tcp);
                if push { l.with_probe_push() } else { l }
            };
            let remote = tokio::spawn(async move {
                accept(link(b, server), "shared", opts, &mut t)
                    .await
                    .unwrap()
                    .admit(true, &mut t)
                    .await
                    .unwrap()
            });
            let up = connect(link(a, client), "ws.test", path, "shared", opts, &mut s)
                .await
                .unwrap();
            for side in [up, remote.await.unwrap()] {
                assert_eq!(side.info.probe_payload, path == "/probe" && payload);
                assert_eq!(
                    side.probe_push(),
                    path == "/probe" && payload && client && server
                );
            }
        }
    })
}

#[test]
fn wsmux_rejects_bad_token_before_admission() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 5000);
        let mut t = scope(&g, 5000);
        let (a, b) = pair(&mut s).await;
        let server = tokio::spawn(async move {
            accept_if(
                Link::wsmux(b),
                "expected",
                Options::default(),
                &mut t,
                |_| panic!("unexpected admission"),
            )
            .await
        });
        assert!(
            connect(
                Link::wsmux(a),
                "ws.test",
                "/channel",
                "wrong",
                Options::default(),
                &mut s
            )
            .await
            .is_err()
        );
        assert!(matches!(server.await.unwrap(), Err(Error::Authentication)));
    })
}
#[test]
fn ipv6_request_host_uses_brackets() {
    for (input, expected) in [
        ("::1", "[::1]"),
        ("[::1]:8443", "[::1]:8443"),
        ("127.0.0.1", "127.0.0.1"),
        ("test.local", "test.local"),
    ] {
        assert_eq!(request_host(input), expected);
    }
}

#[test]
fn wsmux_does_not_send_token_or_accept_an_unsigned_upgrade() {
    run(async {
        let g = Supervisor::new(cfg());
        let mut s = scope(&g, 5000);
        let mut t = scope(&g, 5000);
        let (a, b) = pair(&mut s).await;
        let secret = "dont-send-this-token";
        let server = tokio::spawn(async move {
            let mut link = Link::wsmux(b);
            ws_challenge(&mut link, None, &mut t).await.unwrap();
            let (data, _) = head(&mut link.rx, &mut t).await.unwrap();
            assert!(!data.windows(secret.len()).any(|w| w == secret.as_bytes()));
            let (res, _, _, _) =
                response(&link.handshake, &data, secret, Options::default()).unwrap();
            let modified = String::from_utf8(data.to_vec())
                .unwrap()
                .replace("\r\n\r\n", "\r\nX-WSSMux-Resume: 1\r\n\r\n");
            assert!(matches!(
                response(
                    &link.handshake,
                    modified.as_bytes(),
                    secret,
                    Options::default()
                ),
                Err(Error::Authentication)
            ));
            link.handshake.challenge = Some([0; 32]);
            assert!(matches!(
                response(&link.handshake, &data, secret, Options::default()),
                Err(Error::Authentication)
            ));
            let unsigned = res.split("X-Backpack-Proof:").next().unwrap().to_owned() + "\r\n";
            send_head(&mut link.tx, &unsigned, &mut t).await.unwrap();
        });
        assert!(matches!(
            connect(
                Link::wsmux(a),
                "ws.test",
                "/channel",
                secret,
                Options::default(),
                &mut s
            )
            .await,
            Err(Error::Authentication)
        ));
        server.await.unwrap();
    })
}

#[test]
fn tls_rejoin_offsets_require_a_ticket_and_echo_exactly() {
    run(async {
        let g = Supervisor::new(cfg());
        for pos in [None, Some(0), Some(1u64 << 40)] {
            let mut s = scope(&g, 5000);
            let mut t = scope(&g, 5000);
            let (a, b) = pair(&mut s).await;
            let bind = |mut link: Link| {
                link.handshake.secure = true;
                link.handshake.binding = Some([7; 32]);
                link
            };
            let opts = Options {
                version: Some(Version::V2),
                admission: true,
                data_heartbeat_4s: true,
                resume: true,
                ..Default::default()
            };
            let server = tokio::spawn(async move {
                accept(bind(Link::plain(b)), "shared", opts, &mut t)
                    .await
                    .unwrap()
                    .admit(true, &mut t)
                    .await
                    .unwrap()
            });
            let client = connect(
                bind(Link::plain(a)),
                "test.local",
                "/tunnel/resume",
                "shared",
                Options {
                    rejoin: Some(Ticket::issue().unwrap()),
                    rejoin_offset: pos,
                    ..opts
                },
                &mut s,
            )
            .await
            .unwrap();
            for side in [client, server.await.unwrap()] {
                assert!(side.info.rejoining);
                assert_eq!(side.framed().unwrap().rejoin_offset, pos);
            }
        }
    })
}
