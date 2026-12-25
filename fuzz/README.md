# Parser fuzzing

Run from the repository root on Linux with a C++ compiler, Python 3 and Rust nightly.

```sh
rustup toolchain install nightly --profile minimal
cargo +nightly install cargo-fuzz --version 0.13.2 --locked
python3 fuzz/seed.py
for target in websocket_frame http_upgrade smux; do
  cargo +nightly fuzz run "$target" -- -runs=10000 -max_len=65536 -timeout=5
done
```

The WebSocket target checks canonical header encoding, masked payloads and fragmented messages. The HTTP target exercises server request and client response validation with synthetic credentials. The smux target checks v1 and v2 frame boundaries, round trips and target prefixes. The targets use the production parsers without starting network services.

The separate fuzz workspace keeps libFuzzer out of the service build. Generated corpora and crash artifacts stay local. To replay a failure, pass its file after the target name, for example `cargo +nightly fuzz run smux fuzz/artifacts/smux/crash-...`.
