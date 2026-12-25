# Public TLS test fixtures

These public test certificates and keys let Rust build and test from a fresh checkout. They are for isolated test endpoints only. Never deploy them or trust this CA outside tests. The issuing CA key is discarded after generation.

The valid leaves are for `test.local`. The renewed leaf uses a different key, the expired leaf ended in 2021, and `wrong.der` is an unrelated CA. The valid leaves expire in 2049. To replace all the checked-in fixtures, run `sh fixtures/generate.sh --refresh-rust` with an OpenSSL version that supports `-not_before` and `-not_after` in both `req` and `x509`. Review the changes and rerun the Rust workspace tests.

Running the generator without an option creates short-lived certificates for the Python integration tests under `fixtures/lab-pki` and leaves these files alone.
