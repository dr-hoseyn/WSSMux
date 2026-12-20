# Experimental striped downloads

The feature is off by default. It targets large downloads over high-RTT
paths with random loss. A download can use two independent TCP congestion
windows. A missing packet on one carrier can still delay in-order delivery.
Uploads, target selection and proxy headers stay on the primary stream.

## Setup

Build this revision on both ends. The v0.2.0 installer supplies an older
binary that rejects the `stripe` key. Edit existing keys without duplicating
them. For one simultaneous download use the following on both ends.

```toml
version = "2"
stripe = true
sessions = 2
```

Set `pool = 2` on the client. The four-user experiment used `sessions = 8`
on both ends and `pool = 8` on the client. Check the files with
`wssmux check --config FILE`. Remove the key before reverting to an older
binary. Leave the feature disabled for ordinary traffic until you have
measured your workload.

The server selects an idle, healthy second carrier from the same control
generation. A missing spare or unsupported peer uses ordinary forwarding.
No extra carrier is dialed specifically for a pair. The server status
counter `striped` counts paired setups after both prefixes have been sent.
A paired user consumes two client admission permits and two stream slots,
but still has a single backend TCP connection. Account for the extra
carrier sockets, per-stream credit, TLS work and idle heartbeats when
setting capacity. At the client limit a missing permit can abort setup.

## Wire behavior

Both authenticated endpoints must negotiate framed WSS, smux v2,
stream resets and `X-Backpack-Mux-Stripe: 1`. Each stream begins with
two zero bytes (an otherwise invalid empty target), a lane index (0 or 1)
and the same random 16-byte identifier. Only lane 0 then sends a normal
target and application upload. Lane 1 immediately half-closes its upload.
The receiver pairs streams within a single control generation before
validating the target and dialing once. The existing 15-second target
deadline includes pairing.

The download alternates 65,536-byte runs, starting on lane 0. Each read is
bounded by the remaining run length. Short responses can flow immediately.
Both download halves must close cleanly. Losing a carrier during a paired
transfer terminates the connection. The tunnel does not replay user data.

## Results

| Build | RTT | Loss | Users | Baseline Mbps | Striped Mbps | Change | 95% interval |
|---|---:|---:|---:|---:|---:|---:|---:|
| bdc6bc4 | 20 ms | 0% | 4 | 1235.0071 | 1518.9646 | +22.99% | [+4.35%, +43.72%] |
| bdc6bc4 | 160 ms | 3% | 1 | 0.6169 | 1.1169 | +81.06% | [+69.34%, +92.61%] |
| bdc6bc4 | 160 ms | 5% | 1 | 0.3963 | 0.6863 | +73.17% | [+60.57%, +86.15%] |
| 0190526 | 20 ms | 0% | 4 | 969.7075 | 1245.2237 | +28.41% | [-2.69%, +65.77%] |
| 0190526 | 160 ms | 3% | 1 | 0.5995 | 1.0981 | +83.17% | [+68.52%, +99.84%] |
| 0190526 | 160 ms | 5% | 1 | 0.4024 | 0.7180 | +78.42% | [+66.34%, +91.05%] |
| 0190526 | 160 ms | 3% | 4 | 2.0521 | 3.6687 | +78.78% | [+69.28%, +87.83%] |
| 0190526 | 160 ms | 5% | 4 | 1.4263 | 2.4943 | +74.88% | [+64.44%, +84.30%] |
| efdd229 | 20 ms | 0% | 4 | 1117.6891 | 1550.0208 | +38.68% | [-0.10%, +93.45%] |
| efdd229 | 160 ms | 3% | 1 | 0.6181 | 1.1648 | +88.46% | [+67.18%, +115.58%] |
| efdd229 | 160 ms | 5% | 1 | 0.4092 | 0.6927 | +69.29% | [+54.29%, +83.72%] |
| efdd229 | 160 ms | 3% | 4 | 2.0196 | 3.5324 | +74.91% | [+66.52%, +82.55%] |
| efdd229 | 160 ms | 5% | 4 | 1.4381 | 2.2360 | +55.49% | [+45.85%, +64.41%] |

Each row compares a release build of 9907fde with a release build of the
listed revision on the same GitHub runner. Both builds started with the same
number of established carriers (two per user), and only the candidate used
striping. This is a different capacity setting from the earlier pool-one
tests. The 20 ms case used four users and 32 MiB each. Each 160 ms case
used 1 MiB per user and independent random loss in both directions. Each
scenario had 12 trials per build. The clean runs alternated build order
serially with four measured batches per trial. Loss trials ran concurrently
in separate namespaces with three measured batches per trial. Every batch
checked data and EOF. We excluded one warm-up per trial. Mbps is total
verified bits divided by summed wall time. Intervals use 10,000 bootstrap
resamples of matched trials. They omit systematic runner effects.

- [First trial](https://github.com/dr-hoseyn/WSSMux/actions/runs/50682542970)
  used bdc6bc4 and seeds 81–92. [CSV](../results/stripe-first.csv).
- [Expanded repeat](https://github.com/dr-hoseyn/WSSMux/actions/runs/50682884964)
  used 0190526 and seeds 81–92, adding four-user loss trials and a
  paired setup counter. [CSV](../results/stripe-repeat.csv).
- [Independent seeds](https://github.com/dr-hoseyn/WSSMux/actions/runs/50683277265)
  used efdd229 and seeds 93–104 after cancellation and deadline changes.
  [CSV](../results/stripe-final.csv).

All lossy cases improved in both expanded runs. The clean four-user
point estimate improved in all three runs, but two intervals included
zero. Treat clean-link gains as uncertain. The server recorded 720 of
720 paired setups in the expanded repeat and 714 of 720 with independent
seeds, including warm-ups. The latter counted 46 of 48 solo and 188 of
192 four-user setups at 5% loss. All transfers are included in the rates.
The CSV repeats trial-wide counts on each row. Empty counts mean the
counter was unavailable or the feature was disabled.

These measurements cover simulated downloads. They do not measure upload
speed, bandwidth sharing with unrelated TCP flows, or a live international
route. To reproduce the final comparison from this branch, run

```sh
gh workflow run wan.yml --ref codex/striped-wan -f baseline="$(git rev-parse 9907fde)" -f stripe=true -f first_seed=93
gh run download RUN_ID -p 'trials-*' -D logs
python3 tests/paired.py logs rates.csv
```
