# Two-guest outage test

Run this optional acceptance test on a development machine with Python 3.10+, pycdlib,
QEMU for x86_64 with TCG, and a trusted Ubuntu 24.04 amd64 cloud image in qcow2 format.
Use a clean image with cloud-init enabled and no saved instance state. The image must
already contain Python 3, runuser and systemd. Supply a tested Linux x86_64 WSSMux
executable. The guest does not need to download packages.

From a source checkout, generate disposable fixtures and select an unused log directory.

```sh
sh fixtures/generate.sh
python3 -Bu tests/two_guests.py /path/to/noble-server-cloudimg-amd64.img \
  /path/to/wssmux /path/to/new-log-directory
```

An optional `--qemu` selects the emulator executable. Allow up to 15 minutes plus
shutdown time. Each machine uses 576 MiB of guest RAM and two virtual CPUs. Keep the
serial logs private because they include guest boot diagnostics. The harness uses
temporary cloud-init media containing only test credentials and disposable disk
overlays. Do not supply production keys. The guest script is only for these images.

## What the test checks

Two independent kernels boot with a single virtual NIC each. The server uses
192.0.2.1 and the client uses 192.0.2.2. Their Ethernet frames travel over paired
localhost UDP sockets with a 15 ms forwarding delay each way. There is no bridged
host NIC or Internet route. WSSMux runs as an unprivileged user on each guest.
Only the client guest runs the echo backend. The test on the server guest sends
16 independent 128 KiB random payloads concurrently, half-closes each connection
and checks every returned byte and EOF.

After both guests report readiness and the first batch completes, the host stops
forwarding frames in both directions. The guests remain running. Each side must
observe a failing readiness check and zero live carriers. The host then resumes
forwarding. Each side must regain readiness. A second batch on fresh connections
must pass, followed by a final echo and a return to zero streams and user connections.
Both sides must record at least one reconnection and exit successfully.

Look for `TWO_GUESTS_PASS` on the host and `TEST_RESULT=0` in both serial logs.
Times include guest scheduling, emulation, and polling. The outage duration includes
detection on both endpoints. It is not a recovery latency measurement. The test
does not establish WAN capacity, preserve existing streams during an outage, or
exercise routing between independent providers.

## Loss comparison

Add `--loss 1 --seed 2026` to the command to run four trials with a 1% random
frame discard probability before the outage test. Both directions use the same
host generator. The seed fixes the sequence of random decisions, but OS scheduling
changes which frames encounter drops. This is a frame-level impairment including
ACKs and setup traffic. The host prints the total forwarded and discarded frame
counts combined as `frames` and the discarded subset as `discarded`.

The client starts with `pool = 1, 4, 4, 1` in that order. Both endpoints cap
sessions at four. Each trial waits for the configured pool, creates 32 persistent
streams and warms them once. In each of 32 measured rounds, all streams concurrently
send 4096 random bytes and verify the full echo. Every round waits for its slowest
stream, so this measures round-trip delay under a synchronized load. No control
reconnections, denied users or backend failures are expected during these trials.
The single-carrier baseline can open more carriers on demand, but this does not
move existing streams. The comparison targets initial placement of a burst.

Inspect the four `LOSS_RESULT` lines in server.log and `LOSS_PASS` on the host.
Percentiles use nearest ranks within a trial. The comparison excludes setup and
warm-up. Each run has 1024 observations. Compare tail latency and the number over
200 ms as well as mean and median. Do not combine per-trial percentiles into a
pooled percentile. After the trials, random loss is disabled before the complete
outage. Keep the seed, emulator, image, binary, and CPU settings with results.

### RC2 paired measurement

The x86_64 RC2 executable built from 50775e0 ran in two Ubuntu 24.04.5
guests under QEMU 9.0.93 (TCG). With seed 2026 and 1% loss the host discarded
329 of 33540 frames during the comparison. Each row represents 1024 verified
4 KiB echoes on 32 streams. Times are milliseconds.

|Trial|Initial pool|Final carriers|Mean|Median|p95|p99|Over 200 ms|
|---:|---:|---:|---:|---:|---:|---:|---:|
|0|1|3|198.46|167.34|422.73|565.99|399|
|1|4|4|120.82|108.60|218.54|277.91|84|
|2|4|4|113.14|106.55|187.40|255.66|37|
|3|1|3|240.78|206.44|544.70|705.00|515|

Both repeated comparisons favored starting with four carriers. Across equal-sized
trials mean latency went from 219.62 to 116.98 ms. Neither profile required a control
reconnection within a measured trial. This comparison varies only the initial pool
on an impaired link. It cannot separate the effects of loss from added parallelism,
guest scheduling and startup order. It does not predict single-stream performance.

The following separate outage used the normal pool. Both sides reported down
before forwarding resumed after 12.101 seconds, with 43 frames discarded during
the cut. Each side recorded one control reconnection and no remaining user streams.
The server verified 2097152 bytes both before and after the interruption.

## Consecutive frame loss

Use `--loss 3 --burst 4 --seed 2026` to compare independent loss with loss
in groups of four in the same run. The first four trials use independent
frame loss as above. The next four use pools 4, 1, 1, 4 and the next seed.
The host resets the loss process between these phases. Each direction
tracks its own remaining burst length. Frames in the other direction
cannot consume this count. Bursts may be adjacent. For a target loss
fraction p and block size n, a new block starts with probability
p / (n - (n - 1) p) on each eligible frame. This accounts for the fact
that a block consumes n frames. The observed proportions can vary.

`RANDOM_PASS` records frames and drops by direction for the independent
phase. `LOSS_PASS` reports the burst phase with directional counts in
server-to-client then client-to-server order. The final complete outage
runs after both comparisons. A burst can include setup packets, control
messages, acknowledgements and retries. The model does not emulate
intermittent loss of a fixed duration.

### RC2 comparison at 3% target loss

Same RC2 executable, Ubuntu 24.04.5, QEMU 9.0.93, 15 ms forwarding delay
per direction, seed 2026 for independent loss and 2027 for bursts. Independent
loss discarded 1045 of 34116 frames (3.06%). Bursts discarded 976 of 34204
frames (2.85%). Each row below summarizes two runs of 1024 verified echoes
each. The two p95 values are listed separately in run order.

|Loss pattern|Initial pool|Mean ms|p95 ms by trial|Over 200 ms|
|---|---:|---:|---|---:|
|Independent|1|578.96|1227.78, 1191.37|1670 / 2048|
|Independent|4|187.64|407.18, 372.85|719 / 2048|
|Four consecutive frames|1|224.12|592.64, 481.12|813 / 2048|
|Four consecutive frames|4|137.92|233.00, 291.96|241 / 2048|

All 8192 measured replies matched. No control reconnection occurred inside
these eight trials. Starting with four carriers reduced mean latency by 67.6%
under independent loss and 38.5% under grouped loss in this test. The realized
drop fractions and timing differ between phases. The results do not imply that
burst loss is generally less disruptive. The experiment used 32 parallel streams,
a single emulation host and only two trials per setting. See
`results/packet-loss-3pct.csv` in the source archive for individual trials.

## Interactive traffic during a download

Add `--loss 1 --mixed` to the two-guest command for a separate experiment.
The two guests still use the same WSSMux binaries, TLS, four-session cap
and delayed link. The test backend sends a deterministic 2 MiB response
to a one-byte request. The receiving guest verifies every byte and EOF
against a locally generated reference. These test messages exist only
inside the isolated backend protocol.

Each trial opens eight connections together. Seven exchange 128-byte echoes
in parallel for one warm-up and 16 measured rounds. Then a single connection
starts downloading and the seven interactive streams continue until that
download finishes. Every probe round waits for its slowest reply, then
pauses 40 ms. A round already in flight at download completion is included.
The trial finally opens a fresh stream for a second download with the
interactive streams idle. Both downloads include the time from the request
through EOF. The second download may use a different underlying carrier.

The guest prints one JSON record per trial. After a successful full test
the host exports `mixed.csv` in the log directory. Quiet and busy latencies
are in milliseconds, download times in seconds. Each quiet phase has 112
samples. Busy sample counts depend on download duration and delayed probes.
Compare proportions rather than raw counts across these phases. The trial
order is fixed and only one download runs at a time. This test measures
contention between streams. It does not measure direct TCP outside WSSMux,
bond several paths into one transfer, or predict Internet throughput.

Use `--loss 1 --mixed --wide` for a second comparison. This raises the cap
to eight sessions on both endpoints for all four mixed trials and changes
the initial pool order to 4, 8, 8, 4. In both comparisons the ordinary
complete outage test runs afterward with its original four-session cap.
Compare measurements within the same cap. The extra carriers cost additional
sockets, TLS handshakes, memory and heartbeats.

### RC2 mixed results

The same x86_64 RC2 binary ran in two Ubuntu 24.04.5 guests with 15 ms added
per direction, seed 2026 and 1% target independent loss. The four-session
experiment discarded 171 of 17219 frames. The eight-session experiment
discarded 199 of 19379 frames. Each row gives two trials in run order.

|Session cap|Initial pool|Busy p95 ms|Busy echoes over 200 ms|Solo download seconds|
|---:|---:|---|---|---|
|4|1|949.58, 1835.07|152 / 154|4.6028, 7.1140|
|4|4|1607.66, 1211.39|16 / 91|6.1073, 9.1547|
|8|4|1085.22, 757.12|19 / 112|5.3150, 7.5483|
|8|8|80.28, 88.60|11 / 609|8.4785, 9.6146|

With eight available sessions, starting with eight carriers lowered interactive
p95 in both trials, but both solo downloads took longer. For four available
sessions the p95 result was inconsistent. Faster rounds yield more observations
because every round waits for the slowest stream. These are exploratory
measurements on a shared emulator host. See `results/mixed-traffic.csv` in
the source archive for all observations by trial.
