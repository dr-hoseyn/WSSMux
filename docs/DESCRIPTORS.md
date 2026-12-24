# File descriptor headroom

The packaged service template sets `LimitNOFILE=262144` on both roles.
An installed unit, a systemd override or a container can supply a different
limit. Updating the repository does not change a running process.

## Admission

At service start the process reads its numeric soft limit from
`/proc/self/limits` after building the runtime. It counts existing descriptors,
keeps 16 for auxiliary work, and reserves the configured carrier ceiling.

- The server also reserves a listener and a transient accepted socket per
  bind, including the hub. One quarter of the remaining budget, bounded
  between 4 and 64 descriptors, is reserved for control and pending handshakes.
  The reserve is at least min(2 * sessions, 8) + 3 to accommodate overlap,
  control and two pending handshakes. The pre-authentication limit subtracts
  the carrier ceiling including overlap and one control from the hub budget.
  Half of this budget rounded down, capped at eight, is reserved for returning
  addresses. Each IPv4 address or IPv6 /64 gets half the public slots rounded
  down, with a minimum of one and a maximum of 16.
- The client reserves up to eight extra overlapping carriers, control and a simultaneous probe per route and budgets
  up to two backend sockets per admitted user during dual-stack dialing.
- The effective admission limit is the smaller of the remaining user capacity
  and the configured `limit`. Startup fails if the calculated budget cannot
  serve even one user. Excess user connections are rejected. Existing streams
  are left in place. The budget does not increase the configured user limit.

The calculation is local to each process. If no numeric limit is readable,
the service uses the configured limit and warns on Linux. A missing FD
directory with a readable limit fails startup. Recalculate by restarting
after a limit change. This guard cannot prevent system-wide exhaustion,
unexpected descriptor leaks, or resource changes after startup.

## Live pressure

Every 250 ms the Linux server samples its current soft limit and open descriptors. Fewer than eight free slots pause mapped accepts until at least twelve are free. The hub continues accepting, subject to the kernel limit. EMFILE or ENFILE also triggers the pause. The normal user semaphore still rejects excess connections promptly after accept. Requests queued in the kernel during sustained pressure can exceed application deadlines. This monitor cannot make descriptors available or guarantee that a burst between samples will fit.

Older kernels without a metadata count use directory enumeration at startup, during pressure or after a limit change. On these kernels unrelated FD growth at a fixed limit may first be detected by an accept error. Keep watching the journal and snapshot timestamp because publishing itself needs an FD.

## Observability

Compare fd_current_limit with the startup limit. fd_paused reports current pressure and fd_pauses counts transitions into the paused state.

With `status_file` enabled, compare `connections` with `effective_limit`,
and `fd_open` with `fd_soft_limit`. The latter limit is the startup value.
`fd_open` is sampled while publishing and is null where procfs does not
report a count via directory metadata. `configured_limit` preserves the
requested maximum. Counters start at zero on each process launch.

- `fd_limit_clamped` in the journal identifies a reduced user limit.
- `rejected_users` counts user admissions refused by the semaphore,
  including drain. It does not count rejected TLS handshakes.
- `fd_accept_errors` counts Linux EMFILE and ENFILE on listeners.
  The service logs `fd_accept_error` at powers of two, including whether the
  affected listener is the hub. The listener retries after 50 ms.

On a host you administer, inspect the actual process and effective unit
with the appropriate instance name. These examples only read state.

```sh
unit=wssmux@server.service
systemctl show "$unit" -p MainPID -p LimitNOFILE -p LimitNOFILESoft
pid=$(systemctl show "$unit" -p MainPID --value)
grep 'Max open files' "/proc/$pid/limits"
ls -1 "/proc/$pid/fd" | wc -l
journalctl -u "$unit" --since '30 minutes ago' | grep -E 'fd_|status_error'
```

If descriptors keep rising after user traffic drains, compare socket states,
open file types and carrier counts before assuming the cause. A successful
probe checks authenticated tunnel admission. Verify application traffic
separately through the mapped port.

## Regression test

In a disposable Linux checkout with Python 3.11 or newer, run
`sh fixtures/generate.sh`, `cargo build --locked` and
`WSSMUX_BIN=target/debug/wssmux python3 tests/descriptors.py`.
The test uses loopback only. It caps the two roles in turn, holds
connections open, checks overload rejection, existing traffic and a
fresh TLS probe, then releases the load. It separately forces EMFILE
on its own server child and restores the original soft limit to check
accept recovery with no restart.

For the larger test add `FD_TEST_CARRIERS=82 FD_TEST_SOFT=256` to the
environment. The [release build](https://github.com/dr-hoseyn/WSSMux/actions/runs/50664033882)
at 8b5671e ran in an isolated Linux namespace on one VPS.

| Limited process | Soft limit | Carriers | Admitted users | FD snapshot | Excess rejected |
|---|---:|---:|---:|---:|---:|
| Server | 256 | 82 | 109 | 205 | 8 |
| Client | 256 | 82 | 73 | 167 | 8 |

Each role was limited separately. Held connections still echoed bytes
and the authenticated probe succeeded under saturation. After release,
a separate test lowered the server soft limit to 3 for about 400 ms.
The process reported errno 24 on both listeners. The queued echo and
TLS probe completed after restoring the limit with the same server PID.
This reproduces descriptor pressure at small scale. It does not identify
the cause of descriptor growth on a production host.
