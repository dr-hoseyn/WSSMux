# Repository automation

## Initial audit

WSSMux has six Rust 2024 workspace members. The app builds the release executable and uses the protocol, engine, transport, WebSocket and smux crates. The declared minimum Rust version is 1.100. The normal toolchain is pinned to 1.100.1. The root and standalone nightly fuzz workspace have separate lockfiles. Shared, exactly pinned dependencies can require changes in both lockfiles.

The existing Rust workflow ran formatting, Clippy, cargo-audit, serial Rust tests, Python and shell integration tests, cross-version interop and installer validation. The separate fuzz workflow runs bounded campaigns for the WebSocket frame, HTTP upgrade and smux parsers. Compare, Lab and WAN workflows cover the historical baseline, loss, soak, recovery, scheduling and token rotation. Release packages are built for x86_64 and aarch64 Linux musl, verified through the installer, attested, and staged for installer-pin review. Dependabot was configured for weekly Cargo and Actions updates. GitHub reported automated Dependabot security updates enabled, and no existing main branch protection, CodeQL default setup or registered self-hosted runner at the audit.

## Workflow architecture and merge checks

| Workflow | Trigger and purpose | Review policy |
|---|---|---|
| Rust | PRs, merge groups, main pushes and release calls. Separate format, Clippy/MSRV, Cargo policy, Actions validation, interoperability, and integration/test jobs. The Cargo policy also runs weekly. | Require **Required checks** from this workflow. The aggregate verifies every applicable result. Markdown-only documentation changes return a result without compiling. |
| Parser fuzzing | Existing bounded campaigns on parser, parent workspace and fuzz changes or manual dispatch. | Investigate failures. Keep the existing campaigns independent. |
| CodeQL | Rust static analysis on Rust PRs, relevant main pushes, weekly and manual. Scorecard runs weekly or manually on main. | Review Security tab findings and the Scorecard SARIF artifact. |
| Engineering reports | Coverage on Rust PRs and relevant main pushes. Weekly protocol mutation testing and unused dependency review. Manual coverage, unused dependency review and optional mutation testing. | Review coverage drops and surviving mutations. Reports are outside the required result. |
| Performance reports | Manual alternating base/candidate benchmark with raw trials, allocations and binary size. | Review repeated changes on dedicated hardware. |
| Release packages | Existing manual release run. Reuses Rust verification before packaging. Adds per-target CycloneDX to the artifacts and attestation. | Package and installer verification must pass before publishing. |
| Compare, Lab and WAN builds | Existing workflows for legacy baseline comparisons, operational scenarios and controlled impairment. | Research and operational validation. |

The workflow lint step runs actionlint and offline zizmor on workflow-related changes. Low-severity zizmor suggestions stay informational, including the recommendation to change the existing same-commit reusable workflow reference syntax. Medium and high findings block the required result. CI jobs have read-only permissions where possible. CodeQL has SARIF upload permission, and the release keeps job-local attestation and installer branch permissions. Checkout credentials are disabled. The installer branch step gets its token only for the existing installer-pin operation.

Coverage artifacts include LCOV and line coverage in the job summary. The PR summary displays a percentage-point change when the exact base SHA has a successful main coverage artifact. An unavailable or expired base artifact is reported explicitly. The Rust suite keeps serial execution and a separate Cargo doctest command. The existing Python, shell, network namespace, benchmark, fuzz and release commands continue to run through their original entry points.

## Tool evaluation

| Tool | Decision and operational cost |
|---|---|
| Renovate | Selected to group Cargo patch/minor and compatible Actions updates, apply digest pinning, propose transitive lockfile maintenance and keep major updates in the Dependency Dashboard. Important TLS and async dependencies remain individually reviewable. The hosted app needs repository access. |
| cargo-deny | Selected for RustSec, yanked dependencies, license allowlisting, duplicate warnings and source restrictions in both workspaces. One check covers these policies. See [deny.toml](../deny.toml). |
| cargo-audit | Replaced in CI by cargo-deny because both consume RustSec. The published historical report remains available. |
| CodeQL | Selected for first-party Rust source analysis with build mode `none`. Runs alongside the dependency policy and reports in GitHub Code Scanning. |
| zizmor | Selected for workflow-specific analysis. The offline mode requires no GitHub token. actionlint checks workflow syntax and expressions. |
| OpenSSF Scorecard | Selected for weekly repository posture review. The job saves SARIF as an artifact and keeps results publication disabled. Some checks are limited by the read-only token. |
| cargo-vet | Deferred. It requires ongoing review and trusted audit imports for the dependency graph. Revisit when maintainers can own that policy. |
| cargo-cyclonedx | Selected for release-specific, architecture-specific dependency inventory. The release artifact contains an archive checksum and a separate SBOM sidecar. GitHub attests the archive and SBOM. |
| cargo-nextest | Selected for serial test scheduling and JUnit results. Cargo continues to execute doctests. |
| cargo-llvm-cov | Selected for Rust line coverage. Instrumentation has a separate build, triggered only by relevant changes or dispatch. |
| cargo-mutants | Selected for protocol mutation testing on a weekly schedule, with an opt-in manual run. Scope is limited to the protocol crate to control runtime. |
| Criterion.rs | Deferred. Existing workloads cover WebSocket, smux, carrier scheduling and production tunnel paths. Use it if a repeatable component hotspot needs a controlled microbenchmark. |
| iai-callgrind | Deferred. Instruction counts are useful for deterministic codec changes, while the initial workload depends on sockets and async scheduling. |
| cargo-flamegraph | Deferred to incident profiling on a controlled Linux host with perf permissions. |
| cargo-bloat | Deferred. The comparison already records executable bytes and ELF section sizes. Use symbol attribution when size grows. |
| cargo-udeps | Deferred because it adds a nightly build. cargo-machete provides a scheduled, inexpensive heuristic report. Verify its candidates with feature and target-specific builds before deleting a dependency. |

Licenses are allowed by an explicit SPDX list. The private-workspace exception applies to unpublished first-party crates, whose license is supplied by the repository. Registry packages still undergo license review. The NCSA exception applies only to libfuzzer-sys, the fuzz harness dependency. No RustSec advisories are ignored. Duplicate versions are review warnings because upgrades across multiple consumers can require coordination.

## Performance interpretation and reproduction

For smaller local checks, `tests/performance_report.py` and `tests/resource_load.py` also accept 1–15 connections. Each connection then carries bulk traffic. Unpaced trials transfer 32 MiB per active producer, while `--gigabit` shares the same aggregate target rate across all active producers. Compare runs with the same connection count and pacing setting.

The manual workflow uses one Ubuntu runner for both builds, the same Rust toolchain, locked dependency graphs, and four trials with alternating execution order. It executes the existing end-to-end TLS tunnel workload through the normal server and client binaries. Configurable load holds 128–4096 connections open, with 16 active producers. Sustained mode paces bulk traffic at 1 Gbit/s for about 30 seconds per trial. The report includes bulk throughput, average CPU cores during transfer, combined client and server CPU seconds per transfer, combined RSS, open descriptors, p50/p95/p99 one-way backend-to-user delivery times after transfer, executable size and allocation logs from the smux example and the instrumented end-to-end tunnel. The older WAN and scheduler harnesses cover impairment and latency during mixed bulk and short-request traffic.

The report retains per-connection samples in `one_way_ms` in probe order. These sequential probes run after the transfer and include scheduling overhead. The report flags a median adverse change above 10% across the four matched pairs for a repeat. A clean report does not establish performance equivalence. GitHub-hosted numbers are advisory. For a dedicated Linux host, build both revisions with the same toolchain, target, flags and allocator, generate the fixtures, and run from the candidate checkout:

```sh
sh fixtures/generate.sh
ulimit -Sn 65536
python3 -B tests/performance_report.py /path/to/base/wssmux /path/to/candidate/wssmux 1024 reports --gigabit
```

Python 3.11+ and psutil 7.2.2 are used by the workflow. Record idle host load and CPU governor for controlled trials. Use the same candidate harness for both revisions. The smux example measures component allocations. The separate instrumented tunnel run reports allocation counts across 1,000 transfers. The loopback latency probes measure warm paths after transfer and the RSS value is a sample.

## GitHub activation and maintenance

1. Merge the reviewed workflow changes. Run **Rust** and **Engineering reports** on a relevant main push, and manually dispatch **CodeQL** and **Performance reports** to verify their first runs. A release validation requires the existing version tag and both musl runners.
2. Keep the dependency graph and Dependabot alerts enabled. After the migration merges, turn off **Dependabot security updates** before granting the [Mend Renovate app](https://github.com/apps/renovate) access to WSSMux. Removing the old configuration disables scheduled Dependabot version updates. Review any existing Dependabot PRs for overlap. Confirm the Renovate Dependency Dashboard and its first maintenance PR.
3. Enable a main branch rule requiring a pull request and the **Required checks** result from GitHub Actions. Use the check after it has appeared on a PR. Coverage, CodeQL, Scorecard, mutation tests and benchmark reports remain advisory pending baselines. Leave CodeQL default setup disabled while the repository uses the supplied advanced workflow.
4. For Cargo dependency updates, check both lockfiles. If a parent dependency invalidates the fuzz lockfile, refresh it with `cargo update --manifest-path fuzz/Cargo.toml --workspace` and review the diff. Successful MSRV, Clippy, integration and advisory checks are expected before accepting a Renovate PR.

Reference documentation: [Renovate vulnerability alerts](https://docs.renovatebot.com/configuration-options/#vulnerabilityalerts), [Rust CodeQL build modes](https://docs.github.com/en/code-security/concepts/code-scanning/codeql/codeql-for-compiled-languages), [Scorecard action](https://github.com/ossf/scorecard-action), [CycloneDX Cargo plugin](https://github.com/CycloneDX/cyclonedx-rust-cargo/tree/main/cargo-cyclonedx).
