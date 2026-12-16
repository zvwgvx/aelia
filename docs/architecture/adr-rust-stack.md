# ADR: Rust runtime and the first canonical slice

AELIA is a greenfield repository implementing the pinned v0.4.0 spec. No old Git ancestry, persistence, wire schemas or configuration are required. It has four crates: domain contracts, pure core policies, infrastructure and a composition/CLI binary.

- Rust 1.92.0, Cargo edition 2024 and resolver 3 are the initial pins. The owner has selected Rust for Core and Rust-first for AELIA-owned components. Domain and Core have no platform or provider dependencies. Add async I/O/runtime dependencies when the verified integration needs them; the local first slice uses a standard-library single-writer thread.
- `rusqlite` with bundled SQLite provides WAL, foreign keys, and FULL synchronous commits. SQLite is native C isolated in infra. Store acceptance is state-first; current rows, journal and related work commit together. This proves local process recovery on tested paths, not power-loss or distributed effects. `sha2` hashes canonical request bytes for local retry; this does not qualify the database for hostile multi-user sharing.
- Strict typed TOML at the CLI boundary. Explicit opt-in config file, declared environment overrides and explicit flags. `init` requires an explicit absolute state directory; `status` never creates a store. Use a private local directory owned by the account running AELIA, not a network mount or directory writable by unrelated users.
- Public provider source pins are evaluation inputs only. Neither provider is wired or enabled in the initial executable. See `aelia-capabilities.md`.
- New repo licensing is not selected for publication. All workspace packages have `publish = false` pending the owner's release decision. No remote is required for local development.
- Owner-only attribution gate: the repository owner is the only permitted Git author, committer, or co-author. Never add `Co-Authored-By: Claude Code <noreply@anthropic.com>` or any other AI/bot/assistant attribution in commits, trailers, or pull requests. Do not commit, push, open a pull request, or merge unless the owner explicitly requests that action. See `CLAUDE.md`.
- Runtime status (pre-G-C1): current sync ports + std-thread writer are candidates, not the final runtime. Task 2's workload gate (G-C1, below) decides the model before Tasks 8/12/13 freeze transport assumptions.

## G-C1 — Concurrency workload spike decision

**Decision: `RuntimeModel::StdThreads`.** Tokio is not added. The std-thread model (one SQLite writer thread behind bounded channels, worker threads for engine/transport I/O) satisfies the G-C1 gate on the measured workloads. Cost: Tasks 8/12/13 must not freeze transport assumptions before G-C1; they now may, with G-C1's derived constants as inputs. If a later task's workload (long-lived controller with many concurrent transports) outgrows this model, the revisit trigger is recorded below rather than silently assuming Tokio.

Gate conditions (plan Task 2, step 3) and evidence:

1. **The main loop never blocks on engine/transport I/O.** The writer owns its thread and connection; engine work in the spike runs on a separate thread. Foreground commits during a 2 s fake engine turn completed with queue-wait p95 ≤ 0.003 ms and commit p95 ≤ 0.589 ms (see measurements). The production controller (Task 8/20) must preserve this shape: engine/transport calls on worker threads/processes feeding bounded channels, never inline in the ingest/commit loop.
2. **Control lane completes under ordinary saturation.** The original single-lane writer had no priority path: a control commit shared the ordinary bounded queue and could be rejected `Busy` behind queued work. The spike added a reserved control lane (capacity 1 outstanding, drained before ordinary work) and `CanonicalWriter::submit_control`. Measured control completion under saturation: 0.145–0.506 ms total against a 500 ms deadline. Revisit if control-class commits ever need more than the single reserved slot, or if control latency must be bounded behind more than one in-flight commit.

### Measurements (single host, single run each; fake latency only)

Host sample: macOS 26.6, Apple M4, Rust/Cargo 1.92.0, `cargo bench -p aelia --bench concurrency` (optimized). All workloads use temp SQLite stores (WAL, FULL synchronous) and fake, declared engine/memory latency. No provider, network, or upstream process is contacted.

| Workload | Sample | Key results |
|---|---|---|
| (a) Burst ingest → participate → commit | 1000 commits, 4 producers, 256 B retained payload, writer capacity 16 | Throughput 10,607–14,377 commits/s; queue-wait p95 0.001 ms; commit p95 0.558–0.799 ms, p99 0.696–1.972 ms; 0 `Busy` rejections; sequences 1..1000 contiguous, no duplicates |
| (b) Long fake engine turn (2 s) + cancel/restart | 89–91 foreground commits during the turn | Foreground queue-wait p95 0.002–0.003 ms; commit p95 0.300–0.589 ms; cancel stopped the turn in 0.008–0.011 ms after the flag; restart head sequence matched foreground commits exactly |
| (c) Memory backlog vs foreground recall | 400 index-eligible commits queued; fake index drain at 100/s; 10 recalls at fake 5 ms latency, 250 ms deadline | 10/10 recalls completed (mean 5.7–6.2 ms, within deadline); index lag at recall 400→396 as the simulated drain progressed; foreground commits behind the backlog had queue-wait p95 ≤ 0.002 ms |
| Control lane under ordinary saturation | Saturation driver filling the ordinary lane; control commit with 500 ms deadline | Control submit 0.001 ms, total 0.418–0.506 ms; status `Applied`; same-key retry `Duplicate` with the original sequence; ordinary lane kept accepting work after the control commit |

Characterization tests: `control_commit_completes_under_ordinary_saturation` (red before the lane: compile failure on the missing `submit_control`, then green: 0.145 ms under saturation) plus burst/engine/backlog conformance tests in `apps/aelia/tests/load_conformance.rs` (all `#[ignore]`d; run explicitly with `--ignored`).

### Derived constants for later tasks

- **Writer capacity:** 16 total slots (15 ordinary + 1 reserved control). The `init` CLI already starts the writer with capacity 16; keep the control lane's single slot reserved — do not lend it to ordinary traffic.
- **Control deadline bound:** 500 ms under ordinary saturation (measured ≤ 0.506 ms). Control-class commits (pause/revoke/receipt bookkeeping) must use `submit_control`; ordinary commits must never be assumed to preempt queued work.
- **Backpressure:** ordinary submit returns `Err(Busy)` at the high watermark (counted in the spike; 0 observed at these samples). Callers retry with the same request key after a short pause; they must not drop or renumber work. Lease/batch/backoff values in Tasks 11/14/15 must be derived from the measured commit p95 (≤ ~0.8 ms on this host), not invented: a batch that cannot commit inside its lease window is a design error, recorded against this sample.
- **Poll interval:** the writer thread polls the control lane before the ordinary lane every 100 µs (std mpsc has no `select`). This bounds control pickup latency; it is not a throughput parameter.

### Limits and unresolved items (not resolved by this spike)

- Single host (Apple M4, macOS), single run per workload, temp-directory storage. No power-loss, network-filesystem, or multi-process contention measurement; WAL/FULL-synchronous semantics on slower or shared media remain unmeasured.
- Workload (c)'s index drain is simulated: there is no outbox worker in the tree yet (Task 15 owns it). The spike proves foreground commits/reads are not blocked behind *queued* index jobs and that lag is observable via `pending_jobs`; it does not prove worker throughput, lease reclaim, or provider-side indexing latency.
- The fake engine turn is a sleep loop behind a cancel flag. Real DSHarness/transport latency, streaming backpressure, and process supervision are Task 4/12/18 territory; G-C1 only proves the local thread/channel shape does not couple foreground commits to engine latency.
- No Tokio comparison was run: the gate is "std threads suffice", not "std beats Tokio". Revisit trigger: if Tasks 8/12/13 need many concurrent long-lived transports such that thread-per-transport plus bounded channels cannot hold control latency or memory bounds, re-open G-C1 with that workload instead of adding Tokio by default.
- Bus lag is proxied by committed-sequence gaps (contiguous 1..N with no duplicates); there is no pub/sub bus in the tree to measure delivery lag against.

Tier: LivePass for the local workload only (G-C1 measurement on this host). Not `ProductionEnabled`.

### Perception load follow-up (2026-12-14)

Local Apple M4/macOS ARM64, Rust 1.92, optimized build. The initial three-mode load run stalled both a fake Telegram poll and a fake reply sender for 5 s. Removing idle sleeps while a Telegram batch was making progress improved decoded-input → decision p95 from 89.29 ms to 36.32 ms in the separate ignored test. The three subsequent benchmark runs admitted all 1,000 offered 256-byte inputs each (plus one greeting to stall the sender), completed all 1,001 each, and reported no refusals or errors. Each reported one possible gap on cold start, not an observed dropped update.

| Run | Elapsed | p50 | p95 | p99 | Pause |
|---|---:|---:|---:|---:|---:|
| 1 | 10.049 s | 2.429 ms | 31.037 ms | 44.606 ms | 1.400 ms |
| 2 | 10.051 s | 2.347 ms | 31.406 ms | 45.533 ms | 0.922 ms |
| 3 | 10.054 s | 2.310 ms | 37.947 ms | 50.704 ms | 1.157 ms |

Approximately 99.5 offered messages/s completed in each run. macOS `/usr/bin/time -l` on the benchmark binary across the three runs: 30.69 s wall, 1.94 s user, 1.66 s system, 8,241,152 bytes peak RSS. Offered→decision p95 including the synthetic transport stall was 3.52–3.54 s; Discord-only admission→decision p95 was 2.97–3.06 ms. The benchmark does not measure per-stage writer versus queue wait or post-drain RSS; it injects no platform engine (disabled), so these samples cannot qualify the full planned performance gate. **Blocked:** all three runs exceed the 25 ms p95 threshold; the test and benchmark return nonzero. Keep the existing G-C1 runtime decision and leave activation disabled. Next performance investigation should profile ordered Telegram backlog and transaction cost without relaxing terminal-prefix guarantees or SLOs. No Tokio/process comparison was run.

### Instrumented Perception remeasurement (2026-12-15)

Same release workload, denominator, stall durations, and acceptance assertions. The coordinator now avoids re-decoding adopted state under its write transaction; normal Telegram cursor advancement uses compare-and-swap plus the terminal row in the same transaction. Participation completion is reported independently of reply claiming. Each run collected 1,001 stage samples and completed 1,000 offered inputs plus the greeting with no refusal or error. No platform credentials, network providers, or engine inference were involved.

| Run | Decoded p50 / p95 / p99 (ms) | Telegram backlog p95 (ms) | SQLite begin wait / SQL / commit p95 (ms) | Coordinator p95 (ms) | Discord queue p95 (ms) | Pause (ms) |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 2.575 / 27.770 / 39.242 | 37.413 | 0.009 / 0.516 / 1.225 | 1.879 | 1.520 | 1.082 |
| 2 | 2.557 / 26.400 / 37.827 | 36.349 | 0.011 / 0.656 / 0.937 | 1.906 | 1.524 | 1.593 |
| 3 | 2.465 / 26.041 / 37.590 | 36.030 | 0.009 / 0.511 / 1.078 | 1.709 | 1.518 | 1.215 |

`/usr/bin/time -l`: 30.70 s wall, 1.75 s user, 1.65 s system, 8,667,136 bytes peak RSS across three runs. Offered→decision p95 including the poll stall remained 3.52–3.53 s. Stage percentiles are independent, not additive. SQLite writer acquisition is negligible here; after decoding the large post-stall batch, serial durable terminal processing (SQL and fsync for each update) accumulates enough backlog to miss p95. A two-update scheduling quantum did not produce repeatable improvement and was not kept. **This intermediate implementation still missed the gate**: all three runs exceed 25 ms. Writer wait is not the bottleneck. No evidence here for post-drain RSS or a real engine stall.

### Durable Telegram prefix batching (2026-12-15)

Under the unchanged load, a Telegram account with at least four pending ordered updates now commits up to six as one local transaction. Per-event decisions/state are evaluated in the original order. Receipts and reply submission are released only after the prefix commits. An injected failure in the middle of the batch rolls back earlier decisions, cognitive revisions and cursor together; no later offset is polled. No weakening of WAL durability or threshold. The separate release load test passed (p95 16.276 ms, p99 22.642 ms). Three release repetitions with `/usr/bin/time -l`:

| Run | Decoded p50 / p95 / p99 (ms) | Telegram backlog p95 (ms) | Writer wait / SQL / commit p95 (ms) | Coordinator / Discord queue p95 (ms) | Pause (ms) | Transactions / batched |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 2.645 / 17.038 / 24.129 | 22.651 | 0.010 / 0.635 / 1.767 | 2.623 / 1.517 | 1.821 | 809 / 46 |
| 2 | 2.594 / 18.599 / 26.165 | 24.106 | 0.009 / 0.649 / 1.735 | 2.450 / 1.521 | 2.217 | 804 / 47 |
| 3 | 2.540 / 17.168 / 24.960 | 22.732 | 0.009 / 0.634 / 1.542 | 2.452 / 1.517 | 2.115 | 806 / 47 |

Each completed all 1,000 offered inputs plus the stall-triggering greeting, with no refusal or error and one cold-start possible-gap signal. Aggregate 30.73 s wall, 1.68 s user, 1.74 s system, 8,568,832 bytes peak RSS. Prefix metrics are transaction measurements, not replicated per item. The **synthetic decoded-ingress p95/p99 gates pass**, not the full production gate: offered→decision p95 still includes ~3.5 s of synthetic transport backlog, and real engine stall, post-drain RSS and live conformance are unverified.

With the bounded cognition lane present, the same `cargo bench --offline --locked -p aelia --bench perception` passed three more repetitions: decoded p95 **17.149 / 14.108 / 12.508 ms**, p99 **23.382 / 20.994 / 16.313 ms**, pause **1.574 / 2.159 / 0.689 ms**. Same inputs, stalls and assertions; 1,001 completions and no refusals/errors in each run. No provider connection was enabled in this workload. A separate controlled held-engine test proved pause and fencing proceed while an admitted attempt waits for its engine reply; it is not a real provider timing measurement.

The first post-grant run overlapped other verification. One of three repetitions missed both latency thresholds (p95 42.442 ms, p99 491.850 ms; Discord queue p95 152.099 ms versus 0.694 ms commit p95). The unchanged benchmark repeated without overlapping repository commands passed three of three: p95 **15.231 / 13.560 / 15.616 ms**, p99 **22.896 / 21.198 / 23.092 ms**, pause **2.818 / 1.798 / 1.524 ms**. The concurrent outlier is retained as a host-contention observation, not proven attributable to a specific process. Neither the offered workload nor the pass predicates changed; these are local synthetic results only.

## Storage pressure follow-up (2026-12-15)

The release perception fixture now opens the guarded SQLite writer used by `chat` and `serve`. With an uncommitted page flush on every write, decoded-ingress p95 reached **25.597 ms**, missing the unchanged **25 ms** gate. The guarded path now uses an estimated margin away from limits and flushes/rechecks before commit near a limit. `cargo test --release --offline --locked -p aelia --test perception_load -- --ignored --nocapture` passed after that change (p95 **17.180 ms**) and after the reader-contention fix below (p95 **23.104 ms**, p50 **2.591 ms**, p99 **32.458 ms**). The final run offered/accepted 1,000 inputs, completed 1,001 including the greeting, and reported zero refusals/errors, one cold-start possible gap and two synthetic transport stalls. Offered-input p95 was **3.501 s**; pause took **0.788 ms**. These are local synthetic results with no external service or model.

A separate real SQLite regression reproduced **287.788 ms** waiting for a reader that held a snapshot during WAL truncation. Maintenance now attempts truncation without the normal writer busy wait, remeasures, and stays retryable until all resume thresholds and storage health pass. The test verifies no committed data is lost and the same refused command succeeds after the reader releases its snapshot. The free-space refusal test uses a configured threshold above available space instead of filling the filesystem. Watermarks and receipt margins are admission controls, not a preallocated reserve, quota, or verified hard-disk-failure guarantee.

### Guarded ingress remeasurement (2026-12-15)

Two three-run releases of the unchanged benchmark each missed the 25 ms decoded-ingress p95 threshold once: **25.080 ms** and **25.158 ms**, including the repeat without concurrent repository checks. The misses had Telegram decode-to-terminal p95 **33.877 ms** and **32.471 ms**; commit p95 was **1.158 ms** and **1.050 ms**, respectively. These separately computed percentiles locate the larger backlog; they do not isolate every source of host variance.

The guarded path now reuses prepared statements for participation, state adoption, and storage measurements. It does not cache measurement results or change transaction size, watermarks, checkpoint/durability rules, or acceptance predicates. The five targeted suites passed **52/52**, including WAL pressure and atomic prefix rollback. The same `cargo bench --offline --locked -p aelia --bench perception` then passed all three repetitions: decoded p95 **21.330 / 20.192 / 20.464 ms**, p99 **28.595 / 26.957 / 26.819 ms**, Telegram backlog p95 **27.720 / 26.037 / 25.865 ms**, and pause **2.746 / 1.512 / 0.621 ms**. Each run completed 1,000 offered inputs plus one greeting, with no refusal/error, one cold-start gap and two synthetic stalls. Offered-input p95 remained **3.512–3.534 s**. These are local synthetic results, not evidence of production capacity or reliable improvement on other hardware.
