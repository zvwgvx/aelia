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
