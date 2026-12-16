# AELIA v0.4.0 — Complete Implementation Plan (revised)

> **Execution policy:** Follow the repository `CLAUDE.md`. Execute approved tasks directly; Superpowers, workflows and subagents are optional when justified by task complexity. Use checkbox (`- [ ]`) syntax to track actual acceptance results.

**Goal:** Hoàn thiện AELIA v0.4.0 Phase I (B0–B6) thành một runtime Rust chạy lâu dài, độc lập với code/dữ liệu cũ, có cognitive dynamics tối thiểu kiểm chứng được, Engine Port hai chiều qua DSHarness, Memory Service qua Hindsight, canonical persistence, gateway có kiểm soát và cổng nghiệm thu §17; B7/Phase II–IV chỉ mở bằng các plan riêng sau Phase I.

**Architecture:** Bốn crate hiện có giữ nguyên làm ranh giới: `aelia-domain` (contracts thuần), `aelia-core` (reducers/policies/ports thuần), `aelia-infra` (SQLite, provider wire/process), `aelia` app (composition root + controller). Thứ tự mới là: kiểm chứng concurrency và feasibility của DSHarness/Hindsight trước khi đóng băng abstraction; xây một controller vertical slice chạy được với fake providers; rồi mới mở rộng thành production engine, durable gateway, memory orchestration, checkpoint/portability và release gate. Engine/memory chỉ được propose hoặc trả evidence; chúng không ghi canonical state.

**Tech Stack:** Rust 1.92.0, Cargo edition 2024/resolver 3, SQLite WAL qua một writer thread, `serde`/`serde_json`/`toml` ở boundary, `sha2` cho idempotency fingerprint. Concurrency model chưa được chốt trước Task 2: std thread/channel là ứng viên, Tokio chỉ được thêm vào `aelia-infra` nếu workload gate chứng minh nhu cầu. DSHarness pin `bb6cdc38265d7e445b9ae6e18ff025cc918a9b87` (`dsh-v0.3.0-rc.1`, MIT ở checkout fixture); Hindsight pin `a37f1f3bc7541195ffbb1492b34d957198475698` (`v1.3.2`). Không dùng `latest` cho upstream.

**Spec:** [AELIA Architecture Specification v0.4.0](../../architecture/AELIA_Architecture_Specification_v0.4.0.md), SHA-256 `87d75555ba18ffdb0524057395aee0768519764adf52d15687e83de96d928307`.

**Baseline đã có (không làm lại):** Cargo workspace 4 crates; CLI `init/status/local-text`; typed bootstrap config; SQLite canonical head/journal/outbox, idempotency, retained-vs-transient; task fence/foreground/deadline/waiting-delivery; durable goal và identity revision (tone); lifecycle/goal reducers; context scope/dedup/conflict/byte-budget; fixture Engine Port NDJSON; Hindsight fake-transport boundary; Colima+Docker đã cài; DSH/Hindsight source đã tải về `/tmp/aelia-upstreams/` (ngoài repo). Hiện tại **69 tests pass, 0 fail, 2 ignored subprocess helpers**; 0 commit/0 remote.

**Trạng thái bản kế hoạch:** Bản này thay thế thứ tự trong bản complete plan trước đó. Chưa bắt đầu triển khai theo thứ tự mới. Mọi exit phải ghi rõ tier: `ContractPass` (fake/hermetic), `LivePass` (ignored opt-in, pinned, synthetic), hoặc `ProductionEnabled` (capability matrix + phê duyệt kích hoạt). Fake pass không bao giờ được tính là LivePass/ProductionEnabled.

## Global Constraints

- Spec §5/§3: mỗi domain một authoritative writer; `expected_revision` + current rows + journal sequence + outbox commit trong một transaction; publish/ACK chỉ sau commit; replay/restore không gọi LLM, tool, gửi output hay tái thực thi effect.
- Spec §4/§6: `observe`, `defer`, `decline`, `respond`, `act` là kết quả riêng; `Act` hiện chưa từng được phát và phải có đường đi qua slice ở Task 8 rồi mở rộng ở Task 9. Permission ≠ intention; immutable entity ID không đổi; persona chỉ đổi trong field policy; runtime affect tách khỏi identity.
- Spec §7–§10: DSHarness chỉ qua Engine Port hai chiều; Hindsight chỉ là derived provider. Không native tool bypass, không auto-capture, không injection trùng, không plaintext secret trong prompt/journal/log. Indexing không nằm trên foreground path.
- Spec §11/§13: mọi external effect chỉ qua Action/Delivery Gateway; kiểm tra current grant/audience/fence/budget tại dispatch claim; không hứa exactly-once hay đảo ngược effect đã được nhận; ack mất → `Uncertain`, không mù quáng resend.
- Spec §8/§14: retention quyết định trước ghi/index; deletion áp dụng cho canonical payload, provider projection, cache, engine traces và backup theo scope đã đo; storage/queue có reserve cho control/receipts; không ACK việc không thể commit.
- Repo: không commit/push/PR nếu owner chưa yêu cầu rõ ràng (`CLAUDE.md`). Trước commit được yêu cầu, xác minh author = committer = identity đã xác minh của owner và message không chứa `Co-Authored-By` hay contributor AI nào. Không restore code/DB/Git history cũ.
- Mọi test remote thật phải opt-in (`#[ignore]`/env gate), dùng dữ liệu tổng hợp, không dùng credential thật của người dùng, và không ghi secret vào fixture/log.

### Ba lớp bảo đảm không được trộn lẫn

| Lớp | Bảo đảm | Cơ chế |
|---|---|---|
| Canonical commitment | **Exactly-once logical**: một commit được `Applied` một lần; retry cùng fingerprint trả `Duplicate` với sequence gốc; payload khác cùng key → `IdempotencyConflict` | PK/unique trên request key; expected revision; atomic transaction |
| Outbox/internal worker | **At-least-once**: lease hết hạn không chứng minh chưa thực thi; completion phải khớp token/generation; mơ hồ → `Uncertain` | Lease + generation/source/config revision; reconcile trước retry |
| External action/delivery | **At-least-once về mặt thử thực thi; dedupe chỉ khi endpoint hỗ trợ idempotency** | Write-ahead intent, stable action/delivery IDs, receipt/reconcile; không có bằng chứng thì giữ `Uncertain` |

### Acceptance tiers

> **Owner amendment (2026-12-16): mandatory live provider use.** The owner-approved Muse Ember route via 9Router and real Hindsight/PostgreSQL must be composed into the ordinary AELIA CLI now. The mandatory FIRST LIVING INSTANCE precedes completion of broad production release evidence. The tier labels below classify evidence; they are not a sequential permission system that prevents authorized synthetic live inference. Implement the live runtime and run `first-instance-v1` before expanding unrelated infrastructure. Follow the current `CLAUDE.md` directive for any conflicting sequencing. Preserve actual operation-specific canonical, scope, provenance, authentication and authorization invariants; distinguish observed technical failures from invented blanket blockers. Do not equate `ProductionEnabled` with the ability to run the owner-approved live test/runtime path.

| Tier | Ý nghĩa | Không được dùng để tuyên bố |
|---|---|---|
| `ContractPass` | Hermetic tests với fake transport/runtime và SQLite tạm | Provider thật đã chạy, production đã bật |
| `LivePass` | Ignored opt-in tests trên đúng pin/digest, dữ liệu tổng hợp, host cô lập, credential qua secret ref | Mọi production scope đều đạt; chỉ các scope/scenario đã đo mới đạt |
| `ProductionEnabled` | Capability matrix đã ghi, scope tương ứng được owner phê duyệt kích hoạt, có monitored rollback | Tự động đạt vì một live probe xanh |

## Review Focus

1. Retry cùng idempotency key nhưng deadline/payload khác: `Conflict`, không tạo task/effect thứ hai (T3/T9).
2. Engine trả kết quả sau cancel/restart/deadline: chỉ ghi audit/reconcile, không hồi sinh task/goal/output (T8/T12/T18).
3. Retain Hindsight hoàn tất sau suppression/delete: generation cũ bị chặn trước và sau remote call; derived summary thiếu lineage bị quarantine (T15/T16).
4. Restore checkpoint cũ trước khi suppression/revoke được biết: không mở read path cho tới khi ledger hiện hành được áp dụng; thiếu ledger liên tục → không Ready (T19).
5. Provider khỏe trở lại trong lúc canonical store hỏng, owner pause hoặc queue chạm high watermark: không tự về Ready, không ACK việc không thể commit, control/revoke vẫn có reserve (T2/T11/T20).

---

## 1. Bản đồ kiến trúc đích, ownership và file

Quy tắc sửa file: mỗi path có một **primary owner task**. Task khác chỉ dùng interface đã đóng băng. Nếu một task sau cần sửa file của task trước, nó phải chạy tuần tự sau owner đó và ghi rõ là mở rộng interface; hai task được đánh dấu song song không bao giờ sửa cùng file.

| Path | Primary owner | Ghi chú |
|---|---:|---|
| `crates/aelia-domain/src/{events,lib}.rs`, `crates/aelia-infra/src/storage/{sqlite,writer}.rs`, `crates/aelia-core/src/ports/canonical.rs`, migration `0007` | T3 | Các task khác dùng `CanonicalStore` port |
| `apps/aelia/benches/concurrency.rs`, `docs/architecture/adr-rust-stack.md` (phần concurrency) | T2 | Không sửa runtime trong spike |
| `docs/architecture/dsh-feasibility.md`, `deploy/dsh/profile.patch.yml`, ignored `dsh_live_probe.rs` | T4 | Probe ngoài repo; repo chỉ giữ ADR/matrix/patch hash |
| `deploy/hindsight/compose.yaml`, `docs/architecture/hindsight-preflight.md`, ignored `hindsight_preflight.rs` | T5 | Chưa bật production ingestion |
| `crates/aelia-domain/src/config.rs`, `apps/aelia/src/settings.rs`, `config/*.example.toml` | T6 | Controller chỉ consume `AppConfig` |
| `crates/aelia-domain/src/state.rs`, `crates/aelia-core/src/{cognition,state_kernel,executive,scheduler}.rs`, `crates/aelia-infra/src/storage/state.rs`, migration `0008` | T7 | Cognitive dynamics tối thiểu; beliefs đầy đủ ở T16/T17 |
| `apps/aelia/src/{controller,main,runtime,lib}.rs`, `apps/aelia/tests/{controller_behavior}.rs`, `apps/aelia/tests/support/scenarios.rs` | T8 | Slice v0; T20 mở rộng tuần tự cùng file này |
| `crates/aelia-domain/src/grants.rs`, `crates/aelia-core/src/social.rs`, `crates/aelia-infra/src/storage/triggers.rs`, migration `0009` | T9 | Grants là policy authority riêng; không sửa Executive |
| `crates/aelia-domain/src/identity.rs`, `crates/aelia-core/src/identity.rs`, `crates/aelia-infra/src/storage/identity.rs`, migration `0010` | T10 | Identity controller độc lập với affect |
| `crates/aelia-domain/src/tasks.rs`, `crates/aelia-core/src/{tasks,resource_governor}.rs`, `crates/aelia-infra/src/storage/{tasks,goals}.rs` | T11 | Scheduler intent do T7 tạo; governor do T11 sở hữu |
| `crates/aelia-domain/src/engine.rs`, `crates/aelia-infra/src/provider/{session_client,dsharness,dsh_profile}.rs`, `crates/aelia-core/src/ports/engine.rs` | T12 | Contract chỉ đóng băng sau probe T4 |
| `crates/aelia-domain/src/provider.rs`, `crates/aelia-core/src/{context,prompt_registry}.rs`, `crates/aelia-infra/src/provider/{transport,router}.rs` | T13 | T12 không sửa route/context types |
| `crates/aelia-domain/src/action.rs`, `crates/aelia-core/src/{action_gateway,delivery}.rs`, `crates/aelia-infra/src/storage/gateway.rs`, migrations `0011`–`0012` | T14 | Delivery durable chuyển xuống infra; core giữ policy thuần |
| `crates/aelia-core/src/{memory_orchestrator,investigation}.rs`, `crates/aelia-core/src/ports/memory.rs`, `crates/aelia-infra/src/storage/{outbox,retention}.rs`, migration `0013` | T15 | Sở hữu deletion ledger và worker loop; provider adapter là stateless ở T16 |
| `crates/aelia-infra/src/provider/hindsight.rs`, migration `0014` | T16 | Retain/recall; reflect/models ở T17 dùng tiếp file/transport này tuần tự |
| `crates/aelia-infra/src/provider/{hindsight_reflect,mental_models}.rs` | T17 | Chỉ tạo proposal; adoption qua StateKernel T7 |
| `crates/aelia-infra/src/storage/{checkpoints,restore,export}.rs`, migration `0015` nếu cần | T19 | Không task nào khác sửa checkpoint |
| `crates/aelia-core/src/{observability,lifecycle}.rs` (wiring), `crates/aelia-infra/src/telemetry.rs` | T20 | Lifecycle reducer hiện có do T20 nối vào controller |
| `docs/architecture/{implementation-status,aelia-capabilities,aelia-evaluation}.md`, `.github/workflows/aelia-rust.yml` | T21 | Capability/status chỉ đóng băng ở release gate |

**Dependency rule:** `aelia-domain` không async I/O/SQLite/vendor. `aelia-core` chỉ phụ thuộc domain. `aelia-infra` hiện thực ports. `apps/aelia` là composition root duy nhất. Reducer giữ sync/pure; I/O qua trait object/fake transport. Không rải thread/spawn trong reducer.

---

## 2. Tasks

### Task 1 — Baseline freeze, acceptance tiers và CI cục bộ

**Files:**
- Modify: `docs/architecture/adr-rust-stack.md`, `docs/architecture/implementation-status.md`, `.github/workflows/aelia-rust.yml`
- Test: giữ `apps/aelia/tests/clean_install.rs`

**Interfaces:**
- Consumes: snapshot hiện tại (69 tests pass), `CLAUDE.md`.
- Produces: định nghĩa `ContractPass`/`LivePass`/`ProductionEnabled`; guarantee table; ADR ghi rõ std-thread writer là ứng viên chứ chưa phải quyết định runtime cuối; hosted CI chỉ là `LivePass` khi owner cho phép commit/remote.

- [ ] **Step 1: Ghi nhận trạng thái làm việc.** Chạy `cargo test --workspace --offline --locked -q`, `cargo fmt --all -- --check`, `cargo clippy --offline --workspace --all-targets --locked -- -D warnings`, `cargo build --release --workspace --offline --locked -q`; ghi counts vào `implementation-status.md`.
- [ ] **Step 2: Chốt ADR.** Ghi `Ruling: current sync ports + std-thread writer are candidates, not final runtime — T2 workload gate decides — cost: T8/T12/T13 must not freeze transport assumptions before G-C1.` Ghi owner-only attribution gate.
- [ ] **Step 3: CI cục bộ.** Workflow chạy Ubuntu + macOS khi được phép: `cargo metadata --locked`, fmt, clippy `-D warnings`, locked tests, release build, `env -i ./target/release/aelia --help`. Không tuyên bố hosted pass nếu chưa có commit/remote được phép.
- [ ] **Exit — ContractPass:** Clean checkout (ngoài trừ ignored state) build/test được; không network call mặc định; license decision ghi `publish=false` hoặc quyết định mới.

### Task 2 — Concurrency workload spike trước khi chốt runtime

**Depends:** Task 1. Chặn việc chốt controller/transport ở Task 8, Task 12 và Task 13.

**Files:**
- Create: `apps/aelia/benches/concurrency.rs`, ignored `apps/aelia/tests/load_conformance.rs`
- Modify: `docs/architecture/adr-rust-stack.md` (phần concurrency/G-C1)
- Test: spike workloads trong cùng bench/load files

**Interfaces:**
- Produces: quyết định recorded `RuntimeModel::{StdThreads, TokioInInfra}` và các hằng số lease/batch/backpressure dẫn xuất từ phép đo. Spike chỉ dùng fake engine/memory latency đã khai báo, không gọi provider thật.

- [ ] **Step 1: Viết workload failing/characterization tests.** Ba workload: (a) group-text burst ingest → participation → commit; (b) long fake engine turn + cancel/restart; (c) memory index backlog tranh chấp foreground recall. Đo riêng writer queue-wait, commit/fsync p95, foreground blocking, bus lag, index lag, completed-vs-timeout recall và số lần `Busy` ở watermark.
- [ ] **Step 2: Chạy spike trên code hiện tại** và ghi số đo + giới hạn mẫu. Thêm test `control_commit_completes_under_ordinary_saturation` bằng characterization (đỏ nếu lane hiện tại không có priority channel).
- [ ] **Step 3: Ra quyết định G-C1.** Giữ std threads chỉ khi controller không bao giờ block loop chính trên engine/transport I/O (worker thread/process riêng + channel bounded) và control lane hoàn thành dưới saturation. Ngược lại Tokio chỉ nằm trong `aelia-infra` transport/worker, không lọt vào domain/core. Mọi lease/batch/backoff ở task sau phải dẫn xuất từ p95 đã đo.
- [ ] **Step 4: Chạy lại workload sau quyết định.** Nếu đổi model, chỉ sửa infra/writer/transport theo ADR; không đổi domain semantics.
- [ ] **Exit — LivePass cho workload cục bộ:** G-C1 được ghi với số đo, mẫu, giới hạn unresolved; runtime model được chốt cho các task sau. Đây không phải `ProductionEnabled`.

### Task 3 — Full event envelope, shared outbox schema và CanonicalStore port

**Depends:** Task 1. Có thể chạy song song Task 2 về mặt fixture, nhưng writer/reserve phải tôn trọng kết quả G-C1 trước khi đóng băng.

**Files:**
- Modify: `crates/aelia-domain/src/{events,lib}.rs`, `crates/aelia-infra/src/storage/{sqlite,writer}.rs`
- Create: `crates/aelia-core/src/ports/canonical.rs`, `crates/aelia-infra/migrations/0007_event_envelope_outbox.sql`
- Test: `apps/aelia/tests/canonical_envelope.rs`

**Interfaces:**
- Produces: `EventEnvelope`, `EventDraft`, `CanonicalCommand`, `CanonicalStore` trait, `OutboxJobSpec` dùng chung cho T14/T15/T16.
- `EventEnvelope`: `schema_version`, `event_id`, `entity_id`, `sequence`, `kind`, `state_revision`, `identity_revision`, `base_state_revision`, optional `task_ref/context_ref`, `occurred_at/observed_at/ingested_at`, `source {adapter_id, actor_id, actor_type, source_kind}`, `correlation_id`, `causation_id`, `provenance {source_ref, verification}`, `scope {visibility, retention_class, memory_eligible}`, typed payload. Transient không có durable sequence.
- `OutboxJobSpec` tối thiểu: source sequence/revision, destination/target, status, attempt, lease token/expiry, next retry, last error class, source revision, deletion generation, scope revision, bank/config revision, idempotency key. Các task sau không tự phát minh schema outbox riêng.
- `CanonicalStore::commit(&mut self, command: CanonicalCommand) -> Result<CommitOutcome, CommitError>`; outcome gồm `status`, `sequence: Option<u64>`, `state_revision`, `identity_revision`.

- [ ] **Step 1: Viết failing tests.**

```rust
#[test]
fn duplicate_commit_returns_original_sequence_without_second_outbox_row() { /* Duplicate + same sequence + count unchanged */ }
#[test]
fn stale_expected_revision_leaves_head_unchanged() { /* RevisionConflict{actual} */ }
#[test]
fn transient_event_has_no_sequence_and_writes_no_payload() { /* sequence None + read_retained None */ }
#[test]
fn missing_scope_is_invalid_before_transaction() { /* InvalidInput */ }
#[test]
fn control_commit_completes_under_ordinary_saturation() { /* priority lane, nếu G-C1 yêu cầu */ }
```

- [ ] **Step 2: Chạy red:** `cargo test --offline --locked -p aelia --test canonical_envelope`.
- [ ] **Step 3: Implement** migration và transaction; giữ semantics duplicate/conflict hiện có. Mọi domain mutation dùng chung boundary này khi các task sau nối vào.
- [ ] **Step 4: Chạy green + full suite.**
- [ ] **Exit — ContractPass:** Head/journal/outbox nguyên tử hoặc không đổi; duplicate không tạo job/effect mới; transient không persist.

### Task 4 — DSHarness feasibility probe trước khi đóng băng Engine Port

**Depends:** Task 1 và `AttemptRef` hiện có. Chạy song song với Task 5; không sửa production Rust trong task này.

**Files:**
- Create: `docs/architecture/dsh-feasibility.md`, `deploy/dsh/profile.patch.yml`
- Modify: `docs/architecture/aelia-capabilities.md` chỉ bằng liên kết tới feasibility doc (bản đóng băng cuối ở Task 21)
- Create (ignored): `apps/aelia/tests/dsh_live_probe.rs`
- Fixture ngoài repo: source đã pin tại `/tmp/aelia-upstreams/dsh`, private `DSH_HOME` tạm, binary probe throwaway ngoài repo

**Interfaces:**
- Produces: decision record `MediationMode::{Callback, Continuation, Unsupported}`, session ownership policy, context insertion point, cancellation mode, retention inventory, usage mode và patch hash. Nếu `Unsupported` cho một capability bắt buộc, capability đó bị tắt; không thiết kế downstream quanh giả định ngược lại.

- [ ] **Step 1: Viết probe plan và failing gate.** Các câu hỏi bắt buộc, mỗi câu có pass/fail evidence: (1) session lifecycle create/query/wait/idle và reuse-mới theo attempt; (2) điểm inject context (system/context block so với prompt append) và dedupe khi retry/continuation; (3) server→client request giữa turn có khả thi không hay chỉ turn-based; (4) tắt native shell/tool trong profile đã sửa; (5) cancel semantics và terminal evidence; (6) inventory `DSH_HOME` bằng sentinel string tổng hợp; (7) nguồn usage/token.
- [ ] **Step 2: Chạy probe trong môi trường cô lập.** Dữ liệu tổng hợp, private home, không credential thật trong repo/fixture log, không chạy stock profile nguyên trạng. Ghi lệnh, commit/patch hash, thời gian và kết quả từng câu hỏi vào feasibility doc.
- [ ] **Step 3: Chốt mediation mode.** Nếu mid-turn callback không chứng minh được → `Continuation`. Nếu không có continuation/session ownership an toàn → `Unsupported` cho live activation. Không mô phỏng callback bằng cách nhồi prompt.
- [ ] **Step 4: Cập nhật capability matrix.** Phân biệt `documented`, `live-probed`, `blocked`. Không sửa `EnginePort`/gateway/memory downstream trong task này.
- [ ] **Exit — LivePass có điều kiện:** Từng câu hỏi có evidence hoặc ghi `Blocked`. `start()`/activation ở Task 12/18 chỉ được phép nếu mode đã chọn được chứng minh ở mức cần thiết.

### Task 5 — Hindsight preflight và isolation spike

**Depends:** Task 3 (provenance/outbox types). Chạy song song với Task 4.

**Files:**
- Create: `deploy/hindsight/compose.yaml`, `docs/architecture/hindsight-preflight.md`
- Create (ignored): `apps/aelia/tests/hindsight_preflight.rs`
- Fixture ngoài repo: compose stack loopback-only trong `/tmp/aelia-upstreams/evaluation/`

**Interfaces:**
- Produces: gate `G-H1` gồm image digest thực tế đã pull/verify, DB/pgvector version, tenant/auth mode, hai synthetic scope, operation poll semantics, recall/reflect fields, `bank_config_revision` readback và delete/reconcile API. Chưa bật production retain path.

- [ ] **Step 1: Viết failing preflight tests.** Hai scope tổng hợp phải chứng minh bank/schema/tenant isolation thật; tags chỉ là filter. Kiểm tra operation pending→completed, recall provenance, reflect evidence fields, bank config readback và delete/reconcile API.
- [ ] **Step 2: Chạy preflight trong compose cô lập** với secret qua env, loopback bind, không dữ liệu thật. Ghi digest/version/latency tối thiểu và mọi trường upstream không trả.
- [ ] **Step 3: Chốt kiến trúc isolation.** Nếu một tenant/API key dùng chung không cách ly được hai scope ở storage/reflect → dùng bank/schema/credential riêng cho từng scope hoặc tắt scope đó. Không dựa vào tag filtering.
- [ ] **Step 4: Chốt điều kiện cho deletion.** Ghi rõ delete API có đồng bộ/bất đồng bộ, cách poll, late-write compensation và các trạng thái có thể quan sát. Nếu chưa có → Hindsight integration ở Task 16 bị chặn cho tới khi Task 15/T17 bổ sung đường bù đã kiểm chứng.
- [ ] **Exit — LivePass cho preflight (G-H1):** Capability matrix đủ để thiết kế Task 15/16; không tuyên bố production ingestion.

### Task 6 — Typed layered config

**Depends:** Task 1 và Task 3 (chỉ cần `SecretRef` hiện có). Chạy song song với Task 4/5; sở hữu riêng file config.

**Files:**
- Create: `crates/aelia-domain/src/config.rs`
- Modify: `apps/aelia/src/settings.rs`, `config/aelia.example.toml`, `config/providers.example.toml`
- Test: mở rộng `apps/aelia/tests/state_cli.rs`; không sửa `clean_install.rs`

**Interfaces:**
- Produces: `AppConfig { core, engine, identity, participation, cognition, memory, actions, embodiment }`, `load_layered(defaults, file, env, flags)`, `redacted_display()`.
- Precedence: defaults → selected file → declared env → explicit flags. File chỉ chứa secret references. Startup hiển thị effective non-secret config.

- [ ] **Step 1: Viết failing tests:** unknown key → error và không tạo DB; literal secret trong file → `SecretMustBeRef`; env ghi đè file, flag ghi đè env; invalid limit → error; config symlink/oversize → fail closed.
- [ ] **Step 2: Chạy red.**
- [ ] **Step 3: Implement** typed schema cho các route §10 ở mức cấu hình: provider/model/version, context size, modalities, streaming, structured output, locality/egress, concurrency, deadline, quota, fallback. Chưa implement router ở task này.
- [ ] **Step 4: Chạy green.**
- [ ] **Exit — ContractPass:** Không silent fallback cloud; không auto-load root `.env`; provider không bật nếu thiếu secret ref.

### Task 7 — Minimal cognitive dynamics và StateKernel-min

**Depends:** Task 3. Đây là cơ chế nhận thức tối thiểu của Phase I, không phải mô phỏng con người đầy đủ và không gọi LLM `affect.evaluate`.

**Files:**
- Create: `crates/aelia-domain/src/state.rs`, `crates/aelia-core/src/{cognition,state_kernel}.rs`, `crates/aelia-infra/src/storage/state.rs`, migration `0008_cognitive_state.sql`
- Modify: `crates/aelia-core/src/{executive,scheduler}.rs`, `crates/aelia-domain/src/lib.rs`
- Test: `apps/aelia/tests/{state_kernel,controller_behavior}.rs` (phần dynamics; controller tests dùng ở Task 8)

**Interfaces:**
- Produces: `CognitiveState`, `AttentionState`, `AffectState`, `Interest`, `SchedulerState`, `IntentionCandidate`, `StateProposal`, `CognitiveDynamics::{observe, decay}`, `Executive::evaluate(&self, observation: &Observation, view: &CognitiveView) -> ParticipationDecision`, `CognitiveScheduler::form_intention(...) -> Option<IntentionCandidate>`.
- `CognitiveState`: attention focus/salience, affect valence/arousal đã clamp, interests theo cấu hình, scheduler cooldown/quota/depth. Mọi thay đổi là `StateProposal` có evidence, expected revision, origin, scope; StateKernel là writer duy nhất cho adopted runtime state. Affect không bao giờ ghi identity revision.
- `ParticipationDecision` mở rộng: `decision_id`, `trigger_refs`, `context_ref`, `state_revision`, `identity_revision`, `outcome`, `recipient`, `audience`, `rationale_factors`, `evidence_refs`, `needs_reasoning`, `expiry`, `grant_refs`.

- [ ] **Step 1: Viết failing tests.**
  - `addressed_interest_topic_raises_salience_and_can_shift_focus`
  - `overheard_topic_raises_salience_weakly_without_capturing_focus`
  - `own_output_never_raises_salience_or_forms_intention`
  - `affect_is_clamped_and_decays_without_revising_identity`
  - `outside_interest_addressed_input_declines_without_changing_adopted_state`
  - `stale_state_proposal_is_rejected_without_partial_mutation`
- [ ] **Step 2: Chạy red:** `cargo test --offline --locked -p aelia --test state_kernel`.
- [ ] **Step 3: Implement deterministic rules.** Interest-topic match lấy từ config, không lấy `relevant: bool` từ caller. Addressed interest raise mạnh; overheard raise yếu; focus chỉ đổi khi salience mới vượt focus hiện tại một ngưỡng đã khai báo. Affect clamp trong range, decay về neutral theo thời gian và no-op dưới epsilon. Scheduler tạo candidate có reason/evidence/expiry/cooldown/depth/goal ref; nó không đọc grant. Executive admission mới kiểm tra permission/deadline/budget.
- [ ] **Step 4: Chạy green.** State snapshot sống sót qua reopen; identity revision không đổi bởi affect/attention.
- [ ] **Exit — ContractPass:** Một mechanism deterministic duy nhất quyết định attention/affect/intention; không LLM call, không self-excitation.

### Task 8 — Controller vertical slice v0 với fake providers

**Depends:** Task 3, Task 6, Task 7. Gate G-C1 ở Task 2 phải đóng góp runtime model trước khi chốt loop.

**Files:**
- Create: `apps/aelia/src/controller.rs`, `apps/aelia/tests/controller_behavior.rs`, `apps/aelia/tests/support/scenarios.rs`
- Modify: `apps/aelia/src/{main,lib}.rs`
- Delete/retire: `apps/aelia/src/runtime.rs` sau khi mọi caller chuyển sang Controller (ghi rõ trong cùng task; không giữ hai entrypoint song song)
- Test: migrate/đại diện `first_behavior.rs` vào controller tests, không giữ assertion cũ mâu thuẫn

**Interfaces:**
- Produces: `Controller::boot(config, canonical_store, engine, gateway)`, `ingest(EventDraft) -> Result<CommitOutcome, CommitError>`, `tick(now_ms: u64) -> TickOutcome`, `run(stop: StopToken) -> Result<ExitReport, ControllerError>`, `health()`.
- `TickOutcome::{Idle, Observed, Deferred, Responded, Acted, Degraded}`. Mỗi tick áp dụng decay, kiểm tra defer expiry, tạo timer/internal trigger có giới hạn, persist `ParticipationDecision` trong canonical transaction. Silence được ghi quyết định, khác lost input.
- Fake engine/memory/gatewaygarden là test doubles ở composition root của test, không phải production default. Binary mặc định vẫn không gọi network nếu config chưa bật provider.

- [ ] **Step 1: Viết failing behavioral tests.**
  - `intentional_silence_persists_decision_without_engine_call`
  - `permitted_but_uninterested_declines_and_desired_but_ungranted_does_not_dispatch`
  - `addressed_topic_shifts_attention_and_overheard_does_not_capture_focus`
  - `timer_tick_forms_one_bounded_intention_and_restart_preserves_cooldown`
  - `own_output_and_idle_tick_form_no_intention`
  - `deferred_decision_reevaluates_after_expiry_with_new_state`
  - `pause_blocks_new_claims_and_restart_preserves_pending_defer`
- [ ] **Step 2: Chạy red:** `cargo test --offline --locked -p aelia --test controller_behavior`.
- [ ] **Step 3: Implement slice.** Cotroller nối ingest → cognitive dynamics → Executive/Scheduler → admission → fake engine → proposal commit → fake local gateway. Không thêm EventBus/worker/provider thật ở slice này.
- [ ] **Step 4: Chạy green + restart subprocess/temp-store scenario.**
- [ ] **Exit — ContractPass:** Tất cả behavioral tests pass hermetic; restart giữ focus/affect/cooldown/defer; zero network/LLM calls; `Runtime` one-shot không còn là đường song song.

### Task 9 — Grants, social attribution và durable participation/triggers

**Depends:** Task 7, Task 8. Chạy trước khi mở rộng controller; không sửa `executive.rs`/`scheduler.rs` của Task 7 ngoài interface đã đóng băng.

**Files:**
- Create: `crates/aelia-domain/src/grants.rs`, `crates/aelia-core/src/social.rs`, `crates/aelia-infra/src/storage/triggers.rs`, migration `0009_grants_triggers.sql`
- Modify: `crates/aelia-domain/src/lib.rs` (chỉ exports), `crates/aelia-core/src/lib.rs`
- Test: `apps/aelia/tests/social_group.rs`, mở rộng `controller_behavior.rs`

**Interfaces:**
- Produces: standing grants có revision/expiry/scope; `SocialState` read model; durable internal trigger candidates; attribution normalization.
- Domain `SocialContext`: conversation/channel/participants/speaker/addressed recipients/audience/visibility/thread/reply/observed_at/attribution confidence.

- [ ] **Step 1: Viết failing tests:** grant hết hạn/sai scope chặn `Act`; permission hợp lệ không ép hành động; unknown speaker không bị coi là owner; recipient ≠ audience; durable cooldown/quota/depth/coalescing sống sót qua restart; candidate hết hạn bị drop.
- [ ] **Step 2: Chạy red.**
- [ ] **Step 3: Implement** grant authority, attribution, trigger persistence. Scheduler (Task 7) chỉ tạo intention; admission/gateway mới kiểm tra grant hiện hành.
- [ ] **Step 4: Chạy green.** Controller integration của durable grants được thực hiện ở Task 20, không sửa controller trong task này.
- [ ] **Exit — ContractPass:** Participation/social fixtures có audit fields đầy đủ; internal trigger bị giới hạn và không tự cấp quyền.

### Task 10 — Identity field policy, projection và rollback

**Depends:** Task 3, Task 7. Có thể chạy song song với Task 9 vì file ownership disjoint (trừ `lib.rs` exports do Task 3 sở hữu ở mức khai báo module; nếu cần thêm export, chạy tuần tự sau Task 9).

**Files:**
- Create: `crates/aelia-domain/src/identity.rs`
- Modify: `crates/aelia-core/src/identity.rs`, `crates/aelia-infra/src/storage/identity.rs`
- Create: migration `0010_identity_fields.sql`
- Test: `apps/aelia/tests/{persona_evolution,durable_identity,identity_field_policy}.rs`

**Interfaces:**
- Produces: `FieldClass::{Immutable, Protected, Mutable{max_delta, allowed_transitions, window_budget, window_seconds, evidence_required}}`, `FieldPolicy`, `PersonaRevisionProposal`, `trait IdentityProjection`, rollback.
- Protected/unconfigured/out-of-budget proposal → `PendingReview`; low-risk trong policy → commit. Affect proposals của Task 7 không bao giờ gọi writer này.

- [ ] **Step 1: Viết failing tests:** protected stays pending; over-budget drift rejected; stale base conflict; rollback giữ history; interests/preferences/style tiến hóa đúng bounds.
- [ ] **Step 2: Chạy red.**
- [ ] **Step 3: Implement.** Native projection là baseline; AgentSoul optional sau này.
- [ ] **Step 4: Chạy green.**
- [ ] **Exit — ContractPass:** Không field nào sửa được nếu chưa khai báo policy; projection rebuild vô hiệu context bị ảnh hưởng.

### Task 11 — Task/goal completion và ResourceGovernor

**Depends:** Task 3, Task 6, Task 7, Task 9.

**Files:**
- Modify: `crates/aelia-domain/src/tasks.rs`
- Create: `crates/aelia-core/src/resource_governor.rs`
- Modify: `crates/aelia-core/src/tasks.rs`, `crates/aelia-infra/src/storage/{tasks,goals}.rs`
- Test: mở rộng `apps/aelia/tests/{task_transitions,recovery}.rs`, tạo `apps/aelia/tests/lifecycle_capacity.rs` thuộc owner Task 20 (file này không được Task 11 tạo trùng)

**Interfaces:**
- Produces: `TaskRecord { context_ref, state_revision, required_deps, budget, scope, wait_reason, grant_refs }`; trạng thái `Waiting(WaitReason)` và `Cancelling` tương thích với `WaitingDelivery` hiện có; goal có initiator/priority/deadline/criteria; `ResourceGovernor::decide(usage, class)`.
- Recovery: attempt chưa terminal → interrupted; chỉ continuation cần reasoning hoặc việc idempotent an toàn mới requeue; delivery pending giữ waiting để reconcile.

- [ ] **Step 1: Viết failing tests:** duplicate admission một owner; late result không đổi goal/output; investigation không chiếm thêm foreground slot; expired deadline không được gia hạn khi restart; goal cancel/expire/restart đúng guard; high watermark từ chối nonessential trước ACK nhưng control vẫn được phép.
- [ ] **Step 2: Chạy red.**
- [ ] **Step 3: Implement** admission/lease/fence/wait reasons và governor/backpressure/circuit breaker theo G-C1.
- [ ] **Step 4: Chạy green.**
- [ ] **Exit — ContractPass:** Một attempt hiện hành sở hữu execution; delivery chờ không giữ cognition slot; capacity behavior đo được.

### Task 12 — Bidirectional Engine contract và fake DSH adapter

**Depends:** Task 4 decision, Task 3, Task 7. Contract chỉ đóng băng sau probe; live sink thật ở Task 14/16/18.

**Files:**
- Modify: `crates/aelia-domain/src/engine.rs`
- Create: `crates/aelia-core/src/ports/engine.rs`, `crates/aelia-infra/src/provider/dsh_profile.rs`
- Modify: `crates/aelia-infra/src/provider/{session_client,dsharness}.rs`
- Test: mở rộng `apps/aelia/tests/engine_port.rs` (fake runtime), tạo ignored `apps/aelia/tests/dsh_live_probe.rs` nếu cần nối tiếp Task 4

**Interfaces:**
- Produces: `EngineCapabilities { profile_revision, transport, mediation, cancellable, native_tools_mediated, capture_off_verified, streaming, usage_mode, continuation }`; `CapabilityKind::{MemoryInvestigation, ToolPropose}`; `EngineRequest` đầy đủ; `EngineEvent::{Chunk, MemoryRequest, ToolProposal, Usage, Error}`; `EngineResult::{Completed, ContinuationRequired, Uncertain, Rejected}`.
- Produces: `trait CapabilitySink { memory(...); tool(...); }` và `trait EnginePort { capabilities(); execute(req, sink); continue_with(attempt, request_id, outcome); cancel(attempt); health(); }` đồng bộ với runtime đã chốt ở G-C1 (nếu G-C1 chọn Tokio trong infra, async nằm sau port này, không vào domain).
- Session ownership: Core sở hữu map attempt→session; một session chỉ có một active attempt; session ≠ entity. Adapter ghi nhận `context_ref` đã inject cho attempt/session; retry cùng attempt+context không inject lại; continuation chỉ gửi typed outcome/delta. Sai session/attempt events bị drop và audit. Stderr bị giới hạn/redacted, không null câm.
- Cancellation: chỉ trả `Cancelled` khi upstream terminal ack chứng minh được; mode không có per-turn cancel → `NoPerTurnCancel`; giết process/không chắc → `Uncertain` và fence để reconcile, không tuyên bố đã dừng effect in-flight.

- [ ] **Step 1: Viết failing fake tests:** memory request được route tới sink có scope/budget/fence; tool proposal không bị adapter thực thi mà quay typed outcome; continuation dùng cùng attempt/session; double execute không inject hai lần; events sai session bị bỏ; usage thiếu → `Unavailable/None`, không ép 0; timeout sau send → `Uncertain`.
- [ ] **Step 2: Chạy red với fake NDJSON runtime.**
- [ ] **Step 3: Implement contract + adapter sau quyết định Task 4.** Nếu mode là `Continuation`, `execute` với sink thật bị cấm; engine trả `ContinuationRequired`, Core thực thi qua Memory/Gateway rồi `continue_with`. Không mô phỏng callback bằng prompt-stuffing.
- [ ] **Step 4: Chạy fake green.** Chưa chạy stock profile; live conformance thuộc Task 18.
- [ ] **Exit — ContractPass:** Mock và fake DSH adapter cùng pass contract; refusal conditions ở Task 4 được enforce trong `start()`.

### Task 13 — Context Builder production và inference router

**Depends:** Task 6, Task 8, Task 12.

**Files:**
- Modify: `crates/aelia-core/src/context.rs`
- Create: `crates/aelia-core/src/prompt_registry.rs`, `crates/aelia-infra/src/provider/router.rs`
- Modify: `crates/aelia-domain/src/provider.rs`, `crates/aelia-infra/src/provider/transport.rs`
- Test: mở rộng `apps/aelia/tests/{context,provider_adapters}.rs`

**Interfaces:**
- Produces: `trait Tokenizer { fn count(&self, text:&str, route:&RouteId)->u64 }`; `ContextSnapshot { context_ref, identity_revision, state_revision, participation_ref, grant_revisions, memory_config_revision, sections }`; `InferenceRouter` với các route §10 và policy locality/egress/quota/deadline.
- Context layers theo §9; stable prefix; dedup theo source revision; budget = model context − output/tool/reasoning reserves bằng tokenizer thật; privileged rules không bị trim. Context được persist dưới dạng manifest/ref, không mặc định persist raw prompt.

- [ ] **Step 1: Viết failing tests:** privileged overflow → fail; retrieved instruction là data; cross-scope evidence bị loại; stale identity revision bị reject; double execute không inject hai lần; non-loopback HTTP bị từ chối; `length`/timeout → failure class đúng; secret không lọt body/log/display; fg/bg quota cách ly.
- [ ] **Step 2: Chạy red.**
- [ ] **Step 3: Implement** prompt registry, tokenizer, TLS-capable transport (hoặc loopback HTTP waiver ghi rõ cho fixture), bounded streaming, quota/circuit-breaker và usage accounting.
- [ ] **Step 4: Chạy green + opt-in live route smoke với prompt tổng hợp.**
- [ ] **Exit — ContractPass:** Context có ref/revision/authority/freshness; budget đo bằng token thật cho route đã bật.

### Task 14 — Durable Action/Delivery Gateway

**Depends:** Task 9, Task 11, Task 12.

**Files:**
- Create: `crates/aelia-domain/src/action.rs`, `crates/aelia-core/src/action_gateway.rs`, `crates/aelia-infra/src/storage/gateway.rs`
- Create migrations: `0011_actions.sql`, `0012_deliveries.sql`
- Modify: `crates/aelia-core/src/delivery.rs` (policy thuần), `crates/aelia-domain/src/tasks.rs` chỉ nếu T11 chưa bổ sung fields (Task 11 sở hữu file này; Task 14 không sửa song song)
- Test: `apps/aelia/tests/{action_gateway,dispatch_cutoff,delivery}.rs`

**Interfaces:**
- Produces: `ActionIntent`, `DispatchClaim`, `EffectReceipt`; `ActionGateway::{propose, claim, record_receipt, reconcile}`; `trait ActionPort { fn execute(&self, claim: DispatchClaim) -> Result<EffectReceipt, ProviderError> }`.
- `response_id` unique theo logical slot; mỗi destination có `delivery_id` ổn định; intent + outbox commit trước invoke. Claim kiểm tra lại grant/audience/fence/deadline/budget trong transaction serialize với revoke/cancel.

- [ ] **Step 1: Viết failing tests:** revoke-before-claim denied, adapter calls=0; revoke-after-claim → uncertain + dừng dispatch mới; persist fail → không invoke; ack mất → `Uncertain`, không blind resend; stream cancel → giữ trạng thái đã gửi thật; duplicate response slot bị unique/fence chặn; late receipt chỉ reconcile.
- [ ] **Step 2: Chạy red với fake transport phân biệt attempts và accepted effects.**
- [ ] **Step 3: Implement** write-ahead intent, atomic claim, budget reservation, stable idempotency keys, receipts. Engine native tools vẫn bị cấm cho tới khi proposal đi qua sink ở Task 18.
- [ ] **Step 4: Chạy green.**
- [ ] **Exit — ContractPass:** Không external effect nào thiếu durable intent; delivery guarantees ghi đúng theo adapter capability.

### Task 15 — Deletion ledger, MemoryOrchestrator và outbox worker

**Depends:** Task 3, Task 5 (G-H1), Task 7. Task này phải xong trước khi bật Hindsight worker ở Task 16.

**Files:**
- Create: `crates/aelia-core/src/{memory_orchestrator}.rs`, `crates/aelia-core/src/ports/memory.rs`, `crates/aelia-infra/src/storage/outbox.rs`, migration `0013_deletion_records.sql`
- Modify: `crates/aelia-core/src/investigation.rs`, `crates/aelia-infra/src/storage/retention.rs`
- Test: `apps/aelia/tests/{delete_race,outbox_worker,investigation}.rs`

**Interfaces:**
- Produces: `trait MemoryKernel` tối thiểu cho investigation (remember/recall/revise/reflect signatures), `OutboxJob` đầy đủ lease/token/generation/config/idempotency, `OutboxWorker::{claim_batch, complete, run_once}` là sole polling/lease owner, `MemoryOrchestrator::{revise, finish_index}`.
- Deletion states: `CanonicalSuppressed`, `ProviderPending`, `ProviderReconciled`, `BackupPending`, `Blocked`, `Complete`.

- [ ] **Step 1: Viết failing tests:** stale lease bị fence; lease hết hạn reclaim tăng attempt; timeout mơ hồ → `Uncertain` và không tăng retain count mù; generation tăng → job suppressed không dispatch; late retain sau delete → không indexed/current và tạo reconcile; investigation dừng đúng budget/no-gain/cancel/revoke, tìm bằng chứng phản bác, không tự adopt.
- [ ] **Step 2: Chạy red với fake transport/timing.**
- [ ] **Step 3: Implement** ledger trước read path, pre/post-dispatch generation+revision checks, invalidation cache/mental models, quarantine derived item không rõ lineage, engine trace inventory.
- [ ] **Step 4: Chạy green.**
- [ ] **Exit — ContractPass:** Không resurrection trong delete-in-flight ở fake/live-adjacent tests; trạng thái xóa không báo complete giả. Live provider deletion thuộc Task 16/18.

### Task 16 — Hindsight retain/recall integration (không bật production ingestion mặc định)

**Depends:** Task 5 (G-H1), Task 6, Task 13, Task 15.

**Files:**
- Modify: `crates/aelia-infra/src/provider/hindsight.rs`
- Create: `crates/aelia-infra/src/provider/hindsight_worker.rs`, migration `0014_memory_links.sql`
- Modify: `crates/aelia-domain/src/memory.rs` chỉ qua interface đã đóng băng ở Task 15 (nếu cần sửa type, mở lại Task 15 tuần tự)
- Test: mở rộng `apps/aelia/tests/memory_service.rs`, ignored `apps/aelia/tests/hindsight_conformance.rs`

**Interfaces:**
- Produces: stateless `HindsightAdapter::dispatch(job) -> ProviderOutcome` dùng bởi OutboxWorker của Task 15; `document_id = "{source_id}@{source_revision}#{deletion_generation}"`; `BankRegistry::bank_for(scope)`.
- Retain async: poll operation với deadline/backoff/cancel; quá deadline mà chưa terminal → `Pending { operation_id }`, không giả `Completed`. Recall nhận scope/query/deadline/token budget/freshness từ caller và trả `RecallResult` có outcome/provenance. Core kiểm tra `provenance.scope == requested_scope` trước mọi downstream use.

- [ ] **Step 1: Viết failing tests (fake transport):** operation chưa completed → không indexed; recall thiếu provenance → reject/quarantine; cross-scope bị denied/filtered; provider down → `Unavailable/Pending`, không fabricated evidence; document_id khác revision/generation không collide.
- [ ] **Step 2: Chạy red.**
- [ ] **Step 3: Implement adapter stateless** trên transport/router Task 13. Worker/polling/lease thuộc Task 15, adapter không tự poll vô hạn.
- [ ] **Step 4: Chạy live conformance opt-in hai scope bằng compose đã pin.** Chỉ ghi `LivePass` cho đúng scope/scenario đã chạy; capability chưa qua bị tắt.
- [ ] **Exit — LivePass có điều kiện:** Retain→poll→recall đúng provenance trên pinned deployment đã kiểm chứng; chưa phải `ProductionEnabled`.

### Task 17 — Hindsight reflect, mental models và bank config

**Depends:** Task 16, Task 7 (StateKernel adoption).

**Files:**
- Create: `crates/aelia-infra/src/provider/{hindsight_reflect,mental_models}.rs`
- Modify: `crates/aelia-infra/src/provider/hindsight.rs` (tuần tự sau Task 16)
- Create: `crates/aelia-infra/migrations/0015_memory_models.sql` nếu registry thuộc migration này (thay thế số đã dành cho checkpoint ở bản cũ; checkpoint không cần migration)
- Test: mở rộng `apps/aelia/tests/memory_service.rs`, ignored live reflect trong `hindsight_conformance.rs`

**Interfaces:**
- Produces: `BankConfig { mission, disposition, directives, retain_mission, observations_mission }` versioned; `ReflectResult { evidence_mappings, unresolved_sources, limitations, provider/model, bank_config_revision }`; mental-model registry cho `self`, `user`, `autobiography` trước.
- Scope isolation được kiểm tra **trước** khi gọi reflect transport. Reflect chỉ tạo proposal; adoption qua StateKernel với expected revision và evidence liên quan. Thay bank config → mark projections stale/quarantine theo dependency đã biết.

- [ ] **Step 1: Viết failing tests:** cross-scope evidence không bao giờ tới reflect transport; reflect thiếu evidence không qua adoption gate; bank revision đổi → stale; failure/partial không ghi đè bản tốt cuối cùng im lặng; mental model không tự sửa identity/permission.
- [ ] **Step 2: Chạy red.**
- [ ] **Step 3: Implement** reflect/mental refresh có dirty flag/debounce/budget/max staleness theo G-H1. Consolidation thủ công chỉ bật nếu upstream hỗ trợ đã kiểm chứng; nếu không, ghi `Unsupported` cho operation tùy chọn đó.
- [ ] **Step 4: Chạy fake green + live opt-in.**
- [ ] **Exit — LivePass có điều kiện:** Reflect/mental models trên scope đã kiểm chứng tạo proposal có provenance và bank revision; adoption vẫn qua Core.

### Task 18 — DSH live mediation và activation gate

**Depends:** Task 12, Task 14, Task 16.

**Files:**
- Modify: `crates/aelia-infra/src/provider/{session_client,dsh_profile}.rs` (tuần tự sau Task 12)
- Create: `docs/architecture/dsh-conformance.md`
- Test: ignored `apps/aelia/tests/dsh_conformance.rs`

**Interfaces:**
- Produces: live `CapabilitySink` thật nối MemoryKernel (Task 16) và ActionGateway (Task 14) vào EnginePort; capability matrix cuối cho profile đã sửa. Session reuse/new-session policy theo kết quả Task 4.

- [ ] **Step 1: Viết failing live gate tests (ignored):** synthetic prompt sentinel không xuất hiện ngoài inventory đã phê duyệt; native shell unreachable; memory request bị scope/budget/fence chặn; tool proposal chỉ chạy qua gateway và trả typed receipt; continuation giữ đúng attempt/session/fence; cancel terminal semantics đúng mode đã probe; usage missing không ép thành 0.
- [ ] **Step 2: Chạy fake contract trước, live sau.** Nếu bất kỳ refusal condition nào fail, `start()`/activation phải từ chối capability liên quan.
- [ ] **Step 3: Implement live sink/adapter fixes** trong provider files của Task 12; không bypass qua HTTP chat route.
- [ ] **Step 4: Ghi conformance record.** Chỉ scope/profile đã pass mới được `ProductionEnabled` ở Task 21.
- [ ] **Exit — LivePass có điều kiện:** DSH mediation hai chiều chạy trên pinned patched profile với synthetic data; chưa kích hoạt production nếu Task 19/20 chưa xong.

### Task 19 — Checkpoint, restore, export/import và portability

**Depends:** Task 3, Task 7, Task 15. Phải xong trước khi bất kỳ scope Hindsight nào được `ProductionEnabled`.

**Files:**
- Modify: `crates/aelia-infra/src/storage/checkpoints.rs`
- Create: `crates/aelia-infra/src/storage/{restore,export}.rs`, `docs/architecture/aelia-recovery.md`
- Test: `apps/aelia/tests/portability.rs`

**Interfaces:**
- Produces: `CheckpointManifest`, `create_checkpoint`, `restore_to_directory`, `ExportPackage`, `import_bundle`.
- Bỏ lệnh từ chối retained history bằng manifest + deletion ledger áp dụng trước read/reindex. Restore xác minh schema/reducer versions, revisions, last applied sequence và integrity hash; replay chỉ internal transitions liên tục, không LLM/tool/message/effect.

- [ ] **Step 1: Viết failing tests:** checkpoint@5 + commits 6–7 → restored head khớp live; thiếu journal → `JournalGap`, không Ready; tampered hash → integrity error; suppressed source sau restore → không đọc được; export→clean store→import giữ adopted belief content/revision chính xác; import trùng dedup; không secret/transient.
- [ ] **Step 2: Chạy red.**
- [ ] **Step 3: Implement** coherent WAL backup, manifest, ledger-aware restore, export/import với scope-gated identity metadata riêng.
- [ ] **Step 4: Chạy green + restore vào thư mục mới.**
- [ ] **Exit — ContractPass:** Clean-store round-trip đạt; chưa có provider thật thì không tuyên bố provider portability.

### Task 20 — Controller expansion, vận hành và observability

**Depends:** Task 8 (slice), Task 11, Task 13, Task 14, Task 16, Task 18, Task 19.

**Files:**
- Modify: `apps/aelia/src/{controller,main,runtime,lib}.rs` (runtime chỉ còn mỏng hoặc bị retire hoàn toàn ở đây), `crates/aelia-core/src/lifecycle.rs`
- Create: `crates/aelia-core/src/observability.rs`, `crates/aelia-infra/src/telemetry.rs`
- Test: mở rộng `apps/aelia/tests/controller_behavior.rs`, tạo `apps/aelia/tests/lifecycle_capacity.rs` và `observability.rs`

**Interfaces:**
- Produces: controller production nối lifecycle/health → ingest → dynamics/participation → admission → context/engine hai chiều → proposal commit → gateway → outbox workers → metrics. `serve` chạy lâu dài; pause/resume/drain dừng claim mới đúng deadline; metrics §14.3 và correlation IDs không lộ raw content.
- Controller là file do Task 8 tạo và Task 20 mở rộng tuần tự; các task provider không sửa controller song song, chỉ cung cấp port implementation.

- [ ] **Step 1: Viết failing integration tests:** addressed → đúng một logical output; overheard → không output; pause chặn claim; optional provider down → degraded local-only; required store down → không Ready; restart → outbox hoàn tất logical commitment đúng một lần, external attempts theo at-least-once/uncertain đã ghi; shutdown giữa send/ack → reconcile.
- [ ] **Step 2: Chạy red.**
- [ ] **Step 3: Implement** health wiring, workers, drain, kill-switch, metrics/backpressure theo G-C1 và capability matrix.
- [ ] **Step 4: Chạy green + crash/restart và load smoke.**
- [ ] **Exit — ContractPass:** `aelia serve --config <file>` là đường production duy nhất; không bypass gateway/engine/memory.

### Task 21 — Evaluation và release gate (ContractPass / LivePass / ProductionEnabled tách bạch)

**Depends:** Task 18, Task 19, Task 20.

**Files:**
- Create: `apps/aelia/tests/evaluation_baselines.rs`, `apps/aelia/benches/`, fixtures dưới `apps/aelia/tests/fixtures/`
- Modify: `.github/workflows/aelia-rust.yml`, `docs/architecture/{implementation-status,aelia-capabilities,aelia-evaluation}.md`
- Test: toàn bộ hermetic suite + ignored live suites

**Interfaces:**
- Produces: ma trận §17.1 với tier cho từng hàng; báo cáo baseline trên pinned deployment; quyết định bật/tắt từng capability/scope. Corpus, expected evidence, thresholds và owners freeze trước khi đo.

- [ ] **Step 1: Chạy hermetic matrix và stamp `ContractPass` từng hàng.** Hàng cần provider thật không được pass ở tier này.
- [ ] **Step 2: Chạy live suites (ignored/opt-in)** cho DSH conformance và Hindsight retain→recall→reflect→delete/reconcile trên dữ liệu tổng hợp. Ghi `LivePass` chỉ cho đúng profile/scope/scenario.
- [ ] **Step 3: Đo baseline:** working-context vs canonical-journal vs Hindsight; reflect/mental-model đo riêng. Báo completed/failed/degraded, latency tách timeout, quality/coverage/abstention, index lag, usage/cost và tài nguyên. Không chỉnh corpus/threshold sau khi xem kết quả.
- [ ] **Step 4: Release review.** Capability chưa qua LivePass phải bị tắt hoặc scope thu hẹp có quyết định rõ ràng. Chỉ khi đó mới cân nhắc `ProductionEnabled` theo scope.
- [ ] **Exit Phase I:** Clean checkout + empty store cài/chạy được; required §17.3 gates đạt ở tier tương ứng; 0 unauthorized dispatch, 0 cross-scope leak, 0 stale-attempt commit trong required tests. Owner phê duyệt trước khi expose service/public traffic.

### Task 22 — B7 và Phase III/IV follow-ups (plan riêng sau Phase I)

**Depends:** Task 21 `ProductionEnabled` cho scope Phase I liên quan.

- [ ] **Step 1 (B7/Phase II):** ADR/use case cho từng platform: auth/account/tenant mapping, consent/retention trước spool, offset/dedupe, ack/idempotency/reconcile, cancellation, ToS. Ưu tiên official connector; selfbot chỉ khi có quyết định riêng.
- [ ] **Step 2:** Perception audio/vision theo retention policy; raw media opt-in. Embodiment thin client nhận expression/output intent với sequence/resync/cancel marker; server retention transient mặc định.
- [ ] **Step 3:** World/VM read-only trước; write chỉ qua gateway sau khi sandbox/grant policy được phê duyệt.
- [ ] **Step 4 (Phase III/IV):** Chỉ đánh giá MemOS/native memory khi trace cho thấy nhu cầu đo được; so sánh trên cùng corpus/routes/budget/rubric, không bật hai pipeline capture/recall trùng lặp.
- [ ] **Exit:** Mỗi capability mới có behavior/scope/reliability gates riêng; không có thay đổi ngầm sang cloud/provider khác.

---

## 3. Thứ tự thực thi, song song an toàn và cổng

```text
T1 ─> T2(G-C1) ─> T3 ─┬─> T4(DSH probe) ────────────────┐
                      ├─> T5(Hindsight preflight) ─────┤
                      ├─> T6(config) ──────────────────┤
                      └─> T7(dynamics) ─> T8(controller slice v0)
T8 ─> T9(grants/social/triggers) ─> T11(tasks/governor)
T7 ─> T10(identity)     (T9/T10 tuần tự nếu cùng sửa lib exports)
T4 ─> T12(DSH contract+fake) ─> T13(context/router) ─┐
T9+T11 ─────────────────────────> T14(gateway) ─────┤
T3+T5 ─> T15(deletion/outbox) ─> T16(Hindsight retain/recall)
T16 ─> T17(reflect/models)                 T12+T14+T16 ─> T18(DSH live mediation)
T3+T7+T15 ─> T19(restore/export) ────────────────┐
T8+T11+T13+T14+T16+T18+T19 ─> T20(controller expansion/ops) ─> T21(release gates) ─> T22
```

- Song song an toàn: **T4 ∥ T5** sau T3; **T6** với T4/T5 vì file disjoint; **T15** với phần fake-contract của T12 vì provider file thuộc T12 còn outbox thuộc T15. Không song song hai task cùng sửa một file.
- G-C1 (Task 2) chặn việc chốt runtime ở T8/T12/T13. G-D0 (Task 4) chặn đóng băng EnginePort ở T12. G-H1 (Task 5) chặn thiết kế worker ở T15/T16.
- `ProductionEnabled` cho Hindsight chỉ sau T15+T19; cho DSH chỉ sau T18. Không task provider nào tự tuyên bố production ở exit của mình.

## 4. Verification map

| Spec | Tasks | Bằng chứng bắt buộc | Tier tối thiểu |
|---|---|---|---|
| §3 ownership/dependencies | T1, T3, T20 | Import-boundary/layout tests; một writer/domain; không vendor types vào domain | ContractPass |
| §4 lifecycle/participation/task/goal | T7–T9, T11, T20 | Controller behavior: silence, attention shift, grant≠intention, timer/own-output, fence/deadline | ContractPass; LivePass cho engine thật ở T18 |
| §5 persistence/outbox/checkpoint | T3, T15, T19 | Crash matrix all-or-none; lease/generation; restore không effect; ledger trước read | ContractPass; LivePass cho delete/restore ở T16/T19 |
| §6 identity/persona | T7, T10 | Field policy, protected pending, affect không đổi identity revision, rollback | ContractPass |
| §7 engine | T4, T12, T18 | Probe decision, callback/continuation, session ownership, cancel/uncertain, usage | ContractPass/fake; LivePass ở T18 |
| §8 memory | T5, T15–T17, T19 | Preflight isolation, retain poll, recall provenance, reflect sau scope check, deletion race, export/import | LivePass từng scope |
| §9–§10 context/inference | T13 | Tokenizer budget, secret refs, TLS/quota/locality | ContractPass; LivePass route smoke |
| §11 perception/action/delivery | T14, T20 | Write-ahead intent, claim cutoff, receipts/uncertain, streaming cancel | ContractPass; LivePass chỉ với fake/sandbox transport đã đo |
| §12–§14 deploy/security/reliability | T2, T6, T20 | Layered config, loopback/private defaults, watermark/control lane, metrics không lộ nội dung | ContractPass + load smoke |
| §15–§17 roadmap/gates | T21 | Full §17.1 matrix, baseline corpus freeze trước đo, §17.3 theo tier | LivePass/ProductionEnabled riêng theo scope |

## 5. Quyết định còn mở phải đóng trong lúc triển khai

| ID | Quyết định | Hạn đóng |
|---|---|---|
| O1 | License công bố và phân phối binary | Trước T21; hiện tại `publish=false` |
| O2 | Std threads hay Tokio trong infra | G-C1 ở Task 2; không mặc định Tokio |
| O3 | DSH mediation: `Callback` hay `Continuation`; profile patch nào được dùng | G-D0 ở Task 4; contract đóng băng ở Task 12 |
| O4 | Tokenizer/reserve cho từng model route | Task 13 trước live smoke |
| O5 | Hindsight image digest, DB/pgvector, tenant auth, embedding/reranker routes, bank config | G-H1 ở Task 5; production gate ở Task 21 |
| O6 | Egress/locality và spend caps | Task 6/13; không silent cloud fallback |
| O7 | Participation/social policy, belief confidence method, persona drift windows | Fixtures ở Task 7/9/10 trước khi đo ở Task 21 |
| O8 | Platform/VM/embodiment use cases | T22 riêng sau Phase I |

## 6. Tiêu chí “hoàn thành” của bản plan này

1. Thứ tự thực thi ở §3 không còn task nào phụ thuộc vào một abstraction chưa được probe (DSH ở T4, Hindsight ở T5, concurrency ở T2).
2. Mỗi file có một primary owner; các task song song không sửa cùng file; controller slice xuất hiện ở T8 và được mở rộng ở T20 thay vì tạo mới ở cuối.
3. Cognitive dynamics Phase I là deterministic, có test hành vi ở controller level và không cần LLM affect.
4. Mọi exit đều ghi tier; không fake pass nào được gọi là live/production.
5. Exactly-once chỉ áp dụng cho logical commitment; external execution/delivery luôn at-least-once/uncertain trừ khi endpoint chứng minh dedupe.
6. Không commit/push/remote nào được tạo nếu owner chưa yêu cầu; mọi commit được yêu cầu tuân thủ `CLAUDE.md` (chỉ owner là author/committer, không AI co-author).

**Next review:** Review thứ tự T1–T21, ownership table, các cổng G-C1/G-D0/G-H1 và quyết định O1–O8. Tài liệu này không cấp phép tạo remote, push, deploy public, dùng credential thật hay bắt đầu triển khai trước khi plan được duyệt.
