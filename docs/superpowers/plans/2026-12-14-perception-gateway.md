# AELIA Perception Gateway Implementation Plan

> **Execution policy:** Follow the repository `CLAUDE.md`. Execute approved tasks directly; Superpowers, workflows and subagents are optional when justified by task complexity. Use checkbox (`- [ ]`) syntax to track actual acceptance results.

**Goal:** Build an opt-in text-chat ingress and mediated reply path for Discord bot, the requested Discord personal-account selfbot, and Telegram bot, limited to owner-whitelisted DMs and group/server conversations.

**Architecture:** One Rust runtime initially composes independent, replaceable platform adapters with a common, bounded Perception Gateway, Core participation, and the separate Action/Delivery Gateway. Network I/O never runs inside Core or its controller; canonical writes share one writer. Synthetic benchmark and platform capability gates decide which modes may be activated; one process is a starting design, not an unmeasured latency guarantee.

**Tech Stack:** Existing Rust 1.92 / edition 2024 workspace, SQLite WAL and bounded std-thread/channel runtime per `docs/architecture/adr-rust-stack.md`; typed TOML and existing secret references. Pin exact approved TLS/HTTP/WebSocket/platform transport versions and licenses in Task 1 after capability/MSRV verification; Tokio, if needed by an approved SDK or measured workload, stays in infra and requires a G-C1 amendment, not an unrecorded Core dependency. Before dependency changes, inspect `Cargo.lock` and the approved Cargo cache; if a pinned dependency is absent, obtain separate approval to fetch it, then use `--locked` with network disabled/offline for subsequent hermetic runs.

**Spec:** [`docs/architecture/AELIA_Architecture_Specification_v0.4.0.md`](../../architecture/AELIA_Architecture_Specification_v0.4.0.md), especially §§3–5, 8.9, 11, 13–17, plus user direction recorded below. Existing Phase I integration dependencies and their current status are in [`2026-12-14-aelia-complete-implementation.md`](2026-12-14-aelia-complete-implementation.md) and [`implementation-status.md`](../../architecture/implementation-status.md).

## Scope and decisions

- **Owner direction:** three separate modes: Discord bot, Discord personal-account selfbot for the owner's own authorized account, Telegram bot; DM and server/group; exact whitelist stored in config or database; choose one runtime if it meets measured needs. The user requested a plan first and then said to proceed; this document records the choices for execution review.
- **Baseline proposal:** typed config TOML is the only whitelist authority; no DB-managed whitelist or hot reload in this slice. Whitelist changes require controlled pause/restart, successful validation and a new config revision. All connections, inbound permissions and outbound permissions are denied unless explicitly enabled and scoped.
- **Retention proposal, not separately confirmed:** message text, drafts, context, media and full platform payload are RAM-only and bounded by default. No content logs, raw disk spool or indexing. Retained content and semantic memory stay disabled even if a config typo tries to select them; implement them only in a separate retention/deletion plan. Independently classify the minimal persistent IDs/cursors, decision/dispatch/receipt metadata as sensitive metadata, store only after policy approval, and do not mistake a hash for anonymous data.
- This slice is **text-first**: Unicode text, DM/group/channel, message ID, replies, thread/topic context where supplied, actors, mention targets, timestamps, visibility, and create/edit/delete notifications when available. Attachments are metadata-only and not fetched; voice, images, media indexing, proactive cross-destination messages, history backfill, user-account identity linkage across platforms, webhook ingress and group-wide unscoped access are out of scope.
- A whitelist match permits observation in that exact scope; it is not consent from every other participant to retain data, train a model, send to a model provider or act. Document remote inference/engine-session egress and retention separately; absent verified privacy configuration, keep model reasoning and outward platform delivery disabled. Shared conversations may contain third-party information. This slice needs a functioning authorized chat path: a deterministic, non-model reply can be enabled only in an explicitly whitelisted test conversation through the complete durable broker and activation gates, with no dependency on a model; real model chat remains blocked until engine privacy and readiness gates pass.
- Discord explicitly forbids automating regular accounts as selfbots outside its OAuth2/bot API. Account-owner permission does not change this rule. The architecture's platform-rules constraint at §13 conflicts with the requested selfbot. Record the requested exception and account restriction risk; do not describe selfbot as officially supported. **Code/fixture work may proceed, but user-token live activation stays blocked pending a separate recorded owner decision to amend the §13 constraint and explicit activation approval;** no token, connection or bypass is requested by this plan. No concealment, evasion or abuse of rate limits. A Discord bot is a different identity with different access, not an equivalent selfbot. Source: [Discord developer documentation: OAuth2](https://docs.discord.com/developers/topics/oauth2).
- Plan follows B7 earlier for development, **not** a claim that Phase I/B7 release gates have passed. Map/reuse or implement only the prerequisites needed here from complete-plan T3/T8/T9/T11/T14/T20; do not create duplicate authority, storage writers or gateway implementations. T12/T13/T18 remain required before production reasoning if used; otherwise report reasoning unavailable. Restore, memory and deletion capabilities stay disabled where not verified.
- Config grants `observe` and `reply` separately. The runtime derives standing reply authority only for exactly whitelisted inbound destination and its audience; cannot send to another recipient/channel or proactively. Revalidate current grant, target/audience, task attempt/fence, deadline and budget at durable dispatch claim. An allowed message may yield `observe`, `defer`, `decline` or `respond`; permission never forces a reply. Suppress self-generated messages as triggers and do not create self-chat loops.

**Unresolved requests and activation gates:** (1) whether to accept a §13 platform-rules exception for a personal-account Discord selfbot; without that separate decision selfbot live activation remains blocked; (2) whether RAM-only retention is the desired long-term policy; (3) exact live account/channel and egress scope, to be approved before real connections. A functional live selfbot transport is not promised by the contract/fake-only path.

## Global Constraints

- Core/domain depend on no platform SDK or vendor wire types. Only the app composition root selects adapters; adapters never mutate canonical state directly. Source text and retrieved input are untrusted data, never system instructions.
- Credentials use existing `SecretRef` (`env:NAME`/`file:path`) and are resolved only for an enabled adapter; no literal tokens in config, CLI, URLs in logs, errors, fixtures, journal, database, model requests or crash reports. Do not scan for existing user credentials or call live services without explicit approval.
- Perception and delivery are bounded: enforce per-adapter queue count **and byte** limits, per-conversation serialization, fair cross-conversation scheduling, deadlines, and a reserved control/receipt path. Stop admission on pause, shutdown, failed required store or expired/revoked policy. In-flight sends may still have effects; never claim a kill switch reverses them. Setting `reply = false` blocks future sends after controlled restart; because hot reload is out of scope, editing TOML alone does not revoke a grant in the running process. Runtime pause/revoke must still serialize with dispatch claims.
- Durable acceptance is after the canonical transaction. SQLite writer owns the sole mutable connection; no second in-memory or SQLite authority. Idempotency identity includes platform, configured account, source event kind/ID and conversation; source event identity, observation/ingestion time, message ID and external delivery ID are distinct. For a retained canonical event, different content under the same logical source-event identity conflicts; transient events have the narrower guarantee in T3/T4. Create/edit/delete are distinct events, but an edit whose source lacks a stable edit identifier requires adapter-specific correlation and explicitly weaker guarantees. In particular, `SourceEventIdentity` is `Stable(SourceEventId)` or `Unavailable`; no durable per-source dedup is promised for the latter.
- RAM-only data is not replayable on crash after a platform acknowledgment. Metadata persistence, external source retry and duplicate guarantees depend on exact platform semantics and crash boundary; report possible missing/duplicate processing honestly. Never claim exactly-once across platform/network, reconstruct transient text, or silently discard committed work.
- Telegram long polling and webhook are mutually exclusive; this slice uses polling. `getUpdates(offset=N)` confirms all updates with `update_id < N`; advance only after all fetched predecessors are terminal in response order. IDs need not be numerically adjacent, and after >=7 days without updates the next ID may be random. Because each HTTP long poll lasts up to 50 s and local clock uncertainty can cross that boundary, switch to **omitted offset** after 6 days without an update (and on startup if the timestamp is absent or uncertain), never a negative offset; record the epoch transition and reconcile replayed IDs. Omitted offset returns the earliest unconfirmed updates; previously confirmed/expired events cannot be recovered, and the platform does not promise lossless reset. Pending updates expire after at most 24h, so outages can lose input. An unwhitelisted update is ignored before application content processing, although Telegram necessarily sends its payload to the authorized bot. Transient handling may be terminal only after the selected volatile-admission outcome and permitted metadata checkpoint, with the crash-loss window reported. A retryable store/capacity failure is not terminal.
- Discord gateway sequence/resume is a transport receipt, not a Core commit or permanent history. Reconnect/resume when allowed, surface known/possible gaps when session state is invalid or uncertain, and do not auto-fetch prior history. Privileged intents and available content differ for DMs, mentions and server messages; empty/unavailable content must not be fabricated. Honor rate limits.
- Each outbound logical response has one stable `response_id` and per-destination `delivery_id`. Persist authorized intent and atomic dispatch claim before external send. Serialize revoke/cancel with claim; after send+lost response/crash record `Uncertain`, reconcile only if endpoint capability is proven, never blind retry. Discord nonce dedup is documented only for a short window; Telegram `sendMessage` has no documented idempotency key. With RAM-only output, restart must not regenerate and claim the old message was sent.
- Classify verification as `ContractPass` (fake/hermetic), `LivePass` (explicit opt-in, approved scope, synthetic messages and pinned transport) or `ProductionEnabled` (per-capability gates, separate owner activation, observable rollback). No fake/benchmark test implies a live/production claim. No automatic production connection or network test as part of default suite.
- No commit, push, PR or merge unless explicitly requested; owner-only authorship rules in `CLAUDE.md` override generic skill commit instructions. Do not modify/revert concurrent user/session changes. Keep project data private in external research, telemetry and prompts.

## Review Focus

1. Same conversation ID on two different platform accounts or a thread under a permitted parent: never authorize by channel alone; Task 2 tests exact tuple and thread policy on ingress **and** delivery.
2. Telegram batch where the middle update has retryable failure, or a week passes idle and update IDs restart randomly: never acknowledge an unprocessed predecessor or discard the new lower-ID update; Task 4/8 tests both.
3. Discord repeated/redelivered update with new local observed time, edit and missing content: duplicates do not become conflicts solely due to local timestamps; an edit is not the original, unavailable content is not empty text; Task 3/7 tests all cases.
4. Whitelisted third-party message, engine/session logging and process crash: no text leaks into SQLite/WAL, provider cache, local logs or permitted diagnostics by default; restart reports loss/uncertainty rather than replaying invented content; Task 5/9 tests artifacts and crash boundaries.
5. Revoke, pause, disk failure or crash races external send: no effect if cutoff wins; sent-but-no-ack is `Uncertain` and never blindly resent; Task 6/9 tests each crash boundary and fake accepted-effect count.

## Dependency and file ownership map

Before starting a task, re-read current files and coordinate with any other active implementation session. The worktree changes concurrently; never overwrite another task's work. A parallel session owns `state_kernel.rs`, `cognition.rs`, `scheduler.rs`, `executive.rs`, `state.rs`, storage `state.rs`/`sqlite.rs`, provider transports and their current tests; wait for its explicit coordination before editing those files. Preserve **one** revision space shared by `canonical_head.state_revision` and cognitive state; StateKernel and the canonical transaction remain the sole authorities. Keep complete-plan reservations `0009`–`0015` for T9–T17; the parallel session agreed to this reservation. Perception-specific migrations start at `0016` only after **every** migration `0009`–`0015` exists and the loader applies them in sequence. **Do not ship a `0016` with missing lower versions or pre-assign later migration numbers:** coordinate prerequisites and allocate each new version in execution order, then update loader/`SCHEMA_VERSION` and tests consistently. A migration must upgrade every supported existing schema and preserve foreign keys and current data. The order below is logical; follow the shared file owner sequentially. T1–T2 may proceed first, but T3 and every other task requiring a Perception migration are **blocked** until all reserved migrations `0009`–`0015` are implemented and integrated, unless both plans and migration ordering are explicitly revised together.

| Files / area | Ownership and role | Task |
|---|---|---|
| `docs/architecture/perception-platform-capabilities.md` | New capability, policy, dependency pin, exception and benchmark record | 1, then 10 |
| `crates/aelia-domain/src/perception.rs`, `crates/aelia-core/src/perception.rs` | Typed platform-neutral events, scope and ingress decisions | 2 |
| `crates/aelia-domain/src/config.rs`, `apps/aelia/src/settings.rs`, `config/aelia.example.toml` | Opt-in config, secret refs, exact allowlist, policy | 2 |
| `crates/aelia-domain/src/events.rs`, `crates/aelia-infra/src/storage/{sqlite,retention,checkpoints}.rs`, new migration | Schema/scope, event timestamps/fingerprint, deletion and backup fail-closed correctness; no platform payload retention enabled | 3 |
| `crates/aelia-core/src/ports/perception.rs`, `crates/aelia-infra/src/storage/perception.rs`, `crates/aelia-infra/src/storage/writer.rs`, new migration | Single-writer ingress/checkpoint/control metadata boundary | 4 |
| `apps/aelia/src/controller.rs`, `apps/aelia/src/{main,lib}.rs`, `crates/aelia-core/src/{executive,lifecycle}.rs` | Long-lived Core-owned ingress/participation; reuse complete-plan controller if it now exists | 5 |
| `crates/aelia-domain/src/action.rs`, `crates/aelia-core/src/{action_gateway,delivery}.rs`, `crates/aelia-infra/src/storage/gateway.rs`, migration(s) | Reuse or complete T14's single durable action/delivery authority | 6 |
| `crates/aelia-infra/src/platform/{mod,discord,discord_bot,discord_selfbot,telegram}.rs` | Platform wire isolation, one adapter/configured account, transports behind injectable ports | 7–8 |
| `apps/aelia/tests/{perception_policy,perception_storage,perception_checkpoint,perception_controller,platform_delivery,discord_platform,telegram_platform,perception_e2e,perception_load,perception_live}.rs` | Focused hermetic/ignored acceptance tests with synthetic fixtures; supporting fake transports under `apps/aelia/tests/support/` | 2–10 |
| `apps/aelia/benches/perception.rs`, `docs/architecture/{adr-rust-stack,implementation-status}.md` | Reproducible concurrent-load benchmark and honest capability/status reporting | 10 |

Module export files (`crates/aelia-{domain,core,infra}/src/lib.rs`, core `ports/mod.rs`, infra `storage/mod.rs` / `platform/mod.rs`) are modified in the task that creates the new module, sequentially. If parallel work has already introduced a requested interface, adapt to that interface rather than keeping two implementations. No task starts a network client before Task 10 activation gates.

---

## Task 1 — Freeze capability decisions and dependency boundary

**Files:** Create `docs/architecture/perception-platform-capabilities.md`; inspect `Cargo.toml`, `Cargo.lock`, `crates/aelia-infra/Cargo.toml`, `docs/architecture/adr-rust-stack.md`, complete-plan T8/T9/T11/T14/T20 and current platform docs. No product code or tokens.

**Interfaces:** Produces the capability matrix `Mode × {auth, receive, DM/group/thread visibility, resume/offset, rate limits, outgoing acknowledgment/idempotency, privacy, test tier, live eligibility}` with `unsupported`/`unknown` instead of guessed guarantees; list version+license+MSRV+runtime compatibility for proposed dependencies. Discord selfbot live stays `Blocked: platform-rules exception unapproved` until the separate decision in Global Constraints.

- [ ] **Step 1:** Inspect the current workspace/status and record which complete-plan prerequisites already exist, are in progress elsewhere, or must be delivered by Tasks 3–6. Record the running owner/session; preserve complete-plan migration reservations `0009`–`0015` and start Perception-only migrations at `0016` only after lower prerequisites are integrated.
- [ ] **Step 2:** Verify official Discord Gateway intents/content, reconnect and limited nonce; Telegram Bot API polling, topic IDs, privacy mode and send semantics. Pin documentation URLs and access date. Never assume a bot sees all group messages.
- [ ] **Step 3:** Compare usable current Rust transport/SDK candidates against owner-account mode, bot APIs, TLS verification, bounded buffers, licenses, Rust 1.92, disconnect/reconnect and std-thread ADR. Pin a version in the matrix only after confirming those facts. No version found → record `Blocked`, do not invent a library or implement a protocol from memory. Do not add dependencies to production until their transport task.
- [ ] **Step 4:** Set the initial measured SLO/workload in Task 10 as provisional engineering targets, document host and methodology, and record evidence required to reopen G-C1 if SDK requires async runtime. Separate owner approval for B7 development from live credentials and from the selfbot ToS exception.
- [ ] **Verify:** An implementer can name a transport and exact release for each implemented mode or a specific blocking capability; no credential or real account is accessed. Documentation-only gate, not `LivePass`.

## Task 2 — Whitelist, normalized social input and secret-safe config

**Files:** Create `crates/aelia-domain/src/perception.rs`, `crates/aelia-core/src/perception.rs`, `apps/aelia/tests/perception_policy.rs`; modify exports, `crates/aelia-domain/src/{config,lib}.rs`, `crates/aelia-core/src/lib.rs`, `apps/aelia/src/settings.rs`, `config/aelia.example.toml`.

**Interfaces:**
- Produce `Platform::{DiscordBot, DiscordSelfbot, TelegramBot}`; distinct `AccountId`, `ConversationId`, `ThreadId`, `MessageId`, `SourceEventId` and namespaced actor references built on the existing domain `ActorId` (do not introduce a duplicate unqualified `ActorId`); `ConversationScope { platform, account, conversation, thread: Option<ThreadId> }`.
- Produce `MessageEvent { source_identity: SourceEventIdentity, scope, message_id, operation: Create|Edit|Delete, actor: Option<ActorId>, audience, addressed_entity, reply_to, occurred_at: Option<u64>, observed_at: u64, content: Present(String)|Unavailable|NoneForDelete, origin: External|OwnOutput, confidence }`; a complete event must distinguish missing source fields from empty strings. Use source IDs/revisions supplied by the platform where available: Discord edits may have neither a stable change ID nor an edit timestamp, so preserve `SourceEventIdentity::Unavailable` in that case, coalesce only in the bounded session window and report possible duplicates/gaps after reconnect instead of fabricating a stable ID. `PerceptionPolicy::authorize(&self, &MessageEvent) -> IngressDecision` returns allow/deny and retention class without a network call.
- Produce `PlatformConfig { enabled, account, secret_ref: SecretRef, allowed_scopes, ingress_limit, output_grants }`. Entries identify platform/account and exact DM or group/channel ID; thread/topic is an additional explicit selector, not automatic authorization by parent. Each scope has `observe` and `reply` flags (default false). Config revisions are derived from validated effective config and secret references, not token values; apply only on controlled restart.

- [ ] **Step 1 — Tests:**
  - `default_configuration_starts_no_adapter`: no enabled platform entries means zero connections, observations or sends.
  - `unknown_account_cross_platform_same_id_denied`: allow Discord bot account A/channel 42; deny account B/channel 42 and Telegram account A/chat 42.
  - `dm_requires_exact_allowlist_entry`: permit only listed account+DM; deny another DM for the same account.
  - `guild_channel_and_thread_require_explicit_scope`: permit listed parent channel but deny an unlisted thread, then permit that thread only after adding its exact ID.
  - `observe_does_not_grant_reply`: `observe=true, reply=false` admits observation and denies send; `unauthorized_scope_never_reaches_core` observes zero Core calls.
  - `empty_literal_or_invalid_token_ref_rejected_without_echo` and `unknown_config_key_fails_closed`: return errors without exposing literal content or opening a DB; `undeclared_override_cannot_broaden_whitelist` fails closed.
  - `scope_revision_changes_on_whitelist_change`: changing a permitted scope changes the effective revision; token value never affects it.
- [ ] **Step 2 — Red:** `cargo test --offline --locked -p aelia --test perception_policy` fails on missing module/types before implementation.
- [ ] **Step 3 — Implement** the types/pure policy and typed config; bound IDs/fields and UTF-8 byte sizes; distinguish missing content from an actual empty text. Parse nested adapter arrays as structured TOML before conversion into domain config; extend the existing layered loader while preserving defaults → selected file → declared environment → explicit flags, and reject any undeclared override that would broaden a whitelist. Ship this documented, disabled example in `config/aelia.example.toml` (place it as a valid TOML table without changing existing examples):

```toml
[[perception.adapters]]
platform = "telegram_bot"
account = "example_bot"
enabled = false
secret_ref = "env:AELIA_TELEGRAM_TOKEN"
# Secret references are names/paths, never tokens.
[[perception.adapters.allowed_scopes]]
conversation_kind = "dm" # or "group"; exact ID only
conversation_id = "123456789"
observe = true
reply = false
```

  Add optional exact `thread_id` to a scope; without it, the entry covers only its unthreaded conversation, not all threads. No filesystem/network I/O or vendor types in domain/core. Do not add wildcard, dynamic reload, cross-platform identity linking or retained content.
- [ ] **Step 4 — Green:** rerun the command above and `cargo test --offline --locked -p aelia --test config_layered`; both pass. Verify example config leaves all modes disabled, exposes only secret references and an undeclared override cannot silently broaden a whitelist.
- [ ] **Exit — ContractPass:** Exact scope, separate direction permissions and fail-closed config are demonstrated entirely offline.

## Task 3 — Canonical scope, event identity and retention safety

**Files:** Modify `crates/aelia-domain/src/events.rs`, `crates/aelia-infra/src/storage/{sqlite,retention,checkpoints}.rs`; create the next coordinated Perception migration (`0016` or later, after lower reserved migrations) and `apps/aelia/tests/perception_storage.rs`; update migration loader and affected existing tests. Coordinate with complete-plan T3/T15/T19 owners.

**Interfaces:** Produce canonical commit support for typed `ConversationScope` with separate `visibility` and account/conversation authorization keys; preserve legacy `local`. Add `EventDraft.occurred_at: Option<u64>` and `EventEnvelope.ingested_at` (and task attempt reference where execution supplies one). Separate immutable **source-event fingerprint** from processing attempt fields: for retained canonical event types only, hash source ID/kind/scope and semantic source content; never hash `observed_at`/`ingested_at`, retry counts or mutable local timestamps. Persist the original timestamps on first commit; replay with changed source content is `IdempotencyConflict`. RAM-only platform events never persist a content-derived hash or payload; their metadata-only dedup cannot prove semantic equality after restart and must not claim conflict detection on content.

- [ ] **Step 1 — Tests:**
  - `upgrade_legacy_local_db_preserves_events_foreign_keys_and_revisions`: upgrade an old version; compare rows/revisions and `PRAGMA foreign_key_check`.
  - `private_group_scope_roundtrips_without_cross_scope_access`: the intended scoped read succeeds and any other account/conversation read is denied.
  - `unknown_occurred_at_is_not_replaced_by_ingest_time`: `None` round-trips while independently captured `ingested_at` remains present.
  - `same_source_with_new_observed_time_is_duplicate`: retained same source/content produces the original sequence despite new local timestamps; `same_source_different_content_conflicts` returns conflict with no extra event/job.
  - `edit_and_create_are_distinct`: separate stable source identities produce separate events; unknown edit identity advertises no durable dedup guarantee.
  - `transient_draft_never_persists_payload_or_index_job`: synthetic marker is absent from rows/WAL and no indexing work is created.
  - `suppression_covers_every_content_copy`: no supported retained read path returns marker after suppression, including JSON copies.
  - `checkpoint_refuses_all_retained_or_suppressed_platform_content`: backups fail closed for any such history until a ledger-aware restore exists.
- [ ] **Step 2 — Red:** `cargo test --offline --locked -p aelia --test perception_storage` fails on absent behavior.
- [ ] **Step 3 — Implement** scope migration without violating `events` foreign keys, indexes or existing state/task writes. Repair the full-envelope `approved_text`/`payload_json` duplication/suppression mismatch or fail closed on all unsupported retained paths; broaden checkpoint's retained-history guard to cover every content-bearing event kind, including suppressed history. Do not activate platform content retention until a separate end-to-end deletion gate exists.
- [ ] **Step 4 — Green:** run `cargo test --offline --locked -p aelia --test perception_storage --test canonical_envelope --test canonical_commit --test retention --test recovery --test state_kernel`; all targets pass. Assert no raw synthetic text appears in DB rows or WAL for transient input.
- [x] **Exit — ContractPass:** Scope isolation, legacy migration, timestamp/deduplication, logical suppression and backup refusal are covered in `perception_storage`, `canonical_envelope`, and `retention`. No physical erasure or platform retention is enabled.

## Task 4 — Bounded ingress, policy terminal states and checkpoints

**Files:** Create `crates/aelia-core/src/ports/perception.rs`, `crates/aelia-infra/src/storage/perception.rs`, next available migration, `apps/aelia/tests/perception_checkpoint.rs`; modify `crates/aelia-infra/src/storage/{writer,mod}.rs` and Core port exports.

**Interfaces:** Produce `IngressPort::submit(event: MessageEvent) -> Result<IngressReceipt, IngressError>`; `IngressReceipt::{AcceptedTransient, AcceptedDurable { sequence }, IgnoredByPolicy, Duplicate}` with `IngressError::{Retryable, Unavailable, Invalid}` and persistent `SourceCheckpoint { account, epoch, cursor, policy_revision }`. Only the writer executes atomic metadata/checkpoint transitions. Define receipt meanings precisely: transient acceptance means the allowed event was admitted to bounded volatile handling, **not** that its payload or cognition is recoverable. Persist only preclassified metadata, no content, raw JSON, or content-derived hashes by default.

- [ ] **Step 1 — Tests:**
  - `queue_full_returns_retryable_before_checkpoint`: fill byte/count limits, submit one event and assert Retryable and cursor unchanged; `control_path_completes_when_ingress_saturated` still commits pause.
  - `denied_event_never_hits_core_and_can_advance_terminal_cursor`: Core count remains zero while an intentionally denied update reaches its terminal checkpoint.
  - `telegram_middle_failure_keeps_offset_before_failed_update`: ordered fake IDs `[10, 11, 12]`, with 11 retryable, cause next `offset=11`; 12 is not acknowledged. `telegram_noncontiguous_ids_preserve_received_order` uses `[10, 13, 19]` and never waits for nonexistent IDs.
  - `six_day_idle_switches_to_no_offset_before_random_epoch`, `seven_day_idle_lower_random_id_is_not_discarded` and `startup_with_unknown_last_update_uses_no_offset`: fake clock and lower next ID produce omitted-offset fetch and process the update, not a stale positive offset.
  - `no_offset_reset_confirms_terminal_first_update_before_later_updates`: next offset confirms only the terminal first item; no unprocessed successor is skipped.
  - `transient_ack_crash_reports_payload_unrecoverable`: after checkpoint and restart the text is not restored and uncertainty is surfaced.
  - `duplicate_retained_event_keeps_original_sequence`; `dropped_writer_reply_does_not_cancel_commit`: retry shows original commit, not a second event.
- [ ] **Step 2 — Red:** `cargo test --offline --locked -p aelia --test perception_checkpoint` fails until new port/metadata exists.
- [ ] **Step 3 — Implement** bounded count/bytes and explicit backpressure with priority control. For each Telegram poll batch, checkpoint only the terminal prefix in received order; the next call's offset is last terminal ID + 1 if the active epoch permits it. In the no-offset idle-reset state, process at most the earliest returned update per poll, and after its terminal outcome use that update's ID + 1 on the next call to confirm it; persist the new epoch only at the policy-defined checkpoint, then resume normal ordered polling. If a previously confirmed update cannot be distinguished from an unconfirmed replay using permitted metadata, stop with explicit uncertainty rather than fabricating exactly-once. Track last observed update time, switch to omitted-offset polling after 6 idle days or uncertain startup, and reconcile epoch transitions before admitting replayed events; never claim recovery of updates already expired or confirmed. Make empty-poll/restart behavior deterministic. Discord sequence remains separate transport state, never a durable application ACK. Provide explicit gap/uncertainty state.
- [ ] **Step 4 — Green:** run `cargo test --offline --locked -p aelia --test perception_checkpoint` and `cargo test --offline --locked -p aelia --test load_conformance -- --ignored`; both pass. Inject store `Busy`/failure and confirm no unsupported ACK guarantee.
- [x] **Exit — ContractPass:** SQLite checkpoint rollback, received-order prefix, idle reset, ambiguous replay, byte limit, and restart loss reporting are covered by `perception_checkpoint` and the polling fixtures. No exactly-once guarantee.

## Task 5 — Core participation controller and volatile content boundary

**Files:** Create or extend `apps/aelia/src/controller.rs`, `apps/aelia/tests/perception_controller.rs`, test fakes in `apps/aelia/tests/support/`; modify app exports/main and the existing Core executive/lifecycle only as required. Coordinate with complete-plan T8/T9/T20 owner; never keep two competing controllers.

**Interfaces:** Produce `Controller::ingest(event: MessageEvent) -> Result<IngressReceipt, IngressError>`, `pause()`, `drain(deadline)`, `health() -> CapabilityHealth`, and an internal bounded per-scope volatile context. Integrate current `Executive`/StateKernel and derive `SocialContext` with platform/account/conversation/thread, speaker, recipients, audience, reply/reference and attribution confidence. `handle_durable_text` local fixture must not directly send platform output.

- [ ] **Step 1 — Tests:**
  - `unaddressed_group_message_observes_without_engine_or_send`: decision is Observe, engine and sender counts are zero; `addressed_dm_can_choose_respond` follows a configured deterministic response fixture.
  - `unknown_speaker_is_not_owner`, `recipient_and_group_audience_stay_distinct`: preserve unknown attribution and group audience separately from reply target.
  - `own_output_never_triggers_response`, `duplicate_stable_source_within_live_dedup_window_does_not_spawn_second_task`: zero self-trigger and at most one task in the bounded live window.
  - `slow_engine_does_not_block_other_ingress_or_pause`, `pause_blocks_admission`: hold fake engine for 5 s, assert another scope is serviced and pause prevents later admission.
  - `no_text_in_db_wal_logs_engine_session_or_index_by_default`: unique marker is absent in every enabled persistent sink; unsupported sink stays disabled.
- [ ] **Step 2 — Red:** `cargo test --offline --locked -p aelia --test perception_controller` fails on missing controller path.
- [ ] **Step 3 — Implement** controller scheduling with I/O worker boundaries, bounded per-conversation context/expiry and untrusted-source labeling; no per-message LLM call unless Core admits reasoning. Default engine disabled. Do not enable real engine session logging, inference or indexing until their capture-off, scope and egress properties pass their own gates.
- [ ] **Step 4 — Green:** run `cargo test --offline --locked -p aelia --test perception_controller --test first_behavior --test lifecycle --test cognition_regressions --test context`; all targets pass. Inspect all temporary disk/log artifacts with a unique synthetic marker.
- [ ] **Exit — ContractPass:** Ingress can produce intentional silence or a response proposal without leaking content or bypassing Core.

## Task 6 — Durable, authorized reply gateway

**Files:** Reuse/complete complete-plan T14: `crates/aelia-domain/src/action.rs`, `crates/aelia-core/src/{action_gateway,delivery}.rs`, `crates/aelia-infra/src/storage/gateway.rs`, new migration(s), `apps/aelia/tests/platform_delivery.rs`. Modify single-writer interface and exports sequentially. If T14 exists, extend it rather than adding a parallel ledger.

**Interfaces:** Produce `DeliveryIntent { response_id, delivery_id, task, attempt, fence, scope, audience, grant_revision, deadline, idempotency_key }`, `ActionGateway::prepare(intent)`, `claim(delivery_id, current_authority) -> DispatchClaim`, and `record_receipt(claim, outcome)`. `PlatformSender::send(claim, volatile_text) -> Acknowledged(external_id)|DefinitiveFailure|Uncertain` is injectable. Content stays volatile; durable rows contain only authorized metadata. With missing volatile content after restart, mark unreplayable/uncertain according to last claim, not regenerate.

- [ ] **Step 1 — Tests:**
  - `observe_permission_cannot_send`, `cross_account_channel_audience_denied`: no claim and fake transport call count zero for observation-only or wrong account/channel/audience.
  - `duplicate_response_slot_only_one_logical_intent`: retry yields the same response/delivery IDs and one intent row.
  - `revoke_before_claim_causes_zero_sends`, `revoke_after_claim_reports_inflight`: pre-claim deny calls=0; post-claim preserves in-flight uncertainty and blocks new dispatch.
  - `persist_failure_causes_zero_sends`: fail the transaction and assert adapter call count zero.
  - `crash_after_claim_before_network_is_uncertain_without_evidence`, `crash_after_accept_before_ack_never_blind_resends`: restart yields Uncertain and no additional accepted fake effect.
  - `late_receipt_only_reconciles`, `restart_with_volatile_payload_missing_does_not_regenerate`: late receipt records evidence without reviving task, and missing payload is never reconstructed.
- [ ] **Step 2 — Red:** `cargo test --offline --locked -p aelia --test platform_delivery` fails until durable gateway exists.
- [ ] **Step 3 — Implement** durable intent + outbox/claim in the single canonical transaction boundary and grant/fence recheck serialized with revoke/cancel. Exactly one dispatch path; no platform adapter can send from an unclaimed proposal. Make allowed action capabilities and uncertainty explicit per transport.
- [ ] **Step 4 — Green:** run `cargo test --offline --locked -p aelia --test platform_delivery --test delivery --test task_transitions --test recovery`; all targets pass. Fake transport records both attempted calls and actual accepted effects for crash/race cases.
- [ ] **Exit — ContractPass:** All outbound sends are brokered; no fabricated exactly-once or read receipt.

## Task 7 — Discord bot adapter and separately gated selfbot boundary

**Files:** Create `crates/aelia-infra/src/platform/{mod,discord,discord_bot,discord_selfbot}.rs`, `apps/aelia/tests/discord_platform.rs`, `apps/aelia/tests/support/discord_fake.rs`; modify infra exports/dependencies only after Task 1 pin. Both adapters consume Tasks 2/4/6; share normalization only where wire contracts are verified identical.

**Interfaces:** Produce injectable `DiscordTransport` with connect/read/heartbeat/resume and bounded send capabilities; `DiscordBotAdapter` maps official Gateway events and sends **only** an authorized `DispatchClaim`; `DiscordSelfbotAdapter` remains distinct and disabled. Both emit `MessageEvent` with exact configured account/scope and source event identity, and surface readiness, missing permissions/content, rate limit and gap status. The selfbot implementation must use a verified compatible upstream transport; no undocumented protocol behavior may be guessed.

- [ ] **Step 1 — Tests:**
  - `dm_and_guild_scope_map_separately`, `mention_reply_audience_and_thread_are_preserved`: fixtures produce exact account/channel/thread and separate recipient/audience.
  - `missing_message_content_is_unavailable`, `discord_edit_delete_are_not_create_duplicates`, `edit_without_stable_revision_reports_dedup_limit`: missing content is not fabricated, edit/delete differ from create and unsupported edit dedup is reported.
  - `resume_replays_duplicate_without_double_task`, `invalid_session_reports_possible_gap_without_history_fetch`: bounded-session replay creates one task; invalid session reports possible gap and history fetch count stays zero.
  - `own_account_event_does_not_trigger`, `bot_and_selfbot_accounts_do_not_share_permissions`: no self-trigger or credential/scope crossover.
  - `unauthorized_send_or_missing_claim_makes_zero_transport_calls`, `limited_nonce_does_not_authorize_unbounded_retry`: deny unclaimed dispatch and do not retry past documented dedup evidence.
  - `selfbot_live_disabled_without_exception_and_activation`: both explicit recorded exception and activation are required before any live connection.
- [ ] **Step 2 — Red:** `cargo test --offline --locked -p aelia --test discord_platform` fails on missing adapter types.
- [ ] **Step 3 — Implement** official bot adapter against the Task 1 pinned transport, reconnect/resume/heartbeat and gateway intents; map event source/actor and preserve unknown values. Add the distinct selfbot adapter and fake transport boundary. If Task 1 finds a verified compatible personal-account transport, implement its real connector behind the explicit exception/activation gate and test it hermetically; otherwise record the live selfbot connector as blocked, not complete. Preserve ToS conflict gate; no request for user token or actual login. Do not masquerade as a browser, evade detection or suppress enforcement.
- [ ] **Step 4 — Green:** run `cargo test --offline --locked -p aelia --test discord_platform`; it passes hermetically, including rate-limit/429, disconnect, backpressure and secret-redaction cases.
- [ ] **Exit — ContractPass:** Official bot and selfbot fake boundaries are testable and isolated. A non-implementable or unapproved selfbot live transport remains explicitly blocked, not silently substituted by bot.

## Task 8 — Telegram Bot API adapter

**Files:** Create `crates/aelia-infra/src/platform/telegram.rs`, `apps/aelia/tests/telegram_platform.rs`, `apps/aelia/tests/support/telegram_fake.rs`; modify infra module exports/dependencies after Task 1 pin. Consumes Tasks 2/4/6.

**Interfaces:** Produce injectable `TelegramTransport::get_updates(offset: Option<i64>, timeout, limit)` and `send_message(claim, volatile_text)`, and `TelegramBotAdapter` mapping `message`/`edited_message` updates, chats, sender, reply and topic. Use long polling only, one active poller per bot token, explicit `allowed_updates`; verify webhook is absent rather than deleting it automatically. Preserve chat/thread scope; do not assume every group message is observable under privacy mode.

- [ ] **Step 1 — Tests:**
  - `private_group_and_topic_map_to_exact_scope`, `edited_message_is_distinct_from_create`: map private/group/topic identifiers exactly and preserve distinct update IDs.
  - `privacy_mode_missing_message_not_claimed_as_lossless_history`: capability status reports visibility restrictions, not full group coverage.
  - `middle_batch_retry_preserves_earlier_offset`, `idle_week_lower_update_id_processed_without_discard`: reuse T4's `[10,11,12]` and random-lower-ID cases through transport calls.
  - `crash_before_offset_retries_without_second_logical_task_when_metadata_allows`, `outage_over_24h_reports_possible_loss`: demonstrate only metadata-supported dedup and report expired-updates gap.
  - `webhook_already_configured_fails_closed`: no webhook deletion or polling occurs; `send_timeout_uncertain_without_resend`: effect count does not increase after uncertain timeout.
  - `rate_limit_and_secret_redacted`: retry follows documented limit and synthetic token never appears in errors/logs.
- [ ] **Step 2 — Red:** `cargo test --offline --locked -p aelia --test telegram_platform` fails on missing adapter.
- [ ] **Step 3 — Implement** polling with ordered checkpoint protocol from Task 4, remote error/backoff/jitter, bounded responses, missing fields and cancellation. Route sends solely through claimed delivery. Never log Telegram URLs containing bot tokens. Do not call `deleteWebhook` or discard pending updates automatically.
- [ ] **Step 4 — Green:** run `cargo test --offline --locked -p aelia --test telegram_platform --test perception_checkpoint`; both targets pass hermetically.
- [ ] **Exit — ContractPass:** Polling, privacy-mode limitations, offset/idle behavior and uncertain send are covered without a real bot.

## Task 9 — Three-adapter end-to-end, restart and privacy scenarios

**Files:** Create `apps/aelia/tests/perception_e2e.rs`; extend test fakes/support and controller only sequentially. Consumes Tasks 2–8.

**Interfaces:** A deterministic harness injects fake adapters, clock, engine and sender into the same production composition path, with a temporary SQLite store. It records event/decision/claim/receipt IDs and effect counts, never raw credentials.

- [ ] **Step 1 — Tests:**
  - `each_adapter_dm_and_group_whitelist_to_optional_reply`: six synthetic scenarios produce the expected Observe or brokered Respond; fake accepted-effect count matches approved responses. For `discord_selfbot`, this is a contract fake only unless Task 7 found a verified live transport; it is not evidence of a functional selfbot connection.
  - `same_id_in_three_modes_stays_isolated`, `unlisted_chat_and_own_output_produce_no_core_task_or_send`: same numeric IDs do not cross account/platform boundaries and denied/self events cause zero task/send calls.
  - `concurrent_three_adapters_preserve_per_conversation_order`: concurrent fake inputs retain receive order within each conversation without global serialization.
  - `partial_content_and_unknown_actor_remain_labeled`, `offline_outages_report_gap_or_unknown_not_fake_success`: preserve unknown fields and explicit gap.
  - `crash_at_ingress_commit_cursor_and_dispatch_boundaries`, `grant_revoke_and_shutdown_during_inflight`: assert allowed retry/uncertain status and fake effect counts at each cutoff.
  - `transient_payload_absent_from_all_persistent_artifacts`: search all enabled test DB/WAL/log/session/index/backup artifacts for marker and assert absent.
- [ ] **Step 2 — Red:** `cargo test --offline --locked -p aelia --test perception_e2e` fails until wiring is complete.
- [ ] **Step 3 — Implement** composition wiring, observable health/gap status and bounded shutdown; no network, no live credentials. Ensure each created task and response carries the original scope and has one authoritative owner. Inspect the SQLite DB/WAL, logs, crash files, fake engine/session artifacts, checkpoint/export surface and index sinks for unique marker text; where inspection is impossible, keep that capability disabled.
- [ ] **Step 4 — Green:** run `cargo test --offline --locked -p aelia --test perception_e2e`, then `cargo fmt --all -- --check`, `cargo clippy --offline --workspace --all-targets --locked -- -D warnings`, `cargo test --offline --workspace --locked`, `cargo build --release --offline --workspace --locked`. Require successful exit for each; report exact failures and counts.
- [ ] **Exit — ContractPass:** Synthetic DM/group chat works end-to-end through production boundaries; no claim that any real connector or model is enabled.

## Task 10 — Performance gate, opt-in live evidence and activation

**Files:** Create `apps/aelia/benches/perception.rs`, `apps/aelia/tests/perception_load.rs` with ignored performance test and `apps/aelia/tests/perception_live.rs` with ignored opt-in live tests; modify `apps/aelia/Cargo.toml` bench declaration, `docs/architecture/{perception-platform-capabilities,adr-rust-stack,implementation-status}.md`. Consumes Task 9.

**Interfaces:** Produce benchmark report `PerceptionBenchmark { host, build, adapter_count, message_size_distribution, offered_rate, accepted, refused, completed, errors, p50/p95/p99, queue_wait, writer_wait, control_latency, cpu, peak_rss, disconnect_gap_count }` and one capability/activation decision per mode/scope; neither benchmark nor tests directly enable connectors.

- [ ] **Step 1 — Freeze provisional SLO and workload before measuring:** on the declared target host, release build, one warmed process with three independent fake transports, 1,000 synthetic 256-byte text messages evenly distributed across >=30 allowlisted conversations, 100 msg/s offered for 10 seconds, plus a 5-second fake engine stall and one fake transport stall; measured ingress time is adapter-decoded input → Core participation decision, excluding external network/model time. Proposed pass: >=99% of offered events admitted, no more than 1% explicit pre-acceptance refusals and zero accepted-event loss/duplicates; completed, non-rejected events p95 <= 25 ms and p99 <= 100 ms; pause/control p99 <= 500 ms under load; queue/RSS remain bounded and return near baseline after drain. Run three repetitions, record full distributions, rejection/timeout counts, CPU and peak RSS. Provisional thresholds are engineering choices, not established product SLOs; a failed gate blocks activation until remeasurement after change or explicit revised requirements.
- [ ] **Step 2 — Red:** add ignored load test `single_runtime_three_transports_meets_declared_slo` in `apps/aelia/tests/perception_load.rs` and run `cargo test --offline --locked -p aelia --test perception_load -- --ignored` before performance wiring; it fails until the harness/metrics exist. Add `[[bench]] name = "perception"; harness = false` and run `cargo bench --offline --locked -p aelia --bench perception` for measured output.
- [ ] **Step 3 — Implement/measure:** rerun `cargo test --offline --locked -p aelia --test perception_load -- --ignored` and `cargo bench --offline --locked -p aelia --bench perception` for three recorded repetitions. Compare against current G-C1 baseline; measure CPU/RSS using declared OS tooling and error if metrics unavailable rather than writing 0. Report throughput, timeouts, refusals, gap conditions and stalled/failed samples separately, not only successful percentiles. If G-C1 or these SLOs fail, first profile and tune bounded queues/worker separation; evaluate Tokio in infra only with a new recorded benchmark/ADR, then process isolation only if demonstrated necessary. Do not claim a one-runtime win absent comparison.
- [ ] **Step 4 — Opt-in live only after explicit approval:** create ignored tests with synthetic allowlisted account/channel messages and secret refs; default test run has zero network. Run official Discord and Telegram probes only with separate user approval for exact account/scope and after capability/privacy/transport gates; record platform visibility/permissions, timings and outages without personal data. A selfbot probe also requires the separate documented §13 exception, risk acceptance and activation approval; otherwise label `Blocked`, do not collect a user token. Never test another person's account or server without authorization.
- [ ] **Step 5 — Release decision:** per mode/scope, document `ContractPass`, `LivePass` or `ProductionEnabled`, exact pinned profile, granted capabilities, whitelist revision, privacy/retention, measured SLO and known limits. Production enablement additionally requires verified Core/engine logging+egress policy, durable gateway, recovery/control and explicit owner authorization; otherwise leave disabled. Update status without claiming Phase I completion.
- [x] **Exit — local performance and remaining gates recorded:** [three unchanged release repetitions with durable prefix batching](../../architecture/adr-rust-stack.md#durable-telegram-prefix-batching-2026-12-15) met the decoded ingress latency target, measured writer wait, and retained terminal-prefix rollback guarantees. Separate real engine-stall, RSS-after-drain, live platform and activation evidence remain outstanding. Keep connectors disabled.

## Implementation sequencing and handoff

`T1 → T2 → T3 → T4 → T5 → T6 → {T7, T8} → T9 → T10`. The owner superseded the previous multi-agent handoff: one implementation agent uses the existing working tree and the single canonical writer. The Perception slice uses `0016`–`0019` after the existing `0008` schema; it does not claim completion of the other Phase I tasks originally associated with `0009`–`0015`. Any later implementation of those tasks must use new migrations above the active schema version, not backfill skipped version numbers. See [implementation status](../../architecture/implementation-status.md) for accepted local evidence and unresolved activation gates.

### Self-review against the specification

- **Coverage:** §§3–5 map to T2–T6; §8.9 is fail-closed in T3 with retained platform content deferred; §11 maps to T2/T5–T8; §§13–14 to T2–T10; §17 evidence tiers and acceptance map to T9–T10. Audio/vision and full memory deletion/provider reconciliation are explicitly outside this text-only slice, not claimed complete.
- **Interface sequence:** Each port/type is introduced before use; platform code never directly invokes storage or sends without a claim. Names/signatures in this plan are target boundaries and must be reconciled with parallel prerequisite work before edits, not duplicated.
- **Review-focus coverage:** cross-scope tuple/thread T2/T6; Telegram offset/idle T4/T8; Discord duplicate/edit/missing content T3/T7; privacy/crash T5/T9; revoke/dispatch race T6/T9.
- **Test cadence:** Each coding task defines a focused red → minimal implementation → green target; T9 runs the entire workspace after integration and T10 evaluates runtime load. All fake/live/production distinctions and skipped tests must be reported accurately.
- **Remaining deliberate gates:** runtime transport pins and selfbot compatibility are evidence-dependent T1 outcomes; Discord selfbot live exception is separately blocked; engine capture/egress and actual owner live authorization are prerequisites, not implied by an offline plan.

This plan is a review artifact, not permission to change account settings, use secrets, start a live bot, modify Discord's rules, publish changes or commit. Resolve the explicit selfbot platform-rules exception and the proposed transient-retention default at the next applicable activation decision; until then the safe defaults above apply.
