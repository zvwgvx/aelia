# Hindsight preflight (Task 5 / G-H1)

> **Status: BLOCKED for live execution — compile-checked contract only.**
> No live pass is claimed. Production ingestion is **not** enabled.
> Tier in plan terms: tests compile and are hermetically green, but the
> `LivePass` gate for G-H1 is **not met** until the ignored suite runs
> against the pinned stack (see §7 for the precise blocker).

This document is the Task 5 deliverable record: what the pinned upstream
API actually offers (read from source/OpenAPI at the pin, not assumed),
how the isolated preflight is wired, what the ignored tests assert, and
exactly what remains blocked. It feeds Task 15 (deletion ledger / outbox
worker) and Task 16 (retain/recall adapter) / Task 17 (reflect).

## 1. Pins and provenance

| Item | Value | How verified |
|---|---|---|
| Upstream source | `hindsightai/hindsight` `a37f1f3bc7541195ffbb1492b34d957198475698` (`v1.3.2`) | Checkout at `/tmp/aelia-upstreams/hindsight`; `hindsight-docs/static/openapi.json` `info.version = 1.3.2`, `info.title = Hindsight HTTP API` |
| OpenAPI document | sha256 `d1eeca290a2b844f7d986a647a8130b4a7f5e9d9c9af3cf0154aa1456d0ff807` (818,361 bytes) | `sha256sum` on the pinned checkout file |
| Hindsight API image | `ghcr.io/vectorize-io/hindsight-api@sha256:d0b69080da1ac67179a7646803ffa5a35b6d88a160c4b01cb33104fe4a1de35a` | `docker manifest inspect` returned a multi-arch OCI index (amd64/arm64 manifests); **not pulled/run** in this environment (see §7) |
| pgvector image | `pgvector/pgvector@sha256:63e9cea029fb69c2afb405eadc3e39e40d0619028d7745d203c04fd3352d3f2d` (`pg18` index digest) | Registry `Docker-Content-Digest` header for `pgvector/pgvector:pg18`, 2026-12-14; **not pushed into compose as a floating tag** |
| Evaluation fixture adapted | `/tmp/aelia-upstreams/evaluation/compose.yaml` sha256 `1832fa3199d414a7c487a79b7c721975296f70f117acb6168068257b47f18b04` | `sha256sum`; adapted into `deploy/hindsight/compose.yaml` (§6) |
| DB / pgvector version (expected) | PostgreSQL 18 + pgvector (`pgvector/pgvector:pg18` family) | Upstream `docker/docker-compose/external-pg/docker-compose.yaml` defaults `HINDSIGHT_DB_VERSION=18`; runtime version **not yet observed live** |

No `latest` tag is used anywhere. Both images are digest-pinned.

## 2. Isolation finding (the load-bearing result)

Read from pinned source, `hindsight-api-slim/hindsight_api/extensions/builtin/tenant.py`:

- `DefaultTenantExtension` performs **no authentication** and returns the
  single configured schema (`HINDSIGHT_API_DATABASE_SCHEMA`, default
  `public`, `config.py:1342`).
- `ApiKeyTenantExtension` validates the caller against
  `HINDSIGHT_API_TENANT_API_KEY` and then returns **the same single schema
  for every authenticated request**. Its own docstring states: *"For
  multi-tenant setups with separate schemas per tenant, implement a custom
  TenantExtension that looks up the schema based on the API key or token
  claims."*

Consequences for AELIA, recorded as the G-H1 isolation decision:

1. **One tenant API key does not isolate two AELIA scopes.** Authentication
   proves the caller holds the key; it grants no per-bank or per-scope
   storage boundary. Any holder of the key can address any bank in the
   schema.
2. **Tags are a recall filter, not authorization** (`RecallRequest.tags_match`
   with `any/all/any_strict/all_strict/exact`). Tag filtering happens
   *after* retrieval narrowing inside one bank; it must never be the
   isolation mechanism. This matches the existing capability record in
   `aelia-capabilities.md`.
3. **Bank is the storage boundary available today.** Separate banks in one
   schema isolate documents/memory units/operations/config per bank_id in
   the API's data model, but a single shared credential can still address
   both banks. The preflight therefore proves *bank-level* separation
   (no cross-bank sentinel leakage) **plus** caller-side enforcement:
   AELIA's `HindsightConfig::retain_with_transport` already refuses when
   `provenance.scope != bank` or the configured bank differs, and recall
   rejects results whose `metadata.scope` differs from the requested bank
   (`crates/aelia-infra/src/memory/hindsight/mod.rs`).
4. **Schema/tenant-per-scope requires a custom `TenantExtension`** (or a
   separate deployment/credential per scope). Until such an extension is
   deployed and probed, the decision is: **one bank per AELIA scope, one
   credential per deployment, caller-side scope checks mandatory, and no
   scope may share a bank with another scope.** If a future scope cannot
   get its own bank, that scope stays disabled.

The live two-bank test in `hindsight_preflight.rs`
(`preflight_two_scope_isolation_and_provenance`) encodes exactly this:
retain a distinct sentinel per bank, recall same-bank (must hit, with
provenance), recall cross-bank with the other scope's tag (must miss).

## 3. Tenant / auth mode in the preflight stack

`deploy/hindsight/compose.yaml` uses `ApiKeyTenantExtension` with the key
supplied as `${HINDSIGHT_API_KEY}` (environment interpolation only; the
file contains no literal secret). Requests authenticate with
`Authorization: Bearer <key>`. Two caveats recorded for Task 16:

- The key is a *deployment* credential, not a per-scope credential. AELIA
  must treat possession of the bank-scoped config (`AELIA_HINDSIGHT_BANK_ID`
  + key ref) as the authorization boundary and never expose the raw key to
  the engine/core layers — only `SecretRef` (`env:`/`file:`) crosses into
  `aelia-infra` (`HindsightConfig::resolve_api_key`).
- `HINDSIGHT_API_ENABLE_BANK_CONFIG_API` defaults to `true` upstream
  (`config.py:1951`); it gates only *writes* (GET config is always
  available). The compose file sets it explicitly so the PATCH-readback
  test does not silently depend on a default. Note `BankConfigResponse`
  is returned by GET/PATCH/DELETE config regardless.

## 4. Operation poll semantics

Pinned API (`OperationStatusResponse`, `/v1/default/banks/{bank_id}/operations/{operation_id}`):

- Statuses: `pending`, `processing`, `completed`, `failed`, `cancelled`,
  `not_found`. Terminal: `completed | failed | cancelled | not_found`.
  This matches `aelia_domain::MemoryOperationStatus::{Pending, Processing,
  Completed, Failed, Cancelled, NotFound}` exactly.
- Async retain (`POST .../memories` with `"async": true`) returns
  immediately with `operation_id` (`RetainResponse`). A client-supplied
  `operation_id` (UUID) makes resubmission idempotent: same id returns the
  original operation; reusing an id for a different operation returns
  HTTP 409. Task 16 should use `document_id`-derived operation ids so a
  lost acknowledgement retries without duplicating work.
- Polling is **`GET`** on the operation resource (optional
  `?include_payload=true`). Completed operations remain queryable for a
  retention window, then are pruned (poll may then return `not_found` —
  callers must not treat a pruned completed operation as failure).
- `DELETE .../operations/{id}` cancels a pending/processing operation
  (409 if already terminal); `DELETE .../operations/{id}/delete` deletes
  the operation record. `POST .../operations/{id}/retry` exists.
- Child operations: batch retains may surface `child_operations`; parent
  completion semantics must be probed live before Task 16 relies on a
  single `operation_id`.

**Divergence found in the current AELIA adapter** (record, not fixed here —
Task 16 owns `hindsight.rs`): `retain_with_transport` polls with
`POST /v1/default/banks/{bank}/operations/{operation_id}` with an empty
body, up to 16 attempts with no sleep, and maps exhaustion to
`ProviderError::Ambiguous`. The pinned contract is GET-based. The
preflight's `retain_and_poll` uses GET with exponential backoff
(250 ms → 5 s, 120 attempts) and records the observed transition sequence
(`pending → processing → completed` expected). Task 16 must switch the
adapter to GET polling with deadline/backoff and map non-terminal
exhaustion to `Pending { operation_id }`, never to `Completed`.

Latency: not measured (no live run). The preflight test prints elapsed
poll time per scope when run; §7 requires at least one recorded sample
before G-H1 can close.

## 5. Recall provenance, reflect fields, and `bank_config_revision`

### Recall (`POST .../memories/recall` → `RecallResponse{results: RecallResult[]}`)

`RecallResult` carries: `id` (required), `text` (required), `type`,
`entities`, `context`, `occurred_start/end`, `mentioned_at`, `document_id`,
`metadata` (string map), `chunk_id`, `tags`, `source_fact_ids`,
`proof_count`, `scores{final, reranker?, semantic?, keyword?}`, `attachments`.
Options: `results[].chunks` (via `include.chunks`), `entities`,
`source_facts` (+ `source_facts_truncated`).

AELIA's provenance contract (`Provenance{source_id, source_revision,
deletion_generation, scope}`) is **not** returned natively: it round-trips
only if the caller stores it in `MemoryItem.metadata` at retain time
(string-valued map) and the extractor preserves it onto extracted facts.
The current adapter already writes exactly those four metadata keys at
retain and requires them back at recall. Gaps to probe live:

- `document_id` in recall results is the *document* the fact came from —
  AELIA's Task 16 `document_id = "{source_id}@{revision}#{generation}"`
  scheme will make this derivable, but only if extraction preserves the
  retain-time `document_id` (probe required).
- `metadata` values are strings upstream; the adapter already accepts
  both numbers and numeric strings.
- Observation-type results carry `source_fact_ids` → `source_facts` for
  lineage; derived items without lineage must be quarantined by Task 15,
  not adopted. The preflight asserts per-result `metadata.source_id` and
  `metadata.scope` presence on same-scope recall.

### Reflect (`POST .../reflect` → `ReflectResponse`)

`ReflectResponse{text (required), based_on?, structured_output?,
structured_output_error?, usage?, trace?}`. Evidence (`based_on.
{memories, mental_models, directives}` of `ReflectFact{id?, text, type?,
document_id?, chunk_id?, tags?, metadata?, ...}`) is present **only when
the request sets `include.facts`**. Without it, reflect returns bare text
with no auditable evidence — Task 17's adoption gate must require
`include.facts` and reject evidence-free reflect output. `usage` gives
token counts; `trace` (with `include.tool_calls`) gives tool/LLM calls.
There is no provider/model field and no bank-config revision in the
reflect response. Native fields that exist: `based_on.memories[].id`,
`document_id`, `metadata`, `tags`; `usage.{input,output,total}_tokens`.

The preflight reflect test requests `include:{facts:{}}`, requires
non-empty `text`, iterates `based_on.memories`, and fails if a fact lacks
both `id` and `document_id` lineage (BLOCKED for Task 17, not silently
adopted).

### Bank config and `bank_config_revision` — upstream gap

`GET/PATCH/DELETE /v1/default/banks/{bank_id}/config` →
`BankConfigResponse{bank_id, config, overrides}`. **There is no
`bank_config_revision`, `revision`, or `version` field** anywhere in the
response (verified in the pinned OpenAPI schema and in
`hindsight_api/api/http.py` `BankConfigResponse` model; `grep -rn
'bank_config_revision|config_revision'` over the pinned source returns
nothing). GET returns the fully resolved config (global → tenant → bank);
PATCH takes `BankConfigUpdate{updates}` (Python field names or
`HINDSIGHT_API_*` env names; only hierarchical fields overridable);
DELETE resets bank overrides.

Decision recorded for Task 17: AELIA derives `bank_config_revision`
**locally** as a deterministic hash of the canonicalized resolved
`config` object (the preflight test implements FNV-1a over
key-sorted canonical JSON as `local_config_revision`). Changing any
resolved value changes the revision; Task 17 marks projections stale on
revision change and must never claim the server issued a revision.
Caveat: resolved config may include volatile/global values, so Task 17
should hash only the AELIA-relevant subset (missions, disposition,
retain/recall directives) once that subset is frozen — the preflight
hashes the whole resolved document purely to prove sensitivity to change.

## 6. Delete / reconcile API

There is **no per-memory-unit DELETE** in the pinned API. Available
deletion surfaces:

| Operation | Endpoint | Semantics |
|---|---|---|
| Delete one document (cascading) | `DELETE /v1/default/banks/{bank}/documents/{document_id}` | `DeleteDocumentResponse{success, message, document_id, memory_units_deleted}`; deletes document + extracted units + links; irreversible |
| Clear whole bank memories | `DELETE /v1/default/banks/{bank}/memories[?type=world\|experience\|observation]` | `DeleteResponse{success, message?, deleted_count?}`; bank profile preserved |
| Clear observations | `DELETE /v1/default/banks/{bank}/observations` | Removes consolidated observations |
| Clear one unit's observations | `DELETE /v1/default/banks/{bank}/memories/{memory_id}/observations` | Narrower than document delete |
| Delete bank | `DELETE /v1/default/banks/{bank_id}` | Whole-bank removal |
| Cancel operation | `DELETE .../operations/{id}` | Pending never starts; processing is cooperative (may finish current batch) |
| Delete operation record | `DELETE .../operations/{id}/delete` | Removes the operation row |

Synchronicity: the OpenAPI descriptions present document/bank deletes as
direct (synchronous) operations returning counts — there is no async
operation handle for delete in the pinned schema. **This is not yet
live-probed** (§7): the preflight asserts the observable contract —
DELETE returns `success=true` with a count, subsequent
`GET .../documents/{id}` no longer returns the original text, and recall
no longer returns the sentinel.

Reconcile / late-write conditions for Task 15/16:

1. **Upsert resurrection**: retaining with a previously deleted
   `document_id` recreates the document (retain upserts by
   `document_id`). A retain that was in flight when deletion happened can
   therefore reappear after the delete. Caller-side defence is mandatory:
   check deletion generation + scope revision **before** dispatch and
   again **after** the remote call (Task 15 pre/post-dispatch fence), and
   treat any returned evidence whose generation is stale as quarantined.
   The preflight's late-write probe records this behaviour explicitly
   instead of asserting it away.
2. **No tombstone read**: there is no "is deleted" query; AELIA's deletion
   ledger (Task 15) is the authority. Reconcile = ledger state vs
   (document GET status, recall emptiness, operation status).
3. **Observations/mental models derived before delete** may retain
   consolidated text after raw facts are deleted; Task 15 must invalidate
   cached models on generation bump and Task 17 must not adopt stale
   reflections. Clearing observations is a separate call — deletion is
   only `Complete` when document delete + observation clear + recall
   emptiness are all observed (or explicitly recorded as blocked).
4. **Operation cancel is cooperative** for `processing` operations: a
   cancelled retain may still have written its current batch. Reconcile
   must check document/recall state after cancel, not assume absence.

## 7. What was run, what is blocked, and the exact unblock path

### Executed in this environment (2026-12-14)

| Command | Result |
|---|---|
| `docker manifest inspect pgvector/pgvector:pg18` | Index digest resolved: `sha256:63e9cea0…` (amd64 `4ca94943…`, arm64 `c0b7e884…`) |
| `docker manifest inspect ghcr.io/vectorize-io/hindsight-api@sha256:d0b69080…` | Multi-arch index resolvable (amd64 `543d5ecb…`, arm64 `ec2a69f2…`); image **not pulled** |
| `docker-compose -f deploy/hindsight/compose.yaml config -q` (dummy env values) | Exit 0 — interpolation valid |
| same, without env | Fails closed naming each missing variable (expected) |
| `cargo test --offline --locked -p aelia --test hindsight_preflight --no-run` | Compiles clean |
| `cargo test --offline --locked -p aelia --test hindsight_preflight` | `0 passed, 6 ignored` — default suite unaffected |
| `cargo test --offline --locked -p aelia --test hindsight_preflight -- --ignored --nocapture` (no env) | `1 passed` (env-gate shape), `5 failed` — each fails fast with `BLOCKED: set AELIA_HINDSIGHT_PREFLIGHT=1 …` from `require_env()`. **No live pass faked.** |
| `cargo test --offline --locked -q` (workspace) | `74 passed, 12 ignored` (was 69 passed before this task; +5 from parallel tasks, this task adds 6 ignored) |
| `cargo fmt --all -- --check`, `cargo clippy --offline --workspace --all-targets --locked -- -D warnings` | Clean |

Docker/Colima were available (`docker 29.10.2`, Colima running aarch64,
`docker-compose 5.8.1` standalone binary; `docker compose` subcommand
absent). No images were present locally (`docker images` empty) and no
container was started.

### Generative preflight blocker

The December 14 generative preflight did not run because the required
secret references were not visible to that invocation. Verified by name only (values never
read/printed): `HINDSIGHT_DB_PASSWORD`, `HINDSIGHT_API_KEY`,
`AELIA_INFERENCE_BASE_URL`, `AELIA_INFERENCE_API_KEY`,
`AELIA_INFERENCE_MODEL`, `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` are all
unset; there is no `.env` in the repo and no `env:` secret ref configured
for Hindsight. The stack additionally requires a reachable
OpenAI-compatible LLM endpoint for retain extraction/embeddings and
reflect (upstream `HINDSIGHT_API_LLM_PROVIDER=openai` with base URL/key/
model) — inventing one (e.g. a fake local server) would not prove the
pinned retain→poll→recall→reflect path, so it was not done.

Per task rules ("credentials only through environment secret references
already present; otherwise produce compile-checked ignored tests plus a
precise blocker record and do not fake a live pass"), the live run is
recorded as **BLOCKED**, not passed.

### Isolated pinned deployment (2026-12-15)

Both OCI index digests resolved to local `linux/arm64` images. The API image's version and revision labels matched the pin; no independent signature was verified. Disposable services ran on an internal network with no published ports; a loopback relay exposed only the API to the Rust test. PostgreSQL reported **18.7**, pgvector **1.0.0**, and the API **1.3.2**. An independently generated tenant key was required for the bank API; authenticated writes, readback, and reset passed in two new banks. A single tenant key could access both banks; this is not per-bank authorization.

With `HINDSIGHT_API_LLM_PROVIDER=none`, offline bundled `BAAI/bge-small-en-v1.5` and `hindsight-ai/hs-rerank-1` served chunks-only recall. With the isolated endpoint and secret references supplied, the result of `cargo test --offline --locked -p aelia --test hindsight_preflight conformance_outbox_recall_late_retain_and_reconcile_after_restart -- --ignored --nocapture` was **1 passed, 0 failed, 6 filtered** (3.67 s). The production Rust worker's leased retain, GET poll, and scoped recall took **746.53 ms** and **710.77 ms** for the two initial documents; these are end-to-end smoke samples, not recall latency percentiles. The other bank's synthetic sentinel did not appear in recall. One retain was accepted before source suppression and settled afterward. The remote document was visible to the probe, while canonical reads excluded it. After reopening SQLite, reconciliation removed both suppressed documents and preserved the second bank's recall. Neither provider process was restarted, and the order of the remote write relative to source suppression was not measured.

`LivePass` applies only to this policy, storage, retrieval, and reconciliation path. No Ember inference, extraction, reflect, mental-model refresh, independent restore cutover or §17.2 evaluation ran. The configured Muse Ember route and secret reference were not visible in the inspected AELIA sources. The Compose generative deployment was not started, and runtime ingestion remains off.

### Provider interruption under record pressure (2026-12-15)

The same isolated chunks-only deployment ran `cargo test --offline --locked -p aelia --test hindsight_preflight conformance_poll_survives_provider_outage_and_storage_pressure -- --ignored --nocapture`: **1 passed, 0 failed, 8 filtered** (1.16 s). With one real retain accepted, a private test driver suspended only the disposable Hindsight API/worker container. It left PostgreSQL running and did not replace any response. The worker recorded the failed GET poll as retryable with the same operation ID; canonical scoped recall returned `Unavailable` and the retained source remained intact but was not marked indexed.

The Controller acknowledged **six** local greetings before record pressure gave **one** explicit retryable refusal; pause returned in **1.743 ms**. After SQLite/coordinator restart and provider resume, two further GET polls settled that same operation while ordinary admission remained blocked. The first could still return pending; success requires the durable terminal state and exact scoped source provenance. Observed index readiness took **469.611 ms** from after provider resume through coordinator start, settlement and status polling. The failed recall took **18.238 ms**; the separate completed, grounded recall took **125.755 ms**. These are single samples with an injected logical retry clock, not a retry-wall-time estimate or latency distribution.

After adding private memory status, the same probe passed again (**1/1**, 1.11 s): one retrying retain and zero current projections during suspension, then zero retrying and one current projection at the expected source sequence. It again observed six greetings, one refusal and two recovery polls. Pause was **1.784 ms**, failed recall **17.229 ms**, observed recovery **463.502 ms**, and completed recall **105.259 ms**. The timings do not establish an improvement from the diagnostics change.

To reproduce, use a new disposable pinned stack and an empty private absolute directory in `AELIA_HINDSIGHT_OUTAGE_DIR`, in addition to the normal live preflight environment. The driver acknowledges `suspend` with `suspended` after pausing only the API/worker and `resume` with `resumed` after unpausing it. Never point this probe at a shared service. This `LivePass` covers a temporary provider suspension and recovery of an already-submitted chunks-only retain. It does not verify process/container replacement, a database restart, a failed initial POST or delete, or a live model outage. The successful run cleaned up the isolated services and network.

### Task-fenced investigation (2026-12-15)

The [two-probe scenario](../../apps/aelia/tests/hindsight_preflight.rs) indexed the two conflicting seal reports from `chunks-v1` through the coordinator, then reopened the canonical store. Under one running task and a matching memory grant, the Controller's initial recall returned Rafa's report and a distinct counterevidence query returned Lei's report. Both came from real pinned Hindsight with current, scoped canonical provenance. The adopted state and journal head were unchanged. The two recalls and Controller checks took **386.012 ms** against a **3 s** task budget, with at most one retained source per read in this two-source scenario. This is one end-to-end sample, not a latency distribution.

On a new isolated, chunks-only stack with the normal preflight environment, `cargo test --offline --locked -p aelia --test hindsight_preflight conformance_task_investigation_recovers_both_seal_reports -- --ignored --nocapture` passed **1/1** (9 filtered, 1.43 s). The plan and expected source order were fixed before the run. `LivePass` covers only retrieval of separately attributed reports under this plan. No model decided which report was true, adopted a belief, or ran a tool callback. Production Chat, generative synthesis, and full §17.2 comparison were not exercised.

### Canonical source times after reopen (2026-12-18)

The same two-probe test now indexes source envelopes with distinct, fixed occurrence, observation and recording times (unknown occurrence for the second report). On pinned, disposable Hindsight 1.3.2/PostgreSQL 18.7, both reports indexed in **1,159.398 ms**. After reopening SQLite, the two-probe investigation took **127.115 ms**, and a separate Controller callback read under the admitted task took **43.944 ms**. Both returned exact current canonical source text; the callback also returned each source's exact time fields. Neither read changed the canonical head. This used real chunks-only Hindsight for ranking, not the SDK, Chat, Qwen extraction or reflection.

On another bank in the same disposable stack, the unchanged `evaluate_chunks_recall_after_correction_and_coordinator_restart` corpus passed **1/1**: **30/30** completed reads, **24/24** expected evidence sets, zero invalid evidence and an HTTP 404 for the corrected source's old document. Index settlement took **778.061 ms** initially and **598.570 ms** for correction plus deletion; recall p95 was **97.385 ms** and **82.148 ms** respectively. All six out-of-corpus reads still returned candidates. These are bounded retrieval/reconciliation results, not an abstention or generative memory pass. Neither test restarted PostgreSQL; the disposable containers, network and database volume were removed.

### Independent rebuild after retained restore (2026-12-15)

Two sequential runs used the same pinned arm64 images, but independent disposable Hindsight and PostgreSQL instances, networks, tenant keys and database storage. The first indexed two attributed location reports, captured a retained checkpoint with two canonical belief revisions, and committed a source correction. The original document still returned HTTP 200 on the old provider before that stack was removed. Only the private synthetic SQLite authority and checkpoint crossed the phase boundary; no provider rows or volumes did.

The second run applied the authority's deletion ledger before exposing the restored store. The old proposition remained redacted, the independently supported adoption survived, and the post-checkpoint replacement was outside the recovery cutoff. The restored branch remained paused and could not attach to a provider. An eligible format-1 package from that branch imported **one** experience and **one** current adopted belief into a third, clean SQLite directory. The production Rust retain/GET-poll worker created exactly one current projection on the fresh provider. The retained source was grounded on recall after target reopen; the old and out-of-cutoff documents were HTTP 404, and any candidates for their queries had only the eligible source's provenance. This is not an abstention result.

`conformance_checkpoint_before_independent_rebuild` and `conformance_rebuild_from_restored_eligible_sources_only` each passed **1/1** (11 filtered; 2.08 s and 1.60 s). Observed retain-to-grounded-read time on the fresh target was **778.068 ms**, one chunks-only sample including polling and recall. Both disposable stacks, volumes and SQLite fixtures were cleaned up. This was a `LivePass` for the isolated restore→format-1 import→chunks reindex path, not full belief-history transfer, general replay, in-place promotion or generative equivalence.

On 2026-12-16 the same two cases exercised [portable format 2](aelia-recovery.md#local-portable-history) on two more fresh stacks. Phase one passed **1/1** (2.95 s); phase two passed **1/1** (1.58 s), 11 filtered each. The target imported **one experience and two belief revisions**. After reopen both revisions matched the restored history, including redaction of the first proposition and the second revision's review and provenance. Exactly one retain was queued and indexed; neither the suppressed nor the post-cutoff text crossed in the package or appeared as a provider document. Current grounding and quarantine checks still passed. Retain-to-grounded-read was **751.824 ms**, one sample, not a throughput comparison. The disposable stacks, storage and fixtures were cleaned up.

To repeat the current format-2 scenario, run the two opt-in cases in order against fresh pinned loopback stacks with the same private absolute `AELIA_HINDSIGHT_REBUILD_DIR` (initially empty) and a disposable `AELIA_HINDSIGHT_REBUILD_BANK` (`rebuild-…`). Do not attach them to a shared service. No inference, production activation or claim of general history portability changed.

### Named Chat rebuild from portable history (2026-12-25)

`conformance_scoped_portable_history_fresh_reindex` passed **1/1** on a new loopback Hindsight **1.3.2** stack with PostgreSQL **18.7**, pgvector **1.0.0**, and the pinned embedding and reranker. The target refused a stale group package against the current native authority. Two format-3 packages imported three eligible sources into a same-label group and DM, plus three canonical group belief revisions, two already redacted. The target had no provider projections before sending fresh retain work. After SQLite reopen, each retained document was HTTP 200 in its own bank and HTTP 404 in the other; the superseded document was 404 in both. Grounded reads returned the approved reports with their original provenance; historical redactions and the current adopted revision survived. Three retains and grounded reads took **1,684.472 ms** in this run; this is not a latency distribution.

This `LivePass` is for [format-3](aelia-recovery.md#named-chat-portable-history) transfer and chunks-only rebuild. The source authority was synthetic SQLite, not an existing provider index. No model route was dispatched or reconfigured; the test does not establish generative reindex equivalence, platform archive restore, or production cutover. The test-owned containers, network, volume, SQLite state and test executable were removed, and Colima was stopped.

### Generative unblock checklist (G-H1 → LivePass, per scope)

Supply values out-of-band through the environment (never in repo files):

1. `HINDSIGHT_DB_PASSWORD`, `HINDSIGHT_API_KEY` — preflight DB password
   and tenant API key.
2. `AELIA_INFERENCE_BASE_URL`, `AELIA_INFERENCE_API_KEY`,
   `AELIA_INFERENCE_MODEL` — OpenAI-compatible endpoint for
   retain/reflect (+ embeddings per upstream config; a provider that
   cannot embed will fail retain — record which embedding route was used).
3. Start the stack:
   `docker-compose -f deploy/hindsight/compose.yaml up -d`, then confirm
   `GET http://127.0.0.1:8888/health/ready` → 200 and
   `GET /version` → `api_version` (record it + `features`).
4. Run the suite:
   `AELIA_HINDSIGHT_PREFLIGHT=1 AELIA_HINDSIGHT_BASE_URL=http://127.0.0.1:8888 AELIA_HINDSIGHT_API_KEY_REF=env:HINDSIGHT_API_KEY AELIA_HINDSIGHT_SCOPE_A_BANK=aelia-preflight-scope-a AELIA_HINDSIGHT_SCOPE_B_BANK=aelia-preflight-scope-b cargo test --offline --locked -p aelia --test hindsight_preflight -- --ignored --nocapture --test-threads=1`
5. Record in this file: observed poll transitions + elapsed times,
   recall provenance completeness, reflect `based_on`/usage presence,
   bank-config readback (marker present in `overrides`), delete counts
   and post-delete GET/recall behaviour, late-write resurrection result,
   DB/pgvector versions observed (`SELECT version()` via the db service
   or the API's version/features payload), and any field upstream does
   not return. Only scopes/scenarios actually run may be marked
   `LivePass`; this does not enable production ingestion.

## 8. Capability matrix for Task 15/16/17

| Capability | Pinned-API evidence | Status |
|---|---|---|
| Bank create / config GET+PATCH+DELETE | OpenAPI paths + `BankConfigResponse/Update` | Authenticated readback/reset passed in the isolated deployment |
| Async retain + operation_id idempotency | `RetainRequest.operation_id`, `RetainResponse` | Chunks-only asynchronous retain passed; 409 reuse and generative extraction unverified |
| Operation poll GET + terminal states | `OperationStatusResponse` | Worker GET-poll to settled recall passed on the pinned deployment |
| Recall + provenance metadata round-trip | `RecallResult` | Chunks-only source/revision/generation passed; generative extractor preservation unverified |
| Cross-bank isolation (2 scopes) | Bank-partitioned API + tenant source (§2) | Scoped chunks-only recall passed; not a tenant security boundary |
| Tenant-per-scope storage isolation | `ApiKeyTenantExtension` source | **Blocked**: requires custom extension or per-scope deployment |
| Reflect + `based_on` evidence | `ReflectResponse`, `include.facts` gate | Documented; live evidence-field probe ready |
| `bank_config_revision` from upstream | Absent in schema + source | **Blocked-by-upstream**: derive locally (§5) |
| Document delete + counts | `DeleteDocumentResponse` | Worker reconciliation and post-delete 404 passed in chunks-only deployment; other deletion modes unverified |
| Per-memory delete | No such endpoint | **Unsupported**: use document delete (Task 15 ledger maps scope→documents) |
| Late-write after delete | Retain upsert-by-`document_id` | Documented risk; fencing required (Task 15) |

## 9. Files

- `deploy/hindsight/compose.yaml` — loopback-only, digest-pinned preflight
  stack adapted from `/tmp/aelia-upstreams/evaluation/compose.yaml`
  (pgvector floating `pg18` tag replaced with the resolved index digest;
  Hindsight digest unchanged).
- `apps/aelia/tests/hindsight_preflight.rs` — ten ignored tests:
  health/version, two-scope isolation+provenance, reflect evidence,
  bank-config readback+local revision, delete+reconcile, env-gate shape,
  leased outbox/recall/restart conformance, frozen chunks-only evaluation,
  provider interruption under storage pressure, and task-fenced investigation.
  Live tests require opt-in environment references and a loopback base URL.
- This document.

The provider adapter remains disabled by default. Loopback/fixture tests
(`memory_service.rs`, `provider_adapters.rs`, `investigation.rs`) establish
contracts independently of the scoped live results; neither enables ingestion.
No production secret value was written to any file or log.
