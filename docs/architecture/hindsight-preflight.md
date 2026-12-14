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
   (`crates/aelia-infra/src/provider/hindsight.rs`).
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

### Blocker (precise)

The live preflight cannot run because **no credentials are present in this
environment's secret references**. Verified by name only (values never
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

### Unblock checklist (G-H1 → LivePass, per scope)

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
| Bank create / config GET+PATCH+DELETE | OpenAPI paths + `BankConfigResponse/Update` | Documented; PATCH readback **blocked-live** (test ready) |
| Async retain + operation_id idempotency | `RetainRequest.operation_id`, `RetainResponse` | Documented; needs live probe (incl. 409 reuse case) |
| Operation poll GET + terminal states | `OperationStatusResponse` | Documented; adapter currently POST-polls (Task 16 fix) |
| Recall + provenance metadata round-trip | `RecallResult` | Documented; extractor preservation **blocked-live** |
| Cross-bank isolation (2 scopes) | Bank-partitioned API + tenant source (§2) | Source-proven limitation; live leak test ready |
| Tenant-per-scope storage isolation | `ApiKeyTenantExtension` source | **Blocked**: requires custom extension or per-scope deployment |
| Reflect + `based_on` evidence | `ReflectResponse`, `include.facts` gate | Documented; live evidence-field probe ready |
| `bank_config_revision` from upstream | Absent in schema + source | **Blocked-by-upstream**: derive locally (§5) |
| Document delete + counts | `DeleteDocumentResponse` | Documented; sync/async + post-delete reads **blocked-live** |
| Per-memory delete | No such endpoint | **Unsupported**: use document delete (Task 15 ledger maps scope→documents) |
| Late-write after delete | Retain upsert-by-`document_id` | Documented risk; fencing required (Task 15) |

## 9. Files

- `deploy/hindsight/compose.yaml` — loopback-only, digest-pinned preflight
  stack adapted from `/tmp/aelia-upstreams/evaluation/compose.yaml`
  (pgvector floating `pg18` tag replaced with the resolved index digest;
  Hindsight digest unchanged).
- `apps/aelia/tests/hindsight_preflight.rs` — 6 ignored tests:
  health/version, two-scope isolation+provenance, reflect evidence,
  bank-config readback+local revision, delete+reconcile (incl. late-write
  probe), env-gate shape. All live tests fail closed with `BLOCKED:`
  messages when env refs are absent; base URL must be loopback.
- This document.

No production code was changed. The existing disabled-by-default adapter
remains the hermetic contract (`ContractPass` via `memory_service.rs` /
`provider_adapters.rs` fake transports); nothing here enables ingestion,
and no secret value was written to any file or log.
