# DSHarness feasibility (Task 4, gate G-D0)

> Decision record for the Engine Port freeze (Task 12). This document does not
> enable any live profile. `ProductionEnabled` requires Task 18 conformance
> plus the Task 21 release gate.

## Decision

**`MediationMode::Callback` — with two hard refusals that keep live activation
off until Task 12/18 close them.**

Mid-turn server-to-client requests exist on the SDK wire and were exercised
end-to-end (approval + user-question, Q3). Because a callback path is proven,
`Continuation` (turn-boundary `continue_with` only) is not required as the
primary mode, and prompt-stuffing simulation is explicitly rejected. The two
refusals below mean Callback is *available*, not *activated*:

- **R1 — native tools are not disabled by any shipped profile.**
  `sdk-minimal` advertises `bash|pwsh` + `read_image` (see Q4). Until a
  boot-verified overlay empties the advertised list *or* Task 12 proves
  approval-gated mediation with the shell rows present but unreachable,
  `start()` must report `native_tools_mediated=false` and refuse
  `ProductionEnabled`. Fake/contract runs may proceed.
- **R2 — wire cancellation does not exist.** There is no per-turn cancel on
  the SDK JSON-RPC wire (Q5). The current Rust client correctly returns
  `NoPerTurnCancel`; Task 12 must surface `Uncertain` (never `Cancelled`)
  for deadline/kill paths and fence late results.

If Task 12 cannot prove R1 mediation, the fallback is `Continuation` for
memory/tool mediation only — never silent prompt-stuffing. `Unsupported`
applies only if both callback and continuation fail their Task 18 gates.

| Capability | Tier | Evidence |
|---|---|---|
| Session lifecycle (create/query/wait/idle, reuse) | LivePass (hermetic mock-model, real server code) | Q1 |
| Context insertion point + dedup ownership | LivePass (insertion); dedup = adapter duty | Q2 |
| Mid-turn callback (approval, user-question) | LivePass (hermetic tool) | Q3 |
| Native tool disablement in profile | Blocked (R1) — stock `sdk-minimal` advertises shell | Q4 + §7 |
| Cancellation | LivePass for in-process semantics; **no wire cancel** (R2) | Q5 |
| `DSH_HOME` retention inventory | LivePass (synthetic sentinel) | Q6 |
| Usage source | LivePass (rides `assistant/message`, absent on `turn/end`) | Q7 |

"LivePass (hermetic)" here means the real `HarnessSdkJsonRpcServer` +
`AgentLoop` code ran in-process against a scripted mock LLM adapter with no
network and no credential. It is stronger than a fake NDJSON stub and weaker
than a pinned-profile subprocess run against a real route; only the latter
counts toward `LivePass` in the plan's tier table. The remaining gap is
booked in §8 (B1–B4).

## 1. Pin and method

- Upstream: `deepseek-ai/deepseek-harness@bb6cdc38265d7e445b9ae6e18ff025cc918a9b87`
  (`dsh-v0.3.0-rc.1`, MIT). Fixture checkout: `/tmp/aelia-upstreams/dsh`,
  local import commit `76ae40949200d69942d7de6db84ee66b346afcb0`
  ("fixture import bb6cdc3"); the commit object `bb6cdc3…` is not present
  locally (shallow fixture import) — blobs were verified by path + `sha256`,
  see §7. **Source was never copied into this repo.**
- Probe binary: throwaway Node script outside the repo
  (`/tmp/aelia-probe-dsh/dsh-probe.mjs`, staged into the upstream
  `packages/sdk/server/probe-tmp/` only to satisfy workspace resolution,
  then deleted; `git status` clean afterwards). Fresh private `DSH_HOME`
  (`mkdtemp`) and synthetic cwd per run. No remote inference endpoint was
  called; no credential was used (`provider: mock`, scripted adapter).
- Stock profile was never launched: composition was inspected with
  `--profile sdk-minimal --dump-default-config` (prints, never mounts).
- Probe date: 2026-12-14 (ahead-of-`/today` per repo clock `2026-12-14`).

Hash anchors (SHA-256):

| File | SHA-256 |
|---|---|
| `packages/bundle/sdk-minimal/cordis.patch.yml` | `1994d595096d4139c6d7aaf8e30254af3308e6a73412f9efda313c45dba6502d` |
| `packages/bundle/sdk-app/cordis.patch.yml` | `7cc78810cca3b0669bdb36f4ea631a80095df154f7bd400ceaad464a1897c50a` |
| `packages/bundle/base/cordis.patch.yml` | `fe32d4826a6760a87cb9ed18eb431f1db9e6cafba271d7ff5cf1237c24d43153` |
| `packages/sdk/protocol/src/types.ts` | `87040629839d168a271714fe3730bbce35a96be1bad59be03268c270228070ff` |
| `packages/sdk/server/src/server.ts` | `372f9acbacc05111d527c7515bdc58f361714a9de04a50dd7c1d8f77d0567d3e` |
| `packages/sdk/client/src/client.ts` | `b4ff8a164001e6f4047aef222a878f3583f13c2de687c1cc82d13505332a3acd` |
| `deploy/dsh/profile.patch.yml` (this repo, no-op record) | `8a474dddd7d4e609078cfb50ecf432c718c406df0ee44d6b622d134de80fc821` |

## 2. Wire surface (SDK JSON-RPC)

Newline-delimited JSON-RPC 2.0 over stdio; stdout is protocol-only
(`packages/sdk/server/src/index.ts`, `protocol/src/transport.ts`).
Malformed lines are ignored; handler failures become `-32603`.

Client→server (`HarnessSdkRequestMap`, `protocol/src/types.ts`):
`initialize`, `session/prompt`, `session/query`, `session/resume`,
`session/wait`, `session/working-directory/{get,set}`, `shutdown`.
**There is no cancel method and no per-session close.**

Server→client requests (opt-in at `initialize`):
`approval/request` (`InitializeParams.approvalRequests`) and
`user-question/ask` (`capabilities.userQuestions`), plus notifications
`session.event`, `session.status`, `session.query.completed`,
`subagent.{started,finished}`, `user-question.cancelled`.

`session/prompt` returns a durable enqueue receipt `{messageId}` only;
`session/query` returns `{kind:'prompt', messageId}` or
`{kind:'command', execution}` (native slash commands: `/compact`,
`/permission`, `/plan`, `/goal`). Neither assigns an assistant message to a
prompt — completion is observed via `session.event` + `session.status:idle`
or `session/wait`. Settlement is therefore **turn-based correlation owned by
the client** (the TypeScript `run()` in `sdk/client/src/api.ts` matches the
inbox receipt event, then waits for idle). The Rust adapter must reproduce
this correlation; `session/wait` alone cannot attribute a result to an
attempt when prompts overlap on one session — one active attempt per
session (§5) is a hard adapter invariant.

## 3. Q1 — session lifecycle: create / query / wait / idle, reuse vs new

Evidence (probe run, hermetic mock-model):

- `session/query` with a fresh `sessionId` lazily creates agent+session;
  returned `{kind:'prompt', messageId}`; event sequence included
  `agent/inbox/spliced, turn/start, step/start, system/message,
  user/message, request/header, request/context, assistant/message,
  step/end, turn/end` (seq head 12); `session.status:idle` notified.
- `session/wait` on an unknown id **rejects** (`unknown SDK session: …`)
  and creates nothing — wait never creates (matches `SessionWaitParams`
  doc: "waiting never creates a session"; `server.ts:wait()`).
- Reuse: a second `session/query` on the same id continued the same
  session; the second model request contained the first prompt's text
  (retained history). A new id mints an independent session.
- `session/resume` restores persisted history without input, rejects
  missing/occupied/subagent ids, never creates a replacement (`server.ts`).

**Ownership rule for Task 12:** Core owns `attempt → sessionId`; one
session carries at most one active attempt; `sessionId ≠ entity`. Reuse is
safe only under that fence — the wire happily queues overlapping prompts
on one session (`independent requests may enqueue more work`), so the
adapter, not the wire, must serialize. New-session-per-attempt is also
valid and simpler for isolation; either policy must be chosen explicitly
and recorded in `EngineCapabilities`.

Two current-client gaps (Task 12): `DshSessionClient::execute` matches
events by `sessionId` only (no attempt correlation), and it treats any
`session.status:idle` after the response as settlement — a queued second
prompt or a pre-step rejection can therefore settle the wrong attempt.
`session/wait` + inbox-receipt correlation (as in `api.ts:RunActivity`)
is the correct barrier.

## 4. Q2 — context insertion point and dedup

Insertion points, in request order (probe transcript, first request):

1. `[system:system-prompt]` — profile persona (`system-prompt` row;
   `DSH_SYSTEM_PROMPT` env in `sdk-minimal`, empty `personaPrefix:''` in
   `base`). This is the **stable prefix** (best KV-cache reuse).
2. `[user:user]` — the wire prompt blocks verbatim (`session/query`
   contentBlocks → `user/message` with `source:{kind:'user',
   clientTimeZone}`). Prompt-append lands here.
3. `[user:runtime-context]` — composed snapshots (working-directory,
   approval policy, …) as `user/message` with
   `source:{kind:'runtime-context', form:'snapshot'}`.

In-runtime `agent.inject()` (not exposed on the SDK wire) inserts a
synthetic `user/message` claimed at the next step boundary. Probe:
injecting `AELIA-CTX-BLOCK-41d8` before a follow-up prompt put it in the
model request **before** the user prompt, durable as a distinct
`user/message` (`source:{kind:'user'}`). Over the wire, AELIA cannot call
`inject()`; context must ride either the system-prompt composition (a
profile/plugin owned section — out of scope for the no-patch record) or
the prompt blocks themselves. **Prompt-append is the only wire-available
insertion point today**; treat injected context as ordinary user-turn
content with AELIA-side `context_ref` bookkeeping, never as system text.

**Dedup: the wire has none.** Re-`session/query`ing identical text minted
a new `messageId` and a second durable `user/message` copy. Retry safety
is therefore an adapter duty: record `(attempt, context_ref)` injected;
retry with the same pair must not re-send; continuation sends only the
typed outcome/delta. This matches the plan's Task 12 contract verbatim —
G-D0 confirms it is *required*, not optional.

## 5. Q3 — mid-turn callback feasibility

**Feasible, mechanically proven.** A hermetic native tool whose `execute()`
called `ctx.approval.request(...)` then `ctx.userQuestions.ask(...)` drove,
mid-turn:

- host requests `["approval/request", "user-question/ask"]` over the real
  `JsonRpcLineTransport`;
- `approval/request` params `{sessionId, toolName, callId, reason}` →
  host `{outcome:'allowed-once'}` (only grant; `rejected|cancelled` close
  the gate; invalid/transport failure → fail-closed `unavailable` — see
  `server.ts:182-199` and `approval.spec.ts`);
- durable audit pair `approval/asked` + `approval/decided` turn-enclosed
  in the session log;
- `user-question/ask` `{requestId, sessionId, questions}` → host answers
  validated per question id (`user-questions.ts`); dismissal →
  `ASK_CANCELLED`, never approval;
- tool result returned into the same turn's next model request
  (`tool/call → approval/* → tool/result`).

Caveats that Task 12 must encode:

- Callbacks fire **only** when a mounted tool asks. With zero tools
  mounted (Q4 baseline, `tools:[]`), the model cannot trigger mediation —
  callback mediation presupposes a tool surface to mediate (§7, R1).
- Approval covers *operations a tool requests approval for*; it is not a
  generic capability bus. Arbitrary memory/tool proposals still need a
  mediating tool definition (the `probe_tool` pattern) — Task 12 owns
  defining it; approval alone does not create one.
- Pending host requests are abandoned on tool-signal abort / shutdown
  (`AbortSignal.any`, late replies ignored; `user-question.cancelled`
  notified). A host that never answers stalls the turn until its own
  deadline — the adapter deadline must fence the attempt (`Uncertain`),
  not hang the session.
- Ownership: the bridge forwards only for SDK-owned root agents (and live
  in-process descendants via `subagents.rootOf()`); foreign agents keep
  native answerers. The Rust client must answer `approval/request` only
  for its own `sessionId`s and fail closed otherwise.

This is why the mode is `Callback`, not `Continuation`: the wire genuinely
supports synchronous mid-turn host decisions. It does **not** license
executing native tools: the host decision must route through
Memory/Gateway (Task 18 sink) and return a typed outcome.

## 6. Q5/Q7 — cancellation and usage

**Cancellation (Q5).** In-process `agent.cancel({kind:'user'})` aborted a
hung mock stream; the durable terminal was
`turn/end {reason:{kind:'aborted', reason:{kind:'user'}}}` and
`session/wait` resolved. But `HarnessSdkRequestMap` has **no cancel
method** — an out-of-process Rust client cannot invoke it. The TypeScript
client states it plainly: "There is no wire-level cancel: a timed-out
request stays running server-side until the runtime is closed"
(`client.ts` class doc); timeout is abandonment (pending waiter dropped),
not cancellation. ACP (`packages/acp/acp`) does expose
`session/cancel` + `$/cancel_request` — a different profile/wire, out of
scope here and not a drop-in for the SDK client.

Consequences (Task 12): `cancel()` → `NoPerTurnCancel` (current Rust
behavior, correct); deadline expiry / process kill → `Uncertain` +
fence + reconcile, never `Cancelled`; late `turn/end` after fence is
audit-only. Claiming `Cancelled` without a durable `turn/end:aborted`
for the exact attempt is a contract violation.

**Usage (Q7).** `usage` rides `assistant/message`
(`SessionEventMap['assistant/message'].usage?: TokenUsage`; probe:
`{inputTokens:11, outputTokens:13, totalTokens:24}` on 2/2 messages).
`turn/end` data is `{turn, reason}` only — no usage field. Token counts
are disjoint (`inputTokens` uncached; cache fields separate;
`totalTokens` optional when inconsistent — `llm/llm/src/types.ts`).
Absent adapter report → `usage` absent → AELIA records
`usage_tokens: None`, never 0.

Gap in the current Rust client (see §8, B1): `session_client.rs` reads
`turn/end.data.usage.totalTokens`, which upstream never emits — live
usage would always be `None`. The pre-existing fake fixture
(`engine_port.rs`) encodes the same wrong shape, so the suite stays green
while the mapping is wrong. G-D0 exists to catch exactly this.

## 7. Q4 — native tool disablement and the profile record

Stock `sdk-minimal` (complete standalone tree, one insert; verified by
`--dump-default-config`, 158 lines, exit 0, and by
`packages/bundle/sdk-minimal/tests/sdk-minimal.spec.ts`):

| Row | Stock stance | AELIA stance |
|---|---|---|
| `persistent-bash` / `persistent-pwsh` | shell tool enabled (platform-gated) | **Advertised** — R1 |
| `terminal-bash` / `terminal-pwsh`, `pty` | PTY substrate enabled | Advertised substrate |
| `tool-fs` | `read:false, readImage:true, write:false, edit:false` | Only `read_image` survives; still a native tool |
| `sandbox-policy` | `mode: danger-full-access` | Unsafe default; must not embed as-is |
| `mcp-resources` | mounted, zero servers → no tools | Keep zero-config; any server = new tools |
| `compaction-basic`, `image-offload` | automatic compaction | Acceptable (own auxiliary requests) |
| `token-meter` | usage projection | Acceptable (Q7 source) |
| `sessions` | JSONL `compression:none` under `$DSH_HOME/sessions` | Retention-critical (Q6) |
| `system-prompt` | `DSH_SYSTEM_PROMPT` env persona | Task 13 owns; no secrets here |

Hermetic wire check: with zero tools registered the adapter request
carried `tools:[]`; registering one tool made it `["probe_tool"]`.
Advertised tools are purely profile-composition — there is no wire or
`initialize` switch to disable them per session.

**`deploy/dsh/profile.patch.yml` is therefore a no-patch record**
(SHA-256 in §1): a comment-only file plus the mandatory top-level `[]`
(loader rejects non-array overlays — verified: comment-only overlay exits
1 with "must be a top-level YAML array"; with `[]` it composes and
`--dump-config` output is byte-identical to stock, exit 0). A real
disabling overlay was judged unsafe to ship unbooted: disabling substrate
rows (`pty`, `subprocess`, `sandbox`, `filesystem`) that siblings inject
on can fail boot in ways `--dump-config` cannot detect, and the rows that
matter are already narrowed in stock. The file records the recommended
future overlay (disable shell/terminal rows, `readImage:false`,
`sandbox-policy: read-only`, `mcp-resources: disabled`,
`compression: zstd`) as comments. **Any future overlay must boot the
pinned profile and re-run Q1–Q7 before adoption.** Do not launch the
stock profile from the AELIA CLI.

## 8. Q6 — `DSH_HOME` retention inventory (synthetic sentinel)

Probe home (fresh `mkdtemp`, `compression:'none'` to make the sentinel
grep-able — stock `sdk-minimal` is also `none`; the `base` bundle default
is `zstd`, see below): 12 files, top level `[sessions]` only. Sentinel
`AELIA-SENTINEL-7f3c9e2a` and context mark `AELIA-CTX-BLOCK-41d8` were
found **only** in per-session logs:

```
sessions/--<slugified-cwd>--/<sessionId>/session.v4.jsonl      (plaintext events)
sessions/--<slugified-cwd>--/<sessionId>/session.lock         (flock lease file)
```

Layout (`session-persistence-jsonl/src/format.ts`):
`$DSH_HOME/sessions/<projectKey(cwd)>/<encodeSegment(sessionId)>/session.v<N>.jsonl[.zstd]`
plus `session.lock`. The log retains **everything model-visible** —
prompts verbatim, injected context, system/runtime-context snapshots,
tool calls/results, approvals — append-only until compaction/checkpoint
replaces visible history (durable log still retains those events;
`sdk-minimal` README: "the durable JSONL log retains those events").
Checkpoints flush before each model request/tool dispatch
(`session-checkpoint-policy`), so a kill does not lose flushed turns —
and, symmetrically, deletion must assume flushed content persists.

Retention consequences for AELIA (plan §8/§14):

- DSH session logs are a **second durable copy** of prompt/context
  material. Transient (non-retained) AELIA content must never be sent as
  prompt text, or it becomes durable in DSH despite AELIA policy —
  exactly the leak `aelia-capabilities.md` warned about. Task 12/15 must
  inventory-then-purge: session dir + lock per `sessionId`, attachments,
  projection cache, telemetry exports.
- With `compression:zstd` (library default; `sdk-minimal` overrides to
  `none`) the sentinel is inside zstd frames — inventory must decode or
  track file paths, not grep. AELIA probe mode should pin `none` solely
  for inventory greppability, then record that production encoding
  changes the detection method, not the retention fact.
- Other `$DSH_HOME` roots reachable from the wider bundles (not mounted by
  `sdk-minimal`, listed so Task 15 does not rediscover them):
  `attachments/v1/` (content-addressed image bytes; log keeps refs),
  `storages/` (storage-json backend, `base` only), `profiles/`,
  `.credentials.yaml` (managed credentials, `base` only),
  `.anonymous-user-id` + OTel export (`base` only; `FEEDBACK_ONLY`).
  `sdk-minimal` mounts none of credentials/telemetry/settings — a point
  in its favour, and a reason to prefer it (with R1 still open) over
  `sdk`/`sdk-preset` for any future live work.
- Session-dir removal while an agent is live: the write lease (`flock`)
  is kernel-released on holder death; readers never block. Deletion
  racing a live turn must fence the attempt first (Task 15 generation
  check), then remove files; a late flush recreating the dir is a
  reconcile event, not resurrection of AELIA state.

## 9. Gaps in current Rust code (Task 12 backlog, not fixed here)

Task 4 owns no production Rust; `apps/aelia/tests/dsh_live_probe.rs`
pins these without changing production code:

- **B1 (usage):** `session_client.rs` reads `turn/end.data.usage.*`;
  upstream usage is on `assistant/message` (Q7). Fix: fold usage from
  `assistant/message.data.usage` (sum across steps of the turn), keep
  `None` when absent. The probe's `wire_usage_on_assistant_message…`
  test documents current behavior and must be flipped to expect
  `Some(9)`-style totals after the fix. Also `finish_reason`: upstream
  `turn/end` reasons are `{completed, aborted, blocked, error,
  max-tokens, interrupted, forked}` — the fixture's `{kind:'stop'}` is
  not an upstream value; map `completed→stop`-equivalent explicitly.
- **B2 (correlation):** settlement matches `sessionId` + next `idle`
  only. Fix: correlate by inbox receipt `messageId` + `session/wait`
  barrier + `turn/end` for the claimed turn (mirror `api.ts`).
- **B3 (callbacks):** the client never answers `approval/request` or
  `user-question/ask` (its reader thread has no request handler; unknown
  server requests are dropped/misparsed). With `approvalRequests:false`
  (current `initialize`) approvals fall to native answerers — fail-closed
  in minimal, but Task 12 must either keep the flag off and refuse
  tool mediation, or implement handlers routing to the CapabilitySink.
  Never answer `allowed-once` from transport code.
- **B4 (capabilities):** `EngineCapabilities` must report, for the pinned
  profile: `mediation=Callback`, `cancellable=false`
  (`NoPerTurnCancel`), `native_tools_mediated=false` (R1),
  `capture_off_verified=false` until Q6 purge is proven,
  `usage_mode=AssistantMessageOptional`, `continuation=true` (new
  `session/query` on same session). `start()` refuses
  `ProductionEnabled` scopes while R1/R2 stand.

## 10. Probe artifacts and reproduction

- Rust probe (ignored live + hermetic wire pins):
  `apps/aelia/tests/dsh_live_probe.rs` — run hermetic part with
  `cargo test --offline --locked -p aelia --test dsh_live_probe`
  (2 passed, 1 ignored at G-D0). Live mode requires
  `AELIA_DSH_LIVE=1` + pinned binary/home and launches only
  `sdk-minimal --patch deploy/dsh/profile.patch.yml`.
- Node probe (outside repo, hermetic mock-model):
  `/tmp/aelia-probe-dsh/dsh-probe.mjs`; stage into
  `<dsh>/packages/sdk/server/probe-tmp/`, run with upstream `tsx`,
  delete the staged copy. All Q1–Q7 lines above are its verbatim output
  (run 2026-12-14; Q3 initially failed on a mock scripting bug — tool
  name mismatch — and passed after fixing the mock, not the server).
- Composition check: `node apps/cli/lib/bin.js --profile sdk-minimal
  --dump-default-config` (stock) and
  `--profile sdk-minimal --patch deploy/dsh/profile.patch.yml
  --dump-config` (byte-identical, exit 0).

## 11. 2026-12-15 pinned initialization follow-up

The cached `bb6cdc3…` fixture matched the sdk-minimal bundle hash in §1. `deploy/dsh/isolation-probe.patch.yml` disables native shell, terminal, file, MCP, attachments, capture upload and JSONL session persistence/checkpoint rows. The pinned `session-data-persisted` service has a verified upstream branch that creates in-memory session data when `sessionPersistence` is absent; no second session engine was written.

`pinned_dsh_loopback_turn_has_no_native_tools_or_session_log` boots the actual pinned SDK CLI in fresh private directories with environment cleared, and points the real model adapter at a loopback SSE fixture. The model request had zero advertised tools; the synthetic turn settled as `OK` with `Some(10)` reported tokens; after exit there was no session log and no prompt sentinel in the probe home or work directory. It also found two real wire defects: the SDK CLI rejected the fixture-only `--` separator, and could send the inbox receipt before the `session/query` RPC response. The adapter now buffers bounded early frames for the matching session, and still requires matching message ID, turn end, idle and wait response before completion.

**ContractPass against the pinned runtime and a synthetic model endpoint, not LivePass.** No real credentials or external inference were used. `start` still refuses non-fixture profiles; the real loopback probe submits only fixed synthetic text. No per-turn cancellation or token-delta notification is exposed on the pinned SDK JSON-RPC wire, and the normal composition still requires tokenizer, approved retention and typed mediation policy evidence before transient inference. Nothing is production enabled.

## 12. Capability matrix delta (`docs/architecture/aelia-capabilities.md`)

Link only (freeze at Task 21): DSHarness row moves from "public evidence
only" to "G-D0 probed — Callback, R1/R2 refusals open". Hindsight row
unchanged by this task.

## 13. Official profile and build provenance (2026-12-17)

The official upstream repository resolves the selected commit `bb6cdc38265d7e445b9ae6e18ff025cc918a9b87`. Git blob IDs matched that commit in both the cached source archive and the installed source import for `package.json`, `pnpm-lock.yaml`, `packages/bundle/sdk-minimal/cordis.patch.yml`, `packages/sdk/server/src/index.ts`, `packages/llm/llm-pi-ai/src/index.ts`, and `apps/cli/src/bin.ts`. The import's Git commit is `76ae40949200d69942d7de6db84ee66b346afcb0`, not the upstream commit object. The selected file comparison does not certify the whole installed tree or prove how its JavaScript was built.

Installed JavaScript SHA-256 inventory:

| File | SHA-256 |
| --- | --- |
| `apps/cli/lib/bin.js` | `d35e3bd512c438ff509e4b0d0a39fc63d07076d340ea9d6a2a848c3a7c7e74ce` |
| `packages/sdk/server/lib/index.js` | `e6054d45aee17d816e13b0e793e93f798b2eafb58e3adcd70d4ed28c29c2fa74` |

A clean rebuild should start from the exact upstream commit and lockfile, use its declared pnpm `11.28.5`, record the Node version, and run the upstream build task (`tsx scripts/build.ts --stage-dsh-docs`). The inspected host has Node `26.3.0` and pnpm `10.20.0`; no clean rebuild or output comparison was performed. No SDK update or fork was made.

The official AELIA profile layers its isolation, mediation bridge and Qwen4 route overlays onto `sdk-minimal`. The existing bridge uses the pinned `agent/request`, `llm/stream`, tool registration/guard, and system prompt section extension points; AELIA verifies the configured overlays and supplies the private LLM endpoint per attempt. The bridge exposes the bounded Memory Port tool only. Tool registration and guards do not sandbox arbitrary plugin code. Additional plugins are not enabled by this checkpoint: validate their exact versions and their wire, network, tool/action, scope and persistence behavior before enabling them. Use this section and the implementation status for current activation evidence; the earlier refusal records above describe their historical probes.
