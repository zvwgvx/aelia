# AELIA v0.4.0

Greenfield Rust implementation. The [architecture specification](docs/architecture/AELIA_Architecture_Specification_v0.4.0.md) is the source of truth. The [implementation plan](docs/superpowers/plans/2026-12-14-aelia-v0.4.0-reimplementation.md) includes a historical survey; none of the old project is required to build or run this workspace.

## Local build and demo

```sh
cargo build --workspace --locked
cargo run --locked -p aelia -- local-text eva kim hello   # observe; no reply
cargo run --locked -p aelia -- local-text eva aelia hello # respond locally
state_dir=$(mktemp -d)
cargo run --locked -p aelia -- init "$state_dir" aelia
cargo run --locked -p aelia -- inspect "$state_dir"
cargo test --workspace --locked
```

Unconfigured `local-text` is an explicitly in-memory demo. `init` and `inspect` exercise local canonical persistence. None enables credentials or upstream calls by itself.

## Owner service

On the installed macOS owner instance, run `aelia start`, then `aelia chat`. Use `aelia status` from another terminal. `quit` or EOF closes only Chat; `aelia stop` drains the service, and `aelia restart` starts a new process on the same canonical state. Starting or restarting the managed instance uses the per-user LaunchAgent. `aelia serve` instead runs in the foreground; do not run it beside the managed process on the same store. On Unix without launchd, run `aelia serve --config <file>` under the OS service manager and use the same IPC clients. `SIGTERM` and `SIGINT` enter the same bounded drain as `stop`.

Only `serve` resolves provider credentials and opens the canonical writer for interactive use. The installed configuration references the existing protected gateway JSON and the private Hindsight secret file. Chat and control do not read those secrets. The state directory contains owner-only `chat.sock` and `control.sock`; each Chat connection has isolated transient working context. Retained memory and identity survive reconnects and service restarts. External platform adapters are not activated by this installation.

## Private LLM gateway

The source runtime hosts an OpenAI Chat Completions relay inside `aelia serve`. DSHarness receives a generated loopback URL and a per-service caller key, not the provider key. The installed Qwen overlay and memory bridge must match the binary. No client-facing inference API is exposed.

For Hindsight, the same loopback listener uses `AELIA_LLM_GATEWAY_PORT`. Configure three distinct local caller keys in the service via `AELIA_LLM_GATEWAY_RETAIN_KEY_REF`, `AELIA_LLM_GATEWAY_REFLECT_KEY_REF` and `AELIA_LLM_GATEWAY_DEFAULT_KEY_REF`. The [isolated Compose stack](deploy/hindsight/compose.yaml) supplies the corresponding caller keys to Hindsight and uses separate retain, reflect and default URLs. Its `host.docker.internal` path requires Docker networking that reaches the host loopback listener. The standalone stopped-service `memory reflect` command uses the same gateway settings. Do not point an installed Hindsight deployment at this configuration without migrating both sides together; a pre-existing Hindsight instance configured with a direct provider URL is still a direct caller.

Provider credentials remain secret references on the AELIA inference routes. Gateway diagnostics report caller, model, route, output budget, latency, upstream status, usage when available and requested/sent effort. Effective effort is unknown unless the provider confirms it. The relay does not record prompt or response text. Closing a streaming connection drops the upstream HTTP exchange; it does not prove that remote computation stopped. Anthropic and Gemini adapters are not implemented.

## Chat scenarios

Start `aelia serve --state-dir "$state_dir"` in one terminal. For reproducible simulated group sessions, use `--jsonl` in another terminal:

```sh
printf '%s\n' \
  '{"speaker":"eva","addressed":"kim","text":"hello"}' \
  '{"speaker":"kim","addressed":"aelia","text":"hello"}' |
  cargo run --locked -p aelia -- chat --jsonl --state-dir "$state_dir"
```

Omit `addressed` or set it to `null` for unaddressed speech. EOF ends a session; reuse the state directory for the next session. Results carry a one-based input `line`, the committed `decision` and `sequence` when returned, and a separate `output` or `engine_error`. Asynchronous local updates have `line: null`. Speaker labels are simulated attribution, not authentication or permission. Input text is transient; this mode does not enable transcript retention or external delivery. Provider recall is determined by the service's configured memory binding, not by Chat. Keep stdin open when awaiting an asynchronous result after a deferral.

In normal `aelia chat`, stdout contains only replies; operational diagnostics go to stderr. To inspect silent decisions or reasons, use `aelia status` or Chat's `--jsonl` mode. Interests can influence attention but do not decide whether a known, addressed speaker is eligible for a reply.

With `engine.routes."cognitive.decision"` enabled on the service, `aelia chat --jsonl --nonconfidential --state-dir "$state_dir"` declares an entire session eligible for System One. Use it only for synthetic or otherwise nonpersonal, nonconfidential observations. Ordinary Chat does not send text to that route; unsupported disclosure is reported as degradation, not as a social decline or a generation fallback. Add `"topology":{"audience":"group","reply_to":2}` (or `"audience":"direct"`) to identify conversation topology. `reply_to` is optional and refers to an earlier eligible input line in the same socket session and audience. Direct history is restricted to the same sender/recipient pair; omit topology for unknown audience and no history. The Executive may admit an indirect or open group invitation but never overrides an explicit recipient with a model answer. An eligible deferred turn gets at most one fresh assessment while the original terminal and deadline are valid; disconnect, stale revisions or model failure cannot dispatch generation for it.

Set `[cognition].decision_public_topics` to the subset of declared interests approved for provider disclosure; labels must be lowercase, hyphen-separated, and 3–48 characters. Other labels, identity fields, memory, actual participant IDs, and generated replies are excluded. `[cognition.decision_policy]` accepts `affect_min_intensity_percent`, `substantive_topic_percent` and `boolean_acceptance_percent` (default 50 each). Emotional impact is independent of memory significance. These are policy controls, not calibrated confidence claims.

The decision route requires the [pinned NVIDIA tokenizer](https://huggingface.co/nvidia/NVIDIA-Nemotron-3.5-Decision-8B-BF16/resolve/cb83b363e8cbef0b2345a5f656eee0c5fc820146/tokenizer.json), SHA-256 `623c34567aebb18582765289fbe23d901c62704d6518d71866e0e58db892b5b7`. Set `AELIA_DECISION_TOKENIZER` on `serve` to its absolute path or place it at `models/nemotron-decision-tokenizer.json` under the AELIA owner root. The service rejects a missing or mismatched file. Remove old `context_tokens = 8192` settings: that value was a conservative byte cap, not a token limit. The current default model ceiling is 131,072 tokens; Chat plans at 16,384 or expands to 32,768 for connected history when the configured ceiling permits. Selection keeps whole turns and reports coverage rather than cutting text. Serialized wire tokens and provider-reported input tokens are separate diagnostics; local fitting reserves 1,024 tokens for provider framing.

For evaluation, use `status` rather than the participation decision to count replies. `local_reply` is a deterministic reply and `engine_reply` is a settled engine reply with visible text. Neither implies a correct answer. `decision_only` covers observations, declines and deferrals; `engine_no_output`, `duplicate`, `degraded`, `failed`, `uncertain`, `timeout`, `fenced` and `refused` are not reply samples. Error records carry an `error` without a returned decision; a timeout does not mean the earlier observation was uncommitted.

`result_latency_us` measures decoded submission to result receipt, not time to write stdout or to finish external delivery. It is unavailable for asynchronous updates and inputs rejected before enqueueing. `engine_attempt`, when returned, identifies a settled attempt within `task_id` and carries `usage_tokens` (`null` if unknown, not zero). `call_latency_us` measures the engine adapter call including session preparation when applicable, not provider-only latency. No token deltas, price estimate or live model measurements are implied.

On Unix, `aelia status --state-dir "$state_dir"` reports local diagnostics through the service's private control socket independently of Chat. If `engine_active_task` contains a task ID, use `aelia control cancel "$state_dir" <task-id>` to fence it. An `interrupted` result means late output cannot be accepted; it does not confirm the upstream request stopped. `engine_inflight` may remain true while that worker finishes. End Chat with `exit` (text mode) or EOF. The service records a local presentation receipt only after the Chat client confirms that stdout flushed; disconnects without a receipt do not replay the output.

While `serve` is running on Unix, `aelia control review-goal "$state_dir" <goal-id>` lets the local operator propose a goal for one scheduler review without sending a Chat message. `proposed` confirms the canonical proposal, not that the review has happened or that the goal is achieved. The scheduler applies its normal cooldown and resource limits. The proposal grants no tools or delivery permission. Goal IDs must be new; if the outcome is unknown, do not retry with a different ID.

The `memory` fields report canonical queued, leased, retrying and unresolved work without returning content or provider identifiers. `oldest_active_retain_age_ms` is the age of the oldest source with pending, retryable or leased retain work, not time spent waiting across retries. `latest_current_source_sequence` is the highest source sequence with a current, unsuppressed projection, not proof that all preceding sources were indexed or that the provider is reachable. A quarantined restored index does not count as current.

With `serve` stopped, an operator with access to the private state directory can explicitly queue an independent local report for indexing, or correct an existing local experience:

```sh
aelia memory retain report-1 --index-eligible "$state_dir" aelia < report.txt
aelia memory correct correction-1 12 "$state_dir" aelia < correction.txt
```

Use the configured entity ID and the original receipt's `sequence` in place of `12`. Use the same command key and text to retry a write. Correction suppresses the old source and preserves its retention class; it is not proof of provider deletion. `applied` or `duplicate` confirms a canonical write, not indexing, verification, or belief adoption. These commands never send data to a provider. Chat input cannot invoke them.

To prepare a local memory bank binding and explicitly adopt a retained operator report as a provisional belief, use the stopped runtime's state directory:

```sh
aelia memory bind juniper "$state_dir" aelia
aelia belief adopt juniper-report 12 "$state_dir" aelia
aelia belief retract juniper-report 1 "$state_dir" aelia
```

`memory bind` creates or reads the one local binding; it does not provision, change, or enable a provider bank. `belief adopt` uses the exact retained text and provenance, so retain the attributed report rather than asserting its contents as verified. It requires a new belief ID and a current, index-eligible native operator report. `belief retract` takes the current belief revision, not the source sequence, and still works after the source is corrected and suppressed. These commands are offline, require the canonical writer lock, and do not send data or grant access.
