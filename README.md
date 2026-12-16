# AELIA v0.4.0

Greenfield Rust implementation. The [architecture specification](docs/architecture/AELIA_Architecture_Specification_v0.4.0.md) is the source of truth. The [implementation plan](docs/superpowers/plans/2026-12-14-aelia-v0.4.0-reimplementation.md) includes a historical survey; none of the old project is required to build or run this workspace.

## Local build and demo

```sh
cargo build --workspace --locked
cargo run --locked -p aelia -- local-text eva kim hello   # observe; no reply
cargo run --locked -p aelia -- local-text eva aelia hello # respond locally
state_dir=$(mktemp -d)
cargo run --locked -p aelia -- init "$state_dir" aelia
cargo run --locked -p aelia -- status "$state_dir"
cargo test --workspace --locked
```

Local text is a demonstration, not a network service. Deterministic greetings run without an engine; requests requiring reasoning report that no production engine is configured. `init` and `status` demonstrate independent local canonical persistence. No credentials, platform delivery, or upstream model calls are enabled. [Provider gates](docs/architecture/aelia-capabilities.md) distinguish evaluation pins from future runtime activation.

## Chat scenarios

`aelia chat "$state_dir"` runs local text through the same Controller and coordinator as `serve`. For reproducible simulated group sessions, use `--jsonl`:

```sh
printf '%s\n' \
  '{"speaker":"eva","addressed":"kim","text":"hello"}' \
  '{"speaker":"kim","addressed":"aelia","text":"hello"}' |
  cargo run --locked -p aelia -- chat --jsonl "$state_dir"
```

Omit `addressed` or set it to `null` for unaddressed speech. EOF ends a session; reuse the state directory for the next session. Results carry a one-based input `line`, the committed `decision` and `sequence` when returned, and a separate `output` or `engine_error`. Asynchronous local updates have `line: null`. Speaker labels are simulated attribution, not authentication or permission. Input text is transient; this mode does not enable transcript retention, provider recall, or external delivery.

For evaluation, use `status` rather than the participation decision to count replies. `local_reply` is a deterministic reply and `engine_reply` is a settled engine reply with visible text. Neither implies a correct answer. `decision_only` covers observations, declines and deferrals; `engine_no_output`, `duplicate`, `degraded`, `failed`, `uncertain`, `timeout`, `fenced` and `refused` are not reply samples. Error records carry an `error` without a returned decision; a timeout does not mean the earlier observation was uncommitted.

`result_latency_us` measures decoded submission to result receipt, not time to write stdout or to finish external delivery. It is unavailable for asynchronous updates and inputs rejected before enqueueing. `engine_attempt`, when returned, identifies a settled attempt within `task_id` and carries `usage_tokens` (`null` if unknown, not zero). `call_latency_us` measures the engine adapter call including session preparation when applicable, not provider-only latency. No token deltas, price estimate or live model measurements are implied.

On Unix, `aelia control status "$state_dir"` reports local diagnostics through the private socket while `serve` or Chat is running. If `engine_active_task` contains a task ID, use `aelia control cancel "$state_dir" <task-id>` to fence it. An `interrupted` result means late output cannot be accepted; it does not confirm the upstream request stopped. `engine_inflight` may remain true while that worker finishes. End Chat with `exit` (text mode) or EOF; `control stop` applies only to `serve`.

While Chat or `serve` is running on Unix, `aelia control review-goal "$state_dir" <goal-id>` lets the local operator propose a goal for one scheduler review without sending a Chat message. `proposed` confirms the canonical proposal, not that the review has happened or that the goal is achieved. The scheduler applies its normal cooldown and resource limits. The proposal grants no tools or delivery permission. Goal IDs must be new; if the outcome is unknown, do not retry with a different ID.

The `memory` fields report canonical queued, leased, retrying and unresolved work without returning content or provider identifiers. `oldest_active_retain_age_ms` is the age of the oldest source with pending, retryable or leased retain work, not time spent waiting across retries. `latest_current_source_sequence` is the highest source sequence with a current, unsuppressed projection, not proof that all preceding sources were indexed or that the provider is reachable. A quarantined restored index does not count as current.

With Chat or `serve` stopped, an operator with access to the private state directory can explicitly queue an independent local report for indexing, or correct an existing local experience:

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
