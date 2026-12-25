# Local checkpoint recovery

The default `aelia checkpoint <state-dir> <new-dir>` and `aelia restore <checkpoint-dir> <new-state-dir>` are content-free. They do not accept retained or suppressed history. The bounded scalar replay API also refuses a retained checkpoint; it verifies continuity and restores command receipts, not external effects.

For an authorized backup of **local** retained experiences and adopted beliefs, use absolute paths:

```text
aelia checkpoint --retained-local <state-dir> <new-checkpoint-dir>
aelia restore --ledger-from <current-authority-state-dir> <checkpoint-dir> <new-state-dir>
```

Stop the authority runtime before opening it for this operation. The checkpoint is a coherent SQLite backup including committed WAL pages, with a checksum, schema/reducer version, and canonical sequence/revisions. Its database type prevents opening it as runtime state. Restore checks the archive and matches the active store's lineage, journal prefix and local bank policy. Missing history, a different authority, or a changed bank policy refuses restore. The operator must identify the **current**, not another historical, authority: a local checksum cannot prove which copy is freshest. Without that authority, retained restore is blocked.

Checkpoint schema versions 28–30 with reducer version 1 are supported. The original archive hash and manifest are verified before any migration. Restore and scalar replay upgrade only the staged copy; older archives are not modified. Schema 28 can recover the surviving belief revision, not earlier propositions or unknown review metadata.

Restore applies applicable suppression generations and redacts dependent current and historical belief propositions in a private staging database before publishing any canonical database. Eligible review history is preserved in that branch, not regenerated. The result is paused with new lineage; its `restored_sequence` includes recovery audit events. It is not a replay to the authority's current head. Post-checkpoint events are not otherwise restored by this path. Existing provider projections and attempted work are quarantined, and the branch cannot attach a provider even after resume. No engine, tool, provider or delivery is invoked during restore. An [isolated independent rebuild](hindsight-preflight.md#independent-rebuild-after-retained-restore-2026-12-15) used eligible local format-1 export/import into a separate clean store and fresh chunks-only provider. That format carries only the current adopted revision. In-place promotion and production cutover are not implemented.

The retained archive contains approved private content in plaintext. Keep it in owner-controlled encrypted storage with restricted access and an explicit expiry. Restore does not delete source archives or certify physical erasure on either filesystem or provider. Platform-scoped history, unclassified payloads, and histories with imports from another lineage remain unsupported. Runtime configuration and credentials are not included. This local contract does not pass the provider or Phase I release gates.

## Local portable history

The owner CLI exposes format 2 through the canonical storage API. Stop both runtimes, initialize the target with the same entity, and bind it to the same local bank ID and revision. Do not connect the target to the authority's running provider bank for a cutover; this is a local-only transfer. For example, from an owner-controlled directory on encrypted storage:

```sh
umask 077
set -C
aelia memory export --retained-local /absolute/current-authority entity-id > package.json
aelia memory import --ledger-from /absolute/current-authority /absolute/target entity-id < package.json
```

Pass the current authority even for a previously exported package. The commands do not start inference or call Hindsight. Reject a partial file if export fails; do not pipe package contents to logs. `set -C` prevents overwriting an existing package. On a stale reimport, previously imported records can be reconciled against current deletions/retractions even when the old package is then refused; export a fresh package to transfer current revisions.

For an owner-local binding, `export_memory_history` selects format 2. It carries eligible local experiences and the available canonical revisions for the current local bank binding, with original belief IDs, status, review time, optional validity, confidence method, source revisions and supporting/opposing provenance. Import assigns local audit sequences and records the origin sequences; it never re-infers propositions or transfers provider indexes. A deleted dependency removes its proposition before transfer or on authority-backed import. Historical status and minimal provenance remain. Format 1 remains readable through `export_memory`/`import_memory`; it contains only the current eligible adopted revision and is not a history package.

Import requires the same entity and current native authority for the package lineage. It compares each included history against that authority, rejects missing/replaced revisions and target conflicts, and deduplicates exact retries. On reimport, source deletion and invalidation of stale active imports commit before new admissions, even if new records are later refused by ordinary storage pressure. A contest or withdrawal does not delete the underlying reports. This is reconciliation **on import**, not continuous synchronization. To transfer the full supported history, use a clean target rather than upgrading a target that already holds a format-1 copy of the same belief. All formats are bounded to 1,024 records per family and 8 MiB encoded JSON. Treat the packages like retained archives. No identity, scope expansion, curations, general event replay, chained exports or production provider cutover are provided by this API.

## Named Chat portable history

Format 3 transfers one explicitly selected named Chat bank. Both stopped stores must have the same entity, bank ID, binding revision and exact `(platform, account, kind, conversation, thread)` scope. Configure the bank in `memory.hindsight.scoped_banks` in both config files; the target must already be initialized and bound. A same-label DM and group require separate packages. Run from an owner-controlled directory on encrypted storage:

```sh
umask 077
set -C
aelia memory export --retained-scope group-bank --config /absolute/authority.toml > group.json
aelia memory import --ledger-from /absolute/current-authority --retained-scope group-bank --config /absolute/target.toml < group.json
```

Format 3 adds known occurrence, observation and source-recording times, original source classification and provenance reference. Unknown times remain unknown. Import validates these fields against the current authority and records imported experience and belief revisions rather than recreating native reports, actions or receipts. The authority reconciles prior copies from its lineage during import, even if the package is later refused. Current suppression removes source text and dependent propositions without transferring provider documents, operations, credentials or grants. Only eligible approved text receives fresh retain work; use a separate fresh provider store before running it. Future native retains use a distinct source ID if their local sequence would alias an imported source, including a suppressed one. A format-3 package is not a retained checkpoint, a continuous deletion feed, or a platform archive. Retained-checkpoint restore remains owner-local.
