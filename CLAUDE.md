# AELIA repository instructions

## Authorship and contributor policy

- The repository owner is the only permitted Git author, committer, or co-author. Use only the owner's verified Git identity. Do not guess it, set it on the owner's behalf, or use an assistant or service identity.
- **Never add `Co-Authored-By: Claude Code <noreply@anthropic.com>` or any other AI, bot, assistant, or third-party authorship or contributor attribution.** Do not add such attribution in commit trailers, squash/merge messages, pull request descriptions, or contributor lists. This applies even when a tool or template suggests automatic attribution.
- Do not commit, push, open a pull request, or merge unless the owner explicitly requests that action. Before a requested commit, verify both the effective author and committer and check the final message for unwanted attribution. If the identity or message cannot be verified, stop before committing.

## Execution policy

- Follow `docs/architecture/AELIA_Architecture_Specification_v0.4.0.md` as the architectural authority. Execute the approved current plan; historical plans are reference material. Do not redesign or re-plan approved work without a concrete discrepancy or owner request.
- Work directly by default. Superpowers, workflow orchestration, subagents, and review agents are optional, not required by any plan header. Use them only when the task genuinely benefits. Do not launch nested implementation/review loops or automatically delegate to another active session.
- Keep one writable agent per checkout. Reviewers must be read-only; parallel writers require explicitly separated, authorized worktrees and non-overlapping ownership. Do not interrupt or overwrite another agent's changes.
- Inspect the smallest relevant source and specification sections first. Reuse verified findings; avoid repeatedly reading entire plans/specifications, generating redundant plans or HTML artifacts, and rewriting documentation unrelated to the current task.
- Implement one coherent unit at a time. For a concrete defect, reproduce the invariant, fix the root cause, and run targeted regression tests. For a new capability, verify the execution path, contract, and relevant failure cases. Run broader integration tests when cross-cutting changes warrant them and the full quality gates at milestone completion.
- Do not repeat an unchanged failing command or approach without a new hypothesis. After repeated failure, identify the blocker or switch strategy; continue independent work only if its prerequisites remain valid. Do not weaken tests, architectural invariants, or acceptance criteria to make progress.
- Distinguish fixture/contract tests from live conformance and production activation. No fabricated provider results, production placeholders, or claims based on skipped tests. Use pinned upstream contracts and explicit blockers.
- Keep reasoning and reporting proportional to the task. Record material decisions, exact verification results, and remaining blockers in the existing status/plan when needed. Avoid separate reports for routine changes. Once the requested unit meets its acceptance criteria, proceed to the next authorized unit or stop at the requested boundary.
- Preserve the owner's Git policy above. No automatic commits or pushes. Do not add code comments unless the owner requests them; do not remove unrelated existing comments.
