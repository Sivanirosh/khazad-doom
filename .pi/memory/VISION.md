# Vision

Make agentic coding bounded, observable, recoverable, and economical:

- Separate planning, implementation, and verification/handoff.
- Give workers only authorized context, isolate them in worktrees, and require committed, structured results.
- Let the daemon attest worker claims, enforce gates, integrate deterministically, and preserve inspectable evidence.
- Surface progress and attention ambiently to the operator without transferring authority to UI state.
- Keep retries, repair, cancellation, telemetry, artifact growth, and verification costs explicit and bounded.
- Prefer stable JSON contracts and small adapters over speculative multi-harness or agent-team machinery.

## Engineering style

- Prefer surgical fixes; invariants, tests, and readability win over line-count goals.
- Refactor seam-first, not file-size-first. Extract only when the interface is smaller than the behavior it hides.
- Favor deep modules, strong locality, deterministic recovery, and tests through production seams.
- Add infrastructure only after repeated measured evidence justifies it.
