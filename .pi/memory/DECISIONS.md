# Decisions

All decisions below are accepted; dates mark initial adoption or refinement.

## Bounded authority and daemon truth — 2026-06-25

- JSON Issue Slices are the atomic authorization envelope. Acceptance is minimum evidence, not a frozen mini-spec; authority expansion requires approval, an authorized replan, or a follow-up slice.
- The local Rust daemon owns admission, scheduling, state, worktrees, cancellation, decisions, verification, repair, integration, publication, recovery, incidents, economics, and handoff. Worker claims and UI state are never a second source of truth.

## Isolated execution and deterministic integration — 2026-06-25, 2026-07-11

- Workers use isolated worktrees. Dependency-ready, area-disjoint slices may run in bounded parallel batches (default 3), followed by deterministic serial integration; a failed layer does not partially merge siblings.
- Every process is joined, cancellation reaches descendants, launch identity is append-only, admission precedes side effects, cleanup requires positive ownership, and merge/publication authority is exact and restart-safe.

## Evidence, contracts, verification, and repair — 2026-06-25, 2026-07-11, 2026-07-22

- Workers return structured worker-authored facts; the daemon injects identity and attests acceptance. Worker and Repair result wires must be distinct, versioned, recursively strict contracts shared by Rust and Node; semantic and authority validation remains daemon-owned. This selected direction is pending integration in the current remediation tree.
- Lightweight slice checks precede merge; broad verification profiles run only at the integration gate. Verification is observationally pure.
- Gate precedes repair. Retries and repair are bounded, visible, separately evidenced, and cannot broaden scope, alter intent, weaken checks, or disguise operator-environment failures.
- Exit states, terminal reasons, evidence attestations, and plan revisions are read-only daemon summaries; reviewer/QA concepts may attest evidence but cannot add hidden gates or self-approval.
- Persisted legacy/unknown data remains inspectable, while dead active-wire compatibility and duplicated daemon semantics are rejected.

## Durable decisions and bounded autonomy — 2026-07-06 to 2026-07-09

- Questions, replans, grants, and outcomes persist before UI delivery and resolve transactionally, first-commit-wins, through one idempotent apply path.
- The 60-second fallback may select only an exact listed recommendation with rationale for bounded reversible choices; ambiguous, stale, policy/API/security-changing, or authority-expanding cases block.
- Frontier levels (`off`, `shadow`, `promote`, `run`) reuse the typed replan channel. Only deterministic in-envelope Tier-1 follow-ups within all limits may auto-accept, and generated slices run serially.

## Pi-native workers and operator-wide profiles — 2026-07-04 to 2026-07-05

- Pi's documented surfaces are the sole real worker harness. `fake` is permanently a deterministic test seam, not a portability promise; silent model fallback and Pi-side acceptance gates are rejected.
- Effective provider/model/profile/reasoning are attested. `~/.khazad-doom/agents.toml` is the only profile source; worktree setup, profile resolution, and launch preflight are daemon-owned.

## Non-authoritative observability and cockpit policy — 2026-06-26 to 2026-07-17

- CLI status/watch/monitor/attend, the Pi bridge, and Herdr render one daemon-owned typed projection. Terminal mode outranks attention, which outranks nominal; generic feed blocks remain evidence/forward compatibility.
- Normal runs leave cockpit `auto` implicit. `direct` is an explicit disclosed headless/test opt-out. Only explicit `cockpit open` may focus Herdr; background work and attention are non-focusing.
- Pane-local blocked signals may mirror already-persisted worker questions but never own them. Pane identity, labels, lifecycle, and signaling remain presentation hints.
- Scale Herdr with multiple four-worker tabs and bounded completed-pane history rather than reclaiming slots through special-case retry/layer rules. Presentation failure must degrade according to typed launch certainty, never duplicate a worker.

## Runtime economy and Pi event storage — 2026-06-26, 2026-07-17

- Hidden turns, duplicate expensive checks, unconditional repair, invisible retries, unbounded tails/artifacts, noisy writes, and avoidable polling are release defects.
- Khazad-Doom owns canonical Pi NDJSON persistence across direct and wrapper paths: remove redundant cumulative update snapshots, retain deltas plus terminal/unknown/malformed evidence, record source/stored hashes and counts, and enforce a typed disk budget. This refines raw-evidence retention: canonical semantic evidence stays complete; byte-exact upstream output, if needed, is only a bounded compressed sidecar.

## Deep seams and progressive disclosure — 2026-06-26, 2026-07-13

- Prefer YAGNI, surgical fixes, and interfaces smaller than the behavior they hide. Keep `workflow::Manager` cohesive until measured locality pressure justifies a deep extraction; do not split by size or add speculative harnesses/infrastructure.
- Keep the shipped `khazad-doom` skill model-invoked but lean: `SKILL.md` is a branch router, with slice-contract, run/resume, and existing-run rules in linked references guarded by contract tests and explicit completion criteria.
