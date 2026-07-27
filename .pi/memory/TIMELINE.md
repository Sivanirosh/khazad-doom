# Timeline

## 2026-06-25 to 2026-06-27 — foundation

- Established the Rust CLI/per-user daemon, JSON Issue Slices, isolated worktrees, structured worker results, daemon-owned gates/publication, durable state, Pi/fake runners, and black-box lifecycle coverage.
- Completed the initial roadmap: dependency layers, bounded parallel workers with serial merge, checkpoints/resume, handoff, packaging, monitoring, economics, confinement, process supervision, and explicit evidence/exit summaries.
- Early self/KataForge dogfood exposed monitor, publication, repair, socket, and recovery failures that drove later invariants.

## 2026-07-04 to 2026-07-08 — Pi-native execution and Herdr

- Made Pi the sole real harness; added typed Pi contracts, effective-profile fidelity, operator-wide profiles, daemon-owned status/attention, durable `ask_operator`, pause-aware timeouts, and worktree preflight.
- Added transactional replans, finding disposition, bounded recovery, and Herdr as optional-default cockpit while retaining direct fallback and daemon authority.
- Proved native Herdr-hosted Pi TUI submission, cancellation, timeout, retry, repair, and multi-worker behavior; stale-anchor dogfood led to live semantic anchor resolution.

## 2026-07-09 to 2026-07-11 — authority and complexity closure

- Enforced literal-prefix areas, completed worker-pane questions and bounded recommendation fallback, and delivered AF-00..08 autonomous-frontier policy over typed replans.
- Closed CA-01..09: verification/publication purity, recoverable terminalization, append-only launches, transactional decisions/admission, restart-safe merge, coherent status, bounded runtime, strict typed contracts, and shared Rust/Node fixtures.
- Pushed the release candidate through `2fdacc1`, audited 19 historically open slices, deferred the `0.1.0` tag, and selected `LEDGER-01..04` reconciliation.

## 2026-07-13 to 2026-07-14 — operator experience

- Landed progressive-disclosure skill routing (`c79614b`), explicit-only Herdr focus (`1f9b7b2`), pane-local blocked question projection (`b4712f4`), and typed glance-first monitor rendering (`3a162f6`).
- The monitor passed bounded tiny-terminal/TTY validation; live deployment confirmed that stale installed binaries and already-running processes must be replaced explicitly.

## 2026-07-17 — cockpit capacity and Pi artifact amplification

- Production use exposed completed-pane slot exhaustion and a Pi cumulative JSON stream exceeding 1.2 GB. The operator selected multi-tab four-pane cockpit scaling and Khazad-Doom-owned event compaction.
- Multi-tab placement was validated locally but remains outside committed `main` in the current remediation tree.
- `fix/pi-event-journal` commit `b7b1b8a` was pushed and installed: canonical journals remove redundant cumulative snapshots, retain inspectable evidence, record hashes/counts, and enforce a 64 MiB default budget. A one-time cleanup removed about 5.06 GB of redundant historical stdout.

## 2026-07-21 to 2026-07-23 — Normia incident and remediation

- Normia run `kd-20260721-211804-399efbae` exposed cascading result-schema drift, Snap/`PR_SET_NO_NEW_PRIVS` verification failure, retry misclassification, and cockpit capacity/launch-certainty defects.
- Independent review refined remediation into strict shared Worker/Repair contracts, structured environment provenance, a typed retry-decision seam, bounded multi-tab presentation, and three durable launch outcomes.
- Installed-runtime run `kd-20260723-024536-10069cbc` avoided the original cascade but revealed that `missing_slice_commit` obscured an intentional blocked result. The dirty remediation tree now prioritizes `worker_reported_blocked`; black-box run `kd-20260723-091724-3c6886ec` validated the corrected terminal cause.

## Current handoff

- Committed `main` remains `3a162f6`; the event-journal branch and a large uncommitted remediation tree contain later work. Treat neither installed binaries nor working-tree behavior as a release baseline without exact commit/hash attestation and full gates.
- Ledger reconciliation and the explicit `0.1.0` release decision remain pending after remediation integration.
