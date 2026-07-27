# Context

## Repository and deployment

- Rust edition 2024; package version `0.1.0`. Repository contracts and durable run artifacts live under `.workflow/`; daemon runtime state is per-user.
- The package ships the `khazad-doom` skill and thin `extensions/khazad-monitor` bridge. The daemon materializes `extensions/khazad-worker` per native attempt for `ask_operator` and result submission.
- CLI/package installation and source checkout are independent. Replacing a binary does not update an already-running daemon or Dashboard; verify `command -v khazad-doom`, account for shadowing install roots, and restart only after active work is clear.
- Worker profiles come only from `~/.khazad-doom/agents.toml`, plus explicit supported run overrides.

## Architecture

- Dominant path: `main -> cli -> daemon Client/Server -> workflow::Manager -> state/artifact/git/agent seams`.
- Scheduling is hybrid: a dependency DAG becomes area-disjoint bounded worker batches; workers fan out, then merges are serial and journaled. Retries/repair are separate bounded loops, and accepted generated follow-ups append as serial singleton work.
- `workflow::Manager` is the cohesive temporal orchestrator. Deep seams include runner/Pi contracts, artifact storage, SQLite state, daemon IPC, domain/wire types, gate/shell, read-model/projection/attention/events/economics, cockpit, Git/worktrees, and black-box daemon tests.
- `docs/workflow-invariants.md` is the behavioral contract. Persisted legacy data is read tolerantly; active authority-bearing contracts are strict.

## Core runtime invariants

- Slice `areas` are literal repo-relative prefixes. Learning may stay inside authorized intent; expanding paths, policy, dependencies, public semantics, or security authority requires operator approval or a typed follow-up.
- Closed dependencies do not rerun. Every launch has immutable append-only identity; attempts, envelope retries, and repairs remain separate evidence.
- Workers author claims only. The daemon injects authority identity, verifies claims observationally, and publishes only an explicit manifest after a passing integration gate.
- Parallel layers are integration-atomic; merge is deterministic and restart-safe. Repair cannot broaden authority or weaken gates.
- Questions and replans persist before delivery and resolve first-commit-wins. Only bounded reversible exact recommendations may use the 60-second fallback.
- Status, terminal summaries, evidence, and actions derive from one coherent SQLite snapshot. Missing indexed evidence is unavailable, never opportunistically reread.

## Pi, Herdr, and monitor operations

- Ordinary runs use implicit cockpit `auto`: native Herdr-hosted Pi TUI when available, safe fallback otherwise. Direct and JSON-wrapper modes remain explicit compatibility paths; `--cockpit direct` is a disclosed headless/test opt-out, and routine `--cockpit herdr` boilerplate is unnecessary.
- Only explicit `khazad-doom cockpit open` may request Herdr focus. Background placement, run/resume, and attention preserve the operator's current workspace.
- Pane IDs, labels, text, scrollback, and Herdr metadata are visibility-only. A persisted worker question may emit pane-local `herdr:blocked`; signaling failure never changes daemon question truth.
- The selected capacity model is multiple worker tabs with at most four panes each, preserving completed panes as bounded history. Treat the implementation as pending integration until it is committed to `main`.
- The monitor derives terminal/attention/nominal modes from typed `StatusFeed`; `feed.blocks` remains generic evidence and forward compatibility. Live TTY rendering is a height-bounded alternate-screen repaint, not accumulating scrollback.
- Khazad-Doom owns Pi event-stream storage compaction: preserve deltas, terminal messages, and malformed/unknown evidence while removing redundant cumulative snapshots, recording hashes/counts, and enforcing a typed output budget. The reviewed implementation currently lives on `fix/pi-event-journal`.

## Current incident context

- A Normia run exposed a cascade across drifting JS/Rust result validation, Snap-resolved verification under `PR_SET_NO_NEW_PRIVS`, retry classification, and Herdr capacity/launch certainty. A later installed-runtime run no longer reproduced that cascade but exposed blocked-result terminal-cause precedence.
- The current dirty remediation tree contains the follow-up contract, environment, retry, cockpit, and blocked-result work. It is not a clean release baseline until committed and revalidated.
