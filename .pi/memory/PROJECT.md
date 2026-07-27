# Project Memory: Khazad-Doom

Khazad-Doom is a local Rust CLI/per-user daemon plus Pi package for bounded, observable agentic coding. Scope: `/home/sivanirosh/git_repos/khazad-doom`.

## Product boundary

- JSON Issue Slices are the atomic authorization contract: goal, acceptance, verification, literal repo-relative areas, dependencies, and `must_ask_if`.
- The daemon owns workflow truth: admission, scheduling, launches, worktrees, decisions, verification, integration, publication, recovery, incidents, economics, and handoff.
- Pi is the sole real worker harness; `fake` is only a deterministic test seam.
- Daemon state and CLI JSON remain harness-neutral. Pi and Herdr adapt or display that state but never become correctness evidence.
- Optimize for YAGNI, runtime economy, deep seams, and evidence-driven handoff readiness.
- Project memory belongs in this repo-local `.pi/memory`; home-level memory is only for Pi/global tooling.
