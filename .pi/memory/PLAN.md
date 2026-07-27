# Plan

## Working snapshot

- `main` and `origin/main` are at `3a162f6` (typed monitor redesign); version `0.1.0` is still untagged.
- `fix/pi-event-journal` is pushed at `b7b1b8a` and was installed for live validation, but is not merged into `main`.
- The current `main` worktree contains broad, uncommitted Normia/cockpit/contract/runtime remediation plus untracked tests and tooling artifacts. Preserve it: inspect status and provenance before editing, resetting, or cleaning.
- The pre-release ledger mission remains incomplete; `LEDGER-01` is the only instantiated reconciliation slice.

## Immediate priority

1. **Stabilize the remediation tree.** Reconcile the dirty worktree with `b7b1b8a`, split or commit reviewable units, and preserve unrelated operator artifacts.
2. **Close the production boundary defects exposed by Normia.** Acceptance requires:
   - versioned, recursively strict Worker/Repair result-wire contracts shared by Rust and Node, with daemon semantic/authority checks kept separate;
   - structured execution and named environment profiles where provenance matters, supervised tool preflight, and typed operator-environment classification that does not spend implementation retries;
   - one typed observation/diagnosis/decision policy for envelope, environment, cockpit, and transport failures;
   - restart-safe launch outcomes (`NotStarted`, `Started` with presentation warnings, `StartUnknown`) and bounded multi-tab Herdr degradation without using panes as authority;
   - blocked-result terminal precedence, installed-runtime contract/version attestation, and a black-box replay proving the earlier cascade does not recur.
3. **Run release-quality validation.** Rust, Node, conformance fixtures, daemon integration, confinement, clippy, format, package/roadmap checks, relevant Herdr canaries, and independent review must pass from the exact candidate commit.
4. **Reinstall and restart safely.** Wait for active work to clear, install the exact candidate binary, restart the per-user daemon, and attest installed/running hashes before a final canary.

## Then resume release reconciliation

- Execute `LEDGER-01` through `LEDGER-04` from `docs/design/ledger-reconciliation-mission-2026-07-11.md` in order.
- Preserve historical truth: closed means accepted work; retired intent is non-accepted; failed/blocked/cancelled runs are never rewritten as completed.
- Target the audited 19 records at 15 accepted, 4 retired, and 0 still open, then rerun full release gates.
- Tag or publish `0.1.0` only after a separate explicit operator decision.

## Deferred

No unrelated product work before remediation, ledger reconciliation, and the release decision. Post-release, a thin authenticated remote notification/RPC bridge may expose existing daemon attention/actions; it must not scrape terminals or acquire workflow authority.
