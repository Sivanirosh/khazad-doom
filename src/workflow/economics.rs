use crate::agent::{RunnerMetadata, Usage};
use crate::artifact;
use crate::domain::{
    AgentCallEconomics, CommandExecutionEconomics, DuplicateCommandEconomics, PhaseDuration,
    RunEconomics, WorkerAttemptLedger,
};
use anyhow::{Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

type CommandCounts = BTreeMap<String, (String, String, usize)>;

fn refresh_agent_budget_counts(economics: &mut RunEconomics) {
    economics.implementation_attempts = economics.implementation_attempts.max(
        economics
            .agent_calls
            .iter()
            .filter(|call| call.kind == "slice-worker")
            .map(|call| (call.slice_id.clone(), call.attempt))
            .collect::<BTreeSet<_>>()
            .len(),
    );
    economics.worker_envelope_attempts = economics.worker_envelope_attempts.max(
        economics
            .agent_calls
            .iter()
            .filter(|call| call.kind == "slice-envelope-retry")
            .count(),
    );
    economics.slice_repair_attempts = economics.slice_repair_attempts.max(
        economics
            .agent_calls
            .iter()
            .filter(|call| call.kind == "slice-repair")
            .count(),
    );
    economics.transport_attempts = economics
        .transport_attempts
        .max(economics.agent_calls.len());
}

#[derive(Clone)]
pub(crate) struct RunEconomicsRecorder {
    inner: Arc<Mutex<RunEconomics>>,
    snapshot_path: Arc<Mutex<Option<PathBuf>>>,
    checkpoint: Arc<Mutex<EconomicsCheckpointState>>,
    command_counts: Arc<Mutex<CommandCounts>>,
    revision: Arc<AtomicU64>,
    durable_store: Arc<Mutex<Option<(crate::state::Store, String)>>>,
    durable_persist_lock: Arc<Mutex<()>>,
}

struct EconomicsCheckpointState {
    minimum_interval: Duration,
    last_write: Option<Instant>,
    persisted_revision: Option<u64>,
}

impl RunEconomicsRecorder {
    pub(crate) fn new(
        repair_policy: impl Into<String>,
        gate_fail_fast: bool,
        worker_max_attempts: usize,
        worker_envelope_max_attempts: usize,
        slice_repair_max_attempts: usize,
        repair_max_attempts: usize,
        verification_resume_max_attempts: usize,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(RunEconomics {
                repair_policy: repair_policy.into(),
                gate_fail_fast,
                worker_max_attempts,
                worker_envelope_max_attempts,
                slice_repair_max_attempts,
                repair_max_attempts,
                verification_resume_max_attempts,
                ..RunEconomics::default()
            })),
            snapshot_path: Arc::new(Mutex::new(None)),
            checkpoint: Arc::new(Mutex::new(EconomicsCheckpointState {
                minimum_interval: Duration::ZERO,
                last_write: None,
                persisted_revision: None,
            })),
            command_counts: Arc::new(Mutex::new(BTreeMap::new())),
            revision: Arc::new(AtomicU64::new(0)),
            durable_store: Arc::new(Mutex::new(None)),
            durable_persist_lock: Arc::new(Mutex::new(())),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_snapshot_path(self, path: PathBuf) -> Self {
        self.with_snapshot_path_and_interval(path, Duration::ZERO)
    }

    pub(crate) fn with_previous_snapshot(self, mut snapshot: RunEconomics) -> Self {
        let configured = self
            .inner
            .lock()
            .expect("run economics mutex poisoned")
            .clone();
        snapshot.repair_policy = configured.repair_policy;
        snapshot.gate_fail_fast = configured.gate_fail_fast;
        snapshot.worker_max_attempts = configured.worker_max_attempts;
        snapshot.worker_envelope_max_attempts = configured.worker_envelope_max_attempts;
        snapshot.slice_repair_max_attempts = configured.slice_repair_max_attempts;
        snapshot.repair_max_attempts = configured.repair_max_attempts;
        snapshot.verification_resume_max_attempts = configured.verification_resume_max_attempts;
        snapshot.agent_call_count = snapshot.agent_calls.len();
        refresh_agent_budget_counts(&mut snapshot);
        snapshot.duplicate_command_count = snapshot.duplicate_commands.len();
        let mut counts = BTreeMap::new();
        for command in &snapshot.command_executions {
            if !command.cache_hit && command.status != "skipped" {
                let entry = counts.entry(command.cache_key.clone()).or_insert_with(|| {
                    (command.dedupe_key.clone(), command.command.clone(), 0usize)
                });
                entry.2 = entry.2.saturating_add(1);
            }
        }
        *self
            .command_counts
            .lock()
            .expect("command economics mutex poisoned") = counts;
        *self.inner.lock().expect("run economics mutex poisoned") = snapshot;
        self.revision.fetch_add(1, Ordering::SeqCst);
        self
    }

    pub(crate) fn with_durable_store(
        self,
        store: crate::state::Store,
        run_id: impl Into<String>,
    ) -> Result<Self> {
        *self
            .durable_store
            .lock()
            .expect("run economics durable-store mutex poisoned") = Some((store, run_id.into()));
        self.persist_durable_required()?;
        Ok(self)
    }

    pub(crate) fn with_snapshot_path_and_interval(
        self,
        path: PathBuf,
        minimum_interval: Duration,
    ) -> Self {
        *self
            .snapshot_path
            .lock()
            .expect("run economics snapshot mutex poisoned") = Some(path);
        self.checkpoint
            .lock()
            .expect("run economics checkpoint mutex poisoned")
            .minimum_interval = minimum_interval;
        self.persist_snapshot_force();
        self
    }

    pub(crate) fn start_phase(&self, phase: impl Into<String>) -> PhaseTimer {
        PhaseTimer {
            recorder: self.clone(),
            phase: phase.into(),
            started_at: Instant::now(),
            finished: false,
        }
    }

    fn finish_phase(&self, phase: &str, duration: Duration) {
        {
            let mut economics = self.inner.lock().expect("run economics mutex poisoned");
            let elapsed = duration.as_millis();
            economics
                .phase_durations
                .entry(phase.to_string())
                .and_modify(|existing| {
                    existing.duration_ms = existing.duration_ms.saturating_add(elapsed)
                })
                .or_insert_with(|| PhaseDuration {
                    phase: phase.to_string(),
                    duration_ms: elapsed,
                });
        }
        self.mark_dirty_and_persist();
    }

    pub(crate) fn record_agent_call(&self, call: AgentCallEconomics) -> Result<()> {
        {
            let mut economics = self.inner.lock().expect("run economics mutex poisoned");
            economics.agent_calls.push(call);
            economics.agent_call_count = economics.agent_calls.len();
            refresh_agent_budget_counts(&mut economics);
        }
        self.mark_dirty_and_persist_required()
            .context("persist durable economics for authoritative agent call")
    }

    pub(crate) fn record_recovered_worker_call_once(
        &self,
        call: AgentCallEconomics,
    ) -> Result<bool> {
        {
            let mut economics = self.inner.lock().expect("run economics mutex poisoned");
            if economics.agent_calls.iter().any(|existing| {
                existing.phase == call.phase
                    && existing.slice_id == call.slice_id
                    && existing.attempt == call.attempt
                    && existing.kind == call.kind
                    && existing.status == "succeeded"
            }) {
                return Ok(false);
            }
            economics.agent_calls.push(call);
            economics.agent_call_count = economics.agent_calls.len();
            refresh_agent_budget_counts(&mut economics);
        }
        // Durable persistence is synchronous. A crash after this point but
        // before result-consumption projection will replay the artifact and
        // observe the existing succeeded call instead of double-counting it.
        self.mark_dirty_and_persist_required()
            .context("persist durable economics for recovered worker call")?;
        Ok(true)
    }

    pub(crate) fn record_command(&self, command: CommandExecutionEconomics) -> Result<()> {
        let execution_count = if !command.cache_hit && command.status != "skipped" {
            let mut counts = self
                .command_counts
                .lock()
                .expect("command economics mutex poisoned");
            let entry = counts
                .entry(command.cache_key.clone())
                .or_insert_with(|| (command.dedupe_key.clone(), command.command.clone(), 0));
            entry.2 = entry.2.saturating_add(1);
            Some((entry.0.clone(), entry.1.clone(), entry.2))
        } else {
            None
        };
        {
            let mut economics = self.inner.lock().expect("run economics mutex poisoned");
            if command.status != "skipped" {
                if command.cache_hit {
                    economics.cache_hits += 1;
                } else {
                    economics.cache_misses += 1;
                }
            }
            if let Some((dedupe_key, command_text, executions)) = execution_count {
                economics.command_execution_count =
                    economics.command_execution_count.saturating_add(1);
                if executions == 2 {
                    economics
                        .duplicate_commands
                        .push(DuplicateCommandEconomics {
                            dedupe_key,
                            command: command_text,
                            executions,
                        });
                    economics.duplicate_command_count = economics.duplicate_commands.len();
                    economics
                        .sla_violations
                        .push("duplicate daemon command executions detected".to_string());
                } else if executions > 2
                    && let Some(duplicate) = economics
                        .duplicate_commands
                        .iter_mut()
                        .find(|duplicate| duplicate.dedupe_key == dedupe_key)
                {
                    duplicate.executions = executions;
                }
            }
            economics.command_executions.push(command);
        }
        self.mark_dirty_and_persist_required()
            .context("persist durable economics for authoritative command execution")
    }

    pub(crate) fn set_verification_resume_attempts(&self, attempts: usize) -> Result<()> {
        {
            let mut economics = self.inner.lock().expect("run economics mutex poisoned");
            economics.verification_resume_attempts =
                economics.verification_resume_attempts.max(attempts);
        }
        self.mark_dirty_and_persist_required()
            .context("persist durable verification-resume economics")
    }

    pub(crate) fn record_runtime_observation(
        &self,
        event_count: usize,
        event_bytes: usize,
        state_write_count: usize,
        supervisor_poll_count: usize,
    ) -> Result<()> {
        {
            let mut economics = self.inner.lock().expect("run economics mutex poisoned");
            economics.worker_observation_event_count = economics
                .worker_observation_event_count
                .saturating_add(event_count);
            economics.worker_observation_bytes = economics
                .worker_observation_bytes
                .saturating_add(event_bytes);
            economics.worker_observation_state_write_count = economics
                .worker_observation_state_write_count
                .saturating_add(state_write_count);
            economics.supervisor_poll_count = economics
                .supervisor_poll_count
                .saturating_add(supervisor_poll_count);
        }
        self.mark_dirty_and_persist_required()
            .context("persist durable runtime-observation economics")
    }

    pub(crate) fn snapshot(&self) -> RunEconomics {
        self.persist_snapshot_force();
        self.snapshot_in_memory()
    }

    pub(crate) fn snapshot_in_memory(&self) -> RunEconomics {
        self.inner
            .lock()
            .expect("run economics mutex poisoned")
            .clone()
    }

    fn mark_dirty_and_persist(&self) {
        if let Err(err) = self.mark_dirty_and_persist_required() {
            eprintln!("khazad-doom: durable economics update failed: {err:#}");
        }
    }

    fn mark_dirty_and_persist_required(&self) -> Result<()> {
        self.revision.fetch_add(1, Ordering::SeqCst);
        // Persist authority before the optional telemetry artifact. If writing
        // that artifact increments checkpoint telemetry, persist once more so
        // restart cannot roll the cumulative counter back.
        self.persist_durable_required()?;
        if self.persist_snapshot_inner(false) {
            self.persist_durable_required()?;
        }
        Ok(())
    }

    fn persist_snapshot_force(&self) {
        self.persist_durable();
        if self.persist_snapshot_inner(true) {
            self.persist_durable();
        }
    }

    fn persist_durable(&self) {
        if let Err(err) = self.persist_durable_required() {
            eprintln!("khazad-doom: durable economics update failed: {err:#}");
        }
    }

    fn persist_durable_required(&self) -> Result<()> {
        // All clones for one run share this lock. Capture and persist in the
        // same order so a delayed older snapshot cannot overwrite newer
        // parallel-worker economics.
        let _persist = self
            .durable_persist_lock
            .lock()
            .expect("run economics durable-persist mutex poisoned");
        let target = self
            .durable_store
            .lock()
            .expect("run economics durable-store mutex poisoned")
            .clone();
        let Some((store, run_id)) = target else {
            return Ok(());
        };
        let questions = store
            .list_worker_questions(&run_id)
            .with_context(|| format!("load durable operator-block economics for run {run_id}"))?;
        let attempts = store
            .list_run_worker_attempt_ledger(&run_id)
            .with_context(|| {
                format!("load durable worker-allocation economics for run {run_id}")
            })?;
        let snapshot = {
            let mut economics = self.inner.lock().expect("run economics mutex poisoned");
            economics.operator_blocks = economics.operator_blocks.max(questions.len());
            merge_durable_allocation_budgets(&mut economics, &attempts);
            economics.clone()
        };
        store
            .store_run_economics(&run_id, &snapshot)
            .with_context(|| format!("persist durable economics for run {run_id}"))
    }

    fn persist_snapshot_inner(&self, force: bool) -> bool {
        let path = self
            .snapshot_path
            .lock()
            .expect("run economics snapshot mutex poisoned")
            .clone();
        let Some(path) = path else { return false };
        let mut checkpoint = self
            .checkpoint
            .lock()
            .expect("run economics checkpoint mutex poisoned");
        let revision = self.revision.load(Ordering::SeqCst);
        if checkpoint.persisted_revision == Some(revision)
            || (!force
                && checkpoint
                    .last_write
                    .is_some_and(|last| last.elapsed() < checkpoint.minimum_interval))
        {
            return false;
        }
        let mut economics = self.inner.lock().expect("run economics mutex poisoned");
        economics.economics_checkpoint_count =
            economics.economics_checkpoint_count.saturating_add(1);
        let snapshot = economics.clone();
        // This is a live, non-authoritative telemetry projection: terminal truth
        // remains in SQLite and final reports. It is still written through the
        // shared replacement seam so a reader observes either a complete prior
        // snapshot or a complete newer snapshot, never a truncated JSON file.
        if artifact::write_json(&path, &snapshot).is_ok() {
            checkpoint.last_write = Some(Instant::now());
            checkpoint.persisted_revision = Some(revision);
            true
        } else {
            economics.economics_checkpoint_count =
                economics.economics_checkpoint_count.saturating_sub(1);
            false
        }
    }
}

pub(crate) fn merge_durable_allocation_budgets(
    economics: &mut RunEconomics,
    attempts: &[WorkerAttemptLedger],
) {
    let mut implementation = 0usize;
    let mut envelope = 0usize;
    let mut slice_repair = 0usize;
    let mut integration_repair = 0usize;
    for attempt in attempts
        .iter()
        .filter(|attempt| attempt.launched_at.is_some())
    {
        match attempt.kind.as_str() {
            "slice-worker" => implementation = implementation.saturating_add(1),
            "slice-envelope-retry" => envelope = envelope.saturating_add(1),
            "slice-repair" => slice_repair = slice_repair.saturating_add(1),
            "integration-repair" => {
                integration_repair = integration_repair.saturating_add(1);
            }
            _ => {}
        }
    }
    economics.implementation_attempts = economics.implementation_attempts.max(implementation);
    economics.worker_envelope_attempts = economics.worker_envelope_attempts.max(envelope);
    economics.slice_repair_attempts = economics.slice_repair_attempts.max(slice_repair);
    economics.repair_attempts = economics.repair_attempts.max(integration_repair);
    let launched_attempts = attempts
        .iter()
        .filter(|attempt| attempt.launched_at.is_some())
        .count();
    economics.transport_attempts = economics.transport_attempts.max(launched_attempts);
}

pub(crate) struct PhaseTimer {
    recorder: RunEconomicsRecorder,
    phase: String,
    started_at: Instant,
    finished: bool,
}

impl PhaseTimer {
    pub(crate) fn finish(mut self) {
        self.finished = true;
        self.recorder
            .finish_phase(&self.phase, self.started_at.elapsed());
    }
}

impl Drop for PhaseTimer {
    fn drop(&mut self) {
        if !self.finished {
            self.recorder
                .finish_phase(&self.phase, self.started_at.elapsed());
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn agent_call(
    phase: impl Into<String>,
    slice_id: impl Into<String>,
    attempt: usize,
    kind: impl Into<String>,
    runner: impl Into<String>,
    metadata: &RunnerMetadata,
    status: impl Into<String>,
    duration: Duration,
    operator_pause: Duration,
    usage: Option<&Usage>,
    error: impl Into<String>,
) -> AgentCallEconomics {
    let usage = usage.cloned().unwrap_or_default();
    AgentCallEconomics {
        phase: phase.into(),
        slice_id: slice_id.into(),
        attempt,
        kind: kind.into(),
        runner: runner.into(),
        agent_profile: metadata.profile.clone(),
        agent_provider: metadata.provider.clone(),
        agent_model: metadata.model.clone(),
        agent_reasoning: metadata.reasoning.clone(),
        agent_mode: metadata.mode.clone(),
        profile_summary: metadata.profile_summary(),
        launch_summary: metadata.launch_summary(),
        status: status.into(),
        duration_ms: duration.as_millis(),
        operator_pause_ms: operator_pause.as_millis(),
        error: error.into(),
        input_tokens: usage.input_tokens,
        output_tokens: usage.output_tokens,
    }
}

#[cfg(test)]
mod tests {
    use super::RunEconomicsRecorder;
    use crate::artifact;
    use crate::domain::{
        AgentCallEconomics, CommandExecutionEconomics, Run, RunEconomics, RunStatus,
    };
    use chrono::Utc;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn command_counts_and_duplicates_are_maintained_incrementally() {
        let recorder = RunEconomicsRecorder::new("auto", true, 2, 2, 1, 1, 3);
        let command = CommandExecutionEconomics {
            command: "cargo test".to_string(),
            status: "passed".to_string(),
            dedupe_key: "cargo-test".to_string(),
            cache_key: "same-input".to_string(),
            ..CommandExecutionEconomics::default()
        };
        recorder.record_command(command.clone()).unwrap();
        recorder.record_command(command.clone()).unwrap();
        recorder.record_command(command).unwrap();

        let snapshot = recorder.snapshot();
        assert_eq!(snapshot.command_execution_count, 3);
        assert_eq!(snapshot.duplicate_command_count, 1);
        assert_eq!(snapshot.duplicate_commands[0].executions, 3);
        assert_eq!(
            snapshot
                .sla_violations
                .iter()
                .filter(|violation| {
                    violation.as_str() == "duplicate daemon command executions detected"
                })
                .count(),
            1
        );
    }

    #[test]
    fn verification_resume_counter_is_monotonic_under_stale_refreshes() {
        let recorder = RunEconomicsRecorder::new("auto", true, 3, 2, 1, 1, 3);
        recorder.set_verification_resume_attempts(2).unwrap();
        recorder.set_verification_resume_attempts(1).unwrap();
        assert_eq!(
            recorder.snapshot_in_memory().verification_resume_attempts,
            2
        );
    }

    #[test]
    fn agent_calls_project_independent_budget_dimensions() {
        let recorder = RunEconomicsRecorder::new("auto", true, 3, 2, 1, 1, 3);
        for (kind, attempt) in [
            ("slice-worker", 1),
            ("slice-worker", 1),
            ("slice-envelope-retry", 1),
            ("slice-repair", 1),
            ("integration-repair", 1),
        ] {
            recorder
                .record_agent_call(AgentCallEconomics {
                    phase: kind.to_string(),
                    slice_id: "slice-001".to_string(),
                    attempt,
                    kind: kind.to_string(),
                    runner: "fake".to_string(),
                    status: "succeeded".to_string(),
                    ..AgentCallEconomics::default()
                })
                .unwrap();
        }
        let snapshot = recorder.snapshot();
        assert_eq!(snapshot.implementation_attempts, 1);
        assert_eq!(snapshot.worker_envelope_attempts, 1);
        assert_eq!(snapshot.slice_repair_attempts, 1);
        assert_eq!(snapshot.repair_attempts, 0);
        assert_eq!(snapshot.transport_attempts, 5);
    }

    #[test]
    fn bounded_economics_checkpointing_forces_final_snapshot() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("outputs/economics.json");
        let recorder = RunEconomicsRecorder::new("auto", true, 2, 2, 1, 1, 3)
            .with_snapshot_path_and_interval(path.clone(), Duration::from_secs(60));

        for index in 0..100 {
            let phase = recorder.start_phase(format!("worker-{index}"));
            phase.finish();
        }
        let live: RunEconomics = artifact::read_json(&path).unwrap();
        assert_eq!(live.economics_checkpoint_count, 1);
        assert!(live.phase_durations.is_empty());

        let final_snapshot = recorder.snapshot();
        assert_eq!(final_snapshot.phase_durations.len(), 100);
        assert_eq!(final_snapshot.economics_checkpoint_count, 2);
        let persisted: RunEconomics = artifact::read_json(&path).unwrap();
        assert_eq!(persisted.phase_durations.len(), 100);
        assert_eq!(persisted.economics_checkpoint_count, 2);
    }

    #[test]
    fn durable_launches_count_before_agent_call_telemetry_exists() {
        let temp = tempfile::tempdir().unwrap();
        let database = temp.path().join("state.sqlite");
        let state = crate::state::Store::open(&database).unwrap();
        let now = Utc::now();
        let run = Run {
            id: "allocation-before-call".to_string(),
            repo_id: "repo".to_string(),
            repo_path: "/repo".to_string(),
            status: RunStatus::Running,
            base_branch: "main".to_string(),
            base_sha: "base".to_string(),
            integration_branch: "integration".to_string(),
            selected_slice_id: "slice-001".to_string(),
            error: String::new(),
            started_at: now,
            updated_at: now,
        };
        state.insert_run(&run).unwrap();
        let launch = state
            .allocate_worker_attempt(
                &run.id,
                "slice-001",
                1,
                1,
                0,
                0,
                "slice-worker",
                temp.path(),
            )
            .unwrap();
        let allocated_only = RunEconomicsRecorder::new("auto", true, 3, 2, 1, 1, 3)
            .with_durable_store(state.clone(), run.id.clone())
            .unwrap();
        assert_eq!(
            allocated_only.snapshot_in_memory().implementation_attempts,
            0
        );
        drop(allocated_only);

        state
            .mark_worker_attempt_launched(launch.launch_id)
            .unwrap();
        let recorder = RunEconomicsRecorder::new("auto", true, 3, 2, 1, 1, 3)
            .with_durable_store(state.clone(), run.id.clone())
            .unwrap();
        let snapshot = recorder.snapshot_in_memory();
        assert_eq!(snapshot.agent_call_count, 0);
        assert_eq!(snapshot.implementation_attempts, 1);
        assert_eq!(snapshot.transport_attempts, 1);
        assert_eq!(
            state
                .load_run_economics(&run.id)
                .unwrap()
                .unwrap()
                .implementation_attempts,
            1
        );
    }

    #[test]
    fn authoritative_agent_call_rejects_a_failed_durable_economics_write() {
        let temp = tempfile::tempdir().unwrap();
        let database = temp.path().join("state.sqlite");
        let state = crate::state::Store::open(&database).unwrap();
        let now = Utc::now();
        let run = Run {
            id: "economics-write-failure".to_string(),
            repo_id: "repo".to_string(),
            repo_path: "/repo".to_string(),
            status: RunStatus::Running,
            base_branch: "main".to_string(),
            base_sha: "base".to_string(),
            integration_branch: "integration".to_string(),
            selected_slice_id: "slice-001".to_string(),
            error: String::new(),
            started_at: now,
            updated_at: now,
        };
        state.insert_run(&run).unwrap();
        let recorder = RunEconomicsRecorder::new("auto", true, 3, 2, 1, 1, 3)
            .with_durable_store(state, run.id)
            .unwrap();
        std::fs::remove_file(&database).unwrap();

        let error = recorder
            .record_agent_call(AgentCallEconomics {
                phase: "slice_worker".to_string(),
                slice_id: "slice-001".to_string(),
                attempt: 1,
                kind: "slice-worker".to_string(),
                runner: "fake".to_string(),
                status: "succeeded".to_string(),
                ..AgentCallEconomics::default()
            })
            .expect_err("missing durable schema must stop result accounting");
        assert!(format!("{error:#}").contains("persist durable economics"));
    }

    #[test]
    fn concurrent_clones_cannot_overwrite_newer_durable_economics() {
        let temp = tempfile::tempdir().unwrap();
        let state = crate::state::Store::open(temp.path().join("state.sqlite")).unwrap();
        let now = Utc::now();
        let run = Run {
            id: "economics-concurrency".to_string(),
            repo_id: "repo".to_string(),
            repo_path: "/repo".to_string(),
            status: RunStatus::Running,
            base_branch: "main".to_string(),
            base_sha: "base".to_string(),
            integration_branch: "integration".to_string(),
            selected_slice_id: "slice-001".to_string(),
            error: String::new(),
            started_at: now,
            updated_at: now,
        };
        state.insert_run(&run).unwrap();
        let recorder = Arc::new(
            RunEconomicsRecorder::new("auto", true, 3, 2, 1, 1, 3)
                .with_durable_store(state.clone(), run.id.clone())
                .unwrap(),
        );
        let mut threads = Vec::new();
        for worker in 0..8 {
            let recorder = recorder.clone();
            threads.push(thread::spawn(move || {
                for attempt in 0..25 {
                    recorder
                        .record_agent_call(AgentCallEconomics {
                            phase: format!("worker-{worker}"),
                            slice_id: format!("slice-{worker}"),
                            attempt,
                            kind: "slice-worker".to_string(),
                            runner: "fake".to_string(),
                            status: "succeeded".to_string(),
                            ..AgentCallEconomics::default()
                        })
                        .unwrap();
                }
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        let in_memory = recorder.snapshot_in_memory();
        let durable = state.load_run_economics(&run.id).unwrap().unwrap();
        assert_eq!(in_memory.agent_call_count, 200);
        assert_eq!(durable.agent_call_count, 200);
        assert_eq!(durable.agent_calls.len(), 200);
        assert_eq!(
            serde_json::to_value(&durable.agent_calls).unwrap(),
            serde_json::to_value(&in_memory.agent_calls).unwrap()
        );
    }

    #[test]
    fn live_snapshot_uses_complete_json_artifact_replacement() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("outputs/economics.json");
        let recorder =
            RunEconomicsRecorder::new("auto", true, 2, 2, 1, 1, 3).with_snapshot_path(path.clone());

        let snapshot: RunEconomics = artifact::read_json(&path).unwrap();
        assert_eq!(snapshot.repair_policy, "auto");
        assert!(snapshot.gate_fail_fast);

        let phase = recorder.start_phase("worker_dispatch");
        phase.finish();
        let updated: RunEconomics = artifact::read_json(&path).unwrap();
        assert!(updated.phase_durations.contains_key("worker_dispatch"));
    }
}
