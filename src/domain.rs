use chrono::{DateTime, Utc};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SliceProvenance {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub parent_slice_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub origin_proposal_id: String,
    pub generation: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub created_by: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub created_at: String,
}

impl SliceProvenance {
    pub fn is_empty(&self) -> bool {
        self.parent_slice_id.is_empty()
            && self.origin_proposal_id.is_empty()
            && self.generation == 0
            && self.created_by.is_empty()
            && self.created_at.is_empty()
    }
}

#[derive(Debug, Clone)]
pub struct Slice {
    pub id: String,
    pub title: String,
    pub goal: String,
    pub github_issue: String,
    pub provenance: Option<SliceProvenance>,
    pub status: String,
    pub closed_by_run: String,
    pub closed_at: String,
    pub depends_on: Vec<String>,
    pub areas: Vec<String>,
    pub acceptance: Vec<String>,
    pub must_ask_if: Vec<String>,
    /// Integration-gate profile. Profile commands run after slice commits are
    /// merged, where failures have run-level repair authority; they are not
    /// worker-local checks.
    pub verify_profile: String,
    /// Worker-local verification commands. These should only check evidence the
    /// slice worker is authorized to fix within its declared `areas`.
    pub verify: Vec<String>,
    pub verify_timeout_seconds: u64,
}

const SLICE_PROVENANCE_MARKER: &str = "\u{001e}khazad_slice_provenance:";

impl Slice {
    pub fn provenance(&self) -> Option<SliceProvenance> {
        self.provenance.clone()
    }

    #[allow(dead_code)]
    pub fn set_provenance(&mut self, provenance: SliceProvenance) {
        self.provenance = Some(provenance);
    }

    #[allow(dead_code)]
    pub fn github_issue_text(&self) -> String {
        self.github_issue.clone()
    }
}

impl Serialize for Slice {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = serializer.serialize_struct("Slice", 16)?;
        state.serialize_field("id", &self.id)?;
        state.serialize_field("title", &self.title)?;
        state.serialize_field("goal", &self.goal)?;
        if !self.github_issue.is_empty() {
            state.serialize_field("github_issue", &self.github_issue)?;
        }
        if !is_open_status(&self.status) {
            state.serialize_field("status", &self.status)?;
        }
        if !self.closed_by_run.is_empty() {
            state.serialize_field("closed_by_run", &self.closed_by_run)?;
        }
        if !self.closed_at.is_empty() {
            state.serialize_field("closed_at", &self.closed_at)?;
        }
        if let Some(provenance) = self
            .provenance
            .as_ref()
            .filter(|provenance| !provenance.is_empty())
        {
            state.serialize_field("provenance", provenance)?;
        }
        if !self.depends_on.is_empty() {
            state.serialize_field("depends_on", &self.depends_on)?;
        }
        if !self.areas.is_empty() {
            state.serialize_field("areas", &self.areas)?;
        }
        state.serialize_field("acceptance", &self.acceptance)?;
        if !self.must_ask_if.is_empty() {
            state.serialize_field("must_ask_if", &self.must_ask_if)?;
        }
        if !self.verify_profile.is_empty() {
            state.serialize_field("verify_profile", &self.verify_profile)?;
        }
        if !self.verify.is_empty() {
            state.serialize_field("verify", &self.verify)?;
        }
        if !is_zero_u64(&self.verify_timeout_seconds) {
            state.serialize_field("verify_timeout_seconds", &self.verify_timeout_seconds)?;
        }
        state.end()
    }
}

impl<'de> Deserialize<'de> for Slice {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct SliceWire {
            id: String,
            title: String,
            goal: String,
            #[serde(default)]
            github_issue: String,
            #[serde(default = "default_slice_status")]
            status: String,
            #[serde(default)]
            closed_by_run: String,
            #[serde(default)]
            closed_at: String,
            #[serde(default)]
            provenance: Option<SliceProvenance>,
            #[serde(default)]
            depends_on: Vec<String>,
            #[serde(default)]
            areas: Vec<String>,
            acceptance: Vec<String>,
            #[serde(default)]
            must_ask_if: Vec<String>,
            #[serde(default)]
            verify_profile: String,
            #[serde(default)]
            verify: Vec<String>,
            #[serde(default)]
            verify_timeout_seconds: u64,
        }

        let wire = SliceWire::deserialize(deserializer)?;
        let (github_issue, legacy_provenance) = split_slice_github_issue(&wire.github_issue);
        Ok(Self {
            id: wire.id,
            title: wire.title,
            goal: wire.goal,
            github_issue: github_issue.to_string(),
            provenance: wire.provenance.or(legacy_provenance),
            status: wire.status,
            closed_by_run: wire.closed_by_run,
            closed_at: wire.closed_at,
            depends_on: wire.depends_on,
            areas: wire.areas,
            acceptance: wire.acceptance,
            must_ask_if: wire.must_ask_if,
            verify_profile: wire.verify_profile,
            verify: wire.verify,
            verify_timeout_seconds: wire.verify_timeout_seconds,
        })
    }
}

fn split_slice_github_issue(value: &str) -> (&str, Option<SliceProvenance>) {
    if let Some((github_issue, payload)) = value.split_once(SLICE_PROVENANCE_MARKER) {
        (github_issue, serde_json::from_str(payload).ok())
    } else {
        (value, None)
    }
}

pub const MAX_RETAINED_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_RETAINED_OUTPUT_LINES: usize = 100_000;
pub const MAX_PI_EVENT_JOURNAL_BYTES: u64 = 1024 * 1024 * 1024;
pub const MAX_OBSERVATION_FLUSH_BYTES: usize = 1024 * 1024;
pub const MAX_OBSERVATION_FLUSH_MILLIS: u64 = 5_000;
pub const MAX_RUNTIME_POLL_MILLIS: u64 = 5_000;
pub const MAX_ECONOMICS_CHECKPOINT_MILLIS: u64 = 60_000;
pub const MAX_WORKER_TERMINATION_GRACE_SECONDS: u64 = 300;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimeConfig {
    /// Maximum bytes retained per output stream in memory. Zero retains none;
    /// raw spill must then remain enabled so evidence is not silently dropped.
    pub retained_output_bytes: usize,
    /// Maximum logical lines retained per output stream. Zero retains none.
    pub retained_output_lines: usize,
    /// Flush ordinary worker observations after this many accumulated bytes.
    /// Zero flushes every observation.
    pub observation_flush_bytes: usize,
    /// Flush ordinary worker observations after this interval. Zero flushes
    /// every observation rather than creating an unbounded timer.
    pub observation_flush_millis: u64,
    /// Initial adaptive supervisor/state polling delay. Must be positive.
    pub poll_initial_millis: u64,
    /// Maximum adaptive polling delay and therefore maximum quiet-state
    /// attention latency. Must be at least the initial delay.
    pub poll_max_millis: u64,
    /// Minimum interval between growing economics artifact checkpoints. Zero
    /// deliberately persists every mutation.
    pub economics_checkpoint_millis: u64,
    /// Stream command/worker output to append-only artifacts when a caller
    /// supplies an attempt artifact path. Pi JSON stdout is stored as a
    /// canonical delta journal rather than repeated cumulative snapshots.
    pub raw_output_spill: bool,
    /// Hard per-attempt byte limit for the canonical Pi event journal.
    pub pi_event_journal_max_bytes: u64,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            retained_output_bytes: 64 * 1024,
            retained_output_lines: 1_000,
            observation_flush_bytes: 16 * 1024,
            observation_flush_millis: 250,
            poll_initial_millis: 25,
            poll_max_millis: 500,
            economics_checkpoint_millis: 500,
            raw_output_spill: true,
            pi_event_journal_max_bytes: 64 * 1024 * 1024,
        }
    }
}

impl RuntimeConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.retained_output_bytes > MAX_RETAINED_OUTPUT_BYTES {
            anyhow::bail!(
                "runtime.retained_output_bytes={} exceeds hard maximum {}",
                self.retained_output_bytes,
                MAX_RETAINED_OUTPUT_BYTES
            );
        }
        if self.retained_output_lines > MAX_RETAINED_OUTPUT_LINES {
            anyhow::bail!(
                "runtime.retained_output_lines={} exceeds hard maximum {}",
                self.retained_output_lines,
                MAX_RETAINED_OUTPUT_LINES
            );
        }
        if self.observation_flush_bytes > MAX_OBSERVATION_FLUSH_BYTES {
            anyhow::bail!(
                "runtime.observation_flush_bytes={} exceeds hard maximum {}",
                self.observation_flush_bytes,
                MAX_OBSERVATION_FLUSH_BYTES
            );
        }
        if self.observation_flush_millis > MAX_OBSERVATION_FLUSH_MILLIS {
            anyhow::bail!(
                "runtime.observation_flush_millis={} exceeds hard maximum {}",
                self.observation_flush_millis,
                MAX_OBSERVATION_FLUSH_MILLIS
            );
        }
        if self.poll_initial_millis == 0 {
            anyhow::bail!("runtime.poll_initial_millis must be positive");
        }
        if self.poll_max_millis < self.poll_initial_millis
            || self.poll_max_millis > MAX_RUNTIME_POLL_MILLIS
        {
            anyhow::bail!(
                "runtime.poll_max_millis={} must be between poll_initial_millis={} and hard maximum {}",
                self.poll_max_millis,
                self.poll_initial_millis,
                MAX_RUNTIME_POLL_MILLIS
            );
        }
        if self.economics_checkpoint_millis > MAX_ECONOMICS_CHECKPOINT_MILLIS {
            anyhow::bail!(
                "runtime.economics_checkpoint_millis={} exceeds hard maximum {}",
                self.economics_checkpoint_millis,
                MAX_ECONOMICS_CHECKPOINT_MILLIS
            );
        }
        if self.pi_event_journal_max_bytes == 0
            || self.pi_event_journal_max_bytes > MAX_PI_EVENT_JOURNAL_BYTES
        {
            anyhow::bail!(
                "runtime.pi_event_journal_max_bytes={} must be between 1 and hard maximum {}",
                self.pi_event_journal_max_bytes,
                MAX_PI_EVENT_JOURNAL_BYTES
            );
        }
        if (self.retained_output_bytes == 0 || self.retained_output_lines == 0)
            && !self.raw_output_spill
        {
            anyhow::bail!(
                "runtime.raw_output_spill must be true when retained output bytes or lines are zero"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkflowConfig {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent: String,
    #[serde(default, skip_serializing_if = "is_default_cockpit_mode")]
    pub cockpit: CockpitMode,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub parallelism: usize,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub verify_timeout_seconds: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub worker_attempt_timeout_seconds: u64,
    #[serde(
        default = "default_worker_question_timeout_seconds",
        skip_serializing_if = "is_zero_u64"
    )]
    pub worker_question_timeout_seconds: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub worker_no_output_warning_seconds: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub worker_termination_grace_seconds: u64,
    #[serde(default)]
    pub runtime: RuntimeConfig,
    #[serde(
        default = "default_integration_repair_policy",
        skip_serializing_if = "is_default_integration_repair_policy"
    )]
    pub integration_repair: String,
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub gate_fail_fast: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worktree_setup: Vec<VerifyCommand>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub base_branch: String,
    #[serde(default, skip_serializing_if = "HandoffDefaults::is_empty")]
    pub handoff: HandoffDefaults,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub verify_profiles: BTreeMap<String, VerifyProfile>,
}

impl WorkflowConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        self.runtime.validate()?;
        if self.worker_termination_grace_seconds > MAX_WORKER_TERMINATION_GRACE_SECONDS {
            anyhow::bail!(
                "worker_termination_grace_seconds={} exceeds hard maximum {}",
                self.worker_termination_grace_seconds,
                MAX_WORKER_TERMINATION_GRACE_SECONDS
            );
        }
        for (index, command) in self.worktree_setup.iter().enumerate() {
            command
                .validate()
                .map_err(|err| anyhow::anyhow!("worktree_setup[{index}]: {err}"))?;
        }
        for (profile_name, profile) in &self.verify_profiles {
            for (index, command) in profile.commands.iter().enumerate() {
                command.validate().map_err(|err| {
                    anyhow::anyhow!("verify_profiles.{profile_name}.commands[{index}]: {err}")
                })?;
            }
        }
        Ok(())
    }
}

impl Default for WorkflowConfig {
    fn default() -> Self {
        Self {
            agent: "pi".to_string(),
            cockpit: CockpitMode::Auto,
            parallelism: 3,
            verify_timeout_seconds: 600,
            worker_attempt_timeout_seconds: 0,
            worker_question_timeout_seconds: 60,
            worker_no_output_warning_seconds: 900,
            worker_termination_grace_seconds: 30,
            runtime: RuntimeConfig::default(),
            integration_repair: default_integration_repair_policy(),
            gate_fail_fast: true,
            worktree_setup: Vec::new(),
            base_branch: String::new(),
            handoff: HandoffDefaults::default(),
            verify_profiles: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CockpitMode {
    #[default]
    Auto,
    Herdr,
    Direct,
}

impl CockpitMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Herdr => "herdr",
            Self::Direct => "direct",
        }
    }

    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value.trim() {
            "" | "auto" => Ok(Self::Auto),
            "herdr" => Ok(Self::Herdr),
            "direct" => Ok(Self::Direct),
            other => {
                anyhow::bail!("unknown cockpit mode {other:?}; expected auto, herdr, or direct")
            }
        }
    }
}

pub const IMPLEMENTER_PROFILE: &str = "implementer";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct AgentProfilesConfig {
    pub profiles: BTreeMap<String, AgentProfile>,
}

impl Default for AgentProfilesConfig {
    fn default() -> Self {
        let mut profiles = BTreeMap::new();
        profiles.insert(IMPLEMENTER_PROFILE.to_string(), AgentProfile::implementer());
        profiles.insert(
            "planner".to_string(),
            AgentProfile {
                provider: "openai-codex".to_string(),
                model: "gpt-5.5".to_string(),
                reasoning: "high".to_string(),
                mode: "normal".to_string(),
                read_only: true,
                ..AgentProfile::default()
            },
        );
        profiles.insert(
            "verifier".to_string(),
            AgentProfile {
                provider: "openai-codex".to_string(),
                model: "gpt-5.5".to_string(),
                reasoning: "high".to_string(),
                mode: "fast".to_string(),
                read_only: true,
                ..AgentProfile::default()
            },
        );
        Self { profiles }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct AgentProfile {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub provider: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reasoning: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub mode: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub required: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub read_only: bool,
}

impl AgentProfile {
    pub fn implementer() -> Self {
        Self {
            provider: "openai-codex".to_string(),
            model: "gpt-5.5".to_string(),
            reasoning: "xhigh".to_string(),
            mode: "fast".to_string(),
            args: Vec::new(),
            required: true,
            read_only: false,
        }
    }

    pub fn validate_required(&self, name: &str) -> anyhow::Result<()> {
        let mut missing = Vec::new();
        if self.provider.trim().is_empty() {
            missing.push("provider");
        }
        if self.model.trim().is_empty() {
            missing.push("model");
        }
        if self.reasoning.trim().is_empty() {
            missing.push("reasoning");
        }
        if self.mode.trim().is_empty() {
            missing.push("mode");
        }
        if missing.is_empty() {
            Ok(())
        } else {
            anyhow::bail!(
                "agent profile {name:?} is missing required settings: {}",
                missing.join(", ")
            )
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct HandoffDefaults {
    #[serde(default, skip_serializing_if = "is_false")]
    pub push: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub create_pr: bool,
}

impl HandoffDefaults {
    pub fn is_empty(&self) -> bool {
        !self.push && !self.create_pr
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct VerifyProfile {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<VerifyCommand>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct VerifyCommand {
    /// Opaque compatibility command executed through `sh -c`. Exactly one of
    /// `command` or `executable` must be set.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    /// Explicit executable for shell-free verification. `args` are passed as
    /// literal argv entries without interpolation or descendant inference.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub executable: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub timeout_seconds: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

impl VerifyCommand {
    pub fn is_structured(&self) -> bool {
        !self.executable.trim().is_empty()
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if self.executable.trim().is_empty() && !self.args.is_empty() {
            anyhow::bail!("args require executable and are invalid with opaque command")
        }
        match (
            self.command.trim().is_empty(),
            self.executable.trim().is_empty(),
        ) {
            (false, true) | (true, false) => Ok(()),
            (true, true) => anyhow::bail!("command or executable is required"),
            (false, false) => {
                anyhow::bail!("command and executable are mutually exclusive")
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Finding {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    pub severity: String,
    pub action: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub file: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub line: i64,
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct FindingDisposition {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub finding_id: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub finding_index: usize,
    pub disposition: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub replan_proposal_id: String,
    pub rationale: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Pending,
    Running,
    Blocked,
    Completed,
    Failed,
    Cancelled,
    Interrupted,
}

impl RunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Blocked => "blocked",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Interrupted => "interrupted",
        }
    }

    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "blocked" => Ok(Self::Blocked),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            "interrupted" => Ok(Self::Interrupted),
            _ => anyhow::bail!("unknown run status {value:?}"),
        }
    }
}

impl std::fmt::Display for RunStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SliceStatus {
    Pending,
    Running,
    RepairNeeded,
    ReadyToMerge,
    Merged,
    Blocked,
    Failed,
    Cancelled,
    Interrupted,
}

impl SliceStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::RepairNeeded => "repair_needed",
            Self::ReadyToMerge => "ready_to_merge",
            Self::Merged => "merged",
            Self::Blocked => "blocked",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Interrupted => "interrupted",
        }
    }
}

impl SliceStatus {
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "repair_needed" => Ok(Self::RepairNeeded),
            "ready_to_merge" => Ok(Self::ReadyToMerge),
            "merged" => Ok(Self::Merged),
            "blocked" => Ok(Self::Blocked),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            "interrupted" => Ok(Self::Interrupted),
            _ => anyhow::bail!("unknown slice status {value:?}"),
        }
    }
}

impl std::fmt::Display for SliceStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Run {
    pub id: String,
    pub repo_id: String,
    pub repo_path: String,
    pub status: RunStatus,
    pub base_branch: String,
    pub base_sha: String,
    pub integration_branch: String,
    pub selected_slice_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunLaunchAction {
    Start,
    Resume,
}

impl RunLaunchAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Resume => "resume",
        }
    }

    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "start" => Ok(Self::Start),
            "resume" => Ok(Self::Resume),
            _ => anyhow::bail!("unknown run launch action {value:?}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunLaunchState {
    Prepared,
    Activated,
    Completed,
    Failed,
    Interrupted,
    Compensated,
    RecoveryRequired,
}

impl RunLaunchState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Activated => "activated",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
            Self::Compensated => "compensated",
            Self::RecoveryRequired => "recovery_required",
        }
    }

    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "prepared" => Ok(Self::Prepared),
            "activated" => Ok(Self::Activated),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "interrupted" => Ok(Self::Interrupted),
            "compensated" => Ok(Self::Compensated),
            "recovery_required" => Ok(Self::RecoveryRequired),
            _ => anyhow::bail!("unknown run launch state {value:?}"),
        }
    }

    pub fn is_incomplete(self) -> bool {
        matches!(self, Self::Prepared | Self::Activated)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLaunchIntent {
    pub run_id: String,
    pub execution_epoch: usize,
    pub action: RunLaunchAction,
    pub state: RunLaunchState,
    pub repo_id: String,
    pub integration_branch: String,
    pub integration_worktree: String,
    #[serde(default)]
    pub integration_resources_owned: bool,
    pub prior_status: Option<RunStatus>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub prior_error: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub primary_cause: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub compensation_error: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntegrationMergeKind {
    Slice,
    IntegrationRepair,
}

impl IntegrationMergeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Slice => "slice",
            Self::IntegrationRepair => "integration_repair",
        }
    }

    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "slice" => Ok(Self::Slice),
            "integration_repair" => Ok(Self::IntegrationRepair),
            _ => anyhow::bail!("unknown integration merge kind {value:?}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntegrationMergeState {
    Prepared,
    Applied,
    NotStarted,
    Conflicted,
    Divergent,
}

impl IntegrationMergeState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Applied => "applied",
            Self::NotStarted => "not_started",
            Self::Conflicted => "conflicted",
            Self::Divergent => "divergent",
        }
    }

    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "prepared" => Ok(Self::Prepared),
            "applied" => Ok(Self::Applied),
            "not_started" => Ok(Self::NotStarted),
            "conflicted" => Ok(Self::Conflicted),
            "divergent" => Ok(Self::Divergent),
            _ => anyhow::bail!("unknown integration merge state {value:?}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IntegrationMergeCompletion {
    Slice {
        branch: String,
        commit_sha: String,
        attempts: usize,
    },
    IntegrationRepair {
        launch_id: i64,
        status: String,
        summary: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntegrationMergeIntent {
    pub operation_id: String,
    pub run_id: String,
    pub kind: IntegrationMergeKind,
    pub slice_id: String,
    pub attempt: usize,
    pub launch_id: Option<i64>,
    pub source_branch: String,
    pub source_commit: String,
    pub source_tree: String,
    pub expected_head: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub expected_result_tree: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resulting_head: String,
    pub state: IntegrationMergeState,
    pub completion: IntegrationMergeCompletion,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub primary_cause: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub abort_error: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicted_files: Vec<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AutonomyLevel {
    #[default]
    Off,
    Shadow,
    Promote,
    Run,
}

impl AutonomyLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Shadow => "shadow",
            Self::Promote => "promote",
            Self::Run => "run",
        }
    }

    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value.trim() {
            "" | "off" => Ok(Self::Off),
            "shadow" => Ok(Self::Shadow),
            "promote" => Ok(Self::Promote),
            "run" => Ok(Self::Run),
            other => anyhow::bail!(
                "mission envelope autonomy_level {other:?} is invalid; expected off, shadow, promote, or run"
            ),
        }
    }
}

impl std::fmt::Display for AutonomyLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct MissionEnvelope {
    pub goal: String,
    pub allowed_areas: Vec<String>,
    pub non_goals: Vec<String>,
    #[serde(default = "default_mission_verify_profile")]
    pub verify_profile: String,
    #[serde(default)]
    pub max_auto_promotions: i64,
    #[serde(default)]
    pub max_depth: i64,
    #[serde(default)]
    pub max_generated_slices: i64,
    #[serde(default)]
    pub autonomy_level: AutonomyLevel,
    pub must_ask_if: Vec<String>,
}

impl Default for MissionEnvelope {
    fn default() -> Self {
        Self {
            goal: String::new(),
            allowed_areas: Vec::new(),
            non_goals: Vec::new(),
            verify_profile: default_mission_verify_profile(),
            max_auto_promotions: 0,
            max_depth: 0,
            max_generated_slices: 0,
            autonomy_level: AutonomyLevel::Off,
            must_ask_if: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct FrontierBudgetState {
    #[serde(default)]
    pub auto_promotions_used: i64,
    #[serde(default)]
    pub generated_slices: i64,
    #[serde(default)]
    pub max_generation_reached: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FrontierClassification {
    pub tier: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reason_codes: Vec<String>,
    pub classified_at: DateTime<Utc>,
    pub envelope_hash: String,
    pub budget_snapshot: FrontierBudgetState,
    pub autonomy_level: AutonomyLevel,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(default)]
pub struct FrontierSummary {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub activity_status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary_line: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub empty_reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope_snapshot: Option<MissionEnvelope>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub autonomy_effective: String,
    pub budget_consumption: FrontierBudgetConsumption,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub generated_slice_graph: Vec<FrontierGeneratedSliceEdge>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authorizers: Vec<FrontierAuthorizerRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub proposal_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tier_reason_codes: Vec<FrontierTierReasonRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deferred_rejected_pending_fog: Vec<FrontierFogRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operator_needed_stops: Vec<FrontierOperatorStop>,
    pub candidates_seen: usize,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tier_distribution: BTreeMap<String, usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub would_have_promoted: Vec<FrontierProposalOutcome>,
    #[serde(default, skip_serializing_if = "FrontierAgreementMetric::is_empty")]
    pub agreement: FrontierAgreementMetric,
    #[serde(default, skip_serializing_if = "FrontierAgreementMetric::is_empty")]
    pub shadow_agreement_metrics: FrontierAgreementMetric,
}

impl FrontierSummary {
    pub fn is_empty(&self) -> bool {
        self.activity_status.is_empty()
            && self.candidates_seen == 0
            && self.summary_line.is_empty()
            && self.empty_reason.is_empty()
            && self.envelope_snapshot.is_none()
            && self.autonomy_effective.is_empty()
            && self.budget_consumption.is_empty()
            && self.generated_slice_graph.is_empty()
            && self.authorizers.is_empty()
            && self.proposal_ids.is_empty()
            && self.tier_reason_codes.is_empty()
            && self.deferred_rejected_pending_fog.is_empty()
            && self.operator_needed_stops.is_empty()
            && self.tier_distribution.is_empty()
            && self.would_have_promoted.is_empty()
            && self.agreement.is_empty()
            && self.shadow_agreement_metrics.is_empty()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(default)]
pub struct FrontierAgreementMetric {
    pub tier1_total: usize,
    pub accepted_unchanged: usize,
    pub accepted_modified: usize,
    pub rejected: usize,
    pub deferred: usize,
    pub pending: usize,
    pub agreement_numerator: usize,
    pub agreement_denominator: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agreement_ratio: String,
    pub agreement_percent: f64,
}

impl FrontierAgreementMetric {
    pub fn is_empty(&self) -> bool {
        self.tier1_total == 0
            && self.accepted_unchanged == 0
            && self.accepted_modified == 0
            && self.rejected == 0
            && self.deferred == 0
            && self.pending == 0
            && self.agreement_numerator == 0
            && self.agreement_denominator == 0
            && self.agreement_ratio.is_empty()
            && self.agreement_percent == 0.0
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct FrontierBudgetConsumption {
    pub auto_promotions_used: i64,
    pub max_auto_promotions: i64,
    pub generated_slices: i64,
    pub max_generated_slices: i64,
    pub max_depth: i64,
    pub max_depth_reached: u64,
    pub max_generation_reached: bool,
}

impl FrontierBudgetConsumption {
    pub fn is_empty(&self) -> bool {
        self.auto_promotions_used == 0
            && self.max_auto_promotions == 0
            && self.generated_slices == 0
            && self.max_generated_slices == 0
            && self.max_depth == 0
            && self.max_depth_reached == 0
            && !self.max_generation_reached
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct FrontierGeneratedSliceEdge {
    pub parent_slice_id: String,
    pub child_slice_id: String,
    pub origin_proposal_id: String,
    pub generation: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub authorizer: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub decision_source: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tier: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reason_codes: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub commit_sha: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub queue_before_hash: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub queue_after_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct FrontierAuthorizerRecord {
    pub proposal_id: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub decision: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub authorizer: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub generated_slice_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tier: String,
    pub applied: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct FrontierTierReasonRecord {
    pub proposal_id: String,
    pub tier: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reason_codes: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub classified_at: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub envelope_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct FrontierFogRecord {
    pub proposal_id: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source_slice_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub proposed_slice_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tier: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reason_codes: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub rationale: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub revisit_condition: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub authorizer: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decision_commands: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct FrontierOperatorStop {
    pub proposal_id: String,
    pub stop_kind: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source_slice_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub proposed_slice_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resolution: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub rationale: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reason_codes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decision_commands: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct FrontierProposalOutcome {
    pub proposal_id: String,
    pub tier: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reason_codes: Vec<String>,
    pub operator_outcome: String,
    pub classified_at: String,
    pub envelope_hash: String,
    pub annotation: String,
}

pub fn frontier_classification_annotation(classification: &FrontierClassification) -> String {
    let tier = frontier_tier_label(&classification.tier);
    let reasons = if classification.reason_codes.is_empty() {
        "no_reason_codes".to_string()
    } else {
        classification.reason_codes.join(",")
    };
    let outcome = if frontier_classification_would_auto_promote(classification) {
        "would auto-promote"
    } else {
        match classification.tier.as_str() {
            "tier_0" => "would attest inline",
            "tier_1" => "would auto-promote",
            "tier_2" => "would queue pending",
            "tier_3" => "would ask operator",
            "stop" => "would stop frontier",
            _ => "would require review",
        }
    };
    let prefix = match classification.autonomy_level {
        AutonomyLevel::Shadow => "shadow".to_string(),
        AutonomyLevel::Promote => "promote".to_string(),
        AutonomyLevel::Run => "run".to_string(),
        AutonomyLevel::Off => "off".to_string(),
    };
    format!("{prefix}: {outcome} ({tier}: {reasons})")
}

pub fn frontier_classification_would_auto_promote(classification: &FrontierClassification) -> bool {
    if classification.tier == "tier_1" {
        return true;
    }
    let reasons = &classification.reason_codes;
    let has = |code: &str| reasons.iter().any(|reason| reason == code);
    let required = [
        "inside_allowed_areas",
        "acceptance_present",
        "verify_present",
        "within_budget",
        "within_depth",
        "not_duplicate",
        "add_followup_slice_only",
    ];
    let disqualifying = [
        "frontier_disabled",
        "area_outside_envelope",
        "area_ambiguous",
        "non_goal_overlap",
        "candidate_changes_dependencies",
        "candidate_changes_acceptance",
        "candidate_changes_verify_profile",
        "candidate_changes_policy_or_schema",
        "candidate_hits_must_ask_if",
        "envelope_must_ask_hit",
        "operator_only_change_kind",
        "duplicate_rejected_or_deferred_proposal",
        "classification_ambiguous",
        "frontier_budget_exhausted",
        "frontier_depth_exhausted",
        "no_frontier",
        "cancel_requested",
        "replan_apply_incomplete",
        "candidate_missing_acceptance",
        "candidate_missing_verify",
        "duplicate_open_slice",
        "duplicate_closed_slice",
        "duplicate_pending_proposal",
        "proposal_needs_operator_context",
    ];
    has("shadow_observation_only")
        && required.iter().all(|code| has(code))
        && !disqualifying.iter().any(|code| has(code))
}

fn frontier_tier_label(tier: &str) -> &'static str {
    match tier {
        "tier_0" => "Tier 0",
        "tier_1" => "Tier 1",
        "tier_2" => "Tier 2",
        "tier_3" => "Tier 3",
        "stop" => "Stop",
        _ => "Unknown tier",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct OriginNotificationTarget {
    pub schema_version: u64,
    pub target: String,
    pub target_kind: String,
    pub delivery_adapter: String,
    pub delivery_surface: String,
    pub source: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct TerminalNotificationRecord {
    pub schema_version: u64,
    pub run_id: String,
    pub terminal_status: String,
    pub transition_key: String,
    pub delivery_status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub origin_target: String,
    pub delivery_adapter: String,
    pub delivery_surface: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    pub payload: serde_json::Value,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct AttentionNotificationRecord {
    pub schema_version: u64,
    pub run_id: String,
    pub attention_key: String,
    pub attention_kind: String,
    pub delivery_status: String,
    pub send_status: String,
    pub focus_status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub question_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub slice_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub proposal_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub origin_target: String,
    pub delivery_adapter: String,
    pub delivery_surface: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    pub payload: serde_json::Value,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct WorkerProfileEvidence {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_profile: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_provider: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_reasoning: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_mode: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub profile_summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub launch_summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub worker_evidence_kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub worker_evidence_label: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_attribution: BTreeMap<String, String>,
}

impl WorkerProfileEvidence {
    pub fn is_empty(&self) -> bool {
        self.agent.is_empty()
            && self.agent_profile.is_empty()
            && self.agent_provider.is_empty()
            && self.agent_model.is_empty()
            && self.agent_reasoning.is_empty()
            && self.agent_mode.is_empty()
            && self.profile_summary.is_empty()
            && self.launch_summary.is_empty()
            && self.worker_evidence_kind.is_empty()
            && self.worker_evidence_label.is_empty()
            && self.source_attribution.is_empty()
    }

    pub fn from_json_surface(value: &serde_json::Value) -> Option<Self> {
        if let Some(worker_profile) = value.get("worker_profile")
            && let Ok(profile) = serde_json::from_value::<Self>(worker_profile.clone())
            && !profile.is_empty()
        {
            return Some(profile);
        }
        let mut profile = Self {
            agent: json_string(value, "agent"),
            agent_profile: json_string(value, "agent_profile"),
            agent_provider: json_string(value, "agent_provider"),
            agent_model: json_string(value, "agent_model"),
            agent_reasoning: json_string(value, "agent_reasoning"),
            agent_mode: json_string(value, "agent_mode"),
            profile_summary: json_string(value, "profile_summary"),
            launch_summary: json_string(value, "launch_summary"),
            worker_evidence_kind: json_string(value, "worker_evidence_kind"),
            worker_evidence_label: json_string(value, "worker_evidence_label"),
            source_attribution: BTreeMap::new(),
        };
        if let Some(source) = value.get("profile_source_attribution")
            && let Ok(map) = serde_json::from_value::<BTreeMap<String, String>>(source.clone())
        {
            profile.source_attribution = map;
        }
        (!profile.is_empty()).then_some(profile)
    }
}

fn json_string(value: &serde_json::Value, key: &str) -> String {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Handoff {
    pub run_id: String,
    pub role: String,
    pub repo_path: String,
    pub worktree_path: String,
    pub branch: String,
    pub slice: Slice,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub dependency_summary: std::collections::BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "WorkerProfileEvidence::is_empty")]
    pub worker_profile: WorkerProfileEvidence,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mission_envelope: Option<MissionEnvelope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier_budget: Option<FrontierBudgetState>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_profile: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_provider: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_reasoning: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_mode: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub profile_summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub launch_summary: String,
    pub output_path: String,
    pub contract: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct FollowupSliceDraft {
    pub id: String,
    pub title: String,
    pub goal: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub areas: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub acceptance: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verify: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub verify_profile: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub must_ask_if: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub rationale: String,
}

impl FollowupSliceDraft {
    pub fn to_slice(&self) -> Slice {
        Slice {
            id: self.id.clone(),
            title: self.title.clone(),
            goal: self.goal.clone(),
            github_issue: String::new(),
            provenance: None,
            status: default_slice_status(),
            closed_by_run: String::new(),
            closed_at: String::new(),
            depends_on: self.depends_on.clone(),
            areas: self.areas.clone(),
            acceptance: self.acceptance.clone(),
            must_ask_if: self.must_ask_if.clone(),
            verify_profile: self.verify_profile.clone(),
            verify: self.verify.clone(),
            verify_timeout_seconds: 0,
        }
    }
}

/// Strict worker/repair wire projection for acceptance evidence. The persisted
/// domain type remains backward-compatible with legacy string evidence; new Pi
/// envelopes must use the versioned object shape.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct AcceptanceEvidenceWire {
    pub criterion: String,
    pub status: String,
    pub evidence: String,
}

impl From<AcceptanceEvidenceWire> for AcceptanceEvidence {
    fn from(value: AcceptanceEvidenceWire) -> Self {
        Self {
            criterion: value.criterion,
            status: value.status,
            evidence: value.evidence,
        }
    }
}

fn deserialize_present_non_null<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FindingWire {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    pub severity: String,
    pub action: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub file: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_non_null"
    )]
    pub line: Option<i64>,
    pub description: String,
}

impl From<FindingWire> for Finding {
    fn from(value: FindingWire) -> Self {
        Self {
            id: value.id,
            severity: value.severity,
            action: value.action,
            file: value.file,
            line: value.line.unwrap_or_default(),
            description: value.description,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct FindingDispositionWire {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub finding_id: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_non_null"
    )]
    pub finding_index: Option<usize>,
    pub disposition: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub replan_proposal_id: String,
    pub rationale: String,
}

impl From<FindingDispositionWire> for FindingDisposition {
    fn from(value: FindingDispositionWire) -> Self {
        Self {
            finding_id: value.finding_id,
            finding_index: value.finding_index.unwrap_or_default(),
            disposition: value.disposition,
            replan_proposal_id: value.replan_proposal_id,
            rationale: value.rationale,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct FollowupSliceDraftWire {
    pub id: String,
    pub title: String,
    pub goal: String,
    pub areas: Vec<String>,
    pub acceptance: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verify: Vec<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present_non_null"
    )]
    pub verify_profile: Option<String>,
    pub depends_on: Vec<String>,
    pub must_ask_if: Vec<String>,
    pub rationale: String,
}

impl From<FollowupSliceDraftWire> for FollowupSliceDraft {
    fn from(value: FollowupSliceDraftWire) -> Self {
        Self {
            id: value.id,
            title: value.title,
            goal: value.goal,
            areas: value.areas,
            acceptance: value.acceptance,
            verify: value.verify,
            verify_profile: value.verify_profile.unwrap_or_default(),
            depends_on: value.depends_on,
            must_ask_if: value.must_ask_if,
            rationale: value.rationale,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct WorkerResultWire {
    pub status: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub commit_sha: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub commit_message: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub public_interfaces_changed: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tests_run: Vec<String>,
    pub acceptance_status: Vec<AcceptanceEvidenceWire>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub findings: Vec<FindingWire>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub finding_dispositions: Vec<FindingDispositionWire>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub candidate_followup_slices: Vec<FollowupSliceDraftWire>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assumptions: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct WorkerResultAuthority {
    pub slice_id: String,
    pub attempt: usize,
    pub launch_id: i64,
}

impl WorkerResultWire {
    pub fn into_domain(self, authority: WorkerResultAuthority) -> WorkerResult {
        WorkerResult {
            slice_id: authority.slice_id,
            attempt: authority.attempt,
            launch_id: authority.launch_id,
            status: self.status,
            summary: self.summary,
            commit_sha: self.commit_sha,
            commit_message: self.commit_message,
            changed_files: self.changed_files,
            public_interfaces_changed: self.public_interfaces_changed,
            tests_run: self.tests_run,
            acceptance_status: self.acceptance_status.into_iter().map(Into::into).collect(),
            findings: self.findings.into_iter().map(Into::into).collect(),
            finding_dispositions: self
                .finding_dispositions
                .into_iter()
                .map(Into::into)
                .collect(),
            candidate_followup_slices: self
                .candidate_followup_slices
                .into_iter()
                .map(Into::into)
                .collect(),
            assumptions: self.assumptions,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkerResult {
    pub slice_id: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub attempt: usize,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub launch_id: i64,
    pub status: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub commit_sha: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub commit_message: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub public_interfaces_changed: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tests_run: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub acceptance_status: Vec<AcceptanceEvidence>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub findings: Vec<Finding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub finding_dispositions: Vec<FindingDisposition>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub candidate_followup_slices: Vec<FollowupSliceDraft>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assumptions: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckResult {
    pub slice_id: String,
    pub status: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tests_run: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verification_commands: Vec<GateCommandResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub findings: Vec<Finding>,
    pub attempt: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub worker_head: String,
    #[serde(rename = "worktree_clean")]
    pub worktree_ok: bool,
    pub commit_found: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub verification_cancelled: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub failure_kind: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct AcceptanceEvidence {
    pub criterion: String,
    pub status: String,
    pub evidence: String,
}

impl<'de> Deserialize<'de> for AcceptanceEvidence {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        if let Some(text) = value.as_str() {
            return Ok(Self {
                criterion: text.to_string(),
                status: "satisfied".to_string(),
                evidence: text.to_string(),
            });
        }
        #[derive(Deserialize)]
        struct StructuredAcceptanceEvidence {
            criterion: String,
            status: String,
            evidence: String,
        }
        let structured =
            StructuredAcceptanceEvidence::deserialize(value).map_err(serde::de::Error::custom)?;
        Ok(Self {
            criterion: structured.criterion,
            status: structured.status,
            evidence: structured.evidence,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RepairResultWire {
    pub status: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub commit_sha: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tests_run: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub findings: Vec<FindingWire>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub finding_dispositions: Vec<FindingDispositionWire>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub candidate_followup_slices: Vec<FollowupSliceDraftWire>,
}

#[derive(Debug, Clone)]
pub struct RepairResultAuthority {
    pub trigger: String,
    pub attempt: usize,
    pub launch_id: i64,
}

impl RepairResultWire {
    pub fn into_domain(self, authority: RepairResultAuthority) -> RepairResult {
        RepairResult {
            status: self.status,
            summary: self.summary,
            trigger: authority.trigger,
            attempts: authority.attempt,
            launch_id: authority.launch_id,
            commit_sha: self.commit_sha,
            changed_files: self.changed_files,
            tests_run: self.tests_run,
            findings: self.findings.into_iter().map(Into::into).collect(),
            finding_dispositions: self
                .finding_dispositions
                .into_iter()
                .map(Into::into)
                .collect(),
            candidate_followup_slices: self
                .candidate_followup_slices
                .into_iter()
                .map(Into::into)
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RepairResult {
    pub status: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub trigger: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub attempts: usize,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub launch_id: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub commit_sha: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changed_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tests_run: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub findings: Vec<Finding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub finding_dispositions: Vec<FindingDisposition>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub candidate_followup_slices: Vec<FollowupSliceDraft>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct GitPathChangeEvidence {
    pub status: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub path_bytes_hex: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct GitWorktreeSnapshotEvidence {
    pub digest: String,
    pub repository_id: String,
    pub worktree_id: String,
    pub head_sha: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub head_attachment: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub index_digest: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tracked_filesystem_digest: String,
    #[serde(default)]
    pub staged: Vec<GitPathChangeEvidence>,
    #[serde(default)]
    pub unstaged: Vec<GitPathChangeEvidence>,
    #[serde(default)]
    pub untracked_path_bytes_hex: Vec<String>,
    #[serde(default)]
    pub nonignored_empty_directory_path_bytes_hex: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct VerificationWorkspaceEvidence {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<GitWorktreeSnapshotEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<GitWorktreeSnapshotEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored: Option<GitWorktreeSnapshotEvidence>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub after_capture_error: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub restoration_error: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub evidence_error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct ExecutableProvenance {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub entrypoint_token: String,
    /// Path selected by explicit path or PATH lookup. This retains the lexical
    /// `/snap/bin` boundary even when the entrypoint itself is a symlink.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resolved_path: String,
    /// Canonical symlink target when resolution succeeds.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub canonical_path: String,
    /// Unix execute-bit observation for the resolved entrypoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_executable: Option<bool>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub coverage: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub supervisor: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GateCommandResult {
    pub command: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub output: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cwd: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub dedupe_key: String,
    #[serde(default, skip_serializing_if = "is_zero_u128")]
    pub duration_ms: u128,
    #[serde(default, skip_serializing_if = "is_false")]
    pub cache_hit: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub skip_reason: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub failure_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executable: Option<ExecutableProvenance>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub output_total_bytes: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub output_retained_bytes: usize,
    #[serde(default, skip_serializing_if = "is_false")]
    pub output_truncated: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub output_spill_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_workspace: Option<VerificationWorkspaceEvidence>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GateResult {
    pub status: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub verification_cancelled: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub failure_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_workspace: Option<VerificationWorkspaceEvidence>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commands: Vec<GateCommandResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub findings: Vec<Finding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_workspace: Option<GitWorktreeSnapshotEvidence>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub publication_identity: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PhaseDuration {
    pub phase: String,
    pub duration_ms: u128,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct AgentCallEconomics {
    pub phase: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub slice_id: String,
    pub attempt: usize,
    pub kind: String,
    pub runner: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_profile: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_provider: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_reasoning: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub agent_mode: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub profile_summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub launch_summary: String,
    pub status: String,
    pub duration_ms: u128,
    #[serde(default, skip_serializing_if = "is_zero_u128")]
    pub operator_pause_ms: u128,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub input_tokens: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub output_tokens: usize,
}

impl AgentCallEconomics {
    pub fn worker_evidence_kind(&self) -> &'static str {
        agent_call_worker_evidence_kind(&self.runner)
    }

    pub fn worker_evidence_label(&self) -> &'static str {
        agent_call_worker_evidence_label(&self.runner)
    }
}

impl Serialize for AgentCallEconomics {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let mut field_count = 8;
        for value in [
            &self.slice_id,
            &self.agent_profile,
            &self.agent_provider,
            &self.agent_model,
            &self.agent_reasoning,
            &self.agent_mode,
            &self.profile_summary,
            &self.launch_summary,
            &self.error,
        ] {
            if !value.is_empty() {
                field_count += 1;
            }
        }
        if self.operator_pause_ms != 0 {
            field_count += 1;
        }
        if self.input_tokens != 0 {
            field_count += 1;
        }
        if self.output_tokens != 0 {
            field_count += 1;
        }

        let mut state = serializer.serialize_struct("AgentCallEconomics", field_count)?;
        state.serialize_field("phase", &self.phase)?;
        if !self.slice_id.is_empty() {
            state.serialize_field("slice_id", &self.slice_id)?;
        }
        state.serialize_field("attempt", &self.attempt)?;
        state.serialize_field("kind", &self.kind)?;
        state.serialize_field("runner", &self.runner)?;
        state.serialize_field("worker_evidence_kind", self.worker_evidence_kind())?;
        state.serialize_field("worker_evidence_label", self.worker_evidence_label())?;
        if !self.agent_profile.is_empty() {
            state.serialize_field("agent_profile", &self.agent_profile)?;
        }
        if !self.agent_provider.is_empty() {
            state.serialize_field("agent_provider", &self.agent_provider)?;
        }
        if !self.agent_model.is_empty() {
            state.serialize_field("agent_model", &self.agent_model)?;
        }
        if !self.agent_reasoning.is_empty() {
            state.serialize_field("agent_reasoning", &self.agent_reasoning)?;
        }
        if !self.agent_mode.is_empty() {
            state.serialize_field("agent_mode", &self.agent_mode)?;
        }
        if !self.profile_summary.is_empty() {
            state.serialize_field("profile_summary", &self.profile_summary)?;
        }
        if !self.launch_summary.is_empty() {
            state.serialize_field("launch_summary", &self.launch_summary)?;
        }
        state.serialize_field("status", &self.status)?;
        state.serialize_field("duration_ms", &self.duration_ms)?;
        if self.operator_pause_ms != 0 {
            state.serialize_field("operator_pause_ms", &self.operator_pause_ms)?;
        }
        if !self.error.is_empty() {
            state.serialize_field("error", &self.error)?;
        }
        if self.input_tokens != 0 {
            state.serialize_field("input_tokens", &self.input_tokens)?;
        }
        if self.output_tokens != 0 {
            state.serialize_field("output_tokens", &self.output_tokens)?;
        }
        state.end()
    }
}

fn agent_call_worker_evidence_kind(runner: &str) -> &'static str {
    if runner.eq_ignore_ascii_case("fake") {
        "deterministic_test_double_not_real_pi_worker_evidence"
    } else {
        "real_pi_worker"
    }
}

fn agent_call_worker_evidence_label(runner: &str) -> &'static str {
    if runner.eq_ignore_ascii_case("fake") {
        "deterministic test-double evidence; not real Pi worker implementation evidence"
    } else {
        "real Pi worker implementation evidence"
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CommandExecutionEconomics {
    pub phase: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub slice_id: String,
    pub attempt: usize,
    pub command: String,
    pub cwd: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    pub duration_ms: u128,
    pub dedupe_key: String,
    pub tree_sha: String,
    pub cache_key: String,
    pub cache_hit: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub skip_reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DuplicateCommandEconomics {
    pub dedupe_key: String,
    pub command: String,
    pub executions: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RunEconomics {
    pub repair_policy: String,
    pub gate_fail_fast: bool,
    pub worker_max_attempts: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub worker_envelope_max_attempts: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub slice_repair_max_attempts: usize,
    pub repair_max_attempts: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub verification_resume_max_attempts: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub implementation_attempts: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub worker_envelope_attempts: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub slice_repair_attempts: usize,
    pub repair_attempts: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub transport_attempts: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub operator_blocks: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub verification_resume_attempts: usize,
    pub agent_call_count: usize,
    pub command_execution_count: usize,
    pub duplicate_command_count: usize,
    pub cache_hits: usize,
    pub cache_misses: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub worker_observation_event_count: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub worker_observation_bytes: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub worker_observation_state_write_count: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub supervisor_poll_count: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub economics_checkpoint_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agent_calls: Vec<AgentCallEconomics>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub phase_durations: BTreeMap<String, PhaseDuration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub command_executions: Vec<CommandExecutionEconomics>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub duplicate_commands: Vec<DuplicateCommandEconomics>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sla_violations: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorkflowExitStates {
    pub run: String,
    pub handoff: String,
    pub evidence: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slices: Vec<SliceExitState>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SliceExitState {
    pub slice_id: String,
    pub worker: String,
    pub daemon: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EvidenceAttestation {
    pub status: String,
    pub attester: String,
    pub worker_self_approved: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub basis: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImplementationSummary {
    pub run_id: String,
    pub repo_path: String,
    pub integration_branch: String,
    pub base_sha: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub final_sha: String,
    #[serde(default, skip_serializing_if = "WorkerProfileEvidence::is_empty")]
    pub worker_profile: WorkerProfileEvidence,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mission_envelope: Option<MissionEnvelope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier_budget: Option<FrontierBudgetState>,
    pub completed_slices: Vec<WorkerResult>,
    pub checks: Vec<CheckResult>,
    pub integration_repair: RepairResult,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_repair_integration_gate: Option<GateResult>,
    pub integration_gate: GateResult,
    #[serde(default)]
    pub exit_states: WorkflowExitStates,
    #[serde(default)]
    pub evidence_attestation: EvidenceAttestation,
    #[serde(default)]
    pub economics: RunEconomics,
    #[serde(default)]
    pub plan_revisions: PlanRevisions,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worker_questions: Vec<WorkerQuestion>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worker_attempts: Vec<WorkerAttemptLedger>,
    pub created_at: DateTime<Utc>,
}

/// Immutable, daemon-owned evidence for one worker-process allocation. `launch_id`
/// is the stable identity; retry, repair, envelope, and resume dimensions are
/// recorded separately and must never be used as an identity substitute.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerAttemptLedger {
    pub run_id: String,
    pub slice_id: String,
    pub launch_id: i64,
    pub launch_ordinal: usize,
    pub execution_epoch: usize,
    pub worker_retry_ordinal: usize,
    pub repair_ordinal: usize,
    pub envelope_retry_ordinal: usize,
    pub kind: String,
    pub state: String,
    pub branch: String,
    pub worktree: String,
    pub output_stem: String,
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launched_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub failure_cause: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub result_contract_source: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub result_contract_schema_version: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub result_contract_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity: Option<WorkerAttemptProgress>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SliceRun {
    pub run_id: String,
    pub slice_id: String,
    pub status: SliceStatus,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub branch: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub commit_sha: String,
    pub attempts: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub id: i64,
    pub run_id: String,
    #[serde(rename = "type")]
    pub typ: String,
    pub payload: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunProgress {
    pub run_id: String,
    pub phase: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub slice_id: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub attempt: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub output_tail: String,
    pub phase_started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<WorkerAttemptProgress>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub parallel_layer: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parallel_slices: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerAttemptProgress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_id: Option<i64>,
    pub attempt_started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_observed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_event_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_semantic_progress_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub last_semantic_progress_summary: String,
    #[serde(default)]
    pub attempt_timeout_seconds: u64,
    #[serde(default)]
    pub no_output_warning_seconds: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunIncident {
    pub severity: String,
    pub kind: String,
    pub message: String,
    pub event_id: i64,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FailureCauseState {
    Active,
    Resolved,
    #[default]
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FailureCauseRole {
    Primary,
    Secondary,
    #[default]
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct WorkflowFailureCause {
    pub state: FailureCauseState,
    pub role: FailureCauseRole,
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub phase: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub resolution_owner: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub event_id: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TerminalReason {
    pub kind: String,
    pub resolution_owner: String,
    pub retryable: bool,
    pub operator_action_required: bool,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence_links: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub remediation: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub disposition: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operator_commands: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_cause: Option<WorkflowFailureCause>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resolved_causes: Vec<WorkflowFailureCause>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secondary_causes: Vec<WorkflowFailureCause>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct StatusLifecycleProjection {
    /// Stable daemon-owned lifecycle state. Unknown future values remain
    /// paintable because clients make control decisions from the booleans.
    pub state: String,
    pub terminal: bool,
    pub successful: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct StatusWorkerActivityProjection {
    pub state: String,
    pub active: bool,
    pub phase: String,
    pub slice_id: String,
    pub attempt: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_id: Option<i64>,
    pub command: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct StatusPhaseProjection {
    pub state: String,
    pub active: bool,
    pub summary: String,
    pub command: String,
    pub output_tail: String,
    pub finding_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct StatusAttentionItem {
    pub id: String,
    pub kind: String,
    pub priority: u32,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub action_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct StatusAction {
    pub id: String,
    pub kind: String,
    pub label: String,
    pub command: String,
    pub priority: u32,
    pub run_id: String,
    pub target_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusFeed {
    pub feed_version: u64,
    pub summary_line: String,
    #[serde(default)]
    pub lifecycle: StatusLifecycleProjection,
    #[serde(default)]
    pub worker_activity: StatusWorkerActivityProjection,
    #[serde(default)]
    pub gate: StatusPhaseProjection,
    #[serde(default)]
    pub repair: StatusPhaseProjection,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_reason: Option<TerminalReason>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<StatusAction>,
    /// Compatibility projection for older painters. New clients paint actions
    /// and never derive commands from questions, replans, events, or status.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operator_commands: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attention_items: Vec<StatusAttentionItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attention: Vec<StatusFeedLine>,
    pub blocks: Vec<StatusFeedBlock>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusFeedBlockKind {
    Lifecycle,
    Mission,
    WorkerActivity,
    Attention,
    Gate,
    Repair,
    Economics,
    Commands,
    #[default]
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusFeedBlock {
    #[serde(default)]
    pub kind: StatusFeedBlockKind,
    pub label: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub meta: String,
    pub lines: Vec<StatusFeedLine>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusFeedLine {
    pub text: String,
    #[serde(default = "default_status_feed_role")]
    pub role: StatusFeedRole,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusFeedRole {
    Heading,
    Info,
    Dim,
    Success,
    Warning,
    Error,
    Attention,
    #[serde(other)]
    Unknown,
}

fn default_status_feed_role() -> StatusFeedRole {
    StatusFeedRole::Info
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerQuestionRecommendation {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub recommended_answer: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub rationale: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub bounded_within_current_slice_or_mission_authority: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub reversible: bool,
}

impl WorkerQuestionRecommendation {
    pub fn is_eligible(&self, options: &[String]) -> bool {
        !self.recommended_answer.is_empty()
            && !self.rationale.trim().is_empty()
            && self.bounded_within_current_slice_or_mission_authority
            && self.reversible
            && options
                .iter()
                .filter(|option| {
                    !option.trim().is_empty() && option.as_str() == self.recommended_answer
                })
                .count()
                == 1
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerQuestionAnswerSource {
    Operator,
    LlmRecommendationTimeout,
}

impl WorkerQuestionAnswerSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::LlmRecommendationTimeout => "llm_recommendation_timeout",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "operator" => Some(Self::Operator),
            "llm_recommendation_timeout" => Some(Self::LlmRecommendationTimeout),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerQuestion {
    pub id: String,
    pub run_id: String,
    pub slice_id: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub attempt: usize,
    /// Immutable daemon launch identity when the question came from a ledger-backed attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_id: Option<i64>,
    pub question: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub timeout_seconds: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub recommended_answer: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub recommendation_rationale: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub bounded_within_current_slice_or_mission_authority: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub reversible: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub fallback_eligible: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<DateTime<Utc>>,
    pub state: String,
    pub asked_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub answer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_source: Option<WorkerQuestionAnswerSource>,
}

impl WorkerQuestion {
    pub fn recommendation(&self) -> WorkerQuestionRecommendation {
        WorkerQuestionRecommendation {
            recommended_answer: self.recommended_answer.clone(),
            rationale: self.recommendation_rationale.clone(),
            bounded_within_current_slice_or_mission_authority: self
                .bounded_within_current_slice_or_mission_authority,
            reversible: self.reversible,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionCommandOutcome {
    Applied,
    AlreadyAppliedIdempotently,
    Conflict,
    StaleToken,
    NotFound,
}

impl DecisionCommandOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::AlreadyAppliedIdempotently => "already_applied_idempotently",
            Self::Conflict => "conflict",
            Self::StaleToken => "stale_token",
            Self::NotFound => "not_found",
        }
    }

    pub fn command_succeeded(self) -> bool {
        matches!(self, Self::Applied | Self::AlreadyAppliedIdempotently)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplanProposalState {
    Pending,
    Accepted,
    Rejected,
    Deferred,
    Superseded,
}

impl ReplanProposalState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Accepted => "accepted",
            Self::Rejected => "rejected",
            Self::Deferred => "deferred",
            Self::Superseded => "superseded",
        }
    }

    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "pending" => Ok(Self::Pending),
            "accepted" => Ok(Self::Accepted),
            "rejected" => Ok(Self::Rejected),
            "deferred" => Ok(Self::Deferred),
            "superseded" => Ok(Self::Superseded),
            _ => anyhow::bail!("unknown replan proposal state {value:?}"),
        }
    }
}

impl std::fmt::Display for ReplanProposalState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ReplanProposalSource {
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub slice_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub phase: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub attempt: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ReplanEvidenceLink {
    pub kind: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub event_id: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary: String,
}

#[derive(Debug, Clone, Default)]
pub struct ReplanProposedChange {
    pub kind: String,
    pub target: String,
    pub summary: String,
    pub followup_slice_draft: Option<FollowupSliceDraft>,
}

const FOLLOWUP_DRAFT_MARKER: &str = "\u{001e}khazad_followup_slice_draft:";

impl ReplanProposedChange {
    pub fn with_followup_slice_draft(
        kind: String,
        target: String,
        summary: String,
        draft: FollowupSliceDraft,
    ) -> Self {
        Self {
            kind,
            target,
            summary,
            followup_slice_draft: Some(draft),
        }
    }

    pub fn summary_text(&self) -> String {
        self.summary.clone()
    }

    pub fn followup_slice_draft(&self) -> Option<FollowupSliceDraft> {
        self.followup_slice_draft.clone()
    }
}

impl Serialize for ReplanProposedChange {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = serializer.serialize_struct("ReplanProposedChange", 4)?;
        state.serialize_field("kind", &self.kind)?;
        if !self.target.is_empty() {
            state.serialize_field("target", &self.target)?;
        }
        state.serialize_field("summary", &self.summary)?;
        if let Some(followup_slice_draft) = &self.followup_slice_draft {
            state.serialize_field("followup_slice_draft", followup_slice_draft)?;
        }
        state.end()
    }
}

impl<'de> Deserialize<'de> for ReplanProposedChange {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct ReplanProposedChangeWire {
            kind: String,
            #[serde(default)]
            target: String,
            summary: String,
            #[serde(default)]
            followup_slice_draft: Option<FollowupSliceDraft>,
        }

        let wire = ReplanProposedChangeWire::deserialize(deserializer)?;
        let (summary, legacy_draft) = split_replan_change_summary(&wire.summary);
        Ok(Self {
            kind: wire.kind,
            target: wire.target,
            summary: summary.to_string(),
            followup_slice_draft: wire.followup_slice_draft.or(legacy_draft),
        })
    }
}

fn split_replan_change_summary(value: &str) -> (&str, Option<FollowupSliceDraft>) {
    if let Some((summary, payload)) = value.split_once(FOLLOWUP_DRAFT_MARKER) {
        (summary, serde_json::from_str(payload).ok())
    } else {
        (value, None)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplanDecision {
    pub decision: String,
    pub rationale: String,
    pub authorizer: String,
    pub source: String,
    pub decided_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub frontier_tier: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub frontier_reason_codes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier_budget_before: Option<FrontierBudgetState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier_budget_after: Option<FrontierBudgetState>,
    pub applied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub apply_status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub apply_reason: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub generated_slice_id: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub generated_slice_generation: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub generated_slice_commit: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub apply_before_checkpoint_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub apply_after_checkpoint_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queue_before: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queue_after: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub queue_before_hash: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub queue_after_hash: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub replacement_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub revisit_condition: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplanProposal {
    pub id: String,
    pub run_id: String,
    pub state: ReplanProposalState,
    pub source: ReplanProposalSource,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trigger_finding_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<ReplanEvidenceLink>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub proposed_changes: Vec<ReplanProposedChange>,
    pub risk: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_decision: Option<ReplanDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier_classification: Option<FrontierClassification>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decision_commands: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ReplanStatus {
    pub pending_attention_reason: String,
    pub pending: Vec<ReplanProposal>,
    pub history: Vec<ReplanProposal>,
    pub auto_approvable: Vec<ReplanProposal>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct PlanRevisions {
    pub source_of_truth: String,
    pub queue_summary: String,
    pub unresolved_pending_blocks_handoff: bool,
    #[serde(default, skip_serializing_if = "FrontierSummary::is_empty")]
    pub frontier: FrontierSummary,
    pub pending: Vec<PlanRevisionRecord>,
    pub accepted: Vec<PlanRevisionRecord>,
    pub rejected: Vec<PlanRevisionRecord>,
    pub deferred: Vec<PlanRevisionRecord>,
    pub superseded: Vec<PlanRevisionRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanRevisionRecord {
    pub proposal_id: String,
    pub state: String,
    pub source: ReplanProposalSource,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trigger_finding_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<ReplanEvidenceLink>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub proposed_changes: Vec<ReplanProposedChange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authorized_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub action_class: String,
    pub risk: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier_classification: Option<FrontierClassification>,
    pub before_queue_or_slice_summary: String,
    pub after_queue_or_slice_summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decision_commands: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<PlanRevisionDecisionSummary>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanRevisionDecisionSummary {
    pub decision: String,
    pub rationale: String,
    pub authorizer: String,
    pub source: String,
    pub decided_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub frontier_tier: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub frontier_reason_codes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier_budget_before: Option<FrontierBudgetState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier_budget_after: Option<FrontierBudgetState>,
    pub applied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_at: Option<DateTime<Utc>>,
    pub applied_at_checkpoint: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub apply_status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub apply_reason: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub generated_slice_id: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub generated_slice_generation: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub generated_slice_commit: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub apply_before_checkpoint_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub apply_after_checkpoint_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queue_before: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queue_after: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub queue_before_hash: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub queue_after_hash: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub replacement_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub revisit_condition: String,
}

pub fn replan_decision_commands(run_id: &str, proposal_id: &str) -> Vec<String> {
    vec![
        format!("khazad-doom replan accept {run_id} {proposal_id} --reason <reason>"),
        format!("khazad-doom replan reject {run_id} {proposal_id} --reason <reason>"),
        format!(
            "khazad-doom replan defer {run_id} {proposal_id} --until <condition> --reason <reason>"
        ),
        format!(
            "khazad-doom replan supersede {run_id} {proposal_id} <replacement-proposal> --reason <reason>"
        ),
    ]
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct GeneratedSliceRecord {
    pub slice_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent_slice_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub origin_proposal_id: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub generation: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub commit_sha: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct StatusSnapshotRevision {
    pub sqlite_data_version: i64,
    pub max_event_id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_updated_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub captured_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct StatusSourceMetadata {
    pub source: String,
    /// `fresh`, `stale`, and `unavailable` are stable values; unknown future
    /// values remain ordinary data for tolerant painters.
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexed_event_id: Option<i64>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub content_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct StatusSnapshotMetadata {
    pub revision: StatusSnapshotRevision,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<StatusSourceMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(default)]
pub struct StatusTerminalizationProjection {
    pub state: String,
    pub target_status: String,
    pub summary_written: bool,
    pub committed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunDetails {
    pub run: Run,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub selected_slice_ids: Vec<String>,
    #[serde(default)]
    pub snapshot: StatusSnapshotMetadata,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub launch_intents: Vec<RunLaunchIntent>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub integration_merge_intents: Vec<IntegrationMergeIntent>,
    #[serde(default)]
    pub terminalization: StatusTerminalizationProjection,
    #[serde(default, skip_serializing_if = "WorkerProfileEvidence::is_empty")]
    pub worker_profile: WorkerProfileEvidence,
    pub slice_runs: Vec<SliceRun>,
    /// Daemon-owned immutable worker-launch history. Entries with `kind` set to
    /// `legacy-slice-run` synthesize missing persisted legacy retry ordinals
    /// without replacing newer ledger rows.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worker_attempts: Vec<WorkerAttemptLedger>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub generated_slices: Vec<GeneratedSliceRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<RunProgress>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incidents: Vec<RunIncident>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub questions: Vec<WorkerQuestion>,
    #[serde(default)]
    pub replan: ReplanStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mission_envelope: Option<MissionEnvelope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier_budget: Option<FrontierBudgetState>,
    #[serde(default, skip_serializing_if = "FrontierSummary::is_empty")]
    pub frontier: FrontierSummary,
    pub events: Vec<Event>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub economics: Option<RunEconomics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_terminal_reason: Option<TerminalReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feed: Option<StatusFeed>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SliceSummary {
    pub id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "is_open_status")]
    pub status: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub areas: Vec<String>,
    pub acceptance_count: usize,
    pub verify_count: usize,
}

impl From<&Slice> for SliceSummary {
    fn from(slice: &Slice) -> Self {
        Self {
            id: slice.id.clone(),
            title: slice.title.clone(),
            status: slice.status.clone(),
            depends_on: slice.depends_on.clone(),
            areas: slice.areas.clone(),
            acceptance_count: slice.acceptance.len(),
            verify_count: slice.verify.len(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SliceValidationIssue {
    pub severity: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub file: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub slice_id: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SliceValidationReport {
    pub valid: bool,
    pub slices: Vec<SliceSummary>,
    pub issues: Vec<SliceValidationIssue>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BranchHandoff {
    pub run_id: String,
    pub repo_path: String,
    pub status: RunStatus,
    pub integration_branch: String,
    pub base_branch: String,
    pub base_sha: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub final_sha: String,
    #[serde(default, skip_serializing_if = "WorkerProfileEvidence::is_empty")]
    pub worker_profile: WorkerProfileEvidence,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub completed_slices: Vec<String>,
    #[serde(default)]
    pub exit_states: WorkflowExitStates,
    #[serde(default)]
    pub evidence_attestation: EvidenceAttestation,
    #[serde(default)]
    pub plan_revisions: PlanRevisions,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mission_envelope: Option<MissionEnvelope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frontier_budget: Option<FrontierBudgetState>,
    pub summary_path: String,
    pub final_report_path: String,
    pub push_command: String,
    pub pr_command: String,
    pub pr_title: String,
    pub pr_body: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub dry_run: bool,
    pub diagnostics: HandoffDiagnostics,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<HandoffActionResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct HandoffDiagnostics {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub origin_url: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub gh_version: String,
    pub gh_available: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HandoffActionResult {
    pub action: String,
    pub command: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub output: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactEntry {
    pub name: String,
    pub kind: String,
    pub path: String,
    pub size_bytes: u64,
    pub exists: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunInspection {
    pub run: Run,
    pub artifacts: Vec<ArtifactEntry>,
    pub daemon_log: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub log_tail: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SliceWriteResult {
    pub slice: Slice,
    pub path: String,
    pub written: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCheckpoint {
    pub run_id: String,
    pub integration_branch: String,
    pub base_sha: String,
    pub current_sha: String,
    pub completed_slices: Vec<String>,
    pub remaining_slices: Vec<String>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeConflictReport {
    pub run_id: String,
    pub slice_id: String,
    pub branch: String,
    pub status: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicted_files: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

pub const SLICE_STATUS_OPEN: &str = "open";
pub const SLICE_STATUS_CLOSED: &str = "closed";

fn default_slice_status() -> String {
    SLICE_STATUS_OPEN.to_string()
}

fn default_worker_question_timeout_seconds() -> u64 {
    60
}

pub fn default_integration_repair_policy() -> String {
    "auto".to_string()
}

fn is_default_integration_repair_policy(value: &str) -> bool {
    value.is_empty() || value == "auto"
}

fn is_default_cockpit_mode(value: &CockpitMode) -> bool {
    *value == CockpitMode::Auto
}

fn default_true() -> bool {
    true
}

fn default_mission_verify_profile() -> String {
    "default".to_string()
}

pub fn is_open_status(value: &str) -> bool {
    value.is_empty() || value == SLICE_STATUS_OPEN
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

fn is_zero_usize(value: &usize) -> bool {
    *value == 0
}

fn is_zero_i64(value: &i64) -> bool {
    *value == 0
}

fn is_zero_u128(value: &u128) -> bool {
    *value == 0
}

fn is_true(value: &bool) -> bool {
    *value
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[cfg(test)]
mod compatibility_tests {
    use super::*;
    use serde_json::json;

    fn followup() -> FollowupSliceDraft {
        FollowupSliceDraft {
            id: "slice-next".to_string(),
            title: "Next".to_string(),
            goal: "Continue safely".to_string(),
            rationale: "discovered bounded follow-up".to_string(),
            ..FollowupSliceDraft::default()
        }
    }

    #[test]
    fn verify_command_rejects_ambiguous_or_ignored_arguments() {
        assert!(
            VerifyCommand {
                command: "cargo test".to_string(),
                args: vec!["--ignored".to_string()],
                ..VerifyCommand::default()
            }
            .validate()
            .unwrap_err()
            .to_string()
            .contains("args require executable")
        );
        assert!(
            VerifyCommand {
                command: "cargo test".to_string(),
                executable: "cargo".to_string(),
                ..VerifyCommand::default()
            }
            .validate()
            .unwrap_err()
            .to_string()
            .contains("mutually exclusive")
        );
        assert!(
            VerifyCommand {
                args: vec!["test".to_string()],
                ..VerifyCommand::default()
            }
            .validate()
            .unwrap_err()
            .to_string()
            .contains("args require executable")
        );
        VerifyCommand {
            executable: "cargo".to_string(),
            args: vec!["test".to_string()],
            ..VerifyCommand::default()
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn provenance_migration_is_lossless_and_serializes_explicitly() {
        let provenance = SliceProvenance {
            parent_slice_id: "slice-parent".to_string(),
            origin_proposal_id: "proposal-1".to_string(),
            generation: 2,
            created_by: "daemon".to_string(),
            created_at: "2026-07-11T00:00:00Z".to_string(),
        };
        let legacy_issue = format!(
            "https://github.com/example/repo/issues/1{SLICE_PROVENANCE_MARKER}{}",
            serde_json::to_string(&provenance).unwrap()
        );
        let mut value = json!({
            "id": "slice-child",
            "title": "Child",
            "goal": "Goal",
            "github_issue": legacy_issue,
            "acceptance": ["done"]
        });
        let slice: Slice = serde_json::from_value(value.take()).unwrap();
        assert_eq!(
            slice.github_issue,
            "https://github.com/example/repo/issues/1"
        );
        assert_eq!(slice.provenance, Some(provenance.clone()));

        let encoded = serde_json::to_value(&slice).unwrap();
        assert_eq!(
            encoded["github_issue"],
            "https://github.com/example/repo/issues/1"
        );
        assert_eq!(
            encoded["provenance"],
            serde_json::to_value(provenance).unwrap()
        );
    }

    #[test]
    fn followup_draft_migration_is_lossless_and_serializes_explicitly() {
        let draft = followup();
        let legacy_summary = format!(
            "Add bounded follow-up{FOLLOWUP_DRAFT_MARKER}{}",
            serde_json::to_string(&draft).unwrap()
        );
        let change: ReplanProposedChange = serde_json::from_value(json!({
            "kind": "add_followup_slice",
            "target": "slice-next",
            "summary": legacy_summary
        }))
        .unwrap();
        assert_eq!(change.summary, "Add bounded follow-up");
        assert_eq!(
            change
                .followup_slice_draft
                .as_ref()
                .map(|draft| draft.id.as_str()),
            Some("slice-next")
        );

        let encoded = serde_json::to_value(&change).unwrap();
        assert_eq!(encoded["summary"], "Add bounded follow-up");
        assert_eq!(encoded["followup_slice_draft"]["id"], "slice-next");
    }
}

#[cfg(test)]
mod contract_fixture_tests {
    use super::*;
    use crate::state::Store as StateStore;
    use crate::workflow::events::{EventKind, TerminalSummaryWrittenPayload, TypedEventPayload};
    use crate::workflow::read_model::{RunReadModelBuilder, RunReadModelOptions};
    use chrono::{Duration, TimeZone};
    use serde_json::{Value, json};
    use std::fs;
    use std::path::PathBuf;

    const FIXTURE_PATH: &str = "tests/fixtures/contracts/v1.json";

    fn fixed_time() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 7, 11, 12, 0, 0)
            .single()
            .expect("fixed fixture timestamp")
    }

    fn worker_result_wire() -> WorkerResultWire {
        WorkerResultWire {
            status: "complete".to_string(),
            summary: "Shared worker contract fixture completed.".to_string(),
            changed_files: vec!["src/domain.rs".to_string()],
            tests_run: vec!["cargo test --all-targets".to_string()],
            acceptance_status: vec![AcceptanceEvidenceWire {
                criterion: "Rust and Node consume one fixture.".to_string(),
                status: "satisfied".to_string(),
                evidence: FIXTURE_PATH.to_string(),
            }],
            ..WorkerResultWire::default()
        }
    }

    fn repair_result_wire() -> RepairResultWire {
        RepairResultWire {
            status: "fixed".to_string(),
            summary: "Shared repair contract fixture completed.".to_string(),
            changed_files: vec!["src/domain.rs".to_string()],
            tests_run: vec!["cargo test --all-targets".to_string()],
            ..RepairResultWire::default()
        }
    }

    fn run_details(id: &str, status: RunStatus, summary: &str, with_action: bool) -> RunDetails {
        let directory = tempfile::tempdir().expect("create fixture state directory");
        let database = directory.path().join("state.db");
        let state = StateStore::open(&database).expect("open fixture state");
        let run = Run {
            id: id.to_string(),
            repo_id: "contract-repo".to_string(),
            repo_path: "/repo/contract".to_string(),
            status,
            base_branch: "main".to_string(),
            base_sha: "1111111111111111111111111111111111111111".to_string(),
            integration_branch: format!("khazad/{id}/integration"),
            selected_slice_id: "CA-09".to_string(),
            error: if matches!(status, RunStatus::Blocked | RunStatus::Failed) {
                summary.to_string()
            } else {
                String::new()
            },
            started_at: fixed_time(),
            updated_at: fixed_time(),
        };
        state.insert_run(&run).expect("insert fixture run");
        if with_action {
            state
                .insert_worker_question_with_launch_id_and_recommendation(
                    "q-1",
                    &run.id,
                    "CA-09",
                    2,
                    None,
                    "Choose the bounded contract action?",
                    &["yes".to_string(), "no".to_string()],
                    60,
                    &WorkerQuestionRecommendation {
                        recommended_answer: "yes".to_string(),
                        rationale: "The fixture action stays inside CA-09.".to_string(),
                        bounded_within_current_slice_or_mission_authority: true,
                        reversible: true,
                    },
                )
                .expect("insert fixture operator question");
            let conn = rusqlite::Connection::open(&database).expect("open fixture timestamp patch");
            conn.execute(
                "UPDATE worker_questions SET asked_at=?1, deadline_at=?2 WHERE id='q-1'",
                rusqlite::params![
                    fixed_time().to_rfc3339(),
                    (fixed_time() + Duration::seconds(60)).to_rfc3339()
                ],
            )
            .expect("fix operator question timestamps");
        }
        let mut details = RunReadModelBuilder::new(&state)
            .snapshot_at(&run.id, RunReadModelOptions::status(50), fixed_time())
            .expect("build production status read model")
            .details;
        details.snapshot.revision.captured_at = Some(fixed_time());
        for source in &mut details.snapshot.sources {
            if source.observed_at.is_some() {
                source.observed_at = Some(fixed_time());
            }
        }
        details
    }

    fn terminal_summary() -> ImplementationSummary {
        ImplementationSummary {
            run_id: "contract-completed".to_string(),
            repo_path: "/repo/contract".to_string(),
            integration_branch: "khazad/contract-completed/integration".to_string(),
            base_sha: "1111111111111111111111111111111111111111".to_string(),
            final_sha: "2222222222222222222222222222222222222222".to_string(),
            worker_profile: WorkerProfileEvidence::default(),
            mission_envelope: None,
            frontier_budget: None,
            completed_slices: vec![worker_result_wire().into_domain(WorkerResultAuthority {
                slice_id: "CA-09".to_string(),
                attempt: 2,
                launch_id: 42,
            })],
            checks: Vec::new(),
            integration_repair: repair_result_wire().into_domain(RepairResultAuthority {
                trigger: "integration_gate_failed".to_string(),
                attempt: 1,
                launch_id: 43,
            }),
            pre_repair_integration_gate: None,
            integration_gate: GateResult {
                status: "passed".to_string(),
                summary: "All contract checks passed.".to_string(),
                ..GateResult::default()
            },
            exit_states: WorkflowExitStates {
                run: "completed".to_string(),
                handoff: "ready".to_string(),
                evidence: "attested".to_string(),
                slices: vec![SliceExitState {
                    slice_id: "CA-09".to_string(),
                    worker: "complete".to_string(),
                    daemon: "merged".to_string(),
                }],
            },
            evidence_attestation: EvidenceAttestation {
                status: "attested".to_string(),
                attester: "daemon".to_string(),
                worker_self_approved: false,
                basis: vec!["integration_gate".to_string()],
            },
            economics: RunEconomics::default(),
            plan_revisions: PlanRevisions::default(),
            worker_questions: Vec::new(),
            worker_attempts: Vec::new(),
            created_at: fixed_time(),
        }
    }

    fn fixtures() -> Value {
        let typed_payload = TerminalSummaryWrittenPayload::new(
            ".workflow/reports/contract-completed-implementation-summary.json",
        );
        let typed_event = Event {
            id: 1,
            run_id: "contract-completed".to_string(),
            typ: TerminalSummaryWrittenPayload::event_kind()
                .as_str()
                .to_string(),
            payload: serde_json::to_value(typed_payload).expect("serialize typed event payload"),
            created_at: fixed_time(),
        };
        let legacy_event = Event {
            id: 2,
            run_id: "contract-completed".to_string(),
            typ: "legacy_worker_note".to_string(),
            payload: json!({"message": "legacy payload remains inspectable"}),
            created_at: fixed_time(),
        };
        let status = run_details(
            "contract-run",
            RunStatus::Running,
            "Run running — operator answer required",
            true,
        );
        let operator_actions = status
            .feed
            .as_ref()
            .expect("status fixture feed")
            .actions
            .clone();
        let terminal_runs = [
            (RunStatus::Blocked, "Run blocked — operator action required"),
            (RunStatus::Failed, "Run failed — inspect evidence"),
            (RunStatus::Completed, "Run completed — handoff ready"),
            (RunStatus::Cancelled, "Run cancelled — no further work"),
        ]
        .into_iter()
        .map(|(status, summary)| {
            run_details(
                &format!("contract-{}", status.as_str()),
                status,
                summary,
                false,
            )
        })
        .collect::<Vec<_>>();

        json!({
            "schema_version": 1,
            "status_read_model": status,
            "operator_actions": operator_actions,
            "worker_result": worker_result_wire(),
            "repair_result": repair_result_wire(),
            "events": {
                "typed": typed_event,
                "legacy": legacy_event,
            },
            "terminal_summary": terminal_summary(),
            "terminal_runs": terminal_runs,
        })
    }

    fn fixture_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(FIXTURE_PATH)
    }

    #[test]
    fn shared_contract_fixture_matches_typed_rust_contracts() {
        let encoded = fs::read_to_string(fixture_path()).expect("read shared contract fixture");
        let actual: Value = serde_json::from_str(&encoded).expect("decode shared contract fixture");
        assert_eq!(
            actual,
            fixtures(),
            "regenerate with tests/fixtures/contracts/generate --write"
        );

        let _: RunDetails = serde_json::from_value(actual["status_read_model"].clone())
            .expect("decode status read model");
        let _: WorkerResultWire = serde_json::from_value(actual["worker_result"].clone())
            .expect("decode worker wire result");
        let _: RepairResultWire = serde_json::from_value(actual["repair_result"].clone())
            .expect("decode repair wire result");
        let typed: Event = serde_json::from_value(actual["events"]["typed"].clone())
            .expect("decode typed event envelope");
        assert_eq!(
            EventKind::from(typed.typ.as_str()),
            EventKind::TerminalSummaryWritten
        );
        let _: TerminalSummaryWrittenPayload =
            serde_json::from_value(typed.payload).expect("decode typed event payload");
        let legacy: Event = serde_json::from_value(actual["events"]["legacy"].clone())
            .expect("decode legacy event envelope");
        assert!(matches!(
            EventKind::from(legacy.typ.as_str()),
            EventKind::Unknown(_)
        ));
        let _: ImplementationSummary = serde_json::from_value(actual["terminal_summary"].clone())
            .expect("decode terminal summary");
        for terminal in actual["terminal_runs"]
            .as_array()
            .expect("terminal run fixture array")
        {
            let _: RunDetails =
                serde_json::from_value(terminal.clone()).expect("decode terminal run status");
        }
    }

    #[test]
    fn contract_fixture_emit() {
        let Some(output) = std::env::var_os("KHAZAD_CONTRACT_FIXTURE_OUTPUT").map(PathBuf::from)
        else {
            let encoded = fs::read_to_string(fixture_path()).expect("read shared contract fixture");
            let actual: Value = serde_json::from_str(&encoded).expect("decode shared fixture");
            assert_eq!(actual, fixtures());
            return;
        };
        if let Some(parent) = output.parent() {
            fs::create_dir_all(parent).expect("create fixture output directory");
        }
        let mut encoded = serde_json::to_string_pretty(&fixtures()).expect("encode fixtures");
        encoded.push('\n');
        fs::write(output, encoded).expect("write shared contract fixture");
    }
}
