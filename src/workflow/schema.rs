/// Canonical worker-result wire contract. These exact bytes are passed to Pi
/// and injected into the native worker extension. Daemon-owned authority fields
/// intentionally do not appear here.
pub const WORKER_RESULT_SCHEMA: &str = include_str!("../../contracts/result/worker-v1.schema.json");

/// Canonical integration-repair wire contract. Worker and repair statuses stay
/// distinct rather than being widened into one ambiguous result root.
pub const REPAIR_RESULT_SCHEMA: &str = include_str!("../../contracts/result/repair-v1.schema.json");

use crate::domain::{RepairResultWire, WorkerResultWire};
use anyhow::{Result, bail};
use serde_json::Value;

/// Decode and enforce the context-free worker wire contract. Slice-specific
/// authority and evidence attestation remain separate daemon responsibilities.
pub(crate) fn decode_worker_result_wire(value: Value) -> Result<WorkerResultWire> {
    let wire: WorkerResultWire = serde_json::from_value(value)?;
    validate_worker_result_wire(&wire)?;
    Ok(wire)
}

/// Decode and enforce the context-free repair wire contract without widening
/// repair statuses to the worker-result status set.
pub(crate) fn decode_repair_result_wire(value: Value) -> Result<RepairResultWire> {
    let wire: RepairResultWire = serde_json::from_value(value)?;
    validate_repair_result_wire(&wire)?;
    Ok(wire)
}

fn validate_worker_result_wire(wire: &WorkerResultWire) -> Result<()> {
    validate_enum("status", &wire.status, &["complete", "blocked", "failed"])?;
    validate_nonempty("summary", &wire.summary)?;
    for (index, evidence) in wire.acceptance_status.iter().enumerate() {
        validate_nonempty(
            &format!("acceptance_status[{index}].criterion"),
            &evidence.criterion,
        )?;
        validate_enum(
            &format!("acceptance_status[{index}].status"),
            &evidence.status,
            &["satisfied", "blocked", "failed"],
        )?;
        validate_nonempty(
            &format!("acceptance_status[{index}].evidence"),
            &evidence.evidence,
        )?;
    }
    validate_findings_and_dispositions(&wire.findings, &wire.finding_dispositions)?;
    validate_followup_slices(&wire.candidate_followup_slices)
}

fn validate_repair_result_wire(wire: &RepairResultWire) -> Result<()> {
    validate_enum(
        "status",
        &wire.status,
        &["no-op", "fixed", "blocked", "failed"],
    )?;
    validate_nonempty("summary", &wire.summary)?;
    validate_findings_and_dispositions(&wire.findings, &wire.finding_dispositions)?;
    validate_followup_slices(&wire.candidate_followup_slices)
}

fn validate_findings_and_dispositions(
    findings: &[crate::domain::FindingWire],
    dispositions: &[crate::domain::FindingDispositionWire],
) -> Result<()> {
    for (index, finding) in findings.iter().enumerate() {
        validate_enum(
            &format!("findings[{index}].severity"),
            &finding.severity,
            &["error", "warning", "info"],
        )?;
        validate_enum(
            &format!("findings[{index}].action"),
            &finding.action,
            &["auto-fix", "ask-user", "no-op"],
        )?;
        validate_nonempty(
            &format!("findings[{index}].description"),
            &finding.description,
        )?;
        if let Some(line) = finding.line {
            validate_wire_i64_index(&format!("findings[{index}].line"), line)?;
        }
    }
    for (index, disposition) in dispositions.iter().enumerate() {
        if let Some(finding_index) = disposition.finding_index {
            validate_wire_index(
                &format!("finding_dispositions[{index}].finding_index"),
                finding_index,
            )?;
        }
        validate_enum(
            &format!("finding_dispositions[{index}].disposition"),
            &disposition.disposition,
            &["fixed", "not_applicable", "documented", "proposed"],
        )?;
        validate_nonempty(
            &format!("finding_dispositions[{index}].rationale"),
            &disposition.rationale,
        )?;
    }
    Ok(())
}

fn validate_followup_slices(slices: &[crate::domain::FollowupSliceDraftWire]) -> Result<()> {
    for (index, slice) in slices.iter().enumerate() {
        let root = format!("candidate_followup_slices[{index}]");
        validate_nonempty(&format!("{root}.id"), &slice.id)?;
        validate_nonempty(&format!("{root}.title"), &slice.title)?;
        validate_nonempty(&format!("{root}.goal"), &slice.goal)?;
        validate_nonempty(&format!("{root}.rationale"), &slice.rationale)?;
        for (field, values) in [
            ("areas", &slice.areas),
            ("acceptance", &slice.acceptance),
            ("verify", &slice.verify),
            ("depends_on", &slice.depends_on),
            ("must_ask_if", &slice.must_ask_if),
        ] {
            for (value_index, value) in values.iter().enumerate() {
                validate_nonempty(&format!("{root}.{field}[{value_index}]"), value)?;
            }
        }
        if let Some(profile) = &slice.verify_profile {
            validate_nonempty(&format!("{root}.verify_profile"), profile)?;
        }
    }
    Ok(())
}

const JS_SAFE_INTEGER_MAX: u128 = 9_007_199_254_740_991;

fn validate_wire_i64_index(path: &str, value: i64) -> Result<()> {
    if value < 1 {
        bail!("{path} must be at least 1 when present");
    }
    if value as u128 > JS_SAFE_INTEGER_MAX {
        bail!("{path} exceeds the JSON safe-integer maximum");
    }
    Ok(())
}

fn validate_wire_index(path: &str, value: usize) -> Result<()> {
    if value < 1 {
        bail!("{path} must be at least 1 when present");
    }
    if value as u128 > JS_SAFE_INTEGER_MAX {
        bail!("{path} exceeds the JSON safe-integer maximum");
    }
    Ok(())
}

fn validate_enum(path: &str, value: &str, allowed: &[&str]) -> Result<()> {
    if allowed.contains(&value) {
        Ok(())
    } else {
        bail!("{path} has unsupported value {value:?}")
    }
}

fn validate_nonempty(path: &str, value: &str) -> Result<()> {
    if value.is_empty() {
        bail!("{path} must not be empty");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{
        RepairResult, RepairResultAuthority, RepairResultWire, ReplanProposedChange, WorkerResult,
        WorkerResultAuthority, WorkerResultWire,
    };
    use serde_json::{Value, json};

    #[test]
    fn worker_wire_golden_keeps_daemon_authority_out_of_the_pi_contract() {
        let worker_schema: Value = serde_json::from_str(WORKER_RESULT_SCHEMA).unwrap();
        assert_eq!(
            worker_schema["required"],
            json!(["status", "summary", "acceptance_status"])
        );
        assert_eq!(worker_schema["additionalProperties"], false);
        assert!(worker_schema["properties"].get("slice_id").is_none());
        let wire: WorkerResultWire = serde_json::from_value(json!({
            "status": "complete",
            "summary": "implemented",
            "acceptance_status": [{
                "criterion": "works",
                "status": "satisfied",
                "evidence": "cargo test wire"
            }]
        }))
        .unwrap();
        let result = wire.into_domain(WorkerResultAuthority {
            slice_id: "CA-08".to_string(),
            attempt: 3,
            launch_id: 41,
        });
        assert_eq!(result.slice_id, "CA-08");
        assert_eq!(result.attempt, 3);
        assert_eq!(result.launch_id, 41);

        let repair_schema: Value = serde_json::from_str(REPAIR_RESULT_SCHEMA).unwrap();
        assert_eq!(repair_schema["additionalProperties"], false);
        assert!(repair_schema["properties"].get("trigger").is_none());
        assert!(repair_schema["properties"].get("attempts").is_none());
        let repair: RepairResultWire = serde_json::from_value(json!({
            "status": "fixed",
            "summary": "repaired"
        }))
        .unwrap();
        let repair = repair.into_domain(RepairResultAuthority {
            trigger: "integration gate failed".to_string(),
            attempt: 2,
            launch_id: 43,
        });
        assert_eq!(repair.trigger, "integration gate failed");
        assert_eq!(repair.attempts, 2);
        assert_eq!(repair.launch_id, 43);

        assert!(
            serde_json::from_value::<WorkerResultWire>(json!({
                "status": "complete",
                "summary": "unexpected authority",
                "acceptance_status": [],
                "launch_id": 999
            }))
            .is_err(),
            "worker wire decoder must reject fields outside the closed schema"
        );
        assert!(
            serde_json::from_value::<RepairResultWire>(json!({
                "status": "fixed",
                "summary": "unexpected authority",
                "launch_id": 999
            }))
            .is_err(),
            "repair wire decoder must reject fields outside the closed schema"
        );
    }

    #[test]
    fn worker_wire_rejects_nested_contract_drift() {
        let error = decode_worker_result_wire(json!({
            "status": "complete",
            "summary": "implemented",
            "acceptance_status": [],
            "finding_dispositions": [{
                "disposition": "fixed",
                "rationale": "fixed",
                "evidence": "unexpected"
            }]
        }))
        .unwrap_err();
        assert!(error.to_string().contains("unknown field `evidence`"));

        let error = decode_repair_result_wire(json!({
            "status": "complete",
            "summary": "wrong root status"
        }))
        .unwrap_err();
        assert!(error.to_string().contains("unsupported value"));
    }

    #[test]
    fn shared_result_conformance_corpus_matches_rust_wire_decoders() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/contracts/result-conformance-v1.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let id = case["id"].as_str().unwrap();
            let valid = case["valid"].as_bool().unwrap();
            let value = case["value"].clone();
            let accepted = match case["contract"].as_str().unwrap() {
                "worker" => decode_worker_result_wire(value).is_ok(),
                "repair" => decode_repair_result_wire(value).is_ok(),
                contract => panic!("unknown result contract {contract:?}"),
            };
            assert_eq!(accepted, valid, "conformance case {id}");
        }
    }

    #[test]
    fn worker_output_schema_accepts_candidate_followup_slices() {
        let worker_schema: Value = serde_json::from_str(WORKER_RESULT_SCHEMA).unwrap();
        assert!(worker_schema["properties"]["candidate_followup_slices"].is_object());
        let repair_schema: Value = serde_json::from_str(REPAIR_RESULT_SCHEMA).unwrap();
        assert!(repair_schema["properties"]["candidate_followup_slices"].is_object());

        let legacy_worker: WorkerResult = serde_json::from_value(json!({
            "slice_id": "slice-001",
            "status": "complete",
            "summary": "done",
            "acceptance_status": [{
                "criterion": "done",
                "status": "satisfied",
                "evidence": "legacy output still decodes"
            }]
        }))
        .unwrap();
        assert!(legacy_worker.candidate_followup_slices.is_empty());

        let worker_with_candidate: WorkerResult = serde_json::from_value(json!({
            "slice_id": "slice-001",
            "status": "complete",
            "summary": "done with candidate",
            "acceptance_status": [{
                "criterion": "done",
                "status": "satisfied",
                "evidence": "candidate output decodes"
            }],
            "candidate_followup_slices": [{
                "id": "slice-001-followup",
                "title": "Follow-up",
                "goal": "Do the follow-up",
                "areas": ["src/"],
                "acceptance": ["follow-up works"],
                "verify": ["cargo test followup"],
                "verify_profile": "quick",
                "depends_on": ["slice-001"],
                "must_ask_if": ["intent changes"],
                "rationale": "Worker found a bounded follow-up."
            }]
        }))
        .unwrap();
        assert_eq!(
            worker_with_candidate.candidate_followup_slices[0].id,
            "slice-001-followup"
        );

        let legacy_repair: RepairResult = serde_json::from_value(json!({
            "status": "no-op",
            "summary": "legacy repair output still decodes"
        }))
        .unwrap();
        assert!(legacy_repair.candidate_followup_slices.is_empty());
    }

    #[test]
    fn legacy_replan_proposed_change_json_decodes_without_followup_slice_draft() {
        let change: ReplanProposedChange = serde_json::from_value(json!({
            "kind": "follow_up_or_revision",
            "target": "slice-001",
            "summary": "legacy prose-only proposal"
        }))
        .unwrap();
        assert!(change.followup_slice_draft().is_none());
    }
}
