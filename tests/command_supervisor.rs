#![cfg(target_os = "linux")]

use std::fs;
use std::process::{Command, Output, Stdio};

const COMMAND_SUPERVISOR_ARG: &str = "__khazad_command_supervisor_v1";
const RESULT_MAGIC: &[u8] = b"KHAZAD-SUPERVISOR-RESULT-V1\0";

fn run_installed_supervisor(command: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_khazad-doom"))
        .arg(COMMAND_SUPERVISOR_ARG)
        // The black-box child marks this descriptor close-on-exec before it
        // launches the shell, then writes its authenticated result here.
        .arg("1")
        .arg("--shell")
        .arg(command)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("launch production khazad-doom command supervisor")
}

fn run_installed_structured_supervisor(executable: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_khazad-doom"))
        .arg(COMMAND_SUPERVISOR_ARG)
        .arg("1")
        .arg("--exec")
        .arg(executable)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("launch production structured command supervisor")
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[test]
fn production_binary_applies_no_new_privs_and_seccomp_to_verification_shell() {
    let temp = tempfile::tempdir().unwrap();
    let proof = temp.path().join("supervisor-status.txt");
    let command = format!(
        "grep -E '^(NoNewPrivs|Seccomp):' /proc/self/status > {}",
        shell_quote(&proof.to_string_lossy())
    );

    let output = run_installed_supervisor(&command);

    assert!(
        output.status.success(),
        "production supervisor failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.starts_with(RESULT_MAGIC));
    let proof = fs::read_to_string(proof).unwrap();
    assert!(proof.lines().any(|line| line == "NoNewPrivs:\t1"));
    assert!(proof.lines().any(|line| line == "Seccomp:\t2"));
}

#[test]
fn production_binary_executes_structured_argv_without_shell_interpolation() {
    let temp = tempfile::tempdir().unwrap();
    let literal = temp.path().join("literal;not-a-shell-command");
    let output = run_installed_structured_supervisor(
        "/usr/bin/touch",
        &[literal.to_string_lossy().as_ref()],
    );

    assert!(
        output.status.success(),
        "structured supervisor failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.starts_with(RESULT_MAGIC));
    assert!(literal.is_file());
    assert!(!temp.path().join("not-a-shell-command").exists());
}

#[test]
fn production_binary_reproduces_snap_no_new_privs_boundary_when_snap_uv_is_installed() {
    if !std::path::Path::new("/snap/bin/uv").is_file() && fs::metadata("/snap/bin/uv").is_err() {
        return;
    }

    let output = run_installed_supervisor("/snap/bin/uv --version");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        !output.status.success(),
        "Snap uv unexpectedly bypassed no_new_privs"
    );
    assert!(output.stdout.starts_with(RESULT_MAGIC));
    for marker in ["snap-confine", "cap_dac_override", "necessary permissions"] {
        assert!(
            stderr.contains(marker),
            "Snap failure omitted {marker:?}: {stderr}"
        );
    }
}
