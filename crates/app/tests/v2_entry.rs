//! The default binary remains V1; `PA_RUNTIME=v2` dispatches to the standalone
//! V2 HTTP service before any V1 config/database is opened.

use std::process::Command;

fn binary() -> Command {
    Command::new(env!("CARGO_BIN_EXE_personal-agent"))
}

#[test]
fn version_flag_still_works_regardless_of_runtime_selector() {
    let output = binary()
        .arg("--version")
        .env("PA_RUNTIME", "v3")
        .output()
        .expect("spawn personal-agent");
    assert!(output.status.success(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("personal-agent "));
}

#[test]
fn unknown_runtime_is_rejected_without_starting_v1_or_v2() {
    let output = binary()
        .env("PA_RUNTIME", "v3")
        .env_remove("PA_CONFIG")
        .output()
        .expect("spawn personal-agent");
    assert!(!output.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(text.contains("不支持的 PA_RUNTIME"), "{text}");
}

#[test]
fn v2_runtime_dispatches_to_v2_service_before_v1_config_or_database() {
    let output = binary()
        .env("PA_RUNTIME", "v2")
        .env_remove("PA_V2_DATA_DIR")
        .env_remove("PA_CONFIG")
        .output()
        .expect("spawn personal-agent");
    assert!(!output.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        text.contains("PA_V2_DATA_DIR"),
        "expected V2 service error, got: {text}"
    );
}

#[test]
fn v2_runtime_rejects_v1_only_operational_subcommands() {
    let output = binary()
        .args(["--check-config"])
        .env("PA_RUNTIME", "v2")
        .env_remove("PA_CONFIG")
        .output()
        .expect("spawn personal-agent");
    assert!(!output.status.success());
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(text.contains("PA_RUNTIME=v2 暂不支持"), "{text}");
}
