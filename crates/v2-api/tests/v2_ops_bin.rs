use std::process::Command;

#[test]
fn help_lists_all_offline_maintenance_commands() {
    let output = Command::new(env!("CARGO_BIN_EXE_personal-agent-v2-ops"))
        .arg("--help")
        .output()
        .expect("spawn personal-agent-v2-ops --help");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    for command in ["v2-backup", "v2-verify", "v2-restore", "v2-gc"] {
        assert!(stdout.contains(command), "missing {command} in {stdout}");
    }
}

#[test]
fn unknown_command_fails_without_starting_a_service() {
    let output = Command::new(env!("CARGO_BIN_EXE_personal-agent-v2-ops"))
        .arg("not-a-v2-command")
        .output()
        .expect("spawn personal-agent-v2-ops unknown");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("未知命令"), "unexpected stderr: {stderr}");
}
