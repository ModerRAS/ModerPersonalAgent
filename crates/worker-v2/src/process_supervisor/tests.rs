use super::*;

fn decode(arguments_json: &str) -> Result<ProcessCommand, SupervisorError> {
    ProcessCommand::from_arguments_json(arguments_json, "fallback-tool")
}

fn spawn_error(result: Result<ProcessCommand, SupervisorError>) -> String {
    match result {
        Err(SupervisorError::SpawnFailed(message)) => message,
        other => panic!("expected SpawnFailed, got {other:?}"),
    }
}

#[test]
fn decodes_argv_form_with_cwd_env_and_clear_env() {
    let command = decode(
        r#"{"argv":["prog","-x","two words"],"cwd":"/tmp/work","env":{"A":"1","B":"two"},"clear_env":true}"#,
    )
    .unwrap();
    assert_eq!(
        command,
        ProcessCommand {
            program: "prog".into(),
            args: vec!["-x".into(), "two words".into()],
            working_dir: Some(PathBuf::from("/tmp/work")),
            env: vec![("A".into(), "1".into()), ("B".into(), "two".into())],
            clear_env: true,
        }
    );
}

#[test]
fn decodes_program_and_args_form() {
    let command = decode(r#"{"program":"cmd.exe","args":["/C","exit 7"]}"#).unwrap();
    assert_eq!(command.program, "cmd.exe");
    assert_eq!(command.args, vec!["/C".to_string(), "exit 7".to_string()]);
    assert_eq!(command.working_dir, None);
    assert!(command.env.is_empty());
    assert!(!command.clear_env);
}

#[test]
fn decodes_bare_array_shorthand_using_the_tool_name() {
    let command = decode(r#"["-NoProfile","-Command","exit 0"]"#).unwrap();
    assert_eq!(command.program, "fallback-tool");
    assert_eq!(command.args.len(), 3);
    assert_eq!(command.args[0], "-NoProfile");
    let empty = decode("[]").unwrap();
    assert!(empty.args.is_empty());
}

#[test]
fn rejects_invalid_or_ambiguous_arguments() {
    let cases = [
        "not json",
        "",
        "null",
        "42",
        r#""prog""#,
        "{}",
        r#"{"args":["x"]}"#,
        r#"{"argv":[],"program":"prog"}"#,
        r#"{"argv":["prog"],"program":"prog"}"#,
        r#"{"argv":["prog"],"args":["x"]}"#,
        r#"{"argv":[]}"#,
        r#"{"program":"prog","args":["x"],"argv":["prog"]}"#,
    ];
    for arguments in cases {
        let message = spawn_error(decode(arguments));
        assert!(!message.is_empty(), "empty error for {arguments}");
    }
}

#[test]
fn rejects_unknown_keys_and_wrong_types() {
    let cases = [
        (
            r#"{"argv":["prog"],"shell":true}"#,
            "unsupported command argument key",
        ),
        (r#"{"argv":"prog"}"#, "argv must be an array of strings"),
        (r#"{"argv":["prog",1]}"#, "argv must contain only strings"),
        (r#"{"program":1}"#, "program must be a string"),
        (
            r#"{"program":"prog","args":"x"}"#,
            "args must be an array of strings",
        ),
        (r#"{"program":"prog","cwd":7}"#, "cwd must be a string"),
        (r#"{"program":"prog","env":[]}"#, "env must be an object"),
        (
            r#"{"program":"prog","env":{"A":1}}"#,
            "env value for \"A\" must be a string",
        ),
        (
            r#"{"program":"prog","clear_env":"yes"}"#,
            "clear_env must be a boolean",
        ),
    ];
    for (arguments, expected) in cases {
        let message = spawn_error(decode(arguments));
        assert!(
            message.contains(expected),
            "expected {expected:?} in error for {arguments}, got {message:?}"
        );
    }
}

#[test]
fn validate_rejects_empty_program_nul_and_invalid_env_names() {
    assert!(spawn_error(decode(r#"{"program":""}"#)).contains("program must not be empty"));
    assert!(spawn_error(decode(r#"{"argv":[""]}"#)).contains("program must not be empty"));
    assert!(spawn_error(decode(r#"{"argv":["pro\u0000g"]}"#)).contains("NUL"));
    assert!(spawn_error(decode(r#"{"argv":["prog","a\u0000b"]}"#)).contains("NUL"));
    assert!(spawn_error(decode(r#"{"program":"prog","cwd":"a\u0000b"}"#)).contains("NUL"));
    assert!(spawn_error(decode(r#"{"program":"prog","cwd":""}"#)).contains("cwd must not be empty"));
    assert!(spawn_error(decode(r#"{"program":"prog","env":{"":"v"}}"#))
        .contains("invalid environment variable name"));
    assert!(
        spawn_error(decode(r#"{"program":"prog","env":{"A=B":"v"}}"#))
            .contains("invalid environment variable name")
    );
    assert!(spawn_error(decode(r#"{"program":"prog","env":{"A":"x\u0000y"}}"#)).contains("NUL"));
    assert!(decode(r#"{"program":"prog","env":{"EMPTY_VALUE":""}}"#).is_ok());
}

#[test]
fn builder_sets_every_command_field() {
    let command = ProcessCommand::new("prog")
        .arg("one")
        .args(["two", "three"])
        .working_dir("work")
        .env("KEY", "value")
        .env_clear();
    assert_eq!(command.program, "prog");
    assert_eq!(command.args, vec!["one", "two", "three"]);
    assert_eq!(command.working_dir, Some(PathBuf::from("work")));
    assert_eq!(command.env, vec![("KEY".to_string(), "value".to_string())]);
    assert!(command.clear_env);
    command.validate().unwrap();
}
