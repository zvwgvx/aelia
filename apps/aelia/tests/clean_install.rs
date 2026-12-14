use std::process::Command;

#[test]
fn clean_binary_does_not_need_legacy_runtime() {
    let output = Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .current_dir(std::env::temp_dir())
        .arg("--help")
        .output()
        .expect("launch the Rust binary directly");
    assert!(output.status.success(), "{output:?}");
    let help = String::from_utf8(output.stdout).expect("UTF-8 help");
    assert!(help.contains("aelia") && help.contains("Usage:"), "{help}");
}

#[test]
fn local_text_command_distinguishes_an_addressed_greeting_from_observation() {
    let run = |address| {
        Command::new(env!("CARGO_BIN_EXE_aelia"))
            .env_clear()
            .args(["local-text", "sam", address, "hello"])
            .output()
            .expect("launch local-text command")
    };
    let observed = run("kim");
    assert!(observed.status.success());
    assert_eq!(observed.stdout, b"observe\n");
    let addressed = run("aelia");
    assert!(addressed.status.success());
    assert_eq!(addressed.stdout, b"respond\nHello.\n");
}

#[test]
fn unknown_commands_fail_without_printing_a_success_message() {
    let output = Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .arg("not-a-command")
        .output()
        .expect("launch CLI");
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(!output.stderr.is_empty());
}
