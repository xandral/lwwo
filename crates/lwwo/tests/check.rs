//! Offline commands work even in a shell with an unusable master token.

use std::process::Command;

#[test]
fn init_writes_a_valid_manual_workflow_and_preserves_existing_files() {
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_lwwo"))
            .current_dir(dir.path())
            .env("LWWO_TOKEN", "invalid")
            .args(args)
            .output()
            .unwrap()
    };
    let created = run(&["init"]);
    assert!(created.status.success());
    assert!(String::from_utf8_lossy(&created.stdout).contains("lwwo local hello.yaml"));
    let checked = run(&["check", "hello.yaml"]);
    assert!(checked.status.success());
    let text = String::from_utf8(checked.stdout).unwrap();
    assert!(text.contains("finish <- greet"));
    assert!(text.contains("schedule: manual"));

    let path = dir.path().join("hello.yaml");
    std::fs::write(&path, "edited").unwrap();
    let again = run(&["init"]);
    assert!(!again.status.success());
    assert!(String::from_utf8_lossy(&again.stderr).contains("already exists"));
    assert_eq!(std::fs::read_to_string(path).unwrap(), "edited");

    assert!(run(&["init", "new workflow.yaml"]).status.success());
    assert!(run(&["check", "new workflow.yaml"]).status.success());
    let link = dir.path().join("link.yaml");
    std::os::unix::fs::symlink("missing.yaml", &link).unwrap();
    assert!(!run(&["init", "link.yaml"]).status.success());
    assert!(!dir.path().join("missing.yaml").exists());
    assert!(!dir.path().join("lwwo-data").exists());
}

#[test]
fn check_reports_every_file_and_fails_the_batch_if_any_file_is_invalid() {
    let output = Command::new(env!("CARGO_BIN_EXE_lwwo"))
        .env("LWWO_TOKEN", "invalid")
        .args([
            "check",
            "missing.yaml",
            "../../examples/dags/etl_sales.yaml",
            "Cargo.toml",
            "--next",
            "2",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("etl_sales.yaml: OK  etl_sales"));
    assert_eq!(stdout.matches("  next: ").count(), 2);
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("missing.yaml: cannot read file"));
    assert!(stderr.contains("Cargo.toml: invalid DAG"));
}
