//! The offline command must validate the entire batch, even in a shell
//! with an unusable master token.

use std::process::Command;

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
