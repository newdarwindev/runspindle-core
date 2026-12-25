#[test]
fn rust_ci_uses_its_exact_attempt_label() {
    let workflow = include_str!("../.github/workflows/rust-ci.yml");
    assert!(workflow.contains(
        "runs-on: [\"${{ format('runspindle-strix-direct-{0}-{1}-component-contracts', github.run_id, github.run_attempt) }}\"]"
    ));
    assert!(!workflow.contains("runs-on: [self-hosted, linux, x64, runspindle-isolated, strix]"));
}

#[test]
fn orchestration_acceptance_remains_blocked() {
    let workflow = include_str!("../.github/workflows/orchestration-test.yml");
    assert!(workflow.contains("acceptance-blocked:"));
    assert!(workflow.contains("python3 tools/acceptance_gate.py orchestration-test"));
}
