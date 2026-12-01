#!/usr/bin/env python3
"""Dependency-free structural checks. Passing is not product acceptance."""

import hashlib
import json
import pathlib
import re

root = pathlib.Path(__file__).resolve().parents[1]
required = [
    "README.md",
    "AGENTS.md",
    "component.json",
    "specs/README.md",
    "provenance.json",
    "STATUS.json",
]
for name in required:
    assert (root / name).is_file(), f"Missing {name}"
c = json.loads((root / "component.json").read_text())
s = json.loads((root / "STATUS.json").read_text())
assert c["stage"] == s["stage"]
assert (c["stage"], s["implementation"]) in {
    ("scaffold", "not_implemented"),
    ("contract_candidate", "partial_contract_model"),
    ("temporal_development_candidate", "partial_temporal_development_runtime"),
}
if c["stage"] in ["contract_candidate", "temporal_development_candidate"]:
    for name in [
        "src/identity.rs",
        "src/artifact.rs",
        "tests/contracts.rs",
        "specs/contracts.md",
        "docs/IMPLEMENTATION_EVIDENCE.md",
    ]:
        assert (root / name).is_file(), f"Missing {name}"
    assert s["contract_tests"] in ["not_run", "passed", "failed"]
    for name in ["native_activation", "external_effects"]:
        assert s[name] == "not_implemented"
    if c["stage"] == "temporal_development_candidate":
        assert s["temporal_integration"] == "locally_tested_pinned_development_server"
        for name in [
            "Cargo.lock",
            "src/runtime.rs",
            "specs/runtime.md",
            "docs/runtime-build.json",
            "docs/runtime-tests.json",
            "temporal/toolchain.json",
        ]:
            assert (root / name).is_file(), f"Missing {name}"
    else:
        assert s["temporal_integration"] == "not_implemented"
assert s["live_acceptance"] == "not_run"
p = json.loads((root / "provenance.json").read_text())
for item in p["sources"]:
    assert re.fullmatch(r"SRC-[0-9]{3}", item["source_id"])
    assert item["status"] in ["adapted_spec", "pending_review", "reference_only"]
direct_workflow_hashes = {
    "validation.yml": "ec2e57b254a00e803a08d291d26a956199e5c798d5fe3164fc062627d2466a8d",
    "rust-ci.yml": "fba3fe12f4ce1b5cdac0da309b44f3c7922742d6aa19011f8275b89a763d328b",
}
for path in (root / ".github/workflows").glob("*.yml"):
    text = path.read_text()
    lanes = re.findall(r"^\s*runs-on:\s*(.+)$", text, re.MULTILINE)
    allowed_lanes = {
        "[self-hosted, linux, x64, runspindle-isolated, strix]",
        "[self-hosted, linux, ARM64, runspindle-isolated, macbook]",
        "[self-hosted, macOS, ARM64, runspindle-isolated, macbook]",
    }
    workflow_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    direct_workflow = workflow_hash == direct_workflow_hashes.get(path.name)
    assert lanes and (
        direct_workflow or all(lane in allowed_lanes for lane in lanes)
    ), path
    assert "pull_request_target:" not in text and "pull_request:" not in text, path
    assert "persist-credentials: false" in text, path
    assert "contents: read" in text, path
    for action in re.findall(r"uses:\s*([^\s]+)", text):
        assert re.fullmatch(r"[A-Za-z0-9_./-]+@[0-9a-f]{40}", action), (path, action)
    assert (
        "ubuntu-latest" not in text
        and "macos-latest" not in text
        and "windows-latest" not in text
    ), path
print(
    json.dumps(
        {
            "status": "passed",
            "evidence_class": "scaffold_structure",
            "repository": c["repository"],
            "product_acceptance": "not_run",
        },
        sort_keys=True,
    )
)
