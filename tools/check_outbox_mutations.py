#!/usr/bin/env python3
"""A fabricated send acknowledgement must fail without independent readback."""

import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools.mutation_target import isolated_target  # noqa: E402
from tools.prepared_builder import select  # noqa: E402

source = (ROOT / "src/outbox.rs").read_text()
pins = json.loads((ROOT / "temporal/toolchain.json").read_text())
_, builder = select(pins)
settlement_commit = "tx.commit()?;\n        Ok(DeliverySnapshot {\n            request: old.request.clone(),"
acceptance_before_reservation = (
    "self.store.accepted(&request.accepted)?;\n        let tx = self"
)
mutations = [
    (
        "reserve-after-whole-store-loss",
        "missing_whole_store_rejects_old_request_without_reserving_or_resending",
        {acceptance_before_reservation: "let tx = self"},
    ),
    (
        "claim-delivery-after-failed-settlement-commit",
        "refused_wal_write_preserves_reservation_and_delivery_across_reopen",
        {
            settlement_commit: settlement_commit.replace(
                "tx.commit()?;", "let _ = tx.commit();"
            )
        },
    ),
    (
        "receipt-request-binding",
        "forged_receipt_bindings_for_unchanged_request_never_establish_delivery",
        {
            "&self.request == request && valid_id(&self.receipt_id)": "valid_id(&self.receipt_id)"
        },
    ),
    (
        "missing-journal-recreated",
        "missing_journal_blocks_fresh_process_without_resend",
        {
            "durable::require_schema(&tx, OUTBOX_SCHEMA)?;": "durable::create_schema(&tx, OUTBOX_SCHEMA)?;"
        },
    ),
    (
        "ignore-retained-reservation-binding",
        "opened_outbox_checks_reservation_record_before_lookup",
        {
            "row.as_ref().map(|row| &row.0) == retained.as_ref()": "{ let _ = &retained; true }",
        },
    ),
    (
        "fabricated-receipt",
        "fabricated_delivery_receipts_do_not_pass_readback",
        {"if observed.len() == 1 && observed[0] == reply {": "if true {"},
    ),
    (
        "resolution-authority",
        "conflict_resolution_requires_separate_authority_and_exact_readback",
        {"resolver.verify_resolution(resolution)": "true"},
    ),
    (
        "readback-authority",
        "revocation_during_readback_cannot_settle_delivery",
        {"authority.verify(request)": "true", "authority.verify(&old.request)": "true"},
    ),
]
expected_anchors = {
    settlement_commit: 1,
    acceptance_before_reservation: 1,
    "&self.request == request && valid_id(&self.receipt_id)": 1,
    "durable::require_schema(&tx, OUTBOX_SCHEMA)?;": 1,
    "row.as_ref().map(|row| &row.0) == retained.as_ref()": 1,
    "if observed.len() == 1 && observed[0] == reply {": 1,
    "resolver.verify_resolution(resolution)": 4,
    "authority.verify(request)": 12,
    "authority.verify(&old.request)": 1,
}
observed = []
# Keep one private dependency target; clean the component before every mutant.
# Each mutated source and behavioral verdict remains independent.
with isolated_target(ROOT, "outbox-mutations") as target:
    for name, case, replacements in mutations:
        mutated = source
        for old, new in replacements.items():
            if mutated.count(old) != expected_anchors[old]:
                raise AssertionError("mutation anchor drift: " + name)
            mutated = mutated.replace(old, new)
        with tempfile.TemporaryDirectory(prefix="core-receipt-mutation-") as directory:
            root = pathlib.Path(directory)
            for item in ("Cargo.toml", "Cargo.lock", "src", "tests", "examples"):
                p = ROOT / item
                q = root / item
                shutil.copytree(p, q) if p.is_dir() else shutil.copyfile(p, q)
            (root / "src/outbox.rs").write_text(mutated)
            prefix = [
                "docker",
                "run",
                "--rm",
                "--pull",
                "never",
                "--network",
                "none",
                "--user",
                f"{os.getuid()}:{os.getgid()}",
                "-v",
                f"{root}:/source:ro",
                "-v",
                f"{target}:/work/local/linux-target",
                "-v",
                f"{pathlib.Path.home()}/.cargo/registry:/usr/local/cargo/registry:ro",
                "-v",
                f"{pathlib.Path.home()}/.cargo/git:/usr/local/cargo/git:ro",
                "-w",
                "/source",
                builder["builder_image_id"],
            ]
            subprocess.run(
                prefix
                + [
                    "cargo",
                    "clean",
                    "-p",
                    "runspindle-core",
                    "--target-dir",
                    "/work/local/linux-target",
                ],
                check=True,
                capture_output=True,
                text=True,
                timeout=60,
            )
            run = subprocess.run(
                prefix
                + [
                    "cargo",
                    "test",
                    "--locked",
                    "--offline",
                    "--features",
                    "delivery-runtime",
                    "--target-dir",
                    "/work/local/linux-target",
                    "--test",
                    "outbox",
                    case,
                    "--",
                    "--exact",
                ],
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                timeout=300,
            )
            if not (
                run.returncode
                and f"test {case} ... FAILED" in run.stdout
                and "could not compile" not in run.stdout
                and (
                    name != "reserve-after-whole-store-loss"
                    or "rebuilt store recorded outbox for the old request" in run.stdout
                )
                and (
                    name != "claim-delivery-after-failed-settlement-commit"
                    or "a refused WAL commit must not report successful delivery"
                    in run.stdout
                )
            ):
                raise AssertionError(run.stdout[-5000:])
            observed.append(
                {"mutation": name, "test": case, "behavioral_failure_observed": True}
            )
print(
    json.dumps(
        {
            "status": "passed",
            "evidence_class": "component_mutation",
            "mutations": observed,
            "qualification_target_unchanged": True,
        }
    )
)
