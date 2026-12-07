"""Log-only timing, separate from exact required-check receipts."""

from __future__ import annotations

import base64
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import ExitStack, redirect_stderr
from pathlib import Path
from unittest.mock import patch

from tools import partition_validation as gate


class PartitionTimingTests(unittest.TestCase):
    def test_ci_entrypoint_emits_timing_without_changing_gate_receipt(self) -> None:
        manifest, *_ = gate.manifests()
        check_id = manifest["partitions"]["quality"][0]
        value = {
            "checks": [
                {
                    "id": check_id,
                    "status": "passed",
                    "wall_seconds": 0.123,
                    "output": "private-canary",
                }
            ],
            "status": "passed",
        }
        with tempfile.TemporaryDirectory() as temporary, ExitStack() as stack:
            output = Path(temporary) / "github-output"
            stack.enter_context(
                patch.object(
                    sys,
                    "argv",
                    ["partition_validation.py", "quality", "--output", str(output)],
                )
            )
            stack.enter_context(
                patch.dict(os.environ, {"GITHUB_SHA": "a" * 40, "GITHUB_RUN_ID": "1"})
            )
            stack.enter_context(patch.object(gate, "source_sha", return_value="a" * 40))
            stack.enter_context(
                patch.object(
                    gate, "guest_identity", return_value={"image_sha256": "f" * 64}
                )
            )
            stack.enter_context(patch.object(gate, "receipt", return_value=value))
            stack.enter_context(
                patch(
                    "tools.partition_validation.time.monotonic_ns",
                    side_effect=[0, 4_000_000, 131_000_000],
                )
            )
            log = stack.enter_context(redirect_stderr(io.StringIO()))
            self.assertEqual(gate.cli(), 0)
            encoded = output.read_text().removeprefix("receipt=").strip()
            self.assertEqual(json.loads(base64.b64decode(encoded)), value)
        self.assertNotIn("private-canary", log.getvalue())
        timing = json.loads(log.getvalue())
        self.assertEqual(timing["event"], "partition_timing")
        self.assertEqual((timing["binding_ms"], timing["body_ms"]), (4, 127))
        self.assertEqual(
            timing["configured_checks"][0], {"id": check_id, "elapsed_ms": 123}
        )
        self.assertIsNone(timing["configured_checks"][1]["elapsed_ms"])

    def test_unmeasured_and_nonfinite_checks_are_not_zero_or_credited(self) -> None:
        timing = gate.timing_record(
            "quality",
            ["positive", "missing", "unsafe", "boolean", "negative"],
            [
                {"id": "positive", "wall_seconds": 0.001},
                {"id": "unsafe", "wall_seconds": float("inf")},
                {"id": "boolean", "wall_seconds": False},
                {"id": "negative", "wall_seconds": -1},
                {"id": "unconfigured-private"},
            ],
            0,
            0,
        )
        self.assertEqual(
            [row["elapsed_ms"] for row in timing["configured_checks"]],
            [1, None, None, None, None],
        )
        self.assertNotIn("unconfigured-private", json.dumps(timing))
