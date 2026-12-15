"""Preserve existing acceptance triggers and clean-checkout prerequisites."""

import importlib
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


class WorkflowPrerequisites(unittest.TestCase):
    def test_existing_acceptance_still_runs_on_main_push(self) -> None:
        workflow = (ROOT / ".github/workflows/orchestration-test.yml").read_text()
        self.assertRegex(workflow, r"(?m)^  push:\n    branches: \[main\]$")
        self.assertIn("  workflow_dispatch:", workflow)
        # BaseLoader preserves both the literal "on" key and scalar strings.
        yaml = importlib.import_module("yaml")
        document: object = yaml.load(workflow, Loader=yaml.BaseLoader)
        if not isinstance(document, dict):
            self.fail("the workflow must be a mapping")
        self.assertEqual(
            document["on"], {"push": {"branches": ["main"]}, "workflow_dispatch": ""}
        )
        self.assertEqual(document["permissions"], {"contents": "read"})
        self.assertEqual(set(document["jobs"]), {"acceptance-temporal-contracts"})
        job = document["jobs"]["acceptance-temporal-contracts"]
        self.assertEqual(set(job), {"runs-on", "timeout-minutes", "steps"})
        self.assertEqual(
            job["runs-on"],
            ["self-hosted", "linux", "x64", "runspindle-isolated", "strix"],
        )
        self.assertEqual(job["timeout-minutes"], "10")
        core, platform, candidate = job["steps"]
        checkout = "actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683"
        self.assertEqual(
            core, {"uses": checkout, "with": {"persist-credentials": "false"}}
        )
        self.assertEqual(set(platform), {"name", "uses", "with"})
        self.assertEqual(platform["uses"], checkout)
        self.assertEqual(
            platform["with"],
            {
                "repository": "newdarwindev/runspindle-platform",
                "ref": "da937c5b08ac8c310d226b432c5c46f673699739",
                "path": "platform",
                "persist-credentials": "false",
            },
        )
        self.assertEqual(set(candidate), {"name", "shell", "run"})
        self.assertEqual(candidate["shell"], "bash")
        # Pin the invocation and failure propagation as a single reviewed block.
        # A second invocation, fixture-only flags or an unconditional exit cannot pass.
        report = '"$RUNNER_TEMP/orchestration-temporal-receipt.json"'
        self.assertEqual(
            candidate["run"].splitlines(),
            [
                "set +e",
                "python3 tools/orchestration_candidate.py \\",
                '  --platform "$GITHUB_WORKSPACE/platform" \\',
                f"  --report {report}",
                "status=$?",
                f"if test -f {report}; then",
                f'  cat {report} >> "$GITHUB_STEP_SUMMARY" || status=$?',
                "else",
                "  status=1",
                "fi",
                'exit "$status"',
            ],
        )
