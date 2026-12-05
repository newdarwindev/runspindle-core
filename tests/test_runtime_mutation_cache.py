"""Check shard-local dependency reuse without invoking Docker."""

import contextlib
import importlib.util
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Iterator
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]


class RuntimeMutationCacheTest(unittest.TestCase):
    def test_dependency_target_is_private_and_each_case_rebuilds(self) -> None:
        spec = importlib.util.spec_from_file_location(
            "runtime_mutation_cache_test", ROOT / "tools/check_runtime_mutations.py"
        )
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        # The existing direct script imports its sibling as a top-level module.
        from tools import mutation_target

        with (
            patch.object(sys, "path", sys.path.copy()),
            patch.dict(sys.modules, {"mutation_target": mutation_target}),
        ):
            spec.loader.exec_module(module)

        mounts = []
        phases = []
        seeds = []
        source_by_phase = []
        with tempfile.TemporaryDirectory() as parent:
            target = Path(parent) / "private-target"

            @contextlib.contextmanager
            def isolated(root: Path, name: str) -> Iterator[Path]:
                self.assertEqual(root, ROOT)
                self.assertEqual(name, "runtime-mutations")
                seeds.append(name)
                yield target

            def cargo(
                command: list[str], **kwargs: Any
            ) -> subprocess.CompletedProcess[str]:
                mounts_for_command = [
                    command[i + 1] for i, arg in enumerate(command) if arg == "-v"
                ]
                self.assertIn(f"{target}:/work/local/linux-target", mounts_for_command)
                source = next(
                    m for m in mounts_for_command if m.endswith(":/source:ro")
                )
                self.assertTrue(Path(source.removesuffix(":/source:ro")).is_dir())
                self.assertIn("--network", command)
                self.assertEqual(command[command.index("--network") + 1], "none")
                action = command[command.index("cargo") + 1]
                phases.append(action)
                source_by_phase.append(source)
                if action == "clean":
                    self.assertIn("runspindle-core", command)
                    self.assertTrue(kwargs["check"])
                    return subprocess.CompletedProcess(command, 0, "", "")
                self.assertIn("--locked", command)
                self.assertIn("--offline", command)
                self.assertEqual(source_by_phase[-2], source)
                mounts.append(source)
                return subprocess.CompletedProcess(
                    command, 1, f"test {command[-3]} ... FAILED", ""
                )

            output = io.StringIO()
            with (
                patch.object(
                    module,
                    "select",
                    return_value=("linux/x86_64", {"builder_image_id": "fixture"}),
                ),
                patch.object(module, "isolated_target", side_effect=isolated),
                patch.object(module.subprocess, "run", side_effect=cargo),
                contextlib.redirect_stdout(output),
            ):
                module.main()
        self.assertEqual(seeds, ["runtime-mutations"])
        self.assertEqual(phases, ["clean", "test"] * 5)
        self.assertEqual(len(set(mounts)), 5)
        report = json.loads(output.getvalue())
        self.assertEqual(report["status"], "passed")
        self.assertTrue(all(r["detected"] for r in report["mutations"]))
