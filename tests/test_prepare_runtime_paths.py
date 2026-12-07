"""Tests for isolated prepared-runtime Cargo storage selection."""

import os
import pathlib
import tempfile
import unittest
from unittest.mock import patch

from tools.prepare_temporal_runtime import ROOT, cargo_paths


BUILDS_UUID = "9ed2ab68-7a7c-4cf4-8c28-594742bcae0d"


class CargoPathTests(unittest.TestCase):
    def setUp(self) -> None:
        self.environment = patch.dict(os.environ)
        self.environment.start()
        self.addCleanup(self.environment.stop)
        for key in (
            "RUNSPINDLE_CARGO_HOME",
            "RUNSPINDLE_PREPARED_CARGO_TARGET_DIR",
            "RUNSPINDLE_BUILDS_UUID",
        ):
            os.environ.pop(key, None)

    def test_default_paths_remain_portable(self) -> None:
        with patch("pathlib.Path.is_mount", return_value=False):
            cargo_home, target = cargo_paths()
        self.assertEqual(cargo_home, pathlib.Path.home() / ".cargo")
        self.assertEqual(target, ROOT / "local/linux-target")

    def test_mounted_builds_volume_requires_overrides(self) -> None:
        with patch("pathlib.Path.is_mount", return_value=True):
            with self.assertRaisesRegex(RuntimeError, "requires explicit Cargo"):
                cargo_paths()

    def test_storage_overrides_require_all_three_values(self) -> None:
        os.environ["RUNSPINDLE_CARGO_HOME"] = "/srv/builds/cargo-home"
        with self.assertRaisesRegex(RuntimeError, "require Cargo home"):
            cargo_paths()

    def test_storage_overrides_must_use_the_builds_mount(self) -> None:
        os.environ.update(
            RUNSPINDLE_CARGO_HOME="/home/standard/.cargo",
            RUNSPINDLE_PREPARED_CARGO_TARGET_DIR="/srv/builds/target",
            RUNSPINDLE_BUILDS_UUID=BUILDS_UUID,
        )
        with patch(
            "tools.prepare_temporal_runtime.subprocess.check_output",
            return_value=BUILDS_UUID + "\n",
        ):
            with self.assertRaisesRegex(RuntimeError, "must reside on /srv/builds"):
                cargo_paths()

    def test_storage_overrides_check_mount_uuid_and_device(self) -> None:
        with tempfile.TemporaryDirectory(dir="/srv/builds/cargo") as directory:
            base = pathlib.Path(directory)
            cargo_home = base / "cargo-home"
            target = base / "target"
            os.environ.update(
                RUNSPINDLE_CARGO_HOME=str(cargo_home),
                RUNSPINDLE_PREPARED_CARGO_TARGET_DIR=str(target),
                RUNSPINDLE_BUILDS_UUID=BUILDS_UUID,
            )
            with patch(
                "tools.prepare_temporal_runtime.subprocess.check_output",
                return_value=BUILDS_UUID + "\n",
            ):
                self.assertEqual(cargo_paths(), (cargo_home, target))
            builds_device = pathlib.Path("/srv/builds").stat().st_dev
            self.assertEqual(cargo_home.stat().st_dev, builds_device)
            self.assertEqual(target.stat().st_dev, builds_device)

    def test_storage_overrides_reject_wrong_mount_uuid(self) -> None:
        with tempfile.TemporaryDirectory(dir="/srv/builds/cargo") as directory:
            base = pathlib.Path(directory)
            os.environ.update(
                RUNSPINDLE_CARGO_HOME=str(base / "cargo-home"),
                RUNSPINDLE_PREPARED_CARGO_TARGET_DIR=str(base / "target"),
                RUNSPINDLE_BUILDS_UUID="wrong-uuid",
            )
            with patch(
                "tools.prepare_temporal_runtime.subprocess.check_output",
                return_value=BUILDS_UUID + "\n",
            ):
                with self.assertRaisesRegex(RuntimeError, "not mounted"):
                    cargo_paths()


if __name__ == "__main__":
    unittest.main()
