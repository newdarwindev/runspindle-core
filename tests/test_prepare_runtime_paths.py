"""Tests for isolated prepared-runtime Cargo storage selection."""

import os
import pathlib
import stat
import tempfile
import unittest
from types import SimpleNamespace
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
        with tempfile.TemporaryDirectory() as directory:
            base = pathlib.Path(directory).resolve()
            mount = base / "builds"
            mount.mkdir()
            os.environ.update(
                RUNSPINDLE_CARGO_HOME=str(base / "outside"),
                RUNSPINDLE_PREPARED_CARGO_TARGET_DIR=str(mount / "target"),
                RUNSPINDLE_BUILDS_UUID=BUILDS_UUID,
            )
            with (
                patch("tools.prepare_temporal_runtime.BUILDS_ROOT", mount),
                patch(
                    "tools.prepare_temporal_runtime.subprocess.check_output",
                    return_value=BUILDS_UUID + "\n",
                ),
                self.assertRaisesRegex(RuntimeError, "must reside on /srv/builds"),
            ):
                cargo_paths()
            self.assertFalse((base / "outside").exists())
            self.assertEqual(list(mount.iterdir()), [])

    def test_storage_overrides_check_mount_uuid_and_device(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            mount = pathlib.Path(directory).resolve()
            cargo_home = mount / "cargo-home"
            target = mount / "target"
            os.environ.update(
                RUNSPINDLE_CARGO_HOME=str(cargo_home),
                RUNSPINDLE_PREPARED_CARGO_TARGET_DIR=str(target),
                RUNSPINDLE_BUILDS_UUID=BUILDS_UUID,
            )
            with (
                patch("tools.prepare_temporal_runtime.BUILDS_ROOT", mount),
                patch(
                    "tools.prepare_temporal_runtime.subprocess.check_output",
                    return_value=BUILDS_UUID + "\n",
                ) as findmnt,
            ):
                self.assertEqual(cargo_paths(), (cargo_home, target))
            findmnt.assert_called_once_with(
                ["findmnt", "-rn", "-M", str(mount), "-o", "UUID"], text=True
            )
            self.assertEqual(cargo_home.stat().st_dev, mount.stat().st_dev)
            self.assertEqual(target.stat().st_dev, mount.stat().st_dev)

    def test_storage_overrides_reject_wrong_mount_uuid(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            mount = pathlib.Path(directory).resolve()
            os.environ.update(
                RUNSPINDLE_CARGO_HOME=str(mount / "cargo-home"),
                RUNSPINDLE_PREPARED_CARGO_TARGET_DIR=str(mount / "target"),
                RUNSPINDLE_BUILDS_UUID="wrong-uuid",
            )
            with (
                patch("tools.prepare_temporal_runtime.BUILDS_ROOT", mount),
                patch(
                    "tools.prepare_temporal_runtime.subprocess.check_output",
                    return_value=BUILDS_UUID + "\n",
                ),
                self.assertRaisesRegex(RuntimeError, "not mounted"),
            ):
                cargo_paths()
            self.assertEqual(list(mount.iterdir()), [])


class CargoPathPreflightTests(unittest.TestCase):
    def test_mutations_require_separate_paths_on_approved_device(self) -> None:
        mount = pathlib.Path("/srv/builds")
        cases = (
            ("separate", mount / "home", mount / "target", 7, None, 2),
            (
                "nested",
                mount / "home",
                mount / "home" / "target",
                7,
                "must be separate",
                0,
            ),
            (
                "identical",
                mount / "home",
                mount / "home",
                7,
                "must be separate",
                0,
            ),
            (
                "wrong-device",
                mount / "home",
                mount / "target",
                8,
                "not on the mounted builds volume",
                0,
            ),
        )
        for label, home, target, target_device, error, writes in cases:
            with self.subTest(case=label):

                def fake_stat(path: pathlib.Path) -> SimpleNamespace:
                    return SimpleNamespace(
                        st_dev=target_device if path == target else 7,
                        st_mode=stat.S_IFDIR,
                    )

                with (
                    patch.dict(
                        os.environ,
                        {
                            "RUNSPINDLE_CARGO_HOME": str(home),
                            "RUNSPINDLE_PREPARED_CARGO_TARGET_DIR": str(target),
                            "RUNSPINDLE_BUILDS_UUID": BUILDS_UUID,
                        },
                    ),
                    patch.object(
                        pathlib.Path,
                        "resolve",
                        autospec=True,
                        side_effect=lambda path, **_: path,
                    ),
                    patch.object(pathlib.Path, "exists", return_value=True),
                    patch.object(
                        pathlib.Path,
                        "stat",
                        autospec=True,
                        side_effect=fake_stat,
                    ),
                    patch.object(pathlib.Path, "mkdir") as mkdir,
                    patch(
                        "tools.prepare_temporal_runtime.subprocess.check_output",
                        return_value=BUILDS_UUID,
                    ),
                ):
                    if error is None:
                        self.assertEqual(cargo_paths(), (home, target))
                    else:
                        with self.assertRaisesRegex(RuntimeError, error):
                            cargo_paths()
                    self.assertEqual(mkdir.call_count, writes)

    def test_missing_paths_require_directory_ancestors_before_mkdir(self) -> None:
        mount = pathlib.Path("/srv/builds")
        home = mount / "home"
        target_parent = mount / "targets"
        target = target_parent / "current"
        for parent_mode in (stat.S_IFDIR, stat.S_IFREG):
            with self.subTest(parent_mode=parent_mode):
                created: set[pathlib.Path] = set()

                def fake_stat(path: pathlib.Path) -> SimpleNamespace:
                    return SimpleNamespace(
                        st_dev=7,
                        st_mode=parent_mode if path == target_parent else stat.S_IFDIR,
                    )

                def exists(path: pathlib.Path) -> bool:
                    return path in {mount, target_parent} or path in created

                def mkdir(path: pathlib.Path, **_: bool) -> None:
                    created.add(path)

                with (
                    patch.dict(
                        os.environ,
                        {
                            "RUNSPINDLE_CARGO_HOME": str(home),
                            "RUNSPINDLE_PREPARED_CARGO_TARGET_DIR": str(target),
                            "RUNSPINDLE_BUILDS_UUID": BUILDS_UUID,
                        },
                    ),
                    patch.object(
                        pathlib.Path,
                        "resolve",
                        autospec=True,
                        side_effect=lambda path, **_: path,
                    ),
                    patch.object(
                        pathlib.Path, "exists", autospec=True, side_effect=exists
                    ),
                    patch.object(
                        pathlib.Path, "stat", autospec=True, side_effect=fake_stat
                    ),
                    patch.object(
                        pathlib.Path, "mkdir", autospec=True, side_effect=mkdir
                    ),
                    patch(
                        "tools.prepare_temporal_runtime.subprocess.check_output",
                        return_value=BUILDS_UUID,
                    ),
                ):
                    if parent_mode == stat.S_IFDIR:
                        self.assertEqual(cargo_paths(), (home, target))
                        self.assertEqual(created, {home, target})
                    else:
                        with self.assertRaisesRegex(
                            RuntimeError, "ancestor must be a directory"
                        ):
                            cargo_paths()
                        self.assertFalse(created)


if __name__ == "__main__":
    unittest.main()
