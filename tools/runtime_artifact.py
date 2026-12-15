"""Verify committed source/binary/image binding without executing the image."""

from __future__ import annotations

import hashlib
import json
import pathlib
import subprocess
import tempfile
import uuid
from typing import TYPE_CHECKING, Any, Callable, cast

if TYPE_CHECKING:
    from tools.history_loss_build import HistoryBuild


def validate(
    root: pathlib.Path,
    prepared: str | pathlib.Path,
    *,
    history_record: HistoryBuild | None = None,
    candidate_manifest: str | pathlib.Path | None = None,
    runner: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run,
    inspect_image: bool = True,
    inspect_binary: bool = True,
) -> dict[str, Any]:
    root = pathlib.Path(root)
    if candidate_manifest is not None:
        declared = json.loads(pathlib.Path(candidate_manifest).read_text())
    elif history_record is not None:
        declared = history_record.runtime
    else:
        declared = json.loads((root / "docs/runtime-build.json").read_text())
    manifest = json.loads((pathlib.Path(prepared) / "manifest.json").read_text())
    if history_record is not None and manifest != declared:
        raise RuntimeError(
            "prepared manifest differs from the pinned history-loss record"
        )
    fields = [
        "image_id",
        "binary_sha256",
        "source_hashes",
        "dependency_inventory_sha256",
    ]
    for field in fields:
        if declared[field] != manifest[field]:
            raise RuntimeError(
                f"prepared artifact differs from committed build record: {field}"
            )
    paths = [
        root / "Cargo.toml",
        root / "Cargo.lock",
        root / "temporal/toolchain.json",
        *sorted((root / "src").rglob("*.rs")),
    ]
    if (root / "src/browser_fixture_peer.rs").is_file():
        paths += [
            root / "tests/fixtures/browser_effect_peer.py",
            root / "tests/fixtures/browser_source_pin.json",
        ]
    if (root / "src/browser_chromium_fixture.rs").is_file():
        paths += [
            root / "tests/fixtures/browser_chromium_peer.py",
            root / "tests/fixtures/browser_chromium_source_pin.json",
        ]
    source_hashes = {
        str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in paths
    }
    if source_hashes != declared["source_hashes"]:
        raise RuntimeError("prepared artifact source differs from this checkout")
    inventory = hashlib.sha256(
        (root / "docs/runtime-dependencies.json").read_bytes()
    ).hexdigest()
    if inventory != declared["dependency_inventory_sha256"]:
        raise RuntimeError("dependency inventory mismatch")
    image = declared["image_id"]
    if history_record is not None:
        history_record.require_current(root)
    if inspect_image:
        metadata_result = runner(
            ["docker", "image", "inspect", image],
            text=True,
            capture_output=True,
            timeout=30,
            check=True,
        )
        metadata = json.loads(metadata_result.stdout)[0]
        labels = metadata["Config"]["Labels"]
        expected = {
            "org.runspindle.source_sha256": hashlib.sha256(
                json.dumps(source_hashes, sort_keys=True).encode()
            ).hexdigest(),
            "org.runspindle.binary_sha256": declared["binary_sha256"],
            "org.runspindle.cargo_lock_sha256": source_hashes["Cargo.lock"],
        }
        if metadata["Id"] != image or any(
            labels.get(k) != v for k, v in expected.items()
        ):
            raise RuntimeError("prepared image ID or source/binary labels mismatch")
    if inspect_binary:
        container = f"runspindle-core-inspect-{uuid.uuid4().hex}"
        try:
            runner(
                [
                    "docker",
                    "create",
                    "--pull",
                    "never",
                    "--network",
                    "none",
                    "--name",
                    container,
                    image,
                ],
                check=True,
                capture_output=True,
                timeout=30,
            )
            with tempfile.TemporaryDirectory(prefix="core-binary-inspect-") as tmp:
                path = pathlib.Path(tmp) / "temporal-runtime"
                runner(
                    [
                        "docker",
                        "cp",
                        f"{container}:/usr/local/bin/temporal-runtime",
                        str(path),
                    ],
                    check=True,
                    capture_output=True,
                    timeout=30,
                )
                if (
                    hashlib.sha256(path.read_bytes()).hexdigest()
                    != declared["binary_sha256"]
                ):
                    raise RuntimeError("actual prepared executable bytes mismatch")
        finally:
            runner(
                ["docker", "rm", "-f", container],
                capture_output=True,
                check=True,
                timeout=30,
            )
            absent = runner(
                ["docker", "inspect", container],
                capture_output=True,
                timeout=30,
                check=False,
            )
            if absent.returncode == 0:
                raise RuntimeError("binary inspection container leaked")
    return cast(dict[str, Any], manifest)
