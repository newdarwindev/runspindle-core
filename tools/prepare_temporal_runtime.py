#!/usr/bin/env python3
"""Explicit acquisition, followed by offline build. No service is started here."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pathlib
import re
import shutil
import stat
import subprocess
import sys
from typing import Any

ROOT = pathlib.Path(__file__).resolve().parents[1]
BUILDS_ROOT = pathlib.Path("/srv/builds")
sys.path.insert(0, str(ROOT))
from tools.prepared_builder import select  # noqa: E402


def run(args: list[Any], **kw: Any) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(map(str, args)),
        check=True,
        text=True,
        timeout=kw.pop("timeout", 1800),
        **kw,
    )


def sha(path: pathlib.Path) -> str:
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def source_hashes() -> dict[str, str]:
    paths = [ROOT / "Cargo.toml", ROOT / "Cargo.lock", ROOT / "temporal/toolchain.json"]
    paths += sorted((ROOT / "src").rglob("*.rs"))
    if (ROOT / "src/browser_fixture_peer.rs").is_file():
        paths += [
            ROOT / "tests/fixtures/browser_effect_peer.py",
            ROOT / "tests/fixtures/browser_source_pin.json",
        ]
    if (ROOT / "src/browser_chromium_fixture.rs").is_file():
        paths += [
            ROOT / "tests/fixtures/browser_chromium_peer.py",
            ROOT / "tests/fixtures/browser_chromium_source_pin.json",
        ]
    return {str(p.relative_to(ROOT)): sha(p) for p in paths}


def cargo_paths() -> tuple[pathlib.Path, pathlib.Path]:
    cargo_home_value = os.environ.get("RUNSPINDLE_CARGO_HOME")
    target_value = os.environ.get("RUNSPINDLE_PREPARED_CARGO_TARGET_DIR")
    uuid_value = os.environ.get("RUNSPINDLE_BUILDS_UUID")
    cargo_home = pathlib.Path(
        cargo_home_value or pathlib.Path.home() / ".cargo"
    ).resolve()
    target = pathlib.Path(target_value or ROOT / "local/linux-target").resolve()
    if not any((cargo_home_value, target_value, uuid_value)):
        if BUILDS_ROOT.is_mount():
            raise RuntimeError(
                "mounted /srv/builds requires explicit Cargo storage overrides"
            )
        return cargo_home, target
    if not all((cargo_home_value, target_value, uuid_value)):
        raise RuntimeError(
            "storage overrides require Cargo home, target directory, and builds UUID"
        )
    mount = BUILDS_ROOT.resolve(strict=True)
    actual_uuid = subprocess.check_output(
        ["findmnt", "-rn", "-M", str(mount), "-o", "UUID"], text=True
    ).strip()
    if actual_uuid != uuid_value:
        raise RuntimeError("the approved Cargo builds volume is not mounted")
    if not cargo_home.is_relative_to(mount) or not target.is_relative_to(mount):
        raise RuntimeError("Cargo home and target must reside on /srv/builds")
    if cargo_home.is_relative_to(target) or target.is_relative_to(cargo_home):
        raise RuntimeError("Cargo home and target must be separate")
    device = mount.stat().st_dev
    for path in (cargo_home, target):
        ancestor = path
        while not ancestor.exists():
            ancestor = ancestor.parent
        metadata = ancestor.stat()
        if not stat.S_ISDIR(metadata.st_mode):
            raise RuntimeError("Cargo path ancestor must be a directory")
        if metadata.st_dev != device:
            raise RuntimeError("Cargo paths are not on the mounted builds volume")
    for path in (cargo_home, target):
        path.mkdir(parents=True, exist_ok=True)
        if path.stat().st_dev != device:
            raise RuntimeError("Cargo paths are not on the mounted builds volume")
    return cargo_home, target


def verify_git_dependency(base: pathlib.Path, source: str) -> None:
    expected = source.rsplit("#", 1)[-1]
    if not re.fullmatch(r"[0-9a-f]{40}", expected):
        raise RuntimeError("dependency source lacks exact Git revision")
    actual = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=base, text=True
    ).strip()
    if actual != expected:
        raise RuntimeError("cached host checkout differs from locked revision")
    untracked = subprocess.check_output(
        ["git", "ls-files", "--others"], cwd=base, text=True
    ).splitlines()
    if any(path != ".cargo-ok" for path in untracked):
        raise RuntimeError("untracked files in pinned host checkout")
    for relative in subprocess.check_output(
        ["git", "ls-files"], cwd=base, text=True
    ).splitlines():
        expected_bytes = subprocess.check_output(
            ["git", "show", actual + ":" + relative], cwd=base
        )
        if (base / relative).read_bytes() != expected_bytes:
            raise RuntimeError("cached pinned host library bytes changed")


def prepare(
    directory: pathlib.Path | str,
    acquire: bool = False,
    features: str = "temporal-runtime",
    history_loss_observer: bool = False,
) -> dict[str, Any]:
    if history_loss_observer and (features != "delivery-runtime" or acquire):
        raise RuntimeError("history-loss preparation requires offline delivery-runtime")
    directory = pathlib.Path(directory).resolve()
    cargo_home, target = cargo_paths()
    directory.mkdir(parents=True, exist_ok=True)
    os.environ["CARGO_HOME"] = str(cargo_home)
    pins = json.loads((ROOT / "temporal/toolchain.json").read_text())
    architecture, selected = select(pins, require_image=False)
    deps = json.loads((ROOT / "docs/runtime-dependencies.json").read_text())
    if (
        deps["cargo_lock_sha256"] != sha(ROOT / "Cargo.lock")
        or len(deps["dependencies"]) < 200
    ):
        raise RuntimeError("dependency lock/license inventory not qualified")
    if acquire:
        run(["cargo", "fetch", "--locked"], cwd=ROOT)
    metadata = json.loads(
        subprocess.check_output(
            [
                "cargo",
                "metadata",
                "--locked",
                "--offline",
                "--all-features",
                "--format-version",
                "1",
            ],
            cwd=ROOT,
            text=True,
        )
    )
    for package in metadata["packages"]:
        base = pathlib.Path(package["manifest_path"]).parent
        row = next(
            (
                r
                for r in deps["dependencies"]
                if r["name"] == package["name"] and r["version"] == package["version"]
            ),
            None,
        )
        if package["name"] == "libsqlite3-sys":
            if not row or any(
                sha(base / p) != digest for p, digest in row["bundled_sources"].items()
            ):
                raise RuntimeError("bundled SQLite byte pin mismatch")
        if package["name"] == "runspindle-host":
            verify_git_dependency(base, package["source"])
    if sha(ROOT / "licenses/temporal-sdk-MIT.txt") != pins["sdk"]["license_sha256"]:
        raise RuntimeError("SDK license mismatch")
    builderfile = directory / "Dockerfile.builder"
    version = pins["protoc_debian_version"]
    if architecture == "linux/x86_64":
        builderfile.write_bytes(
            (ROOT / "temporal/builder-x64.Containerfile").read_bytes()
        )
    else:
        builderfile.write_text(
            f"FROM {pins['rust_image']}\nRUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler={version} libprotobuf-dev={version} && rm -rf /var/lib/apt/lists/*\n\nRUN rustup component add clippy --toolchain {pins['rust_version']}-aarch64-unknown-linux-gnu\n"
        )
    if sha(builderfile) != selected["builder_recipe_sha256"]:
        raise RuntimeError("builder recipe does not match reviewed pins")
    if acquire:
        # The acquisition phase alone can use the network.
        run(["docker", "pull", pins["rust_image"]])
        archive = directory / "sdk-rust-1.2.0.tar.gz"
        if not archive.exists():
            run(
                [
                    "curl",
                    "--fail",
                    "--location",
                    "--max-time",
                    "600",
                    "--retry",
                    "2",
                    pins["sdk"]["archive"],
                    "--output",
                    archive,
                ]
            )
        if sha(archive) != pins["sdk"]["archive_sha256"]:
            raise RuntimeError("SDK source archive mismatch")
        present = (
            subprocess.run(
                ["docker", "image", "inspect", selected["builder_image_id"]],
                capture_output=True,
            ).returncode
            == 0
        )
        if not present and architecture == "linux/x86_64":
            raise RuntimeError(
                "x64 builder must come from verified platform image closure"
            )
        if not present:
            run(
                [
                    "docker",
                    "build",
                    "--pull=false",
                    "-t",
                    "runspindle-core-builder:candidate",
                    "-f",
                    builderfile,
                    directory,
                ]
            )
            candidate = subprocess.check_output(
                [
                    "docker",
                    "image",
                    "inspect",
                    "runspindle-core-builder:candidate",
                    "--format",
                    "{{.Id}}",
                ],
                text=True,
            ).strip()
            if candidate != selected["builder_image_id"]:
                raise RuntimeError(
                    "acquired builder differs from reviewed immutable ID; qualification blocked"
                )
    _, selected = select(pins)
    builder = selected["builder_image_id"]
    if architecture == "linux/aarch64":
        run(
            ["docker", "image", "inspect", pins["rust_image"]],
            stdout=subprocess.DEVNULL,
        )
    protoc = subprocess.check_output(
        [
            "docker",
            "run",
            "--rm",
            "--pull",
            "never",
            "--network",
            "none",
            builder,
            "sha256sum",
            "/usr/bin/protoc",
        ],
        text=True,
    ).split()[0]
    if protoc != selected["protoc_sha256"]:
        raise RuntimeError("prepared protoc byte mismatch")
    clippy = subprocess.check_output(
        [
            "docker",
            "run",
            "--rm",
            "--pull",
            "never",
            "--network",
            "none",
            builder,
            "sha256sum",
            f"/usr/local/rustup/toolchains/{pins['rust_version']}-{selected['clippy_target']}/bin/clippy-driver",
        ],
        text=True,
    ).split()[0]
    if clippy != selected["clippy_driver_sha256"]:
        raise RuntimeError("prepared Clippy byte mismatch")
    archive = directory / "sdk-rust-1.2.0.tar.gz"
    if not archive.exists():
        archive.write_bytes(
            (ROOT / "local/upstream/sdk-rust-1.2.0.tar.gz").read_bytes()
        )
    if sha(archive) != pins["sdk"]["archive_sha256"]:
        raise RuntimeError("SDK source archive mismatch")
    # The prepared builder is always invoked by immutable image ID and without egress.
    target.mkdir(parents=True, exist_ok=True)
    registry = cargo_home / "registry"
    cargo_git = cargo_home / "git"
    registry.mkdir(parents=True, exist_ok=True)
    cargo_git.mkdir(parents=True, exist_ok=True)
    observer_source = ROOT / "examples/history_loss_observer.rs"
    observer_before = sha(observer_source) if history_loss_observer else None
    before_sources = source_hashes()
    run(
        [
            "docker",
            "run",
            "--rm",
            "--pull",
            "never",
            "--network",
            "none",
            "-v",
            f"{ROOT}:/work:ro",
            "-v",
            f"{target}:/work/local/linux-target",
            "-v",
            f"{registry}:/usr/local/cargo/registry:ro",
            "-v",
            f"{cargo_git}:/usr/local/cargo/git:ro",
            "-w",
            "/work",
            builder,
            "cargo",
            "build",
            "--locked",
            "--offline",
            "--features",
            features,
            "--target-dir",
            "local/linux-target",
            *(
                ["--bin", "temporal-runtime", "--example", "history_loss_observer"]
                if history_loss_observer
                else []
            ),
        ]
    )
    if before_sources != source_hashes():
        raise RuntimeError("source changed while building")
    binary = target / "debug/temporal-runtime"
    # Copy exact locked dependency notices to the local prepared artifact.
    metadata = json.loads(
        subprocess.check_output(
            [
                "cargo",
                "metadata",
                "--locked",
                "--offline",
                "--all-features",
                "--format-version",
                "1",
            ],
            cwd=ROOT,
            text=True,
        )
    )
    notice_dir = directory / "notices"
    notice_dir.mkdir(exist_ok=True)
    for package in metadata["packages"]:
        if package["name"] == "runspindle-core":
            continue
        base = pathlib.Path(package["manifest_path"]).parent
        for path in base.iterdir():
            if path.is_file() and path.name.upper().startswith(
                ("LICENSE", "NOTICE", "COPYING")
            ):
                dest = (
                    notice_dir / f"{package['name']}-{package['version']}-{path.name}"
                )
                dest.write_bytes(path.read_bytes())
    # Stable context path; manifests hash the exact image and binary, not a tag.
    (directory / "temporal-runtime").write_bytes(binary.read_bytes())
    (directory / "temporal-runtime").chmod(0o755)
    (directory / "runtime-dependencies.json").write_bytes(
        (ROOT / "docs/runtime-dependencies.json").read_bytes()
    )
    fingerprint = hashlib.sha256(
        json.dumps(source_hashes(), sort_keys=True).encode()
    ).hexdigest()
    labels = f"LABEL org.runspindle.source_sha256={fingerprint} org.runspindle.binary_sha256={sha(binary)} org.runspindle.cargo_lock_sha256={sha(ROOT / 'Cargo.lock')}\n"
    dockerfile = directory / "Dockerfile"
    runtime_base = pins["rust_image"]
    if architecture == "linux/x86_64":
        builder_digest = builder.removeprefix("sha256:")
        runtime_base = f"runspindle-core-builder:prepared-{builder_digest[:16]}"
        # BuildKit treats a bare sha256: value as a registry repository. Give it
        # a local alias, then verify that alias still resolves to the pinned ID.
        run(["docker", "image", "tag", builder, runtime_base])
        tagged_builder = subprocess.check_output(
            ["docker", "image", "inspect", runtime_base, "--format", "{{.Id}}"],
            text=True,
        ).strip()
        if tagged_builder != builder:
            raise RuntimeError("local builder tag does not resolve to the pinned image")
    dockerfile.write_text(
        f'FROM {runtime_base}\n{labels}COPY temporal-runtime /usr/local/bin/temporal-runtime\nCOPY notices /third-party-notices\nCOPY runtime-dependencies.json /third-party-notices/inventory.json\nENTRYPOINT ["/usr/local/bin/temporal-runtime"]\n'
    )
    runtime_tag = os.environ.get(
        "RUNSPINDLE_RUNTIME_IMAGE_TAG", "runspindle-core-runtime:prepared"
    )
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}", runtime_tag):
        raise RuntimeError("invalid prepared runtime image tag")
    run(
        [
            "docker",
            "build",
            "--network",
            "none",
            "--pull=false",
            "-t",
            runtime_tag,
            "-f",
            dockerfile,
            directory,
        ]
    )
    image = subprocess.check_output(
        [
            "docker",
            "image",
            "inspect",
            runtime_tag,
            "--format",
            "{{.Id}}",
        ],
        text=True,
    ).strip()
    manifest = {
        "schema_version": 1,
        "features": features,
        "evidence_class": "prepared_dependency_artifacts",
        "image_id": image,
        "builder_image_id": builder,
        "builder_architecture": architecture,
        "source_hashes": source_hashes(),
        "source_sha256": fingerprint,
        "binary_sha256": sha(binary),
        "cargo_lock_sha256": sha(ROOT / "Cargo.lock"),
        "sdk_revision": pins["sdk"]["revision"],
        "sdk_version": pins["sdk"]["version"],
        "rust_version": pins["rust_version"],
        "dependency_inventory_sha256": sha(ROOT / "docs/runtime-dependencies.json"),
        "isolation": "runtime must use platform internal network; no published ports; pull never",
        "operational_acceptance": "not_run",
    }
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    if history_loss_observer:
        if sha(observer_source) != observer_before:
            raise RuntimeError("observer source changed during preparation")
        executable = directory / "history-loss-observer"
        shutil.copyfile(target / "debug/examples/history_loss_observer", executable)
        executable.chmod(0o555)
        history_build_record = {
            "schema_version": 1,
            "runtime": manifest,
            "observer": {
                "source_sha256": observer_before,
                "binary_sha256": sha(executable),
                "builder_image_id": builder,
                "architecture": architecture,
            },
        }
        (directory / "history-loss-build.json").write_text(
            json.dumps(history_build_record, indent=2) + "\n"
        )
    print(json.dumps(manifest))
    return manifest


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--directory", default=str(ROOT / "local/runtime-prepared"))
    p.add_argument(
        "--acquire", action="store_true", help="explicit network preparation only"
    )
    p.add_argument(
        "--features",
        choices=[
            "temporal-runtime",
            "host-runtime",
            "host-runtime,artifact-store",
            "delivery-runtime",
            "verified-authority",
        ],
        default="temporal-runtime",
    )
    p.add_argument(
        "--history-loss-observer",
        action="store_true",
        help="also prepare the separate read-only diagnostic example",
    )
    a = p.parse_args()
    prepare(a.directory, a.acquire, a.features, a.history_loss_observer)
