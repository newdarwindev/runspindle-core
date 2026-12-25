"""Fail-closed local-only identity and teardown checks for the pinned Temporal lane.

This module never builds, pulls, loads, tags, or prunes images. The test harness
may use it only after an explicit local-only opt-in. It deliberately does not
change Platform's architecture qualification policy.
"""

from __future__ import annotations

import hashlib
import json
import os
import pathlib
import re
import shutil
import signal
import subprocess
import tarfile
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime
from typing import Any, Callable, Iterable

CORE_BASE = "2e93772b548c257225cc7750350a52a3a9d61d21"
PLATFORM_COMMIT = "da937c5b08ac8c310d226b432c5c46f673699739"
PLATFORM_LANE_SHA256 = (
    "f8c2a6f698282fb1376f8fba236024d2140161bacb277d8849b45d2fa8d86cfb"
)
PLATFORM_PINS_SHA256 = (
    "8318dcd9ecd49755203d45caf3b8b444b01b0f8358fc292be9a61ecb8519772e"
)
PLATFORM_PREPARED_SHA256 = (
    "f0dc8ca20763bc4020f784ec8178f08ff81c2238aa31b244154784c148d9ce56"
)
PLATFORM_IMAGE_ID = (
    "sha256:244369c64ef20ca99c237cf19dd6b9a713b2d1855024797cf84377183c4cb8d9"
)
CORE_IMAGE_ID = (
    "sha256:e4877c46237ac3a904015d41412ec982771d38e36b95d5105b9acf423d29c4c1"
)
BUILDER_IMAGE_ID = (
    "sha256:58997199116d9c2d765803753fce17a910d9b1c0f92b8c1519b5e9f64d1dbdcb"
)
PRIOR_LOCAL_RECEIPT_SHA256 = (
    "1b28f6ee302400c1fd2dd5ec0dbda5ec354aff2361362f992a4fb550a8c834a7"
)
EXPECTED_CONTEXT = "default"
EXPECTED_DAEMON_ID = "e40a2735-7c93-4142-b3ab-1784b819cb9e"
EXPECTED_DOCKER_ROOT = "/var/lib/docker"
MIN_ROOT_FREE_BYTES = 30 * 1024**3
RUN_DEADLINE_SECONDS = 600
CLEANUP_BUDGET_SECONDS = 90
CLEANUP_GRACE_SECONDS = CLEANUP_BUDGET_SECONDS + 5
CLEANUP_FINAL_WAIT_SECONDS = 3
CLI_VERSION = "temporal version 1.10.0 (Server 1.32.2, UI 2.56.1)"
CLI_ARCHIVE_SHA256 = "521f461f3d108902763bb71e85cd0fd382dc9357b59604ae03da6ae734d16890"
CLI_BINARY_SHA256 = "6968c86c97d91d4b49e19c0c9b0842bfb5eb2d356f22b989006d1e09164eab5b"
CLI_LICENSE_SHA256 = "692992f9a78f825b332d03f9b98aeb6cd5823ae884572af02e79f17327aa0612"
CLI_CHECKSUMS_SHA256 = (
    "2e551f88324ca3d8fe99f313f1f6e3a0c6d94140d48018876b81b0d4c1e334d7"
)
EMBEDDED_SERVER_LICENSE_SHA256 = (
    "6aab9afd99ceb1dcaf6a0d91386b46baef9bce17ae4006044e0f231e31430b69"
)
CLI_ARCHIVE_BYTES = 38_337_871
BUILDER_ARCHIVE_SHA256 = (
    "9e872bae015df2787ef50be0a1fcd5d96b0f3f2a2f5b11414ef388f1dd61527c"
)
BUILDER_ARCHIVE_BYTES = 621_462_027
PINNED_REFERENCE = re.compile(r"sha256:[0-9a-f]{64}\Z")
RUN_VALUE_FLAGS = {
    "--pull",
    "--name",
    "--network",
    "--cap-drop",
    "--security-opt",
    "--pids-limit",
    "--memory",
    "--cpus",
    "--tmpfs",
    "--label",
    "--env",
    "--mount",
    "--network-alias",
    "--restart",
    "--log-driver",
    "--log-opt",
}
RUN_BOOLEAN_FLAGS = {"--detach", "--read-only"}


class LocalNoRebuildError(RuntimeError):
    """A local no-rebuild prerequisite or readback failed closed."""


def confirmed_absent(
    kind: str, name: str, result: subprocess.CompletedProcess[str]
) -> bool:
    """Only an exact missing-resource response proves absence, even during cleanup."""
    if result.returncode != 1 or result.stdout.strip() not in ("", "[]"):
        return False
    messages = {
        f"Error: No such {kind}: {name}",
        f"Error response from daemon: No such {kind}: {name}",
    }
    if kind == "container":
        messages.add(f"Error: No such object: {name}")
    elif kind == "network":
        messages.add(f"Error response from daemon: network {name} not found")
    elif kind == "volume":
        messages.add(f"Error response from daemon: get {name}: no such volume")
    return result.stderr.strip() in messages


def remaining_seconds(deadline: float, *, cleanup: bool = False) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0 and not cleanup:
        raise LocalNoRebuildError("shared local fixture deadline expired")
    return max(0.05, remaining)


def supervise_process_group(
    command: list[str],
    *,
    deadline: float,
    cleanup_grace: float = CLEANUP_GRACE_SECONDS,
    final_wait: float = CLEANUP_FINAL_WAIT_SECONDS,
    popen_factory: Callable[..., Any] = subprocess.Popen,
    event: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Run one owned child group; timeout/cancellation always return failure."""
    remaining = remaining_seconds(deadline)
    child = popen_factory(
        command,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
        close_fds=True,
    )
    result: dict[str, Any] = {"pid": child.pid, "status": "unknown"}

    def record(row: dict[str, Any]) -> None:
        if event is not None:
            event(row)

    try:
        child.wait(timeout=remaining)
        result.update(status="completed", returncode=child.returncode)
        return result
    except subprocess.TimeoutExpired:
        result["status"] = "deadline_expired"
        record({"type": "supervisor", "status": "deadline_expired", "pid": child.pid})
    except BaseException as exc:
        result["status"] = "interrupted"
        result["interrupt_type"] = type(exc).__name__
        record(
            {
                "type": "supervisor",
                "status": "interrupted",
                "pid": child.pid,
                "interrupt_type": type(exc).__name__,
            }
        )
    try:
        os.killpg(child.pid, signal.SIGTERM)
        result["graceful_signal"] = "SIGTERM"
    except ProcessLookupError:
        pass
    except OSError:
        result["graceful_signal"] = "unavailable"
    try:
        child.wait(timeout=max(0.05, cleanup_grace))
        result["cleanup_opportunity"] = "child_exited_after_SIGTERM"
        result["returncode"] = child.returncode
        record(
            {
                "type": "supervisor",
                "status": result["cleanup_opportunity"],
                "pid": child.pid,
            }
        )
        return result
    except subprocess.TimeoutExpired:
        result["cleanup_opportunity"] = "grace_expired"
    except BaseException as exc:
        result["cleanup_opportunity"] = "wait_interrupted"
        result["wait_interrupt_type"] = type(exc).__name__
    try:
        os.killpg(child.pid, signal.SIGKILL)
        result["final_fallback"] = "SIGKILL"
    except ProcessLookupError:
        result["final_fallback"] = "already_exited"
    except OSError:
        result["final_fallback"] = "signal_failed"
    try:
        child.wait(timeout=max(0.05, final_wait))
        result["reaped"] = child.returncode is not None
        result["returncode"] = child.returncode
    except (subprocess.TimeoutExpired, BaseException) as exc:
        result["reaped"] = False
        result["final_wait_error"] = type(exc).__name__
    result["status"] = "failed_cleanup_fallback"
    record(
        {
            "type": "supervisor",
            "status": result["status"],
            "pid": child.pid,
            "reaped": result["reaped"],
        }
    )
    return result


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def _run_readonly(
    argv: list[str], *, timeout: float = 30, runner: Callable[..., Any] = subprocess.run
) -> Any:
    return runner(argv, capture_output=True, text=True, timeout=timeout, check=False)


def read_daemon_identity(
    *, runner: Callable[..., Any] = subprocess.run
) -> dict[str, str]:
    context = _run_readonly(["docker", "context", "show"], runner=runner)
    if context.returncode:
        raise LocalNoRebuildError("Docker context could not be read")
    info = _run_readonly(
        [
            "docker",
            "info",
            "--format",
            "{{.ID}}|{{.OSType}}|{{.Architecture}}|{{.DockerRootDir}}",
        ],
        runner=runner,
    )
    if info.returncode:
        raise LocalNoRebuildError("Docker daemon identity could not be read")
    fields = info.stdout.strip().split("|", 3)
    if len(fields) != 4:
        raise LocalNoRebuildError("Docker daemon identity was malformed")
    return {
        "context": context.stdout.strip(),
        "daemon_id": fields[0],
        "os": fields[1],
        "architecture": fields[2],
        "docker_root": fields[3],
    }


def verify_daemon(
    *,
    runner: Callable[..., Any] = subprocess.run,
    disk_usage: Callable[[str], Any] = shutil.disk_usage,
    require_pinned_daemon: bool = True,
) -> dict[str, Any]:
    identity = read_daemon_identity(runner=runner)
    if identity["context"] != EXPECTED_CONTEXT:
        raise LocalNoRebuildError(
            "Docker context differs from the approved local context"
        )
    if require_pinned_daemon and identity["daemon_id"] != EXPECTED_DAEMON_ID:
        raise LocalNoRebuildError(
            "Docker daemon identity differs from the approved local daemon"
        )
    if identity["os"] != "linux" or identity["architecture"] not in ("x86_64", "amd64"):
        raise LocalNoRebuildError("Docker daemon is not the expected Linux x64 daemon")
    root = pathlib.Path(identity["docker_root"]).resolve(strict=True)
    expected_root = pathlib.Path(EXPECTED_DOCKER_ROOT).resolve(strict=True)
    if root != expected_root:
        raise LocalNoRebuildError(
            "Docker data root differs from the approved local root"
        )
    root_free = disk_usage(str(root)).free
    host_free = disk_usage("/").free
    if min(root_free, host_free) < MIN_ROOT_FREE_BYTES:
        raise LocalNoRebuildError("Docker/root free space is below the 30 GiB reserve")
    return {
        **identity,
        "docker_root_free_bytes": root_free,
        "host_root_free_bytes": host_free,
    }


def inspect_pinned_image(
    image_ref: str,
    expected_id: str,
    *,
    expected_os: str = "linux",
    expected_arch: str = "amd64",
    runner: Callable[..., Any] = subprocess.run,
) -> dict[str, Any]:
    if not isinstance(image_ref, str) or not PINNED_REFERENCE.fullmatch(image_ref):
        raise LocalNoRebuildError("mutable image references are forbidden")
    if image_ref != expected_id:
        raise LocalNoRebuildError(
            "image reference differs from the pinned config digest"
        )
    result = _run_readonly(
        ["docker", "image", "inspect", "--format", "{{json .}}", image_ref],
        runner=runner,
    )
    if result.returncode:
        raise LocalNoRebuildError("pinned image is absent or inspection was denied")
    try:
        values = json.loads(result.stdout)
        if isinstance(values, list):
            if len(values) != 1 or not isinstance(values[0], dict):
                raise ValueError("unexpected inspect result")
            image = values[0]
        elif isinstance(values, dict):
            image = values
        else:
            raise ValueError("unexpected inspect result")
        observed = {
            "image_id": image.get("Id"),
            "os": image.get("Os"),
            "architecture": image.get("Architecture"),
            "repo_digests": image.get("RepoDigests"),
        }
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        raise LocalNoRebuildError("image inspection response was malformed") from exc
    if observed["image_id"] != expected_id:
        raise LocalNoRebuildError("confirmed image config digest differs from its pin")
    if observed["os"] != expected_os or observed["architecture"] != expected_arch:
        raise LocalNoRebuildError(
            "pinned image operating system or architecture differs"
        )
    if observed["repo_digests"] != []:
        raise LocalNoRebuildError(
            "expected local image must have an explicitly empty repository digest list"
        )
    return observed


def ensure_no_active_temporal_lane(
    *, runner: Callable[..., Any] = subprocess.run
) -> None:
    active = _run_readonly(
        ["docker", "ps", "-aq", "--filter", "name=runspindle-temporal-"], runner=runner
    )
    if active.returncode:
        raise LocalNoRebuildError(
            "could not establish that the shared Temporal lane is idle"
        )
    if active.stdout.strip():
        raise LocalNoRebuildError(
            "another runspindle Temporal lane is active or retained; do not overlap or clean it"
        )


def verify_prior_receipt(report: dict[str, Any], raw_bytes: bytes) -> None:
    if sha256_bytes(raw_bytes) != PRIOR_LOCAL_RECEIPT_SHA256:
        raise LocalNoRebuildError("prior local reproducibility receipt digest differs")
    if report.get("core_commit") != "5b5af3636cf490bf51a76e6e6f9109a6ef3c3a68":
        raise LocalNoRebuildError(
            "prior local receipt is not bound to the known Core candidate"
        )
    preflight = report.get("preflight", {})
    if (
        preflight.get("platform_commit") != PLATFORM_COMMIT
        or preflight.get("platform_lane_sha256") != PLATFORM_LANE_SHA256
        or preflight.get("platform_prepared_manifest_sha256")
        != PLATFORM_PREPARED_SHA256
    ):
        raise LocalNoRebuildError("prior local receipt has different Platform inputs")
    harness = report.get("harness", {})
    if (
        report.get("status") != "passed"
        or report.get("evidence_class") != "offline_candidate"
        or report.get("live_acceptance") != "not_run"
        or harness.get("status") != "passed"
        or harness.get("cleanup") != "passed"
        or harness.get("live_acceptance") != "not_run"
    ):
        raise LocalNoRebuildError(
            "prior local receipt did not record a clean offline run"
        )
    core = harness.get("core_temporal_contracts", {})
    cases = core.get("cases")
    if (
        core.get("status") != "passed"
        or core.get("core_base_commit") != "5b5af3636cf490bf51a76e6e6f9109a6ef3c3a68"
        or core.get("platform_commit") != PLATFORM_COMMIT
        or core.get("platform_prepared_manifest_sha256") != PLATFORM_PREPARED_SHA256
        or not isinstance(cases, list)
        or len(cases) != 4
        or any(not isinstance(row, dict) for row in cases)
        or {row.get("case") for row in cases if isinstance(row, dict)}
        != {"retry", "cancellation", "replay", "identity"}
        or any(
            row.get("status") != "passed"
            or row.get("cleanup") != "verified_at_lane_teardown"
            for row in cases
            if isinstance(row, dict)
        )
    ):
        raise LocalNoRebuildError(
            "prior local receipt does not bind all four clean Temporal cases"
        )


def verify_temporal_inputs(
    platform_root: pathlib.Path,
    prepared_dir: pathlib.Path,
    prior_receipt: pathlib.Path,
    *,
    runner: Callable[..., Any] = subprocess.run,
    disk_usage: Callable[[str], Any] = shutil.disk_usage,
) -> dict[str, Any]:
    platform_root = platform_root.resolve(strict=True)
    prepared_dir = prepared_dir.resolve(strict=True)
    platform_head = _run_readonly(
        ["git", "-C", str(platform_root), "rev-parse", "HEAD"], runner=runner
    )
    if platform_head.returncode or platform_head.stdout.strip() != PLATFORM_COMMIT:
        raise LocalNoRebuildError("Platform checkout is not the exact pinned commit")
    pins_path = platform_root / "temporal/dependencies.json"
    lane_path = platform_root / "tools/temporal_lane.py"
    prepared_path = prepared_dir / "prepared.json"
    if sha256_file(pins_path) != PLATFORM_PINS_SHA256:
        raise LocalNoRebuildError("Platform dependency pin digest differs")
    if sha256_file(lane_path) != PLATFORM_LANE_SHA256:
        raise LocalNoRebuildError("Platform lane source digest differs")
    if sha256_file(prepared_path) != PLATFORM_PREPARED_SHA256:
        raise LocalNoRebuildError("prepared Platform manifest digest differs")
    pins = json.loads(pins_path.read_text())
    prepared = json.loads(prepared_path.read_text())
    if (
        pins.get("qualified_architectures") != ["linux/arm64"]
        or pins.get("cli", {}).get("version") != "1.10.0"
        or pins.get("cli", {}).get("revision")
        != "eace324a13f6a9161af1e201e1ca45b67b50b620"
        or pins.get("cli", {}).get("embedded_server_version") != "1.32.2"
        or pins.get("cli", {}).get("checksums_sha256") != CLI_CHECKSUMS_SHA256
        or pins.get("cli", {}).get("embedded_server", {}).get("revision")
        != "6d085822273f4336796e6959c73ab1d14a23eb77"
        or pins.get("cli", {}).get("embedded_server", {}).get("license_sha256")
        != EMBEDDED_SERVER_LICENSE_SHA256
    ):
        raise LocalNoRebuildError("Temporal source/version/policy pins differ")
    if (
        prepared.get("architecture") != "amd64"
        or prepared.get("image") != PLATFORM_IMAGE_ID
        or prepared.get("pins_sha256") != PLATFORM_PINS_SHA256
        or prepared.get("archive_sha256") != CLI_ARCHIVE_SHA256
        or prepared.get("binary_sha256") != CLI_BINARY_SHA256
        or prepared.get("version") != CLI_VERSION
        or (prepared_dir / "image.id").read_text().strip() != PLATFORM_IMAGE_ID
    ):
        raise LocalNoRebuildError("prepared Temporal image/version identity differs")
    archive = prepared_dir / "temporal_cli_1.10.0_linux_amd64.tar.gz"
    binary = prepared_dir / "temporal"
    license_file = prepared_dir / "LICENSE"
    if (
        archive.stat().st_size != CLI_ARCHIVE_BYTES
        or sha256_file(archive) != CLI_ARCHIVE_SHA256
        or sha256_file(binary) != CLI_BINARY_SHA256
        or sha256_file(license_file) != CLI_LICENSE_SHA256
        or pins["cli"]["artifacts"]["amd64"]["sha256"] != CLI_ARCHIVE_SHA256
        or pins["cli"]["license_sha256"] != CLI_LICENSE_SHA256
    ):
        raise LocalNoRebuildError(
            "local Temporal archive, binary, or license bytes differ"
        )
    try:
        with tarfile.open(archive, "r:gz") as bundle:
            matches = [
                item
                for item in bundle.getmembers()
                if item.name == "temporal" and item.isfile()
            ]
            if len(matches) != 1:
                raise LocalNoRebuildError(
                    "pinned archive has no unique temporal binary"
                )
            stream = bundle.extractfile(matches[0])
            if (
                stream is None
                or hashlib.sha256(stream.read()).hexdigest() != CLI_BINARY_SHA256
            ):
                raise LocalNoRebuildError(
                    "archive binary does not match prepared binary"
                )
    except (OSError, ValueError) as exc:
        raise LocalNoRebuildError(
            "pinned Temporal archive could not be verified"
        ) from exc
    prior_bytes = prior_receipt.read_bytes()
    verify_prior_receipt(json.loads(prior_bytes), prior_bytes)
    daemon_before = verify_daemon(runner=runner, disk_usage=disk_usage)
    ensure_no_active_temporal_lane(runner=runner)
    images = [
        inspect_pinned_image(PLATFORM_IMAGE_ID, PLATFORM_IMAGE_ID, runner=runner),
        inspect_pinned_image(CORE_IMAGE_ID, CORE_IMAGE_ID, runner=runner),
        inspect_pinned_image(BUILDER_IMAGE_ID, BUILDER_IMAGE_ID, runner=runner),
    ]
    daemon_after = verify_daemon(runner=runner, disk_usage=disk_usage)
    if daemon_before != daemon_after:
        raise LocalNoRebuildError(
            "Docker context, daemon, or headroom changed during preflight"
        )
    return {
        "status": "passed",
        "policy_qualification": "not_claimed; Platform source pin remains arm64-only",
        "platform_commit": PLATFORM_COMMIT,
        "platform_pins_sha256": PLATFORM_PINS_SHA256,
        "platform_prepared_sha256": PLATFORM_PREPARED_SHA256,
        "platform_image": images[0],
        "core_worker_image": images[1],
        "builder_image": images[2],
        "daemon": daemon_after,
        "prior_local_receipt_sha256": PRIOR_LOCAL_RECEIPT_SHA256,
        "cli_archive_sha256": CLI_ARCHIVE_SHA256,
        "cli_binary_sha256": CLI_BINARY_SHA256,
        "cli_license_sha256": CLI_LICENSE_SHA256,
        "version": CLI_VERSION,
    }


class LocalDockerObserver:
    """Record only sanitized identities and independently read back owned resources."""

    FORBIDDEN = {"build", "pull", "load", "tag", "prune", "push"}

    def __init__(
        self,
        event_path: pathlib.Path,
        *,
        runner: Callable[..., Any] = subprocess.run,
        disk_usage: Callable[[str], Any] = shutil.disk_usage,
        deadline_seconds: int = RUN_DEADLINE_SECONDS,
        deadline_monotonic: float | None = None,
        cleanup_budget_seconds: int = CLEANUP_BUDGET_SECONDS,
        run_id: str | None = None,
    ) -> None:
        self.event_path = event_path
        self._base_runner = runner
        self.runner = self._run_with_deadline
        self.disk_usage = disk_usage
        self.deadline = (
            deadline_monotonic
            if deadline_monotonic is not None
            else time.monotonic() + deadline_seconds
        )
        self.cleanup_budget_seconds = cleanup_budget_seconds
        self.cleanup_deadline: float | None = None
        self.started_wall = time.time()
        self.run_id = run_id or uuid.uuid4().hex
        self.owner_token = uuid.uuid4().hex
        self.file = event_path.open("x", encoding="utf-8")
        os.chmod(event_path, 0o600)
        self.resources: dict[str, dict[str, set[str]]] = {
            "container": defaultdict(set),
            "network": defaultdict(set),
            "volume": defaultdict(set),
        }
        self.current_ids: dict[str, dict[str, str]] = {
            "container": {},
            "network": {},
            "volume": {},
        }
        self.created: dict[str, set[str]] = {
            "container": set(),
            "network": set(),
            "volume": set(),
        }
        self.expected: dict[str, set[str]] = {
            "container": set(),
            "network": set(),
            "volume": set(),
        }
        self.volume_created_at: dict[str, str] = {}
        self.confirmed_absent: dict[str, set[str]] = {
            "container": set(),
            "network": set(),
            "volume": set(),
        }
        self.expected_network: str | None = None
        self._write(
            {
                "type": "run_started",
                "run_id": self.run_id,
                "owner_token_sha256": sha256_bytes(self.owner_token.encode()),
                "deadline_monotonic": self.deadline,
                "status": "bounded_local_only",
            }
        )

    def _run_with_deadline(self, argv: list[str], **kwargs: Any) -> Any:
        requested = float(kwargs.get("timeout", 30))
        if self.cleanup_deadline is not None:
            remaining = self.cleanup_deadline - time.monotonic()
            if remaining <= 0:
                raise LocalNoRebuildError("bounded cleanup deadline expired")
        else:
            remaining = remaining_seconds(self.deadline)
        kwargs["timeout"] = max(0.05, min(requested, remaining))
        return self._base_runner(argv, **kwargs)

    def begin_cleanup(self) -> None:
        if self.cleanup_deadline is None:
            self.cleanup_deadline = time.monotonic() + self.cleanup_budget_seconds
            self._write(
                {
                    "type": "cleanup_started",
                    "budget_seconds": self.cleanup_budget_seconds,
                }
            )

    def track_lane(self, *, network: str, volume: str, server: str) -> None:
        self.expected_network = network
        self.expected["network"].add(network)
        self.expected["volume"].add(volume)
        self.expected["container"].add(server)
        self._write(
            {
                "type": "lane_identity",
                "network": network,
                "volume": volume,
                "server": server,
                "status": "tracked",
            }
        )

    def _write(self, event: dict[str, Any]) -> None:
        # Events intentionally exclude command output, environment, mounts, and host paths.
        self.file.write(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n")
        self.file.flush()
        os.fsync(self.file.fileno())

    def close_receipt(self) -> None:
        if not self.file.closed:
            self.file.close()

    def _safety(self, *, cleanup: bool = False) -> dict[str, Any]:
        if cleanup:
            self.begin_cleanup()
        identity = read_daemon_identity(runner=self.runner)
        if (
            identity["context"] != EXPECTED_CONTEXT
            or identity["daemon_id"] != EXPECTED_DAEMON_ID
            or identity["os"] != "linux"
            or identity["architecture"] not in ("x86_64", "amd64")
            or pathlib.Path(identity["docker_root"]).resolve(strict=True)
            != pathlib.Path(EXPECTED_DOCKER_ROOT).resolve(strict=True)
        ):
            raise LocalNoRebuildError(
                "Docker daemon identity changed during the local run"
            )
        if not cleanup:
            remaining_seconds(self.deadline)
        root_free = self.disk_usage(identity["docker_root"]).free
        host_free = self.disk_usage("/").free
        if not cleanup and min(root_free, host_free) < MIN_ROOT_FREE_BYTES:
            raise LocalNoRebuildError(
                "Docker/root free space fell below the 30 GiB reserve"
            )
        if not cleanup:
            self._ensure_no_foreign_lane_resources()
        return {
            "daemon_id": identity["daemon_id"],
            "root_free": root_free,
            "host_free": host_free,
        }

    def _ensure_no_foreign_lane_resources(self) -> None:
        result = self.runner(
            ["docker", "ps", "-aq", "--filter", "name=runspindle-temporal-"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if result.returncode:
            raise LocalNoRebuildError(
                "could not confirm the shared Temporal lane remains exclusive"
            )
        for container_id in result.stdout.split():
            observed = self.runner(
                ["docker", "inspect", "--format", "{{.Name}}", container_id],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            if observed.returncode:
                raise LocalNoRebuildError(
                    "shared Temporal lane container identity became ambiguous"
                )
            name = observed.stdout.strip().lstrip("/")
            if (
                name not in self.expected["container"]
                or self.current_ids["container"].get(name) != container_id
            ):
                raise LocalNoRebuildError(
                    "another Temporal lane is active/retained; leaving its resources untouched"
                )

    @staticmethod
    def _resource_target(
        args: tuple[str, ...],
    ) -> tuple[str | None, str | None, str | None]:
        if (
            len(args) >= 3
            and args[0] in ("network", "volume")
            and args[1] in ("create", "inspect", "rm")
        ):
            names = [
                arg for arg in args[2:] if not arg.startswith("-") and "=" not in arg
            ]
            return args[0], names[-1] if names else None, None
        if args and args[0] in ("run", "create"):
            name = args[args.index("--name") + 1] if "--name" in args else None
            image = next((arg for arg in args if PINNED_REFERENCE.fullmatch(arg)), None)
            return "container", name, image
        if args and args[0] in (
            "rm",
            "inspect",
            "stop",
            "kill",
            "wait",
            "logs",
            "start",
            "exec",
        ):
            names = [
                arg
                for arg in args[1:]
                if not arg.startswith("-") and not arg.startswith("{{")
            ]
            return "container", names[0] if names else None, None
        return (
            None,
            None,
            next((arg for arg in args if PINNED_REFERENCE.fullmatch(arg)), None),
        )

    def _assert_absent_before_create(self, kind: str, name: str) -> None:
        code, observed = self._inspect(kind, name)
        if observed is not None:
            raise LocalNoRebuildError(
                "run-owned resource name already exists; refusing to claim or remove it"
            )
        # _inspect raises for denied/ambiguous failures. Only a confirmed not-found is safe.
        if code == 0:
            raise LocalNoRebuildError("resource absence could not be confirmed")

    @staticmethod
    def _targets_for_remove(argv: tuple[str, ...]) -> list[str]:
        if not argv:
            return []
        if argv[0] == "rm":
            return [arg for arg in argv[1:] if not arg.startswith("-")]
        if argv[0] in ("network", "volume") and len(argv) > 1 and argv[1] == "rm":
            return [arg for arg in argv[2:] if not arg.startswith("-")]
        return []

    def _pin_remove_targets(self, argv: tuple[str, ...]) -> tuple[str, ...]:
        if not argv or argv[0] not in ("rm", "network", "volume"):
            return argv
        kind = "container" if argv[0] == "rm" else argv[0]
        targets = self._targets_for_remove(argv)
        if not targets:
            return argv
        pinned: list[str] = []
        for target in targets:
            if target in self.confirmed_absent[kind]:
                continue
            expected_id = self.current_ids[kind].get(target)
            if expected_id is None:
                if target not in self.expected[kind]:
                    raise LocalNoRebuildError(
                        "refusing cleanup of a resource not tracked by this run"
                    )
                code, observed = self._inspect(kind, target)
                if code == 0 or observed is not None:
                    raise LocalNoRebuildError(
                        "refusing cleanup of a resource without a run-owned identity"
                    )
                self.confirmed_absent[kind].add(target)
                continue
            code, observed = self._inspect(kind, target)
            if code != 0:
                # A prior exact-ID removal may have succeeded despite a lost reply.
                pinned.append(expected_id if kind != "volume" else target)
                continue
            actual_id = observed.get("Id") if kind != "volume" else observed.get("Name")
            if actual_id != expected_id:
                raise LocalNoRebuildError(
                    "resource name now resolves to an unowned identity; refusing cleanup"
                )
            if kind == "volume" and observed.get(
                "CreatedAt"
            ) != self.volume_created_at.get(target):
                raise LocalNoRebuildError(
                    "volume creation identity changed; refusing cleanup"
                )
            pinned.append(expected_id if kind != "volume" else target)
        if argv[0] == "rm":
            if not pinned:
                return ("__verified_absent_noop__",)
            return ("rm", *[arg for arg in argv[1:] if arg.startswith("-")], *pinned)
        if not pinned:
            return ("__verified_absent_noop__",)
        return (
            argv[0],
            "rm",
            *[arg for arg in argv[2:] if arg.startswith("-")],
            *pinned,
        )

    def docker(self, *args: object, timeout: float = 30, check: bool = True) -> Any:
        argv = tuple(map(str, args))
        command = argv[0] if argv else ""
        if (
            command in self.FORBIDDEN
            or command == "buildx"
            or "prune" in argv
            or (command == "image" and len(argv) > 1 and argv[1] in self.FORBIDDEN)
        ):
            self._write(
                {
                    "type": "forbidden_operation",
                    "operation": command,
                    "status": "rejected_before_execution",
                }
            )
            raise LocalNoRebuildError(
                "image build/pull/load/tag/prune operations are forbidden in local no-rebuild mode"
            )
        cleanup = command == "rm" or (
            command in ("network", "volume") and len(argv) > 1 and argv[1] == "rm"
        )
        safety = self._safety(cleanup=cleanup)
        kind, name, image_id = self._resource_target(argv)
        if (
            kind in self.expected
            and name
            and command in ("run", "create", "network", "volume")
        ):
            if command in ("run", "create") or (
                command in ("network", "volume")
                and len(argv) > 1
                and argv[1] == "create"
            ):
                self._assert_absent_before_create(kind, name)
            self.expected[kind].add(name)
        if command in ("run", "create"):
            if "--pull" not in argv or argv[argv.index("--pull") + 1] != "never":
                raise LocalNoRebuildError(
                    "container launch must explicitly disable pulls"
                )
            parsed_image = self._parse_run_image(argv)
            if parsed_image not in (PLATFORM_IMAGE_ID, CORE_IMAGE_ID):
                raise LocalNoRebuildError(
                    "container launch did not use an exact pinned image ID"
                )
        create_operation = command in ("run", "create") or (
            command in ("network", "volume") and len(argv) > 1 and argv[1] == "create"
        )
        if create_operation and kind in self.resources and name:
            self._write(
                {
                    "type": "create_intent",
                    "kind": kind,
                    "name": name,
                    "run_id": self.run_id,
                    "owner_token_sha256": sha256_bytes(self.owner_token.encode()),
                    "image_id": image_id,
                    "status": "durable_before_operation",
                }
            )
            argv = self._add_custody_labels(argv, command)
        self._write(
            {
                "type": "docker_operation",
                "operation": ".".join(argv[:2])
                if command in ("network", "volume", "image")
                else command,
                "kind": kind,
                "name": name,
                "image_id": image_id,
                "status": "requested",
            }
        )
        executed_argv = self._pin_remove_targets(argv) if cleanup else argv
        try:
            if executed_argv == ("__verified_absent_noop__",):
                result = subprocess.CompletedProcess(["docker", *argv], 0, "", "")
                self._write(
                    {
                        "type": "cleanup_noop",
                        "kind": kind,
                        "name": name,
                        "status": "previously_confirmed_absent_no_command",
                    }
                )
            else:
                result = self.runner(
                    ["docker", *executed_argv],
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                    check=False,
                )
        except KeyboardInterrupt:
            if create_operation and kind in self.resources and name:
                self._write(
                    {
                        "type": "create_result",
                        "kind": kind,
                        "name": name,
                        "status": "interrupted_reply_unknown",
                    }
                )
                self._reconcile_unknown_create(kind, name, image_id)
            self._write(
                {
                    "type": "docker_operation",
                    "operation": command,
                    "kind": kind,
                    "name": name,
                    "status": "interrupted",
                }
            )
            raise
        except subprocess.TimeoutExpired:
            if create_operation and kind in self.resources and name:
                self._write(
                    {
                        "type": "create_result",
                        "kind": kind,
                        "name": name,
                        "status": "reply_timeout_unknown",
                    }
                )
                self._reconcile_unknown_create(kind, name, image_id)
            self._write(
                {
                    "type": "docker_operation",
                    "operation": command,
                    "kind": kind,
                    "name": name,
                    "status": "timeout",
                }
            )
            raise
        except (OSError, subprocess.SubprocessError) as exc:
            if create_operation and kind in self.resources and name:
                self._write(
                    {
                        "type": "create_result",
                        "kind": kind,
                        "name": name,
                        "status": "reply_unknown",
                    }
                )
                self._reconcile_unknown_create(kind, name, image_id)
            self._write(
                {
                    "type": "docker_operation",
                    "operation": command,
                    "kind": kind,
                    "name": name,
                    "status": "error",
                    "error_type": type(exc).__name__,
                }
            )
            raise
        self._write(
            {
                "type": "docker_operation",
                "operation": ".".join(argv[:2])
                if command in ("network", "volume", "image")
                else command,
                "kind": kind,
                "name": name,
                "image_id": image_id,
                "status": "completed" if result.returncode == 0 else "failed",
                "returncode": result.returncode,
            }
        )
        if result.returncode and create_operation and kind in self.resources and name:
            self._write(
                {
                    "type": "create_result",
                    "kind": kind,
                    "name": name,
                    "status": "nonzero_reply_unknown",
                }
            )
            self._reconcile_unknown_create(kind, name, image_id)
        if (
            result.returncode == 0
            and kind in self.resources
            and name
            and create_operation
        ):
            self.created[kind].add(name)
            self._capture_created(
                kind,
                name,
                expected_image=image_id,
                reported_identity=result.stdout.strip(),
            )
        after = self._safety(cleanup=cleanup)
        if safety["daemon_id"] != after["daemon_id"]:
            raise LocalNoRebuildError("Docker daemon changed during an operation")
        if check and result.returncode:
            raise subprocess.CalledProcessError(result.returncode, ["docker", *argv])
        return result

    def _add_custody_labels(
        self, argv: tuple[str, ...], command: str
    ) -> tuple[str, ...]:
        labels = (
            "--label",
            f"runspindle.local_run={self.run_id}",
            "--label",
            f"runspindle.local_owner={self.owner_token}",
        )
        if command == "run":
            image = self._parse_run_image(argv)
            index = argv.index(image)
            return (*argv[:index], *labels, *argv[index:])
        if len(argv) < 3:
            raise LocalNoRebuildError("resource creation command is incomplete")
        return (*argv[:-1], *labels, argv[-1])

    def _reconcile_unknown_create(
        self, kind: str, name: str, image_id: str | None
    ) -> None:
        try:
            daemon = read_daemon_identity(runner=self.runner)
            if (
                daemon["context"] != EXPECTED_CONTEXT
                or daemon["daemon_id"] != EXPECTED_DAEMON_ID
            ):
                raise LocalNoRebuildError(
                    "daemon identity changed during uncertain create"
                )
            rc, value = self._inspect(kind, name)
            if rc or value is None:
                self.confirmed_absent[kind].add(name)
                self.expected[kind].discard(name)
                self._write(
                    {
                        "type": "create_reconciliation",
                        "kind": kind,
                        "name": name,
                        "status": "confirmed_absent_no_retry",
                    }
                )
                return
            if kind == "container":
                labels = (value.get("Config") or {}).get("Labels") or {}
            else:
                labels = value.get("Labels") or {}
            if (
                labels.get("runspindle.local_run") != self.run_id
                or labels.get("runspindle.local_owner") != self.owner_token
            ):
                self._write(
                    {
                        "type": "create_reconciliation",
                        "kind": kind,
                        "name": name,
                        "status": "foreign_or_unknown_identity_left_untouched",
                    }
                )
                raise LocalNoRebuildError(
                    "uncertain create resolved to a foreign or unowned identity"
                )
            if kind == "container":
                identity = value.get("Id", "")
            elif kind == "network":
                identity = value.get("Id", "")
            else:
                identity = value.get("Name", "")
            if not identity:
                raise LocalNoRebuildError("uncertain create identity was incomplete")
            self._capture_created(
                kind, name, expected_image=image_id, reported_identity=identity
            )
            self._write(
                {
                    "type": "create_reconciliation",
                    "kind": kind,
                    "name": name,
                    "resource_id": identity,
                    "status": "exact_owned_identity_confirmed_no_retry",
                }
            )
        except LocalNoRebuildError:
            self._write(
                {
                    "type": "create_reconciliation",
                    "kind": kind,
                    "name": name,
                    "status": "identity_unknown_left_untouched",
                }
            )
            raise

    @staticmethod
    def _parse_run_image(argv: tuple[str, ...]) -> str:
        index = 1
        while index < len(argv):
            token = argv[index]
            if token in RUN_BOOLEAN_FLAGS:
                index += 1
                continue
            if token in RUN_VALUE_FLAGS:
                if index + 1 >= len(argv):
                    raise LocalNoRebuildError("container option was missing its value")
                index += 2
                continue
            if token.startswith("-"):
                raise LocalNoRebuildError(
                    "unknown container option in local no-rebuild mode"
                )
            return token
        raise LocalNoRebuildError("container image argument was missing")

    def _inspect(self, kind: str, name: str) -> tuple[int, Any]:
        args = (
            ["docker", kind, "inspect", name]
            if kind in ("network", "volume")
            else ["docker", "inspect", name]
        )
        result = self.runner(
            args, capture_output=True, text=True, timeout=30, check=False
        )
        if result.returncode:
            if not confirmed_absent(kind, name, result):
                raise LocalNoRebuildError("resource inspection was denied or ambiguous")
            return result.returncode, None
        try:
            decoded = json.loads(result.stdout)
            if (
                isinstance(decoded, list)
                and len(decoded) == 1
                and isinstance(decoded[0], dict)
            ):
                return 0, decoded[0]
        except (ValueError, TypeError):
            pass
        raise LocalNoRebuildError("run-owned resource inspect response was malformed")

    def _capture_created(
        self,
        kind: str,
        name: str,
        *,
        expected_image: str | None = None,
        reported_identity: str = "",
    ) -> None:
        rc, value = self._inspect(kind, name)
        if rc or value is None:
            self._write(
                {
                    "type": "resource_created",
                    "kind": kind,
                    "name": name,
                    "status": "identity_unverified",
                }
            )
            raise LocalNoRebuildError(
                "created resource identity could not be independently inspected"
            )
        if kind == "container":
            actual_image = value.get("Image")
            if (
                actual_image != expected_image
                or value.get("Config", {}).get("Image") != expected_image
            ):
                raise LocalNoRebuildError(
                    "created container config digest differs from its pinned image"
                )
            labels = (value.get("Config") or {}).get("Labels") or {}
            if (
                labels.get("runspindle.local_run") != self.run_id
                or labels.get("runspindle.local_owner") != self.owner_token
            ):
                raise LocalNoRebuildError(
                    "created container lacks this run's custody labels"
                )
            resource_id = value.get("Id")
            network = (value.get("HostConfig") or {}).get("NetworkMode")
            if (
                not isinstance(resource_id, str)
                or not resource_id
                or not isinstance(network, str)
            ):
                raise LocalNoRebuildError("created container identity was incomplete")
            if len(reported_identity) < 12 or not resource_id.startswith(
                reported_identity
            ):
                raise LocalNoRebuildError(
                    "run response container ID differs from the confirmed inspect ID"
                )
            if expected_image == PLATFORM_IMAGE_ID:
                if network != self.expected_network:
                    raise LocalNoRebuildError(
                        "Temporal server is not on the run-owned internal network"
                    )
                receipt = verify_live_container(
                    value, name=name, image_id=expected_image, network=network
                )
            else:
                host = value.get("HostConfig") or {}
                if host.get("ReadonlyRootfs") is not True:
                    raise LocalNoRebuildError(
                        "Core client container root was not read-only"
                    )
                if host.get("PortBindings") not in (None, {}):
                    raise LocalNoRebuildError(
                        "Core client container exposed a host port"
                    )
                if network != self.expected_network:
                    raise LocalNoRebuildError(
                        "Core client container used an unexpected network"
                    )
                if (
                    host.get("Memory") != 1024**3
                    or host.get("NanoCpus") != 2_000_000_000
                    or host.get("PidsLimit") != 256
                    or not any(
                        value.startswith("no-new-privileges")
                        for value in (host.get("SecurityOpt") or [])
                    )
                    or "ALL" not in (host.get("CapDrop") or [])
                    or set(((value.get("NetworkSettings") or {}).get("Networks") or {}))
                    != {network}
                    or ((value.get("Config") or {}).get("Labels") or {}).get(
                        "runspindle.synthetic"
                    )
                    != "true"
                ):
                    raise LocalNoRebuildError(
                        "Core client resource/security limits differ"
                    )
                receipt = {
                    "name": name,
                    "container_id": resource_id,
                    "image_id": actual_image,
                    "state": (value.get("State") or {}).get("Status"),
                    "network": network,
                    "readonly_root": True,
                    "port_bindings": [],
                    "memory_bytes": host.get("Memory"),
                    "nano_cpus": host.get("NanoCpus"),
                    "pids_limit": host.get("PidsLimit"),
                }
            self.resources[kind][name].add(resource_id)
            self.current_ids[kind][name] = resource_id
            self._write(
                {
                    "type": "resource_created",
                    "kind": kind,
                    "name": name,
                    "resource_id": resource_id,
                    "image_id": expected_image,
                    "receipt": receipt,
                    "status": "identity_verified",
                }
            )
        elif kind == "network":
            options = value.get("Options") or {}
            labels = value.get("Labels") or {}
            if (
                name != self.expected_network
                or value.get("Name") != name
                or value.get("Internal") is not True
                or options.get("com.docker.network.bridge.gateway_mode_ipv4")
                != "isolated"
                or labels.get("runspindle.synthetic") != "true"
                or labels.get("runspindle.local_run") != self.run_id
                or labels.get("runspindle.local_owner") != self.owner_token
            ):
                raise LocalNoRebuildError(
                    "run-owned network is not the expected internal isolated network"
                )
            resource_id = value.get("Id")
            if not isinstance(resource_id, str) or not resource_id:
                raise LocalNoRebuildError("run-owned network identity was missing")
            if reported_identity != resource_id:
                raise LocalNoRebuildError(
                    "network create response differs from the confirmed network ID"
                )
            self.resources[kind][name].add(str(resource_id))
            self.current_ids[kind][name] = str(resource_id)
            self._write(
                {
                    "type": "resource_created",
                    "kind": kind,
                    "name": name,
                    "resource_id": resource_id,
                    "status": "identity_verified",
                    "internal": True,
                    "gateway_mode": "isolated",
                }
            )
        else:
            labels = value.get("Labels") or {}
            if (
                value.get("Name") != name
                or labels.get("runspindle.synthetic") != "true"
                or labels.get("runspindle.local_run") != self.run_id
                or labels.get("runspindle.local_owner") != self.owner_token
            ):
                raise LocalNoRebuildError("run-owned volume identity/label differs")
            created_at = value.get("CreatedAt")
            try:
                observed_created = datetime.fromisoformat(
                    created_at.replace("Z", "+00:00")
                ).timestamp()
            except (AttributeError, ValueError) as exc:
                raise LocalNoRebuildError(
                    "volume creation time was absent or malformed"
                ) from exc
            if observed_created < self.started_wall - 2:
                raise LocalNoRebuildError(
                    "volume predates this run; refusing to claim or remove it"
                )
            if reported_identity != name:
                raise LocalNoRebuildError(
                    "volume create response differs from the confirmed volume name"
                )
            self.resources[kind][name].add(name)
            self.current_ids[kind][name] = name
            self.volume_created_at[name] = created_at
            self._write(
                {
                    "type": "resource_created",
                    "kind": kind,
                    "name": name,
                    "resource_id": name,
                    "status": "identity_verified",
                }
            )

    def verify_after_cleanup(self) -> dict[str, Any]:
        result: dict[str, list[str]] = {kind: [] for kind in self.resources}
        errors: list[str] = []
        for kind in ("container", "network", "volume"):
            for name in sorted(self.expected[kind] | self.created[kind]):
                try:
                    self._safety(cleanup=True)
                    resource_ids = sorted(self.resources[kind].get(name, set()))
                    ids_to_check = resource_ids or [name]
                    absent = True
                    for resource_id in ids_to_check:
                        check_ref = name if kind == "volume" else resource_id
                        rc, value = self._inspect(kind, check_ref)
                        if rc == 0 and value is not None:
                            absent = False
                            if kind == "volume" and value.get(
                                "CreatedAt"
                            ) != self.volume_created_at.get(name):
                                self._write(
                                    {
                                        "type": "cleanup_readback",
                                        "kind": kind,
                                        "name": name,
                                        "status": "foreign_resource_present_not_touched",
                                    }
                                )
                                errors.append(kind + " name reused by another identity")
                                continue
                            self._write(
                                {
                                    "type": "cleanup_readback",
                                    "kind": kind,
                                    "name": name,
                                    "resource_id": resource_id,
                                    "status": "still_present",
                                }
                            )
                            errors.append(kind + " still present")
                    # Also check the name, so a replacement foreign resource is never mistaken for our removed ID.
                    if resource_ids and kind != "volume":
                        rc, value = self._inspect(kind, name)
                        if (
                            rc == 0
                            and value is not None
                            and value.get("Id") not in resource_ids
                        ):
                            absent = False
                            self._write(
                                {
                                    "type": "cleanup_readback",
                                    "kind": kind,
                                    "name": name,
                                    "resource_id": value.get("Id"),
                                    "status": "foreign_resource_present_not_touched",
                                }
                            )
                            errors.append(kind + " name reused by another identity")
                    if absent:
                        result[kind].append(name)
                        self._write(
                            {
                                "type": "cleanup_readback",
                                "kind": kind,
                                "name": name,
                                "resource_ids": resource_ids,
                                "status": "verified_absent",
                            }
                        )
                except (
                    OSError,
                    subprocess.SubprocessError,
                    LocalNoRebuildError,
                ) as exc:
                    self._write(
                        {
                            "type": "cleanup_error",
                            "kind": kind,
                            "name": name,
                            "status": "unknown",
                            "error_type": type(exc).__name__,
                        }
                    )
                    errors.append(kind + " identity/readback unknown")
        self._safety(cleanup=True)
        receipt = {"status": "passed" if not errors else "failed", "resources": result}
        self._write({"type": "cleanup_summary", **receipt})
        if errors:
            raise LocalNoRebuildError(
                "independent cleanup readback failed: " + ", ".join(errors)
            )
        return receipt


def verify_live_container(
    container: dict[str, Any], *, name: str, image_id: str, network: str
) -> dict[str, Any]:
    config = container.get("Config") or {}
    host = container.get("HostConfig") or {}
    state = container.get("State") or {}
    networks = (container.get("NetworkSettings") or {}).get("Networks") or {}
    if container.get("Name") != "/" + name:
        raise LocalNoRebuildError("container name differs from run-owned name")
    if container.get("Image") != image_id or config.get("Image") != image_id:
        raise LocalNoRebuildError(
            "container config/image digest differs from its pinned ID"
        )
    if (config.get("Labels") or {}).get("runspindle.synthetic") != "true":
        raise LocalNoRebuildError(
            "container is not labeled as owned by the synthetic lane"
        )
    if state.get("Running") is not True:
        raise LocalNoRebuildError("run-owned container was not observed running")
    if host.get("ReadonlyRootfs") is not True or host.get("PortBindings") not in (
        None,
        {},
    ):
        raise LocalNoRebuildError(
            "container root or port exposure differs from the isolated contract"
        )
    if (
        host.get("Memory") != 1024**3
        or host.get("NanoCpus") != 2_000_000_000
        or host.get("PidsLimit") != 256
        or not any(
            value.startswith("no-new-privileges")
            for value in (host.get("SecurityOpt") or [])
        )
    ):
        raise LocalNoRebuildError(
            "container memory/CPU/PID/security limits differ from the bounded contract"
        )
    if host.get("NetworkMode") != network or set(networks) != {network}:
        raise LocalNoRebuildError("container is attached to an unexpected network")
    if "ALL" not in (host.get("CapDrop") or []):
        raise LocalNoRebuildError(
            "container capability drop differs from the isolated contract"
        )
    return {
        "name": name,
        "container_id": container.get("Id"),
        "image_id": container.get("Image"),
        "state": "running",
        "network": network,
        "readonly_root": True,
        "port_bindings": [],
        "memory_bytes": host.get("Memory"),
        "nano_cpus": host.get("NanoCpus"),
        "pids_limit": host.get("PidsLimit"),
    }


def validate_cleanup_events(events: Iterable[dict[str, Any]]) -> dict[str, Any]:
    created: dict[str, set[str]] = defaultdict(set)
    removed: dict[str, set[str]] = defaultdict(set)
    failed = False
    for event in events:
        kind = event.get("kind")
        name = event.get("name")
        status = event.get("status")
        if (
            event.get("type") == "resource_created"
            and event.get("status") == "identity_verified"
            and kind in {"container", "network", "volume"}
            and isinstance(name, str)
        ):
            created[kind].add(name)
        if (
            event.get("type") == "cleanup_readback"
            and kind in {"container", "network", "volume"}
            and isinstance(name, str)
        ):
            if status == "verified_absent":
                removed[kind].add(name)
            else:
                failed = True
        if event.get("type") == "cleanup_error":
            failed = True
    if not created["container"] or not created["network"] or not created["volume"]:
        raise LocalNoRebuildError(
            "cleanup receipt lacks run-owned container, network, or volume"
        )
    if failed or any(created[kind] != removed[kind] for kind in created):
        raise LocalNoRebuildError(
            "independent run-owned cleanup receipt is incomplete or failed"
        )
    lane_identity = next(
        (event for event in events if event.get("type") == "lane_identity"), None
    )
    if (
        not isinstance(lane_identity, dict)
        or lane_identity.get("server") not in created["container"]
    ):
        raise LocalNoRebuildError(
            "cleanup receipt does not inspect the actual Temporal server identity"
        )
    return {kind: sorted(names) for kind, names in created.items()}


def validate_no_rebuild_events(events: Iterable[dict[str, Any]]) -> dict[str, Any]:
    rows = list(events)
    if any(row.get("type") == "create_reconciliation" for row in rows):
        raise LocalNoRebuildError(
            "uncertain create was reconciled; a timed-out attempt cannot be a passing run"
        )
    intents = Counter(
        (row.get("kind"), row.get("name"))
        for row in rows
        if row.get("type") == "create_intent"
        and row.get("status") == "durable_before_operation"
    )
    created_counts = Counter(
        (row.get("kind"), row.get("name"))
        for row in rows
        if row.get("type") == "resource_created"
        and row.get("status") == "identity_verified"
    )
    if not intents or intents != created_counts:
        raise LocalNoRebuildError(
            "durable create custody intents do not match independently verified resources"
        )
    summaries = [row for row in rows if row.get("type") == "cleanup_summary"]
    if len(summaries) != 1 or summaries[0].get("status") != "passed":
        raise LocalNoRebuildError("bounded cleanup summary is missing or failed")
    if any(row.get("type") == "forbidden_operation" for row in rows):
        raise LocalNoRebuildError(
            "event receipt records a forbidden build/pull/load/tag/prune operation"
        )
    if not any(
        row.get("type") == "run_started" and row.get("status") == "bounded_local_only"
        for row in rows
    ):
        raise LocalNoRebuildError("local run start receipt is missing")
    preflight = [row for row in rows if row.get("type") == "preflight"]
    if (
        len(preflight) != 1
        or preflight[0].get("status") != "passed_policy_qualification_not_claimed"
    ):
        raise LocalNoRebuildError("pinned no-rebuild preflight receipt is missing")
    reuse = [row for row in rows if row.get("type") == "image_reuse"]
    if (
        len(reuse) != 1
        or reuse[0].get("image_id") != PLATFORM_IMAGE_ID
        or reuse[0].get("status") != "verified_no_build"
    ):
        raise LocalNoRebuildError("exact Temporal image reuse receipt is missing")
    lane = next((row for row in rows if row.get("type") == "lane_identity"), None)
    server_name = lane.get("server") if isinstance(lane, dict) else None
    containers = [
        row
        for row in rows
        if row.get("type") == "resource_created"
        and row.get("kind") == "container"
        and row.get("status") == "identity_verified"
    ]
    server = [row for row in containers if row.get("name") == server_name]
    if len(server) < 1 or any(
        row.get("image_id") != PLATFORM_IMAGE_ID for row in server
    ):
        raise LocalNoRebuildError(
            "actual Temporal server identity receipt is missing or mismatched"
        )
    clients = [row for row in containers if row.get("name") != server_name]
    if not clients or any(row.get("image_id") != CORE_IMAGE_ID for row in clients):
        raise LocalNoRebuildError(
            "Core worker/client container identity receipt is missing or mismatched"
        )
    if any(
        row.get("receipt", {}).get("port_bindings") != []
        or row.get("receipt", {}).get("readonly_root") is not True
        or row.get("receipt", {}).get("memory_bytes") != 1024**3
        or row.get("receipt", {}).get("nano_cpus") != 2_000_000_000
        or row.get("receipt", {}).get("pids_limit") != 256
        for row in containers
    ):
        raise LocalNoRebuildError(
            "container resource/isolation receipt differs from the bounded contract"
        )
    networks = [
        row
        for row in rows
        if row.get("type") == "resource_created"
        and row.get("kind") == "network"
        and row.get("status") == "identity_verified"
    ]
    if (
        len(networks) != 1
        or networks[0].get("internal") is not True
        or networks[0].get("gateway_mode") != "isolated"
    ):
        raise LocalNoRebuildError("exact internal network receipt is missing")
    return validate_cleanup_events(rows)


def safe_event(
    operation: str,
    *,
    kind: str | None = None,
    name: str | None = None,
    image_id: str | None = None,
    status: str,
    resource_id: str | None = None,
) -> dict[str, Any]:
    """Build a credential/path-free Docker event receipt."""
    if image_id is not None and not PINNED_REFERENCE.fullmatch(image_id):
        raise LocalNoRebuildError("event contained a non-pinned image reference")
    return {
        "type": operation,
        "kind": kind,
        "name": name,
        "image_id": image_id,
        "resource_id": resource_id,
        "status": status,
    }


def run_after_verified_preflight(
    preflight: Callable[[], Any], runtime: Callable[[Any], Any]
) -> Any:
    """Call runtime only after every fail-closed preflight check has returned."""
    verified = preflight()
    return runtime(verified)


def verify_core_candidate_parent(
    repository: pathlib.Path, *, runner: Callable[..., Any] = subprocess.run
) -> str:
    head = _run_readonly(
        ["git", "-C", str(repository), "rev-parse", "HEAD"], runner=runner
    )
    parents = _run_readonly(
        ["git", "-C", str(repository), "show", "-s", "--format=%P", "HEAD"],
        runner=runner,
    )
    if head.returncode or parents.returncode or parents.stdout.split() != [CORE_BASE]:
        raise LocalNoRebuildError(
            "local no-rebuild mode requires a source commit directly based on the exact approved Core #95 candidate head"
        )
    if not isinstance(head.stdout, str):
        raise LocalNoRebuildError("Core candidate identity must be text")
    return head.stdout.strip()
