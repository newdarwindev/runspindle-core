#!/usr/bin/env python3
"""Manifest-driven, offline verification with bounded, sanitized receipts."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import resource
import selectors
import shutil
import signal
import subprocess
import time
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1
SAFE_ID = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,79}$")
SHA = re.compile(r"^[0-9a-f]{40}$")
KNOWN_QUALITY_TOOLS = frozenset(
    {
        "ruff",
        "mypy",
        "yamllint",
        "shellcheck-py",
        "shellcheck",
        "eslint",
        "typescript",
        "prettier",
        "@types/node",
        "PyYAML",
        "mypy_extensions",
        "pathspec",
        "typing_extensions",
    }
)
KNOWN_FAILURE_REASONS = frozenset(
    {
        "required_file_missing",
        "unsafe_required_path",
        "required_tool_missing",
        "timeout",
        "process_start_failed",
        "process_ownership_unavailable",
        "output_incomplete",
        "output_read_failed",
        "output_close_failed",
        "declared_artifact_missing",
        "unsafe_artifact_path",
        "lockfile_changed_during_verification",
        "source_changed_during_verification",
        "invalid_or_missing_manifest",
    }
)


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        value = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def contained(root: Path, value: str) -> Path:
    if not isinstance(value, str) or not value or Path(value).is_absolute():
        raise ValueError("paths must be nonempty repository-relative strings")
    path = (root / value).resolve()
    if not path.is_relative_to(root.resolve()):
        raise ValueError("path escapes repository")
    return path


def git(root: Path, *args: str) -> str:
    return subprocess.check_output(
        ["git", "-C", str(root), *args], stderr=subprocess.DEVNULL, text=True
    ).strip()


def validate_manifest(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict) or value.get("schema_version") != SCHEMA_VERSION:
        raise ValueError("unsupported manifest schema")
    checks = value.get("checks")
    if not isinstance(checks, list) or not checks:
        raise ValueError("checks must be a nonempty explicit inventory")
    ids: set[str] = set()
    for entry in checks:
        validate_entry(entry)
        if entry["id"] in ids:
            raise ValueError("duplicate check id")
        ids.add(entry["id"])
    for field in ("lockfiles", "artifact_paths", "limitations"):
        if not isinstance(value.get(field, []), list) or not all(
            isinstance(item, str) for item in value.get(field, [])
        ):
            raise ValueError("manifest lists must contain strings")
    profiling = value.get("profiling", {})
    if not isinstance(profiling, dict):
        raise ValueError("profiling must be explicit")
    if "not_applicable" in profiling:
        if (
            not isinstance(profiling["not_applicable"], str)
            or not profiling["not_applicable"].strip()
        ):
            raise ValueError("profiling N/A needs a reason")
    elif profiling.get("workloads"):
        for workload in profiling["workloads"]:
            validate_entry(workload)
            if workload.get("kind") not in ("offline_runtime", "validation"):
                raise ValueError(
                    "profiling kind must distinguish runtime from validation"
                )
    else:
        raise ValueError("profiling needs workloads or an explicit N/A")
    return value


def validate_entry(entry: Any) -> None:
    if (
        not isinstance(entry, dict)
        or not isinstance(entry.get("id"), str)
        or not SAFE_ID.fullmatch(entry["id"])
    ):
        raise ValueError("invalid check id")
    if "not_applicable" in entry:
        if (
            "command" in entry
            or not isinstance(entry["not_applicable"], str)
            or not entry["not_applicable"].strip()
        ):
            raise ValueError("N/A needs a reason and cannot contain a command")
        return
    command = entry.get("command")
    if (
        not isinstance(command, list)
        or not command
        or not all(
            isinstance(arg, str) and arg and "\x00" not in arg for arg in command
        )
    ):
        raise ValueError("command must be a nonempty argv list")
    timeout = entry.get("timeout_seconds", 300)
    if (
        not isinstance(timeout, (int, float))
        or isinstance(timeout, bool)
        or not 0 < timeout <= 3600
    ):
        raise ValueError("timeout must be bounded to 1 hour")
    if not isinstance(entry.get("required_files", []), list) or not all(
        isinstance(path, str) for path in entry.get("required_files", [])
    ):
        raise ValueError("required_files must be a list of paths")


# These values are vocabulary, not child-controlled messages or verified causes.
REPORTED_CATEGORIES = frozenset(
    {
        "unclassified",
        "missing_file",
        "permission_denied",
        "missing_module",
        "assertion_failure",
        "subprocess_failure",
        "compiler_failure",
        "checker_report",
    }
)
DIAGNOSTIC_CODES = {
    "target_preparation": frozenset({"missing_seed", "failed", "permission_denied"}),
    "mutation_execution": frozenset({"failed", "permission_denied"}),
    "target_cleanup": frozenset({"failed", "permission_denied"}),
    "target_integrity": frozenset({"failed", "permission_denied"}),
    "builder_selection": frozenset({"unavailable", "identity_mismatch"}),
    "builder_runtime": frozenset({"failed", "nonzero", "timeout"}),
    "builder_cleanup": frozenset({"failed", "timeout"}),
    "compilation": frozenset({"failed"}),
    "mutation": frozenset({"not_detected", "anchor_drift"}),
    "dependency_preparation": frozenset({"unavailable"}),
}
REPORTED_PROVENANCE = "child_output_unverified"


def reported_failure(output: str) -> dict[str, str]:
    """Extract only finite vocabulary; never retain raw child text or paths.

    Even a well-formed envelope can be forged by child output. It is a reported
    diagnostic, never proof of cause, and cannot affect verification status.
    """
    unknown = {"category": "unclassified", "provenance": REPORTED_PROVENANCE}
    reports: list[dict[str, str]] = []

    def unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        value: dict[str, Any] = {}
        for key, item in pairs:
            if key in value:
                raise ValueError("duplicate diagnostic key")
            value[key] = item
        return value

    lines = output[-65536:].splitlines()[-64:]
    for line in lines:
        if len(line) > 512:
            continue
        try:
            value = json.loads(line, object_pairs_hook=unique_pairs)
        except (ValueError, RecursionError):
            continue
        if not isinstance(value, dict) or set(value) != {
            "type",
            "version",
            "stage",
            "code",
        }:
            continue
        stage, code = value["stage"], value["code"]
        if (
            value["type"] == "verification_diagnostic"
            and type(value["version"]) is int
            and value["version"] == 1
            and isinstance(stage, str)
            and stage in DIAGNOSTIC_CODES
            and isinstance(code, str)
            and code in DIAGNOSTIC_CODES[stage]
        ):
            reports.append(
                {
                    "category": "checker_report",
                    "provenance": REPORTED_PROVENANCE,
                    "stage": stage,
                    "code": code,
                }
            )
    if reports:
        return reports[0] if len(reports) == 1 else unknown
    exceptions = {
        "FileNotFoundError": "missing_file",
        "PermissionError": "permission_denied",
        "ModuleNotFoundError": "missing_module",
        "AssertionError": "assertion_failure",
        "subprocess.CalledProcessError": "subprocess_failure",
    }
    for line in reversed(lines):
        if len(line) > 4096:
            continue
        name = line.split(":", 1)[0]
        if name in exceptions:
            return {"category": exceptions[name], "provenance": REPORTED_PROVENANCE}
        if line.startswith("error: could not compile "):
            return {"category": "compiler_failure", "provenance": REPORTED_PROVENANCE}
    return unknown


def diagnostic_summary(entry: dict[str, Any]) -> str:
    """Revalidate stored fields before rendering them in CI or Markdown."""
    value = entry.get("reported_diagnostic")
    if not isinstance(value, dict) or value.get("provenance") != REPORTED_PROVENANCE:
        return "reported=unclassified (unverified)"
    category = value.get("category")
    if not isinstance(category, str) or category not in REPORTED_CATEGORIES:
        return "reported=unclassified (unverified)"
    expected = {"category", "provenance"}
    if category == "checker_report":
        expected |= {"stage", "code"}
    if set(value) != expected:
        return "reported=unclassified (unverified)"
    if category == "checker_report":
        stage, code = value.get("stage"), value.get("code")
        if (
            not isinstance(stage, str)
            or stage not in DIAGNOSTIC_CODES
            or not isinstance(code, str)
            or code not in DIAGNOSTIC_CODES[stage]
        ):
            return "reported=unclassified (unverified)"
        return f"reported={stage}/{code} (unverified)"
    return f"reported={category} (unverified)"


# The wrapper is the sole waiter for its children. Concurrent waitpid calls or
# SIGCHLD policy changes are unsupported: an unreaped leader reserves its PID,
# but a reaped (or auto-reaped) leader no longer owns a safe group identifier.
PROCESS_CLEANUP_SECONDS = 2.0
PROCESS_POLL_SECONDS = 0.05


def cleanup_error_code(error: OSError) -> str:
    """Finite OS error vocabulary; never copy exception text into receipts."""
    if isinstance(error, ProcessLookupError):
        return "not_found"
    if isinstance(error, PermissionError):
        return "permission_denied"
    if isinstance(error, ChildProcessError):
        return "not_child"
    if isinstance(error, InterruptedError):
        return "interrupted"
    return "os_error"


def stop_owned_process(process: subprocess.Popen[bytes]) -> dict[str, str]:
    """Attempt one bounded stop before reaping; report uncertain cleanup."""
    if process.returncode is not None:
        return {}  # Never signal a group after its leader has been reaped.
    if signal.getsignal(signal.SIGCHLD) != signal.SIG_DFL:
        return {"cleanup": "unknown", "signal_error": "ownership_unavailable"}
    result: dict[str, str] = {}
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except OSError as error:
        result.update(cleanup="unknown", signal_error=cleanup_error_code(error))
    try:
        process.wait(timeout=PROCESS_CLEANUP_SECONDS)
    except subprocess.TimeoutExpired:
        result.update(cleanup="unknown", reap_error="timeout")
    except OSError as error:
        result.update(cleanup="unknown", reap_error=cleanup_error_code(error))
    return result


def collect_process(
    process: subprocess.Popen[bytes], timeout: float
) -> tuple[dict[str, Any], str]:
    """Collect a bounded tail without blocking reads or a competing reader thread.

    Normal leader exit ends group ownership. A still-open pipe then fails closed;
    we do not attempt late group cleanup or claim containment of descendants.
    """
    result: dict[str, Any] = {}
    tail = bytearray()
    eof = False
    stop_attempted = False
    primary_exception: BaseException | None = None
    deadline = time.monotonic() + timeout
    drain_deadline: float | None = None
    stream = process.stdout
    try:
        if stream is None:
            raise OSError("missing output pipe")
        os.set_blocking(stream.fileno(), False)
        with selectors.DefaultSelector() as selector:
            selector.register(stream, selectors.EVENT_READ)
            while True:
                if signal.getsignal(signal.SIGCHLD) != signal.SIG_DFL:
                    result.setdefault("reason", "process_ownership_unavailable")
                    result["cleanup"] = "unknown"
                    break
                code = process.poll()
                now = time.monotonic()
                if code is None and drain_deadline is None and now >= deadline:
                    result["reason"] = "timeout"
                    stop_attempted = True
                    result.update(stop_owned_process(process))
                    code = process.returncode
                    drain_deadline = time.monotonic() + PROCESS_CLEANUP_SECONDS
                if code is not None and drain_deadline is None:
                    drain_deadline = now + PROCESS_CLEANUP_SECONDS
                if drain_deadline is not None:
                    if eof:
                        break
                    if now >= drain_deadline:
                        break
                remaining = (drain_deadline or deadline) - time.monotonic()
                delay = min(PROCESS_POLL_SECONDS, max(0.0, remaining))
                if eof:
                    time.sleep(delay)
                elif selector.select(delay):
                    try:
                        chunk = os.read(stream.fileno(), 8192)
                    except BlockingIOError:
                        continue
                    if chunk:
                        tail.extend(chunk)
                        if len(tail) > 65536:
                            del tail[:-65536]
                    else:
                        eof = True
                        selector.unregister(stream)
    except OSError as error:
        result.setdefault("reason", "output_read_failed")
        result["output_read_error"] = cleanup_error_code(error)
    except BaseException as error:
        primary_exception = error
        raise
    finally:
        # This also runs on cancellation. Preserve the original exception, avoid
        # retrying a stop with an uncertain outcome, and never wait indefinitely.
        cleanup_exception: BaseException | None = None
        try:
            if process.returncode is None and not stop_attempted:
                result.update(stop_owned_process(process))
        except BaseException as error:
            cleanup_exception = error
            if primary_exception is None:
                raise
        finally:
            preserve_exception = (
                primary_exception is not None or cleanup_exception is not None
            )
            if stream is not None:
                try:
                    stream.close()  # Unbuffered, same-thread pipe: no reader lock.
                except OSError as error:
                    result.setdefault("reason", "output_close_failed")
                    result["output_close_error"] = cleanup_error_code(error)
                    result["cleanup"] = "unknown"
                except BaseException:
                    if not preserve_exception:
                        raise
    if not eof:
        result.setdefault("reason", "output_incomplete")
        result["cleanup"] = "unknown"
    result["output_complete"] = eof
    if process.returncode is not None and result.get("reason") != "timeout":
        result["exit_code"] = process.returncode
    result["status"] = (
        "passed" if process.returncode == 0 and "reason" not in result else "failed"
    )
    return result, bytes(tail).decode("utf-8", errors="replace")


def run_entry(root: Path, entry: dict[str, Any]) -> dict[str, Any]:
    receipt: dict[str, Any] = {"id": entry["id"]}
    if "not_applicable" in entry:
        return {
            **receipt,
            "status": "not_applicable",
            "reason": entry["not_applicable"],
        }
    # Only a fingerprint is retained: arguments and subprocess output may contain secrets.
    receipt["command_sha256"] = hashlib.sha256(
        json.dumps(entry["command"]).encode()
    ).hexdigest()
    try:
        if any(
            not contained(root, path).exists()
            for path in entry.get("required_files", [])
        ):
            return {**receipt, "status": "failed", "reason": "required_file_missing"}
    except ValueError:
        return {**receipt, "status": "failed", "reason": "unsafe_required_path"}
    executable = entry["command"][0]
    if "/" in executable:
        try:
            available = contained(root, executable).is_file() and os.access(
                contained(root, executable), os.X_OK
            )
        except ValueError:
            available = False
    else:
        available = shutil.which(executable) is not None
    if not available:
        tool = Path(executable).name
        return {
            **receipt,
            "status": "failed",
            "reason": "required_tool_missing",
            "missing_tool": tool if SAFE_ID.fullmatch(tool) else "unknown",
        }
    started = time.monotonic()
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    if signal.getsignal(signal.SIGCHLD) != signal.SIG_DFL:
        return {
            **receipt,
            "status": "failed",
            "reason": "process_ownership_unavailable",
        }
    try:
        process = subprocess.Popen(
            entry["command"],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            bufsize=0,
        )
    except OSError:
        receipt.update(status="failed", reason="process_start_failed")
    else:
        outcome, output = collect_process(process, entry.get("timeout_seconds", 300))
        receipt.update(outcome)
        code = receipt.get("exit_code")
        if receipt["status"] == "failed":
            receipt["reported_diagnostic"] = reported_failure(output)
        if entry["id"] == "static-quality" and code is not None and code != 0:
            receipt.update(quality_tool_failure(output))
        if "unittest" in entry["command"]:
            counts = re.findall(r"(?m)^Ran (\d+) tests? in [0-9.]+s$", output)
            summaries = re.findall(r"(?m)^(?:OK|FAILED)(?: \(([^\n]*)\))?$", output)
            if counts and summaries:
                receipt["tests_run"] = int(counts[-1])
                skipped = re.search(r"(?:^|, )skipped=(\d+)(?:,|$)", summaries[-1])
                receipt["tests_skipped"] = int(skipped.group(1)) if skipped else 0
                receipt["test_summary"] = "unittest_trailing_summary"
            else:
                receipt["test_summary"] = "unavailable"
        if Path(entry["command"][0]).name in ("node", "npm"):
            counts = re.findall(r"(?m)^(?:ℹ|#) tests (\d+)\r?$", output)
            node_skipped = re.findall(r"(?m)^(?:ℹ|#) skipped (\d+)\r?$", output)
            if counts and node_skipped:
                receipt["tests_run"] = int(counts[-1])
                receipt["tests_skipped"] = int(node_skipped[-1])
                receipt["test_summary"] = "node_trailing_summary"
            else:
                receipt["test_summary"] = "unavailable"
        del output
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    receipt.update(
        wall_seconds=round(time.monotonic() - started, 6),
        child_cpu_seconds=round(
            after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime, 6
        ),
        child_maxrss_high_water=after.ru_maxrss,
        maxrss_scope="process-wide child high-water, not per-workload peak",
        maxrss_unit="bytes" if platform.system() == "Darwin" else "KiB",
    )
    return receipt


def quality_tool_failure(output: str) -> dict[str, str]:
    """Decode only fixed tool names and numeric versions from the checker envelope."""
    for line in reversed(output.splitlines()[-10:]):
        try:
            item = json.loads(line)
        except ValueError:
            continue
        if not isinstance(item, dict) or item.get("status") != "blocked":
            continue
        reason = item.get("reason")
        if not isinstance(reason, str):
            return {}
        missing = re.fullmatch(r"No package metadata was found for ([\w.-]+)", reason)
        if missing and missing[1] in KNOWN_QUALITY_TOOLS:
            return {"missing_tool": missing[1]}
        mismatch = re.fullmatch(
            r"([\w.-]+) version mismatch: require (\d+(?:\.\d+){1,3})", reason
        )
        if mismatch and mismatch[1] in KNOWN_QUALITY_TOOLS:
            return {"mismatched_tool": mismatch[1], "required_version": mismatch[2]}
    return {}


def preflight(root: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    problems: list[str] = []
    locks: dict[str, str] = {}
    for name in manifest.get("lockfiles", []):
        try:
            path = contained(root, name)
            if not path.is_file():
                problems.append("required_lockfile_missing")
                continue
            git(root, "ls-files", "--error-unmatch", "--", name)
            if git(root, "diff", "--", name):
                problems.append("lockfile_drift")
            locks[name] = digest(path)
        except (ValueError, subprocess.CalledProcessError):
            problems.append("lockfile_untracked_or_unsafe")
    # Reject floating remote actions and container actions; local actions retain local review.
    for path in (root / ".github/workflows").glob("*.y*ml"):
        for match in re.finditer(
            r"(?m)^\s*(?:-\s*)?uses:\s*[\"']?([^\s\"'#]+)", path.read_text()
        ):
            reference = match.group(1)
            if reference.startswith("./"):
                continue
            if reference.startswith("docker://"):
                valid = bool(re.search(r"@sha256:[0-9a-f]{64}$", reference))
            else:
                valid = bool(re.search(r"@[0-9a-f]{40}$", reference))
            if not valid:
                problems.append("workflow_action_not_pinned")
    component = root / "component.json"
    if component.exists() and os.environ.get("CI", "").lower() == "true":
        if json.loads(component.read_text()).get("component") == "platform":
            prepared = Path(
                os.environ.get(
                    "RUNSPINDLE_TEMPORAL_PREPARED", "/opt/runspindle-temporal"
                )
            )
            if not prepared.is_dir():
                problems.append("prepared_temporal_missing")
    pins: dict[str, str] = {}
    lock = root / "composition.lock.json"
    if lock.exists():
        try:
            components = json.loads(lock.read_text())["components"]
            for component in components:
                name, expected = component["path"], component["commit"]
                contained(root, name)
                if not SHA.fullmatch(expected):
                    raise ValueError("invalid commit")
                entries = git(root, "ls-files", "--stage", "--", name).splitlines()
                if len(entries) != 1:
                    raise ValueError("missing gitlink")
                mode, actual, stage = entries[0].split("\t", 1)[0].split()
                if mode != "160000" or stage != "0" or actual != expected:
                    problems.append("composition_gitlink_mismatch")
                pins[name] = expected
        except (KeyError, TypeError, ValueError, subprocess.CalledProcessError):
            problems.append("composition_lock_invalid")
    return {
        "id": "reproducible-inputs",
        "status": "failed" if problems else "passed",
        "problems": sorted(set(problems)),
        "lock_sha256": locks,
        "component_pins": pins,
    }


def source_fingerprint(root: Path) -> str:
    """Observe source bytes, index and identity without traversing gitlinks.

    Ignored generated output is excluded. This is an optimistic before/after
    observation, not a lock: mutation restored between observations is outside
    this check. Symlinks identify their link bytes, never read external targets.
    """
    state = hashlib.sha256()
    for args in (
        ("rev-parse", "HEAD"),
        ("ls-files", "--stage", "-z"),
        ("status", "--porcelain", "--untracked-files=all"),
    ):
        state.update(git(root, *args).encode())
        state.update(b"\0")
    names = git(root, "ls-files", "--cached", "--others", "--exclude-standard", "-z")
    for name in sorted(set(names.split("\0")) - {""}):
        path = root / name
        state.update(name.encode())
        state.update(b"\0")
        if path.is_symlink():
            value = "symlink:" + os.readlink(path)
        elif path.is_file():
            value = "file:" + digest(path)
        else:
            value = "directory_or_absent"
        state.update(value.encode())
        state.update(b"\0")
    return state.hexdigest()


def evidence(
    root: Path, manifest: dict[str, Any], *, preflight_only: bool = False
) -> dict[str, Any]:
    try:
        before_source = source_fingerprint(root)
    except (OSError, subprocess.SubprocessError):
        before_source = None
    try:
        sha = git(root, "rev-parse", "HEAD")
        dirty = bool(git(root, "status", "--porcelain", "--untracked-files=no"))
        untracked = git(root, "ls-files", "--others", "--exclude-standard", "-z")
        untracked_count = len([name for name in untracked.split("\0") if name])
    except subprocess.CalledProcessError:
        sha, dirty, untracked_count = "unknown", True, -1
    try:
        base_sha = git(root, "merge-base", "HEAD", "origin/main")
    except subprocess.CalledProcessError:
        base_sha = "unknown"
    result: dict[str, Any] = {
        "schema_version": 1,
        "source_sha": sha,
        "base_sha": base_sha,
        "tracked_worktree_dirty": dirty,
        "source_worktree_dirty": dirty or untracked_count != 0,
        "untracked_file_count": untracked_count,
        "source_identity": "commit_only_when_clean; dirty worktree is not an exact-source receipt",
        "manifest_sha256": hashlib.sha256(
            json.dumps(manifest, sort_keys=True).encode()
        ).hexdigest(),
        "hardware": {
            "system": platform.system(),
            "machine": platform.machine(),
            "logical_cpus": os.cpu_count(),
            "python": platform.python_version(),
        },
        "checks": [preflight(root, manifest)],
        "profiles": [],
        "artifact_sha256": {},
        "limitations": manifest.get("limitations", [])
        + [
            "Command output and argv are deliberately omitted; fingerprints identify manifest commands.",
            "Profiles are report-only single samples, not regression thresholds or provider benchmarks.",
        ],
    }
    runner_image = Path("/etc/runspindle-image.json")
    result["runner_image_sha256"] = (
        digest(runner_image) if runner_image.is_file() else "unavailable"
    )
    for entry in manifest["checks"]:
        result["checks"].append(
            {"id": entry["id"], "status": "not_run", "reason": "preflight_only"}
            if preflight_only
            else run_entry(root, entry)
        )
    profiling = manifest["profiling"]
    if "not_applicable" in profiling:
        result["profiles"] = [
            {"status": "not_applicable", "reason": profiling["not_applicable"]}
        ]
    elif not preflight_only:
        for entry in profiling["workloads"]:
            result["profiles"].append(
                {
                    **run_entry(root, entry),
                    "kind": entry["kind"],
                    "enforcement": "report_only",
                }
            )
    else:
        result["profiles"] = [{"status": "not_run", "reason": "preflight_only"}]
    for name in manifest.get("artifact_paths", []):
        try:
            path = contained(root, name)
            if path.is_file():
                result["artifact_sha256"][name] = digest(path)
            else:
                result["checks"].append(
                    {
                        "id": "artifact-presence",
                        "status": "failed",
                        "reason": "declared_artifact_missing",
                    }
                )
        except ValueError:
            result["checks"].append(
                {
                    "id": "artifact-path",
                    "status": "failed",
                    "reason": "unsafe_artifact_path",
                }
            )
    for name, expected in result["checks"][0].get("lock_sha256", {}).items():
        path = contained(root, name)
        if not path.is_file() or digest(path) != expected:
            result["checks"].append(
                {
                    "id": "lockfile-stability",
                    "status": "failed",
                    "reason": "lockfile_changed_during_verification",
                }
            )
    try:
        source_stable = (
            before_source is not None and source_fingerprint(root) == before_source
        )
    except (OSError, subprocess.SubprocessError):
        source_stable = False
    if not source_stable:
        result["source_worktree_dirty"] = True
        result["source_identity"] = (
            "source_changed_or_unavailable; not an exact-source receipt"
        )
        result["checks"].append(
            {
                "id": "source-stability",
                "status": "failed",
                "reason": "source_changed_during_verification",
            }
        )
    result["status"] = (
        "failed"
        if any(item["status"] == "failed" for item in result["checks"])
        else "partial"
        if preflight_only
        else "passed"
    )
    return result


def write_reports(output: Path, result: dict[str, Any]) -> None:
    output.mkdir(parents=True, exist_ok=True)
    (output / "evidence.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n"
    )
    lines = [
        "# Verification evidence",
        "",
        f"Status: **{result['status']}**",
        "",
        f"Source: `{result.get('source_sha', 'unknown')}`",
        "",
        "| Check | Result | Tests run | Skipped | Seconds | Reason | Reported diagnostic (unverified) |",
        "|---|---|---|---|---|---|---|",
    ]
    for entry in result.get("checks", []):
        reason = str(entry.get("reason", "")).replace("|", "\\|").replace("\n", " ")
        lines.append(
            f"| {entry['id']} | {entry['status']} | {entry.get('tests_run', 'n/a')} | {entry.get('tests_skipped', 'unknown')} | {entry.get('wall_seconds', 'n/a')} | {reason} | {diagnostic_summary(entry) if entry['status'] == 'failed' else 'n/a'} |"
        )
    lines.extend(
        [
            "",
            "## Report-only profiling",
            "",
            "| Workload | Kind | Result | Wall seconds |",
            "|---|---|---|---|",
        ]
    )
    for profile in result.get("profiles", []):
        lines.append(
            f"| {profile.get('id', 'none')} | {profile.get('kind', 'n/a')} | {profile['status']} | {profile.get('wall_seconds', 'n/a')} |"
        )
    lines.extend(
        [
            "",
            "See evidence.json for hardware, pins, artifact hashes and limitations.",
            "",
            "Command output is deliberately omitted. No performance thresholds are enforced.",
        ]
    )
    (output / "report.md").write_text("\n".join(lines) + "\n")


def failure_summary(result: dict[str, Any]) -> list[str]:
    """Expose only receipt fields we constructed, never child output or argv."""
    lines: list[str] = []
    for entry in result.get("checks", []):
        if entry.get("status") != "failed":
            continue
        check_id = entry.get("id", "unknown")
        if not isinstance(check_id, str) or not SAFE_ID.fullmatch(check_id):
            check_id = "unknown"
        fields = [f"check={check_id}"]
        code = entry.get("exit_code")
        if type(code) is int and -255 <= code <= 255:
            fields.append(f"exit={code}")
        reason = entry.get("reason")
        if isinstance(reason, str) and reason in KNOWN_FAILURE_REASONS:
            fields.append(f"reason={reason}")
        missing = entry.get("missing_tool")
        if isinstance(missing, str) and SAFE_ID.fullmatch(missing):
            fields.append(f"missing_tool={missing}")
        mismatched = entry.get("mismatched_tool")
        if isinstance(mismatched, str) and mismatched in KNOWN_QUALITY_TOOLS:
            fields.append(f"mismatched_tool={mismatched}")
        version = entry.get("required_version")
        if isinstance(version, str) and re.fullmatch(r"\d+(?:\.\d+){1,3}", version):
            fields.append(f"required_version={version}")
        fields.append(diagnostic_summary(entry))
        lines.append("hygiene failure: " + " ".join(fields))
    return lines[:32]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", default="hygiene.json")
    parser.add_argument("--output", default=".verification")
    parser.add_argument("--preflight-only", action="store_true")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    output = contained(root, args.output)
    try:
        manifest = validate_manifest(
            json.loads(contained(root, args.manifest).read_text())
        )
        result = evidence(root, manifest, preflight_only=args.preflight_only)
    except (ValueError, KeyError, OSError):
        result = {
            "schema_version": 1,
            "status": "failed",
            "checks": [
                {
                    "id": "manifest",
                    "status": "failed",
                    "reason": "invalid_or_missing_manifest",
                }
            ],
        }
    write_reports(output, result)
    print("hygiene: " + result["status"] + " (sanitized reports written)")
    for line in failure_summary(result):
        print(line)
    return int(result["status"] == "failed")


if __name__ == "__main__":
    raise SystemExit(main())
