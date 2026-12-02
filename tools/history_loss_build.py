"""Read the reviewed history-loss record from a single regular blob at the pinned commit."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any

RECORD = "docs/history-loss-build.json"
SHA256 = re.compile(r"[0-9a-f]{64}")


def git(root: Path, *args: str) -> bytes:
    return subprocess.check_output(
        ["git", "--no-replace-objects", "-C", str(root), *args], timeout=15
    )


def unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key in committed history-loss record")
        result[key] = value
    return result


@dataclass(frozen=True)
class HistoryBuild:
    commit: str
    blob: str
    sha256: str
    runtime: Mapping[str, Any]
    observer: Mapping[str, str]

    def require_current(self, root: Path) -> None:
        if (
            git(root, "rev-parse", "--verify", "HEAD^{commit}").decode().strip()
            != self.commit
        ):
            raise RuntimeError("Core HEAD changed from the pinned history-loss commit")

    @classmethod
    def read(cls, root: Path) -> HistoryBuild:
        commit = git(root, "rev-parse", "--verify", "HEAD^{commit}").decode().strip()
        if not re.fullmatch(r"[0-9a-f]{40}", commit) or (
            os.environ.get("GITHUB_ACTIONS") == "true"
            and os.environ.get("GITHUB_SHA") != commit
        ):
            raise RuntimeError("unexpected history-loss source commit")
        entry = git(root, "ls-tree", "-z", commit, "--", RECORD)
        match = re.fullmatch(
            rb"100(?:644|755) blob ([0-9a-f]{40})\t"
            + re.escape(RECORD.encode())
            + rb"\x00",
            entry,
        )
        if not match:
            raise RuntimeError(
                "history-loss build record must be a regular blob in the pinned commit"
            )
        blob = match[1].decode()
        raw = git(root, "cat-file", "blob", blob)
        # The checkout may hide changes using assume-unchanged, ignored files, or skip-worktree.
        # It can veto this execution, but supplies no bytes to the parsed approval.
        path = root / RECORD
        if path.parent.is_symlink():
            raise RuntimeError("history-loss record parent is a symlink")
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            st = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(st.st_mode)
                or st.st_size != len(raw)
                or stream.read(len(raw) + 1) != raw
            ):
                raise RuntimeError(
                    "working history-loss record differs from the committed blob"
                )
        value = json.loads(raw, object_pairs_hook=unique_keys)
        if (
            not isinstance(value, dict)
            or set(value) != {"schema_version", "runtime", "observer"}
            or type(value["schema_version"]) is not int
            or value["schema_version"] != 1
        ):
            raise ValueError("invalid history-loss build record schema")
        runtime, observer = value["runtime"], value["observer"]
        if (
            not isinstance(runtime, dict)
            or not isinstance(observer, dict)
            or set(observer)
            != {"source_sha256", "binary_sha256", "builder_image_id", "architecture"}
        ):
            raise ValueError("invalid history-loss runtime/observer record")
        hashes = runtime.get("source_hashes")
        if (
            not isinstance(hashes, dict)
            or not hashes
            or not all(
                isinstance(d, str) and SHA256.fullmatch(d) for d in hashes.values()
            )
            or runtime.get("schema_version") != 1
            or type(runtime.get("schema_version")) is not int
            or runtime.get("features") != "delivery-runtime"
            or runtime.get("builder_architecture")
            not in ("linux/aarch64", "linux/x86_64")
            or runtime["builder_architecture"] != observer.get("architecture")
            or runtime.get("builder_image_id") != observer.get("builder_image_id")
            or any(
                not isinstance(runtime.get(k), str)
                or not re.fullmatch(r"sha256:[0-9a-f]{64}", runtime[k])
                for k in ("image_id", "builder_image_id")
            )
            or any(
                not isinstance(d, str) or not SHA256.fullmatch(d)
                for d in (
                    runtime.get("binary_sha256"),
                    runtime.get("dependency_inventory_sha256"),
                    runtime.get("cargo_lock_sha256"),
                    runtime.get("source_sha256"),
                    observer.get("binary_sha256"),
                    observer.get("source_sha256"),
                )
            )
            or runtime["cargo_lock_sha256"] != hashes.get("Cargo.lock")
            or runtime["source_sha256"]
            != hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()
        ):
            raise ValueError("invalid history-loss build identities")
        bound = cls(
            commit,
            blob,
            hashlib.sha256(raw).hexdigest(),
            MappingProxyType(dict(runtime, source_hashes=MappingProxyType(hashes))),
            MappingProxyType(observer),
        )
        bound.require_current(root)
        return bound
