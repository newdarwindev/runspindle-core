"""Run Core Rust tests and Clippy using the pinned offline builder."""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import subprocess
import sys
import tempfile

from tools.hygiene import reported_failure
from tools.prepared_builder import BuilderRunStage, container_run, select

ROOT = pathlib.Path(__file__).resolve().parents[1]
FEATURES = "verified-authority,authenticated-artifacts"
TARGET = "/work/local/linux-target"


def report_failure(stage: str, code: str) -> None:
    print(
        "\n"
        + json.dumps(
            {
                "type": "verification_diagnostic",
                "version": 1,
                "stage": stage,
                "code": code,
            }
        ),
        file=sys.stderr,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("check", choices=("test", "clippy"))
    options = parser.parse_args(argv)
    command = [
        "cargo",
        options.check,
        "--offline",
        "--locked",
        "--features",
        FEATURES,
        "--jobs",
        "2",
        "--target-dir",
        TARGET,
    ]
    if options.check == "clippy":
        command += ["--all-targets", "--", "-D", "warnings"]
    try:
        _, builder = select()
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        report_failure("builder_selection", "unavailable")
        return 1

    stage = BuilderRunStage("target_preparation")
    scratch = os.environ.get("RUNNER_TEMP")

    def run(target: pathlib.Path) -> subprocess.CompletedProcess[str]:
        stage.name = "builder_runtime"
        return container_run(ROOT, target, builder, command, 540, stage=stage)

    try:
        if scratch:
            target = pathlib.Path(scratch) / "runspindle-core-rust"
            target.mkdir(mode=0o700, exist_ok=True)
            result = run(target)
        else:
            with tempfile.TemporaryDirectory(
                prefix="runspindle-core-rust-"
            ) as directory:
                result = run(pathlib.Path(directory))
                stage.name = "target_cleanup"
    except (
        AssertionError,
        OSError,
        RuntimeError,
        ValueError,
        subprocess.SubprocessError,
    ) as error:
        timeout = isinstance(error, subprocess.TimeoutExpired) and stage.name in {
            "builder_runtime",
            "builder_cleanup",
        }
        report_failure(stage.name, "timeout" if timeout else "failed")
        return 1
    print(result.stdout, end="")
    if (
        result.returncode
        and reported_failure(result.stdout)["category"] == "unclassified"
    ):
        report_failure("builder_runtime", "nonzero")
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
