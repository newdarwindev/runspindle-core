"""Pure verdict for a pinned outbox mutation test's independent output streams."""

from __future__ import annotations

from subprocess import CompletedProcess

_REQUIRED = {
    "reserve-after-whole-store-loss": "rebuilt store recorded outbox for the old request",
    "claim-delivery-after-failed-settlement-commit": "a refused WAL commit must not report successful delivery",
}


def detected(name: str, case: str, run: CompletedProcess[str]) -> bool:
    """Require a behavioral failure on stdout; reject compiler failure on either stream."""
    output = run.stdout or ""
    errors = run.stderr or ""
    if (
        run.returncode <= 0
        or "could not compile" in output
        or "could not compile" in errors
    ):
        return False
    expected = _REQUIRED.get(name)
    return f"test {case} ... FAILED" in output and (
        expected is None or expected in output
    )
