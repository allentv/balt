"""Subprocess helper for connectors that wrap third-party vendor CLIs.

Binary discovery happens at call time (never at import time), intermediate CLI
dumps live in a ``tempfile.TemporaryDirectory`` that is cleaned up on success and
failure alike, and non-zero exits surface captured stderr.
"""

import logging
import shutil
import subprocess
import tempfile
import time
from collections.abc import Sequence
from pathlib import Path

__all__ = ["CliExecutionError", "run_cli"]

logger = logging.getLogger(__name__)


class CliExecutionError(RuntimeError):
    """A vendor CLI exited non-zero; carries the status and captured stderr."""

    def __init__(self, binary: str, returncode: int, stderr: str) -> None:
        self.binary = binary
        self.returncode = returncode
        self.stderr = stderr
        detail = stderr.strip() or "(no stderr output)"
        super().__init__(f"{binary} exited with status {returncode}: {detail}")


def run_cli(
    binary: str,
    args: Sequence[str],
    *,
    timeout: float | None = None,
    output_file: str | None = None,
) -> bytes:
    """Run a vendor CLI and return stdout, or the bytes of ``output_file``.

    - The binary is resolved with ``shutil.which`` at call time; a missing binary
      raises ``FileNotFoundError`` naming it.
    - The command runs inside a fresh scratch directory, so relative dump paths
      (``--out dump.jsonl``) are removed automatically on success and failure.
    - ``timeout`` is enforced by ``subprocess.run`` (``TimeoutExpired`` propagates).
    - A non-zero exit raises :class:`CliExecutionError` including captured stderr.
    - ``output_file`` (relative to the scratch directory) is read back before the
      scratch directory is removed.
    """
    executable = shutil.which(binary)
    if executable is None:
        raise FileNotFoundError(
            f"vendor CLI binary {binary!r} not found on PATH; "
            "install it before running this connector"
        )

    with tempfile.TemporaryDirectory(prefix="balt-cli-") as scratch:
        started = time.perf_counter()
        proc = subprocess.run(
            [executable, *args],
            cwd=scratch,
            capture_output=True,
            timeout=timeout,
        )
        elapsed = time.perf_counter() - started
        if proc.returncode != 0:
            raise CliExecutionError(
                binary, proc.returncode, proc.stderr.decode("utf-8", errors="replace")
            )
        logger.debug("vendor cli binary=%s seconds=%.3f", binary, elapsed)
        if output_file is not None:
            return Path(scratch, output_file).read_bytes()
        return proc.stdout
