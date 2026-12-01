"""Run an outbox test child with a process-local 1 KiB regular-file limit."""

import errno
import os
import resource
import signal
import sys
from pathlib import Path

# The Rust parent sets cwd to its fresh Temp directory. The limit survives exec.
limit = 1024
resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit))
signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
with Path("probe").open("xb") as probe:
    try:
        os.pwrite(probe.fileno(), b"x", limit)
    except OSError as error:
        if error.errno != errno.EFBIG:
            raise
    else:
        raise RuntimeError("file growth limit was not enforced")
os.execv(sys.argv[1], sys.argv[1:])
