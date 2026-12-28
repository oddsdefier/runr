"""Per-pool advisory file locks on the controller."""

import fcntl
import hashlib
from contextlib import contextmanager
from pathlib import Path

from runr import config


@contextmanager
def pool_lock(pool, scope=None):
    folder = Path.home() / ".local/state/runr"
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    name = config.labels(pool)[-1]
    if scope:
        name = f"{name}-{hashlib.sha256(scope.encode()).hexdigest()[:12]}"
    with (folder / name).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError(
                f"Another runr process is already running for {config.labels(pool)[-1]}"
            ) from None
        yield
