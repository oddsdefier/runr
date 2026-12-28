"""Per-pool advisory file locks on the controller."""

import fcntl
import hashlib
import os
from contextlib import contextmanager
from pathlib import Path

from runr import config


@contextmanager
def pool_lock(pool, scope=None):
    folder = Path.home() / ".local/state/runr"
    if folder.is_symlink():
        raise ValueError(f"Refusing symlinked lock directory: {folder}")
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    folder.chmod(0o700)
    name = config.labels(pool)[-1]
    if scope:
        name = f"{name}-{hashlib.sha256(scope.encode()).hexdigest()[:12]}"
    lock_path = folder / name
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError(
                f"Another runr process is already running for {config.labels(pool)[-1]}"
            ) from None
        yield
