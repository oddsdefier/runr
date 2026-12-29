"""Per-pool advisory file locks on the controller."""

import hashlib
from contextlib import contextmanager
from pathlib import Path

from runr import config, safety


@contextmanager
def pool_lock(pool, scope=None):
    folder = Path.home() / ".local/state/runr"
    label = config.labels(pool)[-1]
    name = (
        f"{label}-{hashlib.sha256(scope.encode()).hexdigest()[:12]}" if scope else label
    )
    try:
        with safety.advisory_lock(
            folder,
            name,
            busy_message=f"Another runr process is already running for {label}",
        ):
            yield
    except BlockingIOError as err:
        raise ValueError(str(err)) from None
