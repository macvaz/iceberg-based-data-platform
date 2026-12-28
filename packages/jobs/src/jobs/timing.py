"""Report wall-clock execution time once per command invocation."""

from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from time import perf_counter

_TIMING_ACTIVE: ContextVar[bool] = ContextVar("command_timing_active", default=False)


@contextmanager
def report_execution_time() -> Generator[None]:
    """Time the outermost command, including failures, without changing its result."""
    if _TIMING_ACTIVE.get():
        yield
        return

    started_at = perf_counter()
    token = _TIMING_ACTIVE.set(True)
    try:
        yield
    finally:
        elapsed = perf_counter() - started_at
        _TIMING_ACTIVE.reset(token)
        minutes, seconds = divmod(round(elapsed, 2), 60)
        print(f"Execution time: {int(minutes)}m {seconds:05.2f}s", flush=True)
