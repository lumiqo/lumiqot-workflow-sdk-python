import hashlib
import sqlite3
import time

from .model import KEY, Rejected, Retryable


def elapsed_ms(start):
    return round((time.monotonic() - start) * 1000, 2)


def event_id(value):
    # The inbox accepts opaque IDs. Keep URLs, whitespace and control characters out of logs.
    if KEY.fullmatch(value):
        return value
    return "sha256:" + hashlib.sha256(value.encode()).hexdigest()


def error_type(exc):
    # Avoid exception messages, chaining, tracebacks and arbitrary user-defined class names.
    for kind in (Rejected, Retryable, sqlite3.Error, TimeoutError, OSError,
                 RuntimeError, ValueError, TypeError, KeyError):
        if isinstance(exc, kind):
            return kind.__name__
    return "Exception"
