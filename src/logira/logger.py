from __future__ import annotations

import atexit
import copy
import json
import logging
import os
import signal
import socket
import threading
import urllib.error
import urllib.request
from typing import Any, Callable

from .types import LogEntry, LoggerConfig, LogLevel

_log = logging.getLogger(__name__)
_SDK_VERSION = "0.1.0"

# 4xx codes that indicate a permanent client error; retrying will never help.
# 429 (Too Many Requests) is intentionally excluded — it is transient.
_PERMANENT_ERROR_CODES = frozenset(range(400, 500)) - {429}


class Logger:
    def __init__(self, config: LoggerConfig) -> None:
        self._endpoint       = config.endpoint   # already normalised by LoggerConfig.__post_init__
        self._api_key        = config.api_key    # already stripped by LoggerConfig.__post_init__
        self._batch_size     = config.batch_size
        self._max_queue_size = config.max_queue_size
        self._service        = config.service

        # Cache per-process values so we don't make a syscall on every log.
        self._hostname    = socket.gethostname()
        # Explicit config value takes precedence over APP_ENV env var.
        self._environment = config.environment if config.environment is not None else os.environ.get("APP_ENV")

        self._queue: list[LogEntry] = []
        self._lock          = threading.Lock()
        self._flush_lock    = threading.Lock()   # only one flush() runs at a time
        self._shutdown_lock = threading.Lock()   # protects _shutdown_done check-then-set
        self._stop          = threading.Event()
        self._shutdown_done = False

        self._thread = threading.Thread(
            target=self._run,
            args=(config.flush_interval,),
            daemon=True,
        )
        self._thread.start()

        atexit.register(self._final_flush)

        # signal.signal() raises ValueError from non-main threads.
        self._old_sigint: signal.Handlers | Callable[..., Any] | None
        if threading.current_thread() is threading.main_thread():
            self._old_sigint = signal.signal(signal.SIGINT, self._handle_sigint)
        else:
            self._old_sigint = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def __repr__(self) -> str:
        return f"<logira.Logger service={self._service!r} endpoint={self._endpoint!r}>"

    def info(self, message: str, metadata: dict[str, Any] | None = None, *, created_at: str | None = None, trace_id: str | None = None) -> None:
        self._enqueue(LogLevel.INFO, message, metadata, created_at, trace_id)

    def warn(self, message: str, metadata: dict[str, Any] | None = None, *, created_at: str | None = None, trace_id: str | None = None) -> None:
        self._enqueue(LogLevel.WARN, message, metadata, created_at, trace_id)

    def error(self, message: str, metadata: dict[str, Any] | None = None, *, created_at: str | None = None, trace_id: str | None = None) -> None:
        self._enqueue(LogLevel.ERROR, message, metadata, created_at, trace_id)

    def debug(self, message: str, metadata: dict[str, Any] | None = None, *, created_at: str | None = None, trace_id: str | None = None) -> None:
        self._enqueue(LogLevel.DEBUG, message, metadata, created_at, trace_id)

    def custom(self, level: str, message: str, metadata: dict[str, Any] | None = None, *, created_at: str | None = None, trace_id: str | None = None) -> None:
        level_str = (level.value if isinstance(level, LogLevel) else str(level)).strip()
        if not level_str:
            raise ValueError("level must be a non-empty string")
        self._enqueue(level_str, message, metadata, created_at, trace_id)

    def flush(self) -> bool:
        """Drain the in-memory queue and POST any buffered logs to the API.

        Returns True if all queued entries were sent (or the queue was empty).
        Returns True if another flush is already in progress — entries remain
        safely queued and will be delivered by the concurrent flush; no data
        is lost but callers cannot distinguish this case from a successful send.
        Returns False if the send failed and entries were requeued for the next
        attempt.

        At most one concurrent flush runs at a time; additional callers return
        True immediately without losing any entries.  If a slow send (up to
        10 s socket timeout) is in progress, periodic flush cycles skip that
        interval gracefully.
        """
        if not self._flush_lock.acquire(blocking=False):
            return True
        try:
            with self._lock:
                if not self._queue:
                    return True
                batch, self._queue = self._queue[:], []

            # Validate JSON-serializability before handing off to _send_batch
            # so that unserializable entries are dropped here (and not silently
            # retried forever) regardless of how _send_batch is implemented.
            safe: list[LogEntry] = []
            for entry in batch:
                try:
                    json.dumps(entry.to_dict(), allow_nan=False)
                    safe.append(entry)
                except (TypeError, ValueError) as exc:
                    _log.warning("[logira-sdk] dropping unserializable log entry: %.200s", exc)

            if not safe:
                return True

            try:
                success = self._send_batch(safe)
            except Exception as exc:
                _log.error("[logira-sdk] unexpected error in _send_batch: %.200s", exc)
                success = False

            if not success:
                with self._lock:
                    combined = safe + self._queue
                    if len(combined) > self._max_queue_size:
                        dropped = len(combined) - self._max_queue_size
                        _log.warning(
                            "[logira-sdk] queue cap exceeded on requeue, dropping %d oldest entries",
                            dropped,
                        )
                        combined = combined[dropped:]
                    self._queue = combined
                return False
            return True
        finally:
            self._flush_lock.release()

    def shutdown(self) -> None:
        """Stop the background flush thread.

        The terminal flush inside _run() drains any entries queued before
        this call.  Entries enqueued *after* shutdown() returns are silently
        dropped — do not log after calling shutdown().

        The join timeout is 25 s to cover the worst case of a periodic flush
        (up to 10 s urlopen) already in progress when _stop is set, followed
        by the terminal flush (another up to 10 s) inside _run.
        """
        self._stop.set()
        self._thread.join(timeout=25)
        if self._thread.is_alive():
            _log.warning("[logira-sdk] flush thread did not stop within 25 s")
            # Keep atexit registered as a last-resort drain; don't mark done.
        else:
            atexit.unregister(self._final_flush)
            # Mark done so that any direct call to _final_flush() after a clean
            # shutdown is a no-op (the thread already performed the terminal flush).
            with self._shutdown_lock:
                self._shutdown_done = True

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _final_flush(self) -> None:
        """atexit callback — runs at most once regardless of how many times it is called."""
        with self._shutdown_lock:
            if self._shutdown_done:
                return
            self._shutdown_done = True
        self.flush()

    def _enqueue(
        self,
        level: LogLevel | str,
        message: str,
        metadata: dict[str, Any] | None,
        created_at: str | None = None,
        trace_id: str | None = None,
    ) -> None:
        entry = LogEntry(
            level=level,
            message=message,
            # Deep-copy so mutations to nested structures after enqueue don't
            # affect the queued payload.
            metadata=copy.deepcopy(metadata) if metadata is not None else None,
            environment=self._environment,
            service=self._service,
            hostname=self._hostname,
            created_at=created_at,
            trace_id=trace_id,
        )
        with self._lock:
            # Both checks are inside the lock so they are atomic with the append:
            # stop-check prevents entries slipping in after the terminal flush;
            # cap-check bounds memory under sustained transient send failures.
            if self._stop.is_set():
                _log.warning("[logira-sdk] dropping log entry: logger has been shut down")
                return
            if len(self._queue) >= self._max_queue_size:
                _log.warning(
                    "[logira-sdk] queue full (%d entries), dropping log entry",
                    self._max_queue_size,
                )
                return
            self._queue.append(entry)
            should_flush = len(self._queue) >= self._batch_size

        if should_flush:
            self.flush()

    def _send_batch(self, batch: list[LogEntry]) -> bool:
        """POST *batch* to the API.

        Returns True on success or on permanent client errors (4xx except 429)
        so those entries are not re-queued.  Returns False only for transient
        failures (5xx, network errors, 429) so the caller can prepend them back.

        Entries are guaranteed serializable by the time they reach here;
        validation happens in flush() before this method is called.
        """
        url  = f"{self._endpoint}/v1/logs/batch"
        body = json.dumps({"logs": [e.to_dict() for e in batch]}, allow_nan=False).encode()

        req = urllib.request.Request(
            url,
            data=body,
            headers={
                "Content-Type": "application/json",
                "x-api-key":    self._api_key,
                "User-Agent":   f"logira-sdk-python/{_SDK_VERSION}",
            },
            method="POST",
        )

        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                resp.read(4096)  # drain body so the connection can be reused
        except urllib.error.HTTPError as exc:
            _log.error("[logira-sdk] HTTP %s", exc.code)
            try:
                exc.read(4096)  # drain at most 4 KB; prevents memory spike on large error pages
            except OSError:
                pass
            finally:
                exc.close()
            # Permanent client errors must not be retried — they will never succeed.
            if exc.code in _PERMANENT_ERROR_CODES:
                return True
            return False
        except Exception as exc:
            _log.error("[logira-sdk] network error: %s: %.200s", type(exc).__name__, exc)
            return False

        return True

    def _run(self, interval: float) -> None:
        while not self._stop.wait(interval):
            try:
                self.flush()
            except Exception as exc:
                _log.error("[logira-sdk] unexpected error in flush loop: %.200s", exc)
        # One final drain after shutdown() signals the thread to stop, covering
        # entries enqueued between the last periodic flush and the stop signal.
        try:
            self.flush()
        except Exception as exc:
            _log.error("[logira-sdk] unexpected error in terminal flush: %.200s", exc)

    def _handle_sigint(self, signum: int, frame: object) -> None:
        # Set the stop event so the background thread exits after its terminal
        # flush, then do a best-effort main-thread flush.  Calling shutdown()
        # here would block up to 25 s via join(), making the process appear
        # frozen.  The atexit _final_flush provides a second safety net on
        # clean process exit.
        self._stop.set()

        # Best-effort flush — but only if _lock is not currently held.
        # threading.Lock is NOT reentrant: if a SIGINT fires while the main
        # thread holds _lock inside _enqueue (Python delivers signals between
        # bytecodes), calling flush() here would immediately deadlock because
        # flush() tries to acquire _lock with blocking=True.  Attempting a
        # non-blocking acquire first lets us detect this case safely.  When
        # the acquire fails, _stop is already set so the background thread's
        # terminal flush will drain any queued entries.
        if self._lock.acquire(blocking=False):
            self._lock.release()
            try:
                self.flush()
            except Exception:
                pass

        # Chain to the previously registered SIGINT handler (e.g. uvicorn's).
        if callable(self._old_sigint):
            self._old_sigint(signum, frame)
        elif self._old_sigint is not signal.SIG_IGN:
            # SIG_DFL or unknown non-callable: perform the default SIGINT action.
            # SIG_IGN means the caller explicitly silenced SIGINT — do not terminate.
            # Raise KeyboardInterrupt rather than SystemExit(0): exit code 0 signals
            # clean success, but SIGINT is user-initiated termination.  Frameworks and
            # process supervisors inspect the exit reason; KeyboardInterrupt propagates
            # correctly through Python's default uncaught-exception handler.
            raise KeyboardInterrupt()
