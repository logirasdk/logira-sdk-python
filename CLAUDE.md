# CLAUDE.md — logira-sdk-python

Python client library for the Logira logging API.

## Package

- pip: `logira-sdk`
- Import: `from logira import Logger, LoggerConfig`
- Entry point: `src/logira/logger.py`

## Commands

```bash
pip install -e .                  # install in editable mode
python scripts/consume_test.py    # send 80 test logs across 4 services
python3.11 -m pytest              # run unit tests (configured in pyproject.toml)
```

## Structure

```
src/logira/
  __init__.py   # exports Logger, LoggerConfig, LogEntry, LogLevel
  logger.py     # Logger class
  types.py      # LoggerConfig, LogEntry dataclasses + LogLevel enum
scripts/
  consume_test.py   # 80 logs across 4 services using sandbox key
tests/
  test_logger.py    # pytest tests using a _send_batch-overriding subclass
```

## Architecture

- `LoggerConfig` dataclass: `api_key`, `service`, `batch_size` (default 20), `flush_interval` (default 5.0 s), `endpoint`, `max_queue_size` (default 10 000). All validation and endpoint normalisation happens in `__post_init__`.
- `LogEntry` dataclass: validates that `message` is a `str` and that `created_at`, when given, is an ISO 8601 datetime string — both checked in `__post_init__` so errors surface immediately at call time, not silently at flush time.
- `LogLevel(str, Enum)`: `INFO`, `WARN`, `ERROR`, `DEBUG`. Inherits from `str` so `LogLevel.INFO == "info"` is `True`.
- Background `threading.Thread` (daemon) runs the periodic flush loop via `Event.wait(interval)` for interruptible sleep. The thread performs a terminal flush after `_stop` is set before exiting.
- Two locks:
  - `_lock` — protects the in-memory queue; held only briefly for append/snapshot.
  - `_flush_lock` — serialises flushes; acquired non-blocking so concurrent callers return immediately without data loss.
- `_shutdown_lock` + `_shutdown_done` flag — ensures `_final_flush` (atexit callback) runs at most once and is a no-op after a clean `shutdown()`.
- `flush()` returns `bool`: `True` if all entries were sent (or the queue was empty), `False` if the send failed and entries were requeued.
- `_send_batch` is named with a single underscore (protected by convention) to allow test subclassing without network calls.
- HTTP via `urllib.request` — no external dependencies.

## Key design decisions

- **Endpoint normalisation in `LoggerConfig`** — trailing slashes and accidental `/v1` suffixes are stripped in `__post_init__`. `Logger.__init__` uses `config.endpoint` directly.
- **JSON-serializability validated in `flush()`**, not in `_send_batch` — this keeps the invariant even when `_send_batch` is overridden in tests.
- **Queue cap** — `_enqueue` drops new entries (not oldest) when `len(queue) >= max_queue_size`. On retry failure, `flush()` also caps the re-queue to `max_queue_size`, dropping the oldest entries. Both checks happen inside `_lock`.
- **Stop-check inside `_lock`** — `_enqueue` checks `_stop.is_set()` inside `with self._lock` so the check and the append are atomic, preventing entries from slipping in after the terminal flush.
- **`_handle_sigint` does not call `shutdown()`** — it only sets `_stop` and does a best-effort `flush()`. Calling `shutdown()` from a signal handler would block the main thread for up to 25 s via `join()`. The atexit `_final_flush` is the safety net on clean exit.
- **`shutdown()` sets `_shutdown_done`** on clean thread exit (not on timeout), so a direct call to `_final_flush()` after `shutdown()` is a no-op.
- **`atexit.unregister`** is called only when the thread stops cleanly; if `join()` times out the hook is kept as a last-resort drain.
- **`_PERMANENT_ERROR_CODES`** = `frozenset(range(400, 500)) - {429}` — permanent 4xx responses are treated as success (not requeued); 429 and all 5xx are retried.
- **`exc.read(4096)` on `HTTPError`** is wrapped in `try/except/finally exc.close()` to ensure the socket is released even if the error-response body read fails.

## Gotchas

- The flush thread is a daemon — it won't prevent process exit on its own. `atexit` (`_final_flush`) and the SIGINT handler ensure a final flush on clean exit.
- `signal.signal()` raises `ValueError` from non-main threads. The SDK guards this with `threading.current_thread() is threading.main_thread()` and skips SIGINT registration when constructed off the main thread.
- `created_at` must be ISO 8601 (e.g. `"2024-01-01T00:00:00Z"`). Passing a plain date string like `"2024-01-01"` raises `ValueError` immediately.
- `message` must be `str`. Passing an integer or exception object raises `TypeError` immediately.
- Multiple `Logger` instances each install a chained SIGINT handler. Each `_handle_sigint` call is non-blocking (no thread join), so chained handlers complete quickly.
- `flush()` returning `False` means entries were requeued — they will be retried on the next periodic flush or the next explicit `flush()` call.
