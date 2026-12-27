# CLAUDE.md — logira-sdk-python

Python client library for the Logira logging API.

## Package

- pip: `logira-sdk-python`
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
- `LogEntry` dataclass: validates that `message` is a `str`, `trace_id` and `created_at` are `str` when given, and that `created_at` is an ISO 8601 datetime string — all checked in `__post_init__` so errors surface immediately at call time, not silently at flush time.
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

- **Endpoint normalisation in `LoggerConfig`** — trailing slashes and all trailing `/v1` segments are stripped in a loop in `__post_init__`. `Logger.__init__` uses `config.endpoint` directly.
- **HTTP endpoint warning** — a `UserWarning` is emitted when `endpoint` starts with `http://`; the API key would otherwise be transmitted in plaintext with no notice.
- **Type checks before `.strip()`** — `api_key`, `service`, `environment`, and `endpoint` are guarded by `isinstance(..., str)` checks that raise `TypeError` before any string operation, giving a clear error instead of an opaque `AttributeError`.
- **JSON-serializability validated in `flush()`**, not in `_send_batch` — this keeps the invariant even when `_send_batch` is overridden in tests.
- **Queue cap** — `_enqueue` drops new entries (not oldest) when `len(queue) >= max_queue_size`. On retry failure, `flush()` also caps the re-queue to `max_queue_size`, dropping the oldest entries. Both checks happen inside `_lock`.
- **Stop-check inside `_lock`** — `_enqueue` checks `_stop.is_set()` inside `with self._lock` so the check and the append are atomic, preventing entries from slipping in after the terminal flush.
- **`_handle_sigint` guards against `_lock` deadlock** — `threading.Lock` is not reentrant; a SIGINT can arrive between bytecodes while the main thread holds `_lock` inside `_enqueue`. The handler therefore attempts `_lock.acquire(blocking=False)` first: if it fails, the flush is skipped entirely and the background thread's terminal flush (triggered by `_stop.set()`) delivers the queued entries instead. Does not call `shutdown()` — that would block the main thread for up to 25 s via `join()`.
- **`_handle_sigint` raises `KeyboardInterrupt` for `SIG_DFL`** — not `SystemExit(0)`; exit code 0 falsely signals clean success to process supervisors.
- **`custom()` strips the level string** — leading/trailing whitespace is stripped before validation and before passing to `_enqueue`, so `"  trace  "` is stored as `"trace"`.
- **`shutdown()` sets `_shutdown_done`** on clean thread exit (not on timeout), so a direct call to `_final_flush()` after `shutdown()` is a no-op.
- **`atexit.unregister`** is called only when the thread stops cleanly; if `join()` times out the hook is kept as a last-resort drain.
- **`_PERMANENT_ERROR_CODES`** = `frozenset(range(400, 500)) - {429}` — permanent 4xx responses are treated as success (not requeued); 429 and all 5xx are retried.
- **`exc.read(4096)` on `HTTPError`** is wrapped in `try/except/finally exc.close()` to ensure the socket is released even if the error-response body read fails.

## Gotchas

- The flush thread is a daemon — it won't prevent process exit on its own. `atexit` (`_final_flush`) and the SIGINT handler ensure a final flush on clean exit.
- `signal.signal()` raises `ValueError` from non-main threads. The SDK guards this with `threading.current_thread() is threading.main_thread()` and skips SIGINT registration when constructed off the main thread.
- `created_at` must be an ISO 8601 datetime string (e.g. `"2024-01-01T00:00:00Z"`). Passing a plain date string like `"2024-01-01"` or a non-string raises an error immediately at enqueue time.
- `trace_id` must be a `str`. Passing a non-string (e.g. an integer) raises `TypeError` immediately — without this check the value would silently serialize as its native JSON type, causing a server-side rejection.
- `message` must be `str`. Passing an integer or exception object raises `TypeError` immediately.
- `api_key`, `service`, `environment`, and `endpoint` must be `str`. Non-string values raise `TypeError` with a clear message before any `.strip()` call.
- Multiple `Logger` instances each install a chained SIGINT handler. Each `_handle_sigint` call is non-blocking (no thread join), so chained handlers complete quickly.
- `flush()` returning `False` means entries were requeued — they will be retried on the next periodic flush or the next explicit `flush()` call.
- `flush()` returning `True` does not guarantee delivery: it also returns `True` when another flush is already in progress (entries are safe and will be delivered by the concurrent flush).
- `/v1` stripping in `LoggerConfig` is a loop, not a single `if` — an endpoint like `"https://api.logirasdk.com/v1/v1/"` is correctly reduced to `"https://api.logirasdk.com"`.
