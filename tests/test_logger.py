from __future__ import annotations

import signal
import threading
import warnings
from typing import Any

import pytest

from logira import Logger, LoggerConfig, LogLevel

# A well-formed API key accepted by the SDK's format validation.
_VALID_KEY = "lgr_sandbox_" + "a" * 64
_VALID_LIVE_KEY = "lgr_live_" + "b" * 64


# ---------------------------------------------------------------------------
# Test subclass that captures batches instead of sending HTTP requests
# ---------------------------------------------------------------------------

class CapturingLogger(Logger):
    """Overrides _send_batch to record calls without touching the network."""

    def __init__(self, config: LoggerConfig, *, fail: bool = False) -> None:
        self.batches: list[list[dict[str, Any]]] = []
        self._fail_next = fail
        super().__init__(config)

    def _send_batch(self, batch: list) -> bool:  # type: ignore[override]
        if self._fail_next:
            self._fail_next = False
            return False
        self.batches.append([e.to_dict() for e in batch])
        return True


def make_logger(batch_size: int = 5, flush_interval: float = 60.0, **kw: Any) -> CapturingLogger:
    cfg = LoggerConfig(
        api_key=_VALID_KEY,
        batch_size=batch_size,
        flush_interval=flush_interval,
        **kw,
    )
    return CapturingLogger(cfg)


# ---------------------------------------------------------------------------
# Basic log-level helpers
# ---------------------------------------------------------------------------

class TestLogLevelHelpers:
    def test_info(self):
        lg = make_logger(batch_size=1)
        lg.info("hello")
        lg.flush()
        assert lg.batches[-1][0]["level"] == "info"
        assert lg.batches[-1][0]["message"] == "hello"

    def test_warn(self):
        lg = make_logger(batch_size=1)
        lg.warn("careful")
        lg.flush()
        assert lg.batches[-1][0]["level"] == "warn"

    def test_error(self):
        lg = make_logger(batch_size=1)
        lg.error("boom")
        lg.flush()
        assert lg.batches[-1][0]["level"] == "error"

    def test_debug(self):
        lg = make_logger(batch_size=1)
        lg.debug("verbose")
        lg.flush()
        assert lg.batches[-1][0]["level"] == "debug"

    def test_custom_plain_string_level(self):
        lg = make_logger(batch_size=1)
        lg.custom("trace", "low-level detail")
        lg.flush()
        assert lg.batches[-1][0]["level"] == "trace"

    def test_custom_empty_level_raises(self):
        lg = make_logger()
        with pytest.raises(ValueError, match="level"):
            lg.custom("", "message")

    def test_custom_whitespace_only_level_raises(self):
        lg = make_logger()
        with pytest.raises(ValueError, match="level"):
            lg.custom("   ", "message")

    def test_custom_loglevel_enum_value(self):
        """custom() must accept a LogLevel enum member, not just plain strings."""
        lg = make_logger(batch_size=1)
        lg.custom(LogLevel.ERROR, "enum level")  # type: ignore[arg-type]
        lg.flush()
        assert lg.batches[-1][0]["level"] == "error"

    def test_custom_accepts_created_at(self):
        lg = make_logger(batch_size=1)
        lg.custom("info", "msg", created_at="2024-01-01T00:00:00Z")
        lg.flush()
        assert lg.batches[-1][0]["created_at"] == "2024-01-01T00:00:00Z"

    def test_custom_whitespace_padded_level_is_stripped(self):
        """Whitespace around a custom level string must be stripped before it is stored."""
        lg = make_logger(batch_size=1)
        lg.custom("  trace  ", "detail")
        lg.flush()
        assert lg.batches[-1][0]["level"] == "trace"

    def test_metadata_attached(self):
        lg = make_logger(batch_size=1)
        lg.info("with meta", metadata={"user_id": 42})
        lg.flush()
        assert lg.batches[-1][0]["metadata"] == {"user_id": 42}

    def test_trace_id_attached(self):
        lg = make_logger(batch_size=1)
        lg.info("traced", trace_id="abc-123")
        lg.flush()
        assert lg.batches[-1][0]["trace_id"] == "abc-123"

    def test_none_fields_omitted(self):
        lg = make_logger(batch_size=1)
        lg.info("bare")
        lg.flush()
        entry = lg.batches[-1][0]
        assert "metadata" not in entry
        assert "trace_id" not in entry
        assert "created_at" not in entry


# ---------------------------------------------------------------------------
# Batch accumulation and auto-flush
# ---------------------------------------------------------------------------

class TestBatching:
    def test_auto_flush_on_batch_size(self):
        lg = make_logger(batch_size=3)
        lg.info("a")
        lg.info("b")
        assert len(lg.batches) == 0  # not yet
        # The third enqueue triggers flush() synchronously in the calling thread;
        # by the time info() returns the flush has completed.
        lg.info("c")
        assert len(lg.batches) == 1
        assert len(lg.batches[0]) == 3

    def test_manual_flush_sends_partial_batch(self):
        lg = make_logger(batch_size=10)
        lg.info("only one")
        lg.flush()
        assert len(lg.batches) == 1
        assert lg.batches[0][0]["message"] == "only one"

    def test_flush_on_empty_queue_is_noop(self):
        lg = make_logger()
        lg.flush()
        assert lg.batches == []

    def test_queue_cleared_after_flush(self):
        lg = make_logger(batch_size=10)
        lg.info("x")
        lg.flush()
        with lg._lock:
            assert lg._queue == []


# ---------------------------------------------------------------------------
# Retry logic — failed batches are re-queued
# ---------------------------------------------------------------------------

class RaisingLogger(CapturingLogger):
    """Variant that raises (not returns False) on the first send attempt."""
    def _send_batch(self, batch: list) -> bool:  # type: ignore[override]
        if self._fail_next:
            self._fail_next = False
            raise RuntimeError("simulated _send_batch exception")
        return super()._send_batch(batch)


class TestRetry:
    def test_failed_batch_requeued(self):
        lg = make_logger(batch_size=10)
        lg._fail_next = True
        lg.info("important")
        lg.flush()
        with lg._lock:
            assert len(lg._queue) == 1

    def test_requeued_batch_sent_on_next_flush(self):
        lg = make_logger(batch_size=10)
        lg._fail_next = True
        lg.info("important")
        lg.flush()       # fails → re-queued
        lg.flush()       # succeeds
        assert len(lg.batches) == 1

    def test_requeued_entries_prepended(self):
        lg = make_logger(batch_size=10)
        lg._fail_next = True
        lg.info("first")
        lg.flush()       # fails → re-queued
        lg.info("second")
        lg.flush()       # succeeds; first must come before second
        assert lg.batches[0][0]["message"] == "first"
        assert lg.batches[0][1]["message"] == "second"

    def test_requeued_entries_with_metadata_survive_retry(self):
        """Entries with metadata must survive the JSON validation step on retry."""
        lg = make_logger(batch_size=10)
        lg._fail_next = True
        lg.info("with meta", metadata={"key": "value", "count": 1})
        lg.flush()       # fails → re-queued
        lg.flush()       # retries and succeeds
        assert len(lg.batches) == 1
        assert lg.batches[0][0]["metadata"] == {"key": "value", "count": 1}

    def test_send_batch_exception_requeues_entries(self):
        """If _send_batch raises (not just returns False), entries must be requeued."""
        cfg = LoggerConfig(api_key=_VALID_KEY, batch_size=10, flush_interval=60.0)
        lg = RaisingLogger(cfg)
        lg._fail_next = True
        lg.info("important")
        lg.flush()       # _send_batch raises → must be requeued, not lost
        with lg._lock:
            assert len(lg._queue) == 1
            assert lg._queue[0].message == "important"

    def test_send_batch_exception_entries_sent_on_retry(self):
        """Entries requeued after _send_batch raise must be delivered on the next flush."""
        cfg = LoggerConfig(api_key=_VALID_KEY, batch_size=10, flush_interval=60.0)
        lg = RaisingLogger(cfg)
        lg._fail_next = True
        lg.info("important")
        lg.flush()       # _send_batch raises → requeued
        lg.flush()       # succeeds
        assert len(lg.batches) == 1
        assert lg.batches[0][0]["message"] == "important"


# ---------------------------------------------------------------------------
# Metadata mutation safety
# ---------------------------------------------------------------------------

class TestMetadata:
    def test_top_level_mutation_after_enqueue_does_not_affect_sent_payload(self):
        """Caller reassigning a top-level key after enqueue must not change what's sent."""
        lg = make_logger(batch_size=10)
        meta = {"request_id": "original"}
        lg.info("event", metadata=meta)
        meta["request_id"] = "mutated"
        lg.flush()
        assert lg.batches[0][0]["metadata"]["request_id"] == "original"

    def test_nested_mutation_after_enqueue_does_not_affect_sent_payload(self):
        """In-place mutation of a nested list/dict after enqueue must not change what's sent."""
        lg = make_logger(batch_size=10)
        tags = ["a", "b"]
        meta = {"tags": tags, "config": {"retries": 3}}
        lg.info("event", metadata=meta)
        # Mutate nested structures in-place after enqueue.
        tags.append("c")
        meta["config"]["retries"] = 99
        lg.flush()
        sent = lg.batches[0][0]["metadata"]
        assert sent["tags"] == ["a", "b"]
        assert sent["config"]["retries"] == 3


class TestUnserializableMetadata:
    def test_unserializable_entry_dropped(self):
        lg = make_logger(batch_size=10)
        lg.info("bad", metadata={"fn": lambda: None})
        lg.info("good")
        lg.flush()
        assert len(lg.batches) == 1
        assert lg.batches[0][0]["message"] == "good"

    def test_all_unserializable_does_not_retry(self):
        lg = make_logger(batch_size=10)
        lg.info("bad", metadata={"fn": lambda: None})
        lg.flush()
        with lg._lock:
            assert lg._queue == []

    def test_nan_in_metadata_is_dropped(self):
        """NaN is not valid JSON — entries with NaN metadata must be dropped, not sent."""
        import math
        lg = make_logger(batch_size=10)
        lg.info("nan entry", metadata={"score": math.nan})
        lg.info("good entry")
        lg.flush()
        assert len(lg.batches) == 1
        assert lg.batches[0][0]["message"] == "good entry"

    def test_infinity_in_metadata_is_dropped(self):
        """Infinity is not valid JSON — entries with Infinity metadata must be dropped."""
        import math
        lg = make_logger(batch_size=10)
        lg.info("inf entry", metadata={"value": math.inf})
        lg.info("good entry")
        lg.flush()
        assert len(lg.batches) == 1
        assert lg.batches[0][0]["message"] == "good entry"

    def test_circular_reference_in_metadata_is_dropped(self):
        """Circular references must be caught by json.dumps and dropped, not retried."""
        lg = make_logger(batch_size=10)
        circ: dict = {}
        circ["self"] = circ
        lg.info("circular", metadata=circ)
        lg.info("good entry")
        lg.flush()
        assert len(lg.batches) == 1
        assert lg.batches[0][0]["message"] == "good entry"


# ---------------------------------------------------------------------------
# Concurrent safety
# ---------------------------------------------------------------------------

class TestConcurrency:
    def test_concurrent_enqueue(self):
        lg = make_logger(batch_size=100, flush_interval=60.0, max_queue_size=200)
        threads = [
            threading.Thread(target=lambda: lg.info("msg"))
            for _ in range(100)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        lg.flush()
        total = sum(len(b) for b in lg.batches)
        assert total == 100

    def test_concurrent_flush_does_not_duplicate(self):
        lg = make_logger(batch_size=100, flush_interval=60.0, max_queue_size=200)
        for _ in range(50):
            lg.info("x")

        threads = [threading.Thread(target=lg.flush) for _ in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        total = sum(len(b) for b in lg.batches)
        assert total == 50


# ---------------------------------------------------------------------------
# Endpoint normalisation
# ---------------------------------------------------------------------------

class TestEndpointNormalisation:
    def test_strips_trailing_slash(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, endpoint="https://localhost:3000/")
        lg = CapturingLogger(cfg)
        assert lg._endpoint == "https://localhost:3000"

    def test_strips_trailing_v1(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, endpoint="https://localhost:3000/v1")
        lg = CapturingLogger(cfg)
        assert lg._endpoint == "https://localhost:3000"

    def test_strips_trailing_v1_with_slash(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, endpoint="https://localhost:3000/v1/")
        lg = CapturingLogger(cfg)
        assert lg._endpoint == "https://localhost:3000"

    def test_strips_repeated_v1_segments(self):
        """Multiple /v1 segments must all be stripped (e.g. user copied the full batch URL)."""
        cfg = LoggerConfig(api_key=_VALID_KEY, endpoint="https://localhost:3000/v1/v1/")
        lg = CapturingLogger(cfg)
        assert lg._endpoint == "https://localhost:3000"


# ---------------------------------------------------------------------------
# Off-main-thread construction
# ---------------------------------------------------------------------------

class TestOffMainThread:
    def test_construction_from_worker_thread_does_not_raise(self):
        errors: list[Exception] = []
        loggers: list[CapturingLogger] = []

        def run():
            try:
                lg = make_logger()
                loggers.append(lg)
                lg.info("from worker")
                lg.flush()
            except Exception as exc:
                errors.append(exc)

        t = threading.Thread(target=run)
        t.start()
        t.join()
        assert errors == []

    def test_sigint_handler_not_registered_on_worker_thread(self):
        """Logger constructed off the main thread must not attempt signal registration."""
        result: list[Any] = []

        def run():
            lg = make_logger()
            result.append(lg._old_sigint)

        t = threading.Thread(target=run)
        t.start()
        t.join()
        assert result[0] is None


# ---------------------------------------------------------------------------
# Shutdown
# ---------------------------------------------------------------------------

class TestShutdown:
    def test_shutdown_stops_thread(self):
        lg = make_logger()
        lg.shutdown()
        assert not lg._thread.is_alive()

    def test_terminal_flush_in_run_delivers_queued_entries(self):
        """Entries enqueued before shutdown() must be sent via the terminal flush in _run."""
        lg = make_logger(batch_size=100, flush_interval=60.0)
        for _ in range(5):
            lg.info("pre-shutdown")
        lg.shutdown()
        total = sum(len(b) for b in lg.batches)
        assert total == 5

    def test_enqueue_after_shutdown_is_dropped(self):
        """Entries enqueued after shutdown() must be silently dropped, not queued."""
        lg = make_logger(batch_size=100, flush_interval=60.0)
        lg.shutdown()
        lg.info("after shutdown")
        with lg._lock:
            assert lg._queue == []

    def test_final_flush_called_only_once(self):
        lg = make_logger()
        assert not lg._shutdown_done

        lg.info("first")
        lg._final_flush()
        assert lg._shutdown_done
        batches_after_first = len(lg.batches)

        # Add another entry — a second _final_flush must not flush it.
        lg.info("second")
        lg._final_flush()
        assert len(lg.batches) == batches_after_first

    def test_concurrent_final_flush_runs_once(self):
        """Concurrent _final_flush calls from multiple threads must flush exactly once."""
        lg = make_logger(batch_size=100)
        for _ in range(10):
            lg.info("x")

        threads = [threading.Thread(target=lg._final_flush) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        total = sum(len(b) for b in lg.batches)
        assert total == 10

    def test_double_shutdown_is_safe(self):
        """Calling shutdown() twice must not raise or duplicate flushes."""
        lg = make_logger(batch_size=100, flush_interval=60.0)
        for _ in range(3):
            lg.info("msg")
        lg.shutdown()
        lg.shutdown()  # second call must be a no-op
        total = sum(len(b) for b in lg.batches)
        assert total == 3


# ---------------------------------------------------------------------------
# LoggerConfig validation
# ---------------------------------------------------------------------------

class TestLoggerConfigValidation:
    def test_empty_api_key_raises(self):
        with pytest.raises(ValueError, match="api_key"):
            LoggerConfig(api_key="")

    def test_whitespace_only_api_key_raises(self):
        with pytest.raises(ValueError, match="api_key"):
            LoggerConfig(api_key="   ")

    def test_invalid_api_key_format_raises(self):
        with pytest.raises(ValueError, match="api_key"):
            LoggerConfig(api_key="not-a-valid-key")

    def test_invalid_api_key_wrong_prefix_raises(self):
        with pytest.raises(ValueError, match="api_key"):
            LoggerConfig(api_key="lgs_sandbox_" + "a" * 64)

    def test_invalid_api_key_wrong_env_raises(self):
        with pytest.raises(ValueError, match="api_key"):
            LoggerConfig(api_key="lgr_staging_" + "a" * 64)

    def test_invalid_api_key_non_hex_raises(self):
        with pytest.raises(ValueError, match="api_key"):
            LoggerConfig(api_key="lgr_sandbox_" + "z" * 64)

    def test_invalid_api_key_too_short_raises(self):
        with pytest.raises(ValueError, match="api_key"):
            LoggerConfig(api_key="lgr_sandbox_" + "a" * 63)

    def test_valid_sandbox_api_key_accepted(self):
        cfg = LoggerConfig(api_key=_VALID_KEY)
        assert cfg.api_key == _VALID_KEY

    def test_valid_live_api_key_accepted(self):
        cfg = LoggerConfig(api_key=_VALID_LIVE_KEY)
        assert cfg.api_key == _VALID_LIVE_KEY

    def test_api_key_is_stripped(self):
        cfg = LoggerConfig(api_key=f"  {_VALID_KEY}  ")
        assert cfg.api_key == _VALID_KEY

    def test_empty_service_string_raises(self):
        with pytest.raises(ValueError, match="service"):
            LoggerConfig(api_key=_VALID_KEY, service="")

    def test_whitespace_only_service_raises(self):
        with pytest.raises(ValueError, match="service"):
            LoggerConfig(api_key=_VALID_KEY, service="   ")

    def test_service_is_stripped(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, service="  auth-service  ")
        assert cfg.service == "auth-service"

    def test_none_service_is_valid(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, service=None)
        assert cfg.service is None

    def test_environment_in_config(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, environment="production")
        assert cfg.environment == "production"

    def test_environment_is_stripped(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, environment="  staging  ")
        assert cfg.environment == "staging"

    def test_empty_environment_raises(self):
        with pytest.raises(ValueError, match="environment"):
            LoggerConfig(api_key=_VALID_KEY, environment="")

    def test_whitespace_only_environment_raises(self):
        with pytest.raises(ValueError, match="environment"):
            LoggerConfig(api_key=_VALID_KEY, environment="   ")

    def test_none_environment_is_valid(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, environment=None)
        assert cfg.environment is None

    def test_zero_batch_size_raises(self):
        with pytest.raises(ValueError, match="batch_size"):
            LoggerConfig(api_key=_VALID_KEY, batch_size=0)

    def test_negative_batch_size_raises(self):
        with pytest.raises(ValueError, match="batch_size"):
            LoggerConfig(api_key=_VALID_KEY, batch_size=-1)

    def test_batch_size_over_100_raises(self):
        with pytest.raises(ValueError, match="batch_size"):
            LoggerConfig(api_key=_VALID_KEY, batch_size=101)

    def test_batch_size_exactly_100_accepted(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, batch_size=100)
        assert cfg.batch_size == 100

    def test_nan_flush_interval_raises(self):
        """NaN bypasses > and <= comparisons — must be caught explicitly to prevent hot-spin."""
        with pytest.raises(ValueError, match="flush_interval"):
            LoggerConfig(api_key=_VALID_KEY, flush_interval=float("nan"))

    def test_inf_flush_interval_raises(self):
        with pytest.raises(ValueError, match="flush_interval"):
            LoggerConfig(api_key=_VALID_KEY, flush_interval=float("inf"))

    def test_zero_flush_interval_raises(self):
        with pytest.raises(ValueError, match="flush_interval"):
            LoggerConfig(api_key=_VALID_KEY, flush_interval=0.0)

    def test_negative_flush_interval_raises(self):
        with pytest.raises(ValueError, match="flush_interval"):
            LoggerConfig(api_key=_VALID_KEY, flush_interval=-1.0)

    def test_large_flush_interval_warns(self):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            LoggerConfig(api_key=_VALID_KEY, flush_interval=301.0)
        assert any("flush_interval" in str(w.message) for w in caught)

    def test_flush_interval_at_300_does_not_warn(self):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            LoggerConfig(api_key=_VALID_KEY, flush_interval=300.0)
        assert not any("flush_interval" in str(w.message) for w in caught)

    def test_valid_config_does_not_raise(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, batch_size=1, flush_interval=0.1)
        assert cfg.batch_size == 1

    def test_zero_max_queue_size_raises(self):
        with pytest.raises(ValueError, match="max_queue_size"):
            LoggerConfig(api_key=_VALID_KEY, max_queue_size=0)

    def test_negative_max_queue_size_raises(self):
        with pytest.raises(ValueError, match="max_queue_size"):
            LoggerConfig(api_key=_VALID_KEY, max_queue_size=-1)

    def test_valid_max_queue_size(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, max_queue_size=1)
        assert cfg.max_queue_size == 1

    def test_empty_endpoint_raises(self):
        with pytest.raises(ValueError, match="endpoint"):
            LoggerConfig(api_key=_VALID_KEY, endpoint="")

    def test_non_url_endpoint_raises(self):
        with pytest.raises(ValueError, match="endpoint"):
            LoggerConfig(api_key=_VALID_KEY, endpoint="not-a-url")

    def test_endpoint_normalised_in_config(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, endpoint="https://localhost:3000/v1/")
        assert cfg.endpoint == "https://localhost:3000"

    def test_https_endpoint_accepted(self):
        cfg = LoggerConfig(api_key=_VALID_KEY, endpoint="https://api.logirasdk.com")
        assert cfg.endpoint == "https://api.logirasdk.com"

    def test_default_endpoint_is_production(self):
        cfg = LoggerConfig(api_key=_VALID_KEY)
        assert cfg.endpoint == "https://api.logirasdk.com"

    def test_non_string_api_key_raises_type_error(self):
        """Passing a non-string api_key must raise TypeError, not AttributeError."""
        with pytest.raises(TypeError, match="api_key"):
            LoggerConfig(api_key=12345)  # type: ignore[arg-type]

    def test_none_api_key_raises_type_error(self):
        with pytest.raises(TypeError, match="api_key"):
            LoggerConfig(api_key=None)  # type: ignore[arg-type]

    def test_non_string_service_raises_type_error(self):
        with pytest.raises(TypeError, match="service"):
            LoggerConfig(api_key=_VALID_KEY, service=42)  # type: ignore[arg-type]

    def test_non_string_environment_raises_type_error(self):
        with pytest.raises(TypeError, match="environment"):
            LoggerConfig(api_key=_VALID_KEY, environment=True)  # type: ignore[arg-type]

    def test_http_endpoint_warns(self):
        """HTTP endpoints must trigger a UserWarning about plaintext API key transmission."""
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            LoggerConfig(api_key=_VALID_KEY, endpoint="http://localhost:3000")
        assert any(
            issubclass(w.category, UserWarning) and "plaintext" in str(w.message).lower()
            for w in caught
        )

    def test_https_endpoint_does_not_warn(self):
        """HTTPS endpoints must not trigger the plaintext warning."""
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            LoggerConfig(api_key=_VALID_KEY, endpoint="https://api.logirasdk.com")
        assert not any(
            issubclass(w.category, UserWarning) and "plaintext" in str(w.message).lower()
            for w in caught
        )

    def test_non_string_endpoint_raises_type_error(self):
        with pytest.raises(TypeError, match="endpoint"):
            LoggerConfig(api_key=_VALID_KEY, endpoint=None)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# LogEntry validation
# ---------------------------------------------------------------------------

class TestLogEntryValidation:
    def test_non_string_message_raises(self):
        lg = make_logger()
        with pytest.raises(TypeError, match="message"):
            lg.info(123)  # type: ignore[arg-type]

    def test_exception_message_raises(self):
        lg = make_logger()
        with pytest.raises(TypeError, match="message"):
            lg.info(Exception("oops"))  # type: ignore[arg-type]

    def test_non_string_created_at_raises_type_error(self):
        """created_at must be a str; passing an int must raise TypeError, not an index error."""
        lg = make_logger()
        with pytest.raises(TypeError, match="created_at"):
            lg.info("msg", created_at=20240101)  # type: ignore[arg-type]

    def test_non_string_trace_id_raises_type_error(self):
        """trace_id must be a str; a non-string must raise TypeError at enqueue time."""
        lg = make_logger()
        with pytest.raises(TypeError, match="trace_id"):
            lg.info("msg", trace_id=42)  # type: ignore[arg-type]

    def test_invalid_created_at_raises(self):
        lg = make_logger()
        with pytest.raises(ValueError, match="created_at"):
            lg.info("msg", created_at="not-a-date")

    def test_invalid_created_at_date_only_raises(self):
        """Plain date strings without a time component must be rejected."""
        lg = make_logger()
        with pytest.raises(ValueError, match="created_at"):
            lg.info("msg", created_at="2024-01-01")

    def test_invalid_created_at_bad_month_raises(self):
        lg = make_logger()
        with pytest.raises(ValueError, match="created_at"):
            lg.info("msg", created_at="2024-99-01T00:00:00Z")

    def test_invalid_created_at_lowercase_t_raises(self):
        """Lowercase 't' as separator is non-standard and must be rejected."""
        lg = make_logger()
        with pytest.raises(ValueError, match="created_at"):
            lg.info("msg", created_at="2024-01-01t00:00:00Z")

    def test_valid_created_at_with_z_suffix(self):
        lg = make_logger(batch_size=1)
        lg.info("msg", created_at="2024-01-01T00:00:00Z")
        lg.flush()
        assert lg.batches[-1][0]["created_at"] == "2024-01-01T00:00:00Z"

    def test_valid_created_at_with_offset(self):
        lg = make_logger(batch_size=1)
        lg.info("msg", created_at="2024-06-15T12:30:00+05:30")
        lg.flush()
        assert lg.batches[-1][0]["created_at"] == "2024-06-15T12:30:00+05:30"

    def test_valid_created_at_with_millis(self):
        lg = make_logger(batch_size=1)
        lg.info("msg", created_at="2024-01-01T00:00:00.123Z")
        lg.flush()
        assert lg.batches[-1][0]["created_at"] == "2024-01-01T00:00:00.123Z"


# ---------------------------------------------------------------------------
# Queue cap
# ---------------------------------------------------------------------------

class TestQueueCap:
    def test_entries_dropped_when_queue_full(self):
        lg = make_logger(batch_size=100, flush_interval=60.0, max_queue_size=3)
        for i in range(10):
            lg.info(f"msg {i}")
        with lg._lock:
            assert len(lg._queue) == 3

    def test_capped_entries_sent_on_flush(self):
        lg = make_logger(batch_size=100, flush_interval=60.0, max_queue_size=3)
        for i in range(10):
            lg.info(f"msg {i}")
        lg.flush()
        total = sum(len(b) for b in lg.batches)
        assert total == 3

    def test_requeue_capped_on_failure(self):
        lg = make_logger(batch_size=100, flush_interval=60.0, max_queue_size=5)
        lg._fail_next = True
        for i in range(3):
            lg.info(f"msg {i}")
        lg.flush()           # fails → 3 entries requeued
        for i in range(4):   # add 4 more → combined 7, capped to 5
            lg.info(f"new {i}")
        with lg._lock:
            assert len(lg._queue) == 5


# ---------------------------------------------------------------------------
# flush() return value
# ---------------------------------------------------------------------------

class TestFlushReturnValue:
    def test_flush_returns_true_on_success(self):
        lg = make_logger(batch_size=10)
        lg.info("msg")
        assert lg.flush() is True

    def test_flush_returns_true_on_empty_queue(self):
        lg = make_logger()
        assert lg.flush() is True

    def test_flush_returns_false_on_send_failure(self):
        lg = make_logger(batch_size=10)
        lg._fail_next = True
        lg.info("msg")
        assert lg.flush() is False

    def test_flush_returns_true_after_retry_succeeds(self):
        lg = make_logger(batch_size=10)
        lg._fail_next = True
        lg.info("msg")
        lg.flush()       # fails
        assert lg.flush() is True  # succeeds


# ---------------------------------------------------------------------------
# created_at / trace_id on named helpers
# ---------------------------------------------------------------------------

class TestNamedHelperKeywords:
    def test_info_created_at(self):
        lg = make_logger(batch_size=1)
        lg.info("msg", created_at="2024-01-01T00:00:00Z")
        lg.flush()
        assert lg.batches[-1][0]["created_at"] == "2024-01-01T00:00:00Z"

    def test_info_trace_id(self):
        lg = make_logger(batch_size=1)
        lg.info("msg", trace_id="t-001")
        lg.flush()
        assert lg.batches[-1][0]["trace_id"] == "t-001"

    def test_warn_created_at_and_trace_id(self):
        lg = make_logger(batch_size=1)
        lg.warn("msg", created_at="2024-01-01T00:00:00Z", trace_id="t-002")
        lg.flush()
        entry = lg.batches[-1][0]
        assert entry["created_at"] == "2024-01-01T00:00:00Z"
        assert entry["trace_id"] == "t-002"

    def test_error_created_at_and_trace_id(self):
        lg = make_logger(batch_size=1)
        lg.error("msg", created_at="2024-03-15T08:00:00Z", trace_id="t-003")
        lg.flush()
        entry = lg.batches[-1][0]
        assert entry["created_at"] == "2024-03-15T08:00:00Z"
        assert entry["trace_id"] == "t-003"

    def test_debug_created_at_and_trace_id(self):
        lg = make_logger(batch_size=1)
        lg.debug("msg", created_at="2024-12-31T23:59:59Z", trace_id="t-004")
        lg.flush()
        entry = lg.batches[-1][0]
        assert entry["created_at"] == "2024-12-31T23:59:59Z"
        assert entry["trace_id"] == "t-004"


# ---------------------------------------------------------------------------
# __repr__
# ---------------------------------------------------------------------------

class TestRepr:
    def test_repr_does_not_expose_api_key(self):
        lg = make_logger(service="auth")
        r = repr(lg)
        assert _VALID_KEY not in r
        assert "auth" in r

    def test_repr_contains_endpoint(self):
        lg = make_logger()
        assert "endpoint=" in repr(lg)


# ---------------------------------------------------------------------------
# LogLevel enum
# ---------------------------------------------------------------------------

class TestLogLevel:
    def test_string_equality(self):
        assert LogLevel.INFO == "info"
        assert LogLevel.WARN == "warn"
        assert LogLevel.ERROR == "error"
        assert LogLevel.DEBUG == "debug"

    def test_value_attribute(self):
        assert LogLevel.INFO.value == "info"


# ---------------------------------------------------------------------------
# Signal handling
# ---------------------------------------------------------------------------

class TestSigint:
    def test_sig_ign_does_not_raise_system_exit(self):
        """If the previous SIGINT handler was SIG_IGN, _handle_sigint must not raise SystemExit."""
        lg = make_logger()
        lg._old_sigint = signal.SIG_IGN
        # Must not raise SystemExit(0); if it does the test fails.
        lg._handle_sigint(signal.SIGINT, None)

    def test_sig_dfl_raises_keyboard_interrupt(self):
        """If the previous handler was SIG_DFL (default), _handle_sigint must raise KeyboardInterrupt."""
        lg = make_logger()
        lg._old_sigint = signal.SIG_DFL
        with pytest.raises(KeyboardInterrupt):
            lg._handle_sigint(signal.SIGINT, None)

    def test_callable_handler_is_invoked(self):
        """If the previous handler is callable, _handle_sigint must delegate to it."""
        lg = make_logger()
        called: list[tuple] = []
        lg._old_sigint = lambda signum, frame: called.append((signum, frame))
        lg._handle_sigint(signal.SIGINT, None)
        assert len(called) == 1
        assert called[0][0] == signal.SIGINT

    def test_sigint_while_lock_held_does_not_deadlock(self):
        """_handle_sigint must not deadlock when _lock is already held by the calling thread.

        threading.Lock is not reentrant: if a SIGINT fires while the main thread
        holds _lock inside _enqueue, calling flush() without the non-blocking
        guard would block forever.  This test replicates that condition by
        acquiring _lock before invoking _handle_sigint and verifying that the
        handler returns within 2 s.
        """
        lg = make_logger()
        lg._old_sigint = signal.SIG_IGN  # prevent KeyboardInterrupt from the handler

        completed: list[bool] = []

        def run() -> None:
            lg._lock.acquire()
            try:
                lg._handle_sigint(signal.SIGINT, None)
                completed.append(True)
            finally:
                lg._lock.release()

        t = threading.Thread(target=run)
        t.start()
        t.join(timeout=2)
        assert not t.is_alive(), "deadlock: _handle_sigint blocked waiting for _lock"
        assert completed == [True]
