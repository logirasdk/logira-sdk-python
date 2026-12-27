# logira-sdk

Official Python client library for [Logira](https://logirasdk.com) — structured logging without the complexity.

## Installation

```bash
pip install logira-sdk-python
```

## Quick start

```python
from logira import Logger, LoggerConfig

logger = Logger(LoggerConfig(
    api_key="lgr_live_...",
    service="my-service",
))

logger.info("User signed in", metadata={"user_id": 42})
logger.warn("Slow query", metadata={"duration_ms": 850})
logger.error("Payment failed", metadata={"order_id": "abc-123"})
logger.debug("Cache miss", metadata={"key": "user:42"})

# Arbitrary log levels
logger.custom("trace", "Entering function", metadata={"fn": "process_order"})
```

## Configuration

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `api_key` | `str` | — | Project API key (required) |
| `service` | `str \| None` | `None` | Service name attached to every log entry |
| `batch_size` | `int` | `20` | Flush when this many entries are buffered |
| `flush_interval` | `float` | `5.0` | Flush every N seconds in the background |
| `endpoint` | `str` | `https://api.logirasdk.com` | API base URL (must start with `http://` or `https://`, without `/v1`) |
| `max_queue_size` | `int` | `10000` | Maximum entries held in memory; oldest entries are dropped when exceeded |

`created_at`, when supplied, must be an ISO 8601 datetime string (e.g. `"2024-01-01T00:00:00Z"`). An invalid value raises `ValueError` at call time.

## Shutdown

Logs are flushed automatically on process exit. To flush explicitly:

```python
sent = logger.flush()    # returns True if all entries sent, False if retryable failure
logger.shutdown()        # stop background thread; do not log after this
```

## Requirements

Python 3.10+. No external dependencies.
