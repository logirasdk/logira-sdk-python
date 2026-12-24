from __future__ import annotations

import math
import re
import warnings
from dataclasses import dataclass, field
from datetime import datetime as _dt
from enum import Enum
from typing import Any

# Format: lgr_(sandbox|live)_<64 lowercase hex chars>
_API_KEY_RE = re.compile(r"^lgr_(sandbox|live)_[0-9a-f]{64}$")

_MAX_BATCH_SIZE = 100  # hard limit enforced by the Logira API


class LogLevel(str, Enum):
    """Log severity levels.

    Inherits from ``str`` so ``LogLevel.INFO == "info"`` evaluates to
    ``True``.  You can pass either a ``LogLevel`` member or a plain
    lowercase string anywhere a level is accepted.
    """
    INFO  = "info"
    WARN  = "warn"
    ERROR = "error"
    DEBUG = "debug"


@dataclass
class LoggerConfig:
    """Configuration for :class:`Logger`.

    ``endpoint`` must be the base URL of the Logira API **without** a
    trailing ``/v1`` segment, e.g. ``"https://api.logirasdk.com"`` or
    ``"http://localhost:3000"``.  The SDK appends ``/v1/logs/batch``
    internally.  If ``/v1`` is accidentally included it will be stripped
    at construction time.

    ``environment`` overrides the ``APP_ENV`` environment variable.  Pass
    ``None`` (the default) to have the ``Logger`` read ``APP_ENV`` at
    construction time instead.

    ``api_key`` must match the format ``lgr_(sandbox|live)_<64 hex chars>``
    as issued by the Logira dashboard.

    ``batch_size`` is capped at 100 — the Logira API rejects batches larger
    than this with a permanent 400, which would cause silent log loss.
    """
    api_key:        str
    endpoint:       str         = "https://api.logirasdk.com"
    batch_size:     int         = 20
    flush_interval: float       = 5.0
    service:        str | None  = None
    environment:    str | None  = None
    max_queue_size: int         = 10_000

    def __post_init__(self) -> None:
        if not isinstance(self.api_key, str):
            raise TypeError(f"api_key must be a str, got {type(self.api_key).__name__}")
        self.api_key = self.api_key.strip()
        if not self.api_key:
            raise ValueError("api_key must not be empty")
        if not _API_KEY_RE.match(self.api_key):
            raise ValueError(
                "api_key must match the format lgr_(sandbox|live)_<64 hex chars> "
                "as issued by the Logira dashboard"
            )
        if self.service is not None:
            if not isinstance(self.service, str):
                raise TypeError(f"service must be a str, got {type(self.service).__name__}")
            self.service = self.service.strip()
            if not self.service:
                raise ValueError("service must not be an empty string; use None to omit it")
        if self.environment is not None:
            if not isinstance(self.environment, str):
                raise TypeError(f"environment must be a str, got {type(self.environment).__name__}")
            self.environment = self.environment.strip()
            if not self.environment:
                raise ValueError("environment must not be an empty string; use None to omit it")
        if self.batch_size < 1:
            raise ValueError(f"batch_size must be >= 1, got {self.batch_size}")
        if self.batch_size > _MAX_BATCH_SIZE:
            raise ValueError(
                f"batch_size must be <= {_MAX_BATCH_SIZE} (the Logira API hard limit); "
                f"got {self.batch_size}"
            )
        if not math.isfinite(self.flush_interval):
            raise ValueError(f"flush_interval must be a finite number, got {self.flush_interval}")
        if self.flush_interval <= 0:
            raise ValueError(f"flush_interval must be > 0, got {self.flush_interval}")
        if self.flush_interval > 300:
            warnings.warn(
                f"flush_interval={self.flush_interval!r} s is unusually large; "
                "logs will be buffered for a long time before being sent. "
                "Consider using a value <= 300 s.",
                UserWarning,
                stacklevel=2,
            )
        if self.max_queue_size < 1:
            raise ValueError(f"max_queue_size must be >= 1, got {self.max_queue_size}")
        # Normalise here so Logger and any caller reading config.endpoint agree.
        if not isinstance(self.endpoint, str):
            raise TypeError(f"endpoint must be a str, got {type(self.endpoint).__name__}")
        self.endpoint = self.endpoint.rstrip("/")
        # Strip any number of trailing /v1 segments (e.g. if the user accidentally
        # passed "https://api.logirasdk.com/v1/v1/").
        while self.endpoint.endswith("/v1"):
            self.endpoint = self.endpoint[:-3].rstrip("/")
        if not self.endpoint:
            raise ValueError("endpoint must not be empty")
        if not (self.endpoint.startswith("http://") or self.endpoint.startswith("https://")):
            raise ValueError("endpoint must start with http:// or https://")
        if self.endpoint.startswith("http://"):
            warnings.warn(
                "endpoint uses HTTP instead of HTTPS; the API key will be transmitted in "
                "plaintext. Use https:// in production.",
                UserWarning,
                stacklevel=2,
            )


@dataclass
class LogEntry:
    level:       LogLevel | str
    message:     str
    metadata:    dict[str, Any] | None = field(default=None)
    environment: str | None            = field(default=None)
    service:     str | None            = field(default=None)
    hostname:    str | None            = field(default=None)
    created_at:  str | None            = field(default=None)
    trace_id:    str | None            = field(default=None)

    def __post_init__(self) -> None:
        if not isinstance(self.message, str):
            raise TypeError(
                f"message must be a str, got {type(self.message).__name__}"
            )
        if self.trace_id is not None and not isinstance(self.trace_id, str):
            raise TypeError(f"trace_id must be a str, got {type(self.trace_id).__name__}")
        if self.created_at is not None:
            if not isinstance(self.created_at, str):
                raise TypeError(
                    f"created_at must be a str, got {type(self.created_at).__name__}"
                )
            # Require a time component (position 10 must be 'T' or space separator).
            # fromisoformat on Python 3.11+ accepts bare date strings like "2024-01-01"
            # but the API requires a full datetime, so we enforce the separator first.
            value = self.created_at
            if len(value) <= 10 or value[10] not in ("T", " "):
                raise ValueError(
                    f"created_at must be an ISO 8601 datetime string "
                    f"(e.g. '2024-01-01T00:00:00Z'), got {value!r}"
                )
            # Replace the Z suffix so fromisoformat works on Python < 3.11.
            try:
                _dt.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                raise ValueError(
                    f"created_at must be an ISO 8601 datetime string "
                    f"(e.g. '2024-01-01T00:00:00Z'), got {value!r}"
                )

    def to_dict(self) -> dict[str, Any]:
        level_str = self.level.value if isinstance(self.level, LogLevel) else self.level
        data: dict[str, Any] = {"level": level_str, "message": self.message}
        if self.metadata    is not None: data["metadata"]    = self.metadata
        if self.environment is not None: data["environment"] = self.environment
        if self.service     is not None: data["service"]     = self.service
        if self.hostname    is not None: data["hostname"]    = self.hostname
        if self.created_at  is not None: data["created_at"]  = self.created_at
        if self.trace_id    is not None: data["trace_id"]    = self.trace_id
        return data
