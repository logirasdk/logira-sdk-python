"""Send 80 test logs across 4 services using a sandbox API key.

Usage:
    python scripts/consume_test.py [API_KEY]

If API_KEY is not supplied the script reads the LOGIRA_API_KEY environment
variable.  Loggers are shut down cleanly before the script exits.
"""

from __future__ import annotations

import os
import sys

# Allow running directly without `pip install -e .` by adding src/ to the path.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from logira import Logger, LoggerConfig

API_KEY = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("LOGIRA_API_KEY", "")

if not API_KEY:
    print("Usage: python scripts/consume_test.py <API_KEY>")
    print("       or set LOGIRA_API_KEY environment variable")
    sys.exit(1)

SERVICES = ["auth-service", "api-gateway", "worker", "mailer"]

# Each Logger instance registers a SIGINT handler that chains to the previous one.
# On Ctrl+C all four flush in sequence; worst-case delay is 4 × 25 s (join timeout)
# if the network is unreachable and both a periodic and terminal flush time out per logger.
loggers = [
    Logger(LoggerConfig(api_key=API_KEY, service=svc, batch_size=20, flush_interval=5.0))
    for svc in SERVICES
]

LEVELS = ["info", "warn", "error", "debug", "info"]

for i in range(80):
    svc_index   = i % len(SERVICES)
    level_index = i % len(LEVELS)
    lg    = loggers[svc_index]
    level = LEVELS[level_index]

    msg      = f"Test log {i + 1} from {SERVICES[svc_index]}"
    metadata = {"index": i, "batch": i // 20}

    lg.custom(level, msg, metadata=metadata, trace_id=f"trace-{i:04d}")

print("Shutting down loggers …")
for lg in loggers:
    lg.shutdown()

print("Done — 80 logs sent.")
