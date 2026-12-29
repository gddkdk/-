"""Configuration loaded from Railway environment variables."""
from __future__ import annotations

import os


def _env(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


def _int_env(name: str, default: int) -> int:
    raw = _env(name, str(default))
    try:
        return int(raw)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"Environment variable {name} must be an integer") from exc


def _float_env(name: str, default: float) -> float:
    raw = _env(name, str(default))
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"Environment variable {name} must be a number") from exc
    if value != value or value in (float("inf"), float("-inf")):
        raise RuntimeError(f"Environment variable {name} must be finite")
    return value


# Secrets must be configured in Railway -> Service -> Variables.
TELEGRAM_BOT_TOKEN = _env("TELEGRAM_BOT_TOKEN")
TELEGRAM_ADMIN_ID = _int_env("TELEGRAM_ADMIN_ID", 0)

# Separate credentials are required because OKX DEMO and REAL use different keys.
# Legacy OKX_API_* variables remain supported as DEMO credentials only.
OKX_DEMO_API_KEY = _env("OKX_DEMO_API_KEY", _env("OKX_API_KEY"))
OKX_DEMO_API_SECRET = _env("OKX_DEMO_API_SECRET", _env("OKX_API_SECRET"))
OKX_DEMO_API_PASSPHRASE = _env("OKX_DEMO_API_PASSPHRASE", _env("OKX_API_PASSPHRASE"))

OKX_REAL_API_KEY = _env("OKX_REAL_API_KEY")
OKX_REAL_API_SECRET = _env("OKX_REAL_API_SECRET")
OKX_REAL_API_PASSPHRASE = _env("OKX_REAL_API_PASSPHRASE")

# Backward-compatible aliases. Main selects credentials dynamically by DB mode.
OKX_API_KEY = OKX_DEMO_API_KEY
OKX_API_SECRET = OKX_DEMO_API_SECRET
OKX_API_PASSPHRASE = OKX_DEMO_API_PASSPHRASE

# Use only the API domain assigned to the account. This is not a region bypass.
OKX_BASE_URL = _env("OKX_BASE_URL", "https://eea.okx.com").rstrip("/")

DEFAULT_DURATION_MIN = 15  # This bot is locked to 15-minute BTC events.
DEFAULT_AMOUNT_USDT = _float_env("DEFAULT_AMOUNT_USDT", 1.0)
MIN_AMOUNT_USDT = _float_env("MIN_AMOUNT_USDT", 0.01)
MAX_AMOUNT_USDT = _float_env("MAX_AMOUNT_USDT", 100.0)

DB_PATH = _env("DB_PATH", "/app/data/okx_event_bot.sqlite3") or "/app/data/okx_event_bot.sqlite3"
POLL_INTERVAL_SECONDS = 1  # Poll the worker once per second for period starts.
HTTP_TIMEOUT_SECONDS = _int_env("HTTP_TIMEOUT_SECONDS", 12)
MARKET_SCAN_INTERVAL_SECONDS = 1  # Scan for a new 15m event once per second.
AUTO_RESUME_ON_RESTART = _env("AUTO_RESUME_ON_RESTART", "false").lower() in ("1", "true", "yes", "on")
# Must be set true only after manually verifying Open/Close Mode in the OKX UI.
EVENT_CONTRACTS_OPEN_CLOSE_MODE_CONFIRMED = _env(
    "EVENT_CONTRACTS_OPEN_CLOSE_MODE_CONFIRMED", "false"
).lower() in ("1", "true", "yes", "on")
LOG_LEVEL = _env("LOG_LEVEL", "INFO").upper()

# Backward-compatible aliases for older main.py revisions.
API_KEY = OKX_API_KEY
API_SECRET = OKX_API_SECRET
API_PASSPHRASE = OKX_API_PASSPHRASE
