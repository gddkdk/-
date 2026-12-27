"""Configuration loaded from environment variables (Railway Variables)."""
import os


def _env(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


# Secrets: set these in Railway -> Service -> Variables.
TELEGRAM_BOT_TOKEN = _env("TELEGRAM_BOT_TOKEN")
TELEGRAM_ADMIN_ID = int(_env("TELEGRAM_ADMIN_ID", "0") or "0")

OKX_API_KEY = _env("OKX_API_KEY")
OKX_API_SECRET = _env("OKX_API_SECRET")
OKX_API_PASSPHRASE = _env("OKX_API_PASSPHRASE")

# Optional settings. Keep the account-assigned API domain; do not use this to
# bypass regional restrictions.
OKX_BASE_URL = _env("OKX_BASE_URL", "https://eea.okx.com").rstrip("/")
DEMO_MODE = _env("DEMO_MODE", "true").lower() in ("1", "true", "yes", "on")

DEFAULT_DIRECTION = _env("DEFAULT_DIRECTION", "up").lower()
DEFAULT_DURATION_MIN = int(_env("DEFAULT_DURATION_MIN", "15"))
DEFAULT_AMOUNT_USDT = float(_env("DEFAULT_AMOUNT_USDT", "1.0"))
MIN_AMOUNT_USDT = float(_env("MIN_AMOUNT_USDT", "0.01"))
MAX_AMOUNT_USDT = float(_env("MAX_AMOUNT_USDT", "100.0"))

DB_PATH = _env("DB_PATH", "/app/data/okx_event_bot.sqlite3")
POLL_INTERVAL_SECONDS = int(_env("POLL_INTERVAL_SECONDS", "5"))
HTTP_TIMEOUT_SECONDS = int(_env("HTTP_TIMEOUT_SECONDS", "12"))
LOG_LEVEL = _env("LOG_LEVEL", "INFO").upper()

# Backward-compatible aliases for code/config versions that use legacy names.
API_KEY = OKX_API_KEY
API_SECRET = OKX_API_SECRET
API_PASSPHRASE = OKX_API_PASSPHRASE
