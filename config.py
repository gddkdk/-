"""Настройки OKX Options Scalper. API-ключи хранятся здесь, без .env."""

# Вставь данные API-ключа OKX. Не отправляй их никому и не включай Withdraw.
API_KEY = "364442a9-b4ce-41b1-a746-28dec9da3e47"
API_SECRET = "C8B6067E35E28105C4DB913E6022C648"
API_PASSPHRASE = "20160789Za."

# Telegram: один раз укажи токен бота и числовой Telegram ID администратора.
TELEGRAM_BOT_TOKEN = "9277524142:AAEHVKOPmx8emsHo2IukoK125Mc6MbZD_KA"
TELEGRAM_ADMIN_ID = "6716942872"

# Use the API domain assigned to your OKX account. Do not change domains to bypass
# regional restrictions. Your previous logs used eea.okx.com, so it is the default.
OKX_BASE_URL = "https://eea.okx.com"

# Safe default: simulated trading only. This bot refuses to start in live mode.
DEMO_MODE = True

# Default trading settings
DEFAULT_DIRECTION = "up"       # "up" or "down"
DEFAULT_DURATION_MIN = 15      # 5 or 15
DEFAULT_AMOUNT_USDT = 1.0      # quote amount sent with an event-contract market order
MIN_AMOUNT_USDT = 0.01
MAX_AMOUNT_USDT = 100.0

# Runtime
DB_PATH = "/app/data/okx_event_bot.sqlite3"  # Railway persistent volume should be mounted at /app/data
POLL_INTERVAL_SECONDS = 5
HTTP_TIMEOUT_SECONDS = 12
LOG_LEVEL = "INFO"
