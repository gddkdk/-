"""Настройки OKX Options Scalper. API-ключи хранятся здесь, без .env."""

# Вставь данные API-ключа OKX. Не отправляй их никому и не включай Withdraw.
API_KEY = "364442a9-b4ce-41b1-a746-28dec9da3e47"
API_SECRET = "C8B6067E35E28105C4DB913E6022C648"
API_PASSPHRASE = "ВСТАВЬ_API_PASSPHRASE"

# Telegram: один раз укажи токен бота и числовой Telegram ID администратора.
TELEGRAM_BOT_TOKEN = "9277524142:AAEHVKOPmx8emsHo2IukoK125Mc6MbZD_KA"
TELEGRAM_ADMIN_ID = 6716942872

# Домен зависит от РЕГИОНА РЕГИСТРАЦИИ аккаунта OKX.
# EEA: https://eea.okx.com | Global: https://openapi.okx.com | US: https://us.okx.com
BASE_URL = "https://eea.okx.com"

# EEA BTC/USD options family (OKX EEA product line).
# For a non-EEA account, check the exact family shown by OKX and change this.
OPTION_INST_FAMILY = "BTCUSD_UM"

# Режим REAL. Для защиты от случайного запуска реальные заявки изначально заблокированы.
TRADING_MODE = "REAL"  # REAL или DEMO
ALLOW_REAL_ORDERS = False
LIVE_CONFIRMATION = ""  # Для разблокировки впиши: I_UNDERSTAND_REAL_OPTIONS_RISK

# Торговля
UNDERLYING = "BTC-USD"          # BTC-USD или ETH-USD
TRADE_BUDGET_USD = 15.0         # Максимальная оценочная премия на одну сделку
MAX_OPEN_POSITIONS = 1
MAX_TRADES_PER_DAY = 5
MAX_DAILY_LOSS_USD = 10.0       # Оценочный дневной предел убытка

# Скальпинг: сигналы по закрытым индексным свечам OKX
FAST_BAR = "1m"
CONFIRM_BAR = "5m"
CANDLE_LIMIT = 100
EMA_FAST = 9
EMA_SLOW = 21
RSI_PERIOD = 14
CALL_RSI_MIN = 52.0
CALL_RSI_MAX = 70.0
PUT_RSI_MIN = 30.0
PUT_RSI_MAX = 48.0
COOLDOWN_SECONDS = 180

# Выбор опциона
MIN_EXPIRY_HOURS = 12
MAX_EXPIRY_HOURS = 120
MIN_ABS_DELTA = 0.30
MAX_ABS_DELTA = 0.65
MAX_SPREAD_PERCENT = 10.0
MIN_ASK_SIZE = 0.0               # 0 = не фильтровать по askSz

# Выход из длинного опциона (процент от премии, а не от базового BTC/ETH)
TAKE_PROFIT_PERCENT = 20.0
STOP_LOSS_PERCENT = 15.0
MAX_HOLD_MINUTES = 45
EXIT_BEFORE_EXPIRY_MINUTES = 30

# Исполнение лимитными IOC-заявками
ENTRY_PRICE_OFFSET_PERCENT = 0.0
EXIT_PRICE_OFFSET_PERCENT = 0.5
ORDER_WAIT_SECONDS = 12
POLL_INTERVAL_SECONDS = 10
REQUEST_TIMEOUT_SECONDS = 15

# Автоматически создаваемые файлы состояния и логов
STATE_FILE = "okx_options_state.json"
LOG_FILE = "okx_options_scalper.log"
SETTINGS_DB = "okx_options_settings.sqlite3"
