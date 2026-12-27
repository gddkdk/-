from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import sqlite3
import threading
import signal
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN, InvalidOperation
from typing import Any
from urllib.parse import urlencode

import requests
import telebot
from telebot import types
import config

STOP = False
HTTP = requests.Session()
HTTP.headers.update({"Content-Type": "application/json", "User-Agent": "OKX-Options-Scalper/1.0"})


def dec(value: Any, default: str = "0") -> Decimal:
    try:
        return Decimal(str(value if value not in (None, "") else default))
    except Exception:
        return Decimal(default)


def fmt(value: Decimal) -> str:
    return format(value.normalize(), "f")


def floor_step(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        raise ValueError("Некорректный шаг цены/количества")
    return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso() -> str:
    return utc_now().isoformat(timespec="milliseconds").replace("+00:00", "Z")


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(config.LOG_FILE, encoding="utf-8"),
        ],
    )


def load_state() -> dict:
    try:
        with open(config.STATE_FILE, "r", encoding="utf-8") as file:
            state = json.load(file)
    except (OSError, json.JSONDecodeError):
        state = {}
    state.setdefault("date", utc_now().date().isoformat())
    state.setdefault("trades_today", 0)
    state.setdefault("daily_pnl_usd_est", 0.0)
    state.setdefault("last_entry_ts", 0.0)
    state.setdefault("position", None)
    state.setdefault("pending_order", None)
    return state


def save_state(state: dict) -> None:
    temp_path = config.STATE_FILE + ".tmp"
    with open(temp_path, "w", encoding="utf-8") as file:
        json.dump(state, file, ensure_ascii=False, indent=2)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temp_path, config.STATE_FILE)


# ---------------- Telegram control + persistent settings ----------------
SETTINGS_LOCK = threading.RLock()
PENDING_INPUT: dict[int, str] = {}
TG: telebot.TeleBot | None = None

SETTING_SPECS = {
    "TRADE_BUDGET_USD": ("Сумма сделки", Decimal("0.01"), Decimal("100"), "USDT", "float"),
    "MAX_TRADES_PER_DAY": ("Сделок в день", Decimal("1"), Decimal("50"), "шт.", "int"),
    "MAX_DAILY_LOSS_USD": ("Дневной лимит убытка", Decimal("0.01"), Decimal("1000"), "USDT", "float"),
    "EMA_FAST": ("EMA быстрая", Decimal("2"), Decimal("50"), "период", "int"),
    "EMA_SLOW": ("EMA медленная", Decimal("3"), Decimal("200"), "период", "int"),
    "RSI_PERIOD": ("Период RSI", Decimal("2"), Decimal("50"), "период", "int"),
    "CALL_RSI_MIN": ("CALL: RSI минимум", Decimal("1"), Decimal("99"), "RSI", "float"),
    "CALL_RSI_MAX": ("CALL: RSI максимум", Decimal("1"), Decimal("100"), "RSI", "float"),
    "PUT_RSI_MIN": ("PUT: RSI минимум", Decimal("0"), Decimal("99"), "RSI", "float"),
    "PUT_RSI_MAX": ("PUT: RSI максимум", Decimal("1"), Decimal("100"), "RSI", "float"),
    "COOLDOWN_SECONDS": ("Пауза между входами", Decimal("0"), Decimal("86400"), "сек.", "int"),
    "MIN_EXPIRY_HOURS": ("Мин. время до экспирации", Decimal("1"), Decimal("720"), "часов", "int"),
    "MAX_EXPIRY_HOURS": ("Макс. время до экспирации", Decimal("1"), Decimal("720"), "часов", "int"),
    "MIN_ABS_DELTA": ("Минимальная Delta", Decimal("0.01"), Decimal("0.99"), "Delta", "float"),
    "MAX_ABS_DELTA": ("Максимальная Delta", Decimal("0.01"), Decimal("0.99"), "Delta", "float"),
    "MAX_SPREAD_PERCENT": ("Макс. спред", Decimal("0.1"), Decimal("100"), "%", "float"),
    "TAKE_PROFIT_PERCENT": ("Тейк-профит", Decimal("0.1"), Decimal("500"), "%", "float"),
    "STOP_LOSS_PERCENT": ("Стоп-лосс", Decimal("0.1"), Decimal("100"), "%", "float"),
    "MAX_HOLD_MINUTES": ("Макс. удержание позиции", Decimal("1"), Decimal("1440"), "минут", "int"),
    "EXIT_BEFORE_EXPIRY_MINUTES": ("Закрывать до экспирации", Decimal("1"), Decimal("1440"), "минут", "int"),
    "POLL_INTERVAL_SECONDS": ("Интервал проверки позиции", Decimal("2"), Decimal("300"), "сек.", "int"),
}


def settings_db() -> sqlite3.Connection:
    db_path = config.SETTINGS_DB
    # Railway persistent volume: use /app/data automatically when mounted.
    if not os.path.isabs(db_path) and os.path.isdir("/app/data"):
        db_path = os.path.join("/app/data", os.path.basename(db_path))
    parent = os.path.dirname(os.path.abspath(db_path))
    os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=15)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)")
    conn.execute("CREATE TABLE IF NOT EXISTS control (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    conn.commit()
    return conn


def read_setting(key: str, default: Any) -> Any:
    with SETTINGS_LOCK:
        with settings_db() as conn:
            row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    if not row:
        return default
    try:
        if isinstance(default, int) and not isinstance(default, bool):
            return int(row[0])
        if isinstance(default, float):
            return float(row[0])
        return row[0]
    except (TypeError, ValueError):
        return default


def write_setting(key: str, value: Any) -> None:
    with SETTINGS_LOCK:
        with settings_db() as conn:
            conn.execute("INSERT INTO settings(key,value,updated_at) VALUES(?,?,CURRENT_TIMESTAMP) ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=CURRENT_TIMESTAMP", (key, str(value)))
            conn.commit()


def get_bot_enabled() -> bool:
    with SETTINGS_LOCK:
        with settings_db() as conn:
            row = conn.execute("SELECT value FROM control WHERE key='bot_enabled'").fetchone()
    return bool(row and row[0] == "1")


def set_bot_enabled(enabled: bool) -> None:
    with SETTINGS_LOCK:
        with settings_db() as conn:
            conn.execute("INSERT INTO control(key,value) VALUES('bot_enabled',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", ("1" if enabled else "0",))
            conn.commit()


def refresh_runtime_settings() -> None:
    """Apply SQLite values to the running config module without restarting."""
    for key in SETTING_SPECS:
        current = getattr(config, key)
        setattr(config, key, read_setting(key, current))


def initialize_settings() -> None:
    with SETTINGS_LOCK:
        with settings_db() as conn:
            for key in SETTING_SPECS:
                value = getattr(config, key)
                conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (key, str(value)))
            conn.execute("INSERT OR IGNORE INTO control(key,value) VALUES('bot_enabled','0')")
            conn.commit()
    refresh_runtime_settings()


def is_admin(message_or_call: Any) -> bool:
    user = getattr(message_or_call, "from_user", None)
    return bool(user and int(user.id) == int(config.TELEGRAM_ADMIN_ID))


def main_keyboard() -> types.InlineKeyboardMarkup:
    keyboard = types.InlineKeyboardMarkup(row_width=2)
    enabled = get_bot_enabled()
    keyboard.add(types.InlineKeyboardButton("⏸ Остановить" if enabled else "▶️ Запустить", callback_data="toggle_bot"))
    keyboard.add(types.InlineKeyboardButton("⚙️ Настройки", callback_data="settings"),
                 types.InlineKeyboardButton("📊 Статус", callback_data="status"))
    return keyboard


def settings_keyboard() -> types.InlineKeyboardMarkup:
    keyboard = types.InlineKeyboardMarkup(row_width=2)
    buttons = []
    for key, spec in SETTING_SPECS.items():
        label, _low, _high, unit, _kind = spec
        value = getattr(config, key)
        buttons.append(types.InlineKeyboardButton(f"{label}: {value} {unit}", callback_data=f"edit:{key}"))
    for i in range(0, len(buttons), 2):
        keyboard.row(*buttons[i:i + 2])
    keyboard.add(types.InlineKeyboardButton("⬅️ Главное меню", callback_data="home"))
    return keyboard


def status_text() -> str:
    refresh_runtime_settings()
    mode = config.TRADING_MODE.upper()
    real_ok = (mode != "REAL" or (config.ALLOW_REAL_ORDERS and config.LIVE_CONFIRMATION == "I_UNDERSTAND_REAL_OPTIONS_RISK"))
    gate = "разрешены настройками безопасности" if real_ok else "ЗАБЛОКИРОВАНЫ защитой config.py"
    return (
        "🤖 OKX Options Scalper\n"
        f"Автоторговля: {'ВКЛЮЧЕНА' if get_bot_enabled() else 'ВЫКЛЮЧЕНА'}\n"
        f"Режим: {mode}; реальные заявки: {gate}\n"
        f"Сумма сделки: {config.TRADE_BUDGET_USD} USDT\n"
        f"Лимит сделок/день: {config.MAX_TRADES_PER_DAY}\n"
        f"EMA: {config.EMA_FAST}/{config.EMA_SLOW}; RSI: {config.RSI_PERIOD}\n"
        f"TP/SL: {config.TAKE_PROFIT_PERCENT}% / {config.STOP_LOSS_PERCENT}%\n"
        f"Проверка: каждые {config.POLL_INTERVAL_SECONDS} сек."
    )


def start_telegram() -> None:
    global TG
    if not config.TELEGRAM_BOT_TOKEN or "ВСТАВЬ" in config.TELEGRAM_BOT_TOKEN or int(config.TELEGRAM_ADMIN_ID) <= 0:
        raise RuntimeError("Заполни TELEGRAM_BOT_TOKEN и TELEGRAM_ADMIN_ID в config.py один раз для подключения Telegram")
    TG = telebot.TeleBot(config.TELEGRAM_BOT_TOKEN, parse_mode="HTML")

    @TG.message_handler(commands=["start", "menu"])
    def command_start(message):
        if not is_admin(message):
            return
        TG.send_message(message.chat.id, "Панель управления OKX-ботом:", reply_markup=main_keyboard())

    @TG.callback_query_handler(func=lambda call: True)
    def callback_handler(call):
        if not is_admin(call):
            TG.answer_callback_query(call.id, "Нет доступа", show_alert=True)
            return
        data = call.data or ""
        TG.answer_callback_query(call.id)
        if data == "home":
            TG.edit_message_text("Панель управления OKX-ботом:", call.message.chat.id, call.message.message_id, reply_markup=main_keyboard())
        elif data == "toggle_bot":
            new_value = not get_bot_enabled()
            set_bot_enabled(new_value)
            TG.edit_message_text(("✅ Автоторговля включена." if new_value else "⏸ Автоторговля остановлена.") + "\n" + status_text(), call.message.chat.id, call.message.message_id, reply_markup=main_keyboard())
        elif data == "settings":
            refresh_runtime_settings()
            TG.edit_message_text("Выбери параметр. После нажатия отправь новое число обычным сообщением:", call.message.chat.id, call.message.message_id, reply_markup=settings_keyboard())
        elif data == "status":
            TG.edit_message_text(status_text(), call.message.chat.id, call.message.message_id, reply_markup=main_keyboard())
        elif data.startswith("edit:"):
            key = data.split(":", 1)[1]
            if key not in SETTING_SPECS:
                return
            PENDING_INPUT[call.message.chat.id] = key
            label, low, high, unit, _kind = SETTING_SPECS[key]
            current = getattr(config, key)
            TG.send_message(call.message.chat.id, f"✏️ <b>{label}</b>\nТекущее значение: <b>{current} {unit}</b>\nВведи новое значение от <b>{low}</b> до <b>{high}</b>.\nДля отмены отправь /cancel.")

    @TG.message_handler(commands=["cancel"])
    def cancel_input(message):
        if not is_admin(message):
            return
        PENDING_INPUT.pop(message.chat.id, None)
        TG.send_message(message.chat.id, "Изменение отменено.", reply_markup=main_keyboard())

    @TG.message_handler(func=lambda message: True, content_types=["text"])
    def numeric_input(message):
        if not is_admin(message):
            return
        key = PENDING_INPUT.get(message.chat.id)
        if not key:
            return
        if message.text.strip().lower() in {"/cancel", "отмена"}:
            PENDING_INPUT.pop(message.chat.id, None)
            TG.send_message(message.chat.id, "Изменение отменено.", reply_markup=main_keyboard())
            return
        label, low, high, unit, kind = SETTING_SPECS[key]
        try:
            raw = message.text.strip().replace(",", ".")
            number = Decimal(raw)
            if not number.is_finite() or number < low or number > high:
                raise ValueError
            if kind == "int" and number != number.to_integral_value():
                raise ValueError
            value = int(number) if kind == "int" else float(number)
            # Keep paired strategy ranges logically valid.
            if key == "EMA_FAST" and value >= config.EMA_SLOW:
                TG.send_message(message.chat.id, f"EMA быстрая должна быть меньше EMA медленной ({config.EMA_SLOW}). Введи другое значение.")
                return
            if key == "EMA_SLOW" and value <= config.EMA_FAST:
                TG.send_message(message.chat.id, f"EMA медленная должна быть больше EMA быстрой ({config.EMA_FAST}). Введи другое значение.")
                return
            if key == "CALL_RSI_MIN" and value >= config.CALL_RSI_MAX:
                TG.send_message(message.chat.id, "CALL RSI минимум должен быть меньше максимума.")
                return
            if key == "CALL_RSI_MAX" and value <= config.CALL_RSI_MIN:
                TG.send_message(message.chat.id, "CALL RSI максимум должен быть больше минимума.")
                return
            if key == "PUT_RSI_MIN" and value >= config.PUT_RSI_MAX:
                TG.send_message(message.chat.id, "PUT RSI минимум должен быть меньше максимума.")
                return
            if key == "PUT_RSI_MAX" and value <= config.PUT_RSI_MIN:
                TG.send_message(message.chat.id, "PUT RSI максимум должен быть больше минимума.")
                return
            if key == "MIN_EXPIRY_HOURS" and value >= config.MAX_EXPIRY_HOURS:
                TG.send_message(message.chat.id, "Минимальная экспирация должна быть меньше максимальной.")
                return
            if key == "MAX_EXPIRY_HOURS" and value <= config.MIN_EXPIRY_HOURS:
                TG.send_message(message.chat.id, "Максимальная экспирация должна быть больше минимальной.")
                return
            if key == "MIN_ABS_DELTA" and value >= config.MAX_ABS_DELTA:
                TG.send_message(message.chat.id, "Минимальная Delta должна быть меньше максимальной.")
                return
            if key == "MAX_ABS_DELTA" and value <= config.MIN_ABS_DELTA:
                TG.send_message(message.chat.id, "Максимальная Delta должна быть больше минимальной.")
                return
        except (InvalidOperation, ValueError, TypeError):
            TG.send_message(message.chat.id, f"❌ Неверное значение. Введи число от {low} до {high} {unit}.")
            return
        write_setting(key, value)
        setattr(config, key, value)
        PENDING_INPUT.pop(message.chat.id, None)
        TG.send_message(message.chat.id, f"✅ <b>{label}</b> изменено: <b>{value} {unit}</b>\nЗначение сохранено в базе данных и применяется без перезапуска.", reply_markup=settings_keyboard())

    threading.Thread(target=lambda: TG.infinity_polling(skip_pending=True, timeout=20, long_polling_timeout=20), daemon=True, name="telegram-polling").start()
    logging.info("Telegram-панель управления запущена.")


class OKX:
    def __init__(self) -> None:
        self.base_url = config.BASE_URL.rstrip("/")
        self.demo = config.TRADING_MODE.upper() == "DEMO"

    def _auth_headers(self, method: str, request_path: str, body: str = "") -> dict:
        timestamp = utc_iso()
        prehash = timestamp + method.upper() + request_path + body
        signature = base64.b64encode(
            hmac.new(
                config.API_SECRET.encode("utf-8"),
                prehash.encode("utf-8"),
                hashlib.sha256,
            ).digest()
        ).decode("utf-8")
        headers = {
            "OK-ACCESS-KEY": config.API_KEY,
            "OK-ACCESS-SIGN": signature,
            "OK-ACCESS-TIMESTAMP": timestamp,
            "OK-ACCESS-PASSPHRASE": config.API_PASSPHRASE,
        }
        if self.demo:
            headers["x-simulated-trading"] = "1"
        return headers

    def request(
        self,
        method: str,
        path: str,
        params: dict | None = None,
        payload: dict | None = None,
        private: bool = False,
    ) -> list:
        params = params or {}
        query = "?" + urlencode(params) if params else ""
        request_path = path + query
        body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False) if payload else ""
        headers = self._auth_headers(method, request_path, body) if private else {}
        if self.demo:
            headers["x-simulated-trading"] = "1"

        response = HTTP.request(
            method=method.upper(),
            url=self.base_url + request_path,
            data=body if body else None,
            headers=headers,
            timeout=config.REQUEST_TIMEOUT_SECONDS,
        )

        # OKX often returns a useful JSON error code (50101, 50105, 50110, 50113)
        # together with HTTP 401. Parse it before raise_for_status() so the log
        # explains the actual authentication problem instead of only saying 401.
        try:
            result = response.json()
        except ValueError:
            result = {}

        if not response.ok:
            code = str(result.get("code", "HTTP_ERROR"))
            message = str(result.get("msg") or response.text[:500] or response.reason)
            hints = {
                "50101": "API-ключ не соответствует среде: для DEMO создай отдельный Demo API Key; для REAL используй обычный API Key.",
                "50102": "Время запроса отклонено OKX: проверь синхронизацию часов сервера.",
                "50103": "Не передан OK-ACCESS-KEY.",
                "50104": "Не передан OK-ACCESS-PASSPHRASE.",
                "50105": "Неверная API Passphrase.",
                "50106": "Не передана подпись OK-ACCESS-SIGN.",
                "50107": "Не передан timestamp.",
                "50110": "IP Railway не входит в IP whitelist API-ключа.",
                "50111": "Неверный или неизвестный API Key.",
                "50112": "Неверный формат или значение timestamp.",
                "50113": "Неверная подпись: проверь API Secret, timestamp, request path и тело запроса.",
                "50114": "OKX отклонила авторизацию API.",
            }
            hint = hints.get(code, "Проверь API-ключ, региональный домен, права и ответ OKX.")
            logging.error("OKX HTTP %s, code=%s, msg=%s; подсказка: %s",
                          response.status_code, code, message, hint)
            raise RuntimeError(
                f"OKX авторизация/HTTP ошибка {response.status_code}, code={code}: {message}. {hint}"
            )

        if not result:
            raise RuntimeError(f"OKX вернула не-JSON ответ: {response.text[:500]}")
        if result.get("code") != "0":
            raise RuntimeError(f"OKX API {result.get('code')}: {result.get('msg')}")
        return result.get("data", [])

    def get(self, path: str, params: dict | None = None, private: bool = False) -> list:
        return self.request("GET", path, params=params, private=private)

    def post(self, path: str, payload: dict) -> list:
        return self.request("POST", path, payload=payload, private=True)

    def instruments(self) -> list:
        # Current OKX V5 documentation requires instFamily for OPTION.
        return self.get("/api/v5/public/instruments", {
            "instType": "OPTION", "instFamily": config.OPTION_INST_FAMILY
        })

    def option_summaries(self) -> list:
        return self.get("/api/v5/public/opt-summary", {
            "instFamily": config.OPTION_INST_FAMILY
        })

    def option_tickers(self, inst_family: str | None = None) -> list:
        params = {
            "instType": "OPTION",
            "instFamily": inst_family or config.OPTION_INST_FAMILY,
        }
        return self.get("/api/v5/market/tickers", params)

    def ticker(self, inst_id: str) -> dict | None:
        rows = self.get("/api/v5/market/ticker", {"instId": inst_id})
        return rows[0] if rows else None

    def index_ticker(self) -> Decimal:
        rows = self.get("/api/v5/market/index-tickers", {"instId": config.UNDERLYING})
        if not rows or dec(rows[0].get("idxPx")) <= 0:
            raise RuntimeError(f"Нет индексной цены для {config.UNDERLYING}")
        return dec(rows[0]["idxPx"])

    def index_candles(self, bar: str) -> list:
        return self.get("/api/v5/market/index-candles", {
            "instId": config.UNDERLYING,
            "bar": bar,
            "limit": str(config.CANDLE_LIMIT),
        })

    def account_config(self) -> dict:
        rows = self.get("/api/v5/account/config", private=True)
        return rows[0] if rows else {}

    def balance(self) -> list:
        return self.get("/api/v5/account/balance", private=True)

    def positions(self) -> list:
        return self.get("/api/v5/account/positions", {"instType": "OPTION"}, private=True)

    def order_details(self, inst_id: str, ord_id: str | None = None,
                      cl_ord_id: str | None = None) -> dict | None:
        params = {"instId": inst_id}
        if ord_id:
            params["ordId"] = ord_id
        elif cl_ord_id:
            params["clOrdId"] = cl_ord_id
        else:
            raise ValueError("Нужен ordId или clOrdId")
        rows = self.get("/api/v5/trade/order", params, private=True)
        return rows[0] if rows else None

    def place_option_limit_ioc(
        self, inst_id: str, side: str, price: Decimal, size: Decimal,
        price_mode: str, client_id: str,
    ) -> dict:
        payload = {
            "instId": inst_id,
            "tdMode": "cash",
            "clOrdId": client_id,
            "side": side,
            "ordType": "ioc",
            "sz": fmt(size),
        }
        if price_mode == "USD":
            payload["pxUsd"] = fmt(price)
        else:
            payload["px"] = fmt(price)

        rows = self.post("/api/v5/trade/order", payload)
        if not rows or rows[0].get("sCode") != "0":
            raise RuntimeError(f"OKX отклонила заявку: {rows}")
        return rows[0]


def ema(values: list[float], period: int) -> float | None:
    if len(values) < period:
        return None
    alpha = 2.0 / (period + 1.0)
    result = sum(values[:period]) / period
    for value in values[period:]:
        result = value * alpha + result * (1.0 - alpha)
    return result


def rsi(values: list[float], period: int) -> float:
    if len(values) <= period:
        return 50.0
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gains = [max(change, 0.0) for change in changes]
    losses = [max(-change, 0.0) for change in changes]
    avg_gain = sum(gains[-period:]) / period
    avg_loss = sum(losses[-period:]) / period
    if avg_loss == 0:
        return 100.0
    relative_strength = avg_gain / avg_loss
    return 100.0 - 100.0 / (1.0 + relative_strength)


def confirmed_closes(rows: list, confirm_index: int) -> list[float]:
    # OKX returns candles newest first. Keep only closed bars, oldest to newest.
    closed = [row for row in reversed(rows) if len(row) > confirm_index and row[confirm_index] == "1"]
    return [float(row[4]) for row in closed]


def get_market_signal(api: OKX) -> str | None:
    fast_closes = confirmed_closes(api.index_candles(config.FAST_BAR), 5)
    confirm_closes = confirmed_closes(api.index_candles(config.CONFIRM_BAR), 5)
    required = max(config.EMA_SLOW, config.RSI_PERIOD) + 3
    if len(fast_closes) < required or len(confirm_closes) < config.EMA_SLOW + 2:
        logging.info("Недостаточно закрытых свечей для сигнала.")
        return None

    fast_ema = ema(fast_closes, config.EMA_FAST)
    slow_ema = ema(fast_closes, config.EMA_SLOW)
    confirm_fast = ema(confirm_closes, config.EMA_FAST)
    confirm_slow = ema(confirm_closes, config.EMA_SLOW)
    strength = rsi(fast_closes, config.RSI_PERIOD)
    last = fast_closes[-1]
    previous = fast_closes[-2]

    call_signal = (
        fast_ema is not None and slow_ema is not None
        and confirm_fast is not None and confirm_slow is not None
        and fast_ema > slow_ema
        and confirm_fast > confirm_slow
        and last > fast_ema and last > previous
        and config.CALL_RSI_MIN <= strength <= config.CALL_RSI_MAX
    )
    put_signal = (
        fast_ema is not None and slow_ema is not None
        and confirm_fast is not None and confirm_slow is not None
        and fast_ema < slow_ema
        and confirm_fast < confirm_slow
        and last < fast_ema and last < previous
        and config.PUT_RSI_MIN <= strength <= config.PUT_RSI_MAX
    )

    logging.info("Рынок: close=%.2f EMA9=%.2f EMA21=%.2f RSI=%.1f",
                 last, fast_ema or 0, slow_ema or 0, strength)
    if call_signal:
        return "C"
    if put_signal:
        return "P"
    return None


def price_mode_for(inst: dict) -> str:
    settle = str(inst.get("settleCcy") or "").upper()
    if settle in {"USDC", "USDT", "USD", "USDG"} or "_UM-" in inst.get("instId", ""):
        return "USD"
    base_coin = config.UNDERLYING.split("-")[0].upper()
    if settle == base_coin:
        return "COIN"
    raise ValueError(f"Неизвестная валюта расчёта опциона: {settle or 'пусто'}")


def option_bid_ask(ticker: dict, price_mode: str) -> tuple[Decimal, Decimal]:
    """Return best bid/ask in the same quote unit used for this option order."""
    if price_mode == "USD":
        bid_value = ticker.get("bidPxUsd") or ticker.get("bidPx")
        ask_value = ticker.get("askPxUsd") or ticker.get("askPx")
    else:
        bid_value = ticker.get("bidPx")
        ask_value = ticker.get("askPx")
    return dec(bid_value), dec(ask_value)


def contract_base_value(inst: dict) -> Decimal:
    # Fail closed: never guess the multiplier, because a wrong contract size
    # can multiply the actual premium far beyond the configured USD budget.
    if not inst.get("ctVal") or not inst.get("ctMult"):
        raise ValueError("OKX не вернула ctVal/ctMult для опциона")
    ct_val = dec(inst.get("ctVal"))
    ct_mult = dec(inst.get("ctMult"))
    if ct_val <= 0 or ct_mult <= 0:
        raise ValueError("У опциона отсутствуют корректные ctVal/ctMult")
    return ct_val * ct_mult


def get_option_candidates(api: OKX, opt_type: str) -> list[dict]:
    instruments = api.instruments()
    if not instruments:
        return []

    summary_rows = api.option_summaries()
    summaries = {item.get("instId"): item for item in summary_rows}
    family = next(
        (item.get("instFamily") for item in instruments if item.get("instFamily")),
        config.OPTION_INST_FAMILY,
    )
    tickers = api.option_tickers(family)
    if not tickers:
        tickers = api.option_tickers()
    ticker_map = {item.get("instId"): item for item in tickers}

    now_ms = int(time.time() * 1000)
    index_price = api.index_ticker()
    candidates = []
    for inst in instruments:
        inst_id = inst.get("instId", "")
        if not inst_id or inst.get("state") != "live" or inst.get("optType") != opt_type:
            continue
        try:
            expiry_ms = int(inst.get("expTime") or 0)
            expiry_hours = (expiry_ms - now_ms) / 3_600_000
            if not config.MIN_EXPIRY_HOURS <= expiry_hours <= config.MAX_EXPIRY_HOURS:
                continue

            summary = summaries.get(inst_id)
            ticker = ticker_map.get(inst_id)
            if not summary or not ticker:
                continue
            delta = abs(float(summary.get("delta") or 0))
            if not config.MIN_ABS_DELTA <= delta <= config.MAX_ABS_DELTA:
                continue

            price_mode = price_mode_for(inst)
            bid, ask = option_bid_ask(ticker, price_mode)
            bid_size = dec(ticker.get("bidSz"))
            ask_size = dec(ticker.get("askSz"))
            if bid <= 0 or ask <= 0 or ask < bid:
                continue
            if ask_size < dec(config.MIN_ASK_SIZE):
                continue

            mid = (bid + ask) / Decimal("2")
            spread_pct = float((ask - bid) / mid * Decimal("100")) if mid > 0 else 999.0
            if spread_pct > config.MAX_SPREAD_PERCENT:
                continue

            base_value = contract_base_value(inst)
            premium_unit_price = ask * base_value
            premium_usd = premium_unit_price if price_mode == "USD" else premium_unit_price * index_price

            lot_size = dec(inst.get("lotSz"))
            min_size = dec(inst.get("minSz"))
            tick_size = dec(inst.get("tickSz"))
            if min(lot_size, min_size, tick_size) <= 0 or premium_usd <= 0:
                continue

            candidates.append({
                "inst": inst,
                "ticker": ticker,
                "delta": delta,
                "bid": bid,
                "ask": ask,
                "spread_pct": spread_pct,
                "expiry_hours": expiry_hours,
                "price_mode": price_mode,
                "base_value": base_value,
                "premium_usd_per_contract": premium_usd,
                "lot_size": lot_size,
                "min_size": min_size,
                "tick_size": tick_size,
                "index_price": index_price,
            })
        except (ValueError, ArithmeticError, TypeError) as error:
            logging.debug("Пропуск контракта %s: %s", inst_id, error)

    candidates.sort(key=lambda item: (
        abs(item["delta"] - 0.50), item["spread_pct"], item["expiry_hours"]
    ))
    return candidates


def calculate_order_size(candidate: dict) -> tuple[Decimal, Decimal] | None:
    # Reserve 10% of budget for conversion, fees and slippage.
    safe_budget = dec(config.TRADE_BUDGET_USD) * Decimal("0.90")
    per_contract = candidate["premium_usd_per_contract"]
    if per_contract <= 0:
        return None
    raw_size = safe_budget / per_contract
    size = floor_step(raw_size, candidate["lot_size"])
    if size < candidate["min_size"]:
        logging.info("Минимальный контракт %s превышает лимит бюджета.", candidate["inst"]["instId"])
        return None
    estimate = size * per_contract
    if estimate > safe_budget:
        return None
    return size, estimate


def live_exchange_positions(api: OKX) -> list[dict]:
    result = []
    for position in api.positions():
        if position.get("instId") and abs(float(position.get("pos") or 0)) > 0:
            result.append(position)
    return result


def get_position_by_id(api: OKX, inst_id: str) -> dict | None:
    for position in live_exchange_positions(api):
        if position.get("instId") == inst_id:
            return position
    return None


def wait_for_order(api: OKX, inst_id: str, order_id: str) -> dict | None:
    deadline = time.time() + config.ORDER_WAIT_SECONDS
    last = None
    while time.time() < deadline:
        last = api.order_details(inst_id, ord_id=order_id)
        if last and last.get("state") in {"filled", "canceled", "mmp_canceled"}:
            return last
        time.sleep(1)
    return last


def place_entry(api: OKX, state: dict, opt_type: str) -> None:
    candidates = get_option_candidates(api, opt_type)
    if not candidates:
        logging.info("Подходящий ликвидный %s-опцион не найден.", "CALL" if opt_type == "C" else "PUT")
        return

    candidate = next((item for item in candidates if calculate_order_size(item)), None)
    if candidate is None:
        logging.info("Нет опциона, который помещается в TRADE_BUDGET_USD.")
        return
    sizing = calculate_order_size(candidate)
    if sizing is None:
        return
    size, estimated_premium = sizing
    inst = candidate["inst"]

    price = candidate["ask"] * (Decimal("1") + dec(config.ENTRY_PRICE_OFFSET_PERCENT) / Decimal("100"))
    price = floor_step(price, candidate["tick_size"])
    if price <= 0:
        return

    client_id = "scalp" + str(int(time.time() * 1000))[-20:]
    state["pending_order"] = {
        "purpose": "ENTRY",
        "instId": inst["instId"],
        "clOrdId": client_id,
        "side": "buy",
        "size": fmt(size),
        "price_mode": candidate["price_mode"],
        "created_ts": time.time(),
        "meta": {
            "optType": opt_type,
            "ct_base_value": fmt(candidate["base_value"]),
            "settleCcy": inst.get("settleCcy", ""),
            "expTime": inst.get("expTime", ""),
            "index_price": fmt(candidate["index_price"]),
        },
    }
    save_state(state)  # persist intent before network request

    logging.warning(
        "ВХОД %s | %s | delta=%.3f | spread=%.2f%% | size=%s | премия≈$%.2f",
        "CALL" if opt_type == "C" else "PUT", inst["instId"],
        candidate["delta"], candidate["spread_pct"], fmt(size), float(estimated_premium),
    )

    response = api.place_option_limit_ioc(
        inst["instId"], "buy", price, size, candidate["price_mode"], client_id
    )
    order_id = response.get("ordId")
    if not order_id:
        raise RuntimeError(f"OKX не вернула ordId: {response}")

    state["pending_order"]["ordId"] = order_id
    save_state(state)
    order = wait_for_order(api, inst["instId"], order_id)
    if not order:
        logging.error("Не удалось подтвердить ордер %s. Новые входы заблокированы.", order_id)
        return

    filled_size = dec(order.get("accFillSz"))
    average_price = dec(order.get("avgPx"))
    if filled_size <= 0:
        state["pending_order"] = None
        save_state(state)
        logging.info("Вход не исполнен: %s", order.get("state"))
        return

    state["position"] = {
        "instId": inst["instId"],
        "size": fmt(filled_size),
        "entry_price": fmt(average_price if average_price > 0 else price),
        "entry_ts": time.time(),
        "optType": opt_type,
        "price_mode": candidate["price_mode"],
        "ct_base_value": fmt(candidate["base_value"]),
        "settleCcy": inst.get("settleCcy", ""),
        "expTime": inst.get("expTime", ""),
        "entry_order_id": order_id,
    }
    state["pending_order"] = None
    state["trades_today"] += 1
    state["last_entry_ts"] = time.time()
    save_state(state)
    logging.warning("ПОЗИЦИЯ ОТКРЫТА: %s | size=%s | средняя премия=%s",
                    inst["instId"], fmt(filled_size), fmt(average_price))


def estimate_pnl_usd(position: dict, exit_price: Decimal, closed_size: Decimal,
                     index_price: Decimal) -> Decimal:
    price_delta = exit_price - dec(position["entry_price"])
    contract_base_value = dec(position["ct_base_value"])
    pnl = price_delta * closed_size * contract_base_value
    if position["price_mode"] == "COIN":
        pnl *= index_price
    return pnl


def close_position(api: OKX, state: dict, reason: str) -> None:
    position = state.get("position")
    if not position:
        return
    inst_id = position["instId"]
    live_position = get_position_by_id(api, inst_id)
    if not live_position:
        logging.warning("Позиции %s уже нет на бирже; локальное состояние очищено.", inst_id)
        state["position"] = None
        save_state(state)
        return

    ticker = api.ticker(inst_id)
    if not ticker:
        logging.error("Не получена котировка для закрытия %s.", inst_id)
        return
    bid, _ask = option_bid_ask(ticker, position["price_mode"])
    if bid <= 0:
        logging.warning("Нет доступного bid для %s; закрытие отложено.", inst_id)
        return

    instrument_rows = api.get("/api/v5/public/instruments", {
        "instType": "OPTION", "instId": inst_id
    })
    if not instrument_rows:
        logging.error("Не удалось получить спецификацию опциона %s.", inst_id)
        return
    inst = instrument_rows[0]
    tick_size = dec(inst.get("tickSz"))
    size_step = dec(inst.get("lotSz"))
    size = floor_step(abs(dec(live_position.get("pos"))), size_step)
    if size <= 0:
        return

    limit_price = bid * (Decimal("1") - dec(config.EXIT_PRICE_OFFSET_PERCENT) / Decimal("100"))
    limit_price = floor_step(limit_price, tick_size)
    client_id = "exit" + str(int(time.time() * 1000))[-20:]
    state["pending_order"] = {
        "purpose": "EXIT", "instId": inst_id, "clOrdId": client_id,
        "side": "sell", "size": fmt(size), "price_mode": position["price_mode"],
        "reason": reason, "created_ts": time.time(),
    }
    save_state(state)

    response = api.place_option_limit_ioc(
        inst_id, "sell", limit_price, size, position["price_mode"], client_id
    )
    order_id = response.get("ordId")
    if not order_id:
        raise RuntimeError(f"OKX не вернула ID заявки закрытия: {response}")
    state["pending_order"]["ordId"] = order_id
    save_state(state)

    order = wait_for_order(api, inst_id, order_id)
    if not order:
        logging.error("Таймаут закрытия %s; состояние pending сохранено.", inst_id)
        return

    filled_size = dec(order.get("accFillSz"))
    if filled_size <= 0:
        state["pending_order"] = None
        save_state(state)
        logging.warning("Заявка закрытия не исполнена; позиция остаётся открытой.")
        return

    average_exit = dec(order.get("avgPx"))
    index_price = api.index_ticker()
    pnl_estimate = estimate_pnl_usd(position, average_exit, filled_size, index_price)
    state["daily_pnl_usd_est"] += float(pnl_estimate)

    remaining = get_position_by_id(api, inst_id)
    if remaining:
        position["size"] = fmt(abs(dec(remaining.get("pos"))))
        state["position"] = position
    else:
        state["position"] = None

    state["pending_order"] = None
    save_state(state)
    logging.warning("ЗАКРЫТИЕ %s | %s | PnL≈%+.4f USD (без точного учёта комиссий)",
                    reason, inst_id, float(pnl_estimate))


def manage_position(api: OKX, state: dict) -> None:
    position = state.get("position")
    if not position:
        return
    live_position = get_position_by_id(api, position["instId"])
    if not live_position:
        logging.warning("Биржа не показывает %s; локальная позиция очищена.", position["instId"])
        state["position"] = None
        save_state(state)
        return

    ticker = api.ticker(position["instId"])
    if not ticker:
        return
    bid, _ask = option_bid_ask(ticker, position["price_mode"])
    entry_price = dec(position["entry_price"])
    if bid <= 0 or entry_price <= 0:
        return

    premium_change_pct = float((bid - entry_price) / entry_price * Decimal("100"))
    holding_minutes = (time.time() - float(position["entry_ts"])) / 60.0
    expiry_ms = int(position.get("expTime") or 0)
    close_before_expiry = (
        expiry_ms > 0 and
        (expiry_ms / 1000 - time.time()) <= config.EXIT_BEFORE_EXPIRY_MINUTES * 60
    )

    logging.info("Позиция %s: премия %.2f%%, удержание %.1f мин.",
                 position["instId"], premium_change_pct, holding_minutes)
    if premium_change_pct >= config.TAKE_PROFIT_PERCENT:
        close_position(api, state, f"TAKE PROFIT {premium_change_pct:.2f}%")
    elif premium_change_pct <= -abs(config.STOP_LOSS_PERCENT):
        close_position(api, state, f"STOP LOSS {premium_change_pct:.2f}%")
    elif holding_minutes >= config.MAX_HOLD_MINUTES:
        close_position(api, state, "MAX HOLD TIME")
    elif close_before_expiry:
        close_position(api, state, "EXPIRY PROTECTION")


def reconcile_pending(api: OKX, state: dict) -> bool:
    pending = state.get("pending_order")
    if not pending:
        return True
    inst_id = pending.get("instId")
    if not inst_id:
        logging.error("Повреждён pending_order в файле состояния. Останов входов.")
        return False

    order = None
    try:
        if pending.get("ordId"):
            order = api.order_details(inst_id, ord_id=pending["ordId"])
        elif pending.get("clOrdId"):
            order = api.order_details(inst_id, cl_ord_id=pending["clOrdId"])
    except Exception as error:
        logging.error("Не удалось сверить незавершённый ордер: %s", error)
        return False

    if not order:
        logging.error("Не найден pending ордер %s. Проверь историю ордеров OKX вручную.", pending.get("clOrdId"))
        return False
    state_name = order.get("state")
    filled = dec(order.get("accFillSz"))

    if pending.get("purpose") == "ENTRY" and filled > 0:
        meta = pending.get("meta", {})
        avg_px = dec(order.get("avgPx"))
        state["position"] = {
            "instId": inst_id,
            "size": fmt(filled),
            "entry_price": fmt(avg_px),
            "entry_ts": float(pending.get("created_ts", time.time())),
            "optType": meta.get("optType"),
            "price_mode": pending.get("price_mode"),
            "ct_base_value": meta.get("ct_base_value"),
            "settleCcy": meta.get("settleCcy"),
            "expTime": meta.get("expTime"),
            "entry_order_id": order.get("ordId"),
        }
        state["trades_today"] += 1
        state["last_entry_ts"] = time.time()
        state["pending_order"] = None
        save_state(state)
        logging.warning("После перезапуска восстановлена открытая позиция %s.", inst_id)
        return True

    if pending.get("purpose") == "EXIT" and filled > 0:
        live_position = get_position_by_id(api, inst_id)
        if live_position:
            if state.get("position"):
                state["position"]["size"] = fmt(abs(dec(live_position.get("pos"))))
        else:
            state["position"] = None
        state["pending_order"] = None
        save_state(state)
        logging.warning("После перезапуска восстановлено состояние закрытия %s.", inst_id)
        return True

    if state_name in {"canceled", "mmp_canceled"}:
        state["pending_order"] = None
        save_state(state)
        logging.info("Незавершённая заявка отменена без исполнения; состояние очищено.")
        return True

    logging.warning("Заявка %s всё ещё имеет состояние %s. Новые входы заблокированы.",
                    pending.get("clOrdId"), state_name)
    return False


def reset_daily_counters(state: dict) -> None:
    today = utc_now().date().isoformat()
    if state.get("date") != today:
        state["date"] = today
        state["trades_today"] = 0
        state["daily_pnl_usd_est"] = 0.0
        save_state(state)


def validate_config() -> bool:
    if any(not value or "ВСТАВЬ" in value for value in
           (config.API_KEY, config.API_SECRET, config.API_PASSPHRASE)):
        logging.error(
            "API-ключи не настроены. Торговля отключена; Telegram-панель может работать. "
            "Добавь новые DEMO API_KEY, API_SECRET и API_PASSPHRASE в config.py и redeploy."
        )
        return False
    if config.TRADING_MODE.upper() not in {"REAL", "DEMO"}:
        raise RuntimeError("TRADING_MODE должен быть REAL или DEMO")
    if config.TRADE_BUDGET_USD <= 0:
        raise RuntimeError("TRADE_BUDGET_USD должен быть больше нуля")
    if config.MAX_OPEN_POSITIONS != 1:
        raise RuntimeError("Эта версия рассчитана на одну открытую позицию")
    if config.TRADING_MODE.upper() == "REAL" and not (
        config.ALLOW_REAL_ORDERS and
        config.LIVE_CONFIRMATION == "I_UNDERSTAND_REAL_OPTIONS_RISK"
    ):
        logging.warning("REAL выбран, но реальные заявки остаются заблокированы защитой. Telegram и мониторинг доступны; входы не выполняются.")
    if config.TRADING_MODE.upper() == "DEMO":
        logging.warning("Включён Demo Trading. Используй demo API key OKX.")
    return True


def verify_connection(api: OKX) -> None:
    account = api.account_config()
    api.balance()
    logging.info("OKX API подключён. account mode=%s", account.get("acctLv", "не указан"))


def on_shutdown(_signal_number, _frame) -> None:
    global STOP
    STOP = True


def main() -> None:
    setup_logging()
    initialize_settings()
    start_telegram()
    config_ready = validate_config()
    if not config_ready:
        while not STOP:
            time.sleep(5)
        return
    api = OKX()
    state = load_state()
    signal.signal(signal.SIGINT, on_shutdown)
    signal.signal(signal.SIGTERM, on_shutdown)

    # Do not terminate the Railway process on an authentication/configuration
    # problem. Keep Telegram available, retry read-only verification, and never
    # enter the trading loop until the private API check succeeds.
    while not STOP:
        try:
            verify_connection(api)
            break
        except Exception as error:
            logging.exception(
                "Не удалось авторизоваться в OKX. Торговля заблокирована; "
                "Telegram-панель остаётся доступной. Повтор через 30 секунд. Причина: %s",
                error,
            )
            time.sleep(30)
    if STOP:
        return

    logging.warning("OKX Options Scalper запущен | %s | режим=%s | бюджет=%.2f USD",
                    config.UNDERLYING, config.TRADING_MODE.upper(), config.TRADE_BUDGET_USD)
    logging.warning("Стратегия открывает только купленные CALL/PUT. Максимальный убыток по длинному опциону — уплаченная премия.")

    # Recovery guard: if local state is empty but exchange has a position, do not add another.
    if not reconcile_pending(api, state):
        logging.error("Нужна ручная сверка pending-ордера. Бот останется в безопасном режиме.")

    while not STOP:
        try:
            refresh_runtime_settings()
            reset_daily_counters(state)
            if state.get("pending_order"):
                if not reconcile_pending(api, state):
                    time.sleep(config.POLL_INTERVAL_SECONDS)
                    continue

            if state.get("position"):
                manage_position(api, state)
            elif get_bot_enabled():
                open_positions = live_exchange_positions(api)
                if open_positions:
                    logging.error(
                        "На OKX обнаружена позиция OPTIONS, которой нет в локальном state. "
                        "Новый вход запрещён: проверь позиции и файл %s.", config.STATE_FILE
                    )
                elif state["trades_today"] >= config.MAX_TRADES_PER_DAY:
                    logging.info("Достигнут дневной лимит сделок.")
                elif state["daily_pnl_usd_est"] <= -abs(config.MAX_DAILY_LOSS_USD):
                    logging.warning("Достигнут дневной предел оценочного убытка; входы остановлены.")
                elif config.TRADING_MODE.upper() == "REAL" and not (
                    config.ALLOW_REAL_ORDERS and
                    config.LIVE_CONFIRMATION == "I_UNDERSTAND_REAL_OPTIONS_RISK"
                ):
                    logging.warning("Новые REAL-входы заблокированы настройками безопасности.")
                elif time.time() - float(state["last_entry_ts"]) >= config.COOLDOWN_SECONDS:
                    signal_type = get_market_signal(api)
                    if signal_type:
                        place_entry(api, state, signal_type)
            else:
                logging.debug("Автоторговля выключена через Telegram.")
            time.sleep(config.POLL_INTERVAL_SECONDS)

        except requests.RequestException as error:
            logging.exception("Сетевая ошибка OKX: %s", error)
            time.sleep(5)
        except Exception as error:
            logging.exception("Ошибка торгового цикла: %s", error)
            time.sleep(5)

    save_state(state)
    logging.warning("Бот остановлен.")


if __name__ == "__main__":
    main()
