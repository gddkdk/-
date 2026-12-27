from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import re
import sqlite3
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Optional
from urllib.parse import urlencode

import requests
import telebot
from telebot import types

import config as cfg


# ---------------------------------------------------------------------------
# Logging and configuration checks
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=getattr(logging, str(cfg.LOG_LEVEL).upper(), logging.INFO),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("okx_event_bot")

PLACEHOLDERS = (
    "PASTE_NEW_TELEGRAM_BOT_TOKEN_HERE",
    "PASTE_OKX_DEMO_API_KEY_HERE",
    "PASTE_OKX_DEMO_API_SECRET_HERE",
    "PASTE_OKX_DEMO_API_PASSPHRASE_HERE",
)


def require_config() -> None:
    values = (
        cfg.TELEGRAM_BOT_TOKEN,
        cfg.OKX_API_KEY,
        cfg.OKX_API_SECRET,
        cfg.OKX_API_PASSPHRASE,
    )
    if any(not value or value in PLACEHOLDERS for value in values):
        raise RuntimeError("Заполни Telegram token и DEMO API credentials в config.py")
    if int(cfg.TELEGRAM_ADMIN_ID) <= 0:
        raise RuntimeError("Укажи свой числовой TELEGRAM_ADMIN_ID в config.py")
    if not cfg.DEMO_MODE:
        raise RuntimeError("Этот проект намеренно ограничен DEMO_MODE=True. Live-режим отключён.")
    if cfg.DEFAULT_DIRECTION not in ("up", "down"):
        raise RuntimeError("DEFAULT_DIRECTION должен быть up или down")
    if int(cfg.DEFAULT_DURATION_MIN) not in (5, 15):
        raise RuntimeError("DEFAULT_DURATION_MIN должен быть 5 или 15")


# ---------------------------------------------------------------------------
# SQLite state: a durable intent is written BEFORE a placement request.
# ---------------------------------------------------------------------------
DB_PATH = os.path.abspath(cfg.DB_PATH)
os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)

ACTIVE_STATES = ("SUBMITTING", "UNKNOWN", "ACKNOWLEDGED", "OPEN", "FILLED", "SETTLING")


def db_connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def init_db() -> None:
    with db_connect() as conn:
        conn.execute(
            """CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )"""
        )
        conn.execute(
            """CREATE TABLE IF NOT EXISTS trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                series_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                inst_id TEXT NOT NULL,
                exp_time_ms INTEGER NOT NULL,
                direction TEXT NOT NULL,
                duration_min INTEGER NOT NULL,
                outcome TEXT NOT NULL,
                amount_usdt TEXT NOT NULL,
                cl_ord_id TEXT NOT NULL UNIQUE,
                ord_id TEXT,
                state TEXT NOT NULL,
                acc_fill_sz TEXT NOT NULL DEFAULT '0',
                avg_px TEXT NOT NULL DEFAULT '',
                order_px TEXT NOT NULL DEFAULT '',
                order_sz TEXT NOT NULL DEFAULT '',
                result TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT ''
            )"""
        )
        # Safe, additive migration for an existing database created by an earlier build.
        existing_columns = {row[1] for row in conn.execute("PRAGMA table_info(trades)").fetchall()}
        if "order_px" not in existing_columns:
            conn.execute("ALTER TABLE trades ADD COLUMN order_px TEXT NOT NULL DEFAULT ''")
        if "order_sz" not in existing_columns:
            conn.execute("ALTER TABLE trades ADD COLUMN order_sz TEXT NOT NULL DEFAULT ''")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trades_state ON trades(state, id DESC)"
        )
        defaults = {
            "running": "0",
            "direction": cfg.DEFAULT_DIRECTION,
            "duration_min": str(cfg.DEFAULT_DURATION_MIN),
            "amount_usdt": str(cfg.DEFAULT_AMOUNT_USDT),
        }
        for key, value in defaults.items():
            conn.execute(
                "INSERT OR IGNORE INTO settings(key, value) VALUES(?, ?)",
                (key, value),
            )


def get_setting(key: str) -> str:
    with db_connect() as conn:
        row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        if row:
            return str(row["value"])
    raise KeyError(key)


def set_setting(key: str, value: str) -> None:
    with db_connect() as conn:
        conn.execute(
            "INSERT INTO settings(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )


def active_trade() -> Optional[dict[str, Any]]:
    placeholders = ",".join("?" for _ in ACTIVE_STATES)
    with db_connect() as conn:
        row = conn.execute(
            f"SELECT * FROM trades WHERE state IN ({placeholders}) ORDER BY id DESC LIMIT 1",
            ACTIVE_STATES,
        ).fetchone()
        return dict(row) if row else None


def create_trade_intent(market: dict[str, Any], direction: str, duration: int,
                        amount: Decimal, outcome: str, cl_ord_id: str,
                        order_px: Decimal, order_sz: Decimal) -> int:
    now = utc_now_iso()
    with db_connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        marks = ",".join("?" for _ in ACTIVE_STATES)
        existing = conn.execute(
            f"SELECT id FROM trades WHERE state IN ({marks}) LIMIT 1", ACTIVE_STATES
        ).fetchone()
        if existing:
            raise RuntimeError(f"Уже есть активная сделка в БД: trade_id={existing['id']}")
        cursor = conn.execute(
            """INSERT INTO trades(
                created_at, updated_at, series_id, event_id, inst_id, exp_time_ms,
                direction, duration_min, outcome, amount_usdt, cl_ord_id, state,
                order_px, order_sz
            ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'SUBMITTING', ?, ?)""",
            (
                now, now, market["seriesId"], market["eventId"], market["instId"],
                int(market["expTime"]), direction, duration, outcome,
                str(amount), cl_ord_id, str(order_px), str(order_sz),
            ),
        )
        return int(cursor.lastrowid)


def update_trade(trade_id: int, **fields: Any) -> None:
    if not fields:
        return
    allowed = {
        "ord_id", "state", "acc_fill_sz", "avg_px", "order_px", "order_sz",
        "result", "last_error", "exp_time_ms",
    }
    if any(name not in allowed for name in fields):
        raise ValueError("Invalid trade field update")
    fields["updated_at"] = utc_now_iso()
    assignments = ",".join(f"{name}=?" for name in fields)
    values = list(fields.values()) + [trade_id]
    with db_connect() as conn:
        conn.execute(f"UPDATE trades SET {assignments} WHERE id=?", values)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# OKX REST client with V5 signing and Demo header.
# ---------------------------------------------------------------------------
class OKXError(RuntimeError):
    pass


class OKXClient:
    def __init__(self) -> None:
        self.base_url = cfg.OKX_BASE_URL.rstrip("/")
        self.session = requests.Session()
        self.session.headers.update({"Content-Type": "application/json"})

    @staticmethod
    def _timestamp() -> str:
        return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    def _headers(self, method: str, request_path: str, body_text: str = "") -> dict[str, str]:
        timestamp = self._timestamp()
        prehash = f"{timestamp}{method.upper()}{request_path}{body_text}"
        digest = hmac.new(
            cfg.OKX_API_SECRET.encode("utf-8"), prehash.encode("utf-8"), hashlib.sha256
        ).digest()
        headers = {
            "OK-ACCESS-KEY": cfg.OKX_API_KEY,
            "OK-ACCESS-SIGN": base64.b64encode(digest).decode("ascii"),
            "OK-ACCESS-TIMESTAMP": timestamp,
            "OK-ACCESS-PASSPHRASE": cfg.OKX_API_PASSPHRASE,
            "Content-Type": "application/json",
        }
        if cfg.DEMO_MODE:
            headers["x-simulated-trading"] = "1"
        return headers

    def request(self, method: str, path: str, params: Optional[dict[str, Any]] = None,
                payload: Optional[dict[str, Any]] = None, private: bool = False) -> list[dict[str, Any]]:
        method = method.upper()
        query = urlencode([(k, v) for k, v in (params or {}).items() if v is not None])
        request_path = path + (f"?{query}" if query else "")
        body_text = json.dumps(payload, separators=(",", ":"), ensure_ascii=False) if payload else ""
        headers = self._headers(method, request_path, body_text) if private else {}
        url = self.base_url + request_path
        try:
            response = self.session.request(
                method,
                url,
                params=None,
                data=body_text if body_text else None,
                headers=headers,
                timeout=cfg.HTTP_TIMEOUT_SECONDS,
            )
        except requests.RequestException as exc:
            raise OKXError(f"Сетевая ошибка OKX: {exc}") from exc
        if response.status_code >= 400:
            raise OKXError(f"HTTP {response.status_code}: {response.text[:500]}")
        try:
            result = response.json()
        except ValueError as exc:
            raise OKXError(f"OKX вернул не JSON: {response.text[:300]}") from exc
        code = str(result.get("code", ""))
        if code != "0":
            raise OKXError(f"OKX code={code}: {result.get('msg', '')}")
        data = result.get("data", [])
        if not isinstance(data, list):
            raise OKXError("Неожиданный формат data от OKX")
        return data

    def public_series(self) -> list[dict[str, Any]]:
        return self.request("GET", "/api/v5/public/event-contract/series")

    def public_events(self, series_id: str, state: str = "live") -> list[dict[str, Any]]:
        return self.request(
            "GET", "/api/v5/public/event-contract/events",
            {"seriesId": series_id, "state": state},
        )

    def public_markets(self, series_id: str, state: str = "live",
                       event_id: Optional[str] = None) -> list[dict[str, Any]]:
        return self.request(
            "GET", "/api/v5/public/event-contract/markets",
            {"seriesId": series_id, "eventId": event_id, "state": state},
        )

    def public_orderbook(self, inst_id: str) -> dict[str, Any]:
        data = self.request(
            "GET", "/api/v5/market/books",
            {"instType": "EVENTS", "instId": inst_id, "sz": "5"},
        )
        if not data:
            raise OKXError(f"Пустой стакан для {inst_id}")
        return data[0]

    def public_event_instrument(self, series_id: str, inst_id: str) -> dict[str, Any]:
        data = self.request(
            "GET", "/api/v5/public/instruments",
            {"instType": "EVENTS", "seriesId": series_id, "instId": inst_id},
        )
        if not data:
            raise OKXError(f"OKX не вернул параметры инструмента {inst_id}")
        return data[0]

    def place_event_limit_ioc(self, inst_id: str, outcome: str, price: Decimal,
                              contracts: Decimal, cl_ord_id: str) -> dict[str, Any]:
        # Event contracts use isolated mode. Limit IOC expresses size in contracts.
        payload = {
            "instId": inst_id,
            "tdMode": "isolated",
            "clOrdId": cl_ord_id,
            "side": "buy",
            "ordType": "ioc",
            "px": format(price, "f"),
            "sz": format(contracts, "f"),
            "outcome": outcome,
        }
        data = self.request("POST", "/api/v5/trade/order", payload=payload, private=True)
        if not data:
            raise OKXError("OKX не вернул данные по заявке")
        row = data[0]
        if str(row.get("sCode", "0")) != "0":
            raise OKXError(f"Заявка отклонена: {row.get('sCode')} {row.get('sMsg', '')}")
        return row

    def order_details(self, inst_id: str, ord_id: Optional[str] = None,
                      cl_ord_id: Optional[str] = None) -> Optional[dict[str, Any]]:
        params = {"instId": inst_id, "ordId": ord_id, "clOrdId": cl_ord_id}
        data = self.request("GET", "/api/v5/trade/order", params=params, private=True)
        return data[0] if data else None

    def event_positions(self) -> list[dict[str, Any]]:
        return self.request(
            "GET", "/api/v5/account/positions", {"instType": "EVENTS"}, private=True
        )

    def event_pending_orders(self) -> list[dict[str, Any]]:
        return self.request(
            "GET", "/api/v5/trade/orders-pending", {"instType": "EVENTS"}, private=True
        )


okx = OKXClient()
bot = telebot.TeleBot(cfg.TELEGRAM_BOT_TOKEN, parse_mode="HTML", threaded=True)


# ---------------------------------------------------------------------------
# Telegram UI
# ---------------------------------------------------------------------------
def is_admin(user_id: int) -> bool:
    return int(user_id) == int(cfg.TELEGRAM_ADMIN_ID)


def settings_snapshot() -> dict[str, str]:
    return {
        "running": get_setting("running"),
        "direction": get_setting("direction"),
        "duration_min": get_setting("duration_min"),
        "amount_usdt": get_setting("amount_usdt"),
    }


def main_keyboard() -> types.InlineKeyboardMarkup:
    s = settings_snapshot()
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.row(
        types.InlineKeyboardButton(
            f"{'✅ ' if s['direction'] == 'up' else ''}Рост", callback_data="direction:up"
        ),
        types.InlineKeyboardButton(
            f"{'✅ ' if s['direction'] == 'down' else ''}Падение", callback_data="direction:down"
        ),
    )
    markup.row(
        types.InlineKeyboardButton(
            f"{'✅ ' if s['duration_min'] == '5' else ''}5 минут", callback_data="duration:5"
        ),
        types.InlineKeyboardButton(
            f"{'✅ ' if s['duration_min'] == '15' else ''}15 минут", callback_data="duration:15"
        ),
    )
    markup.row(types.InlineKeyboardButton("💵 Сумма сделки", callback_data="amount"))
    markup.row(
        types.InlineKeyboardButton("▶️ Старт", callback_data="start"),
        types.InlineKeyboardButton("⏹ Стоп", callback_data="stop"),
    )
    markup.row(types.InlineKeyboardButton("🔄 Обновить статус", callback_data="status"))
    return markup


def status_text() -> str:
    s = settings_snapshot()
    active = active_trade()
    direction = "Рост (YES/UP)" if s["direction"] == "up" else "Падение (NO/DOWN)"
    run = "🟢 Работает" if s["running"] == "1" else "⏸ Остановлен"
    lines = [
        "<b>OKX BTC Event Contracts</b>",
        f"Режим: <b>DEMO</b>",
        f"Состояние: {run}",
        f"Направление: <b>{direction}</b>",
        f"Событие: <b>{s['duration_min']} минут</b>",
        f"Сумма: <b>{s['amount_usdt']} USDT</b>",
    ]
    if active:
        lines += [
            "",
            "<b>Текущая сделка</b>",
            f"Состояние: <code>{active['state']}</code>",
            f"Рынок: <code>{active['inst_id']}</code>",
            f"Заявка: <code>{active['ord_id'] or active['cl_ord_id']}</code>",
        ]
        if active.get("last_error"):
            lines.append(f"Ошибка: {active['last_error'][:300]}")
    else:
        lines += ["", "Активной сделки в базе нет."]
    lines += ["", "Новая сделка откроется только после подтверждённого расчёта предыдущей."]
    return "\n".join(lines)


def send_admin(text: str, keyboard: bool = False) -> None:
    try:
        bot.send_message(
            int(cfg.TELEGRAM_ADMIN_ID),
            text,
            reply_markup=main_keyboard() if keyboard else None,
            disable_web_page_preview=True,
        )
    except Exception:
        log.exception("Не удалось отправить сообщение в Telegram")


@bot.message_handler(commands=["start", "menu"])
def handle_start(message: types.Message) -> None:
    if not is_admin(message.from_user.id):
        return
    bot.send_message(message.chat.id, status_text(), reply_markup=main_keyboard())


@bot.message_handler(commands=["status"])
def handle_status(message: types.Message) -> None:
    if not is_admin(message.from_user.id):
        return
    bot.send_message(message.chat.id, status_text(), reply_markup=main_keyboard())


@bot.callback_query_handler(func=lambda call: True)
def handle_callback(call: types.CallbackQuery) -> None:
    if not is_admin(call.from_user.id):
        bot.answer_callback_query(call.id, "Нет доступа")
        return
    data = call.data or ""
    try:
        if data.startswith("direction:"):
            direction = data.split(":", 1)[1]
            if direction not in ("up", "down"):
                raise ValueError("Недопустимое направление")
            if get_setting("running") == "1":
                bot.answer_callback_query(call.id, "Сначала останови бота")
                return
            set_setting("direction", direction)
            bot.answer_callback_query(call.id, "Направление сохранено")
        elif data.startswith("duration:"):
            duration = int(data.split(":", 1)[1])
            if duration not in (5, 15):
                raise ValueError("Недопустимая длительность")
            if get_setting("running") == "1":
                bot.answer_callback_query(call.id, "Сначала останови бота")
                return
            set_setting("duration_min", str(duration))
            bot.answer_callback_query(call.id, "Длительность сохранена")
        elif data == "amount":
            bot.answer_callback_query(call.id)
            prompt = bot.send_message(
                call.message.chat.id,
                f"Введи сумму в USDT от {cfg.MIN_AMOUNT_USDT} до {cfg.MAX_AMOUNT_USDT}.\n"
                "Например: <code>1.5</code>",
            )
            bot.register_next_step_handler(prompt, handle_amount_input)
            return
        elif data == "start":
            # Start only starts discovery; every actual entry has its own preflight.
            set_setting("running", "1")
            bot.answer_callback_query(call.id, "Автоматический поиск включён")
        elif data == "stop":
            set_setting("running", "0")
            bot.answer_callback_query(call.id, "Новые входы остановлены")
        elif data == "status":
            bot.answer_callback_query(call.id)
        else:
            bot.answer_callback_query(call.id, "Неизвестная команда")
        try:
            bot.edit_message_text(
                status_text(), call.message.chat.id, call.message.message_id,
                reply_markup=main_keyboard(),
            )
        except Exception:
            bot.send_message(call.message.chat.id, status_text(), reply_markup=main_keyboard())
    except Exception as exc:
        log.exception("Callback error")
        bot.answer_callback_query(call.id, "Ошибка")
        bot.send_message(call.message.chat.id, f"Ошибка: {str(exc)[:300]}")


def handle_amount_input(message: types.Message) -> None:
    if not is_admin(message.from_user.id):
        return
    try:
        amount = Decimal((message.text or "").strip().replace(",", "."))
        if not amount.is_finite():
            raise InvalidOperation
        if amount < Decimal(str(cfg.MIN_AMOUNT_USDT)) or amount > Decimal(str(cfg.MAX_AMOUNT_USDT)):
            raise ValueError(f"Сумма должна быть от {cfg.MIN_AMOUNT_USDT} до {cfg.MAX_AMOUNT_USDT} USDT")
        set_setting("amount_usdt", format(amount.normalize(), "f"))
        bot.send_message(message.chat.id, "✅ Сумма сохранена в SQLite.", reply_markup=main_keyboard())
    except (InvalidOperation, ValueError) as exc:
        bot.send_message(
            message.chat.id,
            f"❌ Некорректная сумма. {exc}\nВведи число от {cfg.MIN_AMOUNT_USDT} до {cfg.MAX_AMOUNT_USDT}.",
            reply_markup=main_keyboard(),
        )


# ---------------------------------------------------------------------------
# Event contract discovery and settlement interpretation
# ---------------------------------------------------------------------------
def normalize_frequency(series: dict[str, Any]) -> Optional[int]:
    raw = str(series.get("freq", series.get("frequency", ""))).lower()
    sid = str(series.get("seriesId", "")).upper()
    if raw in ("five_min", "5min", "5m", "5_min", "five_minutes") or "5MIN" in sid:
        return 5
    if raw in ("fifteen_min", "15min", "15m", "15_min", "fifteen_minutes") or "15MIN" in sid:
        return 15
    return None


def is_btc_updown_series(series: dict[str, Any]) -> bool:
    sid = str(series.get("seriesId", "")).upper()
    underlying = str(
        series.get("underlying") or series.get("uly") or series.get("baseCcy")
        or series.get("asset") or ""
    ).upper()
    if underlying and underlying not in ("BTC", "BTC-USDT", "BTC-USD"):
        return False
    if "BTC" not in sid and "BTC" not in underlying:
        return False
    settlement = series.get("settlement")
    method = ""
    if isinstance(settlement, dict):
        method = str(settlement.get("method") or settlement.get("settleMethod") or "")
    method = method or str(series.get("settleMethod") or series.get("settlementMethod") or "")
    method = method.lower()
    # The series ID is also checked because OKX series responses may omit the method field.
    if method:
        return method in ("price_up_down", "price-up-down", "up_down", "updown")
    return "UPDOWN" in sid or "UP-DOWN" in sid


def exp_time_ms(market: dict[str, Any], event: Optional[dict[str, Any]] = None) -> Optional[int]:
    for source in (market, event or {}):
        for key in ("expTime", "endTime", "settleTime", "expiryTime"):
            value = source.get(key)
            if value not in (None, ""):
                try:
                    parsed = int(float(value))
                    if parsed < 10_000_000_000:
                        parsed *= 1000
                    return parsed
                except (TypeError, ValueError):
                    pass
    return None


def find_next_market(duration: int) -> Optional[dict[str, Any]]:
    series_rows = okx.public_series()
    matching = [
        s for s in series_rows
        if is_btc_updown_series(s) and normalize_frequency(s) == duration
        and s.get("seriesId")
    ]
    if not matching:
        raise OKXError(
            f"OKX не вернул доступную BTC Up/Down серию на {duration} минут. "
            "Возможно, Event Contracts недоступны для региона/аккаунта или выбранной Demo-среды."
        )

    now_ms = int(time.time() * 1000)
    candidates: list[dict[str, Any]] = []
    for series in matching:
        series_id = str(series["seriesId"])
        events = okx.public_events(series_id, "live")
        event_by_id = {
            str(event.get("eventId")): event
            for event in events if event.get("eventId")
        }
        markets = okx.public_markets(series_id, "live")
        for market in markets:
            inst_id = str(market.get("instId") or "")
            event_id = str(market.get("eventId") or "")
            if not event_id:
                continue
            event = event_by_id.get(event_id)
            state = str(market.get("state", "")).lower()
            if not inst_id or state != "live":
                continue
            expiry = exp_time_ms(market, event)
            if not expiry or expiry <= now_ms + 1500:
                continue
            row = dict(market)
            row.update({"seriesId": series_id, "eventId": event_id, "expTime": expiry})
            candidates.append(row)

    if not candidates:
        return None
    candidates.sort(key=lambda item: int(item["expTime"]))
    return candidates[0]


def parse_settlement_outcome(market: dict[str, Any]) -> Optional[str]:
    raw = market.get("outcome")
    if isinstance(raw, dict):
        raw = raw.get("value") or raw.get("result") or raw.get("outcome")
    value = str(raw or "").strip().lower()
    if value in ("yes", "up", "1"):
        return "yes"
    if value in ("no", "down", "2"):
        return "no"
    settlement = market.get("settlement")
    if isinstance(settlement, dict):
        nested = str(settlement.get("outcome") or settlement.get("result") or "").lower()
        if nested in ("yes", "up", "1"):
            return "yes"
        if nested in ("no", "down", "2"):
            return "no"
    return None


# ---------------------------------------------------------------------------
# Order safety and lifecycle
# ---------------------------------------------------------------------------
def account_has_other_event_exposure() -> bool:
    positions = okx.event_positions()
    for pos in positions:
        try:
            if abs(Decimal(str(pos.get("pos", "0")))) > 0:
                return True
        except InvalidOperation:
            return True
    orders = okx.event_pending_orders()
    return bool(orders)


def make_client_order_id() -> str:
    # OKX clOrdId accepts alphanumeric IDs, max 32 characters.
    return "EVT" + str(int(time.time() * 1000)) + str(os.getpid() % 10000)


def floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        raise ValueError("Некорректный lotSz")
    return (value // step) * step


def event_buy_price_and_size(inst_id: str, series_id: str, outcome: str,
                             amount: Decimal) -> tuple[Decimal, Decimal]:
    """Use a marketable IOC limit; OKX documents EVENTS as isolated and limit-based.

    OKX market-data books for EVENTS expose YES-side liquidity. NO ask is derived
    from 1 - YES bid, as described in OKX's Event Contracts market-data guidance.
    """
    instrument = okx.public_event_instrument(series_id, inst_id)
    book = okx.public_orderbook(inst_id)
    asks = book.get("asks") or []
    bids = book.get("bids") or []
    if outcome == "yes":
        if not asks:
            raise OKXError("В стакане нет продавцов YES; вход пропущен")
        price = Decimal(str(asks[0][0]))
    else:
        if not bids:
            raise OKXError("В стакане нет покупателей YES для расчёта цены NO; вход пропущен")
        price = Decimal("1") - Decimal(str(bids[0][0]))
    if price <= 0 or price >= 1:
        raise OKXError(f"Некорректная цена Event Contract: {price}")

    lot = Decimal(str(instrument.get("lotSz") or "1"))
    min_size = Decimal(str(instrument.get("minSz") or lot))
    # A limit Event Contract order is sized in whole/lot-sized contracts.
    contracts = floor_to_step(amount / price, lot)
    if contracts < min_size:
        raise OKXError(
            f"Суммы {amount} USDT недостаточно для минимальной заявки: "
            f"цена {price}, минимум {min_size} контракт(ов)"
        )
    # Never exceed the user-defined stake due to rounding or lot-size handling.
    while contracts >= min_size and contracts * price > amount:
        contracts -= lot
    if contracts < min_size:
        raise OKXError("После округления к lotSz сумма меньше минимальной заявки")
    return price, contracts


def submit_new_trade() -> None:
    settings = settings_snapshot()
    direction = settings["direction"]
    duration = int(settings["duration_min"])
    amount = Decimal(settings["amount_usdt"])
    if direction not in ("up", "down") or duration not in (5, 15):
        raise RuntimeError("Настройки направления или длительности некорректны")
    if amount < Decimal(str(cfg.MIN_AMOUNT_USDT)) or amount > Decimal(str(cfg.MAX_AMOUNT_USDT)):
        raise RuntimeError("Размер сделки вне разрешённого диапазона")

    market = find_next_market(duration)
    if market is None:
        return

    # One open position/order across the whole EVENTS account, not just this bot.
    if account_has_other_event_exposure():
        log.warning("Обнаружена другая позиция или незавершённая заявка EVENTS; новый вход заблокирован")
        return

    outcome = "yes" if direction == "up" else "no"
    order_px, order_sz = event_buy_price_and_size(
        str(market["instId"]), str(market["seriesId"]), outcome, amount
    )
    cl_ord_id = make_client_order_id()
    trade_id = create_trade_intent(
        market, direction, duration, amount, outcome, cl_ord_id, order_px, order_sz
    )

    try:
        result = okx.place_event_limit_ioc(
            str(market["instId"]), outcome, order_px, order_sz, cl_ord_id
        )
        ord_id = str(result.get("ordId") or "")
        state = "ACKNOWLEDGED" if ord_id else "UNKNOWN"
        update_trade(trade_id, ord_id=ord_id or None, state=state)
        log.info(
            "Заявка отправлена: trade_id=%s instId=%s direction=%s amount=%s state=%s",
            trade_id, market["instId"], direction, amount, state,
        )
        send_admin(
            "📨 <b>Заявка отправлена в OKX DEMO</b>\n"
            f"BTC: {'Рост' if direction == 'up' else 'Падение'}\n"
            f"Период: {duration} минут\nБюджет: {amount} USDT\n"
            f"Цена лимита: {order_px} USDT\nКонтрактов: {order_sz}\n"
            f"Рынок: <code>{market['instId']}</code>\n"
            f"ID заявки: <code>{ord_id or cl_ord_id}</code>\n"
            "Бот дождётся подтверждения исполнения и расчёта события.",
        )
    except Exception as exc:
        # Never blindly retry a placement. A timeout can mean the order reached OKX.
        update_trade(trade_id, state="UNKNOWN", last_error=str(exc)[:500])
        send_admin(
            "⚠️ <b>Не удалось подтвердить отправку заявки</b>\n"
            f"ID клиента: <code>{cl_ord_id}</code>\n"
            f"Ошибка: {str(exc)[:500]}\n"
            "Повторная заявка автоматически НЕ отправляется. Бот сначала сверит состояние с OKX.",
        )
        raise


def reconcile_active_trade() -> bool:
    """Return True when an active trade remains unresolved; False if no active trade."""
    trade = active_trade()
    if not trade:
        return False

    trade_id = int(trade["id"])
    try:
        details = okx.order_details(
            str(trade["inst_id"]),
            ord_id=str(trade["ord_id"]) if trade.get("ord_id") else None,
            cl_ord_id=str(trade["cl_ord_id"]),
        )
    except Exception as exc:
        log.warning("Order reconciliation failed for trade %s: %s", trade_id, exc)
        update_trade(trade_id, state="UNKNOWN", last_error=str(exc)[:500])
        return True

    if details:
        order_state = str(details.get("state", "")).lower()
        filled = str(details.get("accFillSz", "0") or "0")
        avg_px = str(details.get("avgPx", "") or details.get("fillPx", ""))
        ord_id = str(details.get("ordId") or trade.get("ord_id") or "")
        try:
            filled_num = Decimal(filled)
        except InvalidOperation:
            filled_num = Decimal("0")

        if order_state == "filled" or filled_num > 0:
            update_trade(
                trade_id,
                ord_id=ord_id or None,
                state="FILLED",
                acc_fill_sz=filled,
                avg_px=avg_px,
                last_error="",
            )
        elif order_state in ("canceled", "cancelled", "rejected"):
            update_trade(
                trade_id,
                ord_id=ord_id or None,
                state="NO_FILL",
                acc_fill_sz=filled,
                avg_px=avg_px,
                result="NO_FILL",
                last_error="",
            )
            send_admin(
                "ℹ️ <b>Заявка завершилась без исполнения</b>\n"
                f"Рынок: <code>{trade['inst_id']}</code>. Бот сможет искать следующий контракт, если включён.",
            )
            return False
        elif order_state in ("live", "partially_filled"):
            update_trade(
                trade_id,
                ord_id=ord_id or None,
                state="OPEN",
                acc_fill_sz=filled,
                avg_px=avg_px,
                last_error="",
            )
        else:
            update_trade(trade_id, state="UNKNOWN", last_error=f"Неизвестный state заявки: {order_state}")
    else:
        # Unknown/not found does not mean rejected. Keep the durable lock; never re-submit.
        update_trade(trade_id, state="UNKNOWN", last_error="Заявка пока не найдена в API; повтор не выполняется")
        return True

    trade = active_trade()
    if not trade:
        return False

    # Until OKX confirms expiry and publishes a YES/NO result, the position remains locked.
    now_ms = int(time.time() * 1000)
    if now_ms < int(trade["exp_time_ms"]):
        return True

    try:
        expired_markets = okx.public_markets(str(trade["series_id"]), "expired", str(trade["event_id"]))
    except Exception as exc:
        log.warning("Settlement lookup failed for trade %s: %s", trade_id, exc)
        update_trade(trade_id, state="SETTLING", last_error=str(exc)[:500])
        return True

    chosen_market = next(
        (m for m in expired_markets if str(m.get("instId", "")) == str(trade["inst_id"])),
        None,
    )
    if not chosen_market:
        update_trade(trade_id, state="SETTLING", last_error="OKX ещё не вернул истёкший рынок")
        return True

    winning_outcome = parse_settlement_outcome(chosen_market)
    if winning_outcome is None:
        update_trade(trade_id, state="SETTLING", last_error="Результат расчёта пока не опубликован")
        return True

    if Decimal(str(trade.get("acc_fill_sz") or "0")) <= 0:
        # A market order that was never filled should not be treated as a loss.
        update_trade(trade_id, state="NO_FILL", result="NO_FILL", last_error="")
        send_admin("ℹ️ Событие истекло, но исполнение заявки не подтверждено. Сделка закрыта как NO_FILL.")
        return False

    won = winning_outcome == str(trade["outcome"]).lower()
    result_label = "WIN" if won else "LOSS"
    update_trade(trade_id, state="SETTLED", result=result_label, last_error="")
    send_admin(
        f"{'🟢' if won else '🔴'} <b>Событие рассчитано: {'ВЫИГРЫШ' if won else 'ПРОИГРЫШ'}</b>\n"
        f"Рынок: <code>{trade['inst_id']}</code>\n"
        f"Выбрано: <b>{trade['outcome'].upper()}</b>\n"
        f"Результат OKX: <b>{winning_outcome.upper()}</b>\n"
        f"Сумма заявки: {trade['amount_usdt']} USDT\n"
        "Предыдущая позиция рассчитана. Следующий вход возможен, если бот не остановлен.",
    )
    return False


def worker_loop() -> None:
    last_region_warning = 0.0
    while True:
        try:
            unresolved = reconcile_active_trade()
            if not unresolved and get_setting("running") == "1":
                try:
                    submit_new_trade()
                except OKXError as exc:
                    # No trading action is taken when product/region/market data is unavailable.
                    now = time.time()
                    if now - last_region_warning > 300:
                        send_admin(
                            "⚠️ <b>Нет доступного BTC Event Contract</b>\n"
                            f"{str(exc)[:700]}\n"
                            "Автоматические заявки не отправлялись. Проверь доступность Events в своём аккаунте OKX и Demo API.",
                        )
                        last_region_warning = now
                    log.warning("Event discovery/order blocked: %s", exc)
                except Exception:
                    log.exception("Неожиданная ошибка торгового цикла")
        except Exception:
            log.exception("Worker loop error")
        time.sleep(max(2, int(cfg.POLL_INTERVAL_SECONDS)))


def startup_notice() -> None:
    msg = (
        "🤖 <b>OKX BTC Event Contracts bot запущен</b>\n"
        "Режим: <b>DEMO (симуляция)</b>\n"
        "Стратегия: только выбранное направление и длительность; без индикаторов и прогнозов.\n"
        "Одновременно допускается только одна незавершённая сделка. Состояние хранится в SQLite.\n\n"
        "Важно: OKX указывает, что Event Contracts недоступны в EEA. Если API не покажет BTC Up/Down, торговля останется заблокированной."
    )
    send_admin(msg, keyboard=True)


def main() -> None:
    require_config()
    init_db()
    log.info("Telegram panel initialized; DEMO_MODE=%s; DB=%s", cfg.DEMO_MODE, DB_PATH)
    threading.Thread(target=worker_loop, name="okx-event-worker", daemon=True).start()
    startup_notice()
    bot.infinity_polling(skip_pending=True, timeout=30, long_polling_timeout=30)


if __name__ == "__main__":
    main()
