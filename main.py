from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
import re
import sqlite3
import html
import threading
import time
import atexit

try:
    import fcntl  # POSIX process lock (Railway/Linux)
except ImportError:  # pragma: no cover - Railway uses Linux
    fcntl = None
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Optional
from urllib.parse import urlencode

import requests
import telebot
from telebot import types

import config as cfg

# Credentials are selected dynamically from the persistent Telegram mode setting.
# Legacy OKX_API_* names are treated as DEMO-only credentials.
def credentials_for_mode(mode: str) -> tuple[str, str, str]:
    mode = str(mode).upper()
    if mode == "DEMO":
        key = getattr(cfg, "OKX_DEMO_API_KEY", getattr(cfg, "OKX_API_KEY", getattr(cfg, "API_KEY", "")))
        secret = getattr(cfg, "OKX_DEMO_API_SECRET", getattr(cfg, "OKX_API_SECRET", getattr(cfg, "API_SECRET", "")))
        phrase = getattr(cfg, "OKX_DEMO_API_PASSPHRASE", getattr(cfg, "OKX_API_PASSPHRASE", getattr(cfg, "API_PASSPHRASE", "")))
    elif mode == "REAL":
        key = getattr(cfg, "OKX_REAL_API_KEY", "")
        secret = getattr(cfg, "OKX_REAL_API_SECRET", "")
        phrase = getattr(cfg, "OKX_REAL_API_PASSPHRASE", "")
    else:
        raise ValueError("Неизвестный режим OKX")
    return str(key or "").strip(), str(secret or "").strip(), str(phrase or "").strip()


def current_trade_mode() -> str:
    try:
        mode = get_setting("trade_mode").upper()
    except KeyError as exc:
        raise RuntimeError(
            "В SQLite отсутствует настройка trade_mode. Режим не будет выбран автоматически; "
            "проверь базу данных перед запуском."
        ) from exc
    except sqlite3.OperationalError as exc:
        # A missing/unavailable DB must not silently select an account mode.
        raise RuntimeError(f"Не удалось прочитать режим торговли из SQLite: {exc}") from exc
    if mode not in ("DEMO", "REAL"):
        raise RuntimeError(f"В SQLite записан неизвестный режим торговли: {mode!r}. Торговля заблокирована.")
    return mode


def mode_label() -> str:
    mode = current_trade_mode()
    return "REAL ⚠️ РЕАЛЬНЫЕ СРЕДСТВА" if mode == "REAL" else "DEMO (симуляция)"


def record_trade_mode(record: dict[str, Any]) -> str:
    """Use the account recorded with a trade; fall back only for legacy UNKNOWN rows."""
    mode = str(record.get("trade_mode") or "").upper()
    return mode if mode in ("DEMO", "REAL") else current_trade_mode()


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



def config_bool(name: str, default: bool = False) -> bool:
    """Parse boolean config values safely, including Railway string variables.

    Python treats every non-empty string (including ``"false"``) as True;
    never use bool(os.environ_value) for safety-critical switches.
    """
    value = getattr(cfg, name, default)
    if isinstance(value, bool):
        return value
    if value is None:
        return bool(default)
    if isinstance(value, (int, float)):
        return value != 0
    normalized = str(value).strip().lower()
    if normalized in {"1", "true", "yes", "y", "on", "enabled"}:
        return True
    if normalized in {"0", "false", "no", "n", "off", "disabled", ""}:
        return False
    raise RuntimeError(
        f"Переменная {name} должна быть true/false (или 1/0), получено: {value!r}"
    )

def require_config() -> None:
    # Validate string/bool flags before starting background workers.
    config_bool("AUTO_RESUME_ON_RESTART", False)
    config_bool("EVENT_CONTRACTS_OPEN_CLOSE_MODE_CONFIRMED", False)
    mode = current_trade_mode()
    credentials = credentials_for_mode(mode)
    values = (getattr(cfg, "TELEGRAM_BOT_TOKEN", ""), *credentials)
    if any(not value or value in PLACEHOLDERS or str(value).upper().startswith("PASTE_") for value in values):
        prefix = "OKX_REAL" if mode == "REAL" else "OKX_DEMO"
        raise RuntimeError(
            f"Не найдены обязательные credentials для текущего режима {mode}. "
            f"Загруженный config.py: {getattr(cfg, '__file__', '<unknown>')}. "
            f"Добавь TELEGRAM_BOT_TOKEN, {prefix}_API_KEY, {prefix}_API_SECRET, "
            f"{prefix}_API_PASSPHRASE и TELEGRAM_ADMIN_ID в Railway Variables."
        )
    if int(cfg.TELEGRAM_ADMIN_ID) <= 0:
        raise RuntimeError("Укажи свой числовой TELEGRAM_ADMIN_ID в Railway Variables")
    if not str(cfg.OKX_BASE_URL).startswith("https://"):
        raise RuntimeError("OKX_BASE_URL должен начинаться с https://")
    try:
        min_amount = Decimal(str(cfg.MIN_AMOUNT_USDT))
        max_amount = Decimal(str(cfg.MAX_AMOUNT_USDT))
        default_amount = Decimal(str(cfg.DEFAULT_AMOUNT_USDT))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise RuntimeError("MIN_AMOUNT_USDT, MAX_AMOUNT_USDT и DEFAULT_AMOUNT_USDT должны быть числами") from exc
    if (not all(value.is_finite() for value in (min_amount, max_amount, default_amount))
            or min_amount <= 0 or max_amount < min_amount):
        raise RuntimeError("Проверь MIN_AMOUNT_USDT и MAX_AMOUNT_USDT: нужны конечные положительные значения")
    if not min_amount <= default_amount <= max_amount:
        raise RuntimeError("DEFAULT_AMOUNT_USDT должен находиться в разрешённом диапазоне")
    if not 1 <= int(cfg.POLL_INTERVAL_SECONDS) <= 10 or int(cfg.HTTP_TIMEOUT_SECONDS) < 1:
        raise RuntimeError("POLL_INTERVAL_SECONDS должен быть от 1 до 10 секунд, HTTP_TIMEOUT_SECONDS >= 1")
    if not 1 <= int(getattr(cfg, "MARKET_SCAN_INTERVAL_SECONDS", 1)) <= 60:
        raise RuntimeError("MARKET_SCAN_INTERVAL_SECONDS должен быть от 1 до 60 секунд")


# ---------------------------------------------------------------------------
# SQLite state: a durable intent is written BEFORE a placement request.
# ---------------------------------------------------------------------------
DB_PATH = os.path.abspath(os.path.expanduser(str(cfg.DB_PATH)))
DB_PARENT = os.path.dirname(DB_PATH)
if DB_PARENT:
    os.makedirs(DB_PARENT, exist_ok=True)

ACTIVE_STATES = ("PREPARED", "SUBMITTING", "UNKNOWN", "ACKNOWLEDGED", "OPEN", "CANCELING", "PARTIAL", "FILLED", "SETTLING")
PAIR_ACTIVE_STATES = ("PREPARED", "SUBMITTING", "UNKNOWN", "OPEN", "CANCELING", "PARTIAL",
                      "FILLED", "DOUBLE_EXPOSURE", "SETTLING")
# The entry gate protects the durable SUBMITTING transition and counters, but
# the network POST itself runs outside the gate so 5m and 15m can submit in parallel.
ENTRY_LOCK = threading.Lock()
ENTRY_CONDITION = threading.Condition(ENTRY_LOCK)
CONTROL_LOCK = threading.Lock()
ENTRY_IN_FLIGHT_POSTS: dict[int, int] = {5: 0, 15: 0}
ENTRY_DRAIN_TIMEOUT_SECONDS = 30.0
SHUTDOWN_EVENT = threading.Event()
_INSTANCE_LOCK_HANDLE = None


def acquire_single_instance_lock() -> None:
    """Prevent two bot processes sharing the persistent DB volume from polling."""
    global _INSTANCE_LOCK_HANDLE
    if fcntl is None:
        raise RuntimeError(
            "Невозможно гарантировать единственный экземпляр: "
            "для этой платформы отсутствует POSIX file lock."
        )
    lock_path = DB_PATH + ".process.lock"
    handle = open(lock_path, "a+", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        handle.seek(0)
        owner = handle.read().strip() or "PID неизвестен"
        handle.close()
        raise RuntimeError(
            f"Другой экземпляр бота уже работает (lock: {owner}). "
            "Останови старый Railway deployment/replica; второй polling запускать нельзя."
        ) from exc
    handle.seek(0)
    handle.truncate()
    handle.write(f"pid={os.getpid()} started={datetime.now(timezone.utc).isoformat()}\n")
    handle.flush()
    _INSTANCE_LOCK_HANDLE = handle
    atexit.register(release_single_instance_lock)


def release_single_instance_lock() -> None:
    global _INSTANCE_LOCK_HANDLE
    handle = _INSTANCE_LOCK_HANDLE
    _INSTANCE_LOCK_HANDLE = None
    if handle is not None:
        try:
            if fcntl is not None:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            handle.close()



@contextmanager
def db_session():
    """Connection scope with deterministic commit/rollback AND close."""
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA busy_timeout=30000")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db() -> None:
    with db_session() as conn:
        version = int(conn.execute("PRAGMA user_version").fetchone()[0])
        if version > 9:
            raise RuntimeError(
                f"Версия SQLite schema={version} новее поддерживаемой 9. "
                "Обновление кода отклонено, чтобы не повредить базу."
            )
        integrity = conn.execute("PRAGMA quick_check").fetchone()[0]
        if str(integrity).lower() != "ok":
            raise RuntimeError(f"SQLite quick_check обнаружил повреждение: {integrity}")
        # Set WAL once during startup; repeating this on every connection can
        # create avoidable lock contention when Telegram and worker write together.
        conn.execute("PRAGMA journal_mode=WAL")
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
                last_error TEXT NOT NULL DEFAULT '',
                trade_mode TEXT NOT NULL DEFAULT 'UNKNOWN'
            )"""
        )
        # Safe, additive migration for an existing database created by an earlier build.
        existing_columns = {row[1] for row in conn.execute("PRAGMA table_info(trades)").fetchall()}
        if "order_px" not in existing_columns:
            conn.execute("ALTER TABLE trades ADD COLUMN order_px TEXT NOT NULL DEFAULT ''")
        if "order_sz" not in existing_columns:
            conn.execute("ALTER TABLE trades ADD COLUMN order_sz TEXT NOT NULL DEFAULT ''")
        if "trade_mode" not in existing_columns:
            conn.execute("ALTER TABLE trades ADD COLUMN trade_mode TEXT NOT NULL DEFAULT 'UNKNOWN'")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trades_state ON trades(state, id DESC)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_trades_event_id ON trades(event_id)"
        )
        conn.execute(
            """CREATE TABLE IF NOT EXISTS trade_pairs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                series_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                inst_id TEXT NOT NULL,
                exp_time_ms INTEGER NOT NULL,
                duration_min INTEGER NOT NULL,
                amount_usdt TEXT NOT NULL,
                state TEXT NOT NULL,
                winner_direction TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                trade_mode TEXT NOT NULL DEFAULT 'UNKNOWN'
            )"""
        )
        existing_pair_columns = {row[1] for row in conn.execute("PRAGMA table_info(trade_pairs)").fetchall()}
        if "trade_mode" not in existing_pair_columns:
            conn.execute("ALTER TABLE trade_pairs ADD COLUMN trade_mode TEXT NOT NULL DEFAULT 'UNKNOWN'")
        conn.execute(
            """CREATE TABLE IF NOT EXISTS pair_orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                pair_id INTEGER NOT NULL REFERENCES trade_pairs(id),
                direction TEXT NOT NULL,
                outcome TEXT NOT NULL,
                cl_ord_id TEXT NOT NULL UNIQUE,
                ord_id TEXT,
                order_px TEXT NOT NULL,
                order_sz TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'PREPARED',
                acc_fill_sz TEXT NOT NULL DEFAULT '0',
                avg_px TEXT NOT NULL DEFAULT '',
                cancel_requested INTEGER NOT NULL DEFAULT 0,
                cancel_requested_at TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL
            )"""
        )
        existing_pair_order_columns = {row[1] for row in conn.execute("PRAGMA table_info(pair_orders)").fetchall()}
        if "cancel_requested_at" not in existing_pair_order_columns:
            conn.execute("ALTER TABLE pair_orders ADD COLUMN cancel_requested_at TEXT NOT NULL DEFAULT ''")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_pairs_state ON trade_pairs(state, id DESC)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_pair_orders_pair ON pair_orders(pair_id, id)")
        # Durable accounting ledger. One immutable row per completed pair or legacy trade.
        conn.execute(
            """CREATE TABLE IF NOT EXISTS closed_trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_type TEXT NOT NULL,
                source_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                closed_at TEXT NOT NULL,
                trade_mode TEXT NOT NULL,
                event_id TEXT NOT NULL,
                inst_id TEXT NOT NULL,
                duration_min INTEGER NOT NULL,
                status TEXT NOT NULL,
                winning_outcome TEXT NOT NULL DEFAULT '',
                filled_contracts TEXT NOT NULL DEFAULT '0',
                cost_usdt TEXT NOT NULL DEFAULT '0',
                payout_usdt TEXT NOT NULL DEFAULT '0',
                pnl_usdt TEXT NOT NULL DEFAULT '0',
                details_json TEXT NOT NULL DEFAULT '[]',
                UNIQUE(source_type, source_id)
            )"""
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_closed_trades_closed_at ON closed_trades(closed_at DESC, id DESC)")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_closed_trades_duration_closed_at "
            "ON closed_trades(duration_min, closed_at DESC, id DESC)"
        )
        # Enforce one active workflow per table at the database layer as well as
        # in application code. Existing duplicate active rows fail startup safely.
        active_trade_sql = ",".join("'" + state.replace("'", "''") + "'" for state in ACTIVE_STATES)
        active_pair_sql = ",".join("'" + state.replace("'", "''") + "'" for state in PAIR_ACTIVE_STATES)
        conn.execute(
            f"CREATE UNIQUE INDEX IF NOT EXISTS uq_one_active_legacy_trade "
            f"ON trades((1)) WHERE state IN ({active_trade_sql})"
        )
        # One unresolved pair per timeframe; 5m and 15m may run in parallel.
        conn.execute("DROP INDEX IF EXISTS uq_one_active_trade_pair")
        conn.execute(
            f"CREATE UNIQUE INDEX IF NOT EXISTS uq_one_active_trade_pair_duration "
            f"ON trade_pairs(duration_min) WHERE state IN ({active_pair_sql})"
        )
        defaults = {
            "running": "0",  # legacy aggregate compatibility
            "run_5": "0",
            "run_15": "0",
            "run_generation": "0",
            "run_generation_5": "0",
            "run_generation_15": "0",
            "trade_mode": "DEMO",
            "duration_min": "15",  # legacy compatibility only
            "selected_duration_min": "15",
            "amount_usdt": str(cfg.DEFAULT_AMOUNT_USDT),  # legacy compatibility only
            "order_price_usdt": "0.05",  # legacy compatibility only
            "amount_usdt_15": str(cfg.DEFAULT_AMOUNT_USDT),
            "order_price_usdt_15": "0.05",
            "amount_usdt_5": str(cfg.DEFAULT_AMOUNT_USDT),
            "order_price_usdt_5": "0.05",
            "schema_version": "9",
        }
        for key, value in defaults.items():
            conn.execute(
                "INSERT OR IGNORE INTO settings(key, value) VALUES(?, ?)",
                (key, value),
            )
        # Preserve the user's existing 15m amount/price when migrating.
        # The new 5m settings start independently at configured defaults.
        legacy_amount = conn.execute("SELECT value FROM settings WHERE key='amount_usdt'").fetchone()
        legacy_price = conn.execute("SELECT value FROM settings WHERE key='order_price_usdt'").fetchone()
        conn.execute(
            "UPDATE settings SET value=? WHERE key='amount_usdt_15' AND NOT EXISTS "
            "(SELECT 1 FROM settings WHERE key='__v5_migrated_15_amount')",
            (str(legacy_amount[0]) if legacy_amount else str(cfg.DEFAULT_AMOUNT_USDT),),
        )
        conn.execute(
            "UPDATE settings SET value=? WHERE key='order_price_usdt_15' AND NOT EXISTS "
            "(SELECT 1 FROM settings WHERE key='__v5_migrated_15_price')",
            (str(legacy_price[0]) if legacy_price else "0.05",),
        )
        conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('__v5_migrated_15_amount','1')")
        conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('__v5_migrated_15_price','1')")
        # Preserve the old single-worker run switch as the 15m switch once.
        legacy_running = conn.execute("SELECT value FROM settings WHERE key='running'").fetchone()
        conn.execute(
            "UPDATE settings SET value=? WHERE key='run_15' AND NOT EXISTS "
            "(SELECT 1 FROM settings WHERE key='__v6_migrated_run15')",
            (str(legacy_running[0]) if legacy_running else "0",),
        )
        conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('__v6_migrated_run15','1')")
        # The previous build was 15m-only; keep 15m selected for editing settings.
        conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('selected_duration_min','15')")
        conn.execute("UPDATE settings SET value='9' WHERE key='schema_version'")
        # Preserve the account mode used by any still-active legacy trade/pair.
        # Mode switching is prohibited while these states are active, so the
        # persisted current mode is the only safe migration value. Already-closed
        # delayed-result rows stay UNKNOWN because their original mode may differ.
        mode_row = conn.execute("SELECT value FROM settings WHERE key='trade_mode'").fetchone()
        persisted_mode = str(mode_row[0]).upper() if mode_row else "UNKNOWN"
        if persisted_mode not in ("DEMO", "REAL"):
            persisted_mode = "UNKNOWN"
        active_trade_marks = ",".join("?" for _ in ACTIVE_STATES)
        active_pair_marks_for_mode = ",".join("?" for _ in PAIR_ACTIVE_STATES)
        if persisted_mode in ("DEMO", "REAL"):
            conn.execute(
                f"UPDATE trades SET trade_mode=? WHERE state IN ({active_trade_marks}) AND trade_mode='UNKNOWN'",
                (persisted_mode, *ACTIVE_STATES),
            )
            conn.execute(
                f"UPDATE trade_pairs SET trade_mode=? WHERE state IN ({active_pair_marks_for_mode}) AND trade_mode='UNKNOWN'",
                (persisted_mode, *PAIR_ACTIVE_STATES),
            )
        marks = ",".join("?" for _ in ACTIVE_STATES)
        active_count = conn.execute(
            f"SELECT COUNT(*) FROM trades WHERE state IN ({marks})", ACTIVE_STATES
        ).fetchone()[0]
        if int(active_count) > 1:
            raise RuntimeError(
                f"В SQLite найдено {active_count} незавершённых сделок. "
                "Автоторговля остановлена: требуется сверить старые заявки вручную."
            )
        pair_marks = ",".join("?" for _ in PAIR_ACTIVE_STATES)
        active_pair_count = conn.execute(
            f"SELECT COUNT(*) FROM trade_pairs WHERE state IN ({pair_marks})",
            PAIR_ACTIVE_STATES,
        ).fetchone()[0]
        duplicate_duration = conn.execute(
            f"SELECT duration_min,COUNT(*) n FROM trade_pairs WHERE state IN ({pair_marks}) "
            "GROUP BY duration_min HAVING COUNT(*)>1 LIMIT 1", PAIR_ACTIVE_STATES
        ).fetchone()
        legacy_pair_conflict = conn.execute(
            f"SELECT p.id FROM trade_pairs p "
            f"JOIN trades t ON t.duration_min=p.duration_min "
            f"WHERE p.state IN ({pair_marks}) "
            f"AND t.state IN ({marks}) LIMIT 1",
            (*PAIR_ACTIVE_STATES, *ACTIVE_STATES),
        ).fetchone()
        if duplicate_duration or legacy_pair_conflict:
            raise RuntimeError(
                "В SQLite найдены две незавершённые сделки одного периода "
                "(включая старую legacy-сделку). Автоторговля остановлена до ручной сверки."
            )
        conn.execute("PRAGMA user_version=9")


def get_setting(key: str) -> str:
    with db_session() as conn:
        row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        if row:
            return str(row["value"])
    raise KeyError(key)


def set_setting(key: str, value: str) -> None:
    with db_session() as conn:
        conn.execute(
            "INSERT INTO settings(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )


def bump_run_generation() -> int:
    """Invalidate any entry discovery started before a confirmed Stop."""
    with db_session() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT value FROM settings WHERE key='run_generation'"
        ).fetchone()
        current = int(row[0]) if row else 0
        updated = current + 1
        conn.execute(
            "INSERT INTO settings(key, value) VALUES('run_generation', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(updated),),
        )
        return updated


def bump_timeframe_generation(duration_min: int) -> int:
    """Invalidate only an in-flight entry discovery for the selected timeframe."""
    duration = int(duration_min)
    if duration not in (5, 15):
        raise ValueError("Timeframe generation supports only 5m or 15m")
    key = f"run_generation_{duration}"
    with db_session() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        current = int(row[0]) if row else 0
        updated = current + 1
        conn.execute(
            "INSERT INTO settings(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(updated)),
        )
        return updated


def update_timeframe_setting(duration_min: int, setting_name: str, value: str) -> int:
    """Atomically save a timeframe setting and invalidate stale discoveries."""
    duration = int(duration_min)
    if duration not in (5, 15):
        raise ValueError("Timeframe settings support only 5m or 15m")
    allowed = {f"amount_usdt_{duration}", f"order_price_usdt_{duration}"}
    if setting_name not in allowed:
        raise ValueError("Unsupported timeframe setting")
    generation_key = f"run_generation_{duration}"
    with db_session() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT value FROM settings WHERE key=?", (generation_key,)
        ).fetchone()
        generation = int(row[0]) if row else 0
        generation += 1
        conn.execute(
            "INSERT INTO settings(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (setting_name, str(value)),
        )
        conn.execute(
            "INSERT INTO settings(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (generation_key, str(generation)),
        )
        return generation


def set_timeframe_running(duration_min: int, running: bool) -> int:
    """Atomically bump generation and set one timeframe's run flag."""
    duration = int(duration_min)
    if duration not in (5, 15):
        raise ValueError("Timeframe control supports only 5m or 15m")
    generation_key = f"run_generation_{duration}"
    run_key = f"run_{duration}"
    with db_session() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT value FROM settings WHERE key=?", (generation_key,)
        ).fetchone()
        generation = (int(row[0]) if row else 0) + 1
        conn.execute(
            "INSERT INTO settings(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (generation_key, str(generation)),
        )
        conn.execute(
            "INSERT INTO settings(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (run_key, "1" if running else "0"),
        )
        flags = conn.execute(
            "SELECT key,value FROM settings WHERE key IN ('run_5','run_15')"
        ).fetchall()
        states = {str(r[0]): str(r[1]) for r in flags}
        aggregate = "1" if states.get("run_5") == "1" or states.get("run_15") == "1" else "0"
        conn.execute(
            "INSERT INTO settings(key,value) VALUES('running',?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (aggregate,)
        )
        return generation


def stop_all_timeframes() -> None:
    """Atomically stop both timeframes and invalidate every pending discovery."""
    with db_session() as conn:
        conn.execute("BEGIN IMMEDIATE")
        for key in ("run_generation", "run_generation_5", "run_generation_15"):
            row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            generation = (int(row[0]) if row else 0) + 1
            conn.execute(
                "INSERT INTO settings(key,value) VALUES(?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(generation)),
            )
        conn.execute(
            "INSERT INTO settings(key,value) VALUES('run_5','0') "
            "ON CONFLICT(key) DO UPDATE SET value='0'"
        )
        conn.execute(
            "INSERT INTO settings(key,value) VALUES('run_15','0') "
            "ON CONFLICT(key) DO UPDATE SET value='0'"
        )
        conn.execute(
            "INSERT INTO settings(key,value) VALUES('running','0') "
            "ON CONFLICT(key) DO UPDATE SET value='0'"
        )


def wait_for_entry_posts_locked(duration_min: Optional[int], timeout_seconds: float) -> bool:
    """Wait for already-started order batch POSTs; ENTRY_CONDITION must be held."""
    if duration_min is not None and int(duration_min) not in (5, 15):
        raise ValueError("Unsupported timeframe for entry drain")
    deadline = time.monotonic() + max(0.0, float(timeout_seconds))
    while True:
        if duration_min is None:
            pending = sum(ENTRY_IN_FLIGHT_POSTS.values())
        else:
            pending = ENTRY_IN_FLIGHT_POSTS[int(duration_min)]
        if pending <= 0:
            return True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        ENTRY_CONDITION.wait(timeout=remaining)


def attempted_event_ids(duration_min: int) -> set[str]:
    """Avoid reusing an event, scoped to its own 5m/15m product series."""
    if int(duration_min) not in (5, 15):
        raise ValueError("Unsupported event duration")
    with db_session() as conn:
        rows = conn.execute(
            "SELECT DISTINCT event_id FROM trades WHERE duration_min=?", (int(duration_min),)
        ).fetchall()
        pair_rows = conn.execute(
            "SELECT DISTINCT event_id FROM trade_pairs WHERE duration_min=?", (int(duration_min),)
        ).fetchall()
    return {str(row[0]) for row in [*rows, *pair_rows] if row[0]}


def active_trade(duration_min: Optional[int] = None) -> Optional[dict[str, Any]]:
    """Return an unresolved legacy one-leg trade, optionally scoped by timeframe.

    New 5m and 15m pairs must not block each other merely because an older
    one-leg trade from the other timeframe is still being reconciled.
    """
    placeholders = ",".join("?" for _ in ACTIVE_STATES)
    sql = f"SELECT * FROM trades WHERE state IN ({placeholders})"
    params: tuple[Any, ...] = tuple(ACTIVE_STATES)
    if duration_min is not None:
        if int(duration_min) not in (5, 15):
            raise ValueError("Unsupported legacy trade duration")
        sql += " AND duration_min=?"
        params += (int(duration_min),)
    sql += " ORDER BY id DESC LIMIT 1"
    with db_session() as conn:
        row = conn.execute(sql, params).fetchone()
        return dict(row) if row else None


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
    with db_session() as conn:
        conn.execute(f"UPDATE trades SET {assignments} WHERE id=?", values)


def active_pair(duration_min: Optional[int] = None) -> Optional[dict[str, Any]]:
    marks = ",".join("?" for _ in PAIR_ACTIVE_STATES)
    sql = f"SELECT * FROM trade_pairs WHERE state IN ({marks})"
    params: tuple[Any, ...] = tuple(PAIR_ACTIVE_STATES)
    if duration_min is not None:
        sql += " AND duration_min=?"
        params += (int(duration_min),)
    sql += " ORDER BY id DESC LIMIT 1"
    with db_session() as conn:
        row = conn.execute(sql, params).fetchone()
        return dict(row) if row else None


def active_pairs() -> list[dict[str, Any]]:
    marks = ",".join("?" for _ in PAIR_ACTIVE_STATES)
    with db_session() as conn:
        rows = conn.execute(
            f"SELECT * FROM trade_pairs WHERE state IN ({marks}) ORDER BY duration_min,id",
            PAIR_ACTIVE_STATES,
        ).fetchall()
        return [dict(row) for row in rows]


def has_global_double_exposure() -> bool:
    """Fail closed if a two-sided fill is persisted, even before pair-state update."""
    with db_session() as conn:
        active_marks = ",".join("?" for _ in PAIR_ACTIVE_STATES)
        row = conn.execute(
            f"""SELECT 1
               FROM trade_pairs p
               WHERE p.state IN ({active_marks})
                 AND (
                    p.state='DOUBLE_EXPOSURE'
                    OR (SELECT COUNT(DISTINCT o.direction)
                        FROM pair_orders o
                        WHERE o.pair_id=p.id AND CAST(o.acc_fill_sz AS REAL)>0) >= 2
                 )
               LIMIT 1""",
            PAIR_ACTIVE_STATES,
        ).fetchone()
        return row is not None


def any_period_running() -> bool:
    with db_session() as conn:
        rows = conn.execute(
            "SELECT key,value FROM settings WHERE key IN ('run_5','run_15')"
        ).fetchall()
    values = {str(row["key"]): str(row["value"]) for row in rows}
    return values.get("run_5") == "1" or values.get("run_15") == "1"


def pair_orders(pair_id: int) -> list[dict[str, Any]]:
    with db_session() as conn:
        rows = conn.execute(
            "SELECT * FROM pair_orders WHERE pair_id=? ORDER BY id", (pair_id,)
        ).fetchall()
        return [dict(row) for row in rows]


def create_pair_intent(market: dict[str, Any], duration: int, amount: Decimal,
                       legs: list[dict[str, Any]]) -> int:
    if int(duration) not in (5, 15):
        raise ValueError("Для пары допустим только период 5 или 15 минут")
    if not amount.is_finite() or amount <= 0:
        raise ValueError("Сумма пары должна быть конечной и положительной")
    if len(legs) != 2:
        raise ValueError("Пара Event Contracts должна содержать ровно две заявки")
    direction_outcome = {
        (str(leg.get("direction", "")).lower(), str(leg.get("outcome", "")).lower())
        for leg in legs
    }
    if direction_outcome != {("up", "yes"), ("down", "no")}:
        raise ValueError("Пара должна содержать UP/YES и DOWN/NO ровно по одному разу")
    for leg in legs:
        try:
            leg_price = Decimal(str(leg.get("price", "")))
            leg_size = Decimal(str(leg.get("size", "")))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise ValueError("Цена и размер каждой заявки должны быть корректными числами") from exc
        if (not leg_price.is_finite() or leg_price <= 0
                or not leg_size.is_finite() or leg_size <= 0):
            raise ValueError("Цена и размер каждой заявки должны быть конечными и положительными")
    client_ids = [str(leg.get("cl_ord_id", "")) for leg in legs]
    if any(not client_id for client_id in client_ids) or len(set(client_ids)) != 2:
        raise ValueError("clOrdId обеих заявок должны быть непустыми и уникальными")
    now = utc_now_iso()
    with db_session() as conn:
        conn.execute("BEGIN IMMEDIATE")
        mode_row = conn.execute("SELECT value FROM settings WHERE key='trade_mode'").fetchone()
        trade_mode = str(mode_row[0]).upper() if mode_row else ""
        if trade_mode not in ("DEMO", "REAL"):
            raise RuntimeError("Не удалось определить режим аккаунта для новой пары")
        marks = ",".join("?" for _ in PAIR_ACTIVE_STATES)
        existing = conn.execute(
            f"SELECT id FROM trade_pairs WHERE state IN ({marks}) AND duration_min=? LIMIT 1",
            (*PAIR_ACTIVE_STATES, int(duration)),
        ).fetchone()
        legacy = conn.execute(
            f"SELECT id FROM trades WHERE state IN ({','.join('?' for _ in ACTIVE_STATES)}) "
            "AND duration_min=? LIMIT 1",
            (*ACTIVE_STATES, int(duration)),
        ).fetchone()
        # attempted_event_ids() is an early filter; repeat the check inside the
        # write transaction so a concurrent caller cannot submit the same event.
        previously_used = conn.execute(
            "SELECT 1 FROM trade_pairs WHERE event_id=? AND duration_min=? UNION ALL "
            "SELECT 1 FROM trades WHERE event_id=? AND duration_min=? LIMIT 1",
            (str(market["eventId"]), int(duration), str(market["eventId"]), int(duration)),
        ).fetchone()
        active_pair_marks = ",".join("?" for _ in PAIR_ACTIVE_STATES)
        double_exposure = conn.execute(
            f"""SELECT p.id FROM trade_pairs p
               WHERE p.state IN ({active_pair_marks})
                 AND (
                    p.state='DOUBLE_EXPOSURE'
                    OR (SELECT COUNT(DISTINCT o.direction)
                        FROM pair_orders o
                        WHERE o.pair_id=p.id AND CAST(o.acc_fill_sz AS REAL)>0) >= 2
                 )
               LIMIT 1""",
            PAIR_ACTIVE_STATES,
        ).fetchone()
        if double_exposure:
            raise RuntimeError("Обнаружено двойное исполнение в другом периоде; новые входы заблокированы")
        if existing or legacy:
            raise RuntimeError("Уже существует незавершённая сделка этого периода в SQLite")
        if previously_used:
            raise RuntimeError(f"Событие {market['eventId']} уже использовалось; повторная заявка запрещена")
        cur = conn.execute(
            """INSERT INTO trade_pairs(created_at,updated_at,series_id,event_id,inst_id,
               exp_time_ms,duration_min,amount_usdt,state,trade_mode)
               VALUES(?,?,?,?,?,?,?,?,'PREPARED',?)""",
            (now, now, market["seriesId"], market["eventId"], market["instId"],
             int(market["expTime"]), duration, str(amount), trade_mode),
        )
        pair_id = int(cur.lastrowid)
        for leg in legs:
            conn.execute(
                """INSERT INTO pair_orders(pair_id,direction,outcome,cl_ord_id,order_px,
                   order_sz,state,updated_at) VALUES(?,?,?,?,?,?,'PREPARED',?)""",
                (pair_id, leg["direction"], leg["outcome"], leg["cl_ord_id"],
                 str(leg["price"]), str(leg["size"]), now),
            )
        return pair_id


def update_pair(pair_id: int, **fields: Any) -> None:
    allowed = {"state", "winner_direction", "last_error"}
    if any(k not in allowed for k in fields):
        raise ValueError("Invalid pair field update")
    if not fields:
        return
    fields["updated_at"] = utc_now_iso()
    with db_session() as conn:
        conn.execute(
            f"UPDATE trade_pairs SET {','.join(k+'=?' for k in fields)} WHERE id=?",
            list(fields.values()) + [pair_id],
        )


def update_pair_order(order_id: int, **fields: Any) -> None:
    allowed = {"ord_id", "state", "acc_fill_sz", "avg_px", "cancel_requested", "cancel_requested_at", "last_error"}
    if any(k not in allowed for k in fields):
        raise ValueError("Invalid pair order field update")
    if not fields:
        return
    fields["updated_at"] = utc_now_iso()
    with db_session() as conn:
        conn.execute(
            f"UPDATE pair_orders SET {','.join(k+'=?' for k in fields)} WHERE id=?",
            list(fields.values()) + [order_id],
        )


def _decimal_or_zero(value: Any) -> Decimal:
    try:
        result = Decimal(str(value or "0"))
        return result if result.is_finite() and result >= 0 else Decimal("0")
    except (InvalidOperation, TypeError, ValueError):
        return Decimal("0")


def _decimal_nonnegative(value: Any, field_name: str) -> Decimal:
    """Strictly parse a nonnegative finite accounting quantity; never hide corrupt data as zero."""
    try:
        result = Decimal(str(value if value not in (None, "") else "0"))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"Некорректное значение {field_name} в журнале сделок") from exc
    if not result.is_finite() or result < 0:
        raise ValueError(f"Значение {field_name} должно быть конечным и неотрицательным")
    return result


def merge_cumulative_fill(stored_value: Any, reported_value: Any) -> tuple[Decimal, bool]:
    """Never reduce a previously confirmed cumulative fill from a stale API snapshot.

    Returns (max(stored, reported), reported_was_stale). Invalid/negative values
    raise instead of silently turning an unknown fill into zero.
    """
    try:
        stored = Decimal(str(stored_value or "0"))
        reported = Decimal(str(reported_value or "0"))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError("Некорректный объём исполнения") from exc
    if (not stored.is_finite() or not reported.is_finite()
            or stored < 0 or reported < 0):
        raise ValueError("Объём исполнения должен быть конечным и неотрицательным")
    return max(stored, reported), reported < stored


def record_closed_pair(pair: dict[str, Any], orders: list[dict[str, Any]],
                       winning_outcome: Optional[str], status: str) -> dict[str, Decimal]:
    """Write one idempotent accounting row for a fully resolved pair.

    Binary Event Contracts are valued at 1 USDT per winning contract. PnL is
    gross estimate (payout minus execution cost); exchange fees are not known
    from the stored order summary and are explicitly excluded.
    """
    filled = Decimal("0")
    cost = Decimal("0")
    payout = Decimal("0")
    details: list[dict[str, str]] = []
    for order in orders:
        qty = _decimal_nonnegative(order.get("acc_fill_sz"), "accFillSz")
        avg = _decimal_or_zero(order.get("avg_px"))
        if qty > 0 and avg <= 0:
            avg = _decimal_or_zero(order.get("order_px"))
        if qty > 0 and avg <= 0:
            raise ValueError(
                f"Нельзя рассчитать стоимость исполненной заявки {order.get('cl_ord_id')}: "
                "нет корректной средней или лимитной цены"
            )
        leg_cost = qty * avg
        leg_won = bool(winning_outcome) and str(order.get("outcome", "")).lower() == str(winning_outcome).lower()
        leg_payout = qty if leg_won else Decimal("0")
        filled += qty
        cost += leg_cost
        payout += leg_payout
        details.append({
            "direction": str(order.get("direction", "")).upper(),
            "outcome": str(order.get("outcome", "")).upper(),
            "state": str(order.get("state", "")),
            "filled_contracts": str(qty),
            "average_price_usdt": str(avg),
            "cost_usdt": str(leg_cost),
            "payout_usdt": str(leg_payout),
            "result": "WIN" if leg_won and qty > 0 else ("LOSS" if winning_outcome and qty > 0 else "NO_FILL"),
            "ord_id": str(order.get("ord_id") or ""),
            "cl_ord_id": str(order.get("cl_ord_id") or ""),
        })
    pnl = payout - cost
    closed_at = utc_now_iso()
    with db_session() as conn:
        conn.execute(
            """INSERT INTO closed_trades(
                source_type,source_id,created_at,closed_at,trade_mode,event_id,inst_id,
                duration_min,status,winning_outcome,filled_contracts,cost_usdt,
                payout_usdt,pnl_usdt,details_json
            ) VALUES('PAIR',?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(source_type,source_id) DO UPDATE SET
                trade_mode=excluded.trade_mode,
                event_id=excluded.event_id,
                inst_id=excluded.inst_id,
                duration_min=excluded.duration_min,
                status=excluded.status,
                winning_outcome=excluded.winning_outcome,
                filled_contracts=excluded.filled_contracts,
                cost_usdt=excluded.cost_usdt,
                payout_usdt=excluded.payout_usdt,
                pnl_usdt=excluded.pnl_usdt,
                details_json=excluded.details_json""",
            (str(pair["id"]), str(pair.get("created_at") or closed_at), closed_at,
             str(pair.get("trade_mode") or "UNKNOWN").upper(), str(pair.get("event_id", "")), str(pair.get("inst_id", "")),
             int(pair.get("duration_min") or 15), status, str(winning_outcome or "").upper(),
             str(filled), str(cost), str(payout), str(pnl), json.dumps(details, ensure_ascii=False)),
        )
    return {"filled": filled, "cost": cost, "payout": payout, "pnl": pnl}


def record_closed_legacy_trade(trade: dict[str, Any], result: str) -> dict[str, Decimal]:
    qty = _decimal_nonnegative(trade.get("acc_fill_sz"), "accFillSz")
    avg = _decimal_or_zero(trade.get("avg_px"))
    if qty > 0 and avg <= 0:
        avg = _decimal_or_zero(trade.get("order_px"))
    if qty > 0 and avg <= 0:
        raise ValueError(
            f"Нельзя рассчитать стоимость исполненной старой заявки {trade.get('cl_ord_id')}: "
            "нет корректной средней или лимитной цены"
        )
    cost = qty * avg
    won = str(result).upper() == "WIN"
    payout = qty if won else Decimal("0")
    pnl = payout - cost
    closed_at = utc_now_iso()
    details = [{
        "direction": str(trade.get("direction", "")).upper(),
        "outcome": str(trade.get("outcome", "")).upper(),
        "filled_contracts": str(qty), "average_price_usdt": str(avg),
        "cost_usdt": str(cost), "payout_usdt": str(payout),
        "result": str(result).upper(), "ord_id": str(trade.get("ord_id") or ""),
        "cl_ord_id": str(trade.get("cl_ord_id") or ""),
    }]
    with db_session() as conn:
        conn.execute(
            """INSERT OR IGNORE INTO closed_trades(
                source_type,source_id,created_at,closed_at,trade_mode,event_id,inst_id,
                duration_min,status,winning_outcome,filled_contracts,cost_usdt,
                payout_usdt,pnl_usdt,details_json
            ) VALUES('LEGACY',?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (str(trade["id"]), str(trade.get("created_at") or closed_at), closed_at,
             str(trade.get("trade_mode") or "UNKNOWN").upper(), str(trade.get("event_id", "")), str(trade.get("inst_id", "")),
             int(trade.get("duration_min") or 15), ("NO_FILL" if str(result).upper() == "NO_FILL" else "SETTLED"), str(trade.get("outcome", "")).upper(),
             str(qty), str(cost), str(payout), str(pnl), json.dumps(details, ensure_ascii=False)),
        )
    return {"filled": qty, "cost": cost, "payout": payout, "pnl": pnl}


def backfill_closed_history() -> None:
    """Import previously closed legacy rows whose outcome is already stored.

    Old pair rows without a persisted winner are intentionally not guessed.
    """
    with db_session() as conn:
        legacy_rows = conn.execute(
            "SELECT * FROM trades WHERE state='NO_FILL' "
            "OR (state='SETTLED' AND result IN ('WIN','LOSS')) ORDER BY id"
        ).fetchall()
        pair_rows = conn.execute(
            "SELECT * FROM trade_pairs WHERE state='NO_FILL' ORDER BY id"
        ).fetchall()
        known_pair_rows = conn.execute(
            "SELECT * FROM trade_pairs WHERE state='SETTLED' AND winner_direction IN ('UP','DOWN') ORDER BY id"
        ).fetchall()
    for row in legacy_rows:
        item = dict(row)
        record_closed_legacy_trade(item, str(item.get("result") or item.get("state") or "NO_FILL"))
    for row in pair_rows:
        item = dict(row)
        record_closed_pair(item, pair_orders(int(item["id"])), None, "NO_FILL")
    for row in known_pair_rows:
        item = dict(row)
        winning = "yes" if str(item["winner_direction"]).upper() == "UP" else "no"
        record_closed_pair(item, pair_orders(int(item["id"])), winning, "SETTLED")


def closed_history_text(duration_min: Optional[int] = None, period_days: Optional[int] = None) -> str:
    """Compact ledger report filtered by duration and Moscow calendar period."""
    if duration_min not in (None, 5, 15):
        raise ValueError("Учёт доступен только для периодов 5 и 15 минут")
    if period_days not in (None, 1, 7, 30):
        raise ValueError("Период статистики должен быть 1, 7 или 30 дней")

    clauses: list[str] = []
    params: list[Any] = []
    if duration_min is not None:
        clauses.append("duration_min = ?")
        params.append(duration_min)
    if period_days is not None:
        # Accounting periods are calendar periods in Moscow time, not rolling
        # 24h/7d/30d windows. This makes the daily report reset exactly at 00:00
        # MSK, weekly at Monday 00:00 MSK, and monthly on day 1 at 00:00 MSK.
        moscow_tz = timezone(timedelta(hours=3), name="MSK")
        now_msk = datetime.now(moscow_tz)
        if period_days == 1:
            period_start_msk = now_msk.replace(hour=0, minute=0, second=0, microsecond=0)
        elif period_days == 7:
            period_start_msk = (now_msk - timedelta(days=now_msk.weekday())).replace(
                hour=0, minute=0, second=0, microsecond=0
            )
        else:  # period_days == 30: current calendar month
            period_start_msk = now_msk.replace(
                day=1, hour=0, minute=0, second=0, microsecond=0
            )
        cutoff_iso = period_start_msk.astimezone(timezone.utc).isoformat(timespec="seconds")
        clauses.append("closed_at >= ?")
        params.append(cutoff_iso)
    where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with db_session() as conn:
        summary = conn.execute(
            """SELECT COUNT(*) total,
               SUM(CASE WHEN status='SETTLED' THEN 1 ELSE 0 END) settled,
               SUM(CASE WHEN status='SETTLED' AND CAST(pnl_usdt AS REAL)>0 THEN 1 ELSE 0 END) wins,
               SUM(CASE WHEN status='SETTLED' AND CAST(pnl_usdt AS REAL)<0 THEN 1 ELSE 0 END) losses,
               SUM(CASE WHEN status='SETTLED' AND CAST(pnl_usdt AS REAL)=0 THEN 1 ELSE 0 END) breakeven,
               SUM(CASE WHEN status='NO_FILL' THEN 1 ELSE 0 END) no_fill,
               SUM(CASE WHEN status='PENDING_RESULT' THEN 1 ELSE 0 END) pending_result,
               SUM(CASE WHEN status='PENDING_AUDIT' THEN 1 ELSE 0 END) pending_audit,
               COALESCE(SUM(CASE WHEN status='PENDING_RESULT' THEN CAST(filled_contracts AS REAL) ELSE 0 END),0) pending_contracts,
               COALESCE(SUM(CASE WHEN status='PENDING_RESULT' THEN CAST(cost_usdt AS REAL) ELSE 0 END),0) pending_cost,
               COALESCE(SUM(CASE WHEN status='SETTLED' THEN CAST(cost_usdt AS REAL) ELSE 0 END),0) cost,
               COALESCE(SUM(CASE WHEN status='SETTLED' THEN CAST(payout_usdt AS REAL) ELSE 0 END),0) payout,
               COALESCE(SUM(CASE WHEN status='SETTLED' THEN CAST(pnl_usdt AS REAL) ELSE 0 END),0) pnl
               FROM closed_trades""" + where_sql,
            params,
        ).fetchone()

    settled = int(summary["settled"] or 0)
    wins = int(summary["wins"] or 0)
    losses = int(summary["losses"] or 0)
    breakeven = int(summary["breakeven"] or 0)
    no_fill = int(summary["no_fill"] or 0)
    pending_result = int(summary["pending_result"] or 0)
    pending_audit = int(summary["pending_audit"] or 0)
    pending_contracts = Decimal(str(summary["pending_contracts"] or 0)).quantize(Decimal("0.0001"))
    pending_cost = Decimal(str(summary["pending_cost"] or 0)).quantize(Decimal("0.0001"))
    cost = Decimal(str(summary["cost"] or 0)).quantize(Decimal("0.0001"))
    payout = Decimal(str(summary["payout"] or 0)).quantize(Decimal("0.0001"))
    pnl = Decimal(str(summary["pnl"] or 0)).quantize(Decimal("0.0001"))
    # SQLite aggregates REAL values as binary floats; normalize display precision
    # to avoid showing a negative zero when wins and losses exactly offset.
    if pnl == 0:
        pnl = Decimal("0.0000")

    pnl_emoji = "🟢" if pnl > 0 else ("🔴" if pnl < 0 else "⚪")
    if period_days == 1:
        time_title = "за текущие сутки (МСК)"
    elif period_days == 7:
        time_title = "за текущую неделю (МСК)"
    elif period_days == 30:
        time_title = "за текущий месяц (МСК)"
    else:
        time_title = "за всё время"
    if duration_min is None:
        title = f"Статистика {time_title}" if period_days is not None else "Общий учёт"
    else:
        title = f"Учёт {duration_min} минут · {time_title}"
    lines = [
        f"<b>📊 {title}</b>",
        f"{pnl_emoji} Итоговый PnL: <b>{pnl:+.4f} USDT</b>",
        f"💸 Затраты: <b>{cost:.4f} USDT</b>",
        f"💰 Выплаты: <b>{payout:.4f} USDT</b>",
        f"📦 Сделок рассчитано: <b>{settled}</b>",
        f"🟢 Победы: <b>{wins}</b>  ·  🔴 Поражения: <b>{losses}</b>",
    ]
    if breakeven:
        lines.append(f"⚪ В ноль: <b>{breakeven}</b>")
    if no_fill:
        lines.append(f"Без исполнения: <b>{no_fill}</b>")
    if pending_audit:
        lines.append(
            f"🔎 Ожидает подтверждения истории заявок OKX: <b>{pending_audit}</b> "
            "(исполнение пока не подтверждено, в PnL не включено)"
        )
    if pending_result:
        lines.append(
            f"⏳ Закрыто, ожидает результата OKX: <b>{pending_result}</b> · "
            f"{pending_contracts} контрактов · затраты {pending_cost:.4f} USDT"
        )
    if not int(summary["total"] or 0):
        lines.append("По этому периоду закрытых сделок пока нет.")
    lines.append("<i>PnL без комиссий OKX. Границы суток, недели и месяца: МСК.</i>")
    return "\n".join(lines)


def mark_pair_no_fill(pair_id: int, reason: str = "") -> None:
    """Release a pair only when no placement request was ever started; ledger it immediately."""
    with db_session() as conn:
        now = utc_now_iso()
        conn.execute(
            "UPDATE pair_orders SET state='NO_FILL', last_error=?, updated_at=? WHERE pair_id=?",
            (reason[:500], now, pair_id),
        )
        conn.execute(
            "UPDATE trade_pairs SET state='NO_FILL', last_error=?, updated_at=? WHERE id=?",
            (reason[:500], now, pair_id),
        )
    pair = None
    with db_session() as conn:
        row = conn.execute("SELECT * FROM trade_pairs WHERE id=?", (pair_id,)).fetchone()
        pair = dict(row) if row else None
    if pair is not None:
        record_closed_pair(pair, pair_orders(pair_id), None, "NO_FILL")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def seconds_since_iso(value: Any) -> float:
    """Return elapsed seconds from an ISO timestamp; missing/invalid means retry is due."""
    if not value:
        return float("inf")
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return max(0.0, (datetime.now(timezone.utc) - parsed.astimezone(timezone.utc)).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return float("inf")


# ---------------------------------------------------------------------------
# OKX REST client with V5 signing and Demo header.
# ---------------------------------------------------------------------------
class OKXError(RuntimeError):
    pass


class OrderRejected(OKXError):
    """OKX explicitly rejected the order; this is not an ambiguous timeout."""


class OKXClient:
    def __init__(self) -> None:
        self.base_url = cfg.OKX_BASE_URL.rstrip("/")
        self.server_time_offset_ms = 0
        self.last_time_sync = 0.0
        self._time_sync_lock = threading.Lock()
        self._tick_bands_cache: list[dict[str, Any]] = []
        self._tick_bands_cache_at = 0.0
        self._tick_bands_lock = threading.Lock()
        # Each worker/Telegram handler gets its own requests.Session. This keeps
        # the 5m and 15m network cycles independent: a slow HTTP request in one
        # timeframe must not hold a process-wide session lock and stall the other.
        self._session_local = threading.local()
        self._sessions_lock = threading.Lock()
        self._sessions: list[requests.Session] = []

    def _thread_session(self) -> requests.Session:
        session = getattr(self._session_local, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update({"Content-Type": "application/json"})
            self._session_local.session = session
            with self._sessions_lock:
                self._sessions.append(session)
        return session

    def close_sessions(self) -> None:
        """Close all thread-local HTTP sessions during graceful shutdown."""
        with self._sessions_lock:
            sessions, self._sessions = self._sessions, []
        for session in sessions:
            try:
                session.close()
            except Exception:
                log.debug("Failed to close an OKX HTTP session", exc_info=True)

    def sync_server_time(self) -> None:
        """Synchronize signed-request timestamps against OKX server time."""
        data = self.request("GET", "/api/v5/public/time")
        if not data or not data[0].get("ts"):
            raise OKXError("OKX не вернул серверное время")
        server_ms = int(data[0]["ts"])
        local_ms = int(time.time() * 1000)
        self.server_time_offset_ms = server_ms - local_ms
        self.last_time_sync = time.monotonic()
        log.info("OKX server clock synchronized; offset=%d ms", self.server_time_offset_ms)

    def _timestamp(self) -> str:
        now = time.time() + self.server_time_offset_ms / 1000
        return datetime.fromtimestamp(now, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    def _headers(self, method: str, request_path: str, body_text: str = "",
                 mode_override: Optional[str] = None) -> dict[str, str]:
        # Refresh the clock periodically; stale local clocks can trigger OKX 50102.
        if time.monotonic() - self.last_time_sync > 300:
            with self._time_sync_lock:
                if time.monotonic() - self.last_time_sync > 300:
                    try:
                        self.sync_server_time()
                    except Exception as exc:
                        # Keep the last known offset. If never synchronized, fail closed.
                        if self.last_time_sync == 0:
                            raise OKXError(f"Не удалось синхронизировать время OKX: {exc}") from exc
                        log.warning("Could not refresh OKX server time; using last offset: %s", exc)
        timestamp = self._timestamp()
        prehash = f"{timestamp}{method.upper()}{request_path}{body_text}"
        mode = str(mode_override or current_trade_mode()).upper()
        api_key, api_secret, passphrase = credentials_for_mode(mode)
        if not api_key or not api_secret or not passphrase:
            raise OKXError(f"Не настроены API-ключи OKX для режима {mode}")
        digest = hmac.new(
            api_secret.encode("utf-8"), prehash.encode("utf-8"), hashlib.sha256
        ).digest()
        headers = {
            "OK-ACCESS-KEY": api_key,
            "OK-ACCESS-SIGN": base64.b64encode(digest).decode("ascii"),
            "OK-ACCESS-TIMESTAMP": timestamp,
            "OK-ACCESS-PASSPHRASE": passphrase,
            "Content-Type": "application/json",
        }
        if mode == "DEMO":
            headers["x-simulated-trading"] = "1"
        return headers

    def request(self, method: str, path: str, params: Optional[dict[str, Any]] = None,
                payload: Optional[Any] = None, private: bool = False,
                mode_override: Optional[str] = None) -> list[dict[str, Any]]:
        """Issue an OKX request. Only GET is retried; order POSTs are never replayed."""
        method = method.upper()
        query = urlencode([(k, v) for k, v in (params or {}).items() if v is not None])
        request_path = path + (f"?{query}" if query else "")
        body_text = json.dumps(payload, separators=(",", ":"), ensure_ascii=False) if payload is not None else ""
        url = self.base_url + request_path
        # Retrying an order/cancel POST after a timeout can duplicate or obscure
        # an exchange-side action. GET is safe to retry; POST is deliberately once-only.
        max_attempts = 3 if method == "GET" else 1
        last_error: Optional[Exception] = None
        for attempt in range(max_attempts):
            headers = self._headers(method, request_path, body_text, mode_override) if private else {}
            try:
                session = self._thread_session()
                response = session.request(
                    method, url, params=None,
                    data=body_text if body_text else None,
                    headers=headers,
                    timeout=(min(5, int(cfg.HTTP_TIMEOUT_SECONDS)), int(cfg.HTTP_TIMEOUT_SECONDS)),
                )
            except requests.RequestException as exc:
                last_error = exc
                if attempt + 1 < max_attempts:
                    time.sleep(0.25 * (2 ** attempt))
                    continue
                raise OKXError(f"Сетевая ошибка OKX: {exc}") from exc

            if response.status_code >= 400:
                message = f"HTTP {response.status_code}: {response.text[:500]}"
                transient = response.status_code in (408, 425, 429, 500, 502, 503, 504)
                if transient and attempt + 1 < max_attempts:
                    retry_after = response.headers.get("Retry-After", "")
                    try:
                        delay = min(2.0, max(0.2, float(retry_after))) if retry_after else 0.25 * (2 ** attempt)
                    except ValueError:
                        delay = 0.25 * (2 ** attempt)
                    time.sleep(delay)
                    continue
                if method == "POST" and path in ("/api/v5/trade/order", "/api/v5/trade/batch-orders") and 400 <= response.status_code < 500 and response.status_code not in (408, 425, 429):
                    raise OrderRejected(message)
                raise OKXError(message)
            try:
                result = response.json()
            except ValueError as exc:
                # Malformed response after a POST is ambiguous; never replay it.
                raise OKXError(f"OKX вернул не JSON: {response.text[:300]}") from exc
            if not isinstance(result, dict) or "code" not in result:
                raise OKXError("OKX response has an invalid/missing top-level code")
            code = str(result.get("code", ""))
            if code != "0":
                message = f"OKX code={code}: {result.get('msg', '')}"
                if method == "GET" and code in ("50011", "50040") and attempt + 1 < max_attempts:
                    time.sleep(0.25 * (2 ** attempt))
                    continue
                if method == "POST" and path in ("/api/v5/trade/order", "/api/v5/trade/batch-orders"):
                    # A 500xx server/system code is treated as ambiguous: do
                    # not release the durable intent or assume that no order
                    # reached OKX. 51xxx validation/business errors are explicit
                    # rejections and may be treated as terminal.
                    if code.startswith("500"):
                        raise OKXError(message)
                    raise OrderRejected(message)
                raise OKXError(message)
            data = result.get("data", [])
            if not isinstance(data, list):
                raise OKXError("Неожиданный формат data от OKX")
            return data
        raise OKXError(f"OKX request failed: {last_error or 'unknown error'}")

    def public_series(self) -> list[dict[str, Any]]:
        return self.request("GET", "/api/v5/public/event-contract/series")

    def _paged_event_contracts(self, path: str, params: dict[str, Any],
                               identity_field: str) -> list[dict[str, Any]]:
        """Read all available pages (OKX caps each EVENTS response at 100 rows).

        OKX EVENTS pagination is based on expTime, not eventId/instId. The
        endpoints return records newest-first; `after` walks toward older expiry
        times. Identity is tracked separately to retain distinct instruments.
        Repeated cursors or an unexpectedly full final page fail closed.
        """
        rows: list[dict[str, Any]] = []
        seen_rows: set[str] = set()
        seen_cursors: set[str] = set()
        cursor: Optional[str] = None
        page_size = 100
        max_pages = 10
        for page_no in range(max_pages):
            query = dict(params)
            query["limit"] = str(page_size)
            if cursor:
                query["after"] = cursor
            page = self.request("GET", path, query)
            if not isinstance(page, list):
                raise OKXError(f"OKX вернул некорректную страницу {path}")
            for row in page:
                if not isinstance(row, dict):
                    raise OKXError(f"OKX вернул некорректную запись {path}")
                identity = str(row.get(identity_field) or "").strip()
                if not identity:
                    raise OKXError(
                        f"OKX вернул запись без обязательного {identity_field} в {path}; "
                        "выбор рынка остановлен"
                    )
                if identity not in seen_rows:
                    seen_rows.add(identity)
                    rows.append(row)
            if len(page) < page_size:
                return rows
            next_cursor = str(page[-1].get("expTime") or "") if page else ""
            if not next_cursor or next_cursor == cursor or next_cursor in seen_cursors:
                raise OKXError(f"Пагинация OKX {path} не продвигается; выбор рынка остановлен")
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        raise OKXError(f"Превышен лимит страниц OKX для {path}; список рынков может быть неполным")

    def public_events(self, series_id: str, state: str = "live") -> list[dict[str, Any]]:
        return self._paged_event_contracts(
            "/api/v5/public/event-contract/events",
            {"seriesId": series_id, "state": state}, "eventId",
        )

    def public_markets(self, series_id: str, state: str = "live",
                       event_id: Optional[str] = None) -> list[dict[str, Any]]:
        return self._paged_event_contracts(
            "/api/v5/public/event-contract/markets",
            {"seriesId": series_id, "eventId": event_id, "state": state}, "instId",
        )

    def public_market_by_inst_id(self, series_id: str, inst_id: str) -> Optional[dict[str, Any]]:
        """Fetch one exact event market; fallback when eventId/state indexes lag."""
        rows = self.request(
            "GET", "/api/v5/public/event-contract/markets",
            {"seriesId": series_id, "instId": inst_id},
        )
        matches = [row for row in rows if str(row.get("instId", "")) == str(inst_id)]
        if len(matches) > 1:
            raise OKXError(f"OKX вернул несколько записей для инструмента {inst_id}")
        return matches[0] if matches else None

    def public_event_instrument(self, series_id: str, inst_id: str) -> dict[str, Any]:
        data = self.request(
            "GET", "/api/v5/public/instruments",
            {"instType": "EVENTS", "seriesId": series_id, "instId": inst_id},
        )
        if not data:
            raise OKXError(f"OKX не вернул параметры инструмента {inst_id}")
        instrument = data[0]
        if instrument.get("instId") and str(instrument["instId"]) != inst_id:
            raise OKXError(f"OKX вернул параметры другого инструмента: {instrument.get('instId')}")
        return instrument

    def public_event_tick_bands(self) -> list[dict[str, Any]]:
        """Return the current unified EVENTS tick bands, cached briefly.

        OKX's EVENTS instrument tickSz is the minimum tick across price bands;
        it is not sufficient by itself to validate a specific order price.
        """
        now = time.monotonic()
        with self._tick_bands_lock:
            if self._tick_bands_cache and now - self._tick_bands_cache_at < 300:
                return [dict(row) for row in self._tick_bands_cache]
            data = self.request(
                "GET", "/api/v5/public/instrument-tick-bands", {"instType": "EVENTS"}
            )
            if not data or not isinstance(data[0].get("tickBand"), list):
                raise OKXError("OKX не вернул tickBand для EVENTS; торговля остановлена")
            bands = data[0]["tickBand"]
            validated: list[dict[str, Any]] = []
            for band in bands:
                try:
                    min_px = Decimal(str(band["minPx"]))
                    max_px = Decimal(str(band["maxPx"]))
                    tick_sz = Decimal(str(band["tickSz"]))
                except (KeyError, InvalidOperation, TypeError, ValueError) as exc:
                    raise OKXError("OKX вернул некорректный EVENTS tickBand") from exc
                if (not min_px.is_finite() or not max_px.is_finite() or
                        not tick_sz.is_finite() or min_px < 0 or max_px <= min_px or tick_sz <= 0):
                    raise OKXError("OKX вернул недопустимые границы EVENTS tickBand")
                validated.append({"minPx": min_px, "maxPx": max_px, "tickSz": tick_sz})
            if not validated:
                raise OKXError("Список EVENTS tickBand пуст; торговля остановлена")
            validated.sort(key=lambda row: row["minPx"])
            self._tick_bands_cache = validated
            self._tick_bands_cache_at = now
            return [dict(row) for row in validated]

    def place_event_pair(self, orders: list[dict[str, Any]]) -> list[dict[str, Any]]:
        # Do not discard a partial batch response here. The caller inspects every
        # returned row by clOrdId and reconciles each leg independently. A missing
        # or ambiguous acknowledgement is never a reason to cancel the other leg.
        return self.request("POST", "/api/v5/trade/batch-orders",
                            payload=orders, private=True)

    def cancel_event_order(self, inst_id: str, ord_id: Optional[str] = None,
                           cl_ord_id: Optional[str] = None) -> dict[str, Any]:
        payload = {"instId": inst_id}
        if ord_id:
            payload["ordId"] = ord_id
        elif cl_ord_id:
            payload["clOrdId"] = cl_ord_id
        else:
            raise ValueError("Для отмены нужен ordId или clOrdId")
        data = self.request("POST", "/api/v5/trade/cancel-order",
                            payload=payload, private=True)
        if not data:
            raise OKXError("OKX не вернул результат отмены")
        row = data[0]
        cancel_code = str(row.get("sCode", ""))
        if cancel_code != "0":
            raise OKXError(
                f"OKX не подтвердил запрос отмены: sCode={cancel_code or 'missing'} "
                f"{row.get('sMsg', '')}"
            )
        return row

    def order_details(self, inst_id: str, ord_id: Optional[str] = None,
                      cl_ord_id: Optional[str] = None) -> Optional[dict[str, Any]]:
        # OKX accepts an order ID or a client order ID. Send only one identifier.
        params: dict[str, Any] = {"instId": inst_id}
        if ord_id:
            params["ordId"] = ord_id
        elif cl_ord_id:
            params["clOrdId"] = cl_ord_id
        else:
            raise ValueError("Для получения заявки нужен ordId или clOrdId")
        data = self.request("GET", "/api/v5/trade/order", params=params, private=True)
        return data[0] if data else None

    def find_pending_order(self, inst_id: str, ord_id: Optional[str] = None,
                           cl_ord_id: Optional[str] = None) -> Optional[dict[str, Any]]:
        """Search only this instrument's open EVENTS orders after an exact lookup miss."""
        rows = self.event_pending_orders(inst_id)
        for row in rows:
            if str(row.get("instId", "")) != inst_id:
                continue
            if ord_id and str(row.get("ordId", "")) == str(ord_id):
                return row
            if cl_ord_id and str(row.get("clOrdId", "")) == str(cl_ord_id):
                return row
        return None

    def order_history(self, inst_id: str, ord_id: Optional[str] = None,
                      cl_ord_id: Optional[str] = None,
                      mode_override: Optional[str] = None) -> Optional[dict[str, Any]]:
        """Find a completed EVENTS order, paging instead of trusting the newest 100 rows."""
        if not ord_id and not cl_ord_id:
            raise ValueError("Для поиска истории нужен ordId или clOrdId")
        endpoints = ("/api/v5/trade/orders-history", "/api/v5/trade/orders-history-archive")
        for endpoint in endpoints:
            after: Optional[str] = None
            # Bound the recovery work. 10 pages × 100 rows per endpoint is enough
            # for normal recovery; unresolved IDs remain UNKNOWN rather than guessed.
            for _page in range(10):
                query = {"instType": "EVENTS", "instId": inst_id, "limit": "100"}
                if after:
                    query["after"] = after
                data = self.request("GET", endpoint, query, private=True,
                                    mode_override=mode_override)
                for row in data:
                    if ord_id and str(row.get("ordId", "")) == str(ord_id):
                        return row
                    if cl_ord_id and str(row.get("clOrdId", "")) == str(cl_ord_id):
                        return row
                if len(data) < 100:
                    break
                next_after = str(data[-1].get("ordId") or "")
                if not next_after or next_after == after:
                    break
                after = next_after
        return None

    def order_fills_history(self, inst_id: str, ord_id: Optional[str] = None,
                            cl_ord_id: Optional[str] = None,
                            mode_override: Optional[str] = None) -> Optional[dict[str, str]]:
        """Recover cumulative EVENTS fills by exchange or client order ID.

        OKX's fills-history endpoint can be queried by ordId, but it also allows
        an instId-only query and returns clOrdId in each fill. The latter is
        essential when an order acknowledgement was lost before ordId could be
        persisted in SQLite. In that case scan the instrument's recent fill pages
        and accept ONLY an exact clOrdId match; never attribute another order's
        fills to this pair.
        """
        if not inst_id or (not ord_id and not cl_ord_id):
            return None
        after: Optional[str] = None
        seen: set[str] = set()
        total_size = Decimal("0")
        total_cost = Decimal("0")
        matched_ord_id = str(ord_id or "")
        matched_cl_ord_id = str(cl_ord_id or "")
        # If ordId is missing, pages are scoped to one instrument and filtered
        # locally by exact clOrdId. Keep the scan bounded to protect API limits.
        max_pages = 10 if ord_id else 20
        for _page in range(max_pages):
            query = {"instType": "EVENTS", "instId": inst_id, "limit": "100"}
            if ord_id:
                query["ordId"] = str(ord_id)
            if after:
                query["after"] = after
            rows = self.request("GET", "/api/v5/trade/fills-history", query,
                                private=True, mode_override=mode_override)
            for row in rows:
                row_inst = str(row.get("instId") or "")
                row_order = str(row.get("ordId") or "")
                row_client = str(row.get("clOrdId") or "")
                if row_inst != inst_id:
                    continue
                if ord_id:
                    if row_order != str(ord_id):
                        continue
                elif row_client != str(cl_ord_id):
                    continue
                identity = str(row.get("tradeId") or row.get("billId") or "")
                if not identity:
                    identity = "|".join((row_order, row_client,
                                          str(row.get("fillTime") or row.get("ts") or ""),
                                          str(row.get("fillSz") or ""),
                                          str(row.get("fillPx") or "")))
                if identity in seen:
                    continue
                seen.add(identity)
                try:
                    size = Decimal(str(row.get("fillSz") or "0"))
                    price = Decimal(str(row.get("fillPx") or "0"))
                except (InvalidOperation, TypeError, ValueError):
                    raise OKXError("Некорректные fillSz/fillPx в fills-history OKX")
                if (not size.is_finite() or not price.is_finite()
                        or size <= 0 or price <= 0):
                    raise OKXError("Неположительные fillSz/fillPx в fills-history OKX")
                total_size += size
                total_cost += size * price
                if row_order:
                    matched_ord_id = row_order
                if row_client:
                    matched_cl_ord_id = row_client
            if len(rows) < 100:
                break
            next_after = str(rows[-1].get("billId") or "")
            if not next_after or next_after == after:
                break
            after = next_after
        if total_size <= 0:
            return None
        return {"ordId": matched_ord_id, "clOrdId": matched_cl_ord_id,
                "accFillSz": format(total_size, "f"),
                "avgPx": format(total_cost / total_size, "f")}

    def event_positions(self, inst_id: Optional[str] = None) -> list[dict[str, Any]]:
        params = {"instType": "EVENTS", "instId": inst_id}
        return self.request(
            "GET", "/api/v5/account/positions", params, private=True
        )

    def event_pending_orders(self, inst_id: Optional[str] = None) -> list[dict[str, Any]]:
        params = {"instType": "EVENTS", "instId": inst_id}
        return self.request(
            "GET", "/api/v5/trade/orders-pending", params, private=True
        )

    def event_instrument_is_flat(self, inst_id: str) -> bool:
        """Confirm flatness using account-wide EVENTS snapshots filtered by exact instId.

        Some OKX gateways return incomplete/empty data for an expired instId filter.
        Querying the full EVENTS position and pending-order lists avoids treating
        that filtered response as proof that an expired contract has no exposure.
        Any malformed row or failed endpoint keeps the result fail-closed.
        """
        if not inst_id:
            return False
        try:
            positions = self.event_positions()
            pending = self.event_pending_orders()
        except Exception as exc:
            log.warning("Account-wide EVENTS flat check failed for %s: %s", inst_id, exc)
            return False

        for position in positions:
            if not isinstance(position, dict):
                return False
            row_inst_id = str(position.get("instId", ""))
            if not row_inst_id:
                # Do not silently ignore an unidentifiable account position.
                return False
            if row_inst_id != inst_id:
                continue
            raw_position = position.get("pos")
            if raw_position in (None, ""):
                return False
            try:
                qty = Decimal(str(raw_position))
                if not qty.is_finite() or abs(qty) > Decimal("0.00000001"):
                    return False
            except (InvalidOperation, TypeError, ValueError):
                return False

        for order in pending:
            if not isinstance(order, dict):
                return False
            row_inst_id = str(order.get("instId", ""))
            if not row_inst_id:
                # An unidentified pending order makes account-wide reconciliation ambiguous.
                return False
            if row_inst_id == inst_id:
                return False
        return True

    def validate_mode_and_check_exposure(self, mode: str) -> bool:
        """Authenticate against the selected account and report existing EVENTS exposure."""
        mode = str(mode).upper()
        if mode not in ("DEMO", "REAL"):
            raise ValueError("Недопустимый режим OKX")
        # Account config is a signed private endpoint: this validates key, secret,
        # passphrase, permissions and the selected API environment before saving mode.
        self.request("GET", "/api/v5/account/config", private=True, mode_override=mode)
        positions = self.request(
            "GET", "/api/v5/account/positions", {"instType": "EVENTS"},
            private=True, mode_override=mode,
        )
        pending = self.request(
            "GET", "/api/v5/trade/orders-pending", {"instType": "EVENTS"},
            private=True, mode_override=mode,
        )
        for pos in positions:
            if not isinstance(pos, dict) or not pos.get("instId") or pos.get("pos") in (None, ""):
                # Incomplete position rows are not proof that the account is flat.
                return True
            try:
                quantity = Decimal(str(pos["pos"]))
                if not quantity.is_finite() or abs(quantity) > Decimal("0.00000001"):
                    return True
            except (InvalidOperation, TypeError, ValueError):
                return True
        return bool(pending)


okx = OKXClient()
if not cfg.TELEGRAM_BOT_TOKEN or ":" not in cfg.TELEGRAM_BOT_TOKEN:
    raise RuntimeError(
        "TELEGRAM_BOT_TOKEN отсутствует или имеет неверный формат. "
        "Добавь токен бота в Railway → Variables."
    )
bot = telebot.TeleBot(cfg.TELEGRAM_BOT_TOKEN, parse_mode="HTML", threaded=True)

# Single-use, expiring mode confirmations prevent stale Telegram messages from
# switching the account to REAL long after the administrator requested it.
PENDING_MODE_CONFIRMATIONS: dict[int, tuple[str, float]] = {}
MODE_CONFIRMATION_TTL_SECONDS = 90
MODE_CONFIRMATION_LOCK = threading.Lock()


# ---------------------------------------------------------------------------
# Telegram UI
# ---------------------------------------------------------------------------
def is_admin(user_id: int) -> bool:
    return int(user_id) == int(cfg.TELEGRAM_ADMIN_ID)


def has_unknown_audit_trade_mode() -> bool:
    """Prevent account switching while an old audit row cannot identify its source account."""
    with db_session() as conn:
        row = conn.execute(
            """SELECT 1 FROM trade_pairs
               WHERE state='CLOSED_PENDING_AUDIT' AND trade_mode NOT IN ('DEMO','REAL')
               UNION ALL
               SELECT 1 FROM trades
               WHERE state='CLOSED_PENDING_AUDIT' AND trade_mode NOT IN ('DEMO','REAL')
               LIMIT 1"""
        ).fetchone()
    return row is not None


def settings_snapshot() -> dict[str, str]:
    # Read the selected period, both run switches and both setting sets in one
    # SQLite statement so Telegram never displays a mixed snapshot mid-update.
    keys = (
        "selected_duration_min", "run_5", "run_15",
        "amount_usdt_5", "order_price_usdt_5",
        "amount_usdt_15", "order_price_usdt_15",
    )
    marks = ",".join("?" for _ in keys)
    with db_session() as conn:
        rows = conn.execute(
            f"SELECT key,value FROM settings WHERE key IN ({marks})", keys
        ).fetchall()
    values = {str(row["key"]): str(row["value"]) for row in rows}
    missing = [key for key in keys if key not in values]
    if missing:
        raise RuntimeError("В SQLite отсутствуют настройки: " + ", ".join(missing))
    duration = values["selected_duration_min"]
    if duration not in ("5", "15"):
        raise RuntimeError(f"В SQLite сохранён неизвестный период: {duration!r}")
    return {
        "running": "1" if values["run_5"] == "1" or values["run_15"] == "1" else "0",
        "run_5": values["run_5"],
        "run_15": values["run_15"],
        "duration_min": duration,
        "amount_usdt": values[f"amount_usdt_{duration}"],
        "order_price_usdt": values[f"order_price_usdt_{duration}"],
    }


def main_reply_keyboard() -> types.ReplyKeyboardMarkup:
    """Полная постоянная клавиатура управления внизу чата Telegram."""
    s = settings_snapshot()
    selected = s["duration_min"]
    mode = current_trade_mode()
    markup = types.ReplyKeyboardMarkup(
        row_width=2, resize_keyboard=True, one_time_keyboard=False,
        is_persistent=True, input_field_placeholder="Выбери действие",
    )
    markup.row(types.KeyboardButton("📊 Учёт 5 минут"), types.KeyboardButton("📊 Учёт 15 минут"))
    markup.row(types.KeyboardButton("📚 Общий учёт"))
    markup.row(
        types.KeyboardButton("📅 5м · сутки"),
        types.KeyboardButton("📅 5м · неделя"),
        types.KeyboardButton("🗓 5м · месяц"),
    )
    markup.row(
        types.KeyboardButton("📅 15м · сутки"),
        types.KeyboardButton("📅 15м · неделя"),
        types.KeyboardButton("🗓 15м · месяц"),
    )
    markup.row(
        types.KeyboardButton(("✅ " if selected == "5" else "") + "Период 5 минут"),
        types.KeyboardButton(("✅ " if selected == "15" else "") + "Период 15 минут"),
    )
    markup.row(types.KeyboardButton(f"🔁 Режим DEMO/REAL · сейчас {mode}"))
    markup.row(types.KeyboardButton("💵 Сумма сделки"), types.KeyboardButton("💲 Цена ордера"))
    markup.row(
        types.KeyboardButton("🟢 Выключить 5м" if s["run_5"] == "1" else "▶️ Включить 5м"),
        types.KeyboardButton("🟢 Выключить 15м" if s["run_15"] == "1" else "▶️ Включить 15м"),
    )
    markup.row(types.KeyboardButton("⏹ Выключить оба периода"))
    markup.row(types.KeyboardButton("🔄 Обновить статус"))
    return markup


def accounting_reply_keyboard() -> types.ReplyKeyboardMarkup:
    """Compatibility alias: accounting messages keep the full control keyboard."""
    return main_reply_keyboard()


def send_accounting_keyboard(chat_id: int) -> None:
    bot.send_message(
        chat_id, "⌨️ Кнопки учёта доступны на нижней клавиатуре чата.",
        reply_markup=accounting_reply_keyboard(),
    )


def main_keyboard() -> types.InlineKeyboardMarkup:
    s = settings_snapshot()
    markup = types.InlineKeyboardMarkup(row_width=2)
    # Put accounting controls first so they are immediately visible in Telegram.
    markup.row(
        types.InlineKeyboardButton("📊 Учёт 5 минут", callback_data="history:5"),
        types.InlineKeyboardButton("📊 Учёт 15 минут", callback_data="history:15"),
    )
    markup.row(types.InlineKeyboardButton("📚 Общий учёт", callback_data="history:all"))
    selected = s["duration_min"]
    markup.row(
        types.InlineKeyboardButton(("✅ " if selected == "5" else "") + "5 минут", callback_data="duration:5"),
        types.InlineKeyboardButton(("✅ " if selected == "15" else "") + "15 минут", callback_data="duration:15"),
    )
    mode = current_trade_mode()
    markup.row(types.InlineKeyboardButton(
        f"🔁 Режим: {mode} (нажми для смены)", callback_data="mode:request"
    ))
    markup.row(types.InlineKeyboardButton("💵 Сумма сделки", callback_data="amount"))
    markup.row(types.InlineKeyboardButton("💲 Цена ордера", callback_data="order_price"))
    markup.row(
        types.InlineKeyboardButton(("🟢 Выключить 5м" if s["run_5"] == "1" else "▶️ Включить 5м"), callback_data="toggle:5"),
        types.InlineKeyboardButton(("🟢 Выключить 15м" if s["run_15"] == "1" else "▶️ Включить 15м"), callback_data="toggle:15"),
    )
    markup.row(types.InlineKeyboardButton("⏹ Выключить оба периода", callback_data="stop"))
    markup.row(types.InlineKeyboardButton("🔄 Обновить статус", callback_data="status"))
    return markup


def status_text() -> str:
    s = settings_snapshot()
    active = active_trade()
    pairs = active_pairs()
    direction = "Обе стороны (UP + DOWN)"
    run = f"5м: {'🟢' if s['run_5'] == '1' else '⏸'} · 15м: {'🟢' if s['run_15'] == '1' else '⏸'}"
    lines = [
        "<b>OKX BTC Event Contracts</b>",
        f"Режим OKX: <b>{mode_label()}</b>",
        f"Состояние: {run}",
        f"Направление: <b>{html.escape(direction)}</b>",
        f"Период для редактирования настроек: <b>{html.escape(s['duration_min'])} минут</b>",
        f"Интервал поиска нового периода: <b>{MARKET_SCAN_INTERVAL_SECONDS} сек.</b>",
        f"Сумма на каждую сторону: <b>{html.escape(str(s['amount_usdt']))} USDT</b>",
        f"Цена каждой заявки: <b>{html.escape(str(s['order_price_usdt']))} USDT</b>",
        f"Настройки 5м: <b>{html.escape(get_setting('amount_usdt_5'))} USDT</b> / цена <b>{html.escape(get_setting('order_price_usdt_5'))} USDT</b>",
        f"Настройки 15м: <b>{html.escape(get_setting('amount_usdt_15'))} USDT</b> / цена <b>{html.escape(get_setting('order_price_usdt_15'))} USDT</b>",
    ]
    if pairs:
        for pair in pairs:
            pair_duration = int(pair.get("duration_min") or 0)
            lines += [
                "", f"<b>Активная пара {pair_duration}м · #{pair['id']}</b>",
                f"Состояние: <code>{html.escape(str(pair['state']))}</code>",
                f"Рынок: <code>{html.escape(str(pair['inst_id']))}</code>",
            ]
            for order in pair_orders(int(pair["id"])):
                lines.append(
                    f"{str(order['direction']).upper()}: <code>{html.escape(str(order['state']))}</code> · "
                    f"ID: <code>{html.escape(str(order['ord_id'] or order['cl_ord_id']))}</code> · "
                    f"исполнено: <b>{html.escape(str(order['acc_fill_sz']))}</b>"
                )
                if order.get("last_error"):
                    lines.append(f"Ошибка: {html.escape(str(order['last_error'])[:180])}")
            if pair.get("last_error"):
                lines.append(f"Ошибка пары: {html.escape(str(pair['last_error'])[:250])}")
    if active:
        lines += [
            "", "<b>Старая сделка (до обновления)</b>",
            f"Период: <b>{html.escape(str(active.get('duration_min', '?')))} минут</b>",
            f"Состояние: <code>{html.escape(str(active['state']))}</code>",
            f"Рынок: <code>{html.escape(str(active['inst_id']))}</code>",
            f"Заявка: <code>{html.escape(str(active['ord_id'] or active['cl_ord_id']))}</code>",
        ]
    if not pairs and not active:
        lines += ["", "Активной сделки/пары в базе нет."]
    with db_session() as conn:
        pending_pairs = conn.execute(
            "SELECT COUNT(*) FROM trade_pairs WHERE state='CLOSED_PENDING_RESULT'"
        ).fetchone()[0]
        pending_legacy = conn.execute(
            "SELECT COUNT(*) FROM trades WHERE state='CLOSED_PENDING_RESULT'"
        ).fetchone()[0]
        audit_pairs = conn.execute(
            "SELECT COUNT(*) FROM trade_pairs WHERE state='CLOSED_PENDING_AUDIT'"
        ).fetchone()[0]
        audit_legacy = conn.execute(
            "SELECT COUNT(*) FROM trades WHERE state='CLOSED_PENDING_AUDIT'"
        ).fetchone()[0]
    pending_total = int(pending_pairs or 0) + int(pending_legacy or 0)
    audit_total = int(audit_pairs or 0) + int(audit_legacy or 0)
    if audit_total:
        lines += [
            "",
            f"ОКХ подтвердил закрытие, сверяется история заявок: <b>{audit_total}</b>",
            "Эти контракты не блокируют новые входы; сделки попадут в статистику после восстановления истории исполнений.",
        ]
    if pending_total:
        lines += [
            "",
            f"Закрыто на OKX, ожидает публикации результата: <b>{pending_total}</b>",
            "Эти сделки уже не блокируют новые входы; статистика обновится после результата YES/NO.",
        ]
    lines += ["", "Новый вход отправляется сразу после подтверждения OKX, что позиция и заявки по предыдущему контракту закрыты."]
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
    bot.send_message(message.chat.id, status_text(), reply_markup=main_reply_keyboard())


@bot.message_handler(commands=["status"])
def handle_status(message: types.Message) -> None:
    if not is_admin(message.from_user.id):
        return
    bot.send_message(message.chat.id, status_text(), reply_markup=main_reply_keyboard())


@bot.message_handler(commands=["history", "closed"])
def handle_history(message: types.Message) -> None:
    if not is_admin(message.from_user.id):
        return
    bot.send_message(message.chat.id, closed_history_text(), reply_markup=accounting_reply_keyboard())


@bot.message_handler(func=lambda message: (message.text or "").strip() in {
    "📊 Учёт 5 минут", "📊 Учёт 15 минут", "📚 Общий учёт",
    "📅 5м · сутки", "📅 5м · неделя", "🗓 5м · месяц",
    "📅 15м · сутки", "📅 15м · неделя", "🗓 15м · месяц",
    "Период 5 минут", "✅ Период 5 минут", "Период 15 минут", "✅ Период 15 минут",
    "🔁 Режим DEMO/REAL · сейчас DEMO", "🔁 Режим DEMO/REAL · сейчас REAL",
    "💵 Сумма сделки", "💲 Цена ордера", "▶️ Включить 5м", "🟢 Выключить 5м",
    "▶️ Включить 15м", "🟢 Выключить 15м", "⏹ Выключить оба периода", "🔄 Обновить статус",
})
def handle_main_keyboard(message: types.Message) -> None:
    if not is_admin(message.from_user.id):
        return
    label = (message.text or "").strip()
    chat_id = message.chat.id
    try:
        if label == "📊 Учёт 5 минут":
            bot.send_message(chat_id, closed_history_text(5), reply_markup=main_reply_keyboard())
        elif label == "📊 Учёт 15 минут":
            bot.send_message(chat_id, closed_history_text(15), reply_markup=main_reply_keyboard())
        elif label == "📚 Общий учёт":
            bot.send_message(chat_id, closed_history_text(), reply_markup=main_reply_keyboard())
        elif label in ("📅 5м · сутки", "📅 5м · неделя", "🗓 5м · месяц",
                       "📅 15м · сутки", "📅 15м · неделя", "🗓 15м · месяц"):
            # Check 15m first: the substring "5м" is also present in "15м".
            duration = 15 if "15м" in label else 5
            period_days = 1 if "сутки" in label else (7 if "неделя" in label else 30)
            bot.send_message(
                chat_id,
                closed_history_text(duration_min=duration, period_days=period_days),
                reply_markup=main_reply_keyboard(),
            )
        elif label in ("Период 5 минут", "✅ Период 5 минут", "Период 15 минут", "✅ Период 15 минут"):
            duration = 15 if "15 минут" in label else 5
            set_setting("selected_duration_min", str(duration))
            bot.send_message(chat_id, f"✅ Выбран период {duration} минут. Сумма и цена настраиваются отдельно.", reply_markup=main_reply_keyboard())
        elif label.startswith("🔁 Режим DEMO/REAL"):
            if any_period_running():
                raise RuntimeError("Сначала останови оба периода")
            target = "REAL" if current_trade_mode() == "DEMO" else "DEMO"
            token = uuid.uuid4().hex[:8]
            with MODE_CONFIRMATION_LOCK:
                PENDING_MODE_CONFIRMATIONS[int(message.from_user.id)] = (token, time.monotonic())
            confirm = types.InlineKeyboardMarkup(row_width=2)
            confirm.row(
                types.InlineKeyboardButton(f"Подтвердить {target}", callback_data=f"mode:confirm:{target}:{token}"),
                types.InlineKeyboardButton("Отмена", callback_data=f"mode:cancel:{token}"),
            )
            bot.send_message(chat_id, f"⚠️ Переключение OKX на {target}. Бот должен быть остановлен; перед сменой режима будут проверены позиции и заявки. Подтверди действие:", reply_markup=confirm)
        elif label == "💵 Сумма сделки":
            duration = int(settings_snapshot()["duration_min"])
            prompt = bot.send_message(chat_id, f"Введи сумму на каждую сторону для {duration}-минутных контрактов ({cfg.MIN_AMOUNT_USDT}–{cfg.MAX_AMOUNT_USDT} USDT):", reply_markup=main_reply_keyboard())
            bot.register_next_step_handler(prompt, handle_amount_input, duration)
        elif label == "💲 Цена ордера":
            duration = int(settings_snapshot()["duration_min"])
            prompt = bot.send_message(chat_id, f"Введи цену одной заявки UP и DOWN для {duration}-минутных контрактов от 0.001 до 1 USDT, до 6 знаков:", reply_markup=main_reply_keyboard())
            bot.register_next_step_handler(prompt, handle_order_price_input, duration)
        elif label in ("▶️ Включить 5м", "🟢 Выключить 5м", "▶️ Включить 15м", "🟢 Выключить 15м"):
            duration = 15 if "15м" in label else 5
            turning_on = label.startswith("▶️")
            if turning_on:
                if not config_bool("EVENT_CONTRACTS_OPEN_CLOSE_MODE_CONFIRMED", False):
                    raise RuntimeError("Запуск заблокирован: проверь Open/Close Mode в OKX и EVENT_CONTRACTS_OPEN_CLOSE_MODE_CONFIRMED=true в Railway Variables.")
                if active_trade(duration):
                    raise RuntimeError(f"Есть незавершённая старая сделка {duration}м")
                if has_global_double_exposure():
                    raise RuntimeError("Обнаружено двойное исполнение. Новые входы заблокированы до ручной сверки.")
                if account_has_other_event_exposure(current_trade_mode()):
                    raise RuntimeError("В аккаунте есть внешняя позиция или заявка EVENTS. Проверь OKX.")
            key = f"run_{duration}"
            with CONTROL_LOCK:
                with ENTRY_CONDITION:
                    if (get_setting(key) == "1") == turning_on:
                        raise RuntimeError("Состояние периода уже изменилось. Обнови клавиатуру.")
                    set_timeframe_running(duration, turning_on)
                    drained = True if turning_on else wait_for_entry_posts_locked(duration, ENTRY_DRAIN_TIMEOUT_SECONDS)
            msg = f"Период {duration}м {'включён' if turning_on else 'выключен'}."
            if not turning_on and not drained:
                msg += " Уже начатый запрос ещё выполняется; новые входы запрещены, состояние будет сверено автоматически."
            bot.send_message(chat_id, msg, reply_markup=main_reply_keyboard())
        elif label == "⏹ Выключить оба периода":
            with CONTROL_LOCK:
                with ENTRY_CONDITION:
                    stop_all_timeframes()
                    drained = wait_for_entry_posts_locked(None, ENTRY_DRAIN_TIMEOUT_SECONDS)
            bot.send_message(chat_id, "Оба периода выключены." if drained else "Оба периода выключены; уже начатые запросы будут сверены автоматически.", reply_markup=main_reply_keyboard())
        elif label == "🔄 Обновить статус":
            bot.send_message(chat_id, status_text(), reply_markup=main_reply_keyboard())
    except Exception as exc:
        log.exception("Main reply keyboard action failed")
        bot.send_message(chat_id, f"❌ {html.escape(str(exc)[:400])}", reply_markup=main_reply_keyboard())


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
            if any_period_running():
                bot.answer_callback_query(call.id, "Сначала останови бота")
                return
            set_setting("direction", direction)
            bot.answer_callback_query(call.id, "Направление сохранено")
        elif data.startswith("duration:"):
            duration = int(data.split(":", 1)[1])
            if duration not in (5, 15):
                raise ValueError("Доступны только контракты на 5 или 15 минут")
            set_setting("selected_duration_min", str(duration))
            bot.answer_callback_query(call.id, f"Выбран период {duration} минут. Сумма и цена отдельные.")
        elif data == "mode:request":
            if any_period_running():
                bot.answer_callback_query(call.id, "Сначала останови бота")
                return
            target = "REAL" if current_trade_mode() == "DEMO" else "DEMO"
            token = uuid.uuid4().hex[:8]
            with MODE_CONFIRMATION_LOCK:
                PENDING_MODE_CONFIRMATIONS[int(call.from_user.id)] = (token, time.monotonic())
            confirm = types.InlineKeyboardMarkup(row_width=2)
            confirm.row(
                types.InlineKeyboardButton(
                    f"Подтвердить {target}", callback_data=f"mode:confirm:{target}:{token}"
                ),
                types.InlineKeyboardButton("Отмена", callback_data=f"mode:cancel:{token}"),
            )
            bot.answer_callback_query(call.id)
            warning = (
                "⚠️ REAL использует реальные средства. Переключение само по себе торговлю не запускает."
                if target == "REAL" else
                "Переключение на DEMO само по себе торговлю не запускает."
            )
            bot.send_message(
                call.message.chat.id,
                f"⚠️ <b>Переключение OKX на {target}</b>\n"
                "Бот должен быть остановлен. Перед сменой режима проверятся API-доступ, "
                "открытые позиции и активные заявки обоих аккаунтов.\n"
                f"{warning}\nПодтверждение действует 90 секунд.",
                reply_markup=confirm,
            )
            return
        elif data.startswith("mode:confirm:"):
            parts = data.split(":")
            if len(parts) != 4:
                raise RuntimeError("Подтверждение устарело. Нажми кнопку смены режима ещё раз.")
            target, token = parts[2].upper(), parts[3]
            if target not in ("DEMO", "REAL"):
                raise ValueError("Недопустимый режим")
            with MODE_CONFIRMATION_LOCK:
                pending = PENDING_MODE_CONFIRMATIONS.get(int(call.from_user.id))
                if (not pending or pending[0] != token
                        or time.monotonic() - pending[1] > MODE_CONFIRMATION_TTL_SECONDS):
                    PENDING_MODE_CONFIRMATIONS.pop(int(call.from_user.id), None)
                    raise RuntimeError("Подтверждение устарело или уже использовано. Запроси смену режима заново.")
                PENDING_MODE_CONFIRMATIONS.pop(int(call.from_user.id), None)
            with CONTROL_LOCK:
                with ENTRY_LOCK:
                    if any_period_running():
                        raise RuntimeError("Сначала останови бота")
                    if active_pair() or active_trade():
                        raise RuntimeError("Есть незавершённая пара/сделка. Сначала дождись её завершения и сверки.")
                    if has_unknown_audit_trade_mode():
                        raise RuntimeError(
                            "Есть закрытая заявка старой версии без сохранённого DEMO/REAL режима. "
                            "Сначала дождись восстановления её истории; смена аккаунта пока запрещена."
                        )
                    current = current_trade_mode()
                    if target == current:
                        raise RuntimeError(f"Бот уже работает в режиме {target}")
                    if account_has_other_event_exposure(current):
                        raise RuntimeError("В текущем аккаунте есть позиции или заявки EVENTS. Смена режима запрещена.")
                    if account_has_other_event_exposure(target):
                        raise RuntimeError(f"В аккаунте {target} уже есть позиции или активные заявки EVENTS. Смена режима запрещена.")
                    set_setting("trade_mode", target)
            bot.answer_callback_query(call.id, f"Режим {target} включён")
        elif data.startswith("mode:cancel:"):
            token = data.rsplit(":", 1)[1]
            with MODE_CONFIRMATION_LOCK:
                pending = PENDING_MODE_CONFIRMATIONS.get(int(call.from_user.id))
                if pending and pending[0] == token:
                    PENDING_MODE_CONFIRMATIONS.pop(int(call.from_user.id), None)
            bot.answer_callback_query(call.id, "Переключение отменено")
        elif data == "mode:cancel":
            with MODE_CONFIRMATION_LOCK:
                PENDING_MODE_CONFIRMATIONS.pop(int(call.from_user.id), None)
            bot.answer_callback_query(call.id, "Переключение отменено")
        elif data == "order_price":
            bot.answer_callback_query(call.id)
            duration = int(settings_snapshot()["duration_min"])
            prompt = bot.send_message(
                call.message.chat.id,
                f"Введи цену одной заявки UP и DOWN для <b>{duration}-минутных контрактов</b> "
                "от <b>0.001</b> до <b>1</b> USDT.\n"
                "Точность до 6 знаков, например <code>0.037</code>.",
            )
            bot.register_next_step_handler(prompt, handle_order_price_input, duration)
            return
        elif data == "amount":
            bot.answer_callback_query(call.id)
            duration = int(settings_snapshot()["duration_min"])
            prompt = bot.send_message(
                call.message.chat.id,
                f"Введи сумму на каждую сторону для <b>{duration}-минутных контрактов</b> "
                f"от {cfg.MIN_AMOUNT_USDT} до {cfg.MAX_AMOUNT_USDT} USDT.\n"
                "Например: <code>1.5</code>",
            )
            bot.register_next_step_handler(prompt, handle_amount_input, duration)
            return
        elif data.startswith("toggle:"):
            duration = int(data.split(":", 1)[1])
            if duration not in (5, 15):
                raise ValueError("Период должен быть 5 или 15 минут")
            # Both periods can run independently. A tracked pair is reconciled
            # even after its period is switched off; the switch only blocks new entries.
            key = f"run_{duration}"
            with CONTROL_LOCK:
                with ENTRY_LOCK:
                    turning_on = get_setting(key) != "1"
                if turning_on:
                    if not config_bool("EVENT_CONTRACTS_OPEN_CLOSE_MODE_CONFIRMED", False):
                        raise RuntimeError(
                            "Запуск заблокирован: проверь Open/Close Mode в OKX и установи "
                            "EVENT_CONTRACTS_OPEN_CLOSE_MODE_CONFIRMED=true в Railway Variables."
                        )
                    # Do network exposure checks outside ENTRY_LOCK. The other
                    # timeframe remains free to register and submit its own pair.
                    if active_trade(duration):
                        raise RuntimeError(f"Есть незавершённая старая сделка {duration}м. Сначала дождись её сверки.")
                    if has_global_double_exposure():
                        raise RuntimeError("Обнаружено двойное исполнение. Новые входы заблокированы до ручной сверки.")
                    if account_has_other_event_exposure(current_trade_mode()):
                        raise RuntimeError("В аккаунте есть внешняя позиция или заявка EVENTS. Проверь OKX.")
                with ENTRY_CONDITION:
                    # CONTROL_LOCK prevents a second start/stop callback racing this
                    # state transition. The generation affects this period only.
                    if (get_setting(key) == "1") == turning_on:
                        raise RuntimeError("Состояние периода изменилось. Обнови меню и повтори действие.")
                    set_timeframe_running(duration, turning_on)
                    drained = True if turning_on else wait_for_entry_posts_locked(
                        duration, ENTRY_DRAIN_TIMEOUT_SECONDS
                    )
            if turning_on:
                callback_text = f"Период {duration}м включён"
            elif drained:
                callback_text = f"Период {duration}м выключен. Начатые заявки подтверждены/сверены."
            else:
                callback_text = (
                    f"Период {duration}м выключен. Один уже начатый запрос ещё выполняется; "
                    "новые входы запрещены, состояние будет сверено автоматически."
                )
            bot.answer_callback_query(call.id, callback_text)
        elif data == "stop":
            with CONTROL_LOCK:
                with ENTRY_CONDITION:
                    stop_all_timeframes()
                    drained = wait_for_entry_posts_locked(None, ENTRY_DRAIN_TIMEOUT_SECONDS)
            if drained:
                stop_text = "Оба периода выключены. Начатые запросы отправки завершились; текущие заявки продолжают сопровождаться."
            else:
                stop_text = (
                    "Оба периода выключены. Один или несколько уже начатых запросов ещё выполняются; "
                    "новые входы запрещены, все неопределённые заявки останутся на сверке."
                )
            bot.answer_callback_query(call.id, stop_text)
        elif data == "history" or data.startswith("history:"):
            bot.answer_callback_query(call.id)
            if data == "history:5":
                report = closed_history_text(5)
            elif data == "history:15":
                report = closed_history_text(15)
            else:
                report = closed_history_text()
            bot.send_message(call.message.chat.id, report, reply_markup=accounting_reply_keyboard())
            bot.send_message(call.message.chat.id, "🎛 Панель управления:", reply_markup=main_keyboard())
            return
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
        bot.send_message(call.message.chat.id, f"Ошибка: {html.escape(str(exc)[:300])}")


def handle_order_price_input(message: types.Message, duration: int = 15) -> None:
    if not is_admin(message.from_user.id):
        return
    try:
        raw_price = (message.text or "").strip().replace(",", ".")
        if not raw_price or len(raw_price) > 32:
            raise InvalidOperation
        price = Decimal(raw_price)
        if not price.is_finite():
            raise InvalidOperation
        if price < Decimal("0.001") or price > Decimal("1"):
            raise ValueError("Цена должна быть от 0.001 до 1 USDT.")
        # Six decimal places are supported by this UI; the exact instrument tick
        # is validated immediately before order submission, without silent rounding.
        if price.as_tuple().exponent < -6:
            raise ValueError("Максимальная точность цены — 6 знаков после точки.")
        if duration not in (5, 15):
            raise ValueError("Некорректный период для сохранения цены")
        with ENTRY_LOCK:
            update_timeframe_setting(
                duration, f"order_price_usdt_{duration}", format(price.normalize(), "f")
            )
        bot.send_message(
            message.chat.id,
            f"✅ Цена новых заявок на <b>{duration} минут</b> сохранена: "
            f"<b>{format(price.normalize(), 'f')} USDT</b>. "
            "Уже выставленные заявки не изменяются.",
            reply_markup=main_keyboard(),
        )
    except (InvalidOperation, ValueError) as exc:
        bot.send_message(
            message.chat.id,
            f"❌ Некорректная цена. {html.escape(str(exc))}\n"
            "Введи число от 0.001 до 1 USDT.",
            reply_markup=main_keyboard(),
        )


def handle_amount_input(message: types.Message, duration: int = 15) -> None:
    if not is_admin(message.from_user.id):
        return
    try:
        raw_amount = (message.text or "").strip().replace(",", ".")
        if not raw_amount or len(raw_amount) > 24:
            raise InvalidOperation
        amount = Decimal(raw_amount)
        if not amount.is_finite():
            raise InvalidOperation
        if amount < Decimal(str(cfg.MIN_AMOUNT_USDT)) or amount > Decimal(str(cfg.MAX_AMOUNT_USDT)):
            raise ValueError(f"Сумма должна быть от {cfg.MIN_AMOUNT_USDT} до {cfg.MAX_AMOUNT_USDT} USDT")
        if duration not in (5, 15):
            raise ValueError("Некорректный период для сохранения суммы")
        with ENTRY_LOCK:
            update_timeframe_setting(
                duration, f"amount_usdt_{duration}", format(amount.normalize(), "f")
            )
        bot.send_message(
            message.chat.id,
            f"✅ Сумма на каждую сторону для <b>{duration} минут</b> сохранена в SQLite.",
            reply_markup=main_keyboard(),
        )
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
    raw = str(series.get("freq") or series.get("frequency") or "").strip().lower()
    sid = str(series.get("seriesId", "")).strip().upper()
    # OKX currently documents `five_min` and `fifteen_min`. Accept equivalent
    # spellings too, because API gateways may normalize separators differently.
    # Match 15 before 5: `15min` contains the substring `5min`.
    compact = re.sub(r"[^a-z0-9]", "", raw)
    if compact in {"fifteenmin", "fifteenminute", "fifteenminutes", "15min", "15m", "15minute", "15minutes"}:
        return 15
    if compact in {"fivemin", "fiveminute", "fiveminutes", "5min", "5m", "5minute", "5minutes"}:
        return 5
    # A recognized non-target frequency must never be overridden by an ID.
    if compact in {"hourly", "hour", "daily", "day", "weekly", "week", "monthly", "month"}:
        return None
    # Some API responses have an empty or unfamiliar freq field. In that case
    # use the explicit series ID as a conservative fallback. Check 15m first.
    if re.search(r"(?:^|[^0-9])15\s*(?:M|MIN(?:UTE)?S?)(?:$|[^A-Z0-9])", sid):
        return 15
    if re.search(r"(?:^|[^0-9])5\s*(?:M|MIN(?:UTE)?S?)(?:$|[^A-Z0-9])", sid):
        return 5
    return None


def is_btc_updown_series(series: dict[str, Any]) -> bool:
    sid = str(series.get("seriesId", "")).upper()
    settlement = series.get("settlement") if isinstance(series.get("settlement"), dict) else {}
    underlying = str(
        series.get("underlying") or series.get("uly") or series.get("baseCcy")
        or series.get("asset") or settlement.get("underlying") or ""
    ).upper()
    title = str(series.get("title") or series.get("name") or "").upper()
    identity = " ".join((sid, underlying, title))
    if underlying and underlying not in ("BTC", "BTC-USDT", "BTC-USD"):
        return False
    # Some OKX series IDs are opaque; use the documented underlying/title too.
    if "BTC" not in identity:
        return False
    method = ""
    if isinstance(settlement, dict):
        method = str(settlement.get("method") or settlement.get("settleMethod") or "")
    method = method or str(series.get("settleMethod") or series.get("settlementMethod") or "")
    method = method.lower()
    # Prefer the documented settlement method. A known incompatible method
    # (price_above / hit / between) must never be accepted just because a title
    # happens to contain the words UP/DOWN. Unknown legacy labels such as "cash"
    # may still fall back to the explicit series identity.
    if method in ("price_up_down", "price-up-down", "up_down", "updown"):
        return True
    if method in ("price_above", "hit", "between"):
        return False
    return any(token in identity for token in ("UPDOWN", "UP-DOWN", "UP/DOWN", "UP OR DOWN"))


def exp_time_ms(market: dict[str, Any], event: Optional[dict[str, Any]] = None) -> Optional[int]:
    for source in (market, event or {}):
        for key in ("expTime", "endTime", "settleTime", "expiryTime"):
            value = source.get(key)
            if value not in (None, ""):
                try:
                    numeric = Decimal(str(value))
                    if not numeric.is_finite() or numeric <= 0:
                        continue
                    parsed = int(numeric)
                    if parsed < 10_000_000_000:
                        parsed *= 1000
                    return parsed
                except (InvalidOperation, TypeError, ValueError, OverflowError):
                    pass
    return None


def find_next_market(duration: int) -> Optional[dict[str, Any]]:
    if duration not in (5, 15):
        raise ValueError("Для поиска доступны только события на 5 или 15 минут")
    series_rows = okx.public_series()
    matching = [
        s for s in series_rows
        if isinstance(s, dict) and is_btc_updown_series(s)
        and normalize_frequency(s) == duration and s.get("seriesId")
    ]
    if not matching:
        raise OKXError(
            f"OKX не вернул доступную BTC Up/Down серию на {duration} минут. "
            "Возможно, Event Contracts недоступны для региона/аккаунта или выбранной Demo-среды."
        )

    now_ms = int(time.time() * 1000) + int(getattr(okx, "server_time_offset_ms", 0))
    already_attempted = attempted_event_ids(duration)
    # Select an event first, then request markets for that exact eventId. This
    # avoids mixing several events and reduces the chance of a page boundary
    # hiding a second strike with the same expiry in the global markets list.
    event_candidates: list[dict[str, Any]] = []
    for series in matching:
        series_id = str(series["seriesId"])
        for event in okx.public_events(series_id, "live"):
            if not isinstance(event, dict):
                raise OKXError(f"OKX вернул некорректное событие в серии {series_id}")
            event_id = str(event.get("eventId") or "")
            if not event_id or event_id in already_attempted:
                continue
            if str(event.get("state", "")).lower() != "live":
                continue
            expiry = exp_time_ms(event)
            if not expiry or expiry <= now_ms:
                continue
            start_time_ms = expiry - duration * 60_000
            # Never enter a future event early. A late prior settlement may
            # still permit entry in the next already-started event immediately.
            if start_time_ms > now_ms:
                continue
            event_candidates.append({
                "seriesId": series_id,
                "eventId": event_id,
                "expTime": expiry,
                "startTime": start_time_ms,
                "elapsedFromStartMs": now_ms - start_time_ms,
                "event": event,
            })

    if not event_candidates:
        return None
    event_candidates.sort(key=lambda item: (int(item["expTime"]), str(item["seriesId"]), str(item["eventId"])))
    earliest_expiry = int(event_candidates[0]["expTime"])
    same_slot = [item for item in event_candidates if int(item["expTime"]) == earliest_expiry]
    unique_events = {(str(item["seriesId"]), str(item["eventId"])) for item in same_slot}
    if len(unique_events) != 1:
        raise OKXError(
            f"Для текущего {duration}-минутного окна найдено несколько BTC-событий "
            f"с одинаковым временем расчёта ({len(unique_events)}). Автовыбор запрещён."
        )

    selected = same_slot[0]
    series_id = str(selected["seriesId"])
    event_id = str(selected["eventId"])
    markets = okx.public_markets(series_id, "live", event_id)
    eligible: list[dict[str, Any]] = []
    for market in markets:
        if not isinstance(market, dict):
            raise OKXError(f"OKX вернул некорректный рынок для события {event_id}")
        if str(market.get("eventId") or "") != event_id:
            continue
        inst_id = str(market.get("instId") or "")
        if not inst_id or str(market.get("state", "")).lower() != "live":
            continue
        row_expiry = exp_time_ms(market, selected["event"])
        if row_expiry != int(selected["expTime"]):
            # Inconsistent event/market expiry could route an order to a stale
            # or future contract; refuse selection rather than guessing.
            raise OKXError(f"Несовпадает время расчёта рынка {inst_id} и события {event_id}")
        row = dict(market)
        row.update({
            "seriesId": series_id,
            "eventId": event_id,
            "expTime": int(selected["expTime"]),
            "startTime": int(selected["startTime"]),
            "elapsedFromStartMs": int(selected["elapsedFromStartMs"]),
        })
        eligible.append(row)

    unique_instruments = {str(item["instId"]) for item in eligible}
    if not eligible:
        return None
    if len(unique_instruments) != 1:
        raise OKXError(
            f"Для события {event_id} OKX вернул несколько BTC-инструментов/страйков "
            f"({len(unique_instruments)}). Автовыбор запрещён, чтобы не открыть неверный контракт."
        )
    return eligible[0]


def parse_settlement_outcome(market: dict[str, Any]) -> Optional[str]:
    # OKX's Event Contract market outcome is final only in state=expired.
    # A disputed result is provisional and must not unlock another trade.
    market_state = str(market.get("state", "")).strip().lower()
    if market_state != "expired":
        return None
    disputed = market.get("disputed", False)
    if disputed is True or str(disputed).strip().lower() in ("true", "1", "yes"):
        return None
    raw = market.get("outcome")
    if isinstance(raw, dict):
        raw = raw.get("value") or raw.get("result") or raw.get("outcome")
    value = str(raw or "").strip().lower()
    if value in ("yes", "up", "1"):
        return "yes"
    if value in ("no", "down", "2"):
        return "no"
    # hitDir describes which way price touched a strike; it is NOT the YES/NO
    # settlement result. Do not infer the result from unrelated metadata.
    return None


def resolve_closed_pending_audits(duration_min: int) -> int:
    """Recover order history for contracts released only after OKX confirmed flat.

    CLOSED_PENDING_AUDIT is deliberately non-active: exact-instrument position
    and pending-order queries already proved there is no exposure. We keep the
    accounting row out of statistics until every missing order is reconciled.
    """
    if duration_min not in (5, 15):
        raise ValueError("Audit resolver supports only 5m or 15m")
    terminal = {"FILLED", "CANCELED", "CANCELED_PARTIAL", "REJECTED", "NO_FILL"}
    resolved = 0

    with db_session() as conn:
        pair_rows = conn.execute(
            "SELECT * FROM trade_pairs WHERE state='CLOSED_PENDING_AUDIT' AND duration_min=? ORDER BY id",
            (duration_min,),
        ).fetchall()
    for row in pair_rows:
        pair = dict(row)
        pair_id = int(pair["id"])
        orders = pair_orders(pair_id)
        # Also surface audit rows created by older deployments. Quantities here
        # are only the fills already persisted; unknown executions remain unknown.
        record_closed_pair(pair, orders, None, "PENDING_AUDIT")
        for order in orders:
            saved_state = str(order.get("state", "")).upper()
            saved_qty = _decimal_or_zero(order.get("acc_fill_sz"))
            # Recheck zero-fill terminal rows against fills-history as well. A
            # stale order snapshot may have persisted CANCELED/NO_FILL before
            # the execution ledger became visible; positive fills must repair it.
            if saved_state in terminal and saved_qty > 0:
                continue
            if saved_state in ("FILLED", "CANCELED_PARTIAL") and saved_qty <= 0:
                update_pair_order(
                    int(order["id"]), state="UNKNOWN",
                    last_error="Терминальное состояние требует положительного accFillSz; история будет восстановлена",
                )
                order = {**order, "state": "UNKNOWN"}
            details = None
            history_error = None
            try:
                details = okx.order_history(
                    str(pair["inst_id"]),
                    ord_id=str(order["ord_id"]) if order.get("ord_id") else None,
                    cl_ord_id=str(order["cl_ord_id"]),
                    mode_override=record_trade_mode(pair),
                )
            except Exception as exc:
                history_error = exc
                log.warning("Closed pair audit order history failed pair=%s order=%s: %s",
                            pair_id, order.get("id"), exc)

            # Order history can occasionally omit an expired EVENTS order even
            # though OKX still exposes its executions in fills-history. Recover
            # actual fills by ordId before leaving the pair unaccounted forever.
            fills_summary = None
            if order.get("ord_id") or order.get("cl_ord_id"):
                try:
                    fills_summary = okx.order_fills_history(
                        str(pair["inst_id"]),
                        ord_id=str(order["ord_id"]) if order.get("ord_id") else None,
                        cl_ord_id=str(order["cl_ord_id"]) if order.get("cl_ord_id") else None,
                        mode_override=record_trade_mode(pair),
                    )
                except Exception as fills_exc:
                    log.warning("Closed pair fills-history failed pair=%s order=%s: %s",
                                pair_id, order.get("id"), fills_exc)

            try:
                reported = Decimal(str((details or {}).get("accFillSz", "0") or "0"))
                if fills_summary:
                    fills_qty = Decimal(str(fills_summary["accFillSz"]))
                    if not fills_qty.is_finite() or fills_qty <= 0:
                        raise InvalidOperation
                    reported = max(reported, fills_qty)
                filled, stale = merge_cumulative_fill(order.get("acc_fill_sz", "0"), reported)
            except (InvalidOperation, TypeError, ValueError):
                log.error("Invalid fill quantity in closed pair audit pair=%s order=%s",
                          pair_id, order.get("id"))
                continue
            if details is None and not fills_summary:
                # Preserve a previously confirmed terminal zero-fill state, but
                # do not manufacture NO_FILL for UNKNOWN/ambiguous order IDs.
                if saved_state in terminal:
                    continue
                if history_error:
                    continue
                continue
            exchange_state = str((details or {}).get("state", "")).lower()
            requested_size = _decimal_or_zero(order.get("order_sz"))
            if exchange_state == "filled" and filled > 0:
                state = "FILLED"
            elif exchange_state in ("canceled", "cancelled", "mmp_canceled"):
                state = "CANCELED_PARTIAL" if filled > 0 else "CANCELED"
            elif exchange_state == "rejected":
                state = "CANCELED_PARTIAL" if filled > 0 else "REJECTED"
            elif fills_summary and filled > 0 and requested_size > 0:
                # This pair entered CLOSED_PENDING_AUDIT only after OKX confirmed
                # no live position and no pending order for the instrument. A
                # positive fills-history record therefore proves execution; if
                # cumulative fills are below order size, the remainder was closed.
                tolerance = max(Decimal("0.00000001"), requested_size * Decimal("0.00000001"))
                state = "FILLED" if filled + tolerance >= requested_size else "CANCELED_PARTIAL"
            elif filled > 0 and saved_state in ("FILLED", "CANCELED_PARTIAL"):
                state = saved_state
            else:
                # Empty fills-history is not proof of NO_FILL. A live or unknown
                # historical row remains pending until OKX provides terminal proof.
                continue
            fill_average = (fills_summary or {}).get("avgPx", "")
            average = str(
                (order.get("avg_px") if stale else None)
                or (details or {}).get("avgPx") or (details or {}).get("fillPx")
                or fill_average or order.get("avg_px") or ""
            )
            update_pair_order(
                int(order["id"]),
                ord_id=str((details or {}).get("ordId") or (fills_summary or {}).get("ordId")
                           or order.get("ord_id") or "") or None,
                state=state, acc_fill_sz=format(filled, "f"), avg_px=average, last_error="",
            )

        refreshed = pair_orders(pair_id)
        if len(refreshed) != 2 or any(str(o.get("state", "")).upper() not in terminal for o in refreshed):
            continue
        quantities: list[Decimal] = []
        valid = True
        for order in refreshed:
            try:
                quantity = Decimal(str(order.get("acc_fill_sz") or "0"))
                if not quantity.is_finite() or quantity < 0:
                    raise InvalidOperation
                quantities.append(quantity)
            except (InvalidOperation, TypeError, ValueError):
                valid = False
                break
        if not valid:
            continue
        if any(quantities):
            # Persist the confirmed close immediately. The result/PnL is provisional
            # until OKX publishes YES/NO; settlement later UPSERTs this same row.
            record_closed_pair(pair, refreshed, None, "PENDING_RESULT")
            update_pair(
                pair_id, state="CLOSED_PENDING_RESULT",
                last_error="История обеих заявок восстановлена; ожидается итог YES/NO",
            )
        else:
            record_closed_pair(pair, refreshed, None, "NO_FILL")
            update_pair(pair_id, state="NO_FILL", last_error="История обеих заявок восстановлена: исполнений не было")
        resolved += 1

    # Recover one-leg records created by older bot versions using the same
    # conservative rule. They are never counted until the order history is clear.
    with db_session() as conn:
        legacy_rows = conn.execute(
            "SELECT * FROM trades WHERE state='CLOSED_PENDING_AUDIT' AND duration_min=? ORDER BY id",
            (duration_min,),
        ).fetchall()
    for row in legacy_rows:
        trade = dict(row)
        trade_id = int(trade["id"])
        try:
            details = okx.order_history(
                str(trade["inst_id"]),
                ord_id=str(trade["ord_id"]) if trade.get("ord_id") else None,
                cl_ord_id=str(trade["cl_ord_id"]),
                mode_override=record_trade_mode(trade),
            )
        except Exception as exc:
            log.warning("Closed legacy audit history failed trade=%s: %s", trade_id, exc)
            continue
        if not details:
            continue
        exchange_state = str(details.get("state", "")).lower()
        try:
            reported = Decimal(str(details.get("accFillSz", "0") or "0"))
            filled, stale = merge_cumulative_fill(trade.get("acc_fill_sz", "0"), reported)
        except (InvalidOperation, TypeError, ValueError):
            log.error("Invalid fill quantity in closed legacy audit trade=%s", trade_id)
            continue
        if exchange_state == "filled" and filled > 0:
            update_trade(
                trade_id, ord_id=str(details.get("ordId") or trade.get("ord_id") or "") or None,
                state="CLOSED_PENDING_RESULT", acc_fill_sz=format(filled, "f"),
                avg_px=str((trade.get("avg_px") if stale else None) or details.get("avgPx")
                           or details.get("fillPx") or trade.get("avg_px") or ""),
                last_error="История заявки восстановлена; ожидается итог YES/NO",
            )
            resolved += 1
        elif exchange_state in ("canceled", "cancelled", "mmp_canceled", "rejected"):
            if filled > 0:
                update_trade(
                    trade_id, ord_id=str(details.get("ordId") or trade.get("ord_id") or "") or None,
                    state="CLOSED_PENDING_RESULT", acc_fill_sz=format(filled, "f"),
                    avg_px=str((trade.get("avg_px") if stale else None) or details.get("avgPx")
                               or details.get("fillPx") or trade.get("avg_px") or ""),
                    last_error="Частичное исполнение восстановлено; ожидается итог YES/NO",
                )
            else:
                update_trade(trade_id, state="NO_FILL", result="NO_FILL", last_error="История заявки подтверждает отсутствие исполнения")
                record_closed_legacy_trade(trade, "NO_FILL")
            resolved += 1
    return resolved


def resolve_pending_pair_results(duration_min: int) -> int:
    """Backfill accounting for pairs safely closed before OKX published YES/NO."""
    if duration_min not in (5, 15):
        raise ValueError("Settlement resolver supports only 5m or 15m")
    with db_session() as conn:
        rows = conn.execute(
            "SELECT * FROM trade_pairs WHERE state='CLOSED_PENDING_RESULT' AND duration_min=? ORDER BY id",
            (duration_min,),
        ).fetchall()
    resolved = 0
    for row in rows:
        pair = dict(row)
        try:
            # Backfill ledger rows for pairs that entered CLOSED_PENDING_RESULT
            # under an older build before provisional accounting was introduced.
            # This is idempotent and later settlement updates the same row.
            record_closed_pair(pair, pair_orders(int(pair["id"])), None, "PENDING_RESULT")
            market = okx.public_market_by_inst_id(
                str(pair["series_id"]), str(pair["inst_id"])
            )
            winning = parse_settlement_outcome(market) if market else None
            if winning not in ("yes", "no"):
                continue
            orders = pair_orders(int(pair["id"]))
            accounting = record_closed_pair(pair, orders, winning, "SETTLED")
            winner_direction = "UP" if winning == "yes" else "DOWN"
            update_pair(
                int(pair["id"]), state="SETTLED",
                winner_direction=winner_direction, last_error="",
            )
            send_admin(
                f"📊 <b>Результат пары #{pair['id']} опубликован OKX</b>\n"
                f"Итог: <b>{winning.upper()}</b> · PnL: "
                f"<b>{accounting['pnl']:+.6f} USDT</b>. Запись добавлена в статистику."
            )
            resolved += 1
        except Exception as exc:
            log.warning("Pending settlement backfill failed pair=%s: %s", pair.get("id"), exc)

    # Legacy single-order records from older bot versions use the same safe
    # release rule and are resolved into the same accounting ledger.
    with db_session() as conn:
        legacy_rows = conn.execute(
            "SELECT * FROM trades WHERE state='CLOSED_PENDING_RESULT' AND duration_min=? ORDER BY id",
            (duration_min,),
        ).fetchall()
    for row in legacy_rows:
        trade = dict(row)
        try:
            market = okx.public_market_by_inst_id(
                str(trade["series_id"]), str(trade["inst_id"])
            )
            winning = parse_settlement_outcome(market) if market else None
            if winning not in ("yes", "no"):
                continue
            result = "WIN" if winning == str(trade.get("outcome", "")).lower() else "LOSS"
            # Write the idempotent ledger first; a restart between these writes
            # safely retries the INSERT OR IGNORE instead of losing statistics.
            accounting = record_closed_legacy_trade(trade, result)
            update_trade(int(trade["id"]), state="SETTLED", result=result, last_error="")
            send_admin(
                f"📊 <b>Результат старой сделки #{trade['id']} опубликован OKX</b>\n"
                f"Итог: <b>{result}</b> · PnL: "
                f"<b>{accounting['pnl']:+.6f} USDT</b>. Запись добавлена в статистику."
            )
            resolved += 1
        except Exception as exc:
            log.warning("Pending legacy settlement backfill failed trade=%s: %s",
                        trade.get("id"), exc)
    return resolved


# ---------------------------------------------------------------------------
# Order safety and lifecycle
# ---------------------------------------------------------------------------
def account_has_other_event_exposure(mode: Optional[str] = None) -> bool:
    """Return True for any external or inconsistent EVENTS exposure.

    OKX's positions endpoint does not expose a client order ID (and its documented
    position record does not identify the YES/NO leg). Therefore an instrument-ID
    match alone is NOT enough to claim that a position belongs to this bot. For
    each active pair, compare the account's total absolute position quantity with
    the sum of confirmed fills persisted for that instrument. Any mismatch fails
    closed and blocks new entries. Pending orders are matched by exact order IDs.
    """
    if mode is not None and mode != current_trade_mode():
        return okx.validate_mode_and_check_exposure(mode)

    pairs = active_pairs()
    expected_fills: dict[str, Decimal] = {}
    tracked_clients: set[str] = set()
    tracked_orders: set[str] = set()
    for pair in pairs:
        inst_id = str(pair.get("inst_id", ""))
        if not inst_id:
            return True
        expected_fills.setdefault(inst_id, Decimal("0"))
        for order in pair_orders(int(pair["id"])):
            if order.get("cl_ord_id"):
                tracked_clients.add(str(order["cl_ord_id"]))
            if order.get("ord_id"):
                tracked_orders.add(str(order["ord_id"]))
            try:
                fill = Decimal(str(order.get("acc_fill_sz", "0") or "0"))
                if not fill.is_finite() or fill < 0:
                    return True
                expected_fills[inst_id] += fill
            except (InvalidOperation, TypeError, ValueError):
                return True

    # Legacy one-leg trades are reconciled independently by duration too.
    # Account positions/orders belonging to the other timeframe are therefore
    # accounted for instead of being misclassified as external exposure.
    with db_session() as conn:
        legacy_rows = conn.execute(
            f"SELECT * FROM trades WHERE state IN ({','.join('?' for _ in ACTIVE_STATES)})",
            ACTIVE_STATES,
        ).fetchall()
    for trade_row in legacy_rows:
        trade = dict(trade_row)
        inst_id = str(trade.get("inst_id", ""))
        if not inst_id:
            return True
        expected_fills[inst_id] = expected_fills.get(inst_id, Decimal("0"))
        if trade.get("cl_ord_id"):
            tracked_clients.add(str(trade["cl_ord_id"]))
        if trade.get("ord_id"):
            tracked_orders.add(str(trade["ord_id"]))
        try:
            fill = Decimal(str(trade.get("acc_fill_sz", "0") or "0"))
            if not fill.is_finite() or fill < 0:
                return True
            expected_fills[inst_id] += fill
        except (InvalidOperation, TypeError, ValueError):
            return True

    observed_positions: dict[str, Decimal] = {}
    for pos in okx.event_positions():
        if not isinstance(pos, dict) or not pos.get("instId") or pos.get("pos") in (None, ""):
            # Missing size/instrument data cannot safely establish an empty account.
            return True
        try:
            qty = Decimal(str(pos["pos"]))
            if not qty.is_finite():
                return True
            qty = abs(qty)
            if qty == 0:
                continue
            inst_id = str(pos["instId"])
            observed_positions[inst_id] = observed_positions.get(inst_id, Decimal("0")) + qty
        except (InvalidOperation, TypeError, ValueError):
            return True

    # A non-zero position is acceptable only when an active bot pair exists for
    # that instrument and its aggregate fills exactly explain the account size.
    all_position_instruments = set(observed_positions) | set(expected_fills)
    tolerance = Decimal("0.00000001")
    for inst_id in all_position_instruments:
        actual = observed_positions.get(inst_id, Decimal("0"))
        expected = expected_fills.get(inst_id, Decimal("0"))
        if abs(actual - expected) > tolerance:
            # A position can disappear from /account/positions as an event enters
            # settlement while its local pair is still awaiting the public result.
            # Do not let that settled 5m instrument block the independent 15m
            # worker (or vice versa), but only after exact instId position and
            # pending-order endpoints positively confirm the instrument is flat.
            if actual == 0 and expected > 0:
                try:
                    if okx.event_instrument_is_flat(inst_id):
                        continue
                except Exception as flat_exc:
                    log.warning("Could not verify settled instrument %s is flat: %s",
                                inst_id, flat_exc)
            return True

    for order in okx.event_pending_orders():
        if (str(order.get("clOrdId", "")) not in tracked_clients
                and str(order.get("ordId", "")) not in tracked_orders):
            return True
    return False


def make_client_order_id() -> str:
    # Random alphanumeric ID prevents same-millisecond collisions across workers.
    return "EVT" + uuid.uuid4().hex[:24].upper()


def floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        raise ValueError("Некорректный lotSz")
    return (value // step) * step


DEFAULT_EVENT_ORDER_PRICE = Decimal("0.05")
MARKET_SCAN_INTERVAL_SECONDS = max(1, int(getattr(cfg, "MARKET_SCAN_INTERVAL_SECONDS", 1)))
_LAST_MARKET_SCAN_AT: dict[int, float] = {5: 0.0, 15: 0.0}
_MARKET_SCAN_LOCK = threading.Lock()


def event_buy_price_and_size(inst_id: str, series_id: str, outcome: str,
                             amount: Decimal, price: Decimal) -> tuple[Decimal, Decimal]:
    """Validate the user-selected limit price and calculate a valid contract size."""
    if outcome not in ("yes", "no"):
        raise OKXError(f"Неизвестный outcome: {outcome}")
    if not amount.is_finite() or amount <= 0:
        raise OKXError("Сумма заявки должна быть положительным числом")

    instrument = okx.public_event_instrument(series_id, inst_id)
    if str(instrument.get("state", "")).lower() != "live":
        raise OKXError(f"Инструмент {inst_id} сейчас не торгуется")

    try:
        lot = Decimal(str(instrument.get("lotSz", "")))
        min_size = Decimal(str(instrument.get("minSz", "")))
        tick = Decimal(str(instrument.get("tickSz", "")))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise OKXError(f"OKX не вернул корректные lotSz/minSz/tickSz для {inst_id}") from exc
    if any(not value.is_finite() or value <= 0 for value in (lot, min_size, tick)):
        raise OKXError(f"Некорректные торговые шаги инструмента {inst_id}")

    if not price.is_finite() or price < Decimal("0.001") or price > Decimal("1"):
        raise OKXError("Цена ордера должна быть в диапазоне 0.001–1 USDT")
    # OKX documents that instrument.tickSz for EVENTS is only the minimum
    # tick across bands. Validate the selected price against its actual band.
    applicable_band = None
    for band in okx.public_event_tick_bands():
        if band["minPx"] <= price < band["maxPx"]:
            applicable_band = band
            break
    if applicable_band is None:
        raise OKXError(f"Цена {price} USDT вне разрешённых ценовых диапазонов EVENTS для {inst_id}")
    band_tick = applicable_band["tickSz"]
    if (price - applicable_band["minPx"]) % band_tick != 0:
        raise OKXError(
            f"Цена {price} USDT не соответствует tickBand={band_tick} "
            f"для {inst_id}; заявка не отправлена"
        )

    contracts = floor_to_step(amount / price, lot)
    max_raw = instrument.get("maxLmtSz")
    if max_raw not in (None, ""):
        try:
            max_size = Decimal(str(max_raw))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise OKXError(f"Некорректный maxLmtSz={max_raw}") from exc
        if not max_size.is_finite() or max_size <= 0:
            raise OKXError(f"Некорректный maxLmtSz={max_size}")
        if contracts > max_size:
            raise OKXError(f"Размер {contracts} превышает maxLmtSz={max_size}")

    while contracts >= min_size and contracts * price > amount:
        contracts -= lot
    if contracts < min_size:
        min_cost = min_size * price
        raise OKXError(
            f"Суммы {amount} USDT недостаточно для минимальной заявки: "
            f"минимум {min_size} контрактов, примерно {min_cost} USDT"
        )
    return price, contracts


def submit_new_trade(duration_override: Optional[int] = None) -> None:
    # Each timeframe has its own scan throttle so 5m cannot starve 15m.
    duration = int(duration_override if duration_override is not None else settings_snapshot()["duration_min"])
    if duration not in (5, 15):
        return
    # The Telegram toggle checks this too, but persisted run flags can survive a
    # restart when AUTO_RESUME_ON_RESTART=true. Recheck here so an old flag can
    # never bypass the explicitly confirmed OKX Open/Close account mode.
    if not config_bool("EVENT_CONTRACTS_OPEN_CLOSE_MODE_CONFIRMED", False):
        raise OKXError(
            "Open/Close Mode для Event Contracts не подтверждён в конфигурации; новые заявки запрещены."
        )
    with _MARKET_SCAN_LOCK:
        now_mono = time.monotonic()
        if now_mono - _LAST_MARKET_SCAN_AT[duration] < MARKET_SCAN_INTERVAL_SECONDS:
            return
        _LAST_MARKET_SCAN_AT[duration] = now_mono
    # Read run flag, generation and both timeframe-specific values under the same
    # control lock used by Telegram edits/toggles. Otherwise an edit between the
    # separate SELECTs could pair old amount/price with the new generation and
    # accidentally let a stale discovery pass the final generation check.
    with ENTRY_LOCK:
        if get_setting(f"run_{duration}") != "1":
            return
        run_generation = int(get_setting(f"run_generation_{duration}"))
        settings = {
            "amount_usdt": get_setting(f"amount_usdt_{duration}"),
            "order_price_usdt": get_setting(f"order_price_usdt_{duration}"),
        }
    try:
        amount = Decimal(settings["amount_usdt"])
        order_price = Decimal(settings["order_price_usdt"])
    except (InvalidOperation, TypeError, KeyError) as exc:
        raise RuntimeError("Сумма или цена заявки в SQLite повреждена; задай настройки заново") from exc
    if not amount.is_finite() or amount <= 0:
        raise RuntimeError("Сумма сделки должна быть положительным числом")
    if not order_price.is_finite() or not Decimal("0.001") <= order_price <= Decimal("1"):
        raise RuntimeError("Цена заявки в SQLite вне диапазона 0.001–1 USDT; задай её заново")
    if duration not in (5, 15):
        raise RuntimeError("Некорректная длительность события")
    if amount < Decimal(str(cfg.MIN_AMOUNT_USDT)) or amount > Decimal(str(cfg.MAX_AMOUNT_USDT)):
        raise RuntimeError("Размер сделки вне разрешённого диапазона")
    market = find_next_market(duration)
    if market is None:
        return
    if active_pair(duration) or active_trade(duration):
        return
    if has_global_double_exposure():
        return
    if account_has_other_event_exposure():
        raise OKXError(
            "Новый вход заблокирован: в аккаунте обнаружена внешняя позиция/заявка EVENTS "
            "или состояние позиции не совпадает с сохранёнными исполнениями бота. "
            "Проверь OKX и /status."
        )

    inst_id, series_id = str(market["instId"]), str(market["seriesId"])
    # Both legs use the configured amount independently. The orders are passive
    # and are submitted together in one OKX batch request.
    up_px, up_sz = event_buy_price_and_size(inst_id, series_id, "yes", amount, order_price)
    down_px, down_sz = event_buy_price_and_size(inst_id, series_id, "no", amount, order_price)
    if get_setting(f"run_{duration}") != "1" or int(get_setting(f"run_generation_{duration}")) != run_generation:
        log.info("Pair entry skipped: timeframe run state changed during market discovery")
        return
    legs = [
        {"direction": "up", "outcome": "yes", "cl_ord_id": make_client_order_id(),
         "price": up_px, "size": up_sz},
        {"direction": "down", "outcome": "no", "cl_ord_id": make_client_order_id(),
         "price": down_px, "size": down_sz},
    ]
    pair_id = create_pair_intent(market, duration, amount, legs)
    payloads = [{
        "instId": inst_id, "tdMode": "isolated", "clOrdId": leg["cl_ord_id"],
        "side": "buy", "ordType": "post_only", "px": format(leg["price"], "f"),
        "sz": format(leg["size"], "f"), "outcome": leg["outcome"],
    } for leg in legs]
    entry_registered = False
    try:
        with ENTRY_CONDITION:
            if (get_setting(f"run_{duration}") != "1"
                    or int(get_setting(f"run_generation_{duration}")) != run_generation):
                mark_pair_no_fill(pair_id, "STOPPED_BEFORE_SUBMIT")
                submit_allowed = False
                submit_block_reason = "Период выключен до отправки заявки."
            elif has_global_double_exposure():
                mark_pair_no_fill(pair_id, "GLOBAL_DOUBLE_EXPOSURE_BEFORE_SUBMIT")
                submit_allowed = False
                submit_block_reason = "В другом периоде зафиксировано двойное исполнение; новые входы заблокированы."
            else:
                # Persist SUBMITTING and register the in-flight request atomically
                # with Stop/toggle checks. The HTTP call itself is outside the lock,
                # so the 5m and 15m batch requests can be active simultaneously.
                update_pair(pair_id, state="SUBMITTING")
                ENTRY_IN_FLIGHT_POSTS[duration] += 1
                entry_registered = True
                submit_allowed = True
        if not submit_allowed:
            send_admin("⏹ Пара не отправлена: " + submit_block_reason)
            return
        results = okx.place_event_pair(payloads)
        stored = pair_orders(pair_id)
        result_by_client_id: dict[str, dict[str, Any]] = {}
        duplicate_client_ids: set[str] = set()
        unexpected_client_ids: set[str] = set()
        expected_client_ids = {str(order["cl_ord_id"]) for order in stored}
        for result in results:
            if not isinstance(result, dict):
                continue
            client_id = str(result.get("clOrdId") or "")
            if not client_id:
                continue
            if client_id not in expected_client_ids:
                unexpected_client_ids.add(client_id)
            if client_id in result_by_client_id:
                duplicate_client_ids.add(client_id)
            else:
                result_by_client_id[client_id] = result
        ord_id_counts: dict[str, int] = {}
        for result in result_by_client_id.values():
            if str(result.get("sCode", "")).strip() == "0" and result.get("ordId"):
                exchange_order_id = str(result["ordId"])
                ord_id_counts[exchange_order_id] = ord_id_counts.get(exchange_order_id, 0) + 1
        errors = []
        unknown_rows = []
        if unexpected_client_ids:
            unknown_rows.append("неожиданный clOrdId в ответе: " + ",".join(sorted(unexpected_client_ids)))
        for order in stored:
            # Never map a batch response by array position. OKX may return partial
            # rows or reorder them; only the durable client ID proves which leg
            # was acknowledged. Duplicated/missing IDs are ambiguous and fail closed.
            client_id = str(order["cl_ord_id"])
            result = result_by_client_id.get(client_id, {})
            code = str(result.get("sCode", "")).strip()
            ord_id = str(result.get("ordId") or "")
            if client_id in duplicate_client_ids:
                update_pair_order(int(order["id"]), ord_id=None, state="UNKNOWN",
                                  last_error="Дублированный clOrdId в ответе batch-orders; требуется сверка")
                unknown_rows.append(str(order["direction"]).upper())
            elif ord_id and ord_id_counts.get(ord_id, 0) > 1:
                update_pair_order(int(order["id"]), ord_id=None, state="UNKNOWN",
                                  last_error="Одинаковый ordId возвращён для двух заявок; требуется сверка по clOrdId")
                unknown_rows.append(str(order["direction"]).upper())
            elif code == "0" and ord_id:
                update_pair_order(int(order["id"]), ord_id=ord_id, state="ACKNOWLEDGED")
            elif code and code != "0":
                update_pair_order(int(order["id"]), state="REJECTED",
                                  last_error=f"{code} {result.get('sMsg', '')}")
                errors.append(f"{order['direction'].upper()}: {code} {result.get('sMsg', '')}")
            else:
                update_pair_order(int(order["id"]), state="UNKNOWN",
                                  last_error="OKX не вернул подтверждённый sCode=0 и ordId; требуется сверка")
                unknown_rows.append(str(order["direction"]).upper())
        if errors or unknown_rows:
            issue_text = "; ".join(errors + [f"{direction}: статус ответа UNKNOWN" for direction in unknown_rows])
            update_pair(pair_id, state="UNKNOWN",
                        last_error=issue_text[:500])
            # Keep every acknowledged/possibly accepted leg working. Reconcile
            # both client IDs independently; do not cancel either side on ambiguity.
            send_admin("⚠️ <b>OKX не подтвердил обе заявки однозначно</b>\n" +
                       html.escape(issue_text) +
                       "\nОбе стороны сверяются с OKX по client ID. Неоднозначная заявка не отправляется повторно и другая сторона не отменяется.")
        else:
            update_pair(pair_id, state="OPEN")
            send_admin(
                f"📨 <b>Две лимитные заявки отправлены в OKX {current_trade_mode()}</b>\n"
                f"Рынок: <code>{html.escape(inst_id)}</code>\n"
                f"Период: {duration} минут; сумма: {amount} USDT на каждую сторону\n"
                f"UP: {up_px} USDT × {up_sz} контрактов\n"
                f"DOWN: {down_px} USDT × {down_sz} контрактов\n"
                "UP и DOWN отслеживаются независимо: исполнение одной заявки не отменяет вторую. Остатки отменяются только при завершении события."
            )
    except OrderRejected as exc:
        # An explicit HTTP/API rejection is not an ambiguous placement timeout:
        # OKX rejected the batch, so mark both legs terminal and allow the next
        # fresh event. Transport errors and 5xx still remain UNKNOWN below.
        for stored_order in pair_orders(pair_id):
            update_pair_order(int(stored_order["id"]), state="REJECTED",
                              last_error=str(exc)[:500])
        update_pair(pair_id, state="NO_FILL", last_error=str(exc)[:500])
        with db_session() as conn:
            pair_db_row = conn.execute("SELECT * FROM trade_pairs WHERE id=?", (pair_id,)).fetchone()
        if pair_db_row:
            record_closed_pair(dict(pair_db_row), pair_orders(pair_id), None, "NO_FILL")
        send_admin(
            "⚠️ <b>OKX отклонил пакет заявок</b>\n"
            f"Пара #{pair_id}; {html.escape(str(exc)[:500])}\n"
            "Обе заявки отмечены как отклонённые. Следующий контракт будет проверен автоматически."
        )
    except Exception as exc:
        # A transport/5xx/malformed response after POST is ambiguous: neither,
        # one, or both orders may exist at OKX. Do not blindly cancel by client ID:
        # one leg may already have filled and the other must remain working.
        # Reconcile both durable client IDs; never repeat the original POST.
        update_pair(pair_id, state="UNKNOWN", last_error=str(exc)[:500])
        for stored_order in pair_orders(pair_id):
            update_pair_order(
                int(stored_order["id"]),
                last_error="Неоднозначный ответ batch-orders; статус будет восстановлен по clOrdId",
            )
        send_admin(
            "⚠️ <b>Не удалось однозначно подтвердить отправку пары</b>\n"
            f"Пара #{pair_id}; ошибка: {html.escape(str(exc)[:500])}\n"
            "Обе заявки будут сверены по client ID. Исполненная заявка не отменяется, повторной отправки не будет."
        )
    finally:
        if entry_registered:
            with ENTRY_CONDITION:
                ENTRY_IN_FLIGHT_POSTS[duration] = max(0, ENTRY_IN_FLIGHT_POSTS[duration] - 1)
                ENTRY_CONDITION.notify_all()


def reconcile_legacy_trade() -> bool:
    """Return True when an active trade remains unresolved; False if no active trade."""
    trade = active_trade()
    if not trade:
        return False

    trade_id = int(trade["id"])
    now_ms = int(time.time() * 1000) + int(getattr(okx, "server_time_offset_ms", 0))
    early_settled_market = None
    market_is_expired = False
    market_state = ""
    try:
        expired_markets = okx.public_markets(
            str(trade["series_id"]), "expired", str(trade["event_id"])
        )
        early_settled_market = next(
            (m for m in expired_markets if str(m.get("instId", "")) == str(trade["inst_id"])),
            None,
        )
        market_is_expired = early_settled_market is not None
        market_state = str((early_settled_market or {}).get("state", "")).lower()
    except Exception as settlement_probe_exc:
        log.debug("Legacy early-settlement probe unavailable trade=%s: %s",
                  trade_id, settlement_probe_exc)
        try:
            early_settled_market = okx.public_market_by_inst_id(
                str(trade["series_id"]), str(trade["inst_id"])
            )
            market_state = str((early_settled_market or {}).get("state", "")).lower()
            market_is_expired = market_state == "expired"
        except Exception as exact_probe_exc:
            log.warning("Legacy exact settlement lookup unavailable trade=%s: %s",
                        trade_id, exact_probe_exc)
    if early_settled_market is None:
        try:
            candidate = okx.public_market_by_inst_id(
                str(trade["series_id"]), str(trade["inst_id"])
            )
            if candidate:
                early_settled_market = candidate
                market_state = str(candidate.get("state", "")).lower()
                market_is_expired = market_state == "expired"
        except Exception as exact_probe_exc:
            log.debug("Legacy exact market fallback unavailable trade=%s: %s",
                      trade_id, exact_probe_exc)
    market_can_reconcile = (
        now_ms >= int(trade["exp_time_ms"]) or market_state in ("settling", "expired")
    )
    # Once a terminal order state and fills are persisted, do not call the
    # live-order endpoint again. A fill-implying state with zero saved quantity
    # is inconsistent and must be re-queried instead of being settled as a win/loss.
    saved_trade_state = str(trade.get("state", "")).upper()
    saved_trade_fill = _decimal_or_zero(trade.get("acc_fill_sz"))
    terminal_saved = saved_trade_state in ("FILLED", "PARTIAL", "SETTLING") and saved_trade_fill > 0
    if saved_trade_state in ("FILLED", "PARTIAL") and saved_trade_fill <= 0:
        update_trade(
            trade_id, state="UNKNOWN",
            last_error="Состояние старой заявки подразумевает исполнение, но accFillSz=0; требуется сверка с OKX",
        )
        trade = {**trade, "state": "UNKNOWN"}
    details = None
    if not terminal_saved:
        try:
            details = okx.order_details(
                str(trade["inst_id"]),
                ord_id=str(trade["ord_id"]) if trade.get("ord_id") else None,
                cl_ord_id=str(trade["cl_ord_id"]),
            )
        except Exception as exc:
            # After expiry, the live order-details endpoint may no longer
            # return an expired instrument. Fall back to the 7-day order history.
            if market_can_reconcile:
                try:
                    details = okx.order_history(
                        str(trade["inst_id"]),
                        ord_id=str(trade["ord_id"]) if trade.get("ord_id") else None,
                        cl_ord_id=str(trade["cl_ord_id"]),
                        mode_override=record_trade_mode(trade),
                    )
                except Exception as history_exc:
                    log.warning("Order history reconciliation failed for trade %s: %s", trade_id, history_exc)
                    update_trade(trade_id, state="UNKNOWN", last_error=str(history_exc)[:500])
                    return True
            else:
                log.warning("Order reconciliation failed for trade %s: %s", trade_id, exc)
                try:
                    details = okx.find_pending_order(
                        str(trade["inst_id"]),
                        ord_id=str(trade["ord_id"]) if trade.get("ord_id") else None,
                        cl_ord_id=str(trade["cl_ord_id"]),
                    )
                except Exception as pending_exc:
                    log.warning("Pending legacy order lookup failed for trade %s: %s", trade_id, pending_exc)
                if details is None:
                    update_trade(trade_id, state="UNKNOWN", last_error=str(exc)[:500])
                    return True
        if details is None:
            try:
                details = okx.find_pending_order(
                    str(trade["inst_id"]),
                    ord_id=str(trade["ord_id"]) if trade.get("ord_id") else None,
                    cl_ord_id=str(trade["cl_ord_id"]),
                )
            except Exception as pending_exc:
                log.warning("Pending legacy order lookup failed for trade %s: %s", trade_id, pending_exc)
        if details is None and market_can_reconcile:
            try:
                details = okx.order_history(
                    str(trade["inst_id"]),
                    ord_id=str(trade["ord_id"]) if trade.get("ord_id") else None,
                    cl_ord_id=str(trade["cl_ord_id"]),
                    mode_override=record_trade_mode(trade),
                )
            except Exception as history_exc:
                log.warning("Order history reconciliation failed for trade %s: %s", trade_id, history_exc)
                update_trade(trade_id, state="UNKNOWN", last_error=str(history_exc)[:500])
                return True

    if details:
        order_state = str(details.get("state", "")).lower()
        filled = str(details.get("accFillSz", "0") or "0")
        avg_px = str(details.get("avgPx", "") or details.get("fillPx", "") or trade.get("avg_px", ""))
        ord_id = str(details.get("ordId") or trade.get("ord_id") or "")
        try:
            reported_fill = Decimal(filled)
            filled_num, stale_fill_snapshot = merge_cumulative_fill(
                trade.get("acc_fill_sz", "0"), reported_fill
            )
            if stale_fill_snapshot:
                # Preserve both the larger persisted fill and its matching average.
                avg_px = str(trade.get("avg_px") or avg_px)
            filled = format(filled_num, "f")
        except (InvalidOperation, TypeError, ValueError):
            update_trade(trade_id, state="UNKNOWN", last_error="OKX вернул некорректный accFillSz")
            return True

        if order_state in ("live", "partially_filled") and market_can_reconcile:
            # Older one-leg records predate the pair reconciler. Do not leave a
            # post-expiry limit remainder alive: request cancellation and obtain
            # a fresh terminal order snapshot before releasing its entry lock.
            try:
                okx.cancel_event_order(
                    str(trade["inst_id"]),
                    ord_id=ord_id or None,
                    cl_ord_id=str(trade["cl_ord_id"]),
                )
            except Exception as cancel_exc:
                log.warning("Legacy expiry cancel failed trade=%s: %s", trade_id, cancel_exc)
            refreshed_details = None
            try:
                refreshed_details = okx.order_details(
                    str(trade["inst_id"]), ord_id=ord_id or None,
                    cl_ord_id=str(trade["cl_ord_id"]),
                )
            except Exception as refresh_exc:
                log.debug("Legacy post-cancel details failed trade=%s: %s", trade_id, refresh_exc)
            if refreshed_details is None:
                try:
                    refreshed_details = okx.order_history(
                        str(trade["inst_id"]), ord_id=ord_id or None,
                        cl_ord_id=str(trade["cl_ord_id"]),
                        mode_override=record_trade_mode(trade),
                    )
                except Exception as history_exc:
                    log.warning("Legacy post-cancel history failed trade=%s: %s", trade_id, history_exc)
            if refreshed_details:
                details = refreshed_details
                order_state = str(details.get("state", "")).lower()
                try:
                    reported_fill = Decimal(str(details.get("accFillSz", "0") or "0"))
                    filled_num, stale_fill_snapshot = merge_cumulative_fill(
                        trade.get("acc_fill_sz", "0"), reported_fill
                    )
                    filled = format(filled_num, "f")
                    if stale_fill_snapshot:
                        avg_px = str(trade.get("avg_px") or avg_px)
                    else:
                        avg_px = str(details.get("avgPx") or details.get("fillPx") or avg_px)
                    ord_id = str(details.get("ordId") or ord_id or "")
                except (InvalidOperation, TypeError, ValueError):
                    update_trade(trade_id, state="UNKNOWN",
                                 last_error="Некорректный accFillSz после отмены старой заявки")
                    return True
            else:
                try:
                    instrument_flat = okx.event_instrument_is_flat(str(trade["inst_id"]))
                except Exception as flat_exc:
                    instrument_flat = False
                    log.warning("Legacy post-cancel flat check failed trade=%s: %s", trade_id, flat_exc)
                if instrument_flat:
                    update_trade(
                        trade_id, state="CLOSED_PENDING_AUDIT",
                        last_error="После истечения OKX подтвердил отсутствие позиции и открытых заявок; ожидается история исполнения",
                    )
                    send_admin(
                        f"ℹ️ <b>Старая сделка #{trade_id} больше не блокирует входы</b>\n"
                        "Открытых заявок и позиции нет. История исполнения будет сверена отдельно."
                    )
                    return False
                update_trade(trade_id, state="UNKNOWN",
                             last_error="После отмены заявка не найдена; позиция/заявки ещё не подтверждены как закрытые")
                return True

        if order_state == "filled" and reported_fill <= 0 and not (
                str(trade.get("state", "")).upper() == "FILLED" and filled_num > 0):
            update_trade(
                trade_id,
                ord_id=ord_id or None,
                state="UNKNOWN",
                last_error="OKX сообщил state=filled, но accFillSz не положительный; требуется повторная сверка",
            )
            return True

        if order_state == "filled":
            update_trade(
                trade_id,
                ord_id=ord_id or None,
                state="FILLED",
                acc_fill_sz=filled,
                avg_px=avg_px,
                last_error="",
            )
        elif order_state in ("canceled", "cancelled", "rejected", "mmp_canceled"):
            if filled_num > 0:
                # A canceled IOC can still have a partial fill. Keep the exposure
                # lock until the event settles; do not treat it as a no-fill.
                update_trade(
                    trade_id,
                    ord_id=ord_id or None,
                    state="PARTIAL",
                    acc_fill_sz=filled,
                    avg_px=avg_px,
                    last_error="",
                )
            else:
                update_trade(
                    trade_id,
                    ord_id=ord_id or None,
                    state="NO_FILL",
                    acc_fill_sz=filled,
                    avg_px=avg_px,
                    result="NO_FILL",
                    last_error="",
                )
                record_closed_legacy_trade(trade, "NO_FILL")
                send_admin(
                    "ℹ️ <b>Заявка завершилась без исполнения</b>\n"
                    f"Рынок: <code>{html.escape(str(trade['inst_id']))}</code>. Запись добавлена в журнал закрытых сделок. Бот сможет искать следующий контракт, если включён.",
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
            # Never settle/unlock while the exchange still reports a live order.
            return True
        else:
            update_trade(trade_id, state="UNKNOWN", last_error=f"Неизвестный state заявки: {order_state}")
            return True
    elif not terminal_saved:
        # A missing order is not a rejection. After event settlement, however,
        # exact position + pending-order checks can prove the instrument is flat.
        # Release only the entry lock; keep the accounting record in an audit queue
        # until the exact order history supplies its final fill quantity.
        if market_can_reconcile:
            try:
                instrument_flat = okx.event_instrument_is_flat(str(trade["inst_id"]))
            except Exception as flat_exc:
                instrument_flat = False
                log.warning("Legacy unknown-order flat check failed trade=%s: %s", trade_id, flat_exc)
            if instrument_flat:
                update_trade(
                    trade_id, state="CLOSED_PENDING_AUDIT",
                    last_error="OKX подтвердил отсутствие позиции и открытых заявок; ожидается восстановление истории исполнения",
                )
                send_admin(
                    f"ℹ️ <b>Старая сделка #{trade_id} больше не блокирует входы</b>\n"
                    "OKX подтвердил отсутствие позиции и открытых заявок. История заявки будет сверяться отдельно; статистика не запишет её до подтверждения исполнения."
                )
                return False
        update_trade(trade_id, state="UNKNOWN", last_error="Заявка пока не найдена в API/истории; повтор не выполняется")
        return True

    trade = active_trade()
    if not trade:
        return False

    # `settling` is an official intermediate OKX state. Once event expiry or
    # that state is confirmed, exact flat checks may release the entry lock even
    # while the final YES/NO outcome is still being published.
    now_ms = int(time.time() * 1000) + int(getattr(okx, "server_time_offset_ms", 0))
    if now_ms < int(trade["exp_time_ms"]) and market_state not in ("settling", "expired"):
        return True

    chosen_market = early_settled_market
    if chosen_market is None:
        try:
            expired_markets = okx.public_markets(
                str(trade["series_id"]), "expired", str(trade["event_id"])
            )
            chosen_market = next(
                (m for m in expired_markets if str(m.get("instId", "")) == str(trade["inst_id"])),
                None,
            )
        except Exception as exc:
            log.warning("Settlement lookup failed for trade %s: %s", trade_id, exc)
        if chosen_market is None:
            try:
                chosen_market = okx.public_market_by_inst_id(
                    str(trade["series_id"]), str(trade["inst_id"])
                )
            except Exception as exact_exc:
                log.warning("Exact legacy settlement lookup failed trade=%s: %s",
                            trade_id, exact_exc)
    chosen_state = str((chosen_market or {}).get("state", "")).lower()
    if not market_can_reconcile and chosen_state not in ("settling", "expired"):
        update_trade(trade_id, state="SETTLING", last_error="OKX ещё не подтвердил истечение рынка")
        return True

    winning_outcome = parse_settlement_outcome(chosen_market) if chosen_market else None
    if winning_outcome is None:
        # Release only after the exchange reports no position and no pending
        # order for this exact expired instrument. Accounting is backfilled later.
        try:
            instrument_flat = okx.event_instrument_is_flat(str(trade["inst_id"]))
        except Exception as flat_exc:
            instrument_flat = False
            log.warning("Legacy flat-position verification failed trade=%s: %s",
                        trade_id, flat_exc)
        if instrument_flat:
            update_trade(
                trade_id, state="CLOSED_PENDING_RESULT",
                last_error="OKX подтвердил отсутствие позиции и открытых заявок; ожидается итог YES/NO",
            )
            send_admin(
                f"ℹ️ <b>Старая сделка #{trade_id} закрыта на бирже</b>\n"
                "OKX подтвердил отсутствие позиции и открытых заявок. "
                "Новый вход этого периода разрешён; статистика обновится после публикации результата."
            )
            return False
        update_trade(trade_id, state="SETTLING",
                     last_error="Событие истекло, но OKX ещё показывает позицию/заявку")
        return True

    try:
        filled_size = Decimal(str(trade.get("acc_fill_sz") or "0"))
    except (InvalidOperation, TypeError):
        update_trade(trade_id, state="UNKNOWN", last_error="Некорректное количество исполненных контрактов")
        return True
    if not filled_size.is_finite() or filled_size < 0:
        update_trade(trade_id, state="UNKNOWN", last_error="Некорректное количество исполненных контрактов")
        return True
    if filled_size <= 0:
        # An order with no confirmed fills must not be treated as a loss.
        update_trade(trade_id, state="NO_FILL", result="NO_FILL", last_error="")
        record_closed_legacy_trade(trade, "NO_FILL")
        send_admin("ℹ️ Событие истекло, но исполнение заявки не подтверждено. Сделка закрыта как NO_FILL и записана в журнал.")
        return False

    won = winning_outcome == str(trade["outcome"]).lower()
    result_label = "WIN" if won else "LOSS"
    update_trade(trade_id, state="SETTLED", result=result_label, last_error="")
    accounting = record_closed_legacy_trade(trade, result_label)
    average_price_raw = trade.get("avg_px") or trade.get("order_px") or "0"
    try:
        average_price = Decimal(str(average_price_raw))
        if not average_price.is_finite() or average_price < 0:
            raise InvalidOperation
        estimated_cost = filled_size * average_price
        fill_summary = (
            f"Исполнено: {filled_size} контрактов\n"
            f"Средняя цена: {average_price} USDT\n"
            f"Стоимость исполнения: примерно {estimated_cost.normalize()} USDT (без комиссий)\n"
        )
    except (InvalidOperation, TypeError):
        fill_summary = f"Исполнено контрактов: {filled_size}\n"
    send_admin(
        f"{'🟢' if won else '🔴'} <b>Событие рассчитано: {'НАПРАВЛЕНИЕ ВЕРНО' if won else 'НАПРАВЛЕНИЕ НЕВЕРНО'}</b>\n"
        f"Рынок: <code>{html.escape(str(trade['inst_id']))}</code>\n"
        f"Выбрано: <b>{html.escape(str(trade['outcome']).upper())}</b>\n"
        f"Результат OKX: <b>{winning_outcome.upper()}</b>\n"
        f"{fill_summary}"
        f"Валовый PnL: {accounting['pnl']:+.6f} USDT (без комиссий).\n"
        "Комиссии биржи не включены в оценку.\n"
        "Предыдущая позиция рассчитана. Следующий вход возможен, если бот не остановлен.",
    )
    return False


def reconcile_active_pair(duration_min: Optional[int] = None) -> bool:
    """Reconcile both UP/DOWN legs independently; keep both live until expiry."""
    pair = active_pair(duration_min)
    if not pair:
        return False
    pair_id = int(pair["id"])
    if str(pair.get("state", "")).upper() == "PREPARED":
        # PREPARED is committed before entering SUBMITTING; therefore no HTTP
        # placement call has begun and it is safe to release after a crash/Stop.
        mark_pair_no_fill(pair_id, "PROCESS_STOPPED_BEFORE_SUBMIT")
        return False
    orders = pair_orders(pair_id)
    if len(orders) != 2:
        update_pair(pair_id, state="UNKNOWN", last_error="В БД пары отсутствуют две заявки")
        return True

    now_ms = int(time.time() * 1000) + int(getattr(okx, "server_time_offset_ms", 0))
    exp_ms = int(pair["exp_time_ms"])
    was_double_exposure = str(pair.get("state", "")).upper() == "DOUBLE_EXPOSURE"
    double_alert_sent = False
    terminal = {"FILLED", "CANCELED", "CANCELED_PARTIAL", "REJECTED", "NO_FILL"}
    # Detect an early-expired event before processing orders so any remaining
    # live quantity is canceled immediately, even when expTime is still ahead.
    settled_market = None
    winning = None
    market_is_expired = False
    market_state = ""
    try:
        expired_markets = okx.public_markets(
            str(pair["series_id"]), "expired", str(pair["event_id"])
        )
        settled_market = next(
            (m for m in expired_markets if str(m.get("instId", "")) == str(pair["inst_id"])),
            None,
        )
        if settled_market is None:
            # Some OKX gateways lag on the eventId + state=expired index.
            # Query the exact instrument before leaving the pair in SETTLING.
            settled_market = okx.public_market_by_inst_id(
                str(pair["series_id"]), str(pair["inst_id"])
            )
        market_state = str((settled_market or {}).get("state", "")).lower()
        market_is_expired = market_state == "expired"
        winning = parse_settlement_outcome(settled_market) if settled_market else None
    except Exception as settlement_lookup_exc:
        log.debug("Early settlement lookup unavailable pair=%s: %s",
                  pair_id, settlement_lookup_exc)
        # Retry through the exact instId endpoint even if the eventId/state
        # query itself failed (regional gateways can lag or reject stale indexes).
        try:
            settled_market = okx.public_market_by_inst_id(
                str(pair["series_id"]), str(pair["inst_id"])
            )
            market_state = str((settled_market or {}).get("state", "")).lower()
            market_is_expired = market_state == "expired"
            winning = parse_settlement_outcome(settled_market) if settled_market else None
        except Exception as exact_lookup_exc:
            log.warning("Exact settlement lookup unavailable pair=%s: %s",
                        pair_id, exact_lookup_exc)
    market_can_reconcile = now_ms >= exp_ms or market_state in ("settling", "expired")
    refreshed = []
    for order in orders:
        state = str(order["state"]).upper()
        # Validate persisted fill quantity even when the exchange history endpoint
        # no longer returns a terminal order. A corrupt/NaN/negative DB value must
        # never be interpreted as zero and accidentally release a live exposure.
        try:
            saved_fill = Decimal(str(order.get("acc_fill_sz", "0") or "0"))
            if not saved_fill.is_finite() or saved_fill < 0:
                raise InvalidOperation
        except (InvalidOperation, TypeError, ValueError):
            update_pair_order(int(order["id"]), state="UNKNOWN",
                              last_error="В SQLite сохранён некорректный объём исполнения; требуется сверка")
            refreshed.append({**order, "state": "UNKNOWN"})
            continue
        if state in ("FILLED", "PARTIAL", "CANCELED_PARTIAL") and saved_fill == 0:
            # These states imply a positive cumulative fill. A stale/corrupt zero
            # must be recovered from OKX history, never counted as NO_FILL.
            state = "UNKNOWN"
            order = {**order, "state": "UNKNOWN"}
            update_pair_order(
                int(order["id"]), state="UNKNOWN",
                last_error="Состояние заявки подразумевает исполнение, но в SQLite accFillSz=0; требуется сверка с OKX",
            )
        # Even if the DB has a terminal state, refresh filled/canceled orders
        # through history only when necessary; persisted fills are durable.
        details = None
        try:
            details = okx.order_details(
                str(pair["inst_id"]),
                ord_id=str(order["ord_id"]) if order.get("ord_id") else None,
                cl_ord_id=str(order["cl_ord_id"]),
            )
        except Exception as exc:
            if state in terminal:
                # A known terminal result must not be downgraded just because
                # OKX no longer serves it from the live-order endpoint.
                refreshed.append(order)
                continue
            if market_can_reconcile:
                try:
                    details = okx.order_history(
                        str(pair["inst_id"]),
                        ord_id=str(order["ord_id"]) if order.get("ord_id") else None,
                        cl_ord_id=str(order["cl_ord_id"]),
                        mode_override=record_trade_mode(pair),
                    )
                except Exception as hist_exc:
                    update_pair_order(int(order["id"]), state="UNKNOWN",
                                      last_error=str(hist_exc)[:500])
                    log.warning("Pair order history failed pair=%s: %s", pair_id, hist_exc)
                    refreshed.append({**order, "state": "UNKNOWN"})
                    continue
            else:
                try:
                    details = okx.find_pending_order(
                        str(pair["inst_id"]),
                        ord_id=str(order["ord_id"]) if order.get("ord_id") else None,
                        cl_ord_id=str(order["cl_ord_id"]),
                    )
                except Exception as pending_exc:
                    log.warning("Pending lookup failed after details error pair=%s order=%s: %s",
                                pair_id, order["id"], pending_exc)
                if details is None:
                    update_pair_order(int(order["id"]), state="UNKNOWN", last_error=str(exc)[:500])
                    refreshed.append({**order, "state": "UNKNOWN"})
                    continue

        if details is None:
            try:
                details = okx.find_pending_order(
                    str(pair["inst_id"]),
                    ord_id=str(order["ord_id"]) if order.get("ord_id") else None,
                    cl_ord_id=str(order["cl_ord_id"]),
                )
            except Exception as pending_exc:
                log.warning("Pending-order lookup failed pair=%s order=%s: %s",
                            pair_id, order["id"], pending_exc)
        if details is None and market_can_reconcile:
            try:
                details = okx.order_history(
                    str(pair["inst_id"]),
                    ord_id=str(order["ord_id"]) if order.get("ord_id") else None,
                    cl_ord_id=str(order["cl_ord_id"]),
                    mode_override=record_trade_mode(pair),
                )
            except Exception as hist_exc:
                update_pair_order(int(order["id"]), state="UNKNOWN",
                                  last_error=str(hist_exc)[:500])
                refreshed.append({**order, "state": "UNKNOWN"})
                continue

        if details:
            exchange_state = str(details.get("state", "")).lower()
            filled = str(details.get("accFillSz", "0") or "0")
            avg_px = str(details.get("avgPx", "") or details.get("fillPx", "") or order.get("avg_px", ""))
            try:
                reported_fill = Decimal(filled)
                filled_n, stale_fill_snapshot = merge_cumulative_fill(
                    order.get("acc_fill_sz", "0"), reported_fill
                )
                if stale_fill_snapshot:
                    # Do not let a lagging OKX snapshot erase a previously
                    # confirmed partial fill or its corresponding average price.
                    avg_px = str(order.get("avg_px") or avg_px)
                filled = format(filled_n, "f")
            except (InvalidOperation, TypeError, ValueError):
                update_pair_order(int(order["id"]), state="UNKNOWN",
                                  last_error="Некорректный accFillSz от OKX")
                refreshed.append({**order, "state": "UNKNOWN"})
                continue
            ord_id = str(details.get("ordId") or order.get("ord_id") or "")
            if exchange_state == "filled" and reported_fill <= 0 and not (
                    str(order.get("state", "")).upper() == "FILLED" and filled_n > 0):
                # Keep the second leg working. Do not infer a fill quantity
                # and do not cancel the opposite order from an inconsistent snapshot.
                update_pair_order(
                    int(order["id"]), state="UNKNOWN",
                    last_error="OKX сообщил state=filled, но accFillSz не положительный; требуется повторная сверка",
                )
                refreshed.append({**order, "state": "UNKNOWN"})
                continue
            if exchange_state == "filled":
                state = "FILLED"
            elif exchange_state in ("canceled", "cancelled", "mmp_canceled"):
                state = "CANCELED_PARTIAL" if filled_n > 0 else "CANCELED"
            elif exchange_state == "rejected":
                state = "REJECTED"
            elif exchange_state in ("live", "partially_filled"):
                state = "PARTIAL" if filled_n > 0 else "OPEN"
            else:
                state = "UNKNOWN"
            update_pair_order(int(order["id"]), ord_id=ord_id or None, state=state,
                              acc_fill_sz=filled, avg_px=avg_px, last_error="")
            order = {**order, "ord_id": ord_id, "state": state,
                     "acc_fill_sz": filled, "avg_px": avg_px}
        elif state not in terminal:
            update_pair_order(int(order["id"]), state="UNKNOWN",
                              last_error="Заявка не найдена в API/истории; повтор не выполняется")
            order = {**order, "state": "UNKNOWN"}
        refreshed.append(order)

    # Both submitted legs remain independent. A fill on UP never cancels DOWN,
    # and a fill on DOWN never cancels UP. Only report double exposure if both
    # directions have a confirmed positive cumulative fill.
    filled_orders = []
    for order in refreshed:
        try:
            if Decimal(str(order.get("acc_fill_sz") or "0")) > 0:
                filled_orders.append(order)
        except (InvalidOperation, TypeError):
            pass

    # Ignore pre-existing cancel_requested flags before expiry. Older builds
    # used this flag for opposite-leg cancellation after the first fill; replaying
    # it here would silently cancel a still-valid second side after deployment.

    if filled_orders:
        directions = {str(o["direction"]) for o in filled_orders}
        both_filled = len(directions) > 1
        update_pair(
            pair_id,
            state="DOUBLE_EXPOSURE" if both_filled else "FILLED",
            winner_direction="BOTH" if both_filled else next(iter(directions)),
        )
        if both_filled and not was_double_exposure and not double_alert_sent:
            send_admin(
                f"🚨 <b>КРИТИЧЕСКАЯ СИТУАЦИЯ: исполнены обе стороны пары #{pair_id}</b>\\n"
                "UP и DOWN имеют подтверждённое исполнение. Обе позиции будут отдельно сверены до расчёта."
            )

    # At event expiry, cancel any still-live remainder and wait for confirmation.
    if market_can_reconcile:
        for order in refreshed:
            if str(order["state"]).upper() in ("OPEN", "PARTIAL", "UNKNOWN"):
                order_row_id = int(order["id"])
                # Send the expiry cancel once, then retry at a bounded interval
                # if OKX still reports the order live. Persist the timestamp so a
                # Railway restart does not reset the retry throttle.
                cancel_flag = int(order.get("cancel_requested") or 0)
                cancel_age = seconds_since_iso(order.get("cancel_requested_at"))
                if cancel_flag != 1 or cancel_age >= 10.0:
                    cancel_at = utc_now_iso()
                    update_pair_order(
                        order_row_id, cancel_requested=1, cancel_requested_at=cancel_at
                    )
                    try:
                        okx.cancel_event_order(
                            str(pair["inst_id"]),
                            ord_id=str(order["ord_id"]) if order.get("ord_id") else None,
                            cl_ord_id=str(order["cl_ord_id"]),
                        )
                    except Exception as exc:
                        log.warning("Expiry cancel pending pair=%s order=%s: %s", pair_id, order["id"], exc)
                try:
                    details = okx.order_details(
                        str(pair["inst_id"]),
                        ord_id=str(order["ord_id"]) if order.get("ord_id") else None,
                        cl_ord_id=str(order["cl_ord_id"]),
                    )
                    if details:
                        st = str(details.get("state", "")).lower()
                        fs = str(details.get("accFillSz", "0") or "0")
                        reported_fs = Decimal(fs)
                        fsn, stale_fs = merge_cumulative_fill(order.get("acc_fill_sz", "0"), reported_fs)
                        fs = format(fsn, "f")
                        fs_avg = (str(order.get("avg_px") or details.get("avgPx") or "")
                                  if stale_fs else str(details.get("avgPx") or order.get("avg_px") or ""))
                        if st in ("canceled", "cancelled", "mmp_canceled"):
                            st = "CANCELED_PARTIAL" if fsn > 0 else "CANCELED"
                        elif st == "filled":
                            st = "FILLED" if reported_fs > 0 else "UNKNOWN"
                        else:
                            st = "OPEN" if fsn == 0 else "PARTIAL"
                        update_pair_order(int(order["id"]), state=st, acc_fill_sz=fs,
                                          avg_px=fs_avg)
                        order.update({"state": st, "acc_fill_sz": fs, "avg_px": fs_avg})
                except Exception as exc:
                    update_pair_order(int(order["id"]), state="UNKNOWN", last_error=str(exc)[:500])

    # Re-read durable states after cancellation attempts and validate fills again.
    orders = pair_orders(pair_id)
    filled_directions: set[str] = set()
    fill_data_valid = True
    for order in orders:
        try:
            quantity = Decimal(str(order.get("acc_fill_sz") or "0"))
            if not quantity.is_finite() or quantity < 0:
                raise InvalidOperation
            if quantity > 0:
                filled_directions.add(str(order.get("direction", "")).lower())
        except (InvalidOperation, TypeError, ValueError):
            fill_data_valid = False
            break
    if any(str(o["state"]).upper() not in terminal for o in orders):
        if fill_data_valid and market_can_reconcile:
            try:
                instrument_flat = okx.event_instrument_is_flat(str(pair["inst_id"]))
            except Exception as flat_check_exc:
                instrument_flat = False
                log.warning("Unknown pair flat check failed pair=%s: %s", pair_id, flat_check_exc)
            if instrument_flat:
                # Make the released pair visible in the ledger as an audit item,
                # without treating unknown fills as executed or adding PnL.
                record_closed_pair(pair, orders, None, "PENDING_AUDIT")
                update_pair(
                    pair_id, state="CLOSED_PENDING_AUDIT",
                    last_error="OKX подтвердил отсутствие позиции и открытых заявок; ожидается восстановление истории заявок",
                )
                send_admin(
                    f"ℹ️ <b>Пара #{pair_id} больше не блокирует входы</b>\n"
                    "OKX подтвердил отсутствие позиции и открытых заявок. История обеих заявок будет сверяться отдельно; статистика не запишет неподтверждённое исполнение."
                )
                return False
        if not fill_data_valid:
            next_state = "UNKNOWN"
        elif len(filled_directions) > 1:
            next_state = "DOUBLE_EXPOSURE"
        else:
            next_state = "FILLED" if filled_directions else "UNKNOWN"
        update_pair(pair_id, state=next_state,
                    last_error=("Некорректный объём исполнения в SQLite; требуется сверка"
                                if not fill_data_valid else str(pair.get("last_error") or "")))
        return True
    if not fill_data_valid:
        update_pair(pair_id, state="UNKNOWN",
                    last_error="Некорректный объём исполнения в SQLite; требуется сверка")
        return True

    has_fills = bool(filled_directions)
    if not has_fills:
        record_closed_pair(pair, orders, None, "NO_FILL")
        update_pair(pair_id, state="NO_FILL", last_error="")
        send_admin(f"ℹ️ Пара #{pair_id} завершилась без исполнения обеих заявок. Запись добавлена в журнал закрытых сделок.")
        return False
    # Prefer the official YES/NO outcome. If the result feed is delayed, do not
    # block this timeframe forever: after an expired market, release the entry
    # lock only when OKX confirms BOTH zero position and zero pending orders for
    # this exact instrument. Keep the pair for later accounting backfill.
    if winning is None:
        if market_can_reconcile:
            try:
                instrument_flat = okx.event_instrument_is_flat(str(pair["inst_id"]))
            except Exception as flat_check_exc:
                instrument_flat = False
                log.warning("Could not verify flat EVENTS instrument pair=%s: %s",
                            pair_id, flat_check_exc)
            if instrument_flat:
                # The position is closed and executions are already confirmed.
                # Put it into the ledger now as pending; never wait for the public
                # settlement feed just to make the trade visible in accounting.
                record_closed_pair(pair, orders, None, "PENDING_RESULT")
                update_pair(
                    pair_id, state="CLOSED_PENDING_RESULT",
                    last_error="OKX подтвердил отсутствие позиции и открытых заявок; ожидается итог YES/NO",
                )
                send_admin(
                    f"ℹ️ <b>Пара #{pair_id} закрыта на бирже</b>\n"
                    "OKX подтвердил отсутствие позиции и открытых заявок. "
                    "Новый вход этого периода разрешён; итог сделки будет добавлен в статистику после публикации результата."
                )
                return False
            update_pair(pair_id, state="SETTLING",
                        last_error="Событие истекло, но OKX ещё показывает позицию/заявку либо не подтвердил их отсутствие")
        else:
            filled_count = sum(
                1 for o in orders
                if Decimal(str(o.get("acc_fill_sz") or "0")) > 0
            )
            update_pair(pair_id, state="DOUBLE_EXPOSURE" if filled_count > 1 else "FILLED",
                        last_error="")
        return True

    reports = []
    for order in orders:
        fill = Decimal(str(order.get("acc_fill_sz") or "0"))
        if fill <= 0:
            continue
        avg = Decimal(str(order.get("avg_px") or order.get("order_px") or "0"))
        won = str(order["outcome"]).lower() == winning
        reports.append(
            f"{str(order['direction']).upper()}: {'WIN' if won else 'LOSS'}, "
            f"{fill} контрактов × {avg} USDT"
        )
    accounting = record_closed_pair(pair, orders, winning, "SETTLED")
    final_state = "SETTLED"
    winning_direction = "UP" if str(winning).lower() == "yes" else "DOWN"
    update_pair(pair_id, state=final_state, winner_direction=winning_direction, last_error="")
    send_admin(
        f"{'🚨' if len(reports) > 1 else '📊'} <b>Пара #{pair_id} рассчитана</b>\n"
        f"Результат OKX: <b>{winning.upper()}</b>\n" +
        ("\n".join(reports) if reports else "Нет исполненных контрактов.") +
        f"\nЗатраты: {accounting['cost']:.6f} USDT · выплата: {accounting['payout']:.6f} USDT"
        f"\nВаловый PnL: <b>{accounting['pnl']:+.6f} USDT</b> (без комиссий)."
        "\nЗапись сохранена в журнал закрытых сделок. Новый вход возможен, если бот включён."
    )
    return False


def timeframe_worker_loop(duration: int) -> None:
    """Run one isolated lifecycle for one timeframe (5m or 15m)."""
    if duration not in (5, 15):
        raise ValueError("Timeframe worker supports only 5m and 15m")
    last_error_notification = 0.0
    last_background_recovery = 0.0
    background_recovery_interval = 15.0
    retry_delay = max(1.0, float(cfg.POLL_INTERVAL_SECONDS))
    max_retry_delay = 30.0
    while not SHUTDOWN_EVENT.is_set():
        cycle_failed = False
        try:
            # Audit/history and published-result recovery are non-blocking queues.
            # Poll them less frequently to avoid hammering OKX when an old order
            # is temporarily absent from both history endpoints. Active pair
            # reconciliation and next-entry checks still run every poll cycle.
            now_recovery = time.monotonic()
            if now_recovery - last_background_recovery >= background_recovery_interval:
                resolve_closed_pending_audits(duration)
                resolve_pending_pair_results(duration)
                last_background_recovery = now_recovery
            # This thread reconciles only its own pair. A slow 5m order lookup
            # cannot delay 15m reconciliation or its next-entry discovery.
            reconcile_active_pair(duration)
            if get_setting(f"run_{duration}") == "1" and not active_pair(duration) and not active_trade(duration):
                submit_new_trade(duration)
        except Exception as exc:
            cycle_failed = True
            log.exception("%sm timeframe worker cycle failed", duration)
            # Previously only OKXError from submit_new_trade reached Telegram;
            # SQLite/config/runtime errors were silently visible only in Railway.
            # Notify for every failure, but rate-limit each timeframe separately.
            now = time.time()
            if now - last_error_notification > 300:
                try:
                    send_admin(
                        f"⚠️ <b>Вход/сверка {duration}м не выполнены</b>\n"
                        f"{html.escape(str(exc)[:700])}\n"
                        "Проверь журнал Railway. Новая заявка не будет отправлена, пока причина ошибки не устранена."
                    )
                    last_error_notification = now
                except Exception:
                    log.exception("Could not notify admin about %sm worker failure", duration)
        if cycle_failed:
            delay = retry_delay
            retry_delay = min(max_retry_delay, retry_delay * 2.0)
        else:
            delay = max(1, int(cfg.POLL_INTERVAL_SECONDS))
            retry_delay = delay
        SHUTDOWN_EVENT.wait(delay)


def legacy_reconciliation_loop() -> None:
    """Keep compatibility with unresolved one-leg trades created by old builds."""
    retry_delay = max(1.0, float(cfg.POLL_INTERVAL_SECONDS))
    while not SHUTDOWN_EVENT.is_set():
        failed = False
        try:
            if active_trade():
                reconcile_legacy_trade()
        except Exception:
            failed = True
            log.exception("Legacy trade reconciliation cycle failed")
        if failed:
            delay = retry_delay
            retry_delay = min(30.0, retry_delay * 2.0)
        else:
            delay = max(1, int(cfg.POLL_INTERVAL_SECONDS))
            retry_delay = delay
        SHUTDOWN_EVENT.wait(delay)


def reconcile_active_trade() -> bool:
    """Compatibility helper for tests/manual diagnostics; not used by workers."""
    unresolved = False
    for duration in (5, 15):
        if active_pair(duration):
            unresolved = reconcile_active_pair(duration) or unresolved
    if active_trade():
        unresolved = reconcile_legacy_trade() or unresolved
    return unresolved


def startup_notice() -> None:
    auto_resume = config_bool("AUTO_RESUME_ON_RESTART", False)
    open_close_confirmed = config_bool("EVENT_CONTRACTS_OPEN_CLOSE_MODE_CONFIRMED", False)
    msg = (
        "🤖 <b>OKX BTC Event Contracts bot запущен</b>\n"
        f"Режим: <b>{mode_label()}</b>\n"
        "Стратегия: периоды 5м и 15м включаются независимо и могут работать одновременно. Для каждого периода используются собственные сумма и цена; внутри каждого периода отправляются две пассивные лимитки UP и DOWN. Исполнение одной стороны не отменяет вторую: обе заявки сопровождаются независимо до закрытия/экспирации события.\n"
        "Каждый период имеет отдельный цикл поиска и сопровождения, а SQLite хранит состояние каждой пары. Отключение периода запрещает новые входы, но не прекращает сопровождение уже открытых заявок/позиций.\n"
        "Сумма применяется отдельно к каждой стороне; две заявки одного периода могут резервировать до 2× суммы. При одновременной работе 5м и 15м суммарная нагрузка может быть выше.\n"
        f"Автопродолжение после перезапуска: {'включено' if auto_resume else 'выключено'}.\n\n"
        "Важно: для одновременного удержания UP и DOWN требуется Open/Close Mode в OKX. "
        f"Подтверждение режима: {'есть' if open_close_confirmed else 'НЕТ — Start заблокирован'}.\n"
        "Доступность Event Contracts зависит от региона и конкретного аккаунта OKX."
    )
    send_admin(msg, keyboard=False)
    send_admin("🎛 <b>Панель управления</b>\nНастройки и переключатели находятся в кнопках под этим сообщением.", keyboard=True)
    try:
        bot.send_message(
            int(cfg.TELEGRAM_ADMIN_ID),
            "🎛 Полная клавиатура управления закреплена внизу чата.",
            reply_markup=main_reply_keyboard(),
        )
    except Exception:
        log.exception("Не удалось показать постоянную клавиатуру учёта")


def main() -> None:
    log.info("Loaded config module from: %s", getattr(cfg, "__file__", "<unknown>"))
    # Acquire BEFORE starting any worker or making Telegram requests. The lock
    # file must live on the same persistent Railway Volume as the SQLite DB.
    acquire_single_instance_lock()
    log.info("Single-instance lock acquired; pid=%s", os.getpid())
    init_db()
    backfill_closed_history()
    # Fail-safe restart policy: do not resume opening new trades after a Railway
    # deploy/restart unless AUTO_RESUME_ON_RESTART=true is explicitly configured.
    if not config_bool("AUTO_RESUME_ON_RESTART", False):
        with ENTRY_LOCK:
            stop_all_timeframes()
        log.info("Auto-resume disabled: new entries remain stopped after restart")
    # Read persisted trade_mode only after SQLite initialization, then validate
    # credentials for that exact mode before starting the worker or polling.
    require_config()
    # Try to align signed-request timestamps before trading. If OKX is temporarily
    # unreachable, keep Telegram controls online; private trading calls fail closed
    # until a server-time sync succeeds.
    try:
        okx.sync_server_time()
    except Exception as exc:
        log.warning("Initial OKX time sync failed; trading will remain blocked until sync: %s", exc)
    log.info("Telegram panel initialized; trade_mode=%s; DB=%s", current_trade_mode(), DB_PATH)
    workers = [
        threading.Thread(target=timeframe_worker_loop, args=(5,), name="okx-event-worker-5m", daemon=True),
        threading.Thread(target=timeframe_worker_loop, args=(15,), name="okx-event-worker-15m", daemon=True),
        threading.Thread(target=legacy_reconciliation_loop, name="okx-event-legacy-reconciler", daemon=True),
    ]
    for worker in workers:
        worker.start()
    try:
        startup_notice()
        # Exactly one polling loop is allowed in this process. A 409 here means
        # another process outside this shared-volume lock is using the same token.
        bot.infinity_polling(skip_pending=True, timeout=30, long_polling_timeout=30)
    except telebot.apihelper.ApiTelegramException as exc:
        error_code = getattr(exc, "error_code", None)
        if error_code == 409:
            log.critical(
                "Telegram polling conflict (409): another process is using this bot token. "
                "Stop every other Railway deployment/replica and any local copy."
            )
            raise
        raise
    finally:
        SHUTDOWN_EVENT.set()
        # Up to three safe GET attempts can each consume connect + read timeout.
        join_timeout = max(60, 3 * (min(5, int(cfg.HTTP_TIMEOUT_SECONDS)) + int(cfg.HTTP_TIMEOUT_SECONDS)) + 5)
        for worker in workers:
            worker.join(timeout=join_timeout)
        still_alive = [worker.name for worker in workers if worker.is_alive()]
        if still_alive:
            # Do not close a requests.Session while a daemon worker is still
            # inside its request; process teardown will release remaining sockets.
            log.error("Workers did not stop before shutdown timeout: %s", ", ".join(still_alive))
        else:
            okx.close_sessions()
        release_single_instance_lock()


if __name__ == "__main__":
    main()
