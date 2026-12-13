# ==============================================================================
# ГЛАВА 1. ИМПОРТЫ, КОНСТАНТЫ И МОДЕЛИ ДАННЫХ
# ==============================================================================
# cloudflared tunnel --url http://localhost:8000
import asyncio
import hashlib
import hmac
from html import escape
import json
import logging
import mimetypes
import os
import re
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, Optional
from urllib.parse import parse_qsl, quote_plus
import traceback
import aiosqlite
import httpx
import uvicorn
from aiogram import Bot, Dispatcher, F, types
from aiogram.filters import Command
from aiogram.types import BufferedInputFile, InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from google import genai
from google.genai import types as genai_types
from pydantic import BaseModel, ConfigDict, Field
from dotenv import load_dotenv
load_dotenv()
logging.basicConfig(level=logging.INFO, stream=sys.stdout, force=True)
logger = logging.getLogger(__name__)

# ==============================================================================
# КОНФИГУРАЦИЯ (МЕНЯТЬ ТОЛЬКО ЭТИ ПЕРЕМЕННЫЕ)
# ==============================================================================
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
if not BOT_TOKEN:
    raise RuntimeError("Не задана переменная окружения BOT_TOKEN")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
WEBAPP_URL = os.getenv("WEBAPP_URL", "").rstrip("/")
BOT_USERNAME = os.getenv("BOT_USERNAME", "")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "")
AERODATABOX_RAPIDAPI_KEY= os.getenv("AERODATABOX_RAPIDAPI_KEY", "")
MINI_APP_SHORT_NAME = os.getenv("MINI_APP_SHORT_NAME", "")

DB_PATH = os.getenv("DB_PATH", str(Path(__file__).with_name("trips.db")))
Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
SHOW_DEBUG = False
# ==============================================================================

WEEKDAYS_RU = ["пн", "вт", "ср", "чт", "пт", "сб", "вс"]
MONTHS_RU = [
    "янв", "фев", "мар", "апр", "май", "июн",
    "июл", "авг", "сен", "окт", "ноя", "дек",
]

TYPE_LABELS = {
    "hotel": "🏨",
    "flight": "✈️",
    "cruise": "🚢",
    "train_bus": "🚆",
    "transfer": "🚕",
    "activity": "🎟️",
}
SUMMARY_TYPE_LABELS = {
    "hotel": "Отель 🏨",
    "flight": "Перелет ✈️",
    "cruise": "Круиз 🚢",
    "train_bus": "Поезд / автобус 🚆",
    "transfer": "Трансфер 🚕",
    "activity": "Мероприятие 🎟️",
}


def _norm_emoji(s: str) -> str:
    return (s or "").replace("\ufe0f", "").strip()

TRIGGER_REACTION = _norm_emoji("⚡")

class ParsedEvent(BaseModel):
    event_type: str = "activity"
    title: str = ""
    start_time: str = ""
    end_time: str = ""
    location: str = ""
    origin_code: str = ""
    dest_location: str = ""
    dest_code: str = ""
    terminal: str = ""
    arrival_terminal: str = ""
    gate: str = ""
    seat: str = ""
    boarding_door: str = ""
    duration: str = ""
    carrier: str = ""
    aircraft_or_vessel: str = ""
    booking_code: str = ""
    flight_number: str = ""
    notes: str = ""


class AnalyzeGapsRequest(BaseModel):
    chat_id: int


class DatabaseActionRequest(BaseModel):
    chat_id: int


class EventEditRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_type: Literal["hotel", "flight", "cruise", "train_bus", "transfer", "activity"] | None = None
    title: str | None = Field(default=None, max_length=500)
    start_time: str | None = Field(default=None, max_length=32)
    end_time: str | None = Field(default=None, max_length=32)
    location: str | None = Field(default=None, max_length=500)
    origin_code: str | None = Field(default=None, max_length=100)
    dest_location: str | None = Field(default=None, max_length=500)
    dest_code: str | None = Field(default=None, max_length=100)
    terminal: str | None = Field(default=None, max_length=100)
    arrival_terminal: str | None = Field(default=None, max_length=100)
    gate: str | None = Field(default=None, max_length=100)
    seat: str | None = Field(default=None, max_length=100)
    boarding_door: str | None = Field(default=None, max_length=100)
    duration: str | None = Field(default=None, max_length=100)
    carrier: str | None = Field(default=None, max_length=300)
    aircraft_or_vessel: str | None = Field(default=None, max_length=300)
    booking_code: str | None = Field(default=None, max_length=200)
    flight_number: str | None = Field(default=None, max_length=100)
    notes: str | None = Field(default=None, max_length=4000)
    reason: str | None = Field(default=None, max_length=4000)
    display_file_ids: list[str] | None = Field(default=None, max_length=50)
    merge_event_id: int | None = Field(default=None, gt=0)


bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()
app = FastAPI(title="Trip Timeline Mini App")
gemini_client = genai.Client(
    api_key=GEMINI_API_KEY,
    http_options=genai_types.HttpOptions(api_version="v1beta"),
)

@app.api_route("/health", methods=["GET", "HEAD"])
async def health():
    return {"status": "ok"}


MAX_INIT_DATA_AGE_SECONDS = 30 * 60
RAW_MESSAGE_RETENTION_DAYS = 60
MAX_DATABASE_BACKUP_SIZE_BYTES = 20 * 1024 * 1024
RESTORE_CONFIRMATION_TTL_SECONDS = 5 * 60
_API_RATE_LIMITS = {"analyze-gaps": 30, "refresh": 10, "backup": 60}
_api_request_times: dict[tuple[int, str], float] = {}


def validate_telegram_init_data(init_data: str) -> dict[str, Any]:
    if not init_data or len(init_data) > 8192:
        raise HTTPException(status_code=401, detail="Invalid Telegram authorization")

    try:
        pairs = parse_qsl(init_data, keep_blank_values=True, max_num_fields=50)
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise ValueError("Duplicate initData fields")
        supplied_hash = fields.pop("hash")
        data_check_string = "\n".join(f"{key}={value}" for key, value in sorted(fields.items()))
        secret_key = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
        expected_hash = hmac.new(secret_key, data_check_string.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected_hash, supplied_hash.lower()):
            raise ValueError("Invalid initData signature")

        auth_date = int(fields["auth_date"])
        now = int(time.time())
        if auth_date > now + 30 or now - auth_date > MAX_INIT_DATA_AGE_SECONDS:
            raise ValueError("Expired initData")

        user = json.loads(fields["user"])
        if not isinstance(user, dict) or isinstance(user.get("id"), bool):
            raise ValueError("Invalid Telegram user")
        user_id = int(user["id"])
        if user_id <= 0:
            raise ValueError("Invalid Telegram user")
        user["id"] = user_id
        return user
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        raise HTTPException(status_code=401, detail="Invalid or expired Telegram authorization")


def authenticate_mini_app_request(request: Request) -> dict[str, Any]:
    return validate_telegram_init_data(request.headers.get("X-Telegram-Init-Data", ""))


async def authorize_chat_access(chat_id: int, user_id: int) -> None:
    if chat_id == user_id:
        return
    if chat_id > 0:
        raise HTTPException(status_code=403, detail="Access to this chat is not allowed")

    try:
        member = await bot.get_chat_member(chat_id, user_id)
    except Exception as exc:
        logger.warning("Could not verify group admin chat=%s user=%s: %s", chat_id, user_id, exc)
        raise HTTPException(status_code=403, detail="Group administrator access required")

    status = getattr(member.status, "value", member.status)
    if status not in {"administrator", "creator"}:
        raise HTTPException(status_code=403, detail="Group administrator access required")


def enforce_api_rate_limit(user_id: int, action: str) -> None:
    cooldown = _API_RATE_LIMITS[action]
    now = time.monotonic()
    key = (user_id, action)
    previous = _api_request_times.get(key)
    if previous is not None and now - previous < cooldown:
        retry_after = max(1, int(cooldown - (now - previous)))
        raise HTTPException(
            status_code=429,
            detail="Please wait before repeating this operation",
            headers={"Retry-After": str(retry_after)},
        )
    _api_request_times[key] = now
    if len(_api_request_times) > 10000:
        expired = [key for key, timestamp in _api_request_times.items() if now - timestamp > 3600]
        for expired_key in expired:
            del _api_request_times[expired_key]


def event_contains_file_id(event: dict[str, Any], file_id: str) -> bool:
    for field in ("file_id", "source_file_id"):
        if str(event.get(field) or "") == file_id:
            return True
    for field in ("file_ids", "source_file_ids_json"):
        try:
            values = json.loads(event.get(field) or "[]")
        except (TypeError, json.JSONDecodeError):
            continue
        if isinstance(values, list) and file_id in {str(value) for value in values}:
            return True
    return False


# ==============================================================================
# ГЛАВА 2. БАЗА ДАННЫХ И МИГРАЦИИ
# ==============================================================================
async def init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                event_type TEXT NOT NULL DEFAULT 'activity',
                title TEXT NOT NULL DEFAULT '',
                start_time TEXT NOT NULL DEFAULT '',
                end_time TEXT NOT NULL DEFAULT '',
                location TEXT NOT NULL DEFAULT '',
                origin_code TEXT NOT NULL DEFAULT '',
                dest_location TEXT NOT NULL DEFAULT '',
                dest_code TEXT NOT NULL DEFAULT '',
                terminal TEXT NOT NULL DEFAULT '',
                arrival_terminal TEXT NOT NULL DEFAULT '',
                gate TEXT NOT NULL DEFAULT '',
                seat TEXT NOT NULL DEFAULT '',
                boarding_door TEXT NOT NULL DEFAULT '',
                duration TEXT NOT NULL DEFAULT '',
                carrier TEXT NOT NULL DEFAULT '',
                aircraft_or_vessel TEXT NOT NULL DEFAULT '',
                booking_code TEXT NOT NULL DEFAULT '',
                flight_number TEXT NOT NULL DEFAULT '',
                notes TEXT NOT NULL DEFAULT '',
                raw_text TEXT NOT NULL DEFAULT '',
                file_id TEXT NOT NULL DEFAULT '',
                file_ids TEXT NOT NULL DEFAULT '[]',
                source_file_id TEXT NOT NULL DEFAULT '',
                source_file_ids_json TEXT NOT NULL DEFAULT '[]',
                display_file_ids_json TEXT DEFAULT NULL,
                source_message_ids_json TEXT NOT NULL DEFAULT '[]',
                source_chat_username TEXT NOT NULL DEFAULT '',
                is_missing INTEGER NOT NULL DEFAULT 0,
                reason TEXT NOT NULL DEFAULT '',
                agent_fields TEXT NOT NULL DEFAULT '[]',
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
            """
        )

        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS flight_api_cache (
                cache_key TEXT PRIMARY KEY,
                payload_json TEXT NOT NULL,
                fetched_at TEXT NOT NULL
            )
            """
        )

        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS raw_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                media_group_id TEXT DEFAULT '',
                text_content TEXT DEFAULT '',
                file_ids_json TEXT DEFAULT '[]',
                created_at TEXT NOT NULL,
                UNIQUE(chat_id, message_id)
            )
            """
        )

        cursor = await db.execute("PRAGMA table_info(events)")
        existing_cols = {row[1] for row in await cursor.fetchall()}
        migrations = {
            "origin_code": "TEXT NOT NULL DEFAULT ''",
            "dest_location": "TEXT NOT NULL DEFAULT ''",
            "dest_code": "TEXT NOT NULL DEFAULT ''",
            "terminal": "TEXT NOT NULL DEFAULT ''",
            "arrival_terminal": "TEXT NOT NULL DEFAULT ''",
            "gate": "TEXT NOT NULL DEFAULT ''",
            "seat": "TEXT NOT NULL DEFAULT ''",
            "boarding_door": "TEXT NOT NULL DEFAULT ''",
            "duration": "TEXT NOT NULL DEFAULT ''",
            "carrier": "TEXT NOT NULL DEFAULT ''",
            "aircraft_or_vessel": "TEXT NOT NULL DEFAULT ''",
            "raw_text": "TEXT NOT NULL DEFAULT ''",
            "file_ids": "TEXT NOT NULL DEFAULT '[]'",
            "source_file_id": "TEXT NOT NULL DEFAULT ''",
            "source_file_ids_json": "TEXT NOT NULL DEFAULT '[]'",
            "display_file_ids_json": "TEXT DEFAULT NULL",
            "source_message_ids_json": "TEXT NOT NULL DEFAULT '[]'",
            "source_chat_username": "TEXT NOT NULL DEFAULT ''",
            "is_missing": "INTEGER NOT NULL DEFAULT 0",
            "reason": "TEXT NOT NULL DEFAULT ''",
            "agent_fields": "TEXT NOT NULL DEFAULT '[]'",
        }
        for col, col_def in migrations.items():
            if col not in existing_cols:
                await db.execute(f"ALTER TABLE events ADD COLUMN {col} {col_def}")

        await db.commit()


async def create_database_snapshot() -> bytes:
    db_path = Path(DB_PATH)
    if not db_path.is_file():
        raise FileNotFoundError("Database file does not exist")

    fd, snapshot_path = tempfile.mkstemp(suffix=".sqlite3")
    os.close(fd)
    try:
        async with aiosqlite.connect(str(db_path)) as source:
            async with aiosqlite.connect(snapshot_path) as destination:
                await source.backup(destination)
        snapshot = Path(snapshot_path).read_bytes()
        if not snapshot:
            raise ValueError("Database snapshot is empty")
        return snapshot
    finally:
        Path(snapshot_path).unlink(missing_ok=True)


async def validate_database_snapshot(snapshot_path: str | Path) -> None:
    path = Path(snapshot_path)
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError("Backup file is empty or missing")
    if path.stat().st_size > MAX_DATABASE_BACKUP_SIZE_BYTES:
        raise ValueError("Backup file exceeds Telegram's download limit")

    required_columns = {
        "events": {
            "id", "chat_id", "event_type", "title", "start_time", "end_time",
            "location", "origin_code", "dest_location", "dest_code", "terminal",
            "arrival_terminal", "gate", "seat", "boarding_door", "duration",
            "carrier", "aircraft_or_vessel", "booking_code", "flight_number",
            "notes", "raw_text", "file_id", "file_ids", "source_file_id",
            "source_file_ids_json", "is_missing", "reason", "agent_fields", "created_at",
        },
        "flight_api_cache": {"cache_key", "payload_json", "fetched_at"},
        "raw_messages": {
            "id", "chat_id", "message_id", "media_group_id", "text_content",
            "file_ids_json", "created_at",
        },
    }

    try:
        async with aiosqlite.connect(str(path)) as db:
            async with db.execute("PRAGMA integrity_check") as cursor:
                integrity = await cursor.fetchone()
            if not integrity or integrity[0] != "ok":
                raise ValueError("Backup database integrity check failed")

            async with db.execute("SELECT name FROM sqlite_master WHERE type = 'table'") as cursor:
                tables = {row[0] for row in await cursor.fetchall()}
            if not required_columns.keys() <= tables:
                raise ValueError("Backup database is missing required tables")

            for table, expected_columns in required_columns.items():
                async with db.execute(f"PRAGMA table_info({table})") as cursor:
                    actual_columns = {row[1] for row in await cursor.fetchall()}
                if not expected_columns <= actual_columns:
                    raise ValueError(f"Backup database has an incompatible {table} table")
    except aiosqlite.Error as exc:
        raise ValueError("Backup file is not a valid SQLite database") from exc


async def restore_database_from_file(snapshot_path: str | Path) -> None:
    await validate_database_snapshot(snapshot_path)
    async with aiosqlite.connect(str(snapshot_path)) as source:
        async with aiosqlite.connect(DB_PATH) as destination:
            await source.backup(destination)
    await init_db()


# ==============================================================================
# ГЛАВА 3. ДАТЫ, ФОРМАТИРОВАНИЕ, ССЫЛКИ И СЕРИАЛИЗАЦИЯ
# ==============================================================================
def parse_dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    s = str(value).strip().replace("T", " ")
    for fmt in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d",
        "%d.%m.%Y %H:%M",
        "%d.%m.%Y",
    ):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def fmt_ru_date(dt: Optional[datetime]) -> str:
    if not dt:
        return ""
    wd = WEEKDAYS_RU[dt.weekday()]
    mo = MONTHS_RU[dt.month - 1]
    return f"{wd}, {dt.day} {mo}"


def event_interval(ev: dict[str, Any]) -> tuple[Optional[datetime], Optional[datetime]]:
    start = parse_dt(ev.get("start_time"))
    end = parse_dt(ev.get("end_time"))
    if start and not end:
        etype = ev.get("event_type")
        if etype == "hotel":
            end = start.replace(hour=12, minute=0) + timedelta(days=1)
        elif etype == "flight":
            end = start + timedelta(hours=2)
        else:
            end = start + timedelta(hours=1)
    if start and end and end < start:
        end = start + timedelta(hours=1)
    return start, end


def build_maps_url(ev: dict[str, Any]) -> str:
    etype = ev.get("event_type", "")
    title = (ev.get("title") or "").strip()
    loc = (ev.get("location") or "").strip()
    term = (ev.get("terminal") or "").strip()

    if etype == "hotel":
        query = " ".join(p for p in [title, loc] if p).strip()
    elif etype == "flight":
        origin = loc
        if not origin and "->" in title:
            origin = title.split("->", 1)[0].replace("Перелёт", "").replace("Перелет", "").replace("Вылет", "").strip()
        parts = [p for p in [origin, "airport", f"terminal {term}" if term else ""] if p]
        query = " ".join(parts).strip()
    elif etype == "cruise":
        parts = [p for p in [loc or title, "port", f"terminal {term}" if term else ""] if p]
        query = " ".join(parts).strip()
    else:
        query = " ".join(p for p in [loc, title] if p).strip()

    if not query:
        return ""
    return f"https://www.google.com/maps/search/?api=1&query={quote_plus(query)}"


def parse_file_ids(raw_file_ids: Optional[str], legacy_file_id: Optional[str]) -> list[str]:
    result: list[str] = []
    if raw_file_ids:
        try:
            loaded = json.loads(raw_file_ids)
            if isinstance(loaded, list):
                for item in loaded:
                    if isinstance(item, str) and item and item not in result:
                        result.append(item)
        except Exception:
            pass
    if legacy_file_id and legacy_file_id not in result:
        result.insert(0, legacy_file_id)
    return result


def parse_message_ids(raw_message_ids: Any) -> list[int]:
    if isinstance(raw_message_ids, str):
        try:
            raw_message_ids = json.loads(raw_message_ids)
        except (TypeError, json.JSONDecodeError):
            return []
    if not isinstance(raw_message_ids, list):
        return []

    result: list[int] = []
    for value in raw_message_ids:
        if isinstance(value, bool):
            continue
        try:
            message_id = int(value)
        except (TypeError, ValueError):
            continue
        if message_id > 0 and message_id not in result:
            result.append(message_id)
    return result


def build_telegram_message_url(
    chat_id: int,
    message_id: int,
    chat_username: str = "",
) -> Optional[str]:
    if message_id <= 0:
        return None

    username = str(chat_username or "").strip().lstrip("@")
    if username and re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
        return f"https://t.me/{username}/{message_id}"

    match = re.fullmatch(r"-100(\d+)", str(chat_id))
    if match:
        return f"https://t.me/c/{match.group(1)}/{message_id}"
    return None


def merge_source_message_ids(events: list[dict[str, Any]], new_message_ids: list[int]) -> list[int]:
    merged: list[int] = []
    for event in events:
        for message_id in parse_message_ids(event.get("source_message_ids_json")):
            if message_id not in merged:
                merged.append(message_id)
    for message_id in parse_message_ids(new_message_ids):
        if message_id not in merged:
            merged.append(message_id)
    return merged


async def _load_flight_meta_from_cache(
    db: aiosqlite.Connection,
    ev: dict[str, Any],
) -> dict[str, Any]:
    if ev.get("event_type") != "flight":
        return {}
    clean_num = "".join(ch for ch in (ev.get("flight_number") or "").upper() if ch.isalnum())
    if not clean_num:
        return {}
    flight_date = _extract_flight_date(ev.get("start_time"))
    cache_key = f"{clean_num}:{flight_date}"
    async with db.execute(
        "SELECT payload_json FROM flight_api_cache WHERE cache_key = ?",
        (cache_key,),
    ) as cur:
        row = await cur.fetchone()
    if not row or not row["payload_json"]:
        return {}
    try:
        cached = json.loads(row["payload_json"])
        if isinstance(cached, dict) and isinstance(cached.get("flight_meta"), dict):
            return cached["flight_meta"]
    except Exception:
        pass
    return {}


def row_to_dict(row: aiosqlite.Row, flight_meta: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    d = dict(row)
    d["file_ids"] = parse_file_ids(d.get("file_ids"), d.get("file_id"))
    if d["file_ids"] and not d.get("file_id"):
        d["file_id"] = d["file_ids"][0]
    available_file_ids = list(d["file_ids"])
    for file_id in parse_file_ids(d.get("source_file_ids_json"), d.get("source_file_id")):
        if file_id not in available_file_ids:
            available_file_ids.append(file_id)
    d["available_file_ids"] = available_file_ids
    stored_display_ids = d.get("display_file_ids_json")
    d["display_file_ids"] = (
        available_file_ids
        if stored_display_ids is None
        else [file_id for file_id in parse_file_ids(stored_display_ids, None) if file_id in available_file_ids]
    )
    d["source_message_ids"] = parse_message_ids(d.get("source_message_ids_json"))
    d["source_message_links"] = [
        {"message_id": message_id, "url": url}
        for message_id in d["source_message_ids"]
        if (url := build_telegram_message_url(
            int(d.get("chat_id") or 0), message_id, d.get("source_chat_username") or ""
        ))
    ]
    d["maps_url"] = build_maps_url(d)
    d["flight_meta"] = flight_meta or {}
    try:
        af = json.loads(d.get("agent_fields") or "[]")
        d["agent_fields"] = [str(x).strip() for x in af if isinstance(x, str) and x.strip()] if isinstance(af, list) else []
    except Exception:
        d["agent_fields"] = []
    return d


async def backfill_source_message_ids(
    db: aiosqlite.Connection,
    chat_id: int,
    events: list[dict[str, Any]],
) -> None:
    events_without_sources = [
        event for event in events if not parse_message_ids(event.get("source_message_ids_json"))
    ]
    if not events_without_sources:
        return

    async with db.execute(
        "SELECT message_id, file_ids_json FROM raw_messages WHERE chat_id = ? ORDER BY message_id",
        (chat_id,),
    ) as cursor:
        raw_messages = [dict(row) for row in await cursor.fetchall()]

    changed = False
    for event in events_without_sources:
        event_file_ids = set(parse_file_ids(
            event.get("source_file_ids_json"), event.get("source_file_id")
        ))
        event_file_ids.update(parse_file_ids(event.get("file_ids"), event.get("file_id")))
        if not event_file_ids:
            continue
        message_ids: list[int] = []
        for raw_message in raw_messages:
            message_file_ids = set(parse_file_ids(raw_message.get("file_ids_json"), ""))
            if event_file_ids.intersection(message_file_ids):
                message_id = int(raw_message["message_id"])
                if message_id not in message_ids:
                    message_ids.append(message_id)
        if not message_ids:
            continue
        source_message_ids_json = json.dumps(message_ids, ensure_ascii=False)
        event["source_message_ids_json"] = source_message_ids_json
        await db.execute(
            "UPDATE events SET source_message_ids_json = ? WHERE id = ? AND chat_id = ?",
            (source_message_ids_json, event["id"], chat_id),
        )
        changed = True

    if changed:
        await db.commit()


async def fetch_chat_events(chat_id: int) -> list[dict[str, Any]]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM events WHERE chat_id = ? ORDER BY start_time ASC, id ASC",
            (chat_id,),
        )
        rows = await cur.fetchall()
        event_dicts = [dict(row) for row in rows]
        await backfill_source_message_ids(db, chat_id, event_dicts)
        events: list[dict[str, Any]] = []
        for ev_dict in event_dicts:
            meta = await _load_flight_meta_from_cache(db, ev_dict)
            events.append(row_to_dict(ev_dict, flight_meta=meta))
    real_events = [e for e in events if not e.get("is_missing")]
    for ev in events:
        if ev.get("is_missing"):
            ev["overlaps"] = []
        else:
            ev["overlaps"] = find_overlapping_titles(
                ev,
                real_events,
                exclude_id=ev["id"],
            )
    events.sort(key=lambda item: parse_dt(item.get("start_time")) or datetime.max)
    return events


# ==============================================================================
# ГЛАВА 4. ДЕДУПЛИКАЦИЯ, ПЕРЕСЕЧЕНИЯ И МЕРДЖ СОБЫТИЙ
# ==============================================================================
def normalize_key(val: str) -> str:
    return re.sub(r"\s+", " ", (val or "").strip().lower())


def is_exact_duplicate(existing: dict[str, Any], incoming: ParsedEvent) -> bool:
    if existing.get("event_type") != incoming.event_type:
        return False
    if existing.get("start_time", "") != incoming.start_time:
        return False
    if existing.get("end_time", "") != incoming.end_time:
        return False
    t1 = normalize_key(existing.get("title", ""))
    t2 = normalize_key(incoming.title)
    if t1 and t2 and (t1 == t2 or t1 in t2 or t2 in t1):
        return True
    if incoming.flight_number and normalize_key(existing.get("flight_number", "")) == normalize_key(incoming.flight_number):
        return True
    if incoming.booking_code and normalize_key(existing.get("booking_code", "")) == normalize_key(incoming.booking_code):
        return True
    return False


def is_complementary_match(existing: dict[str, Any], incoming: ParsedEvent) -> bool:
    if existing.get("event_type") != incoming.event_type:
        return False
    fn1 = normalize_key(existing.get("flight_number", ""))
    fn2 = normalize_key(incoming.flight_number)
    bc1 = normalize_key(existing.get("booking_code", ""))
    bc2 = normalize_key(incoming.booking_code)
    if fn1 and fn2 and fn1 == fn2:
        return True
    if bc1 and bc2 and bc1 == bc2:
        return True

    s1, _ = event_interval(existing)
    s2, _ = event_interval(incoming.model_dump())
    if s1 and s2 and abs((s1 - s2).total_seconds()) <= 3600:
        t1 = normalize_key(existing.get("title", ""))
        t2 = normalize_key(incoming.title)
        loc1 = normalize_key(existing.get("location", ""))
        loc2 = normalize_key(incoming.location)
        if (t1 and t2 and (t1 in t2 or t2 in t1)) or (loc1 and loc2 and loc1 == loc2):
            return True
    return False


def is_matching_event(existing: dict[str, Any], incoming: ParsedEvent) -> bool:
    if existing.get("event_type") != incoming.event_type:
        return False

    if incoming.event_type != "flight":
        return is_exact_duplicate(existing, incoming)

    existing_start = parse_dt(existing.get("start_time"))
    incoming_start = parse_dt(incoming.start_time)
    if not existing_start or not incoming_start or existing_start.date() != incoming_start.date():
        return False

    existing_number = re.sub(r"[^a-z0-9]", "", normalize_key(str(existing.get("flight_number") or "")))
    incoming_number = re.sub(r"[^a-z0-9]", "", normalize_key(incoming.flight_number))
    if existing_number and incoming_number and existing_number != incoming_number:
        return False

    for field in ("origin_code", "dest_code"):
        old_code = normalize_key(str(existing.get(field) or ""))
        new_code = normalize_key(str(getattr(incoming, field) or ""))
        if old_code and new_code and old_code != new_code:
            return False

    old_route = re.split(r"\s*(?:->|→|➝|⟶|➔)\s*", normalize_key(str(existing.get("title") or "")), maxsplit=1)
    new_route = re.split(r"\s*(?:->|→|➝|⟶|➔)\s*", normalize_key(incoming.title), maxsplit=1)
    if (
        len(old_route) == 2 and len(new_route) == 2
        and old_route[0] == new_route[1] and old_route[1] == new_route[0]
    ):
        return False

    time_difference = abs((existing_start - incoming_start).total_seconds())
    if existing_number and incoming_number:
        return time_difference <= 6 * 60 * 60

    if (
        existing.get("origin_code") and incoming.origin_code
        and existing.get("dest_code") and incoming.dest_code
        and time_difference <= 30 * 60
    ):
        return True

    if (
        normalize_key(str(existing.get("title") or "")) == normalize_key(incoming.title)
        and existing_start == incoming_start
    ):
        return True

    return is_exact_duplicate(existing, incoming)


def merge_existing_event_records(events: list[dict[str, Any]]) -> dict[str, Any]:
    fields = (
        "title", "start_time", "end_time", "location", "origin_code",
        "dest_location", "dest_code", "terminal", "arrival_terminal",
        "gate", "seat", "boarding_door", "duration", "carrier",
        "aircraft_or_vessel", "booking_code", "flight_number",
    )

    def completeness(event: dict[str, Any]) -> int:
        return sum(bool(str(event.get(field) or "").strip()) for field in fields)

    ordered = sorted(events, key=lambda event: (completeness(event), -int(event.get("id") or 0)), reverse=True)
    merged = dict(ordered[0])
    for event in ordered[1:]:
        for field in fields:
            if not str(merged.get(field) or "").strip() and str(event.get(field) or "").strip():
                merged[field] = event[field]

    agent_fields: set[str] = set()
    notes: list[str] = []
    raw_texts: list[str] = []
    for event in ordered:
        try:
            loaded = json.loads(event.get("agent_fields") or "[]")
            if isinstance(loaded, list):
                agent_fields.update(str(value) for value in loaded)
        except (TypeError, json.JSONDecodeError):
            pass
        note = str(event.get("notes") or "").strip()
        if note and normalize_key(note) not in {normalize_key(value) for value in notes}:
            notes.append(note)
        raw_text = str(event.get("raw_text") or "").strip()
        if raw_text and raw_text not in raw_texts:
            raw_texts.append(raw_text)

    merged["agent_fields"] = json.dumps(sorted(agent_fields), ensure_ascii=False)
    merged["notes"] = " | ".join(notes)
    merged["raw_text"] = "\n---\n".join(raw_texts)
    return merged


def merge_source_file_ids(events: list[dict[str, Any]], new_file_ids: list[str]) -> list[str]:
    merged: list[str] = []
    for event in events:
        for field_ids, field_id in (
            ("source_file_ids_json", "source_file_id"),
            ("file_ids", "file_id"),
        ):
            for file_id in parse_file_ids(event.get(field_ids), event.get(field_id)):
                if file_id not in merged:
                    merged.append(file_id)
    for file_id in new_file_ids:
        if file_id and file_id not in merged:
            merged.append(file_id)
    return merged


async def order_file_ids_by_chat_message(
    db: aiosqlite.Connection,
    chat_id: int,
    file_ids: list[str],
) -> list[str]:
    ordered_ids = list(dict.fromkeys(file_id for file_id in file_ids if file_id))
    if len(ordered_ids) < 2:
        return ordered_ids

    message_order: dict[str, tuple[int, int]] = {}
    async with db.execute(
        "SELECT message_id, file_ids_json FROM raw_messages WHERE chat_id = ? ORDER BY message_id",
        (chat_id,),
    ) as cursor:
        for row in await cursor.fetchall():
            message_id = int(row["message_id"])
            for index, file_id in enumerate(parse_file_ids(row["file_ids_json"], "")):
                message_order.setdefault(file_id, (message_id, index))

    return [
        file_id
        for _, file_id in sorted(
            enumerate(ordered_ids),
            key=lambda item: (
                0 if item[1] in message_order else 1,
                message_order.get(item[1], (0, item[0])),
                item[0],
            ),
        )
    ]


def merge_manual_event_records(
    current: dict[str, Any], source: dict[str, Any]
) -> dict[str, Any]:
    merged = dict(current)
    current_wins_fields = (
        "title", "start_time", "end_time", "location", "origin_code",
        "dest_location", "dest_code",
    )
    combined_text_fields = (
        "terminal", "arrival_terminal", "gate", "seat", "boarding_door",
        "duration", "carrier", "aircraft_or_vessel", "booking_code",
        "flight_number", "notes", "reason", "raw_text",
    )

    for field in current_wins_fields:
        if not str(merged.get(field) or "").strip():
            merged[field] = source.get(field) or ""

    for field in combined_text_fields:
        values: list[str] = []
        seen: set[str] = set()
        for event in (current, source):
            for value in str(event.get(field) or "").split(" | "):
                value = value.strip()
                key = normalize_key(value)
                if value and key not in seen:
                    values.append(value)
                    seen.add(key)
        merged[field] = " | ".join(values)

    merged_file_ids = merge_source_file_ids([current, source], [])
    merged["file_id"] = merged_file_ids[0] if merged_file_ids else ""
    merged["file_ids"] = json.dumps(merged_file_ids, ensure_ascii=False)
    merged["source_file_id"] = merged["file_id"]
    merged["source_file_ids_json"] = merged["file_ids"]

    display_file_ids: list[str] = []
    for event in (current, source):
        available_ids = parse_file_ids(event.get("file_ids"), event.get("file_id"))
        for file_id in parse_file_ids(event.get("source_file_ids_json"), event.get("source_file_id")):
            if file_id not in available_ids:
                available_ids.append(file_id)
        stored_display_ids = event.get("display_file_ids_json")
        visible_ids = (
            available_ids
            if stored_display_ids is None
            else [
                file_id
                for file_id in parse_file_ids(stored_display_ids, None)
                if file_id in available_ids
            ]
        )
        for file_id in visible_ids:
            if file_id not in display_file_ids:
                display_file_ids.append(file_id)
    merged["display_file_ids_json"] = json.dumps(display_file_ids, ensure_ascii=False)

    source_message_ids = merge_source_message_ids(
        [current, source],
        parse_message_ids(current.get("source_message_ids_json"))
        + parse_message_ids(source.get("source_message_ids_json")),
    )
    merged["source_message_ids_json"] = json.dumps(source_message_ids, ensure_ascii=False)
    merged["source_chat_username"] = (
        current.get("source_chat_username") or source.get("source_chat_username") or ""
    )

    agent_fields: set[str] = set()
    for event in (current, source):
        try:
            loaded_fields = json.loads(event.get("agent_fields") or "[]")
        except (TypeError, json.JSONDecodeError):
            continue
        if isinstance(loaded_fields, list):
            agent_fields.update(str(value) for value in loaded_fields if value)
    merged["agent_fields"] = json.dumps(sorted(agent_fields), ensure_ascii=False)
    return merged


def intervals_overlap(
    a_start: Optional[datetime],
    a_end: Optional[datetime],
    b_start: Optional[datetime],
    b_end: Optional[datetime],
) -> bool:
    if not a_start or not b_start:
        return False
    a_stop = a_end or (a_start + timedelta(hours=1))
    b_stop = b_end or (b_start + timedelta(hours=1))
    if a_stop <= a_start:
        a_stop = a_start + timedelta(minutes=30)
    if b_stop <= b_start:
        b_stop = b_start + timedelta(minutes=30)
    return a_start < b_stop and b_start < a_stop


def find_overlapping_titles(
    candidate: dict[str, Any],
    others: list[dict[str, Any]],
    exclude_id: Optional[int] = None,
) -> list[str]:
    c_start, c_end = event_interval(candidate)
    overlaps: list[str] = []
    for item in others:
        if exclude_id is not None and item.get("id") == exclude_id:
            continue
        o_start, o_end = event_interval(item)
        if intervals_overlap(c_start, c_end, o_start, o_end):
            overlaps.append(item.get("title") or TYPE_LABELS.get(item.get("event_type", ""), "Событие"))
    return overlaps


def merge_event_fields(
    existing: dict[str, Any],
    incoming: ParsedEvent,
    new_file_id: str,
    new_raw_text: str,
) -> dict[str, Any]:
    merged = dict(existing)

    updatable_fields = (
        "title", "start_time", "end_time", "location", "origin_code",
        "dest_location", "dest_code", "terminal", "arrival_terminal",
        "gate", "seat", "boarding_door", "duration", "carrier",
        "aircraft_or_vessel", "booking_code", "flight_number",
    )
    agent_set: set[str] = set()
    try:
        loaded_af = json.loads(merged.get("agent_fields") or "[]")
        if isinstance(loaded_af, list):
            agent_set = {str(x) for x in loaded_af}
    except Exception:
        agent_set = set()

    for field in updatable_fields:
        inc_val = getattr(incoming, field, "").strip()
        cur_val = (merged.get(field) or "").strip()
        if inc_val and (not cur_val or inc_val != cur_val):
            merged[field] = inc_val
            agent_set.discard(field)

    merged["agent_fields"] = json.dumps(sorted(agent_set), ensure_ascii=False)

    merged["notes"] = incoming.notes.strip() or (merged.get("notes") or "").strip()

    raw_parts = [p.strip() for p in [(merged.get("raw_text") or ""), new_raw_text] if p and p.strip()]
    if raw_parts:
        merged["raw_text"] = "\n---\n".join(dict.fromkeys(raw_parts))

    fids = parse_file_ids(merged.get("file_ids"), merged.get("file_id"))
    if new_file_id and new_file_id not in fids:
        fids.append(new_file_id)
    merged["file_ids"] = json.dumps(fids, ensure_ascii=False)
    merged["file_id"] = fids[0] if fids else ""
    return merged


# ==============================================================================
# ГЛАВА 5. GEMINI ПАРСИНГ И АНАЛИЗ ПРОБЕЛОВ
# ==============================================================================
def clean_json_text(raw: str) -> str:
    txt = raw.strip()
    txt = re.sub(r"^```(?:json)?\s*", "", txt, flags=re.IGNORECASE)
    txt = re.sub(r"\s*```$", "", txt)
    return txt.strip()


async def _parse_events_with_gemini(
    text: str = "",
    images_bytes: Optional[list[bytes | tuple[bytes, str]]] = None,
    allow_multiple: bool = False,
) -> list[ParsedEvent]:
    output_format = (
        "Верни JSON-массив объектов такого формата. Даже если событие одно, верни массив из одного объекта."
        if allow_multiple
        else "Верни один JSON-объект такого формата."
    )
    multiple_event_rules = """
Если документ содержит билет туда и обратно, верни два события: отдельно направление туда и отдельно обратное направление. Не объединяй их в одну карточку.
Пересадочные рейсы одного направления считай одним событием с исходным пунктом вылета и конечным пунктом прибытия; не создавай отдельные события для пересадок.
Не дублируй одно и то же направление.
""".strip() if allow_multiple else ""
    prompt = """
Ты — парсер бронирований и маршрутов путешествий.
Извлеки структурированные данные из текста и/или изображений (билеты, посадочные талоны, брони отелей, трансферы, круизы, поезда/автобусы, активности).

{output_format}
Для каждого объекта используй следующие поля:
{{
  "event_type": "hotel" | "flight" | "cruise" | "train_bus" | "transfer" | "activity",
  "title": "краткое название; для перелёта предпочтительно 'ГородВылета -> ГородПрилёта'",
  "start_time": "YYYY-MM-DD HH:MM",
  "end_time": "YYYY-MM-DD HH:MM или пустая строка",
  "location": "для отеля — название/город/адрес; для перелёта — город/аэропорт вылета; для круиза/трансфера/активности — город/порт/точка",
  "origin_code": "IATA код аэропорта вылета, например TGD или BCN",
  "dest_location": "город/аэропорт/порт прибытия",
  "dest_code": "IATA код аэропорта прибытия, например BCN",
  "terminal": "терминал отправления / порт / станция",
  "arrival_terminal": "терминал прибытия, если указан",
  "gate": "гейт / выход на посадку / платформа / пирс",
  "seat": "место из билета / посадочного талона, например 14A",
  "boarding_door": "посадка через какую дверь / трап / автобус, например передняя / задняя / автобус / рукав",
  "duration": "длительность в пути, например '2ч 35м'",
  "carrier": "авиакомпания / перевозчик / круизная компания",
  "aircraft_or_vessel": "модель самолёта / судна / поезда / автобуса",
  "booking_code": "код бронирования / PNR / номер заказа",
  "flight_number": "номер рейса / поезда / автобуса",
  "notes": "вся полезная информация из текста сообщения, которая не попала в остальные поля; например пожелания, пояснения и дополнительные нюансы"
}}

Правила:
- Всегда старайся заполнить location.
- Для дат используй формат YYYY-MM-DD HH:MM. Если год не указан, используй текущий год (или ближайшую будущую дату).
- Внимательно обработай текст сообщения, даже если приложено изображение. Каждый важный факт из текста должен попасть либо в подходящее структурированное поле, либо в notes.
- В notes оставляй только полезные сведения, которые не отражены в других полях; не теряй их и не дублируй уже заполненные поля. Если остатка нет, верни пустую строку.
- {multiple_event_rules}
- Не добавляй пояснений вне JSON.
""".format(
        output_format=output_format,
        multiple_event_rules=multiple_event_rules,
    ).strip()

    contents: list[Any] = [prompt]
    if text:
        contents.append(f"Текст сообщения:\n{text}")
    for media in images_bytes or []:
        if isinstance(media, tuple):
            data, mime_type = media
        else:
            data, mime_type = media, "image/jpeg"
        contents.append(genai_types.Part.from_bytes(data=data, mime_type=mime_type))

    response = await gemini_client.aio.models.generate_content(
        model=GEMINI_MODEL,
        contents=contents,
    )
    raw = clean_json_text(response.text or "{}")
    data = json.loads(raw)
    raw_events = data if isinstance(data, list) else [data] if isinstance(data, dict) else []
    parsed_events: list[ParsedEvent] = []
    for event_data in raw_events:
        if not isinstance(event_data, dict):
            continue

        etype = str(event_data.get("event_type") or "activity").strip().lower()
        if etype not in TYPE_LABELS:
            etype = "activity"

        title = str(event_data.get("title") or "").strip()
        location = str(event_data.get("location") or "").strip()
        if not location:
            location = title or TYPE_LABELS[etype]
        if not title:
            title = location or TYPE_LABELS[etype]

        parsed_events.append(ParsedEvent(
            event_type=etype,
            title=title,
            start_time=str(event_data.get("start_time") or "").strip(),
            end_time=str(event_data.get("end_time") or "").strip(),
            location=location,
            origin_code=str(event_data.get("origin_code") or "").strip(),
            dest_location=str(event_data.get("dest_location") or "").strip(),
            dest_code=str(event_data.get("dest_code") or "").strip(),
            terminal=str(event_data.get("terminal") or "").strip(),
            arrival_terminal=str(event_data.get("arrival_terminal") or "").strip(),
            gate=str(event_data.get("gate") or "").strip(),
            seat=str(event_data.get("seat") or "").strip(),
            boarding_door=str(event_data.get("boarding_door") or "").strip(),
            duration=str(event_data.get("duration") or "").strip(),
            carrier=str(event_data.get("carrier") or "").strip(),
            aircraft_or_vessel=str(event_data.get("aircraft_or_vessel") or "").strip(),
            booking_code=str(event_data.get("booking_code") or "").strip(),
            flight_number=str(event_data.get("flight_number") or "").strip(),
            notes=str(event_data.get("notes") or "").strip(),
        ))
    return parsed_events


async def parse_events_with_gemini(
    text: str = "",
    images_bytes: Optional[list[bytes | tuple[bytes, str]]] = None,
) -> list[ParsedEvent]:
    return await _parse_events_with_gemini(text, images_bytes, allow_multiple=True)


async def parse_with_gemini(
    text: str = "",
    images_bytes: Optional[list[bytes | tuple[bytes, str]]] = None,
) -> ParsedEvent:
    parsed_events = await _parse_events_with_gemini(text, images_bytes)
    return parsed_events[0] if parsed_events else ParsedEvent()


async def analyze_gaps_with_gemini(events: list[dict[str, Any]]) -> list[dict[str, str]]:
    compact = [
        {
            "id": e.get("id"),
            "event_type": e.get("event_type"),
            "title": e.get("title"),
            "start_time": e.get("start_time"),
            "end_time": e.get("end_time"),
            "location": e.get("location"),
            "dest_location": e.get("dest_location"),
        }
        for e in events
        if not e.get("is_missing")
    ]
    if not compact:
        return []

    prompt = """
Проанализируй список событий поездки и найди пробелы в маршруте. Исходи из того, что поездка должна начинаться из дома и заканчиваться дома. в каждую локацию должен быть билет, на каждую ночь должно быть жилье
Основные возможные пробелы:
- в каждой поездке первый пробел добавляй: "Обавештене. Подать документы"
- Нужен трансфер в аэропорт перед вылетом, из аэропорта после прилёта или к/от круизного терминала
- Нужно жилье после прибытия в каждую локацию, между датами заселения/выселения (например: "С 8 дек по 11 дек нет жилья").
- нужен транспорт между отелями
- Другие возможные пробелы (например отсутствие обратного билета домой или перелета если отели в разных локациях)

пример пунктов маршрута без пробелов:
- обавештене
- автобус дом-аэропорт подгорица
- самолет подгорица-барселона
- трансфер в отель барселона
- отель барселона
- автобус в аэропорт барселона
- самолет барселона-подгорица
- трансфер подгорица-дом

Не придумывай несуществующие брони. Верни ТОЛЬКО валидный JSON без markdown:
{
  "gaps": [
    {
      "title": "краткий текст карточки пробела",
      "start_time": "YYYY-MM-DD HH:MM",
      "end_time": "YYYY-MM-DD HH:MM",
      "reason": "почему добавлена эта карточка"
    }
  ]
}
""".strip()

    response = await gemini_client.aio.models.generate_content(
        model=GEMINI_MODEL,
        contents=[prompt, json.dumps(compact, ensure_ascii=False)],
    )
    data = json.loads(clean_json_text(response.text or "{}"))
    raw_gaps = data.get("gaps") if isinstance(data, dict) else []
    if not isinstance(raw_gaps, list):
        return []

    result: list[dict[str, str]] = []
    for g in raw_gaps:
        if not isinstance(g, dict):
            continue
        title = str(g.get("title") or "").strip()
        if not title:
            continue
        result.append({
            "title": title,
            "start_time": str(g.get("start_time") or "").strip(),
            "end_time": str(g.get("end_time") or "").strip(),
            "reason": str(g.get("reason") or "").strip(),
        })
    return result


# ==============================================================================
# ГЛАВА 6. ВНЕШНИЙ АВИА-API (AERODATABOX) И ЗАГРУЗКА ВЛОЖЕНИЙ
# ==============================================================================
def _extract_flight_date(start_time: str | None) -> str:
    s = (start_time or "").strip()
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _format_duration_minutes(minutes: int | float | None) -> str:
    if not minutes or minutes <= 0:
        return ""
    total = int(round(float(minutes)))
    h, m = divmod(total, 60)
    if h and m:
        return f"{h}ч {m}м"
    if h:
        return f"{h}ч"
    return f"{m}м"


def _extract_time_str(obj: dict[str, Any], *keys: str) -> str:
    for k in keys:
        val = obj.get(k)
        if isinstance(val, dict):
            val = val.get("local") or val.get("utc") or val.get("scheduledTimeLocal") or val.get("scheduledTimeUtc")
        if val:
            s = str(val).strip()
            if s:
                return s
    return ""


def _parse_aerodatabox_item(item: dict[str, Any]) -> dict[str, Any]:
    dep = item.get("departure") or {}
    arr = item.get("arrival") or {}
    dep_airport = dep.get("airport") or {}
    arr_airport = arr.get("airport") or {}
    airline = item.get("airline") or {}
    aircraft = item.get("aircraft") or {}

    dep_local = str(dep.get("scheduledTimeLocal") or dep.get("scheduledTimeUtc") or "").strip()
    arr_local = str(arr.get("scheduledTimeLocal") or arr.get("scheduledTimeUtc") or "").strip()
    start_iso = dep_local[:16].replace(" ", "T") if dep_local else ""
    end_iso = arr_local[:16].replace(" ", "T") if arr_local else ""

    dur_str = ""
    if start_iso and end_iso:
        try:
            dt_s = datetime.fromisoformat(start_iso)
            dt_e = datetime.fromisoformat(end_iso)
            diff_min = int((dt_e - dt_s).total_seconds() // 60)
            if diff_min > 0:
                dur_str = _format_duration_minutes(diff_min)
        except Exception:
            dur_str = ""

    dep_sched_loc = _extract_time_str(dep, "scheduledTimeLocal", "scheduledTime")
    dep_rev_loc = _extract_time_str(
        dep,
        "revisedTimeLocal",
        "predictedTimeLocal",
        "revisedTime"
    )
    dep_act_loc = _extract_time_str(
        dep,
        "actualTimeLocal",
        "runwayTimeLocal",
        "actualTime"
    )
    dep_sched_utc = _extract_time_str(dep, "scheduledTimeUtc")

    arr_sched_loc = _extract_time_str(arr, "scheduledTimeLocal", "scheduledTime")
    arr_rev_loc = _extract_time_str(
        arr,
        "revisedTimeLocal",
        "predictedTimeLocal",
        "revisedTime"
    )
    arr_act_loc = _extract_time_str(
        arr,
        "actualTimeLocal",
        "runwayTimeLocal",
        "actualTime"
    )

    flight_meta: dict[str, Any] = {
        "number": str(item.get("number") or "").strip(),
        "airline_name": str(airline.get("name") or "").strip(),
        "status": str(item.get("status") or "").strip(),
        "codeshare_status": str(item.get("codeshareStatus") or "").strip(),
        "departure": {
            "airport_name": str(dep_airport.get("name") or "").strip(),
            "municipality": str(dep_airport.get("municipalityName") or "").strip(),
            "iata": str(dep_airport.get("iata") or "").strip().upper(),
            "icao": str(dep_airport.get("icao") or "").strip().upper(),
            "timezone": str(dep_airport.get("timeZone") or "").strip(),
            "terminal": str(dep.get("terminal") or "").strip(),
            "gate": str(dep.get("gate") or "").strip(),
            "runway": str(dep.get("runway") or "").strip(),
            "check_in_desks": str(
                dep.get("checkInDesk") or dep.get("checkInDesks") or ""
            ).strip(),
            "scheduled_local": dep_sched_loc,
            "revised_local": dep_rev_loc,
            "actual_local": dep_act_loc,
            "scheduled_utc": dep_sched_utc,
        },
        "arrival": {
            "airport_name": str(arr_airport.get("name") or "").strip(),
            "municipality": str(arr_airport.get("municipalityName") or "").strip(),
            "iata": str(arr_airport.get("iata") or "").strip().upper(),
            "icao": str(arr_airport.get("icao") or "").strip().upper(),
            "timezone": str(arr_airport.get("timeZone") or "").strip(),
            "terminal": str(arr.get("terminal") or "").strip(),
            "gate": str(arr.get("gate") or "").strip(),
            "baggage_belt": str(arr.get("baggageBelt") or "").strip(),
            "scheduled_local": arr_sched_loc,
            "revised_local": arr_rev_loc,
            "actual_local": arr_act_loc,
        },
        "aircraft": {
            "model": str(aircraft.get("model") or "").strip(),
            "reg": str(aircraft.get("reg") or "").strip(),
            "mode_s": str(aircraft.get("modeS") or "").strip(),
        },
    }

    return {
        "flight_number": str(item.get("number") or "").strip(),
        "carrier": str(airline.get("name") or "").strip(),
        "location": str(
            dep_airport.get("name") or dep_airport.get("municipalityName") or ""
        ).strip(),
        "origin_code": str(dep_airport.get("iata") or "").strip().upper(),
        "dest_location": str(
            arr_airport.get("name") or arr_airport.get("municipalityName") or ""
        ).strip(),
        "dest_code": str(arr_airport.get("iata") or "").strip().upper(),
        "terminal": str(dep.get("terminal") or "").strip(),
        "arrival_terminal": str(arr.get("terminal") or "").strip(),
        "gate": str(dep.get("gate") or "").strip(),
        "aircraft_or_vessel": str(aircraft.get("model") or "").strip(),
        "start_time": start_iso,
        "end_time": end_iso,
        "duration": dur_str,
        "flight_meta": flight_meta,
    }


async def fetch_flight_aerodatabox(flight_number: str, flight_date: str) -> dict[str, str]:
    api_key = (
        (os.getenv("AERODATABOX_RAPIDAPI_KEY") or "").strip()
        or (globals().get("AERODATABOX_RAPIDAPI_KEY") or "").strip()
    )
    clean_num = "".join(ch for ch in (flight_number or "").upper() if ch.isalnum())
    if not api_key or not clean_num or not flight_date:
        return {}

    cache_key = f"{clean_num}:{flight_date}"
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT payload_json FROM flight_api_cache WHERE cache_key = ?",
            (cache_key,),
        ) as cur:
            row = await cur.fetchone()
            if row and row["payload_json"]:
                try:
                    cached = json.loads(row["payload_json"])
                    if isinstance(cached, dict) and any(bool(v) for v in cached.values()):
                        return cached
                except Exception:
                    pass

    url = f"https://aerodatabox.p.rapidapi.com/flights/number/{clean_num}/{flight_date}"
    headers = {
        "X-RapidAPI-Key": api_key,
        "X-RapidAPI-Host": "aerodatabox.p.rapidapi.com",
    }
    params = {"withAircraftImage": "false", "withLocation": "false"}
    logger.info("AeroDataBox request url=%s cache_key=%s", url, cache_key)
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(url, headers=headers, params=params)
        logger.info(
            "AeroDataBox response status=%s cache_key=%s",
            resp.status_code,
            cache_key
        )
        if resp.status_code != 200:
            logger.warning("AeroDataBox status %s for %s", resp.status_code, cache_key)
            return {}

        data = resp.json()
        items = data if isinstance(data, list) else (data.get("items") or data.get("flights") or [])
        if not isinstance(items, list) or not items:
            return {}

        result = _parse_aerodatabox_item(items[0])
    except Exception as e:
        logger.warning("AeroDataBox request error for %s: %s", cache_key, e)
        return {}

    if any(result.values()):
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                """
                INSERT INTO flight_api_cache (cache_key, payload_json, fetched_at)
                VALUES (?, ?, ?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    payload_json = excluded.payload_json,
                    fetched_at = excluded.fetched_at
                """,
                (cache_key, json.dumps(result, ensure_ascii=False), datetime.now(timezone.utc).isoformat()),
            )
            await db.commit()

    return result


def telegram_file_mime_type(file_path: str) -> str:
    mime_type, _ = mimetypes.guess_type(file_path)
    if mime_type == "application/pdf" or (mime_type or "").startswith("image/"):
        return mime_type
    return "image/jpeg"


async def download_telegram_attachments(file_ids: list[str]) -> list[tuple[bytes, str]]:
    attachments: list[tuple[bytes, str]] = []
    for file_id in file_ids:
        try:
            tg_file = await bot.get_file(file_id)
            if not tg_file.file_path:
                continue
            buf = await bot.download_file(tg_file.file_path)
            content = buf.read() if hasattr(buf, "read") else bytes(buf)
            if content:
                attachments.append((content, telegram_file_mime_type(tg_file.file_path)))
        except Exception as exc:
            logger.warning("Failed to download attachment %s: %s", file_id, exc)
    return attachments


async def download_event_images(ev: dict[str, Any]) -> list[tuple[bytes, str]]:
    file_ids = parse_file_ids(ev.get("file_ids"), ev.get("file_id"))
    source_file_ids = parse_file_ids(
        ev.get("source_file_ids_json"), ev.get("source_file_id")
    )
    file_ids.extend(fid for fid in source_file_ids if fid not in file_ids)
    if not file_ids:
        return []

    return await download_telegram_attachments(file_ids)


def build_refresh_context(ev: dict[str, Any]) -> str:
    parts = [
        f"Тип события: {ev.get('event_type') or ''}",
        f"Название: {ev.get('title') or ''}",
        f"Начало: {ev.get('start_time') or ''}",
        f"Окончание: {ev.get('end_time') or ''}",
        f"Отправление / локация: {ev.get('location') or ''} ({ev.get('origin_code') or ''})",
        f"Прибытие: {ev.get('dest_location') or ''} ({ev.get('dest_code') or ''})",
        f"Терминал вылета: {ev.get('terminal') or ''} | Терминал прилёта: {ev.get('arrival_terminal') or ''}",
        f"Авиакомпания: {ev.get('carrier') or ''} | Рейс: {ev.get('flight_number') or ''}",
        f"Длительность: {ev.get('duration') or ''}",
    ]
    if ev.get("raw_text"):
        parts.append(f"Исходный текст:\n{ev['raw_text']}")
    return "\n".join(parts)

# ==============================================================================
# ГЛАВА 7. TELEGRAM БОТ И ХЭНДЛЕРЫ СООБЩЕНИЙ
# ==============================================================================
def make_open_app_kb(chat_type: str, chat_id: int) -> InlineKeyboardMarkup:
    url = f"{WEBAPP_URL}/?chat_id={chat_id}"
    if chat_type == "private":
        btn = InlineKeyboardButton(text="🗺 Открыть маршрут", web_app=WebAppInfo(url=url))
    else:
        start_url = f"https://t.me/{BOT_USERNAME}/{MINI_APP_SHORT_NAME}?startapp=c_{chat_id}"
        btn = InlineKeyboardButton(text="🗺 Открыть маршрут", url=start_url)
    return InlineKeyboardMarkup(inline_keyboard=[[btn]])


def format_parsed_summary(
    parsed: ParsedEvent,
    action_note: str = "",
    overlap_titles: Optional[list[str]] = None,
) -> str:
    type_str = SUMMARY_TYPE_LABELS.get(parsed.event_type, f"📌 {parsed.event_type}")
    primary_fields = [
        ("Название:", "    ", parsed.title),
        ("Начало:", "        ", format_summary_datetime(parsed.start_time)),
    ]
    if parsed.end_time:
        primary_fields.append(("Окончание:", "  ", format_summary_datetime(parsed.end_time)))
    lines = [f"✅ Распознано: {type_str}", ""]
    lines.extend(
        f"{label}{spacing}<b>{escape(value)}</b>"
        for label, spacing, value in primary_fields
    )
    details = []
    if parsed.location:
        details.append(f"Локация: {escape(parsed.location)}")
    if parsed.origin_code or parsed.dest_location or parsed.dest_code:
        route_extra = " -> ".join(
            p for p in [parsed.origin_code, f"{parsed.dest_location} ({parsed.dest_code})".strip()] if p
        )
        details.append(f"Направление: {escape(route_extra)}")
    if parsed.terminal:
        details.append(f"Терминал: {escape(parsed.terminal)}")
    if parsed.arrival_terminal:
        details.append(f"Терминал прилёта: {escape(parsed.arrival_terminal)}")
    if parsed.gate:
        details.append(f"Гейт: {escape(parsed.gate)}")
    if parsed.seat:
        details.append(f"Место: {escape(parsed.seat)}")
    if parsed.boarding_door:
        details.append(f"Посадка (дверь): {escape(parsed.boarding_door)}")
    if parsed.duration:
        details.append(f"В пути: {escape(parsed.duration)}")
    if parsed.carrier:
        details.append(f"Компания: {escape(parsed.carrier)}")
    if parsed.aircraft_or_vessel:
        details.append(f"Борт / судно: {escape(parsed.aircraft_or_vessel)}")
    if parsed.flight_number:
        details.append(f"Рейс: {escape(parsed.flight_number)}")
    if parsed.booking_code:
        details.append(f"Код брони: {escape(parsed.booking_code)}")
    if parsed.notes:
        details.append(f"Детали: {escape(parsed.notes)}")
    if action_note:
        details.append(f"ℹ️ {escape(action_note)}")
    if overlap_titles:
        details.append(f"⚠️ Пересечение по времени с: {escape(', '.join(overlap_titles))}")
    if details:
        lines.extend(["", *details])
    return "\n".join(lines)


def format_summary_datetime(value: str) -> str:
    try:
        return datetime.fromisoformat(value.strip().replace("Z", "+00:00")).strftime("%d.%m.%Y %H:%M")
    except (AttributeError, ValueError):
        return value or ""


async def process_triggered_message(
    chat_id: int,
    reply_to_message_id: int,
    text_content: str,
    file_ids: list[str],
    chat_type: str = "supergroup",
    source_message_ids: Optional[list[int]] = None,
    source_chat_username: str = "",
) -> None:
    images_bytes = await download_telegram_attachments(file_ids)

    if not text_content.strip() and not images_bytes:
        return

    try:
        parsed_events = await parse_events_with_gemini(text=text_content, images_bytes=images_bytes)
    except Exception as exc:
        logger.warning("parse_with_gemini failed chat=%s msg=%s: %s", chat_id, reply_to_message_id, exc)
        return

    parsed_events = [
        parsed for parsed in parsed_events
        if (parsed.title or "").strip() and (parsed.start_time or "").strip()
    ]
    if not parsed_events:
        logger.info("Parsed empty/incomplete event chat=%s msg=%s", chat_id, reply_to_message_id)
        return

    source_file_id = file_ids[0] if file_ids else ""
    source_file_ids_json = json.dumps(file_ids, ensure_ascii=False)
    source_message_ids = parse_message_ids(source_message_ids or [reply_to_message_id])
    source_message_ids_json = json.dumps(source_message_ids, ensure_ascii=False)
    source_chat_username = str(source_chat_username or "").strip().lstrip("@")
    summaries: list[str] = []

    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM events WHERE chat_id = ? AND is_missing = 0",
            (chat_id,),
        )
        existing = [dict(r) for r in await cur.fetchall()]

        for parsed in parsed_events:
            matches = [event for event in existing if is_matching_event(event, parsed)]
            match_ids = {event["id"] for event in matches}
            other_events = [event for event in existing if event.get("id") not in match_ids]
            overlap_titles = find_overlapping_titles(parsed.model_dump(), other_events)

            if matches:
                merged = merge_existing_event_records(matches)
                event_id = merged["id"]
                merged = merge_event_fields(merged, parsed, "", text_content)
                merged_file_ids = merge_source_file_ids(matches, file_ids)
                merged_file_ids = await order_file_ids_by_chat_message(db, chat_id, merged_file_ids)
                merged["file_id"] = merged_file_ids[0] if merged_file_ids else ""
                merged["file_ids"] = json.dumps(merged_file_ids, ensure_ascii=False)
                merged["source_file_id"] = merged["file_id"]
                merged["source_file_ids_json"] = merged["file_ids"]
                merged_source_message_ids = merge_source_message_ids(matches, source_message_ids)
                merged["source_message_ids_json"] = json.dumps(
                    merged_source_message_ids, ensure_ascii=False
                )
                merged["source_chat_username"] = (
                    source_chat_username or merged.get("source_chat_username") or ""
                )
                await db.execute(
                    """
                    UPDATE events SET
                        event_type = ?, title = ?, start_time = ?, end_time = ?,
                        location = ?, origin_code = ?, dest_location = ?, dest_code = ?,
                        terminal = ?, arrival_terminal = ?, gate = ?,
                        seat = ?, boarding_door = ?, duration = ?, carrier = ?,
                        aircraft_or_vessel = ?, booking_code = ?, flight_number = ?,
                        notes = ?, raw_text = ?, file_id = ?, file_ids = ?,
                        source_file_id = ?, source_file_ids_json = ?,
                        source_message_ids_json = ?, source_chat_username = ?, agent_fields = ?
                    WHERE id = ?
                    """,
                    (
                        parsed.event_type or merged.get("event_type") or "activity",
                        merged["title"],
                        merged["start_time"],
                        merged["end_time"],
                        merged["location"],
                        merged["origin_code"].upper(),
                        merged["dest_location"],
                        merged["dest_code"].upper(),
                        merged["terminal"],
                        merged["arrival_terminal"],
                        merged["gate"],
                        merged["seat"],
                        merged["boarding_door"],
                        merged["duration"],
                        merged["carrier"],
                        merged["aircraft_or_vessel"],
                        merged["booking_code"],
                        merged["flight_number"],
                        merged["notes"],
                        merged.get("raw_text", ""),
                        merged["file_id"],
                        merged["file_ids"],
                        merged["source_file_id"],
                        merged["source_file_ids_json"],
                        merged["source_message_ids_json"],
                        merged["source_chat_username"],
                        merged["agent_fields"],
                        event_id,
                    ),
                )
                duplicate_ids = [event["id"] for event in matches if event["id"] != event_id]
                if duplicate_ids:
                    await db.executemany(
                        "DELETE FROM events WHERE id = ?",
                        [(duplicate_id,) for duplicate_id in duplicate_ids],
                    )
                merged.update({"id": event_id, "chat_id": chat_id, "is_missing": 0})
                existing = other_events + [merged]
                action_note = "Обновлено существующее событие"
            else:
                ins = await db.execute(
                    """
                    INSERT INTO events (
                        chat_id, event_type, title, start_time, end_time,
                        location, origin_code, dest_location, dest_code,
                        terminal, arrival_terminal, gate,
                        seat, boarding_door, duration, carrier,
                        aircraft_or_vessel, booking_code, flight_number,
                        notes, source_file_id, source_file_ids_json,
                        source_message_ids_json, source_chat_username, is_missing
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                    """,
                    (
                        chat_id,
                        parsed.event_type or "activity",
                        parsed.title.strip(),
                        parsed.start_time.strip(),
                        (parsed.end_time or "").strip(),
                        (parsed.location or "").strip(),
                        (parsed.origin_code or "").strip().upper(),
                        (parsed.dest_location or "").strip(),
                        (parsed.dest_code or "").strip().upper(),
                        (parsed.terminal or "").strip(),
                        (parsed.arrival_terminal or "").strip(),
                        (parsed.gate or "").strip(),
                        (parsed.seat or "").strip(),
                        (parsed.boarding_door or "").strip(),
                        (parsed.duration or "").strip(),
                        (parsed.carrier or "").strip(),
                        (parsed.aircraft_or_vessel or "").strip(),
                        (parsed.booking_code or "").strip(),
                        (parsed.flight_number or "").strip(),
                        (parsed.notes or "").strip(),
                        source_file_id,
                        source_file_ids_json,
                        source_message_ids_json,
                        source_chat_username,
                    ),
                )
                event_id = ins.lastrowid
                event_record = parsed.model_dump()
                event_record.update({
                    "id": event_id,
                    "chat_id": chat_id,
                    "is_missing": 0,
                    "source_file_id": source_file_id,
                    "source_file_ids_json": source_file_ids_json,
                    "source_message_ids_json": source_message_ids_json,
                    "source_chat_username": source_chat_username,
                    "file_id": "",
                    "file_ids": "[]",
                })
                existing.append(event_record)
                action_note = "Добавлено в маршрут"

            logger.info("SAVED event_id=%s chat_id=%s title=%s", event_id, chat_id, parsed.title)
            summaries.append(
                format_parsed_summary(parsed, action_note=action_note, overlap_titles=overlap_titles)
            )

        await db.commit()

    summary_text = "\n\n".join(summaries)
    kb = make_open_app_kb(chat_type, chat_id)
    try:
        await bot.send_message(
            chat_id=chat_id,
            text=summary_text,
            reply_to_message_id=reply_to_message_id,
            reply_markup=kb,
            parse_mode="HTML",
        )
    except Exception as exc:
        logger.warning("Failed to send summary message chat=%s: %s", chat_id, exc)


@dp.message(Command("start", "app"))
async def cmd_start_or_app(message: types.Message):
    kb = make_open_app_kb(message.chat.type, message.chat.id)
    await message.reply("Таймлайн поездки:", reply_markup=kb)


@dp.message()
async def cache_incoming_message(message: types.Message):
    if message.text and message.text.startswith("/"):
        return

    text_content = (message.text or message.caption or "").strip()
    file_ids: list[str] = []

    if message.photo:
        file_ids.append(message.photo[-1].file_id)
    elif message.document:
        mime = (message.document.mime_type or "").lower()
        if mime.startswith("image/") or mime == "application/pdf":
            file_ids.append(message.document.file_id)

    if not text_content and not file_ids:
        return

    now_iso = datetime.now(timezone.utc).isoformat()
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT OR REPLACE INTO raw_messages
                (chat_id, message_id, media_group_id, text_content, file_ids_json, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                message.chat.id,
                message.message_id,
                str(message.media_group_id or ""),
                text_content,
                json.dumps(file_ids, ensure_ascii=False),
                now_iso,
            ),
        )
        # Очистка сообщений старше установленного срока хранения
        cutoff = (datetime.now(timezone.utc) - timedelta(days=RAW_MESSAGE_RETENTION_DAYS)).isoformat()
        await db.execute("DELETE FROM raw_messages WHERE created_at < ?", (cutoff,))
        await db.commit()


@dp.message_reaction()
async def on_message_reaction(event: types.MessageReactionUpdated):
    logger.info("RAW REACTION EVENT: %s", event)
    old_emojis = {
        _norm_emoji(r.emoji) for r in (event.old_reaction or [])
        if getattr(r, "type", "") == "emoji"
    }
    new_emojis = {
        _norm_emoji(r.emoji) for r in (event.new_reaction or [])
        if getattr(r, "type", "") == "emoji"
    }
    logger.info(
        "REACTION chat=%s msg=%s old=%s new=%s",
        event.chat.id,
        event.message_id,
        old_emojis,
        new_emojis
    )

    # Реагируем только когда целевая эмодзи была добавлена
    if TRIGGER_REACTION not in new_emojis or TRIGGER_REACTION in old_emojis:
        return

    chat_id = event.chat.id
    msg_id = event.message_id

    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT * FROM raw_messages WHERE chat_id = ? AND message_id = ?",
            (chat_id, msg_id),
        ) as cur:
            row = await cur.fetchone()

        if not row:
            logger.info("REACTION msg=%s not found in raw_messages", msg_id)
            return

        rows = [dict(row)]
        mg_id = (row["media_group_id"] or "").strip()
        if mg_id:
            async with db.execute(
                "SELECT * FROM raw_messages WHERE chat_id = ? AND media_group_id = ? ORDER BY message_id ASC",
                (chat_id, mg_id),
            ) as cur:
                rows = [dict(r) for r in await cur.fetchall()]

    texts: list[str] = []
    all_file_ids: list[str] = []
    for r in rows:
        t = (r.get("text_content") or "").strip()
        if t and t not in texts:
            texts.append(t)
        try:
            fids = json.loads(r.get("file_ids_json") or "[]")
            if isinstance(fids, list):
                all_file_ids.extend(str(x) for x in fids if x)
        except Exception:
            pass

    await process_triggered_message(
        chat_id=chat_id,
        reply_to_message_id=msg_id,
        text_content="\n".join(texts),
        file_ids=all_file_ids,
        chat_type=getattr(event.chat, "type", "supergroup") or "supergroup",
        source_message_ids=[int(row["message_id"]) for row in rows],
        source_chat_username=getattr(event.chat, "username", "") or "",
    )


def is_database_backup_message(message: Any) -> bool:
    document = getattr(message, "document", None)
    filename = str(getattr(document, "file_name", "") or "")
    caption = str(getattr(message, "caption", "") or "")
    return filename.startswith("travel-bot-backup-") and filename.endswith(".sqlite3") and caption.startswith(
        "Резервная копия базы Travel Bot"
    )


def database_backup_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="♻️ Восстановить эту копию", callback_data="dbrestore:start")
    ]])


def database_restore_confirmation_keyboard(user_id: int, created_at: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(
            text="✅ Подтвердить замену базы",
            callback_data=f"dbrestore:confirm:{user_id}:{created_at}",
        ),
        InlineKeyboardButton(
            text="Отмена",
            callback_data=f"dbrestore:cancel:{user_id}:{created_at}",
        ),
    ]])


@dp.callback_query(F.data.startswith("dbrestore:"))
async def handle_database_restore(callback: types.CallbackQuery):
    message = callback.message
    if not message or not is_database_backup_message(message):
        await callback.answer("Это сообщение не является резервной копией бота.", show_alert=True)
        return

    try:
        await authorize_chat_access(message.chat.id, callback.from_user.id)
    except HTTPException:
        await callback.answer("Восстанавливать базу может только администратор чата.", show_alert=True)
        return

    parts = str(callback.data or "").split(":")
    action = parts[1] if len(parts) > 1 else ""
    if action == "start":
        file_size = getattr(message.document, "file_size", None)
        if file_size and file_size > MAX_DATABASE_BACKUP_SIZE_BYTES:
            await callback.answer("Файл превышает лимит скачивания Telegram (20 МБ).", show_alert=True)
            return
        created_at = int(time.time())
        try:
            await message.edit_reply_markup(
                reply_markup=database_restore_confirmation_keyboard(callback.from_user.id, created_at)
            )
        except Exception as exc:
            logger.warning("Could not show database restore confirmation: %s", exc)
            await callback.answer("Не удалось открыть подтверждение. Попробуйте ещё раз.", show_alert=True)
            return
        await callback.answer("Подтвердите замену всей базы данных.")
        return

    if action not in {"confirm", "cancel"} or len(parts) != 4:
        await callback.answer("Кнопка устарела. Нажмите восстановление ещё раз.", show_alert=True)
        return

    try:
        initiating_user_id = int(parts[2])
        created_at = int(parts[3])
    except ValueError:
        await callback.answer("Кнопка подтверждения недействительна.", show_alert=True)
        return

    if callback.from_user.id != initiating_user_id:
        await callback.answer("Подтвердить операцию может только начавший её администратор.", show_alert=True)
        return
    confirmation_age = time.time() - created_at
    if confirmation_age < 0 or confirmation_age > RESTORE_CONFIRMATION_TTL_SECONDS:
        await message.edit_reply_markup(reply_markup=database_backup_keyboard())
        await callback.answer("Подтверждение истекло. Начните восстановление заново.", show_alert=True)
        return

    if action == "cancel":
        await message.edit_reply_markup(reply_markup=database_backup_keyboard())
        await callback.answer("Восстановление отменено.")
        return

    file_size = getattr(message.document, "file_size", None)
    if file_size and file_size > MAX_DATABASE_BACKUP_SIZE_BYTES:
        await message.edit_reply_markup(reply_markup=database_backup_keyboard())
        await callback.answer("Файл превышает лимит скачивания Telegram (20 МБ).", show_alert=True)
        return

    try:
        await message.edit_reply_markup(reply_markup=None)
    except Exception as exc:
        logger.warning("Could not disable database restore button: %s", exc)
        await callback.answer("Не удалось подтвердить операцию. Попробуйте ещё раз.", show_alert=True)
        return

    await callback.answer("Проверяю файл и восстанавливаю базу…")
    temp_path: Optional[str] = None
    try:
        telegram_file = await bot.get_file(message.document.file_id)
        if telegram_file.file_size and telegram_file.file_size > MAX_DATABASE_BACKUP_SIZE_BYTES:
            raise ValueError("Backup file exceeds Telegram's download limit")
        fd, temp_path = tempfile.mkstemp(suffix=".sqlite3")
        os.close(fd)
        await bot.download_file(telegram_file.file_path, destination=temp_path)
        await restore_database_from_file(temp_path)
    except Exception as exc:
        logger.exception("Database restore failed chat=%s", message.chat.id)
        try:
            await message.edit_reply_markup(reply_markup=database_backup_keyboard())
        except Exception:
            pass
        await bot.send_message(
            message.chat.id,
            "❌ Не удалось проверить или восстановить копию. Текущая база не была заменена.",
        )
        return
    finally:
        if temp_path:
            Path(temp_path).unlink(missing_ok=True)

    try:
        await message.edit_reply_markup(reply_markup=database_backup_keyboard())
    except Exception:
        logger.exception("Could not restore database backup button chat=%s", message.chat.id)

    await bot.send_message(
        message.chat.id,
        "✅ База восстановлена из копии. Данные всей базы заменены содержимым выбранного файла.",
    )


# ==============================================================================
# ГЛАВА 8. REST API ДЛЯ MINI APP
# ==============================================================================
@app.post("/api/database/backup")
async def api_create_database_backup(payload: DatabaseActionRequest, request: Request):
    user = authenticate_mini_app_request(request)
    await authorize_chat_access(payload.chat_id, user["id"])
    enforce_api_rate_limit(user["id"], "backup")

    try:
        snapshot = await create_database_snapshot()
    except Exception as exc:
        logger.exception("Could not create database backup")
        raise HTTPException(status_code=500, detail="Could not create database backup") from exc
    if len(snapshot) > MAX_DATABASE_BACKUP_SIZE_BYTES:
        raise HTTPException(
            status_code=413,
            detail="Database backup is larger than Telegram's 20 MB download limit",
        )

    created_at = datetime.now(timezone.utc)
    timestamp = created_at.strftime("%Y%m%dT%H%M%SZ")
    filename = f"travel-bot-backup-{timestamp}.sqlite3"
    caption = (
        "Резервная копия базы Travel Bot\n"
        f"Создана: {created_at.strftime('%Y-%m-%d %H:%M:%S UTC')}\n"
        "ВНИМАНИЕ: файл содержит данные всех чатов, где работает бот.\n"
        "Для восстановления нажмите кнопку под файлом и подтвердите замену базы."
    )
    try:
        await bot.send_document(
            chat_id=payload.chat_id,
            document=BufferedInputFile(snapshot, filename=filename),
            caption=caption,
            reply_markup=database_backup_keyboard(),
        )
    except Exception as exc:
        logger.exception("Could not send database backup chat=%s", payload.chat_id)
        raise HTTPException(status_code=502, detail="Could not send database backup to chat") from exc

    return {"ok": True, "filename": filename}


@app.post("/api/analyze-gaps")
async def api_analyze_gaps(payload: AnalyzeGapsRequest, request: Request):
    user = authenticate_mini_app_request(request)
    await authorize_chat_access(payload.chat_id, user["id"])
    enforce_api_rate_limit(user["id"], "analyze-gaps")

    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM events WHERE chat_id = ? ORDER BY start_time ASC, id ASC",
            (payload.chat_id,),
        )
        rows = [dict(r) for r in await cur.fetchall()]

    real_events = [r for r in rows if not r.get("is_missing")]
    existing_gaps = {
        (normalize_key(str(r.get("title") or "")), str(r.get("start_time") or ""))
        for r in rows
        if r.get("is_missing")
    }

    found = await analyze_gaps_with_gemini(real_events) or []
    created: list[dict[str, str]] = []

    async with aiosqlite.connect(DB_PATH) as db:
        for g in found:
            if not isinstance(g, dict):
                continue
            title = str(g.get("title") or "").strip()
            start_time = str(g.get("start_time") or "").strip()
            end_time = str(g.get("end_time") or start_time).strip()
            reason = str(g.get("reason") or g.get("notes") or "").strip()
            if not title or not start_time:
                continue

            key = (normalize_key(title), start_time)
            if key in existing_gaps:
                continue
            existing_gaps.add(key)

            item = {
                "title": title,
                "start_time": start_time,
                "end_time": end_time,
                "reason": reason,
            }
            await db.execute(
                """
                INSERT INTO events (
                    chat_id, event_type, title, start_time, end_time,
                    location, notes, is_missing, reason
                ) VALUES (?, 'activity', ?, ?, ?, '', ?, 1, ?)
                """,
                (
                    payload.chat_id,
                    title,
                    start_time,
                    end_time,
                    reason,
                    reason,
                ),
            )
            created.append(item)
        await db.commit()

    return {"ok": True, "created_count": len(created), "created": created}

@app.get("/api/events")
async def api_get_events(request: Request, chat_id: int = Query(...)):
    user = authenticate_mini_app_request(request)
    await authorize_chat_access(chat_id, user["id"])
    items = await fetch_chat_events(chat_id)
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M")
    return JSONResponse({"events": items, "now": now_str})


@app.put("/api/events/{event_id}")
async def api_update_event(event_id: int, payload: EventEditRequest, request: Request):
    user = authenticate_mini_app_request(request)
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM events WHERE id = ?", (event_id,)) as cur:
            row = await cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Event not found")

    event = dict(row)
    await authorize_chat_access(event["chat_id"], user["id"])
    updates = payload.model_dump(exclude_unset=True, exclude_none=True)
    merge_event_id = updates.pop("merge_event_id", None)
    display_file_ids = updates.pop("display_file_ids", None)
    if display_file_ids is not None:
        available_file_ids = parse_file_ids(event.get("file_ids"), event.get("file_id"))
        for file_id in parse_file_ids(event.get("source_file_ids_json"), event.get("source_file_id")):
            if file_id not in available_file_ids:
                available_file_ids.append(file_id)
        if len(set(display_file_ids)) != len(display_file_ids) or any(
            file_id not in available_file_ids for file_id in display_file_ids
        ):
            raise HTTPException(status_code=422, detail="Invalid attachment selection")
        updates["display_file_ids_json"] = json.dumps(
            [file_id for file_id in available_file_ids if file_id in display_file_ids],
            ensure_ascii=False,
        )
    if event.get("is_missing") and "event_type" in updates:
        raise HTTPException(status_code=422, detail="Missing event type cannot be changed")

    for field, value in updates.items():
        value = value.strip()
        if field in {"start_time", "end_time"}:
            if value:
                try:
                    parsed = datetime.fromisoformat(value.replace("T", " "))
                except ValueError:
                    parsed = parse_dt(value)
                if not parsed:
                    raise HTTPException(status_code=422, detail=f"Invalid {field}")
                value = parsed.strftime("%Y-%m-%d %H:%M")
        updates[field] = value

    if "title" in updates and not updates["title"]:
        raise HTTPException(status_code=422, detail="Event title cannot be empty")

    agent_fields = []
    try:
        loaded_agent_fields = json.loads(event.get("agent_fields") or "[]")
        if isinstance(loaded_agent_fields, list):
            agent_fields = [str(field) for field in loaded_agent_fields if field]
    except (TypeError, json.JSONDecodeError):
        pass
    updated_agent_fields = [field for field in agent_fields if field not in updates]
    if updated_agent_fields != agent_fields:
        updates["agent_fields"] = json.dumps(updated_agent_fields, ensure_ascii=False)

    if not updates and merge_event_id is None:
        raise HTTPException(status_code=400, detail="No event fields provided")

    if merge_event_id is not None:
        merge_columns = (
            "event_type", "title", "start_time", "end_time", "location",
            "origin_code", "dest_location", "dest_code", "terminal",
            "arrival_terminal", "gate", "seat", "boarding_door", "duration",
            "carrier", "aircraft_or_vessel", "booking_code", "flight_number",
            "notes", "raw_text", "file_id", "file_ids", "source_file_id",
            "source_file_ids_json", "display_file_ids_json", "source_message_ids_json",
            "source_chat_username", "is_missing", "reason", "agent_fields",
        )
        async with aiosqlite.connect(DB_PATH) as db:
            db.row_factory = aiosqlite.Row
            await db.execute("BEGIN IMMEDIATE")
            async with db.execute(
                "SELECT * FROM events WHERE id = ? AND chat_id = ?",
                (event_id, event["chat_id"]),
            ) as cur:
                current_row = await cur.fetchone()
            async with db.execute(
                "SELECT * FROM events WHERE id = ? AND chat_id = ? AND id != ?",
                (merge_event_id, event["chat_id"], event_id),
            ) as cur:
                source_row = await cur.fetchone()
            if not current_row or not source_row:
                raise HTTPException(status_code=404, detail="Event not found in this chat")

            current = dict(current_row)
            source = dict(source_row)
            if (
                current.get("event_type") != source.get("event_type")
                or bool(current.get("is_missing")) != bool(source.get("is_missing"))
                or ("event_type" in updates and updates["event_type"] != source.get("event_type"))
            ):
                raise HTTPException(status_code=422, detail="Only events of the same type can be merged")

            merged = merge_manual_event_records({**current, **updates}, source)
            merged_file_ids = await order_file_ids_by_chat_message(
                db,
                int(current["chat_id"]),
                parse_file_ids(merged.get("source_file_ids_json"), merged.get("source_file_id")),
            )
            merged["file_id"] = merged_file_ids[0] if merged_file_ids else ""
            merged["file_ids"] = json.dumps(merged_file_ids, ensure_ascii=False)
            merged["source_file_id"] = merged["file_id"]
            merged["source_file_ids_json"] = merged["file_ids"]
            visible_file_ids = set(parse_file_ids(merged.get("display_file_ids_json"), None))
            merged["display_file_ids_json"] = json.dumps(
                [file_id for file_id in merged_file_ids if file_id in visible_file_ids],
                ensure_ascii=False,
            )
            await db.execute(
                "UPDATE events SET "
                + ", ".join(f"{column} = ?" for column in merge_columns)
                + " WHERE id = ? AND chat_id = ?",
                tuple(merged.get(column) for column in merge_columns) + (event_id, event["chat_id"]),
            )
            deleted = await db.execute(
                "DELETE FROM events WHERE id = ? AND chat_id = ?",
                (merge_event_id, event["chat_id"]),
            )
            if deleted.rowcount != 1:
                raise HTTPException(status_code=404, detail="Merge source event not found")
            await db.commit()
    else:
        set_clause = ", ".join(f"{field} = ?" for field in updates)
        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute(
                f"UPDATE events SET {set_clause} WHERE id = ? AND chat_id = ?",
                (*updates.values(), event_id, event["chat_id"]),
            )
            await db.commit()
            if cur.rowcount == 0:
                raise HTTPException(status_code=404, detail="Event not found")
    return {"ok": True}


@app.delete("/api/events/{event_id}")
async def api_delete_event(event_id: int, request: Request):
    user = authenticate_mini_app_request(request)
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT chat_id FROM events WHERE id = ?", (event_id,)) as cur:
            row = await cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Event not found")
    await authorize_chat_access(row["chat_id"], user["id"])

    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "DELETE FROM events WHERE id = ? AND chat_id = ?",
            (event_id, row["chat_id"]),
        )
        await db.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Event not found")
    return {"ok": True}


@app.post("/api/events/{event_id}/refresh")
async def api_refresh_event(event_id: int, request: Request):
    user = authenticate_mini_app_request(request)
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM events WHERE id = ?", (event_id,)) as cur:
            row = await cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Event not found")

    ev = dict(row)
    await authorize_chat_access(ev["chat_id"], user["id"])
    enforce_api_rate_limit(user["id"], "refresh")
    has_key = bool(
        (os.getenv("AERODATABOX_RAPIDAPI_KEY") or "").strip()
        or (globals().get("AERODATABOX_RAPIDAPI_KEY") or "").strip()
    )
    logger.info(
        "REFRESH start id=%s type=%s flight=%s start_time=%s key_set=%s",
        event_id,
        ev.get("event_type"),
        ev.get("flight_number"),
        ev.get("start_time"),
        has_key,
    )
    images_bytes = await download_event_images(ev)
    context_text = build_refresh_context(ev)

    tracked_fields = (
        "flight_number", "terminal", "arrival_terminal",
        "duration", "origin_code", "dest_code", "carrier",
    )
    prev_agent_fields: list[str] = []
    try:
        loaded = json.loads(ev.get("agent_fields") or "[]")
        if isinstance(loaded, list):
            prev_agent_fields = [str(x) for x in loaded if x]
    except Exception:
        prev_agent_fields = []
    agent_set = set(prev_agent_fields)

    api_data: dict[str, str] = {}
    if ev.get("event_type") == "flight" and (ev.get("flight_number") or "").strip():
        flight_date = _extract_flight_date(ev.get("start_time"))
        try:
            api_data = await fetch_flight_aerodatabox(ev["flight_number"], flight_date) or {}
        except Exception as exc:
            logger.warning("REFRESH AeroDataBox failed id=%s: %s", event_id, exc)
            api_data = {}

    fill_prompt = context_text
    if api_data:
        api_summary = ", ".join(f"{k}={v}" for k, v in api_data.items() if v)
        fill_prompt += (
            f"\n\nДанные из авиа-API по номеру рейса: {api_summary}. "
            "Используй их для заполнения недостающих полей и не затирай подтверждённые данные из исходника."
        )
    else:
        fill_prompt += (
            "\n\nЕсли в исходном тексте/скрине не хватает номера рейса, терминала вылета/прилёта "
            "или длительности, попробуй указать их по авиакомпании, маршруту и дате/времени."
        )

    parsed = None
    try:
        parsed = await parse_with_gemini(text=fill_prompt, images_bytes=images_bytes)
    except Exception as exc:
        logger.warning("REFRESH Gemini failed id=%s: %s", event_id, exc)

    candidate_values: dict[str, str] = {}
    all_fields = (
        "event_type", "title", "start_time", "end_time",
        "location", "origin_code", "dest_location", "dest_code",
        "terminal", "arrival_terminal", "gate",
        "seat", "boarding_door", "duration", "carrier",
        "aircraft_or_vessel", "booking_code", "flight_number", "notes",
    )
    for f in all_fields:
        cur_val = str(ev.get(f) or "").strip()
        api_val = str(api_data.get(f) or "").strip()
        raw_gem = getattr(parsed, f, "") if parsed is not None else ""
        gem_val = str(raw_gem or "").strip()

        chosen = cur_val or api_val or gem_val
        if f == "event_type" and not chosen:
            chosen = "activity"
        candidate_values[f] = chosen

        if f in tracked_fields and not cur_val and chosen:
            agent_set.add(f)

    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            UPDATE events SET
                event_type = ?, title = ?, start_time = ?, end_time = ?,
                location = ?, origin_code = ?, dest_location = ?, dest_code = ?,
                terminal = ?, arrival_terminal = ?, gate = ?,
                seat = ?, boarding_door = ?, duration = ?, carrier = ?,
                aircraft_or_vessel = ?, booking_code = ?, flight_number = ?,
                notes = ?, agent_fields = ?
            WHERE id = ? AND chat_id = ?
            """,
            (
                candidate_values["event_type"],
                candidate_values["title"],
                candidate_values["start_time"],
                candidate_values["end_time"],
                candidate_values["location"],
                candidate_values["origin_code"],
                candidate_values["dest_location"],
                candidate_values["dest_code"],
                candidate_values["terminal"],
                candidate_values["arrival_terminal"],
                candidate_values["gate"],
                candidate_values["seat"],
                candidate_values["boarding_door"],
                candidate_values["duration"],
                candidate_values["carrier"],
                candidate_values["aircraft_or_vessel"],
                candidate_values["booking_code"],
                candidate_values["flight_number"],
                candidate_values["notes"],
                json.dumps(sorted(agent_set), ensure_ascii=False),
                event_id,
                ev["chat_id"],
            ),
        )
        await db.commit()

    logger.info("REFRESH done id=%s agent_fields=%s", event_id, sorted(agent_set))
    return {"ok": True, "agent_fields": sorted(agent_set)}


@app.get("/api/file/{file_id}")
async def api_get_file(file_id: str, request: Request):
    user = authenticate_mini_app_request(request)
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            "SELECT chat_id, file_id, file_ids, source_file_id, source_file_ids_json FROM events"
        ) as cur:
            rows = [dict(row) for row in await cur.fetchall()]

    matching_chat_ids = {
        int(row["chat_id"]) for row in rows if event_contains_file_id(row, file_id)
    }
    if not matching_chat_ids:
        raise HTTPException(status_code=404, detail="File not found")

    allowed = False
    for chat_id in matching_chat_ids:
        try:
            await authorize_chat_access(chat_id, user["id"])
            allowed = True
            break
        except HTTPException as exc:
            if exc.status_code != 403:
                raise
    if not allowed:
        raise HTTPException(status_code=403, detail="Access to this file is not allowed")

    try:
        file_info = await bot.get_file(file_id)
        if not file_info.file_path:
            raise RuntimeError("Empty file_path")
        downloaded = await bot.download_file(file_info.file_path)
        if downloaded is None:
            raise RuntimeError("Empty file stream")
        try:
            content = downloaded.read()
        finally:
            downloaded.close()
        ext = (Path(file_info.file_path).suffix or ".jpg").lower()
        media_types = {
            ".png": "image/png",
            ".webp": "image/webp",
            ".pdf": "application/pdf",
        }
        media_type = media_types.get(ext, "image/jpeg")
        return Response(content=content, media_type=media_type)
    except HTTPException:
        raise
    except Exception as exc:
        logger.warning("GET /api/file/%s failed: %s", file_id, exc)
        raise HTTPException(status_code=404, detail="File not found")

# ==============================================================================
# ГЛАВА 9. ФРОНТЕНД MINI APP И ЗАПУСК СЕРВИСА
# ==============================================================================
@app.get("/", response_class=HTMLResponse)
async def webapp_ui():
    show_debug_js = "true" if SHOW_DEBUG else "false"
    html = """<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>Маршрут</title>
    <script src="https://telegram.org/js/telegram-web-app.js"></script>
    <style>
        :root {
            --bg: #0f172a;
            --card: #1e293b;
            --text: #f8fafc;
            --muted: #94a3b8;
            --border: #334155;
            --warn-bg: rgba(250, 204, 21, 0.14);
            --warn-border: #facc15;
            --gap-bg: #ffffff;
            --gap-text: #0f172a;
            --gap-border: #e2e8f0;
        }
        * { box-sizing: border-box; }
        body {
            margin: 0;
            padding: 14px;
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
            background: var(--bg);
            color: var(--text);
        }
        .top-bar {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 12px;
        }
        .top-title {
            font-size: 18px;
            font-weight: 700;
        }
        .btn {
            background: #2563eb;
            color: #fff;
            border: none;
            border-radius: 8px;
            padding: 7px 11px;
            font-size: 13px;
            cursor: pointer;
            text-decoration: none;
            display: inline-flex;
            align-items: center;
            gap: 5px;
        }
        .btn:hover { opacity: 0.92; }
        .btn-ghost {
            background: #334155;
            color: #f8fafc;
        }
        .card {
            position: relative;
            background: var(--card);
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 12px;
            margin-bottom: 10px;
        }
        .card.pressing {
            outline: 1px solid rgba(248, 113, 113, 0.75);
            opacity: 0.92;
        }
        .card.current {
            border-color: #22c55e;
            box-shadow: 0 0 0 1px rgba(34, 197, 94, 0.35);
        }
        .card.overlap {
            background: var(--warn-bg);
            border-color: var(--warn-border);
        }
        .card.gap-white {
            background: var(--gap-bg);
            color: var(--gap-text);
            border-color: var(--gap-border);
            padding: 12px;
        }
        .btn-del-top {
            background: #334155;
            color: #f8fafc;
            border: none;
            border-radius: 8px;
            width: 28px;
            height: 28px;
            font-size: 13px;
            cursor: pointer;
            display: inline-flex;
            align-items: center;
            justify-content: center;
        }
        .flight-top-meta {
            font-size: 12px;
            color: var(--muted);
            margin-bottom: 10px;
        }
        .flight-grid {
            display: grid;
            grid-template-columns: 1fr auto 1fr;
            align-items: center;
            gap: 8px;
            margin: 6px 0 10px;
        }
        .flight-col {
            display: flex;
            flex-direction: column;
            gap: 2px;
            min-width: 0;
        }
        .flight-col.right {
            text-align: right;
            align-items: flex-end;
        }
        .flight-time-date {
            display: flex;
            align-items: baseline;
            gap: 6px;
        }
        .flight-time {
            font-size: 20px;
            font-weight: 800;
            line-height: 1.15;
            color: var(--text);
        }
        .flight-date {
            font-size: 12px;
            color: var(--muted);
        }
        .flight-airport-name {
            font-size: 13px;
            font-weight: 600;
            color: var(--text);
            white-space: nowrap;
            overflow: hidden;
            text-overflow: ellipsis;
            max-width: 100%;
        }
        .flight-code {
            font-size: 12px;
            font-weight: 700;
            color: #38bdf8;
        }
        .gap-pill {
            display: inline-block;
            color: var(--muted);
            font-size: 11px;
            font-weight: 400;
            line-height: 1.3;
            vertical-align: middle;
        }
        .agent-pill {
            display: inline-block;
            background: rgba(168, 85, 247, 0.22);
            color: #e9d5ff;
            border: 1px solid rgba(192, 132, 252, 0.65);
            border-radius: 5px;
            padding: 1px 5px;
            font-size: 11px;
            font-weight: 600;
            line-height: 1.3;
            vertical-align: middle;
        }
        .flight-mid {
            display: flex;
            flex-direction: column;
            align-items: center;
            justify-content: center;
            gap: 3px;
            min-width: 68px;
        }
        .flight-dur {
            font-size: 11px;
            color: var(--muted);
            white-space: nowrap;
        }
        .flight-line {
            width: 100%;
            height: 1px;
            background: #475569;
            position: relative;
        }
        .flight-line::after {
            content: "▸";
            position: absolute;
            right: -3px;
            top: -8px;
            font-size: 12px;
            color: #94a3b8;
        }
        .card-meta-line {
            font-size: 12px;
            color: var(--muted);
            margin-bottom: 8px;
        }
        .card-kv-row {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 6px 10px;
            font-size: 12px;
            color: var(--text);
            margin-top: 6px;
        }
        .card-kv-label {
            color: var(--muted);
        }
        .actions-row {
            display: flex;
            flex-direction: column;
            align-items: stretch;
            gap: 7px;
            margin-top: 10px;
        }
        .actions-primary-row,
        .actions-secondary-row {
            display: flex;
            flex-wrap: nowrap;
            align-items: center;
            gap: 7px;
            overflow-x: auto;
            scrollbar-width: none;
        }
        .actions-primary-row::-webkit-scrollbar,
        .actions-secondary-row::-webkit-scrollbar {
            display: none;
        }
        .actions-row .btn {
            flex: 0 0 auto;
        }
        .actions-secondary-row .btn-info-corner {
            margin-left: 0;
        }
        .actions-secondary-row > :first-child {
            margin-left: auto;
        }
        #edit-modal {
            display: none;
            position: fixed;
            inset: 0;
            z-index: 1100;
            padding: 14px;
            align-items: center;
            justify-content: center;
            background: rgba(0, 0, 0, 0.78);
        }
        #edit-modal.open {
            display: flex;
        }
        .edit-panel {
            display: flex;
            flex-direction: column;
            width: min(680px, 100%);
            max-height: 92vh;
            max-height: 92dvh;
            overflow: hidden;
            background: var(--bg);
            border: 1px solid var(--border);
            border-radius: 14px;
            padding: 14px;
        }
        .edit-header,
        .edit-footer {
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 8px;
        }
        .edit-header {
            padding-bottom: 10px;
            border-bottom: 1px solid var(--border);
        }
        .edit-title {
            margin: 0;
            font-size: 18px;
        }
        .edit-fields {
            display: grid;
            flex: 1 1 auto;
            grid-template-columns: repeat(2, minmax(0, 1fr));
            gap: 10px;
            min-height: 0;
            overflow-y: auto;
            padding: 12px 2px;
        }
        .edit-field {
            display: flex;
            flex-direction: column;
            gap: 5px;
            min-width: 0;
            color: var(--muted);
            font-size: 12px;
        }
        .edit-field-wide {
            grid-column: 1 / -1;
        }
        .edit-attachments {
            grid-column: 1 / -1;
            border: 1px solid var(--border);
            border-radius: 10px;
            padding: 10px;
        }
        .edit-merge-section {
            grid-column: 1 / -1;
        }
        .edit-merge-help {
            margin: 0;
            color: var(--muted);
            font-size: 11px;
        }
        .edit-attachments-title {
            display: block;
            margin-bottom: 4px;
            color: var(--text);
            font-size: 13px;
            font-weight: 600;
        }
        .edit-attachments-help {
            margin: 0 0 8px;
            color: var(--muted);
            font-size: 11px;
        }
        .edit-attachment-option {
            display: flex;
            align-items: center;
            gap: 8px;
            margin-top: 6px;
            color: var(--text);
            font-size: 13px;
        }
        .edit-input {
            width: 100%;
            min-height: 38px;
            padding: 8px 10px;
            border: 1px solid var(--border);
            border-radius: 8px;
            background: var(--card);
            color: var(--text);
            font: inherit;
            font-size: 14px;
        }
        .edit-input:focus {
            outline: 2px solid #38bdf8;
            outline-offset: 1px;
        }
        textarea.edit-input {
            min-height: 76px;
            resize: vertical;
        }
        .edit-error {
            min-height: 1.2em;
            color: #fca5a5;
            font-size: 12px;
        }
        .edit-footer {
            justify-content: flex-end;
            padding-top: 10px;
            border-top: 1px solid var(--border);
        }
        @media (max-width: 480px) {
            .edit-fields {
                grid-template-columns: 1fr;
            }
            .edit-field-wide {
                grid-column: auto;
            }
        }
        .info-modal {
            display: none;
            position: fixed;
            inset: 0;
            background: var(--bg);
            z-index: 1000;
            flex-direction: column;
            padding: 14px;
            overflow-y: auto;
        }
        .info-modal.open {
            display: flex;
        }
        .info-header {
            display: flex;
            justify-content: space-between;
            align-items: flex-start;
            gap: 10px;
            padding-bottom: 10px;
            border-bottom: 1px solid var(--border);
        }
        .info-title {
            font-size: 18px;
            font-weight: 800;
            line-height: 1.25;
        }
        .info-sub {
            font-size: 12px;
            color: var(--muted);
            margin-top: 4px;
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 6px;
        }
        .info-status {
            background: rgba(56, 189, 248, 0.16);
            color: #7dd3fc;
            border: 1px solid rgba(56, 189, 248, 0.45);
            border-radius: 6px;
            padding: 2px 7px;
            font-size: 11px;
            font-weight: 700;
        }
        .info-body {
            flex: 1;
            overflow-y: auto;
            padding: 12px 0;
            display: flex;
            flex-direction: column;
            gap: 12px;
        }
        .info-section {
            background: var(--card);
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 11px 12px;
        }
        .info-sec-title {
            font-size: 12px;
            font-weight: 800;
            letter-spacing: 0.04em;
            color: #38bdf8;
            margin-bottom: 8px;
        }
        .info-row {
            display: flex;
            justify-content: space-between;
            align-items: baseline;
            gap: 10px;
            font-size: 13px;
            padding: 4px 0;
            border-bottom: 1px solid rgba(148, 163, 184, 0.12);
        }
        .info-row:last-child {
            border-bottom: none;
        }
        .info-k {
            color: var(--muted);
            flex-shrink: 0;
        }
        .info-v {
            text-align: right;
            font-weight: 600;
            word-break: break-word;
        }
        .info-footer {
            display: flex;
            justify-content: space-between;
            gap: 8px;
            padding-top: 10px;
            border-top: 1px solid var(--border);
        }
        .btn-info-corner {
            margin-left: auto;
            background: #334155;
            color: #e2e8f0;
            padding: 7px 10px;
            font-weight: 700;
        }
        .badge-row {
            display: flex;
            flex-wrap: wrap;
            gap: 6px;
            margin-bottom: 8px;
        }
        .badge {
            font-size: 11px;
            font-weight: 700;
            padding: 2px 8px;
            border-radius: 999px;
        }
        .badge-now {
            background: #22c55e;
            color: #052e16;
        }
        .badge-overlap {
            background: #facc15;
            color: #1e293b;
        }
        .main-title {
            font-size: 16px;
            font-weight: 700;
            margin-bottom: 6px;
        }
        .line {
            font-size: 13px;
            line-height: 1.45;
            margin-bottom: 3px;
        }
        .sub {
            font-size: 12px;
            opacity: 0.82;
            margin-top: 4px;
        }
        .card-notes {
            white-space: pre-wrap;
            overflow-wrap: anywhere;
        }
        details.past-box {
            margin-bottom: 14px;
        }
        details.past-box > summary {
            cursor: pointer;
            color: var(--muted);
            font-weight: 600;
            margin-bottom: 8px;
        }
        .empty {
            color: var(--muted);
            padding: 14px;
            background: rgba(30, 41, 59, 0.55);
            border-radius: 10px;
            font-size: 14px;
        }
        .action-status {
            min-height: 1.2em;
        }
        .action-status.status-success {
            color: #86efac;
        }
        .action-status.status-error {
            color: #fca5a5;
        }
        #modal {
            display: none;
            position: fixed;
            inset: 0;
            background: rgba(0, 0, 0, 0.85);
            z-index: 999;
            padding: 0;
            align-items: center;
            justify-content: center;
            flex-direction: column;
        }
        #modal.open {
            display: flex;
        }
        .image-viewer {
            position: absolute;
            inset: 0;
            overflow: auto;
            overscroll-behavior: contain;
            touch-action: pan-x pan-y;
            display: flex;
            align-items: flex-start;
            justify-content: flex-start;
        }
        .image-controls {
            position: absolute;
            z-index: 1;
            left: 8px;
            right: 8px;
            bottom: calc(12px + env(safe-area-inset-bottom));
            display: flex;
            flex-wrap: wrap;
            justify-content: center;
            gap: 8px;
            padding: 8px;
            border-radius: 12px;
            background: rgba(15, 23, 42, 0.82);
        }
        #modal img {
            display: block;
            flex: 0 0 auto;
            border-radius: 10px;
            user-select: none;
            -webkit-user-drag: none;
        }
    </style>
</head>
<body>
    <div id="debug-banner"></div>
    <div class="top-bar">
        <div class="top-title">Маршрут</div>
        <div style="display:flex; gap:8px;">
            <button class="btn btn-ghost" type="button" title="Создать и отправить в этот чат резервную копию всей базы" aria-label="Создать резервную копию всей базы" onclick="createDatabaseBackup(this)">
                <svg aria-hidden="true" width="20" height="20" viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg">
                    <path d="M12 16V4m0 0L7 9m5-5 5 5M5 20h14" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" />
                </svg>
            </button>
            <button class="btn" id="analyze-btn" title="Проанализировать пробелы в маршруте с помощью ИИ" aria-label="Проанализировать пробелы в маршруте с помощью ИИ" onclick="analyzeGaps(this)">🧭Анализ</button>
            <button class="btn btn-ghost" type="button" title="Обновить маршрут" aria-label="Обновить маршрут" onclick="refreshRoute(this)">
                <svg aria-hidden="true" width="20" height="20" viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg">
                    <path d="M20 7V12H15M19 12A7 7 0 1 1 17.05 7.05L20 10" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" />
                </svg>
            </button>
        </div>
    </div>
    <div id="action-status" class="sub action-status" style="margin-bottom:10px;"></div>

    <details class="past-box" id="past-details">
        <summary id="past-summary">Прошедшие этапы (0)</summary>
        <div id="past-container"></div>
    </details>

    <div id="upcoming-container">Загрузка маршрута...</div>

    <div id="modal" onclick="closeModal()">
        <div class="image-viewer" id="image-viewer" onclick="event.stopPropagation()">
            <img id="modal-img" src="" alt="Вложение" />
        </div>
        <div class="image-controls" onclick="event.stopPropagation()">
            <button class="btn btn-ghost" title="Уменьшить изображение" aria-label="Уменьшить изображение" onclick="changeImageZoom(-0.25)">−</button>
            <button class="btn btn-ghost" id="zoom-level" title="Сбросить масштаб" aria-label="Сбросить масштаб" onclick="resetImageZoom()">100%</button>
            <button class="btn btn-ghost" title="Увеличить изображение" aria-label="Увеличить изображение" onclick="changeImageZoom(0.25)">+</button>
            <button class="btn btn-ghost" title="Закрыть просмотр вложения" aria-label="Закрыть просмотр вложения" onclick="closeModal()">Закрыть</button>
        </div>
    </div>
    <div id="info-modal" class="info-modal">
        <div class="info-header">
            <div>
                <div id="info-title" class="info-title">Рейс</div>
                <div id="info-sub" class="info-sub"></div>
            </div>
            <button class="btn-del-top" title="Закрыть информацию о рейсе" aria-label="Закрыть информацию о рейсе" onclick="closeFlightInfo()">✕</button>
        </div>
        <div id="info-body" class="info-body"></div>
        <div class="info-footer">
            <button id="info-refresh-btn" class="btn btn-ghost" title="Повторно получить данные рейса" aria-label="Повторно получить данные рейса">🔄 Обновить данные</button>
            <button class="btn" title="Закрыть информацию о рейсе" aria-label="Закрыть информацию о рейсе" onclick="closeFlightInfo()">Закрыть</button>
        </div>
    </div>
    <div id="edit-modal" role="dialog" aria-modal="true" aria-labelledby="edit-modal-title" onclick="if (event.target === this) closeEditEvent()">
        <form class="edit-panel" onsubmit="saveEventEdit(event)">
            <div class="edit-header">
                <h2 id="edit-modal-title" class="edit-title">Редактирование карточки</h2>
                <button class="btn-del-top" type="button" title="Закрыть редактирование" aria-label="Закрыть редактирование" onclick="closeEditEvent()">✕</button>
            </div>
            <div id="edit-fields" class="edit-fields"></div>
            <div id="edit-error" class="edit-error" role="alert"></div>
            <div class="edit-footer">
                <button class="btn btn-ghost" type="button" onclick="closeEditEvent()">Закрыть</button>
                <button id="edit-save-btn" class="btn" type="submit">Сохранить</button>
            </div>
        </form>
    </div>

    <script>
        const tg = window.Telegram && window.Telegram.WebApp;
        if (tg && tg.expand) tg.expand();
        const initData = tg && tg.initData ? tg.initData : '';

        async function apiFetch(url, options = {}) {
            const headers = new Headers(options.headers || {});
            if (initData) headers.set('X-Telegram-Init-Data', initData);
            return fetch(url, { ...options, headers });
        }

        const params = new URLSearchParams(window.location.search);
        let chatId = params.get('chat_id');

        const startParam = tg && tg.initDataUnsafe && tg.initDataUnsafe.start_param;
        if (!chatId && typeof startParam === 'string') {
            const exactChatId = startParam.match(/^c_(-?\d+)$/);
            if (exactChatId) chatId = exactChatId[1];

            const parts = startParam.split('_');
            if (!chatId && parts.length === 3 && parts[0] === 'c') {
                const num = parts[1];
                if (parts[2] === 'm') {
                    chatId = num.startsWith('100') ? `-${num}` : `-100${num}`;
                } else {
                    chatId = num;
                }
            }
        }

        if (__SHOW_DEBUG__) {
            document.getElementById('debug-banner').innerHTML =
                `<div style="font-size:12px; opacity:0.6; margin-bottom:8px;">DEBUG: chatId=${chatId} | startParam=${startParam}</div>`;
        }

        const WEEKDAYS = ['вс', 'пн', 'вт', 'ср', 'чт', 'пт', 'сб'];
        const MONTHS = ['янв', 'фев', 'мар', 'апр', 'май', 'июн', 'июл', 'авг', 'сен', 'окт', 'ноя', 'дек'];

        function parseLocalDate(str) {
            if (!str) return null;
            const norm = String(str).trim().replace(' ', 'T');
            const d = new Date(norm);
            return isNaN(d.getTime()) ? null : d;
        }

        function fmtDayMonth(d) {
            if (!d) return '';
            return `${WEEKDAYS[d.getDay()]}, ${d.getDate()} ${MONTHS[d.getMonth()]}`;
        }

        function fmtTime(d) {
            if (!d) return '';
            const hh = String(d.getHours()).padStart(2, '0');
            const mm = String(d.getMinutes()).padStart(2, '0');
            return `${hh}:${mm}`;
        }

        function esc(s) {
            return String(s || '')
                .replace(/&/g, '&amp;')
                .replace(/</g, '&lt;')
                .replace(/>/g, '&gt;')
                .replace(/"/g, '&quot;');
        }

        const EDIT_FIELDS = [
            { key: 'event_type', label: 'Тип события', type: 'select', options: [
                ['hotel', 'Отель / проживание'], ['flight', 'Авиарейс'], ['cruise', 'Круиз'],
                ['train_bus', 'Поезд / автобус'], ['transfer', 'Трансфер'], ['activity', 'Мероприятие']
            ] },
            { key: 'title', label: 'Название', wide: true },
            { key: 'start_time', label: 'Начало', type: 'datetime-local' },
            { key: 'end_time', label: 'Окончание', type: 'datetime-local' },
            { key: 'location', label: 'Место / пункт отправления' },
            { key: 'origin_code', label: 'Код отправления' },
            { key: 'dest_location', label: 'Место / пункт назначения' },
            { key: 'dest_code', label: 'Код назначения' },
            { key: 'terminal', label: 'Терминал вылета / платформа' },
            { key: 'arrival_terminal', label: 'Терминал прибытия' },
            { key: 'gate', label: 'Выход / путь' },
            { key: 'seat', label: 'Посадочное место' },
            { key: 'boarding_door', label: 'Дверь посадки' },
            { key: 'duration', label: 'Длительность' },
            { key: 'carrier', label: 'Авиакомпания / перевозчик' },
            { key: 'aircraft_or_vessel', label: 'Транспорт / судно' },
            { key: 'booking_code', label: 'Номер бронирования' },
            { key: 'flight_number', label: 'Номер рейса / транспорта' },
            { key: 'notes', label: 'Заметки', type: 'textarea', wide: true },
            { key: 'reason', label: 'Причина пробела', type: 'textarea', wide: true, missingOnly: true }
        ];

        function dateTimeLocalValue(value) {
            const date = parseLocalDate(value);
            if (!date) return '';
            const pad = (part) => String(part).padStart(2, '0');
            return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
        }

        function eventAttachmentIds(event) {
            if (Array.isArray(event.available_file_ids)) return event.available_file_ids;
            const ids = [];
            for (const raw of [event.file_ids, event.source_file_ids, event.source_file_ids_json]) {
                if (Array.isArray(raw)) {
                    ids.push(...raw);
                } else if (typeof raw === 'string') {
                    try {
                        const parsed = JSON.parse(raw);
                        if (Array.isArray(parsed)) ids.push(...parsed);
                    } catch (_) {}
                }
            }
            for (const single of [event.file_id, event.source_file_id]) {
                if (single) ids.push(single);
            }
            return [...new Set(ids.map(value => String(value || '').trim()).filter(Boolean))];
        }

        function setActionStatus(message, state = '') {
            const statusEl = document.getElementById('action-status');
            if (!statusEl) return;
            statusEl.textContent = message;
            statusEl.className = `sub action-status${state ? ` status-${state}` : ''}`;
        }

        function actionErrorMessage(response, fallback) {
            if (response.status === 429) return 'Слишком частые запросы. Попробуйте позже.';
            return `${fallback} (ошибка ${response.status})`;
        }

        let modalObjectUrl = null;
        let modalImageZoom = 1;
        let modalImageBaseSize = null;
        let modalPinchStartDistance = 0;
        let modalPinchStartZoom = 1;
        let modalPinchInProgress = false;
        let modalLastTapAt = 0;

        function fitModalImage() {
            const image = document.getElementById('modal-img');
            const viewer = document.getElementById('image-viewer');
            if (!image.naturalWidth || !image.naturalHeight) return;
            const fitScale = Math.min(
                viewer.clientWidth / image.naturalWidth,
                viewer.clientHeight / image.naturalHeight,
                1
            );
            modalImageBaseSize = {
                width: image.naturalWidth * fitScale,
                height: image.naturalHeight * fitScale
            };
            updateModalImageSize();
        }

        function updateModalImageSize() {
            if (!modalImageBaseSize) return;
            const image = document.getElementById('modal-img');
            const viewer = document.getElementById('image-viewer');
            const width = modalImageBaseSize.width * modalImageZoom;
            const height = modalImageBaseSize.height * modalImageZoom;
            image.style.width = `${width}px`;
            image.style.height = `${height}px`;
            image.style.marginLeft = `${Math.max(0, (viewer.clientWidth - width) / 2)}px`;
            image.style.marginTop = `${Math.max(0, (viewer.clientHeight - height) / 2)}px`;
            document.getElementById('zoom-level').textContent = `${Math.round(modalImageZoom * 100)}%`;
        }

        function changeImageZoom(delta) {
            modalImageZoom = Math.min(4, Math.max(0.5, modalImageZoom + delta));
            updateModalImageSize();
        }

        function resetImageZoom() {
            modalImageZoom = 1;
            updateModalImageSize();
        }

        function touchDistance(touches) {
            const dx = touches[0].clientX - touches[1].clientX;
            const dy = touches[0].clientY - touches[1].clientY;
            return Math.hypot(dx, dy);
        }

        function handleImageTouchStart(event) {
            if (event.touches.length !== 2) return;
            event.preventDefault();
            modalPinchInProgress = true;
            modalPinchStartDistance = touchDistance(event.touches);
            modalPinchStartZoom = modalImageZoom;
            modalLastTapAt = 0;
        }

        function handleImageTouchMove(event) {
            if (event.touches.length !== 2 || !modalPinchStartDistance) return;
            event.preventDefault();

            const viewer = document.getElementById('image-viewer');
            const image = document.getElementById('modal-img');
            const rect = image.getBoundingClientRect();
            const focusX = (event.touches[0].clientX + event.touches[1].clientX) / 2;
            const focusY = (event.touches[0].clientY + event.touches[1].clientY) / 2;
            const relativeX = rect.width ? (focusX - rect.left) / rect.width : 0.5;
            const relativeY = rect.height ? (focusY - rect.top) / rect.height : 0.5;
            const oldPointX = rect.left + relativeX * rect.width;
            const oldPointY = rect.top + relativeY * rect.height;

            modalImageZoom = Math.min(4, Math.max(0.5,
                modalPinchStartZoom * touchDistance(event.touches) / modalPinchStartDistance
            ));
            updateModalImageSize();

            const newRect = image.getBoundingClientRect();
            viewer.scrollLeft += newRect.left + relativeX * newRect.width - oldPointX;
            viewer.scrollTop += newRect.top + relativeY * newRect.height - oldPointY;
        }

        function handleImageTouchEnd(event) {
            if (modalPinchInProgress) {
                if (!event.touches.length) {
                    modalPinchInProgress = false;
                    modalPinchStartDistance = 0;
                }
                return;
            }
            if (event.changedTouches.length !== 1 || event.touches.length) return;

            const now = Date.now();
            if (now - modalLastTapAt < 300) {
                event.preventDefault();
                modalImageZoom = modalImageZoom > 1 ? 1 : 2;
                updateModalImageSize();
                modalLastTapAt = 0;
            } else {
                modalLastTapAt = now;
            }
        }

        const imageViewer = document.getElementById('image-viewer');
        imageViewer.addEventListener('touchstart', handleImageTouchStart, { passive: false });
        imageViewer.addEventListener('touchmove', handleImageTouchMove, { passive: false });
        imageViewer.addEventListener('touchend', handleImageTouchEnd, { passive: false });
        imageViewer.addEventListener('touchcancel', () => {
            modalPinchInProgress = false;
            modalPinchStartDistance = 0;
        });

        async function openImg(fileId) {
            const response = await apiFetch(`/api/file/${encodeURIComponent(fileId)}`);
            if (!response.ok) return;
            const blob = await response.blob();
            if (modalObjectUrl) URL.revokeObjectURL(modalObjectUrl);
            modalObjectUrl = URL.createObjectURL(blob);
            const image = document.getElementById('modal-img');
            image.onload = fitModalImage;
            modalImageZoom = 1;
            modalImageBaseSize = null;
            image.src = modalObjectUrl;
            document.getElementById('modal').classList.add('open');
            if (tg && tg.BackButton && tg.BackButton.show) tg.BackButton.show();
            if (image.complete) fitModalImage();
        }

        function closeModal() {
            document.getElementById('modal').classList.remove('open');
            if (tg && tg.BackButton && tg.BackButton.hide) tg.BackButton.hide();
            const image = document.getElementById('modal-img');
            image.src = '';
            image.style.width = '';
            image.style.height = '';
            image.style.marginLeft = '';
            image.style.marginTop = '';
            modalImageBaseSize = null;
            if (modalObjectUrl) URL.revokeObjectURL(modalObjectUrl);
            modalObjectUrl = null;
        }

        if (tg && tg.BackButton && tg.BackButton.onClick) {
            tg.BackButton.onClick(() => {
                if (document.getElementById('modal').classList.contains('open')) closeModal();
            });
        }

        let currentEditEventId = null;
        let currentEditEvent = null;

        function openEditEvent(id) {
            const event = (window.__LAST_EVENTS__ || []).find(item => Number(item.id) === Number(id));
            if (!event) {
                setActionStatus('Не удалось найти карточку для редактирования.', 'error');
                return;
            }
            currentEditEventId = Number(id);
            currentEditEvent = event;
            document.getElementById('edit-modal-title').textContent = event.is_missing
                ? 'Редактирование карточки пробела'
                : 'Редактирование карточки';
            const fields = EDIT_FIELDS.filter(field => !field.missingOnly || event.is_missing);
            const fieldsHtml = fields.map(field => {
                const rawValue = field.key === 'reason'
                    ? (event.reason || event.notes || '')
                    : (event[field.key] || '');
                const value = field.type === 'datetime-local'
                    ? dateTimeLocalValue(rawValue)
                    : String(rawValue);
                let control;
                if (field.type === 'select') {
                    control = `<select class="edit-input" data-edit-field="${field.key}">${field.options.map(([key, label]) =>
                        `<option value="${key}"${String(rawValue) === key ? ' selected' : ''}>${label}</option>`
                    ).join('')}</select>`;
                } else if (field.type === 'textarea') {
                    control = `<textarea class="edit-input" data-edit-field="${field.key}">${esc(value)}</textarea>`;
                } else {
                    control = `<input class="edit-input" type="${field.type || 'text'}" data-edit-field="${field.key}" value="${esc(value)}" />`;
                }
                return `<label class="edit-field${field.wide ? ' edit-field-wide' : ''}">${field.label}${control}</label>`;
            }).join('');
            const attachmentIds = eventAttachmentIds(event);
            const displayFileIds = new Set(Array.isArray(event.display_file_ids)
                ? event.display_file_ids
                : attachmentIds);
            const attachmentsHtml = attachmentIds.length
                ? `<div class="edit-attachments">
                    <span class="edit-attachments-title">Скрины на карточке</span>
                    <p class="edit-attachments-help">Снимите отметки у лишних скринов. Оригиналы останутся доступны для повторного распознавания.</p>
                    ${attachmentIds.map((fileId, idx) => `<label class="edit-attachment-option">
                        <input type="checkbox" data-display-file-id="${esc(fileId)}"${displayFileIds.has(fileId) ? ' checked' : ''} />
                        Скрин ${idx + 1}
                    </label>`).join('')}
                </div>`
                : '';
            const mergeCandidates = (window.__LAST_EVENTS__ || []).filter(candidate =>
                Number(candidate.id) !== Number(event.id)
                && candidate.event_type === event.event_type
                && Boolean(candidate.is_missing) === Boolean(event.is_missing)
            );
            const mergeOptions = mergeCandidates.map(candidate => {
                const title = candidate.title || 'Без названия';
                const startTime = candidate.start_time || 'без даты';
                return `<option value="${Number(candidate.id)}">${esc(title)} — ${esc(startTime)}</option>`;
            }).join('');
            const mergeHtml = `<div class="edit-field edit-merge-section">
                Карточка для объединения
                <select id="edit-merge-target" class="edit-input" onchange="updateEditSaveButton()">
                    <option value="">Не объединять</option>${mergeOptions}
                </select>
                <p class="edit-merge-help">Карточка, выбранная здесь, будет удалена после успешного объединения. Название, даты и места сохраняются из текущей карточки; остальные сведения и источники добавляются.</p>
            </div>`;
            document.getElementById('edit-fields').innerHTML = fieldsHtml + attachmentsHtml + mergeHtml;
            document.getElementById('edit-error').textContent = '';
            updateEditSaveButton();
            document.getElementById('edit-modal').classList.add('open');
            const firstField = document.querySelector('#edit-fields [data-edit-field]');
            if (firstField) firstField.focus();
        }

        function updateEditSaveButton() {
            const mergeTarget = document.getElementById('edit-merge-target');
            const saveButton = document.getElementById('edit-save-btn');
            if (saveButton) saveButton.textContent = mergeTarget && mergeTarget.value
                ? 'Сохранить и объединить'
                : 'Сохранить';
        }

        function confirmEventMerge(message) {
            if (tg && typeof tg.showConfirm === 'function') {
                return new Promise(resolve => tg.showConfirm(message, resolve));
            }
            return Promise.resolve(window.confirm(message));
        }

        function closeEditEvent() {
            document.getElementById('edit-modal').classList.remove('open');
            currentEditEventId = null;
            currentEditEvent = null;
            document.getElementById('edit-save-btn').textContent = 'Сохранить';
        }

        async function saveEventEdit(event) {
            event.preventDefault();
            if (!currentEditEventId) return;
            const saveBtn = document.getElementById('edit-save-btn');
            const errorEl = document.getElementById('edit-error');
            const payload = {};
            document.querySelectorAll('#edit-fields [data-edit-field]').forEach(field => {
                const key = field.dataset.editField;
                const definition = EDIT_FIELDS.find(item => item.key === key);
                const originalRaw = key === 'reason'
                    ? (currentEditEvent.reason || currentEditEvent.notes || '')
                    : (currentEditEvent[key] || '');
                const originalValue = definition.type === 'datetime-local'
                    ? dateTimeLocalValue(originalRaw)
                    : String(originalRaw);
                const value = field.type === 'datetime-local'
                    ? field.value.replace('T', ' ')
                    : field.value;
                if (field.value !== originalValue) payload[key] = value;
            });
            const mergeTarget = document.getElementById('edit-merge-target');
            if (mergeTarget && mergeTarget.value) {
                payload.merge_event_id = Number(mergeTarget.value);
            }
            const attachmentControls = [...document.querySelectorAll('#edit-fields [data-display-file-id]')];
            if (attachmentControls.length) {
                const selectedFileIds = attachmentControls
                    .filter(control => control.checked)
                    .map(control => control.dataset.displayFileId);
                const originalFileIds = Array.isArray(currentEditEvent.display_file_ids)
                    ? currentEditEvent.display_file_ids
                    : eventAttachmentIds(currentEditEvent);
                if (JSON.stringify(selectedFileIds) !== JSON.stringify(originalFileIds)) {
                    payload.display_file_ids = selectedFileIds;
                }
            }
            if (!Object.keys(payload).length) {
                closeEditEvent();
                setActionStatus('Изменений нет.', 'success');
                return;
            }
            if (payload.merge_event_id) {
                const sourceEvent = (window.__LAST_EVENTS__ || []).find(
                    item => Number(item.id) === payload.merge_event_id
                );
                const sourceTitle = sourceEvent && sourceEvent.title ? sourceEvent.title : 'выбранная карточка';
                const confirmed = await confirmEventMerge(
                    `Объединить текущую карточку с «${sourceTitle}»? Выбранная карточка будет удалена.`
                );
                if (!confirmed) return;
            }
            saveBtn.disabled = true;
            errorEl.textContent = '';
            setActionStatus('Сохраняю изменения карточки...');
            try {
                const response = await apiFetch(`/api/events/${currentEditEventId}`, {
                    method: 'PUT',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(payload)
                });
                if (!response.ok) {
                    errorEl.textContent = response.status === 403
                        ? 'Нет прав на изменение этой карточки.'
                        : payload.merge_event_id && response.status === 404
                            ? 'Выбранная карточка больше недоступна. Обновите маршрут и попробуйте снова.'
                            : payload.merge_event_id && response.status === 422
                                ? 'Можно объединить только карточки одного типа.'
                                : 'Не удалось сохранить. Проверьте поля и попробуйте ещё раз.';
                    setActionStatus('Изменения не сохранены.', 'error');
                    return;
                }
                closeEditEvent();
                const loaded = await load();
                setActionStatus(
                    loaded
                        ? (payload.merge_event_id ? 'Карточки объединены.' : 'Изменения сохранены.')
                        : (payload.merge_event_id
                            ? 'Карточки объединены, но маршрут не удалось обновить.'
                            : 'Изменения сохранены, но маршрут не удалось обновить.'),
                    loaded ? 'success' : 'error'
                );
            } catch (_) {
                if (document.getElementById('edit-modal').classList.contains('open')) {
                    errorEl.textContent = 'Не удалось сохранить. Проверьте соединение и попробуйте ещё раз.';
                }
                setActionStatus('Не удалось сохранить изменения. Проверьте соединение.', 'error');
            } finally {
                saveBtn.disabled = false;
            }
        }

        async function deleteEvent(id, btnEl) {
            if (btnEl) btnEl.disabled = true;
            setActionStatus('Удаляю карточку...');
            try {
                const res = await apiFetch(`/api/events/${id}`, { method: 'DELETE' });
                if (!res.ok) {
                    setActionStatus(actionErrorMessage(res, 'Не удалось удалить карточку'), 'error');
                    return;
                }
                const loaded = await load();
                setActionStatus(
                    loaded ? 'Карточка удалена.' : 'Карточка удалена, но список не удалось обновить.',
                    loaded ? 'success' : 'error'
                );
            } catch (_) {
                setActionStatus('Не удалось удалить карточку. Проверьте соединение.', 'error');
            } finally {
                if (btnEl) btnEl.disabled = false;
            }
        }

        async function refreshCard(id, btnEl) {
            if (btnEl) btnEl.disabled = true;
            setActionStatus('Обновляю данные карточки...');
            try {
                const res = await apiFetch(`/api/events/${id}/refresh`, { method: 'POST' });
                if (!res.ok) {
                    setActionStatus(actionErrorMessage(res, 'Не удалось обновить карточку'), 'error');
                    return false;
                }
                const loaded = await load();
                setActionStatus(
                    loaded ? 'Данные карточки обновлены.' : 'Данные обновлены, но список не удалось перезагрузить.',
                    loaded ? 'success' : 'error'
                );
                return loaded;
            } catch (_) {
                setActionStatus('Не удалось обновить карточку. Проверьте соединение.', 'error');
                return false;
            } finally {
                if (btnEl) btnEl.disabled = false;
            }
        }

        async function refreshRoute(btnEl) {
            if (btnEl) btnEl.disabled = true;
            setActionStatus('Обновляю маршрут...');
            try {
                const loaded = await load();
                setActionStatus(
                    loaded ? 'Маршрут обновлён.' : 'Не удалось обновить маршрут.',
                    loaded ? 'success' : 'error'
                );
            } catch (_) {
                setActionStatus('Не удалось обновить маршрут. Проверьте соединение.', 'error');
            } finally {
                if (btnEl) btnEl.disabled = false;
            }
        }

        let currentInfoEventId = null;

        function closeFlightInfo() {
            currentInfoEventId = null;
            document.getElementById('info-modal').classList.remove('open');
        }

        function renderInfoValue(ev, fieldName, rawVal, missingLabel) {
            const agentFields = new Set(Array.isArray(ev.agent_fields) ? ev.agent_fields : []);
            const clean = String(rawVal || '').trim();
            if (!clean) return `<span class="gap-pill">? ${esc(missingLabel)}</span>`;
            if (agentFields.has(fieldName)) {
                return `<span class="agent-pill">${esc(clean)}</span>`;
            }
            return esc(clean);
        }

        function infoRow(label, valueHtml) {
            return `
                <div class="info-row">
                    <span class="info-k">${esc(label)}</span>
                    <span class="info-v">${valueHtml}</span>
                </div>
            `;
        }

        function openFlightInfo(id) {
            const list = window.__LAST_EVENTS__ || [];
            const ev = list.find(item => Number(item.id) === Number(id));
            if (!ev) return;

            currentInfoEventId = ev.id;
            const meta = ev.flight_meta || {};
            const dep = meta.departure || {};
            const arr = meta.arrival || {};
            const ac = meta.aircraft || {};

            document.getElementById('info-title').textContent = `✈️ ${ev.title || 'Перелёт'}`;

            const carrierPart = renderInfoValue(ev, 'carrier', ev.carrier || meta.airline_name, 'авиакомпания');
            const flightPart = renderInfoValue(ev, 'flight_number', ev.flight_number || meta.number, 'рейс');
            const statusText = meta.status ? `Статус: ${meta.status}` : 'Статус: не уточнён';
            document.getElementById('info-sub').innerHTML = `
                <span>${carrierPart} · ${flightPart}</span>
                <span class="info-status">${esc(statusText)}</span>
            `;

            const depAirportText = [
                dep.airport_name || ev.location,
                [dep.iata || ev.origin_code, dep.icao].filter(Boolean).join('/'),
                dep.municipality,
            ].filter(Boolean).join(' · ');

            const arrAirportText = [
                arr.airport_name || ev.dest_location,
                [arr.iata || ev.dest_code, arr.icao].filter(Boolean).join('/'),
                arr.municipality,
            ].filter(Boolean).join(' · ');

            const depTimes = [
                dep.scheduled_local ? `${dep.scheduled_local} (план)` : (ev.start_time ? `${ev.start_time} (план)` : ''),
                dep.revised_local ? `${dep.revised_local} (расч.)` : '',
                dep.actual_local ? `${dep.actual_local} (факт.)` : '',
            ].filter(Boolean).join(' · ');

            const arrTimes = [
                arr.scheduled_local ? `${arr.scheduled_local} (план)` : (ev.end_time ? `${ev.end_time} (план)` : ''),
                arr.revised_local ? `${arr.revised_local} (расч.)` : '',
                arr.actual_local ? `${arr.actual_local} (факт.)` : '',
            ].filter(Boolean).join(' · ');

            const depExtra = [
                dep.runway ? `ВПП ${dep.runway}` : '',
                dep.check_in_desks ? `стойки ${dep.check_in_desks}` : '',
            ].filter(Boolean).join(' · ');

            const htmlSections = `
                <div class="info-section">
                    <div class="info-sec-title">ВЫЛЕТ</div>
                    ${infoRow('Аэропорт', depAirportText ? esc(depAirportText) : '<span class="gap-pill">? аэропорт</span>')}
                    ${infoRow('Часовой пояс', dep.timezone ? esc(dep.timezone) : '<span class="gap-pill">? tz</span>')}
                    ${infoRow('Терминал', renderInfoValue(ev, 'terminal', ev.terminal || dep.terminal, 'терм.'))}
                    ${infoRow('Гейт', renderInfoValue(ev, 'gate', ev.gate || dep.gate, 'гейт'))}
                    ${infoRow('Посадка', renderInfoValue(ev, 'boarding_door', ev.boarding_door, 'дверь'))}
                    ${infoRow('ВПП / стойки', depExtra ? esc(depExtra) : '—')}
                    ${infoRow('Время (лок.)', depTimes ? esc(depTimes) : '<span class="gap-pill">? время</span>')}
                    ${infoRow('Время (UTC)', dep.scheduled_utc ? esc(dep.scheduled_utc) : '—')}
                </div>

                <div class="info-section">
                    <div class="info-sec-title">ПРИЛЁТ</div>
                    ${infoRow('Аэропорт', arrAirportText ? esc(arrAirportText) : '<span class="gap-pill">? аэропорт</span>')}
                    ${infoRow('Часовой пояс', arr.timezone ? esc(arr.timezone) : '<span class="gap-pill">? tz</span>')}
                    ${infoRow('Терминал', renderInfoValue(ev, 'arrival_terminal', ev.arrival_terminal || arr.terminal, 'терм.'))}
                    ${infoRow('Гейт прилёта', arr.gate ? esc(arr.gate) : '<span class="gap-pill">? гейт</span>')}
                    ${infoRow('Багаж (лента)', arr.baggage_belt ? esc(arr.baggage_belt) : '<span class="gap-pill">? лента</span>')}
                    ${infoRow('Время (лок.)', arrTimes ? esc(arrTimes) : '<span class="gap-pill">? время</span>')}
                </div>

                <div class="info-section">
                    <div class="info-sec-title">БОРТ И ДЕТАЛИ</div>
                    ${infoRow('Код-шер', meta.codeshare_status ? esc(meta.codeshare_status) : '—')}
                    ${infoRow('Модель борта', renderInfoValue(ev, 'aircraft_or_vessel', ev.aircraft_or_vessel || ac.model, 'борт'))}
                    ${infoRow('Регистрация', ac.reg ? esc(ac.reg) : '<span class="gap-pill">? борт №</span>')}
                    ${infoRow('Место', ev.seat ? esc(ev.seat) : '<span class="gap-pill">? место</span>')}
                    ${infoRow('Код брони', ev.booking_code ? esc(ev.booking_code) : '<span class="gap-pill">? PNR</span>')}
                    ${infoRow('Заметки', ev.notes ? esc(ev.notes) : '—')}
                </div>
            `;

            document.getElementById('info-body').innerHTML = htmlSections;

            const refreshBtn = document.getElementById('info-refresh-btn');
            refreshBtn.onclick = async () => {
                if (await refreshCard(ev.id, refreshBtn)) openFlightInfo(ev.id);
            };

            document.getElementById('info-modal').classList.add('open');
        }

        async function analyzeGaps(btnEl) {
            if (!chatId) {
                setActionStatus('Не удалось определить чат для анализа.', 'error');
                return;
            }
            if (btnEl) btnEl.disabled = true;
            setActionStatus('Анализирую маршрут...');
            try {
                const res = await apiFetch('/api/analyze-gaps', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ chat_id: Number(chatId) }),
                });
                const data = await res.json();
                if (!res.ok) {
                    setActionStatus(actionErrorMessage(res, 'Ошибка анализа маршрута'), 'error');
                    return;
                }
                const list = Array.isArray(data.created) ? data.created : [];
                setActionStatus(
                    list.length
                        ? `Создано карточек пробелов: ${list.length} — ${list.map(x => x.title).join('; ')}`
                        : 'Новых пробелов не найдено.',
                    'success'
                );
                await load();
            } catch (_) {
                setActionStatus('Ошибка анализа маршрута. Проверьте соединение.', 'error');
            } finally {
                if (btnEl) btnEl.disabled = false;
            }
        }

        async function createDatabaseBackup(btnEl) {
            if (!chatId) {
                setActionStatus('Не удалось определить чат для резервной копии.', 'error');
                return;
            }
            if (btnEl) btnEl.disabled = true;
            setActionStatus('Создаю резервную копию базы...');
            try {
                const res = await apiFetch('/api/database/backup', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ chat_id: Number(chatId) }),
                });
                const data = await res.json();
                if (!res.ok) {
                    setActionStatus(actionErrorMessage(res, 'Не удалось создать резервную копию'), 'error');
                    return;
                }
                setActionStatus(`Резервная копия ${data.filename} отправлена в этот чат.`, 'success');
            } catch (_) {
                setActionStatus('Не удалось создать резервную копию. Проверьте соединение.', 'error');
            } finally {
                if (btnEl) btnEl.disabled = false;
            }
        }

        function openTelegramMessage(url) {
            if (window.Telegram?.WebApp?.openTelegramLink) {
                window.Telegram.WebApp.openTelegramLink(url);
                return;
            }
            window.open(url, '_blank', 'noopener,noreferrer');
        }

        function renderCard(ev, isCurrent) {
            const notes = String(ev.notes || '').trim();
            const notesHtml = notes
                ? `<div class="sub card-notes"><span class="card-kv-label">Заметки:</span> ${esc(notes)}</div>`
                : '';
            if (ev.is_missing) {
                const reasonText = ev.reason || '';
                const editBtn = ev.id
                    ? `<button class="btn btn-ghost" title="Редактировать карточку пробела" aria-label="Редактировать карточку пробела" onclick="openEditEvent(${ev.id})">✏️</button>`
                    : '';
                const delBtn = ev.id
                    ? `<button class="btn btn-ghost" title="Удалить карточку пробела" aria-label="Удалить карточку пробела" onclick="deleteEvent(${ev.id}, this)">🗑 Удалить</button>`
                    : '';
                const actionsHtml = ev.id
                    ? `<div class="actions-row"><div class="actions-secondary-row">${editBtn}${delBtn}</div></div>`
                    : '';
                return `
                    <div class="card gap-white" data-event-id="${ev.id || ''}">
                        <div class="main-title">${esc(ev.title)}</div>
                        ${reasonText ? `<div class="sub">${esc(reasonText)}</div>` : ''}
                        ${notesHtml}
                        ${actionsHtml}
                    </div>
                `;
            }

            const s = parseLocalDate(ev.start_time);
            const e = parseLocalDate(ev.end_time);
            const overlaps = Array.isArray(ev.overlaps) ? ev.overlaps : [];
            const hasOverlap = overlaps.length > 0;

            const classes = ['card'];
            if (isCurrent) classes.push('current');
            if (hasOverlap) classes.push('overlap');

            const gapTag = (label) => `<span class="gap-pill">? ${esc(label)}</span>`;
            const agentFields = new Set(Array.isArray(ev.agent_fields) ? ev.agent_fields : []);
            const fieldVal = (fieldName, rawVal, missingLabel) => {
                const clean = String(rawVal || '').trim();
                if (!clean) return gapTag(missingLabel);
                if (agentFields.has(fieldName)) {
                    return `<span class="agent-pill" title="Дополнено агентом">${esc(clean)}</span>`;
                }
                return esc(clean);
            };

            let bodyHtml = '';
            if (ev.event_type === 'hotel') {
                let nightsLabel = '';
                if (s && e) {
                    const sDay = new Date(s.getFullYear(), s.getMonth(), s.getDate());
                    const eDay = new Date(e.getFullYear(), e.getMonth(), e.getDate());
                    const nights = Math.round((eDay - sDay) / 86400000);
                    if (nights > 0) {
                        const word = nights === 1 ? 'ночь' : (nights < 5 ? 'ночи' : 'ночей');
                        nightsLabel = `${nights} ${word}`;
                    }
                }
                const midLabel = nightsLabel || (ev.duration ? esc(ev.duration) : 'проживание');
                const locHtml = fieldVal('location', ev.location, 'адрес / город');
                const bookingHtml = fieldVal('booking_code', ev.booking_code, 'бронь');

                bodyHtml = `
                    <div class="main-title">🏨 ${esc(ev.title)}</div>
                    <div class="card-meta-line">${locHtml}</div>
                    <div class="flight-grid">
                        <div class="flight-col">
                            <div class="flight-code">Заезд</div>
                            <div class="flight-time">${s ? esc(fmtDayMonth(s)) : gapTag('дата')}</div>
                            <div class="flight-date">${s ? `с ${esc(fmtTime(s))}` : gapTag('время')}</div>
                        </div>
                        <div class="flight-mid">
                            <div class="flight-dur">${midLabel}</div>
                            <div class="flight-line"></div>
                        </div>
                        <div class="flight-col right">
                            <div class="flight-code">Выезд</div>
                            <div class="flight-time">${e ? esc(fmtDayMonth(e)) : gapTag('дата')}</div>
                            <div class="flight-date">${e ? `до ${esc(fmtTime(e))}` : gapTag('время')}</div>
                        </div>
                    </div>
                    <div class="card-kv-row">
                        <span><span class="card-kv-label">Бронь:</span> ${bookingHtml}</span>
                    </div>
                `;
            } else if (ev.event_type === 'flight') {
                const partsFromTitle = String(ev.title || '').split('->').map(x => x.trim());
                const depAirportRaw = (ev.location || partsFromTitle[0] || '').trim();
                const arrAirportRaw = (ev.dest_location || partsFromTitle[1] || '').trim();

                const depCodeRaw = (ev.origin_code || '').trim().toUpperCase();
                const arrCodeRaw = (ev.dest_code || '').trim().toUpperCase();

                const depTermRaw = (ev.terminal || '').trim();
                const arrTermRaw = (ev.arrival_terminal || '').trim();

                const carrierHtml = fieldVal('carrier', ev.carrier, 'авиакомпания');
                const flightNumHtml = fieldVal('flight_number', ev.flight_number, 'рейс');

                const depTimeHtml = s ? esc(fmtTime(s)) : gapTag('время');
                const depDateHtml = s ? esc(fmtDayMonth(s)) : gapTag('дата');
                const depAirportHtml = depAirportRaw ? esc(depAirportRaw) : gapTag('аэропорт');
                const depCodeTermHtml = `${fieldVal('origin_code', depCodeRaw, 'код')} · ${fieldVal('terminal', depTermRaw, 'терм.')} · ${fieldVal('seat', ev.seat, 'место')}`;

                const arrTimeHtml = e ? esc(fmtTime(e)) : gapTag('время');
                const arrDateHtml = e ? esc(fmtDayMonth(e)) : gapTag('дата');
                const arrAirportHtml = arrAirportRaw ? esc(arrAirportRaw) : gapTag('аэропорт');
                const arrCodeTermHtml = `${fieldVal('dest_code', arrCodeRaw, 'код')} · ${fieldVal('arrival_terminal', arrTermRaw, 'терм.')}`;

                const durHtml = fieldVal('duration', ev.duration, 'в пути');

                bodyHtml = `
                    <div class="main-title">✈️ ${esc(ev.title || `${depAirportRaw || '?'} -> ${arrAirportRaw || '?'}`)}</div>
                    <div class="flight-top-meta">${carrierHtml} · ${flightNumHtml}</div>
                    <div class="flight-grid">
                        <div class="flight-col">
                            <div class="flight-time-date">
                                <div class="flight-time">${depTimeHtml}</div>
                                <div class="flight-date">${depDateHtml}</div>
                            </div>
                            <div class="flight-airport-name">${depAirportHtml}</div>
                            <div class="flight-code">${depCodeTermHtml}</div>
                        </div>
                        <div class="flight-mid">
                            <div class="flight-dur">${durHtml}</div>
                            <div class="flight-line"></div>
                        </div>
                        <div class="flight-col right">
                            <div class="flight-time-date">
                                <div class="flight-time">${arrTimeHtml}</div>
                                <div class="flight-date">${arrDateHtml}</div>
                            </div>
                            <div class="flight-airport-name">${arrAirportHtml}</div>
                            <div class="flight-code">${arrCodeTermHtml}</div>
                        </div>
                    </div>
                `;
            } else if (ev.event_type === 'cruise') {
                const companyHtml = fieldVal('carrier', ev.carrier, 'компания');
                const vesselHtml = fieldVal('aircraft_or_vessel', ev.aircraft_or_vessel, 'судно');
                const depPortHtml = fieldVal('location', ev.location, 'порт посадки');
                const arrPortHtml = fieldVal('dest_location', ev.dest_location || ev.location, 'порт высадки');
                const durHtml = fieldVal('duration', ev.duration, 'длительность');
                const termHtml = fieldVal('terminal', ev.terminal, 'терм.');
                const cabinHtml = fieldVal('seat', ev.seat, 'каюта');
                const bookingHtml = fieldVal('booking_code', ev.booking_code, 'бронь');

                bodyHtml = `
                    <div class="main-title">🚢 ${esc(ev.title)}</div>
                    <div class="card-meta-line">${companyHtml} · ${vesselHtml}</div>
                    <div class="flight-grid">
                        <div class="flight-col">
                            <div class="flight-code">Посадка</div>
                            <div class="flight-time">${s ? esc(fmtDayMonth(s)) : gapTag('дата')}</div>
                            <div class="flight-date">${s ? `в ${esc(fmtTime(s))}` : gapTag('время')}</div>
                            <div class="flight-airport-name">${depPortHtml}</div>
                        </div>
                        <div class="flight-mid">
                            <div class="flight-dur">${durHtml}</div>
                            <div class="flight-line"></div>
                        </div>
                        <div class="flight-col right">
                            <div class="flight-code">Высадка</div>
                            <div class="flight-time">${e ? esc(fmtDayMonth(e)) : gapTag('дата')}</div>
                            <div class="flight-date">${e ? `в ${esc(fmtTime(e))}` : gapTag('время')}</div>
                            <div class="flight-airport-name">${arrPortHtml}</div>
                        </div>
                    </div>
                    <div class="card-kv-row">
                        <span><span class="card-kv-label">Терминал:</span> ${termHtml}</span>
                        <span>·</span>
                        <span><span class="card-kv-label">Каюта:</span> ${cabinHtml}</span>
                        <span>·</span>
                        <span><span class="card-kv-label">Бронь:</span> ${bookingHtml}</span>
                    </div>
                `;
            } else if (ev.event_type === 'train_bus') {
                const partsFromTitle = String(ev.title || '').split('->').map(x => x.trim());
                const depStationRaw = (ev.location || partsFromTitle[0] || '').trim();
                const arrStationRaw = (ev.dest_location || partsFromTitle[1] || '').trim();

                const carrierHtml = fieldVal('carrier', ev.carrier, 'перевозчик');
                const numHtml = fieldVal('flight_number', ev.flight_number, 'рейс / №');
                const durHtml = fieldVal('duration', ev.duration, 'в пути');
                const platHtml = fieldVal('terminal', ev.terminal, 'платф.');
                const gateHtml = fieldVal('gate', ev.gate, 'путь');
                const seatHtml = fieldVal('seat', ev.seat, 'место');
                const bookingHtml = fieldVal('booking_code', ev.booking_code, 'бронь');

                bodyHtml = `
                    <div class="main-title">🚆 ${esc(ev.title)}</div>
                    <div class="card-meta-line">${carrierHtml} · ${numHtml}</div>
                    <div class="flight-grid">
                        <div class="flight-col">
                            <div class="flight-time-date">
                                <div class="flight-time">${s ? esc(fmtTime(s)) : gapTag('время')}</div>
                                <div class="flight-date">${s ? esc(fmtDayMonth(s)) : gapTag('дата')}</div>
                            </div>
                            <div class="flight-airport-name">${depStationRaw ? esc(depStationRaw) : gapTag('откуда')}</div>
                            <div class="flight-code">Платф. ${platHtml}</div>
                        </div>
                        <div class="flight-mid">
                            <div class="flight-dur">${durHtml}</div>
                            <div class="flight-line"></div>
                        </div>
                        <div class="flight-col right">
                            <div class="flight-time-date">
                                <div class="flight-time">${e ? esc(fmtTime(e)) : gapTag('время')}</div>
                                <div class="flight-date">${e ? esc(fmtDayMonth(e)) : gapTag('дата')}</div>
                            </div>
                            <div class="flight-airport-name">${arrStationRaw ? esc(arrStationRaw) : gapTag('куда')}</div>
                            <div class="flight-code">Путь ${gateHtml}</div>
                        </div>
                    </div>
                    <div class="card-kv-row">
                        <span><span class="card-kv-label">Место:</span> ${seatHtml}</span>
                        <span>·</span>
                        <span><span class="card-kv-label">Бронь:</span> ${bookingHtml}</span>
                    </div>
                `;
            } else if (ev.event_type === 'transfer') {
                const transferFields = [
                    ['start_time', 'Подача', s ? `${fmtDayMonth(s)} в ${fmtTime(s)}` : ev.start_time],
                    ['end_time', 'Завершение', e ? `${fmtDayMonth(e)} в ${fmtTime(e)}` : ev.end_time],
                    ['location', 'Откуда', ev.location],
                    ['origin_code', 'Код отправления', ev.origin_code],
                    ['dest_location', 'Куда', ev.dest_location],
                    ['dest_code', 'Код назначения', ev.dest_code],
                    ['terminal', 'Терминал', ev.terminal],
                    ['arrival_terminal', 'Терминал прибытия', ev.arrival_terminal],
                    ['gate', 'Гейт / платформа', ev.gate],
                    ['seat', 'Место', ev.seat],
                    ['boarding_door', 'Посадка', ev.boarding_door],
                    ['duration', 'В пути', ev.duration],
                    ['carrier', 'Служба', ev.carrier],
                    ['aircraft_or_vessel', 'Транспорт', ev.aircraft_or_vessel],
                    ['booking_code', 'Бронь', ev.booking_code],
                    ['flight_number', 'Номер рейса / заказа', ev.flight_number],
                ];
                const detailsHtml = transferFields.map(([fieldName, label, value]) => {
                    const clean = String(value || '').trim();
                    if (!clean) return '';
                    return `<div class="card-kv-row"><span><span class="card-kv-label">${label}:</span> ${fieldVal(fieldName, clean, label)}</span></div>`;
                }).join('');

                bodyHtml = `
                    <div class="main-title">🚕 ${esc(ev.title)}</div>
                    ${detailsHtml}
                `;
            } else {
                const startPart = s ? `${fmtDayMonth(s)} · ${fmtTime(s)}` : gapTag('время');
                const endPart = e ? ` – ${fmtTime(e)}` : '';
                const durPart = ev.duration ? ` (${esc(ev.duration)})` : '';
                const locHtml = fieldVal('location', ev.location, 'локация');
                const bookingHtml = fieldVal('booking_code', ev.booking_code, 'бронь');

                bodyHtml = `
                    <div class="main-title">🎟️ ${esc(ev.title)}</div>
                    <div class="card-meta-line">${startPart}${endPart}${durPart}</div>
                    <div class="line">${locHtml}</div>
                    <div class="card-kv-row">
                        <span><span class="card-kv-label">Билет / бронь:</span> ${bookingHtml}</span>
                    </div>
                `;
            }

            const overlapHtml = hasOverlap
                ? `<div class="sub" style="color:#facc15; font-weight:600;">⚠️ Пересечение по времени с: ${esc(overlaps.join(', '))}</div>`
                : '';

            const rawAvailableFileIds =
                ev.available_file_ids ??
                ev.file_ids ??
                ev.source_file_ids ??
                ev.source_file_ids_json ??
                ev.file_ids_json ??
                '';

            let allFileIds = [];
            if (Array.isArray(rawAvailableFileIds)) {
                allFileIds = rawAvailableFileIds.map(x => String(x || '').trim()).filter(Boolean);
            } else if (typeof rawAvailableFileIds === 'string' && rawAvailableFileIds.trim()) {
                try {
                    const parsed = JSON.parse(rawAvailableFileIds);
                    if (Array.isArray(parsed)) {
                        allFileIds = parsed.map(x => String(x || '').trim()).filter(Boolean);
                    }
                } catch (_) {}
            }

            if (!allFileIds.length) {
                const singleFid = String(ev.file_id || ev.source_file_id || '').trim();
                if (singleFid) allFileIds = [singleFid];
            }

            const visibleFileIds = new Set(Array.isArray(ev.display_file_ids)
                ? ev.display_file_ids.map(fileId => String(fileId || '').trim())
                : allFileIds);
            const fileBtns = allFileIds.filter(fid => visibleFileIds.has(fid)).map(fid => {
                const screenNumber = allFileIds.indexOf(fid) + 1;
                const label = `🖼 Скрин ${screenNumber}`;
                return `<button class="btn" title="Открыть вложение ${label}" aria-label="${label}" onclick="openImg('${esc(fid)}')">${label}</button>`;
            });

            const sourceMessageLinks = Array.isArray(ev.source_message_links)
                ? ev.source_message_links.filter(item => item && item.url)
                : [];
            const sourceMessageBtns = sourceMessageLinks.map((source, idx) => {
                const label = sourceMessageLinks.length > 1
                    ? `Перейти к исходному сообщению ${idx + 1}`
                    : 'Перейти к исходному сообщению';
                return `<button class="btn" title="${label}" aria-label="${label}" onclick="openTelegramMessage('${esc(source.url)}')">💬</button>`;
            });

            const mapBtn = ev.maps_url
                ? `<a class="btn" href="${esc(ev.maps_url)}" target="_blank" rel="noopener" title="Открыть место на карте" aria-label="Открыть место на карте">📍 Карта</a>`
                : '';

            const refreshBtn = `<button class="btn btn-ghost" title="Обновить данные карточки с помощью ИИ" aria-label="Обновить данные карточки с помощью ИИ" onclick="refreshCard(${ev.id}, this)">🔄</button>`;
            const infoBtn = ev.event_type === 'flight'
                ? `<button class="btn btn-info-corner" title="Информация о рейсе" aria-label="Информация о рейсе" onclick="openFlightInfo(${ev.id})">ⓘ</button>`
                : '';
            const delBtn = ev.id
                ? `<button class="btn btn-ghost" title="Удалить событие" aria-label="Удалить событие" onclick="deleteEvent(${ev.id}, this)">🗑</button>`
                : '';
            const editBtn = ev.id
                ? `<button class="btn btn-ghost" title="Редактировать карточку" aria-label="Редактировать карточку" onclick="openEditEvent(${ev.id})">✏️</button>`
                : '';
            const primaryActions = fileBtns.length || sourceMessageBtns.length || mapBtn
                ? `<div class="actions-primary-row">${mapBtn}${fileBtns.join('')}${sourceMessageBtns.join('')}</div>`
                : '';
            const secondaryActions = `<div class="actions-secondary-row">${refreshBtn}${editBtn}${infoBtn}${delBtn}</div>`;

            const badges = [];
            if (isCurrent) badges.push('<span class="badge badge-now">БЛИЖАЙШЕЕ</span>');
            if (hasOverlap) badges.push('<span class="badge badge-overlap">ПЕРЕСЕЧЕНИЕ</span>');

            const badgeRow = badges.length ? `<div class="badge-row">${badges.join('')}</div>` : '';

            return `
                <div class="${classes.join(' ')}" data-event-id="${ev.id || ''}">
                    ${badgeRow}
                    ${bodyHtml}
                    ${notesHtml}
                    ${overlapHtml}
                    <div class="actions-row">
                        ${primaryActions}
                        ${secondaryActions}
                    </div>
                </div>
            `;
        }

        async function load() {
            const upEl = document.getElementById('upcoming-container');
            const pastEl = document.getElementById('past-container');
            const pastSummary = document.getElementById('past-summary');

            if (!chatId) {
                upEl.innerHTML = '<div class="empty">Не определён chat_id. Откройте приложение из чата поездки.</div>';
                return false;
            }

            let res;
            try {
                res = await apiFetch(`/api/events?chat_id=${encodeURIComponent(chatId)}`);
            } catch (_) {
                upEl.innerHTML = '<div class="empty">Не удалось загрузить маршрут. Проверьте соединение.</div>';
                return false;
            }
            if (!res.ok) {
                upEl.innerHTML = res.status === 403
                    ? '<div class="empty">Доступ к маршруту есть только у администратора чата.</div>'
                    : res.status === 401
                        ? '<div class="empty">Не удалось подтвердить сессию Telegram (возможно, она истекла). Закройте приложение и откройте его заново из чата.</div>'
                        : '<div class="empty">Не удалось загрузить маршрут. Попробуйте обновить приложение позже.</div>';
                return false;
            }
            const data = await res.json();
            const list = Array.isArray(data.events) ? data.events : [];
            window.__LAST_EVENTS__ = list;
            const now = parseLocalDate(data.now) || new Date();

            const past = [];
            const upcoming = [];

            for (const ev of list) {
                if (ev.is_missing) {
                    const endRef = parseLocalDate(ev.end_time) || parseLocalDate(ev.start_time);
                    if (endRef && endRef < now) {
                        past.push(ev);
                    } else {
                        upcoming.push(ev);
                    }
                    continue;
                }
                const s = parseLocalDate(ev.start_time);
                const e = parseLocalDate(ev.end_time);
                const ref = e || s;
                if (ref && ref < now) {
                    past.push(ev);
                } else {
                    upcoming.push(ev);
                }
            }

            pastSummary.textContent = `Прошедшие этапы (${past.length})`;
            pastEl.innerHTML = past.length
                ? past.map(ev => renderCard(ev, false)).join('')
                : '<div class="empty">Прошедших этапов нет.</div>';

            const firstRealIdx = upcoming.findIndex(ev => !ev.is_missing);
            upEl.innerHTML = upcoming.length
                ? upcoming.map((ev, idx) => renderCard(ev, idx === firstRealIdx)).join('')
                : '<div class="empty">Пока нет предстоящих событий. Кидайте скрины или текст в чат!</div>';
            return true;
        }

        load();

        (function attachLongPressDelete() {
            let timer = null;
            let startX = 0;
            let startY = 0;
            let activeCard = null;
            let didSelectText = false;

            const clearPress = () => {
                if (timer) {
                    clearTimeout(timer);
                    timer = null;
                }
                if (activeCard) {
                    activeCard.classList.remove('pressing');
                    activeCard = null;
                }
                didSelectText = false;
            };

            document.addEventListener('pointerdown', (e) => {
                if (e.button !== undefined && e.button !== 0) return;
                if (e.target.closest('button, a, input, textarea, select')) return;

                const card = e.target.closest('.card[data-event-id]');
                if (!card || !card.dataset.eventId) return;

                clearPress();
                startX = e.clientX;
                startY = e.clientY;
                activeCard = card;
                card.classList.add('pressing');

                const cardId = Number(card.dataset.eventId);
                timer = setTimeout(() => {
                    const shouldDelete = !didSelectText && cardId > 0;
                    clearPress();
                    if (shouldDelete) {
                        deleteEvent(cardId);
                    }
                }, 3000);
            }, { passive: true });

            document.addEventListener('pointermove', (e) => {
                if (!timer) return;
                if (Math.abs(e.clientX - startX) > 8 || Math.abs(e.clientY - startY) > 8) {
                    didSelectText = true;
                    clearPress();
                }
            }, { passive: true });

            document.addEventListener('pointerup', clearPress, { passive: true });
            document.addEventListener('pointercancel', clearPress, { passive: true });
        })();
    </script>
</body>
</html>
"""
    return HTMLResponse(content=html.replace("__SHOW_DEBUG__", show_debug_js))


def handle_loop_exception(loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
    exc = context.get("exception")
    if isinstance(exc, OSError) and getattr(exc, "winerror", None) == 10022:
        return
    loop.default_exception_handler(context)

async def main() -> None:
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(handle_loop_exception)
    await init_db()

    port = int(os.getenv("PORT", "8000"))
    config = uvicorn.Config(app, host="0.0.0.0", port=port, log_level="info")
    server = uvicorn.Server(config)

    await asyncio.gather(
        server.serve(),
        dp.start_polling(
            bot,
            allowed_updates=["message", "message_reaction", "callback_query"],
        ),
    )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception:
        traceback.print_exc()
        sys.stdout.flush()
        raise