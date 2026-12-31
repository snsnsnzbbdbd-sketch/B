"""TikTok LIVE treasure-box Telegram worker.

This worker follows only TikTok usernames added by the Telegram admin. TikTok
does not expose a reliable public endpoint for discovering every live creator,
so the bot deliberately does not pretend to do global discovery.
"""

from __future__ import annotations

import argparse
import asyncio
import inspect
import logging
import os
import re
import signal
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Awaitable, Callable

import aiosqlite
import httpx
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)
from TikTokLive import TikTokLiveClient
from TikTokLive.client.errors import (
    SignatureRateLimitError,
    UserOfflineError,
)

from TikTokLive.client.web.web_signer import WebDefaults
from TikTokLive.events import ConnectEvent, DisconnectEvent, EnvelopeEvent
from websockets.exceptions import ConnectionClosedError


LOG_FORMAT = "[%(asctime)s] [%(levelname)s] [%(name)s] %(message)s"
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format=LOG_FORMAT)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("tiktok-sandig")

USERNAME_RE = re.compile(r"^[A-Za-z0-9._]{1,64}$")
MAX_SUPPORTED_LIVES = 25
MAX_RECONNECT_ATTEMPTS = 5


def parse_int(name: str, *, required: bool = False, default: int | None = None) -> int | None:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        if required:
            raise RuntimeError(f"{name} environment variable is required")
        return default
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise RuntimeError(f"{name} must be an integer") from exc


@dataclass(frozen=True)
class Config:
    bot_token: str
    admin_id: int
    group_id: int | None
    euler_api_key: str
    max_lives: int
    database_path: str
    check_interval: int

    @classmethod
    def from_env(cls) -> "Config":
        bot_token = os.getenv("BOT_TOKEN", "").strip()
        if not bot_token:
            raise RuntimeError("BOT_TOKEN environment variable is required")

        euler_api_key = (os.getenv("EULER_API_KEY") or os.getenv("SIGN_API_KEY") or "").strip()
        if not euler_api_key:
            raise RuntimeError("EULER_API_KEY environment variable is required")

        # TikTokLive's current signer reads SIGN_API_KEY. The public project
        # configuration remains EULER_API_KEY as requested by this bot.
        os.environ.setdefault("SIGN_API_KEY", euler_api_key)
        WebDefaults.tiktok_sign_api_key = euler_api_key

        admin_id = parse_int("ADMIN_ID", required=True)
        assert admin_id is not None
        group_id = parse_int("GROUP_ID")
        requested_max = parse_int("MAX_LIVES", default=MAX_SUPPORTED_LIVES) or MAX_SUPPORTED_LIVES
        max_lives = max(1, min(MAX_SUPPORTED_LIVES, requested_max))
        check_interval = max(15, parse_int("CHECK_INTERVAL", default=60) or 60)

        return cls(
            bot_token=bot_token,
            admin_id=admin_id,
            group_id=group_id,
            euler_api_key=euler_api_key,
            max_lives=max_lives,
            database_path=os.getenv("DATABASE_PATH", "tiktok_sandig.db"),
            check_interval=check_interval,
        )


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class Database:
    """Durable SQLite store for accounts, sent events, and operational logs."""

    def __init__(self, path: str) -> None:
        self.path = Path(path)
        self.connection: aiosqlite.Connection | None = None
        self.lock = asyncio.Lock()

    async def initialize(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = await aiosqlite.connect(self.path)
        self.connection.row_factory = aiosqlite.Row
        await self.connection.execute("PRAGMA journal_mode=WAL")
        await self.connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS accounts (
                username TEXT PRIMARY KEY,
                added_at TEXT NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 1,
                is_live INTEGER NOT NULL DEFAULT 0,
                last_checked TEXT
            );
            CREATE TABLE IF NOT EXISTS sent_envelopes (
                envelope_id TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                diamond_count INTEGER,
                people_count INTEGER,
                sent_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS system_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                level TEXT NOT NULL,
                message TEXT NOT NULL,
                timestamp TEXT NOT NULL
            );
            """
        )
        await self.connection.commit()

    def _require_connection(self) -> aiosqlite.Connection:
        if self.connection is None:
            raise RuntimeError("Database has not been initialized")
        return self.connection

    async def add_account(self, username: str) -> bool:
        async with self.lock:
            conn = self._require_connection()
            cursor = await conn.execute(
                """
                INSERT INTO accounts(username, added_at, is_active)
                VALUES (?, ?, 1)
                ON CONFLICT(username) DO UPDATE SET is_active=1
                WHERE accounts.is_active=0
                """,
                (username, utc_now()),
            )
            await conn.commit()
            return cursor.rowcount == 1

    async def remove_account(self, username: str) -> bool:
        async with self.lock:
            conn = self._require_connection()
            cursor = await conn.execute(
                "UPDATE accounts SET is_active=0, is_live=0 WHERE username=? AND is_active=1",
                (username,),
            )
            await conn.commit()
            return cursor.rowcount == 1

    async def get_account(self, username: str) -> aiosqlite.Row | None:
        async with self.lock:
            conn = self._require_connection()
            cursor = await conn.execute(
                "SELECT * FROM accounts WHERE username=? AND is_active=1", (username,)
            )
            return await cursor.fetchone()

    async def list_accounts(self) -> list[aiosqlite.Row]:
        async with self.lock:
            conn = self._require_connection()
            cursor = await conn.execute(
                "SELECT * FROM accounts WHERE is_active=1 ORDER BY username"
            )
            return await cursor.fetchall()

    async def set_live(self, username: str, is_live: bool) -> None:
        async with self.lock:
            conn = self._require_connection()
            await conn.execute(
                "UPDATE accounts SET is_live=?, last_checked=? WHERE username=?",
                (int(is_live), utc_now(), username),
            )
            await conn.commit()

    async def claim_envelope(
        self,
        envelope_id: str,
        username: str,
        diamond_count: int | None,
        people_count: int | None,
    ) -> bool:
        async with self.lock:
            conn = self._require_connection()
            cursor = await conn.execute(
                """
                INSERT OR IGNORE INTO sent_envelopes
                    (envelope_id, username, diamond_count, people_count, sent_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (envelope_id, username, diamond_count, people_count, utc_now()),
            )
            await conn.commit()
            return cursor.rowcount == 1

    async def mark_not_sent(self, envelope_id: str) -> None:
        async with self.lock:
            conn = self._require_connection()
            await conn.execute("DELETE FROM sent_envelopes WHERE envelope_id=?", (envelope_id,))
            await conn.commit()

    async def add_log(self, level: str, message: str) -> None:
        async with self.lock:
            conn = self._require_connection()
            await conn.execute(
                "INSERT INTO system_logs(level, message, timestamp) VALUES (?, ?, ?)",
                (level.upper(), message[:2000], utc_now()),
            )
            await conn.commit()

    async def stats(self) -> dict[str, int]:
        async with self.lock:
            conn = self._require_connection()
            accounts = await (await conn.execute(
                "SELECT COUNT(*) AS count FROM accounts WHERE is_active=1"
            )).fetchone()
            live = await (await conn.execute(
                "SELECT COUNT(*) AS count FROM accounts WHERE is_active=1 AND is_live=1"
            )).fetchone()
            sent = await (await conn.execute(
                "SELECT COUNT(*) AS count FROM sent_envelopes"
            )).fetchone()
            errors = await (await conn.execute(
                "SELECT COUNT(*) AS count FROM system_logs WHERE level IN ('ERROR', 'WARNING')"
            )).fetchone()
            return {
                "accounts": int(accounts["count"]),
                "live": int(live["count"]),
                "sent": int(sent["count"]),
                "errors": int(errors["count"]),
            }

    async def close(self) -> None:
        if self.connection is not None:
            await self.connection.close()
            self.connection = None


async def persist_log(database: Database, level: int, message: str) -> None:
    log.log(level, message)
    try:
        await database.add_log(logging.getLevelName(level), message)
    except Exception:
        log.exception("Could not persist system log")


def field_value(info: Any, name: str) -> Any:
    return getattr(info, name, None) if info is not None else None


def positive_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = int(value)
    except (TypeError, ValueError):
        return None
    return number if number > 0 else None


def format_countdown(value: Any) -> str | None:
    if value is None or value == "":
        return None
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        text = str(value).strip()
        return text or None
    if seconds > 100_000_000_000:
        seconds /= 1000
    if seconds > 1_000_000_000:
        seconds = max(0, seconds - time.time())
    else:
        seconds = max(0, seconds)
    total = int(seconds)
    return f"{total // 60} dəq {total % 60:02d} san"


def envelope_key(username: str, info: Any) -> str | None:
    raw_id = field_value(info, "envelope_id")
    if raw_id in (None, "", 0):
        return None
    room_id = field_value(info, "room_id") or username
    return f"{room_id}:{raw_id}"


def build_notification(username: str, info: Any) -> str:
    fields: list[str] = []
    diamonds = positive_int(field_value(info, "diamond_count"))
    people = positive_int(field_value(info, "people_count"))
    countdown = format_countdown(field_value(info, "unpack_at"))
    if diamonds is not None:
        fields.append(f"🪙 Jeton: {diamonds}")
    if people is not None:
        fields.append(f"👥 Nəfər: {people}")
    if countdown is not None:
        fields.append(f"⏳ Vaxt: {countdown}")
    if not fields:
        fields.append("ℹ️ Sandıq məlumatları TikTok tərəfindən təqdim edilmədi")
    return "🎁 YENİ TIKTOK SANDIĞI!\n\n" + "\n".join(fields) + f"\n\n📡 Canlı: @{username}"


def clean_username(raw: str) -> str:
    username = raw.strip().lstrip("@").lower()
    if not USERNAME_RE.fullmatch(username):
        raise ValueError("TikTok username yalnız hərf, rəqəm, nöqtə və alt xəttdən ibarət ola bilər")
    return username


async def maybe_await(callable_obj: Callable[[], Any]) -> None:
    result = callable_obj()
    if inspect.isawaitable(result):
        await result


class EulerStreamLimitResolver:
    """Reads the account's provider limit and fails closed if it cannot be verified."""

    def __init__(self, config: Config, database: Database) -> None:
        self.config = config
        self.database = database

    @staticmethod
    def _find_connection_limits(payload: Any, path: tuple[str, ...] = ()) -> list[int]:
        found: list[int] = []
        if isinstance(payload, dict):
            for key, value in payload.items():
                current_path = path + (str(key).lower(),)
                joined = " ".join(current_path)
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    if ("connection" in joined or "concurrent" in joined or "websocket" in joined) and (
                        "limit" in joined or "max" in joined or "allowed" in joined
                    ):
                        if int(value) > 0:
                            found.append(int(value))
                found.extend(EulerStreamLimitResolver._find_connection_limits(value, current_path))
        elif isinstance(payload, list):
            for index, value in enumerate(payload):
                found.extend(EulerStreamLimitResolver._find_connection_limits(value, path + (str(index),)))
        return found

    async def resolve(self) -> int | None:
        account_url = "https://api.eulerstream.com/accounts/me"
        rate_limits_url = "https://api.eulerstream.com/accounts/me/rate_limits"
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                headers = {"x-api-key": self.config.euler_api_key}
                account_response = await client.get(account_url, headers=headers)
                rate_limits_response = await client.get(rate_limits_url, headers=headers)
        except httpx.HTTPError as exc:
            await persist_log(self.database, logging.ERROR, f"EulerStream limit sorğusu uğursuz oldu: {type(exc).__name__}")
            return None
        if account_response.status_code in (401, 403) or rate_limits_response.status_code in (401, 403):
            await persist_log(self.database, logging.ERROR, "EulerStream API açarı etibarsızdır və ya rate-limit icazəsi yoxdur")
            return None
        if account_response.status_code != 200:
            await persist_log(self.database, logging.ERROR, f"EulerStream account endpoint HTTP {account_response.status_code} qaytardı")
            return None
        if rate_limits_response.status_code != 200:
            await persist_log(self.database, logging.ERROR, f"EulerStream rate-limit endpoint HTTP {rate_limits_response.status_code} qaytardı")
            return None
        try:
            account_payload = account_response.json()
            rate_limits_payload = rate_limits_response.json()
        except ValueError:
            await persist_log(self.database, logging.ERROR, "EulerStream rate-limit cavabı JSON deyil")
            return None
        limits = self._find_connection_limits(account_payload)
        limits.extend(self._find_connection_limits(rate_limits_payload))
        if not limits:
            await persist_log(self.database, logging.ERROR, "EulerStream cavabında concurrent connection limiti tapılmadı; scan dayandırıldı")
            return None
        return min(limits)


class LiveManager:
    def __init__(self, config: Config, database: Database) -> None:
        self.config = config
        self.database = database
        self.bot: Any = None
        self.scan_task: asyncio.Task[None] | None = None
        self.monitor_tasks: dict[str, asyncio.Task[None]] = {}
        self.running = False
        self.effective_limit = 0
        self.round_robin_offset = 0

    async def start_scan(self) -> tuple[bool, str]:
        if self.running:
            return False, "İzləmə artıq aktivdir."
        provider_limit = await EulerStreamLimitResolver(self.config, self.database).resolve()
        if provider_limit is None:
            return False, "EulerStream bağlantı limiti yoxlanmadı; təhlükəsizlik üçün scan başlamadı. Render Logs-a baxın."
        self.effective_limit = min(self.config.max_lives, provider_limit)
        if self.effective_limit < 1:
            return False, "EulerStream planında bağlantı limiti 0-dır; scan başlamadı."
        self.running = True
        self.scan_task = asyncio.create_task(self._scan_loop(), name="round-robin-scan")
        await persist_log(
            self.database,
            logging.INFO,
            f"Scan başladı: MAX_LIVES={self.config.max_lives}, EulerStream limiti={provider_limit}, effektiv={self.effective_limit}",
        )
        return True, f"İzləmə başladı. Effektiv maksimum canlı bağlantısı: {self.effective_limit}."

    async def stop_scan(self) -> None:
        self.running = False
        if self.scan_task is not None:
            self.scan_task.cancel()
            await asyncio.gather(self.scan_task, return_exceptions=True)
            self.scan_task = None
        tasks = list(self.monitor_tasks.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self.monitor_tasks.clear()
        for row in await self.database.list_accounts():
            await self.database.set_live(row["username"], False)
        await persist_log(self.database, logging.INFO, "Scan dayandırıldı və canlı bağlantılar bağlandı")

    async def stop_account(self, username: str) -> None:
        task = self.monitor_tasks.pop(username, None)
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await self.database.set_live(username, False)

    async def _scan_loop(self) -> None:
        while self.running:
            rows = await self.database.list_accounts()
            usernames = [row["username"] for row in rows]
            if usernames:
                self.round_robin_offset %= len(usernames)
                ordered = usernames[self.round_robin_offset :] + usernames[: self.round_robin_offset]
                self.round_robin_offset = (self.round_robin_offset + 1) % len(usernames)
                active_count = sum(not task.done() for task in self.monitor_tasks.values())
                for username in ordered:
                    if active_count >= self.effective_limit:
                        break
                    task = self.monitor_tasks.get(username)
                    if task is None or task.done():
                        self.monitor_tasks[username] = asyncio.create_task(
                            self._monitor_account(username), name=f"live-{username}"
                        )
                        active_count += 1
                finished = [name for name, task in self.monitor_tasks.items() if task.done()]
                for name in finished:
                    self.monitor_tasks.pop(name, None)
                if len(usernames) > self.effective_limit:
                    log.info("Növbəli yoxlama: %s hesab, %s aktiv slot", len(usernames), self.effective_limit)
            await asyncio.sleep(self.config.check_interval)

    async def _monitor_account(self, username: str) -> None:
        client = TikTokLiveClient(unique_id=username)

        @client.on(ConnectEvent)
        async def on_connect(event: ConnectEvent) -> None:
            room_id = getattr(event, "room_id", None)
            await persist_log(self.database, logging.INFO, f"@{username} canlıya qoşuldu" + (f" room={room_id}" if room_id else ""))

        @client.on(DisconnectEvent)
        async def on_disconnect(_: DisconnectEvent) -> None:
            await persist_log(self.database, logging.WARNING, f"@{username} TikTok bağlantısı kəsildi")

        @client.on(EnvelopeEvent)
        async def on_envelope(event: EnvelopeEvent) -> None:
            await self._handle_envelope(username, event)

        reconnect_attempt = 0
        try:
            while self.running:
                if await self.database.get_account(username) is None:
                    return
                try:
                    if not await client.is_live():
                        await self.database.set_live(username, False)
                        return
                    await self.database.set_live(username, True)
                    await client.connect()
                    reconnect_attempt = 0
                    await self.database.set_live(username, False)
                    await persist_log(self.database, logging.INFO, f"@{username} canlı yayımı bitirdi; slot azad edildi")
                    return
                except UserOfflineError:
                    await self.database.set_live(username, False)
                    return
                except SignatureRateLimitError as exc:
                    reconnect_attempt += 1
                    retry_after = max(1, int(getattr(exc, "retry_after", 30)))
                    await self.database.set_live(username, False)
                    await persist_log(self.database, logging.WARNING, f"@{username} EulerStream signing rate limit; {retry_after} saniyə gözlənilir")
                    await asyncio.sleep(retry_after)
                except ConnectionClosedError:
                    reconnect_attempt += 1
                    delay = min(60, 2 ** reconnect_attempt)
                    await self.database.set_live(username, False)
                    await persist_log(self.database, logging.WARNING, f"@{username} WebSocket kəsildi; {delay} saniyəyə yenidən qoşulma cəhdi")
                    await asyncio.sleep(delay)
                except Exception as exc:
                    reconnect_attempt += 1
                    await self.database.set_live(username, False)
                    if reconnect_attempt > MAX_RECONNECT_ATTEMPTS:
                        await persist_log(self.database, logging.ERROR, f"@{username} {MAX_RECONNECT_ATTEMPTS} yenidən qoşulma cəhdindən sonra dayandırıldı: {type(exc).__name__}")
                        return
                    delay = min(60, 2 ** reconnect_attempt)
                    await persist_log(self.database, logging.ERROR, f"@{username} bağlantı xətası; {delay} saniyəyə yenidən cəhd: {type(exc).__name__}")
                    await asyncio.sleep(delay)
        except asyncio.CancelledError:
            raise
        finally:
            await self.database.set_live(username, False)
            for method_name in ("disconnect", "close"):
                method = getattr(client, method_name, None)
                if callable(method):
                    try:
                        await maybe_await(method)
                    except Exception:
                        log.debug("TikTok client cleanup failed for %s", username, exc_info=True)

    async def _handle_envelope(self, username: str, event: EnvelopeEvent) -> None:
        info = getattr(event, "envelope_info", None)
        key = envelope_key(username, info)
        if key is None:
            await persist_log(self.database, logging.WARNING, f"@{username} EnvelopeEvent envelope_id olmadan gəldi; mesaj göndərilmədi")
            return
        diamonds = positive_int(field_value(info, "diamond_count"))
        people = positive_int(field_value(info, "people_count"))
        if not await self.database.claim_envelope(key, username, diamonds, people):
            return
        if self.bot is None or self.config.group_id is None:
            await self.database.mark_not_sent(key)
            await persist_log(self.database, logging.ERROR, "GROUP_ID verilməyib; sandıq Telegram-a göndərilmədi")
            return
        text = build_notification(username, info)
        keyboard = InlineKeyboardMarkup(
            [[InlineKeyboardButton("🎁 SANDIĞA GET", url=f"https://www.tiktok.com/@{username}/live")]]
        )
        try:
            await self.bot.send_message(
                chat_id=self.config.group_id,
                text=text,
                reply_markup=keyboard,
                disable_web_page_preview=True,
            )
        except Exception as exc:
            await self.database.mark_not_sent(key)
            await persist_log(self.database, logging.ERROR, f"@{username} sandıq Telegram-a göndərilmədi: {type(exc).__name__}")
            return
        await persist_log(self.database, logging.INFO, f"@{username} sandığı Telegram qrupuna göndərildi: {key}")


def is_admin(update: Update, config: Config) -> bool:
    return bool(update.effective_user and update.effective_user.id == config.admin_id)


async def require_admin(update: Update, config: Config) -> bool:
    if is_admin(update, config):
        return True
    if update.effective_message:
        await update.effective_message.reply_text("Bu əmr yalnız bot admini üçündür.")
    return False


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.effective_message.reply_text(
        "🎁 TikTok Sandıq Botu\n\n"
        "Admin əlavə etdiyi TikTok hesablarının canlı yayımlarını izləyir və real EnvelopeEvent sandıqlarını qrupa göndərir.\n\n"
        "Admin əmrləri: /addlive, /removelive, /lives, /stats, /startscan, /stopscan\n"
        "Çat ID-si: /id"
    )


async def id_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    chat = update.effective_chat
    if chat is not None:
        await update.effective_message.reply_text(f"Bu çatın ID-si: {chat.id}")


async def add_live_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    manager: LiveManager = context.application.bot_data["manager"]
    if not await require_admin(update, manager.config):
        return
    if not context.args:
        await update.effective_message.reply_text("İstifadə: /addlive username")
        return
    try:
        username = clean_username(context.args[0])
    except ValueError as exc:
        await update.effective_message.reply_text(str(exc))
        return
    created = await manager.database.add_account(username)
    await update.effective_message.reply_text(
        f"✅ @{username} izləmə siyahısına əlavə edildi." if created else f"ℹ️ @{username} artıq siyahıdadır."
    )


async def remove_live_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    manager: LiveManager = context.application.bot_data["manager"]
    if not await require_admin(update, manager.config):
        return
    if not context.args:
        await update.effective_message.reply_text("İstifadə: /removelive username")
        return
    try:
        username = clean_username(context.args[0])
    except ValueError as exc:
        await update.effective_message.reply_text(str(exc))
        return
    removed = await manager.database.remove_account(username)
    await manager.stop_account(username)
    await update.effective_message.reply_text(
        f"🗑 @{username} silindi." if removed else f"ℹ️ @{username} aktiv siyahıda tapılmadı."
    )


async def lives_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    manager: LiveManager = context.application.bot_data["manager"]
    if not await require_admin(update, manager.config):
        return
    rows = await manager.database.list_accounts()
    if not rows:
        await update.effective_message.reply_text("İzləmə siyahısı boşdur.")
        return
    lines = [
        f"{'🟢' if row['is_live'] else '⚪'} @{row['username']} — {'CANLI' if row['is_live'] else 'offline'}"
        for row in rows
    ]
    await update.effective_message.reply_text("📡 TikTok hesabları:\n\n" + "\n".join(lines))


async def stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    manager: LiveManager = context.application.bot_data["manager"]
    if not await require_admin(update, manager.config):
        return
    stats = await manager.database.stats()
    await update.effective_message.reply_text(
        "📊 Statistika\n\n"
        f"Hesablar: {stats['accounts']}\n"
        f"Aktiv canlılar: {stats['live']} / {manager.effective_limit or manager.config.max_lives}\n"
        f"Göndərilən sandıqlar: {stats['sent']}\n"
        f"Log xətaları/xəbərdarlıqları: {stats['errors']}"
    )


async def start_scan_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    manager: LiveManager = context.application.bot_data["manager"]
    if not await require_admin(update, manager.config):
        return
    _, message = await manager.start_scan()
    await update.effective_message.reply_text(message)


async def stop_scan_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    manager: LiveManager = context.application.bot_data["manager"]
    if not await require_admin(update, manager.config):
        return
    await manager.stop_scan()
    await update.effective_message.reply_text("⏹ İzləmə dayandırıldı və canlı bağlantılar bağlandı.")


async def telegram_error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    manager: LiveManager = context.application.bot_data["manager"]
    error = context.error
    await persist_log(manager.database, logging.ERROR, f"Telegram update xətası: {type(error).__name__}")


def build_application(config: Config, manager: LiveManager) -> Application:
    application = Application.builder().token(config.bot_token).build()
    application.bot_data["manager"] = manager
    manager.bot = application.bot
    application.add_handler(CommandHandler("start", start_command))
    application.add_handler(CommandHandler("addlive", add_live_command))
    application.add_handler(CommandHandler("removelive", remove_live_command))
    application.add_handler(CommandHandler("lives", lives_command))
    application.add_handler(CommandHandler("stats", stats_command))
    application.add_handler(CommandHandler("startscan", start_scan_command))
    application.add_handler(CommandHandler("stopscan", stop_scan_command))
    application.add_handler(CommandHandler("id", id_command))
    application.add_error_handler(telegram_error_handler)
    return application


async def run_worker() -> None:
    config = Config.from_env()
    database = Database(config.database_path)
    await database.initialize()
    manager = LiveManager(config, database)
    application = build_application(config, manager)
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for shutdown_signal in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(shutdown_signal, stop_event.set)
        except NotImplementedError:
            pass

    try:
        await application.initialize()
        await application.start()
        if application.updater is None:
            raise RuntimeError("Telegram updater yaradılmadı")
        await application.updater.start_polling(drop_pending_updates=False)
        log.info("TikTok Sandıq Botu başladı")
        await stop_event.wait()
    finally:
        await manager.stop_scan()
        if application.updater is not None and application.updater.running:
            await application.updater.stop()
        if application.running:
            await application.stop()
        await application.shutdown()
        await database.close()


async def self_test() -> None:
    """Run local logic checks without connecting to TikTok or sending Telegram data."""
    with tempfile.TemporaryDirectory() as directory:
        database = Database(str(Path(directory) / "self-test.sqlite3"))
        await database.initialize()
        first = await database.claim_envelope("room:box-1", "creator", 12, 3)
        duplicate = await database.claim_envelope("room:box-1", "creator", 12, 3)
        info = SimpleNamespace(envelope_id="box-1", room_id="room", diamond_count=12, people_count=3, unpack_at=90)
        message = build_notification("creator", info)
        assert first is True
        assert duplicate is False
        assert "🪙 Jeton: 12" in message
        assert "👥 Nəfər: 3" in message
        assert "12" in message and "creator" in message
        await database.close()
    print("SELF-TEST PASS: EnvelopeEvent field formatting and durable duplicate suppression")
    print("SELF-TEST NOTE: no TikTok connection and no Telegram message were sent")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="TikTok LIVE treasure-box Telegram worker")
    parser.add_argument("--self-test", action="store_true", help="Run local non-network checks")
    return parser.parse_args()


if __name__ == "__main__":
    arguments = parse_args()
    if arguments.self_test:
        asyncio.run(self_test())
    else:
        asyncio.run(run_worker())
