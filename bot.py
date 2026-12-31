"""TikTok LIVE treasure-box Telegram worker (E.K format + sandıq məlumatı)."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import aiosqlite
import httpx
from telegram import Update
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)
from TikTokLive import TikTokLiveClient
from TikTokLive.client.errors import SignatureRateLimitError, UserOfflineError
from TikTokLive.client.web.web_signer import WebDefaults
from TikTokLive.events import ConnectEvent, DisconnectEvent, EnvelopeEvent
from websockets.exceptions import ConnectionClosedError

LOG_FORMAT = "[%(asctime)s] [%(levelname)s] [%(name)s] %(message)s"
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format=LOG_FORMAT)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("tiktok-sandig")

USERNAME_RE = re.compile(r"^[A-Za-z0-9._]{1,64}$")
ROOM_ID_RE = re.compile(r"\d{10,25}")
MAX_SUPPORTED_LIVES = 25
MAX_BULK_ADD = 100
MAX_RECONNECT_ATTEMPTS = 5


# ============================================================
# HEALTH SERVER
# ============================================================
class _HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"OK")

    def log_message(self, format, *args):
        pass


def start_health_server():
    port = int(os.getenv("PORT", "8080"))
    server = HTTPServer(("0.0.0.0", port), _HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log.info(f"[health] Server {port} portunda aktivdir")


# ============================================================
# CONFIG
# ============================================================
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
    tiktok_session_id: str
    tiktok_target_idc: str
    admin_username: str

    @classmethod
    def from_env(cls) -> "Config":
        bot_token = os.getenv("BOT_TOKEN", "").strip()
        if not bot_token:
            raise RuntimeError("BOT_TOKEN environment variable is required")

        euler_api_key = (os.getenv("EULER_API_KEY") or os.getenv("SIGN_API_KEY") or "").strip()
        if not euler_api_key:
            raise RuntimeError("EULER_API_KEY environment variable is required")

        os.environ.setdefault("SIGN_API_KEY", euler_api_key)
        WebDefaults.tiktok_sign_api_key = euler_api_key

        session_id = (os.getenv("TIKTOK_SESSION_ID") or "").strip()
        target_idc = (os.getenv("TIKTOK_TARGET_IDC") or "useast1a").strip()
        if session_id:
            os.environ.setdefault("WHITELIST_AUTHENTICATED_SESSION_ID_HOST", "api.eulerstream.com")
        else:
            log.warning("TIKTOK_SESSION_ID yoxdur — anonim baglanti")

        admin_id = parse_int("ADMIN_ID", required=True)
        assert admin_id is not None
        group_id = parse_int("GROUP_ID")
        requested_max = parse_int("MAX_LIVES", default=MAX_SUPPORTED_LIVES) or MAX_SUPPORTED_LIVES
        max_lives = max(1, min(MAX_SUPPORTED_LIVES, requested_max))
        check_interval = max(15, parse_int("CHECK_INTERVAL", default=60) or 60)
        admin_username = (os.getenv("ADMIN_USERNAME") or "@admin").strip()

        return cls(
            bot_token=bot_token,
            admin_id=admin_id,
            group_id=group_id,
            euler_api_key=euler_api_key,
            max_lives=max_lives,
            database_path=os.getenv("DATABASE_PATH", "tiktok_sandig.db"),
            check_interval=check_interval,
            tiktok_session_id=session_id,
            tiktok_target_idc=target_idc,
            admin_username=admin_username,
        )


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ============================================================
# DATABASE
# ============================================================
class Database:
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
            CREATE TABLE IF NOT EXISTS rooms (
                room_id TEXT PRIMARY KEY,
                username TEXT,
                added_at TEXT NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 1,
                last_viewers INTEGER DEFAULT 0,
                last_checked TEXT
            );
            CREATE TABLE IF NOT EXISTS sent_envelopes (
                envelope_id TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                diamond_count INTEGER,
                people_count INTEGER,
                sent_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sent_lives (
                username TEXT NOT NULL,
                room_id TEXT NOT NULL,
                sent_at TEXT NOT NULL,
                PRIMARY KEY (username, room_id)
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

    def _req(self) -> aiosqlite.Connection:
        if self.connection is None:
            raise RuntimeError("Database not initialized")
        return self.connection

    async def bulk_add_accounts(self, usernames: list[str]) -> tuple[int, int]:
        added, skipped = 0, 0
        async with self.lock:
            conn = self._req()
            for u in usernames:
                try:
                    cursor = await conn.execute(
                        """
                        INSERT INTO accounts(username, added_at, is_active)
                        VALUES (?, ?, 1)
                        ON CONFLICT(username) DO UPDATE SET is_active=1
                        WHERE accounts.is_active=0
                        """,
                        (u, utc_now()),
                    )
                    if cursor.rowcount == 1:
                        added += 1
                    else:
                        skipped += 1
                except Exception:
                    skipped += 1
            await conn.commit()
        return added, skipped

    async def remove_account(self, username: str) -> bool:
        async with self.lock:
            conn = self._req()
            cursor = await conn.execute(
                "UPDATE accounts SET is_active=0, is_live=0 WHERE username=? AND is_active=1",
                (username,),
            )
            await conn.commit()
            return cursor.rowcount == 1

    async def bulk_remove_all(self) -> int:
        async with self.lock:
            conn = self._req()
            cursor = await conn.execute("UPDATE accounts SET is_active=0, is_live=0 WHERE is_active=1")
            await conn.commit()
            return cursor.rowcount

    async def list_accounts(self) -> list[aiosqlite.Row]:
        async with self.lock:
            conn = self._req()
            cursor = await conn.execute("SELECT * FROM accounts WHERE is_active=1 ORDER BY username")
            return await cursor.fetchall()

    async def set_live(self, username: str, is_live: bool) -> None:
        async with self.lock:
            conn = self._req()
            await conn.execute(
                "UPDATE accounts SET is_live=?, last_checked=? WHERE username=?",
                (int(is_live), utc_now(), username),
            )
            await conn.commit()

    async def bulk_add_rooms(self, room_ids: list[str]) -> tuple[int, int]:
        added, skipped = 0, 0
        async with self.lock:
            conn = self._req()
            for r in room_ids:
                try:
                    cursor = await conn.execute(
                        """
                        INSERT INTO rooms(room_id, added_at, is_active)
                        VALUES (?, ?, 1)
                        ON CONFLICT(room_id) DO UPDATE SET is_active=1
                        WHERE rooms.is_active=0
                        """,
                        (r, utc_now()),
                    )
                    if cursor.rowcount == 1:
                        added += 1
                    else:
                        skipped += 1
                except Exception:
                    skipped += 1
            await conn.commit()
        return added, skipped

    async def list_rooms(self) -> list[aiosqlite.Row]:
        async with self.lock:
            conn = self._req()
            cursor = await conn.execute("SELECT * FROM rooms WHERE is_active=1 ORDER BY added_at DESC")
            return await cursor.fetchall()

    async def remove_room(self, room_id: str) -> bool:
        async with self.lock:
            conn = self._req()
            cursor = await conn.execute(
                "UPDATE rooms SET is_active=0 WHERE room_id=? AND is_active=1", (room_id,)
            )
            await conn.commit()
            return cursor.rowcount == 1

    async def update_room_username(self, room_id: str, username: str) -> None:
        async with self.lock:
            conn = self._req()
            await conn.execute(
                "UPDATE rooms SET username=?, last_checked=? WHERE room_id=?",
                (username, utc_now(), room_id),
            )
            await conn.commit()

    async def update_room_viewers(self, room_id: str, viewers: int) -> None:
        async with self.lock:
            conn = self._req()
            await conn.execute(
                "UPDATE rooms SET last_viewers=?, last_checked=? WHERE room_id=?",
                (viewers, utc_now(), room_id),
            )
            await conn.commit()

    async def claim_live(self, username: str, room_id: str) -> bool:
        async with self.lock:
            conn = self._req()
            cursor = await conn.execute(
                "INSERT OR IGNORE INTO sent_lives(username, room_id, sent_at) VALUES (?, ?, ?)",
                (username, str(room_id), utc_now()),
            )
            await conn.commit()
            return cursor.rowcount == 1

    async def clear_live(self, username: str) -> None:
        async with self.lock:
            conn = self._req()
            await conn.execute("DELETE FROM sent_lives WHERE username=?", (username,))
            await conn.commit()

    async def claim_envelope(self, envelope_id, username, diamond_count, people_count) -> bool:
        async with self.lock:
            conn = self._req()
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
            conn = self._req()
            await conn.execute("DELETE FROM sent_envelopes WHERE envelope_id=?", (envelope_id,))
            await conn.commit()

    async def add_log(self, level: str, message: str) -> None:
        async with self.lock:
            conn = self._req()
            await conn.execute(
                "INSERT INTO system_logs(level, message, timestamp) VALUES (?, ?, ?)",
                (level.upper(), message[:2000], utc_now()),
            )
            await conn.commit()

    async def stats(self) -> dict[str, int]:
        async with self.lock:
            conn = self._req()
            a = await (await conn.execute("SELECT COUNT(*) AS c FROM accounts WHERE is_active=1")).fetchone()
            l = await (await conn.execute("SELECT COUNT(*) AS c FROM accounts WHERE is_active=1 AND is_live=1")).fetchone()
            s = await (await conn.execute("SELECT COUNT(*) AS c FROM sent_envelopes")).fetchone()
            e = await (await conn.execute("SELECT COUNT(*) AS c FROM system_logs WHERE level IN ('ERROR','WARNING')")).fetchone()
            return {"accounts": int(a["c"]), "live": int(l["c"]), "sent": int(s["c"]), "errors": int(e["c"])}

    async def close(self) -> None:
        if self.connection is not None:
            await self.connection.close()
            self.connection = None


async def persist_log(db: Database, level: int, msg: str) -> None:
    log.log(level, msg)
    try:
        await db.add_log(logging.getLevelName(level), msg)
    except Exception:
        log.exception("Could not persist log")


# ============================================================
# HELPERS
# ============================================================
def clean_username(raw: str) -> str:
    u = raw.strip().lstrip("@").lower()
    if not USERNAME_RE.fullmatch(u):
        raise ValueError(f"Yanlis username: {raw}")
    return u


def parse_usernames(text: str) -> tuple[list[str], list[str]]:
    tokens = re.split(r"[\s,;]+", text.strip())
    good, bad, seen = [], [], set()
    for t in tokens:
        if not t or t.startswith("/"):
            continue
        try:
            u = clean_username(t)
            if u not in seen:
                seen.add(u)
                good.append(u)
        except ValueError:
            bad.append(t)
    return good, bad


async def resolve_room_to_username(room_id: str, session_id: str) -> tuple[str | None, int | None]:
    url = "https://www.tiktok.com/api/live/detail/"
    params = {"roomID": room_id}
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
        ),
        "Referer": "https://www.tiktok.com/",
        "Accept": "application/json",
    }
    if session_id:
        headers["Cookie"] = f"sessionid={session_id}"
    try:
        async with httpx.AsyncClient(timeout=15, follow_redirects=True) as client:
            r = await client.get(url, params=params, headers=headers)
            if r.status_code != 200:
                return None, None
            data = r.json()
            room = data.get("data", {}).get("roomInfo", {}) if isinstance(data, dict) else {}
            owner = room.get("owner", {}) if isinstance(room, dict) else {}
            username = owner.get("uniqueId") or owner.get("unique_id")
            viewers = room.get("userCount") or room.get("user_count")
            return username, int(viewers) if viewers else None
    except Exception as exc:
        log.warning(f"Room {room_id} resolve xetasi: {exc}")
        return None, None


# ============================================================
# LIVE MANAGER
# ============================================================
class LiveManager:
    def __init__(self, config: Config, database: Database) -> None:
        self.config = config
        self.database = database
        self.bot: Any = None
        self.scan_task: asyncio.Task[None] | None = None
        self.monitor_tasks: dict[str, asyncio.Task[None]] = {}
        self.running = False
        self.effective_limit = 5
        self.round_robin_offset = 0
        # Hər user üçün izləyici və room_id
        self._user_viewers: dict[str, int] = {}
        self._user_room_ids: dict[str, Any] = {}

    async def start_scan(self) -> tuple[bool, str]:
        if self.running:
            return False, "Izleme artiq aktivdir."
        self.running = True
        self.effective_limit = self.config.max_lives
        self.scan_task = asyncio.create_task(self._scan_loop(), name="scan-loop")
        await persist_log(self.database, logging.INFO, f"Scan basladi, limit={self.effective_limit}")
        return True, f"Izleme basladi (limit: {self.effective_limit})."

    async def stop_scan(self) -> None:
        self.running = False
        if self.scan_task:
            self.scan_task.cancel()
            await asyncio.gather(self.scan_task, return_exceptions=True)
            self.scan_task = None
        for t in list(self.monitor_tasks.values()):
            t.cancel()
        if self.monitor_tasks:
            await asyncio.gather(*self.monitor_tasks.values(), return_exceptions=True)
        self.monitor_tasks.clear()
        for row in await self.database.list_accounts():
            await self.database.set_live(row["username"], False)
        await persist_log(self.database, logging.INFO, "Scan dayandirildi")

    async def _scan_loop(self) -> None:
        while self.running:
            try:
                rows = await self.database.list_accounts()
                usernames = [r["username"] for r in rows]
                if usernames:
                    self.round_robin_offset %= len(usernames)
                    ordered = usernames[self.round_robin_offset:] + usernames[:self.round_robin_offset]
                    self.round_robin_offset = (self.round_robin_offset + 1) % len(usernames)
                    active = sum(not t.done() for t in self.monitor_tasks.values())
                    for u in ordered:
                        if active >= self.effective_limit:
                            break
                        t = self.monitor_tasks.get(u)
                        if t is None or t.done():
                            self.monitor_tasks[u] = asyncio.create_task(
                                self._monitor_account(u), name=f"live-{u}"
                            )
                            active += 1
                    for n in [n for n, t in self.monitor_tasks.items() if t.done()]:
                        self.monitor_tasks.pop(n, None)
            except Exception as exc:
                log.exception(f"Scan xetasi: {exc}")
            await asyncio.sleep(self.config.check_interval)

    async def _monitor_account(self, username: str) -> None:
        client = TikTokLiveClient(unique_id=username)
        if self.config.tiktok_session_id:
            try:
                client.web.set_session(
                    self.config.tiktok_session_id,
                    self.config.tiktok_target_idc,
                )
            except Exception as exc:
                log.warning(f"Session set alinmadi: {exc}")

        @client.on(ConnectEvent)
        async def on_connect(event: ConnectEvent) -> None:
            room_id = getattr(event, "room_id", None)
            await self.database.set_live(username, True)
            await persist_log(self.database, logging.INFO, f"@{username} canliya qosuldu")
            if room_id and await self.database.claim_live(username, str(room_id)):
                await self._send_live_notification(username, room_id, event)

        @client.on(DisconnectEvent)
        async def on_disconnect(_: DisconnectEvent) -> None:
            await self.database.set_live(username, False)
            await self.database.clear_live(username)
            self._user_viewers.pop(username, None)
            self._user_room_ids.pop(username, None)
            await persist_log(self.database, logging.WARNING, f"@{username} baglanti kesildi")

        @client.on(EnvelopeEvent)
        async def on_envelope(event: EnvelopeEvent) -> None:
            await self._handle_envelope(username, event)

        for attempt in range(MAX_RECONNECT_ATTEMPTS):
            try:
                await client.connect()
                return
            except UserOfflineError:
                await self.database.set_live(username, False)
                await self.database.clear_live(username)
                return
            except SignatureRateLimitError as exc:
                await persist_log(self.database, logging.WARNING, f"@{username} rate limit: {exc}")
                await asyncio.sleep(30)
            except ConnectionClosedError:
                await asyncio.sleep(10 * (attempt + 1))
            except Exception as exc:
                await persist_log(self.database, logging.ERROR, f"@{username} xeta: {exc}")
                await asyncio.sleep(10)

    async def _send_live_notification(self, username: str, room_id: Any, event: Any) -> None:
        if self.bot is None:
            return
        chat_id = self.config.group_id if self.config.group_id else self.config.admin_id
        text = self._format_live_message(username, room_id, event)
        try:
            await self.bot.send_message(chat_id=chat_id, text=text, disable_web_page_preview=True)
            await persist_log(self.database, logging.INFO, f"@{username} canli link gonderildi")
        except Exception as exc:
            await persist_log(self.database, logging.ERROR, f"Live mesaj gonderilmedi: {exc}")

    def _format_live_message(self, username: str, room_id: Any, event: Any) -> str:
        viewers = 0
        for attr in ("viewer_count", "total_viewer_count", "user_count", "viewers"):
            v = getattr(event, attr, None)
            if v:
                try:
                    viewers = int(v)
                    break
                except (TypeError, ValueError):
                    pass
        if not viewers:
            room = getattr(event, "room", None) or getattr(event, "room_info", None)
            if room:
                for attr in ("viewer_count", "total_viewer_count", "user_count", "viewers"):
                    v = getattr(room, attr, None)
                    if v:
                        try:
                            viewers = int(v)
                            break
                        except (TypeError, ValueError):
                            pass

        self._user_viewers[username] = viewers
        self._user_room_ids[username] = room_id

        link = f"https://tiktok.com/share/live/{room_id}" if room_id else f"https://tiktok.com/@{username}/live"
        chance = self._calc_chance(viewers)
        lines = [
            f"TT-ID: @{username}",
            f"🎁 Box: 0/0",
            f"👀 İzleyici: {viewers}",
            f"🎯 Şans: %{chance}",
            f"🔗 Link: {link}",
        ]
        return "\n".join(lines)

    @staticmethod
    def _calc_chance(viewers: int) -> int:
        if viewers <= 0:
            return 100
        if viewers <= 15:
            return 100
        value = int(1500 / viewers)
        return max(2, min(100, value))

    async def _handle_envelope(self, username: str, event: EnvelopeEvent) -> None:
        # TikTokLive 7.0.1-də EnvelopeEvent-in özündə sahələr var
        info = getattr(event, "envelope", None) or getattr(event, "info", None) or event

        log.info(f"ENVELOPE DEBUG {username}: event={event!r}")

        raw_id = getattr(info, "envelope_id", None) or getattr(info, "id", None)
        if not raw_id:
            raw_id = f"{username}-{int(time.time()) // 30}"
        envelope_id = f"{username}:{raw_id}"

        diamonds = getattr(info, "diamond_count", None)
        people = getattr(info, "people_count", None)
        unpack_at = getattr(info, "unpack_at", None)

        log.info(f"ENVELOPE VALUES {username}: diamonds={diamonds}, people={people}, unpack_at={unpack_at}")

        if not await self.database.claim_envelope(envelope_id, username, diamonds, people):
            return
        if self.bot is None:
            return
        chat_id = self.config.group_id if self.config.group_id else self.config.admin_id
        text = self._format_envelope_message(username, diamonds, people, unpack_at)
        try:
            await self.bot.send_message(chat_id=chat_id, text=text, disable_web_page_preview=True)
            await persist_log(self.database, logging.INFO, f"@{username} sandiq gonderildi")
        except Exception as exc:
            await self.database.mark_not_sent(envelope_id)
            await persist_log(self.database, logging.ERROR, f"Sandiq mesaji gonderilmedi: {exc}")

    def _format_envelope_message(self, username: str, diamonds: Any, people: Any, unpack_at: Any = None) -> str:
        total = int(diamonds) if diamonds else 0
        opened = int(people) if people else 0
        ratio = (total / opened) if opened > 0 else 0
        chance = int((opened / total) * 100) if total > 0 else 0

        countdown_str = "—"
        if unpack_at:
            try:
                seconds = float(unpack_at)
                if seconds > 100_000_000_000:
                    seconds /= 1000
                if seconds > 1_000_000_000:
                    seconds = max(0, seconds - time.time())
                total_sec = int(max(0, seconds))
                countdown_str = f"{total_sec // 60} dəq {total_sec % 60:02d} san"
            except (TypeError, ValueError):
                countdown_str = str(unpack_at)

        viewers = self._user_viewers.get(username, 0)
        room_id = self._user_room_ids.get(username)
        link = f"https://tiktok.com/share/live/{room_id}" if room_id else f"https://tiktok.com/@{username}/live"

        lines = [
            f"TT-ID: @{username}",
            f"🎁 Box: {total}/{opened}",
            f"⚖️ Ratio: {ratio:.1f} xu",
            f"🎯 Şans: %{chance}",
            f"👀 İzleyici: {viewers}",
            f"⏳ Vaxt: {countdown_str}",
            f"🔗 Link: {link}",
        ]
        return "\n".join(lines)


# ============================================================
# TELEGRAM HANDLERS
# ============================================================
def is_admin(update: Update, config: Config) -> bool:
    return update.effective_user is not None and update.effective_user.id == config.admin_id


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(
        "TikTok Sandiq Botu\n\n"
        "/addlive user1 user2\n"
        "/addlive (bulk)\n"
        "/addroom room_id or link\n"
        "/addroom (bulk link)\n"
        "/rooms\n"
        "/removeroom room_id\n"
        "/removelive user\n"
        "/bulkdelete\n"
        "/lives\n"
        "/stats\n"
        "/startscan /stopscan\n"
        "/id"
    )


async def cmd_id(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(f"Cat ID: `{update.effective_chat.id}`", parse_mode="Markdown")


async def cmd_addlive(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return await update.message.reply_text("Icaze yoxdur.")
    db: Database = context.application.bot_data["db"]
    if not context.args:
        await update.message.reply_text("Istifade: /addlive user1 user2  ve ya /addlive (bulk)")
        context.user_data["awaiting_bulk"] = True
        return
    usernames, bad = parse_usernames(" ".join(context.args))
    await _do_bulk_add(update, context, db, usernames, bad)


async def handle_bulk_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if context.user_data.get("awaiting_rooms"):
        return await handle_rooms_text(update, context)
    if not context.user_data.get("awaiting_bulk"):
        return
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    context.user_data["awaiting_bulk"] = False
    usernames, bad = parse_usernames(update.message.text or "")
    await _do_bulk_add(update, context, db, usernames, bad)


async def _do_bulk_add(update, context, db: Database, usernames: list[str], bad: list[str]) -> None:
    if not usernames:
        return await update.message.reply_text("Duzgun username tapilmadi.")
    if len(usernames) > MAX_BULK_ADD:
        usernames = usernames[:MAX_BULK_ADD]
    added, skipped = await db.bulk_add_accounts(usernames)
    msg = (
        f"Toplu elave tamamlandi\n"
        f"Elave olunan: {added}\n"
        f"Artiq movcud: {skipped}\n"
        f"Umumi: {len(usernames)}"
    )
    if bad:
        msg += f"\nYanlis format: {len(bad)}"
    await update.message.reply_text(msg)


async def cmd_addroom(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return await update.message.reply_text("Icaze yoxdur.")
    db: Database = context.application.bot_data["db"]
    if not context.args:
        await update.message.reply_text(
            "Istifade:\n"
            "/addroom 7725532242000251656\n"
            "/addroom 111 222 333\n"
            "/addroom ve ya link siyahisi (bulk)"
        )
        context.user_data["awaiting_rooms"] = True
        return
    raw = " ".join(context.args)
    room_ids = ROOM_ID_RE.findall(raw)
    await _do_bulk_rooms(update, context, db, room_ids)


async def handle_rooms_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not context.user_data.get("awaiting_rooms"):
        return
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    context.user_data["awaiting_rooms"] = False
    room_ids = ROOM_ID_RE.findall(update.message.text or "")
    await _do_bulk_rooms(update, context, db, room_ids)


async def _do_bulk_rooms(update, context, db: Database, room_ids: list[str]) -> None:
    room_ids = list(dict.fromkeys(room_ids))
    if not room_ids:
        return await update.message.reply_text("Duzgun room_id tapilmadi.")
    if len(room_ids) > 100:
        room_ids = room_ids[:100]

    added, skipped = await db.bulk_add_rooms(room_ids)

    config: Config = context.application.bot_data["config"]
    sem = asyncio.Semaphore(5)
    resolved = 0
    failed = 0

    async def _resolve_one(rid: str):
        nonlocal resolved, failed
        async with sem:
            u, v = await resolve_room_to_username(rid, config.tiktok_session_id)
            if u:
                await db.update_room_username(rid, u)
                await db.bulk_add_accounts([u])
                if v:
                    await db.update_room_viewers(rid, v)
                resolved += 1
            else:
                failed += 1

    await asyncio.gather(*[_resolve_one(r) for r in room_ids])
    await update.message.reply_text(
        f"Room elave tamamlandi\n"
        f"Yeni room: {added}\n"
        f"Kecalen: {skipped}\n"
        f"Username tapildi: {resolved}\n"
        f"Tapilmadi: {failed}\n"
        f"Cemi: {len(room_ids)}"
    )


async def cmd_rooms(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    rows = await db.list_rooms()
    if not rows:
        return await update.message.reply_text("Room siyahisi bosdur.")
    lines = [f"Room siyahisi ({len(rows)}):"]
    for r in rows:
        u = r["username"] or "?"
        v = r["last_viewers"] or 0
        lines.append(f"`{r['room_id']}` -> @{u} (izleyici {v})")
    text = "\n".join(lines[:80])
    if len(lines) > 80:
        text += f"\n... ve daha {len(lines) - 80}"
    await update.message.reply_text(text, parse_mode="Markdown")


async def cmd_removeroom(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    if not context.args:
        return await update.message.reply_text("Istifade: /removeroom room_id")
    ids = ROOM_ID_RE.findall(" ".join(context.args))
    n = 0
    for r in ids:
        if await db.remove_room(r):
            n += 1
    await update.message.reply_text(f"{n} room silindi.")


async def cmd_removelive(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    if not context.args:
        return await update.message.reply_text("Istifade: /removelive username")
    usernames, _ = parse_usernames(" ".join(context.args))
    removed = 0
    for u in usernames:
        if await db.remove_account(u):
            removed += 1
    await update.message.reply_text(f"{removed} hesab silindi.")


async def cmd_bulkdelete(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    n = await db.bulk_remove_all()
    await update.message.reply_text(f"{n} hesab silindi.")


async def cmd_lives(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    rows = await db.list_accounts()
    if not rows:
        return await update.message.reply_text("Siyahi bosdur.")
    lines = [f"Izlenen hesablar ({len(rows)}):"]
    for r in rows:
        icon = "[LIVE]" if r["is_live"] else "[off]"
        lines.append(f"{icon} @{r['username']}")
    text = "\n".join(lines[:100])
    if len(lines) > 100:
        text += f"\n... ve daha {len(lines) - 100}"
    await update.message.reply_text(text)


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    s = await db.stats()
    await update.message.reply_text(
        f"Statistika\n\n"
        f"Hesablar: {s['accounts']}\n"
        f"Canli: {s['live']}\n"
        f"Gonderilen sandiq: {s['sent']}\n"
        f"Xeta/warning: {s['errors']}"
    )


async def cmd_startscan(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return await update.message.reply_text("Icaze yoxdur.")
    manager: LiveManager = context.application.bot_data["manager"]
    ok, msg = await manager.start_scan()
    await update.message.reply_text(msg)


async def cmd_stopscan(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return await update.message.reply_text("Icaze yoxdur.")
    manager: LiveManager = context.application.bot_data["manager"]
    await manager.stop_scan()
    await update.message.reply_text("Scan dayandirildi.")


# ============================================================
# MAIN
# ============================================================
async def run_worker() -> None:
    start_health_server()
    config = Config.from_env()
    db = Database(config.database_path)
    await db.initialize()

    manager = LiveManager(config, db)

    app = Application.builder().token(config.bot_token).build()
    app.bot_data["config"] = config
    app.bot_data["db"] = db
    app.bot_data["manager"] = manager
    manager.bot = app.bot

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("id", cmd_id))
    app.add_handler(CommandHandler("addlive", cmd_addlive))
    app.add_handler(CommandHandler("addroom", cmd_addroom))
    app.add_handler(CommandHandler("rooms", cmd_rooms))
    app.add_handler(CommandHandler("removeroom", cmd_removeroom))
    app.add_handler(CommandHandler("removelive", cmd_removelive))
    app.add_handler(CommandHandler("bulkdelete", cmd_bulkdelete))
    app.add_handler(CommandHandler("lives", cmd_lives))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CommandHandler("startscan", cmd_startscan))
    app.add_handler(CommandHandler("stopscan", cmd_stopscan))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_bulk_text))

    await app.initialize()
    await app.start()
    await app.updater.start_polling()
    log.info("TikTok Sandiq Botu basladi")

    ok, msg = await manager.start_scan()
    log.info(f"Avtomatik scan: {msg}")

    stop_event = asyncio.Event()

    def _stop(*_):
        stop_event.set()

    try:
        import signal as _signal
        for sig in (_signal.SIGINT, _signal.SIGTERM):
            _signal.signal(sig, _stop)
    except Exception:
        pass

    await stop_event.wait()
    await app.updater.stop()
    await app.stop()
    await app.shutdown()
    await manager.stop_scan()
    await db.close()


def main() -> None:
    try:
        asyncio.run(run_worker())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
