"""TikTok LIVE treasure-box Telegram worker (E.K format + 1 dəq filtr + 30s interval)."""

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
from TikTokLive.events import (
    ConnectEvent,
    DisconnectEvent,
    EnvelopeEvent,
    RoomUserSeqEvent,
)
from websockets.exceptions import ConnectionClosedError


# ============================================================
# LOGGING / SABITLER
# ============================================================
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="[%(asctime)s] [%(levelname)s] %(message)s",
)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("SANDIQ-BOT")

USERNAME_RE = re.compile(r"^[A-Za-z0-9._]{1,64}$")
ROOM_ID_RE = re.compile(r"\d{10,25}")

MAX_SUPPORTED_LIVES = 25
MAX_BULK_ADD = 100
MAX_RECONNECT_ATTEMPTS = 5


# ============================================================
# HEALTH SERVER
# ============================================================
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"OK")

    def log_message(self, *args):
        pass


def start_health_server():
    port = int(os.getenv("PORT", "8080"))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log.info("Health server aktivdir: %s", port)


# ============================================================
# CONFIG
# ============================================================
def get_int(name, default=None, required=False):
    value = os.getenv(name)
    if not value:
        if required:
            raise RuntimeError(f"{name} teleb olunur")
        return default
    try:
        return int(value)
    except ValueError:
        raise RuntimeError(f"{name} integer olmalidir")


@dataclass(frozen=True)
class Config:
    bot_token: str
    admin_id: int
    group_id: int | None
    euler_api_key: str
    session_id: str
    target_idc: str
    max_lives: int
    check_interval: int
    database_path: str
    envelope_max_wait: int  # ⏳ Sandıq vaxtı limiti (saniyə)

    @classmethod
    def from_env(cls):
        token = os.getenv("BOT_TOKEN", "").strip()
        if not token:
            raise RuntimeError("BOT_TOKEN yoxdur")

        api_key = (
            os.getenv("EULER_API_KEY") or os.getenv("SIGN_API_KEY") or ""
        ).strip()
        if not api_key:
            raise RuntimeError("EULER_API_KEY yoxdur")

        os.environ.setdefault("SIGN_API_KEY", api_key)
        WebDefaults.tiktok_sign_api_key = api_key

        session = os.getenv("TIKTOK_SESSION_ID", "").strip()
        target = os.getenv("TIKTOK_TARGET_IDC", "useast1a").strip()
        if session:
            os.environ.setdefault(
                "WHITELIST_AUTHENTICATED_SESSION_ID_HOST",
                "api.eulerstream.com",
            )

        return cls(
            bot_token=token,
            admin_id=get_int("ADMIN_ID", required=True),
            group_id=get_int("GROUP_ID"),
            euler_api_key=api_key,
            session_id=session,
            target_idc=target,
            max_lives=max(
                1,
                min(MAX_SUPPORTED_LIVES, get_int("MAX_LIVES", MAX_SUPPORTED_LIVES)),
            ),
            # ⏱ Hər 30 saniyədən bir yoxlama
            check_interval=max(15, get_int("CHECK_INTERVAL", 30)),
            database_path=os.getenv("DATABASE_PATH", "tiktok_sandig.db"),
            # ⏳ Yalnız 1 dəqiqədən az qalan sandıqlar (60 saniyə)
            envelope_max_wait=max(1, get_int("ENVELOPE_MAX_WAIT", 60)),
        )


def utc_now():
    return datetime.now(timezone.utc).isoformat()


# ============================================================
# DATABASE
# ============================================================
class Database:
    def __init__(self, path):
        self.path = Path(path)
        self.connection = None
        self.lock = asyncio.Lock()

    async def initialize(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = await aiosqlite.connect(self.path)
        self.connection.row_factory = aiosqlite.Row
        await self.connection.execute("PRAGMA journal_mode=WAL")
        await self.connection.executescript(
            """
        CREATE TABLE IF NOT EXISTS accounts(
            username TEXT PRIMARY KEY,
            added_at TEXT NOT NULL,
            is_active INTEGER DEFAULT 1,
            is_live INTEGER DEFAULT 0,
            last_checked TEXT
        );
        CREATE TABLE IF NOT EXISTS rooms(
            room_id TEXT PRIMARY KEY,
            username TEXT,
            added_at TEXT NOT NULL,
            is_active INTEGER DEFAULT 1,
            last_viewers INTEGER DEFAULT 0,
            last_checked TEXT
        );
        CREATE TABLE IF NOT EXISTS sent_envelopes(
            envelope_id TEXT PRIMARY KEY,
            username TEXT NOT NULL,
            diamond_count INTEGER,
            people_count INTEGER,
            sent_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS sent_lives(
            username TEXT NOT NULL,
            room_id TEXT NOT NULL,
            sent_at TEXT NOT NULL,
            PRIMARY KEY(username, room_id)
        );
        CREATE TABLE IF NOT EXISTS system_logs(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            level TEXT NOT NULL,
            message TEXT NOT NULL,
            timestamp TEXT NOT NULL
        );
        """
        )
        await self.connection.commit()

    def conn(self):
        if self.connection is None:
            raise RuntimeError("Database hazir deyil")
        return self.connection

    async def _write(self, sql, params=()):
        async with self.lock:
            cur = await self.conn().execute(sql, params)
            await self.conn().commit()
            return cur.rowcount

    async def _read(self, sql, params=()):
        async with self.lock:
            cur = await self.conn().execute(sql, params)
            return await cur.fetchall()

    async def bulk_add_accounts(self, usernames):
        added = skipped = 0
        for username in usernames:
            count = await self._write(
                """
                INSERT INTO accounts(username, added_at) VALUES (?, ?)
                ON CONFLICT(username) DO UPDATE SET is_active=1
                WHERE accounts.is_active=0
                """,
                (username, utc_now()),
            )
            if count:
                added += 1
            else:
                skipped += 1
        return added, skipped

    async def remove_account(self, username):
        return (
            await self._write(
                "UPDATE accounts SET is_active=0, is_live=0 "
                "WHERE username=? AND is_active=1",
                (username,),
            )
            > 0
        )

    async def bulk_remove_all(self):
        return await self._write(
            "UPDATE accounts SET is_active=0, is_live=0 WHERE is_active=1"
        )

    async def list_accounts(self):
        return await self._read(
            "SELECT * FROM accounts WHERE is_active=1 ORDER BY username"
        )

    async def set_live(self, username, live):
        await self._write(
            "UPDATE accounts SET is_live=?, last_checked=? WHERE username=?",
            (int(live), utc_now(), username),
        )

    async def bulk_add_rooms(self, room_ids):
        added = skipped = 0
        for rid in room_ids:
            count = await self._write(
                """
                INSERT INTO rooms(room_id, added_at) VALUES (?, ?)
                ON CONFLICT(room_id) DO UPDATE SET is_active=1
                WHERE rooms.is_active=0
                """,
                (rid, utc_now()),
            )
            if count:
                added += 1
            else:
                skipped += 1
        return added, skipped

    async def list_rooms(self):
        return await self._read(
            "SELECT * FROM rooms WHERE is_active=1 ORDER BY added_at DESC"
        )

    async def remove_room(self, rid):
        return (
            await self._write(
                "UPDATE rooms SET is_active=0 WHERE room_id=? AND is_active=1",
                (rid,),
            )
            > 0
        )

    async def update_room_username(self, rid, username):
        await self._write(
            "UPDATE rooms SET username=?, last_checked=? WHERE room_id=?",
            (username, utc_now(), rid),
        )

    async def update_room_viewers(self, rid, viewers):
        await self._write(
            "UPDATE rooms SET last_viewers=?, last_checked=? WHERE room_id=?",
            (viewers, utc_now(), rid),
        )

    async def claim_live(self, username, rid):
        return (
            await self._write(
                "INSERT OR IGNORE INTO sent_lives VALUES (?, ?, ?)",
                (username, str(rid), utc_now()),
            )
            > 0
        )

    async def claim_envelope(self, envelope_id, username, diamonds, people):
        return (
            await self._write(
                "INSERT OR IGNORE INTO sent_envelopes VALUES (?, ?, ?, ?, ?)",
                (envelope_id, username, diamonds, people, utc_now()),
            )
            > 0
        )

    async def mark_not_sent(self, envelope_id):
        await self._write(
            "DELETE FROM sent_envelopes WHERE envelope_id=?", (envelope_id,)
        )

    async def add_log(self, level, message):
        await self._write(
            "INSERT INTO system_logs(level, message, timestamp) VALUES (?, ?, ?)",
            (level, message[:2000], utc_now()),
        )

    async def stats(self):
        async def count(sql):
            return (await self._read(sql))[0][0]

        return {
            "accounts": await count(
                "SELECT COUNT(*) FROM accounts WHERE is_active=1"
            ),
            "live": await count(
                "SELECT COUNT(*) FROM accounts WHERE is_active=1 AND is_live=1"
            ),
            "sent": await count("SELECT COUNT(*) FROM sent_envelopes"),
            "errors": await count(
                "SELECT COUNT(*) FROM system_logs WHERE level IN ('ERROR','WARNING')"
            ),
        }

    async def close(self):
        if self.connection:
            await self.connection.close()
            self.connection = None


async def persist_log(db, level, message):
    log.log(level, message)
    try:
        await db.add_log(logging.getLevelName(level), message)
    except Exception:
        log.exception("Log database xetasi")


# ============================================================
# HELPERS
# ============================================================
def clean_username(raw):
    username = raw.strip().lstrip("@").lower()
    if not USERNAME_RE.fullmatch(username):
        raise ValueError(raw)
    return username


def parse_usernames(text):
    good, bad, seen = [], [], set()
    for item in re.split(r"[\s,;]+", text.strip()):
        if not item or item.startswith("/"):
            continue
        try:
            username = clean_username(item)
        except ValueError:
            bad.append(item)
            continue
        if username not in seen:
            seen.add(username)
            good.append(username)
    return good, bad


async def resolve_room_to_username(rid, session_id):
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://www.tiktok.com/",
        "Accept": "application/json",
    }
    if session_id:
        headers["Cookie"] = f"sessionid={session_id}"
    try:
        async with httpx.AsyncClient(timeout=15, follow_redirects=True) as client:
            response = await client.get(
                "https://www.tiktok.com/api/live/detail/",
                params={"roomID": rid},
                headers=headers,
            )
        if response.status_code != 200:
            return None, None
        room = response.json().get("data", {}).get("roomInfo", {})
        owner = room.get("owner", {})
        username = owner.get("uniqueId") or owner.get("unique_id")
        viewers = room.get("userCount") or room.get("user_count")
        return username, int(viewers or 0)
    except Exception as exc:
        log.warning("Room resolve xetasi %s: %s", rid, exc)
        return None, None


# ============================================================
# LIVE MANAGER
# ============================================================
class LiveManager:
    def __init__(self, config, database):
        self.config = config
        self.database = database
        self.bot = None
        self.running = False
        self.scan_task = None
        self.monitor_tasks = {}
        self.effective_limit = config.max_lives
        self.round_robin_offset = 0
        self.user_viewers = {}
        self.user_room_ids = {}

    async def start_scan(self):
        if self.running:
            return False, "Izleme artiq aktivdir."
        self.running = True
        self.scan_task = asyncio.create_task(self.scan_loop())
        await persist_log(self.database, logging.INFO, "Scan basladi")
        return True, f"Izleme basladi. Limit: {self.effective_limit}"

    async def stop_monitors(self, usernames):
        tasks = []
        for username in usernames:
            task = self.monitor_tasks.pop(username, None)
            if task:
                task.cancel()
                tasks.append(task)
            self.user_viewers.pop(username, None)
            self.user_room_ids.pop(username, None)
        await asyncio.gather(*tasks, return_exceptions=True)

    async def stop_scan(self):
        self.running = False
        if self.scan_task:
            self.scan_task.cancel()
            await asyncio.gather(self.scan_task, return_exceptions=True)
            self.scan_task = None
        await self.stop_monitors(list(self.monitor_tasks))
        for row in await self.database.list_accounts():
            await self.database.set_live(row["username"], False)
        await persist_log(self.database, logging.INFO, "Scan dayandirildi")

    async def scan_loop(self):
        while self.running:
            try:
                rows = await self.database.list_accounts()
                usernames = [row["username"] for row in rows]

                # Bitmiş task-ları təmizlə
                for name in list(self.monitor_tasks):
                    if self.monitor_tasks[name].done():
                        self.monitor_tasks.pop(name)

                if usernames:
                    start = self.round_robin_offset % len(usernames)
                    ordered = usernames[start:] + usernames[:start]
                    for username in ordered:
                        if len(self.monitor_tasks) >= self.effective_limit:
                            break
                        if username in self.monitor_tasks:
                            continue
                        self.monitor_tasks[username] = asyncio.create_task(
                            self.monitor_account(username)
                        )
                        self.round_robin_offset = usernames.index(username) + 1
            except Exception as exc:
                log.exception("Scan xetasi: %s", exc)
            await asyncio.sleep(self.config.check_interval)

    async def monitor_account(self, username):
        client = TikTokLiveClient(unique_id=username)

        if self.config.session_id:
            try:
                client.web.set_session(
                    self.config.session_id, self.config.target_idc
                )
            except Exception as exc:
                log.warning("Session set xetasi: %s", exc)

        @client.on(ConnectEvent)
        async def on_connect(event):
            room_id = getattr(event, "room_id", None) or client.room_id

            # İzləyici sayını event-dən çıxar
            viewers = 0
            for attr in ("viewer_count", "total_viewer_count", "user_count"):
                v = getattr(event, attr, None)
                if v:
                    try:
                        viewers = int(v)
                        break
                    except (TypeError, ValueError):
                        pass
            if viewers:
                self.user_viewers[username] = viewers

            await self.database.set_live(username, True)
            await persist_log(
                self.database, logging.INFO, f"@{username} LIVE qosuldu"
            )
            if not room_id:
                return
            self.user_room_ids[username] = room_id
            if await self.database.claim_live(username, str(room_id)):
                await asyncio.sleep(5)
                await self.send_live_notification(username, room_id)

        @client.on(DisconnectEvent)
        async def on_disconnect(event):
            await self.database.set_live(username, False)
            await persist_log(
                self.database, logging.INFO, f"@{username} LIVE baglandi"
            )

        @client.on(RoomUserSeqEvent)
        async def on_viewers(event):
            raw = (
                getattr(event, "total", None)
                or getattr(event, "user_count", None)
                or getattr(event, "total_user", None)
            )
            try:
                if raw is not None:
                    self.user_viewers[username] = int(raw)
            except (ValueError, TypeError):
                pass

        @client.on(EnvelopeEvent)
        async def on_envelope(event):
            await self.handle_envelope(username, event)

        try:
            for attempt in range(MAX_RECONNECT_ATTEMPTS):
                try:
                    await client.connect()
                    return
                except UserOfflineError:
                    return
                except SignatureRateLimitError as exc:
                    await persist_log(
                        self.database,
                        logging.WARNING,
                        f"@{username} signature rate limit: {exc}",
                    )
                    await asyncio.sleep(30)
                except ConnectionClosedError:
                    await asyncio.sleep(10 * (attempt + 1))
                except Exception as exc:
                    await persist_log(
                        self.database,
                        logging.ERROR,
                        f"@{username} LIVE xetasi: {exc}",
                    )
                    await asyncio.sleep(10)
        finally:
            try:
                if client.connected:
                    await client.disconnect()
            except Exception as exc:
                log.warning("Disconnect xetasi @%s: %s", username, exc)
            await self.database.set_live(username, False)

    def chat_id(self):
        return self.config.group_id or self.config.admin_id

    async def send_live_notification(self, username, room_id):
        if self.bot is None:
            return
        viewers = self.user_viewers.get(username, 0)
        lines = [f"TT-ID: @{username}", "🔴 LIVE başladı"]
        if viewers:
            lines.append(f"👀 İzleyici: {viewers}")
        lines.append(f"🔗 Link: https://tiktok.com/share/live/{room_id}")
        try:
            await self.bot.send_message(
                chat_id=self.chat_id(),
                text="\n".join(lines),
                disable_web_page_preview=True,
            )
        except Exception as exc:
            await persist_log(
                self.database, logging.ERROR, f"LIVE mesaj xetasi: {exc}"
            )

    async def handle_envelope(self, username, event):
        try:
            info = getattr(event, "envelope_info", None)
            if info is None:
                await persist_log(
                    self.database,
                    logging.WARNING,
                    f"@{username}: envelope_info tapilmadi",
                )
                log.warning("ENVELOPE EVENT RAW: %r", event)
                return

            raw_id = getattr(info, "envelope_id", None)
            diamonds = int(getattr(info, "diamond_count", 0) or 0)
            people = int(getattr(info, "people_count", 0) or 0)
            unpack_at = getattr(info, "unpack_at", None)

            if not raw_id or diamonds <= 0 or people <= 0:
                log.warning("BOS SANDIQ @%s: %r", username, info)
                return

            # ⏳ Vaxt yoxlaması
            remaining_seconds = None
            if unpack_at:
                try:
                    seconds = float(unpack_at)
                    if seconds > 100_000_000_000:
                        seconds /= 1000
                    if seconds > 1_000_000_000:
                        remaining_seconds = seconds - time.time()
                    else:
                        remaining_seconds = seconds
                except (TypeError, ValueError):
                    remaining_seconds = None

            # Yalnız 1 dəqiqədən az qalan sandıqlar
            if (
                remaining_seconds is not None
                and remaining_seconds > self.config.envelope_max_wait
            ):
                log.info(
                    "@%s sandiq vaxti cox: %.0fs, gonderilmedi",
                    username,
                    remaining_seconds,
                )
                return

            envelope_id = f"{username}:{raw_id}"
            if not await self.database.claim_envelope(
                envelope_id, username, diamonds, people
            ):
                return
            if self.bot is None:
                return

            text = self.format_envelope_message(
                username, diamonds, people, remaining_seconds
            )
            try:
                await self.bot.send_message(
                    chat_id=self.chat_id(),
                    text=text,
                    disable_web_page_preview=True,
                )
                await persist_log(
                    self.database,
                    logging.INFO,
                    f"@{username} sandiq gonderildi",
                )
            except Exception as exc:
                await self.database.mark_not_sent(envelope_id)
                await persist_log(
                    self.database,
                    logging.ERROR,
                    f"Sandiq mesaji gonderilmedi: {exc}",
                )

        except Exception as exc:
            log.exception("Envelope xetasi @%s: %s", username, exc)

    def format_envelope_message(
        self, username, diamonds, people, remaining_seconds=None
    ):
        ratio = (diamonds / people) if people > 0 else 0
        chance = int((people / diamonds) * 100) if diamonds > 0 else 0
        viewers = self.user_viewers.get(username, 0)
        room_id = self.user_room_ids.get(username)

        if remaining_seconds is not None:
            total = int(max(0, remaining_seconds))
            time_str = f"{total // 60} dəq {total % 60:02d} san"
        else:
            time_str = "—"

        link = (
            f"https://tiktok.com/share/live/{room_id}"
            if room_id
            else f"https://tiktok.com/@{username}/live"
        )

        lines = [
            f"TT-ID: @{username}",
            f"🎁 Box: {diamonds}/{people}",
            f"⚖️ Ratio: {ratio:.1f} xu",
            f"🎯 Şans: %{chance}",
            f"👀 İzleyici: {viewers if viewers > 0 else '—'}",
            f"⏳ Vaxt: {time_str}",
            f"🔗 Link: {link}",
        ]
        return "\n".join(lines)


# ============================================================
# TELEGRAM HANDLERS
# ============================================================
def is_admin(update: Update, config: Config) -> bool:
    return (
        update.effective_user is not None
        and update.effective_user.id == config.admin_id
    )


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
    await update.message.reply_text(
        f"Cat ID: `{update.effective_chat.id}`", parse_mode="Markdown"
    )


async def cmd_addlive(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return await update.message.reply_text("Icaze yoxdur.")
    db: Database = context.application.bot_data["db"]
    if not context.args:
        await update.message.reply_text(
            "Istifade: /addlive user1 user2  ve ya /addlive (bulk)"
        )
        context.user_data["awaiting_bulk"] = True
        return
    usernames, bad = parse_usernames(" ".join(context.args))
    await _do_bulk_add(update, context, db, usernames, bad)


async def handle_bulk_text(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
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


async def _do_bulk_add(
    update, context, db: Database, usernames: list[str], bad: list[str]
) -> None:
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


async def handle_rooms_text(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    if not context.user_data.get("awaiting_rooms"):
        return
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    context.user_data["awaiting_rooms"] = False
    room_ids = ROOM_ID_RE.findall(update.message.text or "")
    await _do_bulk_rooms(update, context, db, room_ids)


async def _do_bulk_rooms(
    update, context, db: Database, room_ids: list[str]
) -> None:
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
            u, v = await resolve_room_to_username(rid, config.session_id)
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
        return await update.message.reply_text(
            "Istifade: /removeroom room_id"
        )
    ids = ROOM_ID_RE.findall(" ".join(context.args))
    n = 0
    for r in ids:
        if await db.remove_room(r):
            n += 1
    await update.message.reply_text(f"{n} room silindi.")


async def cmd_removelive(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    if not context.args:
        return await update.message.reply_text(
            "Istifade: /removelive username"
        )
    usernames, _ = parse_usernames(" ".join(context.args))
    removed = 0
    for u in usernames:
        if await db.remove_account(u):
            removed += 1
    await update.message.reply_text(f"{removed} hesab silindi.")


async def cmd_bulkdelete(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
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


async def cmd_startscan(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return await update.message.reply_text("Icaze yoxdur.")
    manager: LiveManager = context.application.bot_data["manager"]
    ok, msg = await manager.start_scan()
    await update.message.reply_text(msg)


async def cmd_stopscan(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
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
    app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, handle_bulk_text)
    )

    await app.initialize()
    await app.start()
    await app.updater.start_polling()
    log.info("TikTok Sandiq Botu basladi")

    ok, msg = await manager.start_scan()
    log.info("Avtomatik scan: %s", msg)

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
