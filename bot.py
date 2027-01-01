from __future__ import annotations

import asyncio
import logging
import os
import re
import signal
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import aiosqlite
import httpx
from telegram import Update
from telegram.ext import (
    Application, CommandHandler, ContextTypes, MessageHandler, filters,
)
from TikTokLive import TikTokLiveClient
from TikTokLive.client.errors import SignatureRateLimitError, UserOfflineError
from TikTokLive.client.web.web_signer import WebDefaults
from TikTokLive.events import (
    ConnectEvent, DisconnectEvent, EnvelopeEvent, RoomUserSeqEvent,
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

# ⚡ Optimallaşdırma sabitləri
MAX_CONCURRENT_WS = 5       # eyni anda max WebSocket
LINKS_CONCURRENCY = 1       # link resolve — 1 paralel
LINKS_DELAY = 1.0           # hər link arasında fasilə (saniyə)
CLEANUP_INTERVAL = 10       # hər 10 dövrədə təmizləmə
LIVE_TTL_HOURS = 24         # sent_lives TTL


# ============================================================
# HEALTH SERVER
# ============================================================

class HealthHandler(BaseHTTPRequestHandler):

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"OK")

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()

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
    envelope_max_wait: int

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
            max_lives=max(1, min(
                MAX_SUPPORTED_LIVES,
                get_int("MAX_LIVES", MAX_SUPPORTED_LIVES),
            )),
            # ⏱ 60 saniyə (30 əvəzinə) — daha az yük
            check_interval=max(30, get_int("CHECK_INTERVAL", 60)),
            database_path=os.getenv("DATABASE_PATH", "tiktok_sandig.db"),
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
        await self.connection.executescript("""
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
        """)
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
            count = await self._write("""
                INSERT INTO accounts(username, added_at) VALUES (?, ?)
                ON CONFLICT(username) DO UPDATE SET is_active=1
                WHERE accounts.is_active=0
            """, (username, utc_now()))
            if count:
                added += 1
            else:
                skipped += 1
        return added, skipped

    async def remove_account(self, username):
        return await self._write(
            "UPDATE accounts SET is_active=0, is_live=0 "
            "WHERE username=? AND is_active=1", (username,)) > 0

    async def bulk_remove_all(self):
        return await self._write(
            "UPDATE accounts SET is_active=0, is_live=0 WHERE is_active=1")

    async def list_accounts(self):
        return await self._read(
            "SELECT * FROM accounts WHERE is_active=1 ORDER BY username")

    async def set_live(self, username, live):
        await self._write(
            "UPDATE accounts SET is_live=?, last_checked=? WHERE username=?",
            (int(live), utc_now(), username))

    async def bulk_add_rooms(self, room_ids):
        added = skipped = 0
        for rid in room_ids:
            count = await self._write("""
                INSERT INTO rooms(room_id, added_at) VALUES (?, ?)
                ON CONFLICT(room_id) DO UPDATE SET is_active=1
                WHERE rooms.is_active=0
            """, (rid, utc_now()))
            if count:
                added += 1
            else:
                skipped += 1
        return added, skipped

    async def list_rooms(self):
        return await self._read(
            "SELECT * FROM rooms WHERE is_active=1 ORDER BY added_at DESC")

    async def remove_room(self, rid):
        return await self._write(
            "UPDATE rooms SET is_active=0 WHERE room_id=? AND is_active=1",
            (rid,)) > 0

    async def update_room_username(self, rid, username):
        await self._write(
            "UPDATE rooms SET username=?, last_checked=? WHERE room_id=?",
            (username, utc_now(), rid))

    async def update_room_viewers(self, rid, viewers):
        await self._write(
            "UPDATE rooms SET last_viewers=?, last_checked=? WHERE room_id=?",
            (viewers, utc_now(), rid))

    async def claim_live(self, username, rid):
        return await self._write(
            "INSERT OR IGNORE INTO sent_lives VALUES (?, ?, ?)",
            (username, str(rid), utc_now())) > 0

    async def cleanup_old_lives(self, ttl_hours=LIVE_TTL_HOURS):
        cutoff = datetime.now(timezone.utc).timestamp() - (ttl_hours * 3600)
        cutoff_str = datetime.fromtimestamp(cutoff, timezone.utc).isoformat()
        return await self._write(
            "DELETE FROM sent_lives WHERE sent_at < ?", (cutoff_str,))

    async def claim_envelope(self, envelope_id, username, diamonds, people):
        return await self._write(
            "INSERT OR IGNORE INTO sent_envelopes VALUES (?, ?, ?, ?, ?)",
            (envelope_id, username, diamonds, people, utc_now())) > 0

    async def mark_not_sent(self, envelope_id):
        await self._write(
            "DELETE FROM sent_envelopes WHERE envelope_id=?", (envelope_id,))

    async def add_log(self, level, message):
        await self._write(
            "INSERT INTO system_logs(level, message, timestamp) "
            "VALUES (?, ?, ?)", (level, message[:2000], utc_now()))

    async def stats(self):
        async def count(sql):
            return (await self._read(sql))[0][0]

        return {
            "accounts": await count(
                "SELECT COUNT(*) FROM accounts WHERE is_active=1"),
            "live": await count(
                "SELECT COUNT(*) FROM accounts "
                "WHERE is_active=1 AND is_live=1"),
            "sent": await count("SELECT COUNT(*) FROM sent_envelopes"),
            "errors": await count(
                "SELECT COUNT(*) FROM system_logs "
                "WHERE level IN ('ERROR','WARNING')"),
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


async def links_to_usernames(text):
    """TikTok linklerini username ile evez edir — 1 paralel, 1s fasilə."""
    sem = asyncio.Semaphore(LINKS_CONCURRENCY)

    async def convert(item, client):
        if "tiktok.com" not in item:
            return item
        url = item if item.startswith("http") else f"https://{item}"
        match = re.search(r"tiktok\.com/@([A-Za-z0-9._]+)", url)
        if not match:
            try:
                async with sem:
                    await asyncio.sleep(LINKS_DELAY)
                    response = await client.get(url)
                match = re.search(
                    r"tiktok\.com/@([A-Za-z0-9._]+)", str(response.url))
            except Exception as exc:
                log.warning("Link acilmadi %s: %s", url, exc)
        if match:
            return match.group(1)
        room = re.search(r"/live/(\d{10,25})", url)
        if room:
            async with sem:
                await asyncio.sleep(LINKS_DELAY)
                username, _ = await resolve_room_to_username(
                    room.group(1), os.getenv("TIKTOK_SESSION_ID", ""))
            return username or item
        return item

    async with httpx.AsyncClient(
        timeout=15, follow_redirects=True,
        headers={"User-Agent": "Mozilla/5.0"},
    ) as client:
        items = await asyncio.gather(
            *(convert(i, client) for i in text.split()))
    return " ".join(items)


async def resolve_room_to_username(rid, session_id):
    # 1-ci usul: webcast room info
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            response = await client.get(
                "https://webcast.tiktok.com/webcast/room/info/",
                params={"aid": "1988", "room_id": rid},
                headers={"User-Agent": "Mozilla/5.0"},
            )
        data = response.json().get("data") or {}
        owner = data.get("owner") or {}
        if owner.get("display_id"):
            return owner["display_id"], int(data.get("user_count") or 0)
        log.warning(
            "Room %s: username yoxdur, HTTP %s: %s",
            rid, response.status_code, response.text[:200])
    except Exception as exc:
        log.warning("Room info xetasi %s: %s", rid, exc)
    return await resolve_room_old(rid, session_id)


async def resolve_room_old(rid, session_id):
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://www.tiktok.com/",
        "Accept": "application/json",
    }
    if session_id:
        headers["Cookie"] = f"sessionid={session_id}"
    try:
        async with httpx.AsyncClient(
            timeout=15, follow_redirects=True
        ) as client:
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
# LIVE MANAGER (DONMAYAN)
# ============================================================

class LiveManager:

    def __init__(self, config, database):
        self.config = config
        self.database = database
        self.bot = None
        self.running = False
        self.scan_task = None
        self.monitor_tasks = {}
        # ⚡ Eyni anda max MAX_CONCURRENT_WS
        self.effective_limit = min(config.max_lives, MAX_CONCURRENT_WS)
        self.round_robin_offset = 0
        self.user_viewers = {}
        self.user_room_ids = {}
        self.pending = {}
        # ⚡ WebSocket semaphore
        self.connection_sem = asyncio.Semaphore(MAX_CONCURRENT_WS)
        self.loop_count = 0

    async def start_scan(self):
        if self.running:
            return False, "Izleme artiq aktivdir."
        self.running = True
        self.scan_task = asyncio.create_task(self.scan_loop())
        await persist_log(self.database, logging.INFO,
                          f"Scan basladi, limit={self.effective_limit}")
        return True, f"Izleme basladi. Limit: {self.effective_limit}"

    async def stop_monitors(self, usernames):
        tasks = [t for t, u in self.pending.items() if u in usernames]
        for task in tasks:
            task.cancel()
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
        await self.stop_monitors(
            list(set(self.monitor_tasks) | set(self.pending.values())))
        for row in await self.database.list_accounts():
            await self.database.set_live(row["username"], False)
        await persist_log(self.database, logging.INFO, "Scan dayandirildi")

    async def scan_loop(self):
        while self.running:
            try:
                self.loop_count += 1
                # Hər CLEANUP_INTERVAL dövrədə köhnə qeydləri sil
                if self.loop_count % CLEANUP_INTERVAL == 0:
                    try:
                        deleted = await self.database.cleanup_old_lives()
                        if deleted:
                            log.info("sent_lives temizlendi: %s", deleted)
                    except Exception as exc:
                        log.warning("Cleanup xetasi: %s", exc)

                # Bitmiş task-ları təmizlə
                for name in list(self.monitor_tasks):
                    if self.monitor_tasks[name].done():
                        self.monitor_tasks.pop(name)

                rows = await self.database.list_accounts()
                usernames = [row["username"] for row in rows]

                if not usernames:
                    await asyncio.sleep(self.config.check_interval)
                    continue

                # ⚡ Yalnız boş slotları doldur
                free_slots = self.effective_limit - len(self.monitor_tasks)
                if free_slots > 0:
                    start = self.round_robin_offset % len(usernames)
                    ordered = usernames[start:] + usernames[:start]
                    for username in ordered:
                        if len(self.monitor_tasks) >= self.effective_limit:
                            break
                        if username in self.monitor_tasks:
                            continue
                        self.monitor_tasks[username] = asyncio.create_task(
                            self.monitor_account(username))
                        self.round_robin_offset = (
                            usernames.index(username) + 1) % len(usernames)
                        free_slots -= 1
                        if free_slots <= 0:
                            break
            except Exception as exc:
                log.exception("Scan xetasi: %s", exc)
            await asyncio.sleep(self.config.check_interval)

    async def monitor_account(self, username):
        # ⚡ Semaphore — eyni anda max MAX_CONCURRENT_WS
        async with self.connection_sem:
            client = TikTokLiveClient(unique_id=username)

            if self.config.session_id:
                try:
                    client.web.set_session(
                        self.config.session_id, self.config.target_idc)
                except Exception as exc:
                    log.warning("Session set xetasi: %s", exc)

            @client.on(ConnectEvent)
            async def on_connect(event):
                room_id = getattr(event, "room_id", None) or client.room_id
                await self.database.set_live(username, True)
                await persist_log(
                    self.database, logging.INFO, f"@{username} LIVE qosuldu")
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
                    self.database, logging.INFO, f"@{username} LIVE baglandi")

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
                            self.database, logging.WARNING,
                            f"@{username} signature rate limit: {exc}")
                        await asyncio.sleep(30)
                    except ConnectionClosedError:
                        await asyncio.sleep(10 * (attempt + 1))
                    except Exception as exc:
                        await persist_log(
                            self.database, logging.ERROR,
                            f"@{username} LIVE xetasi: {exc}")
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
        lines = [f"TT-ID: @{username}", "🔴 LIVE başladı"]
        viewers = self.user_viewers.get(username, 0)
        if viewers:
            lines.append(f"👀 İzleyici: {viewers}")
        lines.append(f"🔗 Link: https://tiktok.com/share/live/{room_id}")
        try:
            await self.bot.send_message(
                chat_id=self.chat_id(),
                text="\n".join(lines),
                disable_web_page_preview=True)
        except Exception as exc:
            await persist_log(
                self.database, logging.ERROR, f"LIVE mesaj xetasi: {exc}")

    async def handle_envelope(self, username, event):
        try:
            info = getattr(event, "envelope_info", None)
            if info is None:
                await persist_log(
                    self.database, logging.WARNING,
                    f"@{username}: envelope_info tapilmadi")
                return

            raw_id = getattr(info, "envelope_id", None)
            diamonds = int(getattr(info, "diamond_count", 0) or 0)
            people = int(getattr(info, "people_count", 0) or 0)
            unpack_at = getattr(info, "unpack_at", None)

            if not raw_id or diamonds <= 0 or people <= 0:
                log.warning("BOS SANDIQ @%s", username)
                return

            unlock = None
            try:
                value = float(unpack_at or 0)
                if value > 100_000_000_000:
                    value /= 1000
                if value > 0:
                    unlock = value if value > 1_000_000_000 \
                        else time.time() + value
            except (TypeError, ValueError):
                pass
            if unlock is not None and unlock <= time.time():
                return

            envelope_id = f"{username}:{raw_id}"
            if self.bot is None:
                return
            if not await self.database.claim_envelope(
                envelope_id, username, diamonds, people
            ):
                return

            task = asyncio.create_task(self.send_envelope(
                envelope_id, username, diamonds, people, unlock))
            self.pending[task] = username
            task.add_done_callback(lambda t: self.pending.pop(t, None))
        except Exception as exc:
            await persist_log(
                self.database, logging.ERROR,
                f"Envelope handler @{username}: {exc}")

    async def send_envelope(
        self, envelope_id, username, diamonds, people, unlock
    ):
        sent = False
        try:
            if unlock is not None:
                delay = max(
                    0, unlock - time.time() - self.config.envelope_max_wait)
                if delay > 0:
                    await asyncio.sleep(delay)
            remaining = None if unlock is None else unlock - time.time()
            await self.bot.send_message(
                chat_id=self.chat_id(),
                text=self.format_envelope_message(
                    username, diamonds, people, remaining),
                disable_web_page_preview=True)
            sent = True
            await persist_log(
                self.database, logging.INFO,
                f"@{username} sandiq gonderildi")
        except Exception as exc:
            await persist_log(
                self.database, logging.ERROR,
                f"Sandiq Telegram xetasi: {exc}")
        finally:
            if not sent:
                await self.database.mark_not_sent(envelope_id)

    def format_envelope_message(
        self, username, diamonds, people, remaining=None
    ):
        viewers = self.user_viewers.get(username, 0)
        room_id = self.user_room_ids.get(username)
        link = (
            f"https://tiktok.com/share/live/{room_id}" if room_id
            else f"https://tiktok.com/@{username}/live")
        if remaining is None:
            time_str = "—"
        else:
            minutes, seconds = divmod(int(max(0, remaining)), 60)
            time_str = f"{minutes} dəq {seconds:02d} san"
        return "\n".join([
            f"TT-ID: @{username}",
            f"🎁 Box: {diamonds}/{people}",
            f"⚖️ Ratio: {diamonds / people:.1f} xu",
            f"🎯 Şans: %{int(people * 100 / diamonds)}",
            f"👀 İzleyici: {viewers or '—'}",
            f"⏳ Vaxt: {time_str}",
            f"🔗 Link: {link}",
        ])


# ============================================================
# TELEGRAM ADMIN
# ============================================================

def is_admin(update: Update, config):
    return (
        update.effective_user is not None
        and update.effective_user.id == config.admin_id)


def admin_only(func):
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        if not is_admin(update, context.application.bot_data["config"]):
            return await update.message.reply_text("Icaze yoxdur.")
        return await func(update, context)
    return wrapper


async def cmd_start(update, context):
    if not is_admin(update, context.application.bot_data["config"]):
        return await update.message.reply_text("TikTok Sandiq Botu aktivdir.")
    await update.message.reply_text(
        "🎁 TIKTOK SANDIQ BOTU\n\n"
        "/addlive username1 username2\n/addroom room_id\n/rooms\n"
        "/removeroom room_id\n/removelive username\n/bulkdelete\n"
        "/lives\n/stats\n/startscan\n/stopscan\n/id")


async def cmd_id(update, context):
    await update.message.reply_text(f"Chat ID: {update.effective_chat.id}")


@admin_only
async def cmd_addlive(update, context):
    if not context.args:
        context.user_data["awaiting_bulk"] = True
        return await update.message.reply_text("Username siyahisini gonder.")
    usernames, bad = parse_usernames(
        await links_to_usernames(" ".join(context.args)))
    await do_bulk_add(update, context.application.bot_data["db"],
                      usernames, bad)


async def do_bulk_add(update, db, usernames, bad):
    if not usernames:
        return await update.message.reply_text("Duzgun username tapilmadi.")
    added, skipped = await db.bulk_add_accounts(usernames[:MAX_BULK_ADD])
    await update.message.reply_text(
        "Toplu elave tamamlandi\n\n"
        f"Elave olunan: {added}\nArtiq movcud: {skipped}\n"
        f"Yanlis format: {len(bad)}")


@admin_only
async def cmd_addroom(update, context):
    if not context.args:
        context.user_data["awaiting_rooms"] = True
        return await update.message.reply_text(
            "Room ID ve ya TikTok LIVE linklerini gonder.")
    await do_bulk_rooms(
        update, context, ROOM_ID_RE.findall(" ".join(context.args)))


async def do_bulk_rooms(update, context, ids):
    config = context.application.bot_data["config"]
    db = context.application.bot_data["db"]
    ids = list(dict.fromkeys(ids))[:MAX_BULK_ADD]
    if not ids:
        return await update.message.reply_text("Duzgun room ID tapilmadi.")

    added, skipped = await db.bulk_add_rooms(ids)
    semaphore = asyncio.Semaphore(LINKS_CONCURRENCY)

    async def resolve_one(rid):
        async with semaphore:
            await asyncio.sleep(LINKS_DELAY)
            username, viewers = await resolve_room_to_username(
                rid, config.session_id)
        try:
            username = clean_username(username or "")
        except ValueError:
            return False
        await db.update_room_username(rid, username)
        await db.bulk_add_accounts([username])
        if viewers:
            await db.update_room_viewers(rid, viewers)
        return True

    results = await asyncio.gather(*(resolve_one(rid) for rid in ids))
    await update.message.reply_text(
        "Room elave tamamlandi\n\n"
        f"Yeni room: {added}\nKecilen: {skipped}\n"
        f"Username tapildi: {sum(results)}\n"
        f"Tapilmadi: {len(results) - sum(results)}")


async def handle_bulk_text(update, context):
    if not is_admin(update, context.application.bot_data["config"]):
        return
    text = update.message.text or ""
    if context.user_data.pop("awaiting_rooms", False):
        return await do_bulk_rooms(update, context, ROOM_ID_RE.findall(text))
    if context.user_data.pop("awaiting_bulk", False):
        usernames, bad = parse_usernames(await links_to_usernames(text))
        return await do_bulk_add(
            update, context.application.bot_data["db"], usernames, bad)


@admin_only
async def cmd_rooms(update, context):
    rows = await context.application.bot_data["db"].list_rooms()
    if not rows:
        return await update.message.reply_text("Room siyahisi bosdur.")
    lines = [f"Room siyahisi: {len(rows)}"]
    lines += [
        f"{r['room_id']} -> @{r['username'] or '?'} "
        f"(izleyici: {r['last_viewers'] or 0})" for r in rows[:50]]
    await update.message.reply_text("\n".join(lines))


@admin_only
async def cmd_removeroom(update, context):
    if not context.args:
        return await update.message.reply_text(
            "Istifade: /removeroom room_id")
    db = context.application.bot_data["db"]
    removed = 0
    for rid in ROOM_ID_RE.findall(" ".join(context.args)):
        removed += await db.remove_room(rid)
    await update.message.reply_text(f"{removed} room silindi.")


@admin_only
async def cmd_removelive(update, context):
    if not context.args:
        return await update.message.reply_text(
            "Istifade: /removelive username")
    db = context.application.bot_data["db"]
    manager = context.application.bot_data["manager"]
    usernames, _ = parse_usernames(" ".join(context.args))
    removed = 0
    for username in usernames:
        removed += await db.remove_account(username)
    await manager.stop_monitors(usernames)
    await update.message.reply_text(f"{removed} hesab silindi.")


@admin_only
async def cmd_bulkdelete(update, context):
    manager = context.application.bot_data["manager"]
    count = await context.application.bot_data["db"].bulk_remove_all()
    await manager.stop_monitors(list(manager.monitor_tasks))
    await update.message.reply_text(f"{count} hesab silindi.")


@admin_only
async def cmd_lives(update, context):
    rows = await context.application.bot_data["db"].list_accounts()
    if not rows:
        return await update.message.reply_text("Siyahi bosdur.")
    lines = [f"Izlenen hesablar: {len(rows)}"]
    lines += [
        f"[{'LIVE' if r['is_live'] else 'OFF'}] @{r['username']}"
        for r in rows[:90]]
    await update.message.reply_text("\n".join(lines))


@admin_only
async def cmd_stats(update, context):
    stats = await context.application.bot_data["db"].stats()
    await update.message.reply_text(
        "📊 STATISTIKA\n\n"
        f"Hesablar: {stats['accounts']}\nCanli: {stats['live']}\n"
        f"Gonderilen sandiq: {stats['sent']}\n"
        f"Xeta / Warning: {stats['errors']}")


@admin_only
async def cmd_startscan(update, context):
    _, message = await context.application.bot_data["manager"].start_scan()
    await update.message.reply_text(message)


@admin_only
async def cmd_stopscan(update, context):
    await context.application.bot_data["manager"].stop_scan()
    await update.message.reply_text("Scan dayandirildi.")


# ============================================================
# MAIN
# ============================================================

async def run_worker():
    start_health_server()
    config = Config.from_env()
    db = Database(config.database_path)
    await db.initialize()
    manager = LiveManager(config, db)

    app = Application.builder().token(config.bot_token).build()
    app.bot_data.update(config=config, db=db, manager=manager)
    manager.bot = app.bot

    commands = {
        "start": cmd_start, "id": cmd_id, "addlive": cmd_addlive,
        "addroom": cmd_addroom, "rooms": cmd_rooms,
        "removeroom": cmd_removeroom, "removelive": cmd_removelive,
        "bulkdelete": cmd_bulkdelete, "lives": cmd_lives,
        "stats": cmd_stats, "startscan": cmd_startscan,
        "stopscan": cmd_stopscan,
    }
    for name, handler in commands.items():
        app.add_handler(CommandHandler(name, handler))
    app.add_handler(MessageHandler(
        filters.TEXT & ~filters.COMMAND, handle_bulk_text))

    await app.initialize()
    await app.start()
    await app.updater.start_polling()
    log.info("TikTok Sandiq Botu basladi")
    await manager.start_scan()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, RuntimeError):
            pass

    try:
        await stop_event.wait()
    finally:
        await manager.stop_scan()
        await app.updater.stop()
        await app.stop()
        await app.shutdown()
        await db.close()


def main():
    try:
        asyncio.run(run_worker())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
