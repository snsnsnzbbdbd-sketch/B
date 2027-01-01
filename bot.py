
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
from TikTokLive.client.errors import (
    SignatureRateLimitError,
    UserOfflineError,
)
from TikTokLive.client.web.web_signer import WebDefaults
from TikTokLive.events import (
    ConnectEvent,
    DisconnectEvent,
    EnvelopeEvent,
    RoomUserSeqEvent,
)
from websockets.exceptions import ConnectionClosedError


# ============================================================
# LOGGING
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

    server = HTTPServer(
        ("0.0.0.0", port),
        HealthHandler
    )

    threading.Thread(
        target=server.serve_forever,
        daemon=True
    ).start()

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

    @classmethod
    def from_env(cls):

        token = os.getenv("BOT_TOKEN", "").strip()

        if not token:
            raise RuntimeError("BOT_TOKEN yoxdur")

        api_key = (
            os.getenv("EULER_API_KEY")
            or os.getenv("SIGN_API_KEY")
            or ""
        ).strip()

        if not api_key:
            raise RuntimeError("EULER_API_KEY yoxdur")

        os.environ.setdefault("SIGN_API_KEY", api_key)
        WebDefaults.tiktok_sign_api_key = api_key

        session = os.getenv(
            "TIKTOK_SESSION_ID", ""
        ).strip()

        target = os.getenv(
            "TIKTOK_TARGET_IDC", "useast1a"
        ).strip()

        if session:
            os.environ.setdefault(
                "WHITELIST_AUTHENTICATED_SESSION_ID_HOST",
                "api.eulerstream.com"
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
                min(
                    MAX_SUPPORTED_LIVES,
                    get_int("MAX_LIVES", MAX_SUPPORTED_LIVES)
                )
            ),
            check_interval=max(
                15,
                get_int("CHECK_INTERVAL", 60)
            ),
            database_path=os.getenv(
                "DATABASE_PATH",
                "tiktok_sandig.db"
            )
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

        self.path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        self.connection = await aiosqlite.connect(
            self.path
        )

        self.connection.row_factory = aiosqlite.Row

        await self.connection.execute(
            "PRAGMA journal_mode=WAL"
        )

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

    async def bulk_add_accounts(self, usernames):

        added = skipped = 0

        async with self.lock:

            for username in usernames:

                cur = await self.conn().execute("""
                INSERT INTO accounts(username, added_at)
                VALUES (?, ?)
                ON CONFLICT(username)
                DO UPDATE SET is_active=1
                WHERE accounts.is_active=0
                """, (username, utc_now()))

                if cur.rowcount:
                    added += 1
                else:
                    skipped += 1

            await self.conn().commit()

        return added, skipped

    async def remove_account(self, username):

        async with self.lock:

            cur = await self.conn().execute("""
            UPDATE accounts
            SET is_active=0, is_live=0
            WHERE username=? AND is_active=1
            """, (username,))

            await self.conn().commit()

            return cur.rowcount > 0

    async def bulk_remove_all(self):

        async with self.lock:

            cur = await self.conn().execute("""
            UPDATE accounts
            SET is_active=0, is_live=0
            WHERE is_active=1
            """)

            await self.conn().commit()

            return cur.rowcount

    async def list_accounts(self):

        async with self.lock:

            cur = await self.conn().execute("""
            SELECT * FROM accounts
            WHERE is_active=1
            ORDER BY username
            """)

            return await cur.fetchall()

    async def set_live(self, username, live):

        async with self.lock:

            await self.conn().execute("""
            UPDATE accounts
            SET is_live=?, last_checked=?
            WHERE username=?
            """, (int(live), utc_now(), username))

            await self.conn().commit()

    async def bulk_add_rooms(self, room_ids):

        added = skipped = 0

        async with self.lock:

            for rid in room_ids:

                cur = await self.conn().execute("""
                INSERT INTO rooms(room_id, added_at)
                VALUES (?, ?)
                ON CONFLICT(room_id)
                DO UPDATE SET is_active=1
                WHERE rooms.is_active=0
                """, (rid, utc_now()))

                if cur.rowcount:
                    added += 1
                else:
                    skipped += 1

            await self.conn().commit()

        return added, skipped

    async def list_rooms(self):

        async with self.lock:

            cur = await self.conn().execute("""
            SELECT * FROM rooms
            WHERE is_active=1
            ORDER BY added_at DESC
            """)

            return await cur.fetchall()

    async def remove_room(self, rid):

        async with self.lock:

            cur = await self.conn().execute("""
            UPDATE rooms SET is_active=0
            WHERE room_id=? AND is_active=1
            """, (rid,))

            await self.conn().commit()

            return cur.rowcount > 0

    async def update_room_username(self, rid, username):

        async with self.lock:

            await self.conn().execute("""
            UPDATE rooms SET username=?, last_checked=?
            WHERE room_id=?
            """, (username, utc_now(), rid))

            await self.conn().commit()

    async def update_room_viewers(self, rid, viewers):

        async with self.lock:

            await self.conn().execute("""
            UPDATE rooms SET last_viewers=?, last_checked=?
            WHERE room_id=?
            """, (viewers, utc_now(), rid))

            await self.conn().commit()

    async def claim_live(self, username, rid):

        async with self.lock:

            cur = await self.conn().execute("""
            INSERT OR IGNORE INTO sent_lives
            VALUES (?, ?, ?)
            """, (username, str(rid), utc_now()))

            await self.conn().commit()

            return cur.rowcount > 0

    async def clear_live(self, username):

        async with self.lock:

            await self.conn().execute(
                "DELETE FROM sent_lives WHERE username=?",
                (username,)
            )

            await self.conn().commit()

    async def claim_envelope(
        self,
        envelope_id,
        username,
        diamonds,
        people
    ):

        async with self.lock:

            cur = await self.conn().execute("""
            INSERT OR IGNORE INTO sent_envelopes
            VALUES (?, ?, ?, ?, ?)
            """, (
                envelope_id,
                username,
                diamonds,
                people,
                utc_now()
            ))

            await self.conn().commit()

            return cur.rowcount > 0

    async def mark_not_sent(self, envelope_id):

        async with self.lock:

            await self.conn().execute(
                "DELETE FROM sent_envelopes WHERE envelope_id=?",
                (envelope_id,)
            )

            await self.conn().commit()

    async def add_log(self, level, message):

        async with self.lock:

            await self.conn().execute("""
            INSERT INTO system_logs(level, message, timestamp)
            VALUES (?, ?, ?)
            """, (level, message[:2000], utc_now()))

            await self.conn().commit()

    async def stats(self):

        async with self.lock:

            conn = self.conn()

            a = await (
                await conn.execute(
                    "SELECT COUNT(*) c FROM accounts WHERE is_active=1"
                )
            ).fetchone()

            l = await (
                await conn.execute(
                    "SELECT COUNT(*) c FROM accounts WHERE is_active=1 AND is_live=1"
                )
            ).fetchone()

            s = await (
                await conn.execute(
                    "SELECT COUNT(*) c FROM sent_envelopes"
                )
            ).fetchone()

            e = await (
                await conn.execute(
                    "SELECT COUNT(*) c FROM system_logs WHERE level IN ('ERROR','WARNING')"
                )
            ).fetchone()

            return {
                "accounts": a["c"],
                "live": l["c"],
                "sent": s["c"],
                "errors": e["c"]
            }

    async def close(self):

        if self.connection:
            await self.connection.close()
            self.connection = None


async def persist_log(db, level, message):

    log.log(level, message)

    try:
        await db.add_log(
            logging.getLevelName(level),
            message
        )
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

    good = []
    bad = []
    seen = set()

    for item in re.split(r"[\s,;]+", text.strip()):

        if not item or item.startswith("/"):
            continue

        try:
            username = clean_username(item)

            if username not in seen:
                seen.add(username)
                good.append(username)

        except ValueError:
            bad.append(item)

    return good, bad


async def resolve_room_to_username(rid, session_id):

    url = "https://www.tiktok.com/api/live/detail/"

    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://www.tiktok.com/",
        "Accept": "application/json"
    }

    if session_id:
        headers["Cookie"] = f"sessionid={session_id}"

    try:

        async with httpx.AsyncClient(
            timeout=15,
            follow_redirects=True
        ) as client:

            response = await client.get(
                url,
                params={"roomID": rid},
                headers=headers
            )

            if response.status_code != 200:
                return None, None

            data = response.json()

            room = data.get(
                "data", {}
            ).get("roomInfo", {})

            owner = room.get("owner", {})

            username = (
                owner.get("uniqueId")
                or owner.get("unique_id")
            )

            viewers = (
                room.get("userCount")
                or room.get("user_count")
            )

            return (
                username,
                int(viewers or 0)
            )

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

        self.scan_task = asyncio.create_task(
            self.scan_loop()
        )

        await persist_log(
            self.database,
            logging.INFO,
            "Scan basladi"
        )

        return True, f"Izleme basladi. Limit: {self.effective_limit}"

    async def stop_scan(self):

        self.running = False

        if self.scan_task:

            self.scan_task.cancel()

            await asyncio.gather(
                self.scan_task,
                return_exceptions=True
            )

            self.scan_task = None

        tasks = list(self.monitor_tasks.values())

        for task in tasks:
            task.cancel()

        if tasks:
            await asyncio.gather(
                *tasks,
                return_exceptions=True
            )

        self.monitor_tasks.clear()

        for row in await self.database.list_accounts():
            await self.database.set_live(
                row["username"],
                False
            )

        await persist_log(
            self.database,
            logging.INFO,
            "Scan dayandirildi"
        )

    async def scan_loop(self):

        while self.running:

            try:

                rows = await self.database.list_accounts()

                usernames = [
                    row["username"]
                    for row in rows
                ]

                if usernames:

                    self.round_robin_offset %= len(usernames)

                    ordered = (
                        usernames[self.round_robin_offset:]
                        + usernames[:self.round_robin_offset]
                    )

                    self.round_robin_offset = (
                        self.round_robin_offset + 1
                    ) % len(usernames)

                    active = sum(
                        not task.done()
                        for task in self.monitor_tasks.values()
                    )

                    for username in ordered:

                        if active >= self.effective_limit:
                            break

                        task = self.monitor_tasks.get(username)

                        if task is None or task.done():

                            self.monitor_tasks[username] = (
                                asyncio.create_task(
                                    self.monitor_account(username)
                                )
                            )

                            active += 1

                    for username in list(self.monitor_tasks):

                        if self.monitor_tasks[username].done():
                            self.monitor_tasks.pop(username, None)

            except Exception as exc:

                log.exception("Scan xetasi: %s", exc)

            await asyncio.sleep(
                self.config.check_interval
            )

    async def monitor_account(self, username):

        client = TikTokLiveClient(
            unique_id=username
        )

        if self.config.session_id:

            try:

                client.web.set_session(
                    self.config.session_id,
                    self.config.target_idc
                )

            except Exception as exc:

                log.warning(
                    "Session set xetasi: %s",
                    exc
                )

        @client.on(ConnectEvent)
        async def on_connect(event):

            room_id = getattr(event, "room_id", None)

            await self.database.set_live(
                username,
                True
            )

            await persist_log(
                self.database,
                logging.INFO,
                f"@{username} LIVE qosuldu"
            )

            if room_id:

                self.user_room_ids[username] = room_id

                if await self.database.claim_live(
                    username,
                    str(room_id)
                ):

                    await self.send_live_notification(
                        username,
                        room_id,
                        event
                    )

        @client.on(DisconnectEvent)
        async def on_disconnect(event):

            await self.database.set_live(
                username,
                False
            )

            await self.database.clear_live(username)

            self.user_viewers.pop(username, None)
            self.user_room_ids.pop(username, None)

            await persist_log(
                self.database,
                logging.WARNING,
                f"@{username} LIVE baglandi"
            )

        # ----------------------------------------------------
        # VIEWER EVENT
        # ----------------------------------------------------

        @client.on(RoomUserSeqEvent)
        async def on_viewers(event):

            raw = (
                getattr(event, "total_user", None)
                or getattr(event, "total", None)
                or getattr(event, "user_count", None)
            )

            try:

                if raw is not None:
                    self.user_viewers[username] = int(raw)

            except (ValueError, TypeError):
                pass

        # ----------------------------------------------------
        # TREASURE BOX EVENT
        # ----------------------------------------------------

        @client.on(EnvelopeEvent)
        async def on_envelope(event):

            await self.handle_envelope(
                username,
                event
            )

        # ----------------------------------------------------
        # CONNECT / RECONNECT
        # ----------------------------------------------------

        for attempt in range(MAX_RECONNECT_ATTEMPTS):

            try:

                await client.connect()
                return

            except UserOfflineError:

                await self.database.set_live(
                    username,
                    False
                )

                await self.database.clear_live(username)

                return

            except SignatureRateLimitError as exc:

                await persist_log(
                    self.database,
                    logging.WARNING,
                    f"@{username} signature rate limit: {exc}"
                )

                await asyncio.sleep(30)

            except ConnectionClosedError:

                await asyncio.sleep(
                    10 * (attempt + 1)
                )

            except asyncio.CancelledError:
                raise

            except Exception as exc:

                await persist_log(
                    self.database,
                    logging.ERROR,
                    f"@{username} LIVE xetasi: {exc}"
                )

                await asyncio.sleep(10)

        await self.database.set_live(username, False)

    # ========================================================
    # LIVE NOTIFICATION
    # ========================================================

    async def send_live_notification(
        self,
        username,
        room_id,
        event
    ):

        if self.bot is None:
            return

        chat_id = (
            self.config.group_id
            or self.config.admin_id
        )

        text = self.format_live_message(
            username,
            room_id,
            event
        )

        try:

            await self.bot.send_message(
                chat_id=chat_id,
                text=text,
                disable_web_page_preview=True
            )

        except Exception as exc:

            await persist_log(
                self.database,
                logging.ERROR,
                f"LIVE mesaj xetasi: {exc}"
            )

    def format_live_message(
        self,
        username,
        room_id,
        event
    ):

        viewers = self.user_viewers.get(username, 0)

        self.user_room_ids[username] = room_id

        chance = self.calc_chance(viewers)

        link = (
            f"https://tiktok.com/share/live/{room_id}"
        )

        return "\n".join([
            f"TT-ID: @{username}",
            "🎁 Box: 0/0",
            f"👀 İzleyici: {viewers}",
            f"🎯 Şans: %{chance}",
            f"🔗 Link: {link}"
        ])

    @staticmethod
    def calc_chance(viewers):

        if viewers <= 15:
            return 100

        return max(
            2,
            min(100, int(1500 / viewers))
        )

    # ========================================================
    # ENVELOPE DATA EXTRACTION
    # ========================================================

    async def handle_envelope(self, username, event):

        try:

            # TikTokLive 7.x EnvelopeEvent
            info = getattr(
                event,
                "envelope_info",
                None
            )

            if info is None:

                await persist_log(
                    self.database,
                    logging.WARNING,
                    f"@{username}: envelope_info tapilmadi"
                )

                log.warning(
                    "ENVELOPE EVENT RAW: %r",
                    event
                )

                return

            raw_id = getattr(
                info,
                "envelope_id",
                None
            )

            diamonds_raw = getattr(
                info,
                "diamond_count",
                None
            )

            people_raw = getattr(
                info,
                "people_count",
                None
            )

            unpack_at = getattr(
                info,
                "unpack_at",
                None
            )

            log.info(
                "ENVELOPE DATA @%s | ID=%s | DIAMONDS=%s | PEOPLE=%s | TIME=%s",
                username,
                raw_id,
                diamonds_raw,
                people_raw,
                unpack_at
            )

            # ID olmadan saxta sandiq yaratma
            if raw_id is None:

                await persist_log(
                    self.database,
                    logging.WARNING,
                    f"@{username}: envelope_id yoxdur"
                )

                return

            envelope_id = f"{username}:{raw_id}"

            diamonds = int(diamonds_raw or 0)
            people = int(people_raw or 0)

            if diamonds < 0 or people < 0:
                return

            claimed = await self.database.claim_envelope(
                envelope_id,
                username,
                diamonds,
                people
            )

            if not claimed:
                log.info(
                    "Tekrar sandiq kecildi: %s",
                    envelope_id
                )
                return

            if self.bot is None:

                await self.database.mark_not_sent(
                    envelope_id
                )

                return

            chat_id = (
                self.config.group_id
                or self.config.admin_id
            )

            text = self.format_envelope_message(
                username,
                diamonds,
                people,
                unpack_at
            )

            try:

                await self.bot.send_message(
                    chat_id=chat_id,
                    text=text,
                    disable_web_page_preview=True
                )

                await persist_log(
                    self.database,
                    logging.INFO,
                    f"@{username} sandiq gonderildi"
                )

            except Exception as exc:

                await self.database.mark_not_sent(
                    envelope_id
                )

                await persist_log(
                    self.database,
                    logging.ERROR,
                    f"Sandiq Telegram xetasi: {exc}"
                )

        except Exception as exc:

            await persist_log(
                self.database,
                logging.ERROR,
                f"Envelope handler @{username}: {exc}"
            )

    # ========================================================
    # ENVELOPE MESSAGE
    # ========================================================

    def format_envelope_message(
        self,
        username,
        diamonds,
        people,
        unpack_at=None
    ):

        total = int(diamonds or 0)
        opened = int(people or 0)

        ratio = (
            total / opened
            if opened > 0
            else 0
        )

        chance = (
            int((opened / total) * 100)
            if total > 0
            else 0
        )

        countdown = "—"

        if unpack_at is not None:

            try:

                timestamp = float(unpack_at)

                # Millisecond timestamp
                if timestamp > 100_000_000_000:
                    timestamp /= 1000

                # Unix timestamp
                if timestamp > 1_000_000_000:

                    remaining = max(
                        0,
                        int(timestamp - time.time())
                    )

                else:
                    remaining = max(
                        0,
                        int(timestamp)
                    )

                minutes = remaining // 60
                seconds = remaining % 60

                countdown = (
                    f"{minutes} dəq {seconds:02d} san"
                )

            except (ValueError, TypeError, OverflowError):

                countdown = "—"

        viewers = self.user_viewers.get(
            username,
            0
        )

        room_id = self.user_room_ids.get(username)

        link = (
            f"https://tiktok.com/share/live/{room_id}"
            if room_id
            else f"https://tiktok.com/@{username}/live"
        )

        return "\n".join([
            f"TT-ID: @{username}",
            f"🎁 Box: {total}/{opened}",
            f"⚖️ Ratio: {ratio:.1f} xu",
            f"🎯 Şans: %{chance}",
            f"👀 İzleyici: {viewers}",
            f"⏳ Vaxt: {countdown}",
            f"🔗 Link: {link}"
        ])


# ============================================================
# TELEGRAM ADMIN
# ============================================================

def is_admin(update, config):

    return (
        update.effective_user is not None
        and update.effective_user.id == config.admin_id
    )


async def cmd_start(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return await update.message.reply_text(
            "TikTok Sandiq Botu aktivdir."
        )

    await update.message.reply_text(
        "🎁 TIKTOK SANDIQ BOTU\n\n"
        "/addlive username1 username2\n"
        "/addroom room_id\n"
        "/rooms\n"
        "/removeroom room_id\n"
        "/removelive username\n"
        "/bulkdelete\n"
        "/lives\n"
        "/stats\n"
        "/startscan\n"
        "/stopscan\n"
        "/id"
    )


async def cmd_id(update, context):

    await update.message.reply_text(
        f"Chat ID: {update.effective_chat.id}"
    )


async def cmd_addlive(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return await update.message.reply_text(
            "Icaze yoxdur."
        )

    db = context.application.bot_data["db"]

    if not context.args:

        context.user_data["awaiting_bulk"] = True

        return await update.message.reply_text(
            "Username siyahisini gonder."
        )

    usernames, bad = parse_usernames(
        " ".join(context.args)
    )

    await do_bulk_add(
        update,
        db,
        usernames,
        bad
    )


async def do_bulk_add(update, db, usernames, bad):

    if not usernames:

        return await update.message.reply_text(
            "Duzgun username tapilmadi."
        )

    usernames = usernames[:MAX_BULK_ADD]

    added, skipped = await db.bulk_add_accounts(
        usernames
    )

    await update.message.reply_text(
        "Toplu elave tamamlandi\n\n"
        f"Elave olunan: {added}\n"
        f"Artiq movcud: {skipped}\n"
        f"Yanlis format: {len(bad)}"
    )


async def cmd_addroom(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return

    if not context.args:

        context.user_data["awaiting_rooms"] = True

        return await update.message.reply_text(
            "Room ID ve ya TikTok LIVE linklerini gonder."
        )

    ids = ROOM_ID_RE.findall(
        " ".join(context.args)
    )

    await do_bulk_rooms(
        update,
        context,
        ids
    )


async def do_bulk_rooms(update, context, ids):

    config = context.application.bot_data["config"]
    db = context.application.bot_data["db"]

    ids = list(dict.fromkeys(ids))[:MAX_BULK_ADD]

    if not ids:

        return await update.message.reply_text(
            "Duzgun room ID tapilmadi."
        )

    added, skipped = await db.bulk_add_rooms(ids)

    semaphore = asyncio.Semaphore(5)

    resolved = 0
    failed = 0

    async def resolve_one(rid):

        nonlocal resolved, failed

        async with semaphore:

            username, viewers = await resolve_room_to_username(
                rid,
                config.session_id
            )

            if username:

                username = clean_username(username)

                await db.update_room_username(
                    rid,
                    username
                )

                await db.bulk_add_accounts([
                    username
                ])

                if viewers:
                    await db.update_room_viewers(
                        rid,
                        viewers
                    )

                resolved += 1

            else:
                failed += 1

    await asyncio.gather(
        *[resolve_one(rid) for rid in ids]
    )

    await update.message.reply_text(
        "Room elave tamamlandi\n\n"
        f"Yeni room: {added}\n"
        f"Kecilen: {skipped}\n"
        f"Username tapildi: {resolved}\n"
        f"Tapilmadi: {failed}"
    )


async def handle_bulk_text(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return

    if context.user_data.get("awaiting_rooms"):

        context.user_data["awaiting_rooms"] = False

        ids = ROOM_ID_RE.findall(
            update.message.text or ""
        )

        return await do_bulk_rooms(
            update,
            context,
            ids
        )

    if context.user_data.get("awaiting_bulk"):

        context.user_data["awaiting_bulk"] = False

        usernames, bad = parse_usernames(
            update.message.text or ""
        )

        return await do_bulk_add(
            update,
            context.application.bot_data["db"],
            usernames,
            bad
        )


async def cmd_rooms(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return

    rows = await context.application.bot_data[
        "db"
    ].list_rooms()

    if not rows:

        return await update.message.reply_text(
            "Room siyahisi bosdur."
        )

    lines = [f"Room siyahisi: {len(rows)}"]

    for row in rows[:70]:

        lines.append(
            f"{row['room_id']} -> "
            f"@{row['username'] or '?'} "
            f"(izleyici: {row['last_viewers'] or 0})"
        )

    await update.message.reply_text(
        "\n".join(lines)
    )


async def cmd_removeroom(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return

    if not context.args:
        return await update.message.reply_text(
            "Istifade: /removeroom room_id"
        )

    db = context.application.bot_data["db"]

    ids = ROOM_ID_RE.findall(
        " ".join(context.args)
    )

    removed = 0

    for rid in ids:

        if await db.remove_room(rid):
            removed += 1

    await update.message.reply_text(
        f"{removed} room silindi."
    )


async def cmd_removelive(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return

    if not context.args:
        return await update.message.reply_text(
            "Istifade: /removelive username"
        )

    db = context.application.bot_data["db"]

    usernames, _ = parse_usernames(
        " ".join(context.args)
    )

    removed = 0

    for username in usernames:

        if await db.remove_account(username):
            removed += 1

    await update.message.reply_text(
        f"{removed} hesab silindi."
    )


async def cmd_bulkdelete(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return

    db = context.application.bot_data["db"]

    n = await db.bulk_remove_all()

    await update.message.reply_text(
        f"{n} hesab silindi."
    )


async def cmd_lives(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return

    rows = await context.application.bot_data[
        "db"
    ].list_accounts()

    if not rows:
        return await update.message.reply_text(
            "Siyahi bosdur."
        )

    lines = [
        f"Izlenen hesablar: {len(rows)}"
    ]

    for row in rows[:90]:

        status = (
            "LIVE"
            if row["is_live"]
            else "OFF"
        )

        lines.append(
            f"[{status}] @{row['username']}"
        )

    await update.message.reply_text(
        "\n".join(lines)
    )


async def cmd_stats(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return

    stats = await context.application.bot_data[
        "db"
    ].stats()

    await update.message.reply_text(
        "📊 STATISTIKA\n\n"
        f"Hesablar: {stats['accounts']}\n"
        f"Canli: {stats['live']}\n"
        f"Gonderilen sandiq: {stats['sent']}\n"
        f"Xeta / Warning: {stats['errors']}"
    )


async def cmd_startscan(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return await update.message.reply_text(
            "Icaze yoxdur."
        )

    manager = context.application.bot_data["manager"]

    _, message = await manager.start_scan()

    await update.message.reply_text(message)


async def cmd_stopscan(update, context):

    config = context.application.bot_data["config"]

    if not is_admin(update, config):
        return await update.message.reply_text(
            "Icaze yoxdur."
        )

    manager = context.application.bot_data["manager"]

    await manager.stop_scan()

    await update.message.reply_text(
        "Scan dayandirildi."
    )


# ============================================================
# MAIN
# ============================================================

async def run_worker():

    start_health_server()

    config = Config.from_env()

    db = Database(config.database_path)

    await db.initialize()

    manager = LiveManager(
        config,
        db
    )

    app = (
        Application.builder()
        .token(config.bot_token)
        .build()
    )

    app.bot_data["config"] = config
    app.bot_data["db"] = db
    app.bot_data["manager"] = manager

    manager.bot = app.bot

    app.add_handler(
        CommandHandler("start", cmd_start)
    )

    app.add_handler(
        CommandHandler("id", cmd_id)
    )

    app.add_handler(
        CommandHandler("addlive", cmd_addlive)
    )

    app.add_handler(
        CommandHandler("addroom", cmd_addroom)
    )

    app.add_handler(
        CommandHandler("rooms", cmd_rooms)
    )

    app.add_handler(
        CommandHandler("removeroom", cmd_removeroom)
    )

    app.add_handler(
        CommandHandler("removelive", cmd_removelive)
    )

    app.add_handler(
        CommandHandler("bulkdelete", cmd_bulkdelete)
    )

    app.add_handler(
        CommandHandler("lives", cmd_lives)
    )

    app.add_handler(
        CommandHandler("stats", cmd_stats)
    )

    app.add_handler(
        CommandHandler("startscan", cmd_startscan)
    )

    app.add_handler(
        CommandHandler("stopscan", cmd_stopscan)
    )

    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND,
            handle_bulk_text
        )
    )

    await app.initialize()
    await app.start()
    await app.updater.start_polling()

    log.info("TikTok Sandiq Botu basladi")

    await manager.start_scan()

    stop_event = asyncio.Event()

    import signal

    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):

        try:
            loop.add_signal_handler(
                sig,
                stop_event.set
            )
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
