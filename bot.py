"""TikTok LIVE treasure-box Telegram worker (Render Free 7/24 + Bulk Add)."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Callable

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
from TikTokLive.events import ConnectEvent, DisconnectEvent, EnvelopeEvent
from websockets.exceptions import ConnectionClosedError

LOG_FORMAT = "[%(asctime)s] [%(levelname)s] [%(name)s] %(message)s"
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format=LOG_FORMAT)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("tiktok-sandig")

USERNAME_RE = re.compile(r"^[A-Za-z0-9._]{1,64}$")
MAX_SUPPORTED_LIVES = 25
MAX_BULK_ADD = 100
MAX_RECONNECT_ATTEMPTS = 5


# ============================================================
# 🌐 HEALTH SERVER (Render free tier 5 dəq timeout qarşısı)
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

    def _req(self) -> aiosqlite.Connection:
        if self.connection is None:
            raise RuntimeError("Database not initialized")
        return self.connection

    async def add_account(self, username: str) -> bool:
        async with self.lock:
            conn = self._req()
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

    async def bulk_add_accounts(self, usernames: list[str]) -> tuple[int, int]:
        """Returns (added, skipped)."""
        added = 0
        skipped = 0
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
            cursor = await conn.execute(
                "UPDATE accounts SET is_active=0, is_live=0 WHERE is_active=1"
            )
            await conn.commit()
            return cursor.rowcount

    async def list_accounts(self) -> list[aiosqlite.Row]:
        async with self.lock:
            conn = self._req()
            cursor = await conn.execute(
                "SELECT * FROM accounts WHERE is_active=1 ORDER BY username"
            )
            return await cursor.fetchall()

    async def set_live(self, username: str, is_live: bool) -> None:
        async with self.lock:
            conn = self._req()
            await conn.execute(
                "UPDATE accounts SET is_live=?, last_checked=? WHERE username=?",
                (int(is_live), utc_now(), username),
            )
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


def clean_username(raw: str) -> str:
    u = raw.strip().lstrip("@").lower()
    if not USERNAME_RE.fullmatch(u):
        raise ValueError(f"Yanlış username: {raw}")
    return u


def parse_usernames(text: str) -> tuple[list[str], list[str]]:
    """Sətir, boşluq, vergül ilə ayrılmış username-ləri təmizləyir."""
    tokens = re.split(r"[\s,;]+", text.strip())
    good: list[str] = []
    bad: list[str] = []
    seen: set[str] = set()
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


# ============================================================
# LiveManager
# ============================================================
class EulerStreamLimitResolver:
    def __init__(self, config: Config, database: Database) -> None:
        self.config = config
        self.database = database

    @staticmethod
    def _find_limits(payload: Any, path: tuple[str, ...] = ()) -> list[int]:
        found: list[int] = []
        if isinstance(payload, dict):
            for k, v in payload.items():
                cp = path + (str(k).lower(),)
                joined = " ".join(cp)
                if isinstance(v, (int, float)) and not isinstance(v, bool):
                    if ("connection" in joined or "concurrent" in joined or "websocket" in joined) and (
                        "limit" in joined or "max" in joined or "allowed" in joined
                    ):
                        if int(v) > 0:
                            found.append(int(v))
                found.extend(EulerStreamLimitResolver._find_limits(v, cp))
        elif isinstance(payload, list):
            for i, v in enumerate(payload):
                found.extend(EulerStreamLimitResolver._find_limits(v, path + (str(i),)))
        return found

    async def resolve(self) -> int | None:
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                h = {"x-api-key": self.config.euler_api_key}
                r1 = await client.get("https://api.eulerstream.com/accounts/me", headers=h)
                r2 = await client.get("https://api.eulerstream.com/accounts/me/rate_limits", headers=h)
        except httpx.HTTPError as exc:
            await persist_log(self.database, logging.ERROR, f"EulerStream sorğusu uğursuz: {type(exc).__name__}")
            return None
        if r1.status_code in (401, 403) or r2.status_code in (401, 403):
            await persist_log(self.database, logging.ERROR, "EulerStream API açarı etibarsız")
            return None
        if r1.status_code != 200 or r2.status_code != 200:
            await persist_log(self.database, logging.ERROR, f"EulerStream HTTP {r1.status_code}/{r2.status_code}")
            return None
        try:
            limits = self._find_limits(r1.json()) + self._find_limits(r2.json())
        except ValueError:
            await persist_log(self.database, logging.ERROR, "EulerStream cavabı JSON deyil")
            return None
        if not limits:
            await persist_log(self.database, logging.ERROR, "Limit tapılmadı, scan dayandırıldı")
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
            return False, "EulerStream limiti yoxlanmadı."
        self.effective_limit = min(self.config.max_lives, provider_limit)
        if self.effective_limit < 1:
            return False, "Limit 0-dır."
        self.running = True
        self.scan_task = asyncio.create_task(self._scan_loop(), name="scan-loop")
        await persist_log(self.database, logging.INFO, f"Scan başladı, limit={self.effective_limit}")
        return True, f"İzləmə başladı (limit: {self.effective_limit})."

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
        await persist_log(self.database, logging.INFO, "Scan dayandırıldı")

    async def stop_account(self, username: str) -> None:
        t = self.monitor_tasks.pop(username, None)
        if t:
            t.cancel()
            await asyncio.gather(t, return_exceptions=True)
        await self.database.set_live(username, False)

    async def _scan_loop(self) -> None:
        while self.running:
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
            await asyncio.sleep(self.config.check_interval)

    async def _monitor_account(self, username: str) -> None:
        client = TikTokLiveClient(unique_id=username)

        @client.on(ConnectEvent)
        async def on_connect(event: ConnectEvent) -> None:
            await self.database.set_live(username, True)
            await persist_log(self.database, logging.INFO, f"@{username} canlıya qoşuldu")

        @client.on(DisconnectEvent)
        async def on_disconnect(_: DisconnectEvent) -> None:
            await self.database.set_live(username, False)
            await persist_log(self.database, logging.WARNING, f"@{username} bağlantı kəsildi")

        @client.on(EnvelopeEvent)
        async def on_envelope(event: EnvelopeEvent) -> None:
            await self._handle_envelope(username, event)

        for attempt in range(MAX_RECONNECT_ATTEMPTS):
            try:
                await client.connect()
                return
            except UserOfflineError:
                await self.database.set_live(username, False)
                return
            except SignatureRateLimitError as exc:
                await persist_log(self.database, logging.WARNING, f"@{username} rate limit: {exc}")
                await asyncio.sleep(30)
            except ConnectionClosedError:
                await asyncio.sleep(10 * (attempt + 1))
            except Exception as exc:
                await persist_log(self.database, logging.ERROR, f"@{username} xəta: {exc}")
                await asyncio.sleep(10)

    async def _handle_envelope(self, username: str, event: EnvelopeEvent) -> None:
        info = getattr(event, "envelope", None) or getattr(event, "info", None) or event
        raw_id = getattr(info, "envelope_id", None) or getattr(info, "id", None)
        if not raw_id:
            raw_id = f"{username}-{int(time.time())}"
        envelope_id = f"{username}:{raw_id}"
        diamonds = getattr(info, "diamond_count", None)
        people = getattr(info, "people_count", None)
        ok = await self.database.claim_envelope(envelope_id, username, diamonds, people)
        if not ok:
            return
        text = self._format_notification(username, info)
        if self.bot is None:
            return
        chat_id = self.config.group_id if self.config.group_id else self.config.admin_id
        try:
            await self.bot.send_message(chat_id=chat_id, text=text)
            await persist_log(self.database, logging.INFO, f"@{username} sandıq göndərildi")
        except Exception as exc:
            await self.database.mark_not_sent(envelope_id)
            await persist_log(self.database, logging.ERROR, f"Mesaj göndərilmədi: {exc}")

    @staticmethod
    def _format_notification(username: str, info: Any) -> str:
        lines = ["🎁 YENİ TIKTOK SANDIĞI!", ""]
        d = getattr(info, "diamond_count", None)
        p = getattr(info, "people_count", None)
        if d:
            lines.append(f"🪙 Jeton: {d}")
        if p:
            lines.append(f"👥 Nəfər: {p}")
        lines.append("")
        lines.append(f"📡 Canlı: @{username}")
        return "\n".join(lines)


# ============================================================
# Telegram Handlers
# ============================================================
def is_admin(update: Update, config: Config) -> bool:
    return update.effective_user is not None and update.effective_user.id == config.admin_id


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(
        "🎁 TikTok Sandıq Botu\n\n"
        "Admin əmrləri:\n"
        "/addlive user1 user2 - bir neçə user əlavə et\n"
        "/addlive — sətir-sətir siyahı (maks 100)\n"
        "/removelive user\n"
        "/bulkdelete — hamısını sil\n"
        "/lives — siyahı\n"
        "/stats — statistika\n"
        "/startscan /stopscan\n"
        "/id — çat ID"
    )


async def cmd_id(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(f"Çat ID: `{update.effective_chat.id}`", parse_mode="Markdown")


async def cmd_addlive(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return await update.message.reply_text("⛔ İcazə yoxdur.")
    db: Database = context.application.bot_data["db"]

    if not context.args:
        await update.message.reply_text(
            "İstifadə:\n"
            "• `/addlive user1 user2 user3` — bir sətirdə\n"
            "• `/addlive @user1, @user2` — vergüllə\n"
            "• Və ya `/addlive` yazıb, növbəti mesajda **sətir-sətir** siyahı göndərin (maks 100).",
            parse_mode="Markdown",
        )
        context.user_data["awaiting_bulk"] = True
        return

    usernames, bad = parse_usernames(" ".join(context.args))
    await _do_bulk_add(update, context, db, usernames, bad)


async def handle_bulk_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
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
        return await update.message.reply_text("Heç bir düzgün username tapılmadı.")
    if len(usernames) > MAX_BULK_ADD:
        usernames = usernames[:MAX_BULK_ADD]
    added, skipped = await db.bulk_add_accounts(usernames)
    msg = (
        f"✅ Toplu əlavə tamamlandı\n"
        f"➕ Əlavə olunan: {added}\n"
        f"⏭️ Artıq mövcud / keçilən: {skipped}\n"
        f"📊 Ümumi cəhd: {len(usernames)}"
    )
    if bad:
        msg += f"\n❌ Yanlış format: {len(bad)} ({', '.join(bad[:5])}{'...' if len(bad) > 5 else ''})"
    await update.message.reply_text(msg)


async def cmd_removelive(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    if not context.args:
        return await update.message.reply_text("İstifadə: /removelive username")
    usernames, _ = parse_usernames(" ".join(context.args))
    removed = 0
    for u in usernames:
        if await db.remove_account(u):
            removed += 1
    await update.message.reply_text(f"🗑 {removed} hesab silindi.")


async def cmd_bulkdelete(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    n = await db.bulk_remove_all()
    await update.message.reply_text(f"🗑 {n} hesab silindi.")


async def cmd_lives(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    rows = await db.list_accounts()
    if not rows:
        return await update.message.reply_text("📭 Siyahı boşdur.")
    lines = [f"📋 İzlənən hesablar ({len(rows)}):"]
    for r in rows:
        icon = "🔴" if r["is_live"] else "⚪"
        lines.append(f"{icon} @{r['username']}")
    text = "\n".join(lines[:100])
    if len(lines) > 100:
        text += f"\n... və daha {len(lines) - 100}"
    await update.message.reply_text(text)


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    db: Database = context.application.bot_data["db"]
    s = await db.stats()
    await update.message.reply_text(
        f"📊 Statistika\n\n"
        f"👥 Hesablar: {s['accounts']}\n"
        f"🔴 Canlı: {s['live']}\n"
        f"🎁 Göndərilən sandıq: {s['sent']}\n"
        f"⚠️ Xəta/warning: {s['errors']}"
    )


async def cmd_startscan(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    manager: LiveManager = context.application.bot_data["manager"]
    ok, msg = await manager.start_scan()
    await update.message.reply_text(("✅ " if ok else "❌ ") + msg)


async def cmd_stopscan(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    config: Config = context.application.bot_data["config"]
    if not is_admin(update, config):
        return
    manager: LiveManager = context.application.bot_data["manager"]
    await manager.stop_scan()
    await update.message.reply_text("🛑 Scan dayandırıldı.")


# ============================================================
# Main
# ============================================================
async def run_worker() -> None:
    start_health_server()  # 🚀 Render 5 dəq timeout qarşısı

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

    log.info("TikTok Sandıq Botu başladı")

    # Avtomatik scan başlat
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
