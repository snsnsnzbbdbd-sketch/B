
import os
import re
import json
import time
import asyncio
import logging
import sqlite3
from contextlib import closing
from typing import Any

import httpx
from telegram import Update
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
)
from TikTokLive import TikTokLiveClient
from TikTokLive.events import EnvelopeEvent

# ================== AYARLAR ==================

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
ADMIN_ID = int(os.getenv("ADMIN_ID", "0"))
GROUP_ID = int(os.getenv("GROUP_ID", "0"))

EULER_API_KEY = (
    os.getenv("EULER_API_KEY", "")
    or os.getenv("SIGN_API_KEY", "")
)

MAX_LIVES = min(100, max(1, int(os.getenv("MAX_LIVES", "100"))))
DISCOVERY_INTERVAL = max(
    30, int(os.getenv("DISCOVERY_INTERVAL", "90"))
)
DATABASE_PATH = os.getenv("DATABASE_PATH", "sandig_bot.db")
PORT = int(os.getenv("PORT", "8080"))

# TikTok LIVE siyahısı üçün sorğu sayı
DISCOVERY_COUNT = 30

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("sandig-bot")

# ================== DATABASE ==================

def db():
    return sqlite3.connect(DATABASE_PATH)


def init_db():
    with closing(db()) as con:
        con.execute("""
            CREATE TABLE IF NOT EXISTS rooms (
                username TEXT PRIMARY KEY,
                added_at INTEGER
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS sent (
                envelope_id TEXT PRIMARY KEY,
                sent_at INTEGER
            )
        """)
        con.commit()


def add_room(username: str):
    username = username.lower().replace("@", "").strip()
    if not username:
        return False

    with closing(db()) as con:
        con.execute(
            "INSERT OR IGNORE INTO rooms VALUES (?, ?)",
            (username, int(time.time())),
        )
        con.commit()
    return True


def remove_room(username: str):
    username = username.lower().replace("@", "").strip()
    with closing(db()) as con:
        cur = con.execute(
            "DELETE FROM rooms WHERE username = ?", (username,)
        )
        con.commit()
        return cur.rowcount > 0


def get_rooms():
    with closing(db()) as con:
        rows = con.execute(
            "SELECT username FROM rooms ORDER BY added_at"
        ).fetchall()
    return [r[0] for r in rows]


def was_sent(envelope_id: str) -> bool:
    with closing(db()) as con:
        row = con.execute(
            "SELECT 1 FROM sent WHERE envelope_id = ?",
            (envelope_id,),
        ).fetchone()
        return row is not None


def mark_sent(envelope_id: str):
    with closing(db()) as con:
        con.execute(
            "INSERT OR IGNORE INTO sent VALUES (?, ?)",
            (envelope_id, int(time.time())),
        )
        con.commit()


# ================== ÜMUMİ FUNKSİYALAR ==================

def is_admin(update: Update) -> bool:
    return bool(
        update.effective_user
        and update.effective_user.id == ADMIN_ID
    )


def clean_username(value: str) -> str:
    value = value.strip().replace("@", "")
    value = value.split("?")[0].strip("/")
    return value.lower()


def read_field(obj: Any, names: list[str], default=None):
    for name in names:
        if isinstance(obj, dict):
            value = obj.get(name)
        else:
            value = getattr(obj, name, None)

        if value is not None:
            return value

    return default


def get_envelope_id(event: Any) -> str:
    value = read_field(
        event,
        ["envelope_id", "envelopeId", "id", "msg_id", "message_id"],
    )

    if value:
        return str(value)

    # Bəzi event versiyalarında ID fərqli strukturda ola bilər.
    raw = read_field(event, ["data", "envelope", "payload"], {})
    value = read_field(
        raw,
        ["envelope_id", "envelopeId", "id", "msg_id"],
    )

    if value:
        return str(value)

    return ""


def get_room_id(event: Any) -> str:
    value = read_field(
        event,
        ["room_id", "roomId", "live_room_id"],
    )

    if value:
        return str(value)

    return ""


# ================== TELEGRAM BİLDİRİŞİ ==================

telegram_app = None


async def send_box_notification(username: str, envelope_id: str):
    if not telegram_app or not GROUP_ID:
        log.warning("GROUP_ID və ya Telegram botu təyin edilməyib.")
        return

    link = f"https://www.tiktok.com/@{username}/live"

    message = (
        "🎁 <b>TİKTOK SANDIQ AŞKARLANDI!</b>\n\n"
        f"👤 İstifadəçi: @{username}\n"
        f"🔗 <a href='{link}'>CANLIYA DAXİL OL</a>\n\n"
        "⚡ Sandıq hadisəsi aşkar edildi."
    )

    try:
        await telegram_app.bot.send_message(
            chat_id=GROUP_ID,
            text=message,
            parse_mode="HTML",
            disable_web_page_preview=True,
        )
        log.info("Sandıq bildirişi göndərildi: @%s", username)
    except Exception:
        log.exception("Telegram bildirişi göndərilmədi.")


# ================== TIKTOK LIVE MONİTORU ==================

active_clients = {}
client_tasks = {}
monitor_lock = asyncio.Lock()


async def monitor_live(username: str):
    username = clean_username(username)

    while True:
        client = None

        try:
            log.info("LIVE bağlantısı yaradılır: @%s", username)

            client = TikTokLiveClient(unique_id=username)

            if EULER_API_KEY:
                try:
                    from TikTokLive.client.web.web_settings import WebDefaults
                    WebDefaults.tiktok_sign_api_key = EULER_API_KEY
                except Exception:
                    log.warning(
                        "EulerStream açarı bu TikTokLive versiyasında "
                        "təyin edilə bilmədi."
                    )

            async def on_envelope(event):
                try:
                    envelope_id = get_envelope_id(event)

                    if not envelope_id:
                        log.info(
                            "@%s: sandıq event-i gəldi, "
                            "amma ID tapılmadı.",
                            username,
                        )
                        return

                    if was_sent(envelope_id):
                        return

                    mark_sent(envelope_id)

                    await send_box_notification(
                        username,
                        envelope_id,
                    )

                except Exception:
                    log.exception(
                        "Sandıq event-i emal edilərkən xəta: @%s",
                        username,
                    )

            client.on(EnvelopeEvent)(on_envelope)

            active_clients[username] = client

            # TikTokLive bağlantısı
            await client.connect()

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            log.warning(
                "@%s bağlantı xətası: %s",
                username,
                str(exc)[:250],
            )

        finally:
            active_clients.pop(username, None)

            if client:
                try:
                    await client.disconnect()
                except Exception:
                    pass

        await asyncio.sleep(15)


# ================== LIVE İDARƏETMƏSİ ==================

async def start_monitor(username: str):
    username = clean_username(username)

    if not username:
        return False

    async with monitor_lock:
        if username in client_tasks:
            return False

        if len(client_tasks) >= MAX_LIVES:
            log.warning("LIVE limiti doludur: %s", MAX_LIVES)
            return False

        task = asyncio.create_task(monitor_live(username))
        client_tasks[username] = task
        return True


async def stop_monitor(username: str):
    username = clean_username(username)

    async with monitor_lock:
        task = client_tasks.pop(username, None)

        if task:
            task.cancel()
            return True

    return False


async def start_all_rooms():
    for username in get_rooms():
        if len(client_tasks) >= MAX_LIVES:
            break

        await start_monitor(username)
        await asyncio.sleep(0.2)


async def stop_all_rooms():
    usernames = list(client_tasks.keys())

    for username in usernames:
        await stop_monitor(username)


# ================== TIKTOK LIVE AXTARIŞI ==================

async def discover_live_streams():
    """
    TikTok-un açıq LIVE siyahısından yayımları götürür.
    Bu mənbə bütün ölkələrdəki bütün LIVE-ları göstərməyə
    zəmanət vermir. TikTok endpoint-i dəyişə bilər.
    """

    url = "https://www.tiktok.com/api/live/list/"

    params = {
        "aid": "1988",
        "count": str(DISCOVERY_COUNT),
        "sourceType": "54",
        " WebIdLastTime": str(int(time.time())),
    }

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Linux; Android 14) "
            "AppleWebKit/537.36 Chrome/120.0.0.0 Mobile Safari/537.36"
        ),
        "Referer": "https://www.tiktok.com/",
    }

    found = []

    try:
        async with httpx.AsyncClient(
            timeout=20,
            headers=headers,
            follow_redirects=True,
        ) as http:
            response = await http.get(url, params=params)
            response.raise_for_status()
            data = response.json()

        def walk(obj):
            if isinstance(obj, dict):
                user = obj.get("user") or obj.get("owner")
                if isinstance(user, dict):
                    name = (
                        user.get("uniqueId")
                        or user.get("unique_id")
                        or user.get("nickname")
                    )
                    if name:
                        found.append(clean_username(str(name)))

                for value in obj.values():
                    walk(value)

            elif isinstance(obj, list):
                for item in obj:
                    walk(item)

        walk(data)

    except Exception as exc:
        log.warning("LIVE axtarış xətası: %s", str(exc)[:250])

    # Təkrarları sil
    return list(dict.fromkeys(
        name for name in found
        if name and re.fullmatch(r"[a-zA-Z0-9._]{2,30}", name)
    ))


async def discovery_loop():
    while True:
        try:
            usernames = await discover_live_streams()

            if usernames:
                log.info(
                    "Axtarışda %s LIVE tapıldı.",
                    len(usernames),
                )

            for username in usernames:
                if len(client_tasks) >= MAX_LIVES:
                    break

                if username not in client_tasks:
                    add_room(username)
                    await start_monitor(username)
                    await asyncio.sleep(0.3)

        except Exception:
            log.exception("Discovery dövründə xəta.")

        await asyncio.sleep(DISCOVERY_INTERVAL)


# ================== TELEGRAM KOMANDALARI ==================

async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🎁 TikTok Sandıq Monitor Botu aktivdir.\n\n"
        "Bot sandıq hadisəsi aşkar edilən LIVE-ları qrupa göndərir."
    )


async def id_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        f"Telegram ID: {update.effective_user.id}\n"
        f"Qrup ID: {update.effective_chat.id}"
    )


async def addlive_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return

    if not context.args:
        await update.message.reply_text(
            "İstifadə: /addlive username"
        )
        return

    username = clean_username(context.args[0])
    add_room(username)

    started = await start_monitor(username)

    if started:
        await update.message.reply_text(
            f"✅ @{username} monitorinqə əlavə edildi."
        )
    else:
        await update.message.reply_text(
            f"ℹ️ @{username} artıq izlənir və ya LIVE limiti doludur."
        )


async def removelive_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    if not is_admin(update):
        return

    if not context.args:
        await update.message.reply_text(
            "İstifadə: /removelive username"
        )
        return

    username = clean_username(context.args[0])
    remove_room(username)
    await stop_monitor(username)

    await update.message.reply_text(
        f"🗑 @{username} siyahıdan silindi."
    )


async def rooms_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return

    rooms = get_rooms()

    if not rooms:
        await update.message.reply_text("İzləmə siyahısı boşdur.")
        return

    message = "📋 <b>İzləmə siyahısı</b>\n\n"
    message += "\n".join(
        f"{i}. @{name}" for i, name in enumerate(rooms, 1)
    )

    await update.message.reply_text(
        message,
        parse_mode="HTML",
    )


async def lives_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return

    await update.message.reply_text(
        f"📡 Aktiv monitor tapşırıqları: {len(client_tasks)}\n"
        f"🔌 Aktiv client obyektləri: {len(active_clients)}\n"
        f"🎯 Maksimum limit: {MAX_LIVES}"
    )


async def stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return

    await update.message.reply_text(
        "📊 BOT STATİSTİKASI\n\n"
        f"📋 Siyahıdakı LIVE: {len(get_rooms())}\n"
        f"🔌 Monitor tapşırıqları: {len(client_tasks)}\n"
        f"🎯 Maksimum bağlantı limiti: {MAX_LIVES}\n"
        f"⏱ Axtarış intervalı: {DISCOVERY_INTERVAL} saniyə"
    )


async def startscan_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    if not is_admin(update):
        return

    await start_all_rooms()
    await update.message.reply_text("✅ Monitorinq başladıldı.")


async def stopscan_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    if not is_admin(update):
        return

    await stop_all_rooms()
    await update.message.reply_text("⛔ Monitorinq dayandırıldı.")


async def discover_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
):
    if not is_admin(update):
        return

    await update.message.reply_text("🔎 TikTok LIVE axtarılır...")

    names = await discover_live_streams()

    if not names:
        await update.message.reply_text(
            "Hazırda LIVE siyahısı alınmadı. "
            "TikTok mənbəsi cavab verməmiş ola bilər."
        )
        return

    await update.message.reply_text(
        f"🔎 {len(names)} LIVE hesabı tapıldı.\n"
        "Mövcud bağlantı limiti daxilində izləməyə əlavə edilir."
    )

    for username in names:
        if len(client_tasks) >= MAX_LIVES:
            break

        add_room(username)
        await start_monitor(username)
        await asyncio.sleep(0.3)


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        await update.message.reply_text("Bot sandıq bildirişləri göndərir.")
        return

    await update.message.reply_text(
        "🛠 <b>ADMIN KOMANDALARI</b>\n\n"
        "/addlive username — LIVE əlavə et\n"
        "/removelive username — LIVE sil\n"
        "/rooms — siyahıya bax\n"
        "/lives — bağlantı vəziyyəti\n"
        "/stats — statistika\n"
        "/discover — LIVE axtar\n"
        "/startscan — monitorinq başlat\n"
        "/stopscan — monitorinqi dayandır\n"
        "/id — Telegram ID-ləri",
        parse_mode="HTML",
    )


# ================== SERVER / RENDER ==================

async def health_server():
    from http.server import BaseHTTPRequestHandler, HTTPServer
    import threading

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"Sandig bot is running")

        def log_message(self, *args):
            return

    server = HTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(
        target=server.serve_forever,
        daemon=True,
    ).start()


# ================== BOT START ==================

async def post_init(application: Application):
    global telegram_app
    telegram_app = application

    await health_server()

    # Əvvəlcədən əlavə edilmiş hesabları başlat
    await start_all_rooms()

    # Avtomatik LIVE axtarışı
    application.create_task(discovery_loop())

    log.info("Bot işə düşdü.")


def main():
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN environment variable yoxdur.")

    if not ADMIN_ID:
        raise RuntimeError("ADMIN_ID environment variable yoxdur.")

    init_db()

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .build()
    )

    app.add_handler(CommandHandler("start", start_command))
    app.add_handler(CommandHandler("id", id_command))
    app.add_handler(CommandHandler("addlive", addlive_command))
    app.add_handler(CommandHandler("removelive", removelive_command))
    app.add_handler(CommandHandler("rooms", rooms_command))
    app.add_handler(CommandHandler("lives", lives_command))
    app.add_handler(CommandHandler("stats", stats_command))
    app.add_handler(CommandHandler("startscan", startscan_command))
    app.add_handler(CommandHandler("stopscan", stopscan_command))
    app.add_handler(CommandHandler("discover", discover_command))
    app.add_handler(CommandHandler("help", help_command))

    app.run_polling(
        drop_pending_updates=True,
        allowed_updates=Update.ALL_TYPES,
    )


if __name__ == "__main__":
    main()
