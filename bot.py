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
# LOGGING / SABİTLƏR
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

# ⚡ OPTİMAL AYARLAR
MAX_CONCURRENT_WS = 10
LINKS_CONCURRENCY = 2
LINKS_DELAY = 0.5
CLEANUP_INTERVAL = 10
LIVE_TTL_HOURS = 24
DISCOVERY_INTERVAL = 5
DISCOVERY_COUNT = 30


# ============================================================
# 📌 SEED_ROOMS — BÜTÜN LİNKLƏR BURADA (SİLİNMƏZ!)
# ============================================================
SEED_ROOMS = [
    # --- Əvvəlki linklər ---
    "7725761500354595585", "7725735069368847156", "7725745879214345012",
    "7725741692951415573", "7725744415121197827", "7725704583942687506",
    "7725740893948349190", "7725542778495863573", "7725734232433232658",
    "7725704376043555605", "7725740895521229576", "7725697956741188353",
    "7725758337643580199", "7725745950832921396", "7725666497251199745",
    "7725733311213079297", "7725744276407159559", "7725740373808565044",
    "7725686244901948166", "7725730469979638549", "7725716202849700626",
    "7725718528195709702", "7725761579865721633", "7725749714913594145",
    "7725735185161030407", "7725730215002917639", "7725753675326573364",
    "7725737391822736129", "7725741389056576262", "7725732173348653825",
    "7725699938079886132", "7725704127199709972", "7725738248303168263",
    "7725756965724523265", "7725724803642592021", "7725717844075973377",
    "7725747489391037205", "7725739922824661780", "7725742726800755508",
    "7725712781756238614", "7725735799148317473", "7725728436475448070",
    "7725631027464506145", "7725760490474949383", "7725756039848741650",
    "7725765025243220754", "7725747610774670132", "7725714561109854978",
    "7725745907915983637", "7725742266727336726", "7725738621768911634",
    "7725719379173837574", "7725731157349894913", "7725747158799977217",
    "7725747894904802055", "7725734589091760914", "7725732888767580949",
    "7725730648857611028", "7725721297786833685", "7725753236837370630",
    "7725743079076121350", "7725738302821272340", "7725687205313940230",
    "7725737117946743560", "7725743924018826004", "7725680122875104052",
    "7725757069973785362", "7725717625325505288", "7725733026868628230",
    "7725723901988293415", "7725762829403310855", "7725748935708461831",
    "7725734888959429377", "7725753612924553990", "7725733399901506326",
    "7725746132676119304", "7725746133296761608", "7725707388124859143",
    "7725745852442708737", "7725734912762530581", "7725763118927776545",
    "7725711237603986194", "7725751853736659764", "7725720397178243846",
    "7725711290333432596", "7725745610590472961", "7725755042887715605",
    "7725735585461127954", "7725730096727902977", "7725745092903865106",
    "7725764628319439617", "7725747252228033300", "7725721913968986887",
    "7725749622128265985", "7725667217441934098", "7725764505946393351",
    "7725710259461524276", "7725747967885363975", "7725744686555499285",
    "7725742443043228468", "7725748788882590465", "7725717633915570945",
    "7725745352448264966", "7725699234221067026", "7725758514455776052",
    "7725741079803546376", "7725758275790932754", "7725745627681934132",
    "7725718344841841411", "7725763683602975496", "7725743103415520018",
    "7725767496441613076", "7725759936386386740", "7725745331065555718",
    "7725713751252536084", "7725737595632306964", "7725761294665976582",
    "7725753306472909589", "7725724052694534919", "7725732958488873748",
    "7725755417876007681", "7725738862765230849", "7725737587473697588",
    "7725730561003621126", "7725730330321095445", "7725754036447726358",
    "7725730536399899393", "7725763482888555285", "7725735432558218014",
    "7725736884441287431", "7725722842759318324", "7725747120612051730",
    "7725719024596044545", "7725760509290679058", "7725758440329136904",
    "7725730449959521044", "7725731514574523156", "7725761249535462165",
    "7725724093446277909", "7725761022371302196", "7725753685188037377",
    "7725718412869077767", "7725767993262656263", "7725752976047901479",
    "7725766940106754824", "7725737507438725909", "7725722102925495058",
    "7725752952983997190", "7725770156902812438", "7725738498187954965",
    "7725754634154101556", "7725738293174586120", "7725747926110128904",
    "7725737717966932788", "7725748274745494293", "7725767060484246324",
    "7725772643806219029", "7725717443905145601", "7725741594317425428",
    "7725746437027613479", "7725692259210971905", "7725748907087858450",
    "7725752078328597255", "7725757101124930326", "7725748870579456775",
    "7725752275209128705", "7725762419594840853", "7725717059669199636",
    "7725747956234226450", "7725757117600156422", "7725738314459925249",
    "7725732460696947476", "7725753561652742933", "7725764147526896436",
    "7725715112773962497", "7725753007850081031", "7725719960437279496",
    "7725761285559700245", "7725753441011845896", "7725760059335330566",
    "7725759224881351444", "7725738674612177685", "7725717535683644180",
    "7725758611133156129", "7725731185028025108", "7725763800128834337",
    "7725719872377752342", "7725763608050682676", "7725736221007317768",
    "7725756392397015829", "7725675411081857798", "7725738214677515014",
    "7725761885873933076", "7725765579089136392", "7725749389981108998",
    # --- Yeni əlavə olunan linklər ---
    "7725752773303700276", "7725782235051887412", "7725736217907563271",
    "7725737868144036609", "7725751832932256530", "7725756659083037479",
    "7725758122853763860", "7725653395582749462", "7725769380297968404",
    "7725757766158387974", "7725766045877013254", "7725566761990474535",
    "7725723840181619476", "7725708114204347156", "7725777556460342022",
    "7725751927157377812", "7725724875167664916", "7725685180320729863",
    "7725764628155779847", "7725755768946854663", "7725767023023704833",
    "7725742334834559751", "7725773694903012097", "7725774808289381126",
    "7725749392732441345", "7725748310300085000", "7725774515749292818",
    "7725761551008877332", "7725763538786044680", "7725767094108818184",
    "7725761048736713478", "7725764052340722450", "7725772169493515041",
    "7725757435654179636", "7725691405661768455", "7725773915510901526",
    "7725740176546269970", "7725704960826559238", "7725737575969639176",
    "7725766499276819201", "7725778057042201396", "7725773335795108641",
    "7725757786381880097", "7725766485280361217", "7725749319995771668",
    "7725769159225527041", "7725776562561338133", "7725772718779452182",
    "7725769017079696146", "7725750424926784308", "7725778150902221574",
    "7725744573544270599", "7725754045188541217", "7725737202465983238",
    "7725762568072989462", "7725732843355245330", "7725768536186686260",
    "7725775059092097812", "7725766896187869958", "7725746187509009172",
    "7725767391761779495", "7725726744925227783", "7725780365575064341",
    "7725744154281593601", "7725768623138114310", "7725681968658221830",
    "7725723000569383719", "7725724264887995154", "7725751087088716550",
    "7725701318019058453", "7725735316799114006", "7725776550076271381",
    "7725742501516774152", "7725771584094489365", "7725771644393310997",
    "7725735410382605078", "7725763039022123794", "7725739717572053780",
    "7725764798771759893", "7725762967614868225", "7725776685362170630",
    "7725747145894415112", "7725756030382050068", "7725756348931132178",
    "7725758404799318792", "7725749935479589652", "7725742589365947142",
    "7725709361456220936", "7725771512410163974", "7725502736459893535",
    "7725771957685865237", "7725736964506389266", "7725740856702946056",
    "7725761179527727911", "7725702257001499412", "7725773500770781972",
    "7725729366965029633", "7725758628972284678", "7725775021398231829",
    "7725692905516190471", "7725768729615649544", "7725723657800125191",
    "7725707186269178676", "7725738146293385990", "7725750527262329652",
    "7725466608680848149", "7725746183712410374", "7725747657154546454",
    "7725763097466178310", "7725758725961173761", "7725689227047947009",
    "7725739180139973428", "7725759557582064391", "7725722848433687302",
    "7725723123236686593", "7725728946611833601", "7725744386843888436",
    "7725764355103099670", "7725709501122464530", "7725777499561675538",
    "7725728056794565428", "7725756799604837153", "7725735044488235809",
    "7725774107911916309", "7725774581092469511", "7725742664804600577",
    "7725728586287631110",
    # --- Ən son gələn yeni linklər ---
    "7725735525545478913", "7725774549526039348", "7725768458172009234",
    "7725775261519743765", "7725750961612753716", "7725761506552662791",
    "7725769766980340481", "7725755636994116358", "7725755155463768833",
    "7725778625261488904", "7725731894851128085", "7725746153031437077",
    "7725762513136306945", "7725776723345722120", "7725755650210499361",
    "7725760320555305780", "7725763373313280820", "7725764513840253697",
    "7725756326546049812", "7725770744677796616", "7725733039099120392",
    "7725775600043969301", "7725736645110893364", "7725764858742098708",
    "7725739179943299858", "7725760418484456198", "7725762246076730132",
    "7725773754358024966", "7725763074573077266", "7725758506628254486",
    "7725759791909358388", "7725659502028032776", "7725749770026928917",
    "7725723827887442695",
    # --- Jasmin birleşdirilmiş yeni linklər ---
    "7725768503336389396", "7725778282892888854", "7725795206843075367",
    "7725775285630716724", "7725773745465723654", "7725788968352008981",
    "7725774397142780693", "7725768988177058612", "7725755416478599958",
    "7725741372736736018", "7725773465000741653", "7725792619183934209",
    "7725776686797294388", "7725776057471355669", "7725769375122213639",
    "7725783749753015092", "7725761136720644884", "7725781516374133537",
    "7725787932728281863", "7725754608194358068", "7725745061333764872",
    "7725722679148546824", "7725766562539752213", "7725766914916223745",
    "7725777653428423432", "7725776218033130241", "7725745918935108372",
    "7725759665736420148", "7725778653782657812", "7725783770075810567",
    "7725786877109865217", "7725794221676038930", "7725774894037846804",
    "7725762820223388417", "7725753541515692839", "7725588606844193537",
    "7725787037789457204", "7725775921906551558", "7725781426733386504",
    "7725787517627501320", "7725792403151702836", "7725787353855445778",
    "7725788600256318229", "7725729690815613697", "7725769498292275974",
    "7725789598836411156", "7725768661516552981", "7725746300540537618",
    "7725733792229198599", "7725783254925839156", "7725782580229982996",
    "7725791131572701985", "7725765933901433618", "7725788066477345556",
    "7725767933124938514", "7725785942933408513", "7725794299606256423",
    "7725792118350564116", "7725771597151210262", "7725786711401204488",
]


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
    discovery_enabled: bool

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
            check_interval=max(60, get_int("CHECK_INTERVAL", 300)),
            database_path=os.getenv("DATABASE_PATH", "tiktok_sandig.db"),
            envelope_max_wait=max(1, get_int("ENVELOPE_MAX_WAIT", 90)),
            discovery_enabled=os.getenv("DISCOVERY_ENABLED", "1") == "1",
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
# AVTOMATİK LIVE FEED KƏŞFİ (RƏSMİ DEYİL)
# ============================================================

async def discover_live_streams(session_id):
    """
    TikTok-un LIVE feed-indən canlı yayımları tapır.
    Rəsmi olmayan endpoint — TikTok dəyişəndə pozula bilər.
    """
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0 Safari/537.36"
        ),
        "Referer": "https://www.tiktok.com/live",
        "Accept": "application/json",
    }
    if session_id:
        headers["Cookie"] = f"sessionid={session_id}"

    try:
        async with httpx.AsyncClient(timeout=15, follow_redirects=True) as client:
            response = await client.get(
                "https://www.tiktok.com/api/live/list/",
                params={
                    "aid": "1988",
                    "count": str(DISCOVERY_COUNT),
                    "cursor": "0",
                },
                headers=headers,
            )

        if response.status_code != 200:
            log.warning("Live feed HTTP %s", response.status_code)
            return []

        data = response.json()
        live_list = data.get("data", {}).get("liveList", [])

        results = []
        for item in live_list:
            room = item.get("room", {}) or {}
            owner = item.get("owner", {}) or {}
            room_id = room.get("id") or item.get("roomId")
            username = (
                owner.get("uniqueId")
                or owner.get("unique_id")
                or owner.get("nickname")
            )
            viewers = room.get("userCount") or room.get("user_count") or 0
            if room_id and username:
                results.append((str(room_id), username, int(viewers)))

        return results

    except Exception as exc:
        log.warning("Live feed xetasi: %s", exc)
        return []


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
        self.effective_limit = min(config.max_lives, MAX_CONCURRENT_WS)
        self.round_robin_offset = 0
        self.user_viewers = {}
        self.user_room_ids = {}
        self.pending = {}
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

    async def discover_and_add(self):
        """Avtomatik LIVE feed kəşfi — yeni canlıları DB-yə əlavə edir."""
        if not self.config.discovery_enabled:
            return
        try:
            discovered = await discover_live_streams(self.config.session_id)
            if not discovered:
                return
            added_accounts = 0
            for room_id, username, viewers in discovered:
                try:
                    username = clean_username(username)
                except ValueError:
                    continue
                await self.database.bulk_add_rooms([room_id])
                await self.database.update_room_username(room_id, username)
                if viewers:
                    await self.database.update_room_viewers(room_id, viewers)
                a, _ = await self.database.bulk_add_accounts([username])
                added_accounts += a
            log.info("Avtomatik kesf: %s canli, %s yeni hesab",
                     len(discovered), added_accounts)
        except Exception as exc:
            log.warning("Kesf xetasi: %s", exc)

    async def scan_loop(self):
        while self.running:
            try:
                self.loop_count += 1

                if (self.config.discovery_enabled
                        and self.loop_count % DISCOVERY_INTERVAL == 0):
                    await self.discover_and_add()

                if self.loop_count % CLEANUP_INTERVAL == 0:
                    try:
                        deleted = await self.database.cleanup_old_lives()
                        if deleted:
                            log.info("sent_lives temizlendi: %s", deleted)
                    except Exception as exc:
                        log.warning("Cleanup xetasi: %s", exc)

                for name in list(self.monitor_tasks):
                    if self.monitor_tasks[name].done():
                        self.monitor_tasks.pop(name)

                rows = await self.database.list_accounts()
                usernames = [row["username"] for row in rows]
                if not usernames:
                    await asyncio.sleep(self.config.check_interval)
                    continue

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
                return
            raw_id = getattr(info, "envelope_id", None)
            diamonds = int(getattr(info, "diamond_count", 0) or 0)
            people = int(getattr(info, "people_count", 0) or 0)
            unpack_at = getattr(info, "unpack_at", None)
            if not raw_id or diamonds <= 0 or people <= 0:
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
        "/lives\n/stats\n/startscan\n/stopscan\n/discover\n/id")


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


@admin_only
async def cmd_discover(update, context):
    """Əl ilə avtomatik kəşfi tetiklə."""
    manager = context.application.bot_data["manager"]
    await manager.discover_and_add()
    await update.message.reply_text("Kesf tamamlandi.")


# ============================================================
# MAIN
# ============================================================

async def seed_rooms_on_start(db, config):
    if not SEED_ROOMS:
        return
    log.info(f"SEED: {len(SEED_ROOMS)} link avtomatik emal olunur...")
    added, skipped = await db.bulk_add_rooms(SEED_ROOMS)
    log.info(f"SEED rooms: yeni={added}, kecelen={skipped}")

    semaphore = asyncio.Semaphore(LINKS_CONCURRENCY)
    resolved = 0
    failed = 0

    async def resolve_one(rid):
        nonlocal resolved, failed
        async with semaphore:
            await asyncio.sleep(LINKS_DELAY)
            username, viewers = await resolve_room_to_username(
                rid, config.session_id)
        try:
            username = clean_username(username or "")
        except ValueError:
            failed += 1
            return
        await db.update_room_username(rid, username)
        await db.bulk_add_accounts([username])
        if viewers:
            await db.update_room_viewers(rid, viewers)
        resolved += 1

    await asyncio.gather(*(resolve_one(rid) for rid in SEED_ROOMS))
    log.info(f"SEED tamam: username tapildi={resolved}, tapilmadi={failed}")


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
        "stopscan": cmd_stopscan, "discover": cmd_discover,
    }
    for name, handler in commands.items():
        app.add_handler(CommandHandler(name, handler))
    app.add_handler(MessageHandler(
        filters.TEXT & ~filters.COMMAND, handle_bulk_text))

    await app.initialize()
    await app.start()
    await app.updater.start_polling()
    log.info("TikTok Sandiq Botu basladi")

    asyncio.create_task(seed_rooms_on_start(db, config))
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
