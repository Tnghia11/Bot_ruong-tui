import asyncio
import hashlib
import html
import inspect
import json
import logging
import os
import random
import re
import threading
import time
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path

import requests
from bs4 import BeautifulSoup
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, LinkPreviewOptions, Update
from telegram.error import BadRequest, RetryAfter
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    ChatMemberHandler,
    CommandHandler,
    MessageHandler,
    filters,
)
from TikTokLive import TikTokLiveClient
from TikTokLive.events import ConnectEvent, EnvelopeEvent, RoomUserSeqEvent

try:
    from curl_cffi import requests as cffi_requests
    _HAS_CFFI = True
except Exception:
    cffi_requests = None
    _HAS_CFFI = False

try:
    from TikTokLive.client.errors import TikTokLiveError, UserOfflineError
except Exception:
    class TikTokLiveError(Exception):
        pass

    class UserOfflineError(TikTokLiveError):
        pass

os.environ.setdefault("TZ", "Asia/Ho_Chi_Minh")
try:
    time.tzset()
except Exception:
    pass

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
for noisy in ("httpx", "telegram", "TikTokLive", "websockets"):
    logging.getLogger(noisy).setLevel(logging.WARNING)
log = logging.getLogger("ruongxu")


def env_int(name, default):
    try:
        return int(os.getenv(name, str(default)))
    except Exception:
        return default


def env_float(name, default):
    try:
        return float(os.getenv(name, str(default)))
    except Exception:
        return default


TOKEN = os.getenv("TELEGRAM_BOT_TOKEN") or "9069490408:AAHSA3-AOjDH2CvlLBxAVvivaRBc5QTbE1I"
ENV_CHAT = env_int("TELEGRAM_CHAT_ID", 0)
MAX_ROOMS = env_int("MAX_ROOMS", 100)
PROBE = env_float("PROBE_SECONDS", 30)
LIFETIME = env_float("ROOM_LIFETIME", 900)
DISCOVERY_INTERVAL = env_int("DISCOVERY_INTERVAL", 12)
BATCH_SECONDS = env_float("BATCH_SECONDS", 3)
TOP_PER_BATCH = env_int("TOP_PER_BATCH", 5)
MAX_VIEWERS = env_int("MAX_VIEWERS", 120)
MIN_RATIO = env_float("MIN_RATIO", 1.0)
MIN_DIAMONDS = env_int("MIN_DIAMONDS", 1)
DEFAULT_OPEN = env_int("DEFAULT_OPEN_SECONDS", 900)
COUNTDOWN_TICK = env_float("COUNTDOWN_TICK", 1.0)
URGENT_SECONDS = env_int("URGENT_SECONDS", 60)
ALERT_AT = [30, 15, 5]
FAST_VIEWER = env_int("FAST_VIEWER", 10)
FAST_DIAMONDS = env_int("FAST_DIAMONDS", 10)
RETRY_COOLDOWN = env_int("RETRY_COOLDOWN", 30)
STATE_DIR = Path(os.getenv("STATE_DIR", "data"))
STATE_FILE = STATE_DIR / "seen.json"
CHAT_FILE = STATE_DIR / "chat_id.txt"

candidates = deque()
queued = set()
active = {}
last_attempt = {}
seen_envelopes = set()
pending = []
fast_pending = []
tracked = {}
rooms = {}
room_hits = {}
_bg_tasks = set()
_lock = asyncio.Lock()
_tg_lock = asyncio.Lock()
_last_tg = 0.0
_running = True
_discovery_wake = asyncio.Event()
_chat = {"id": ENV_CHAT, "started": False}
_last_discovery_stats = {}
_logged_sources_once = False

REGIONS = [
    "", "vn", "us", "id", "ph", "th", "my", "br", "mx", "tr",
    "kr", "jp", "tw", "hk", "sg", "kh", "la", "mm", "in", "ar",
]
UA_POOL = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0 Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1",
]
IMPERSONATE_POOL = [
    "chrome124", "chrome120", "chrome116", "chrome110", "chrome101",
    "safari17_0", "safari15_5", "edge101", "firefox133",
]
_local = threading.local()
_cffi_logged = False


def spawn(coro):
    task = asyncio.create_task(coro)
    _bg_tasks.add(task)

    def _done(t):
        _bg_tasks.discard(t)
        if t.cancelled():
            return
        try:
            exc = t.exception()
        except Exception:
            exc = None
        if exc:
            log.error("bg task crashed: %r", exc)

    task.add_done_callback(_done)
    return task


def eid_key(eid):
    return hashlib.md5(eid.encode("utf-8")).hexdigest()[:16]


def get_attr(obj, *names, default=None):
    for name in names:
        if isinstance(obj, dict):
            val = obj.get(name)
        else:
            val = getattr(obj, name, None)
        if val is not None:
            return val
    return default


def event_total(event):
    for name in ("total", "total_user", "viewer_count", "viewerCount"):
        val = getattr(event, name, None)
        if val is not None:
            try:
                return int(val)
            except Exception:
                pass
    return None


def room_viewers(client):
    try:
        info = client.room_info
        if not info:
            return -1
        stats = getattr(info, "stats", None)
        if stats is None and isinstance(info, dict):
            stats = info.get("stats")
        if not stats:
            return -1
        for name in ("total_user", "totalUser", "viewer_count", "viewerCount", "total"):
            val = getattr(stats, name, None)
            if val is None and isinstance(stats, dict):
                val = stats.get(name)
            if val is not None:
                return int(val)
    except Exception:
        pass
    return -1


def load_chat_id():
    if _chat["id"]:
        return
    if CHAT_FILE.exists():
        try:
            val = int(CHAT_FILE.read_text(encoding="utf-8").strip())
            if val:
                _chat["id"] = val
                log.info("restored chat_id %s", val)
        except Exception:
            pass


def save_chat_id():
    try:
        CHAT_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = CHAT_FILE.with_suffix(".tmp")
        tmp.write_text(str(_chat["id"]), encoding="utf-8")
        os.replace(tmp, CHAT_FILE)
    except Exception:
        pass


def load_state():
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            seen_envelopes.update(data.get("seen", []))
            log.info("restored %d seen envelopes", len(seen_envelopes))
        except Exception:
            log.exception("load_state")


def save_state():
    try:
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps({"seen": list(seen_envelopes)[-5000:]}), encoding="utf-8")
        os.replace(tmp, STATE_FILE)
    except Exception:
        log.exception("save_state")


def check_token(token):
    try:
        r = requests.get(f"https://api.telegram.org/bot{token}/getMe", timeout=10)
        data = r.json()
        if not data.get("ok"):
            log.error("getMe rejected: token=...%s status=%s body=%s", token[-6:], r.status_code, r.text[:200])
            return False
        log.info("getMe ok: @%s", (data.get("result") or {}).get("username"))
        return True
    except Exception as exc:
        log.error("getMe network error token=...%s: %r", token[-6:], exc)
        return False


def resolve_token_sync():
    while True:
        if check_token(TOKEN):
            log.info("token ok ...%s", TOKEN[-6:])
            return TOKEN
        log.error("no valid telegram token, retry in 30s")
        time.sleep(30)


def _make_cffi_session():
    global _cffi_logged
    if not _HAS_CFFI:
        return None
    for imp in IMPERSONATE_POOL:
        try:
            s = cffi_requests.Session(impersonate=imp)
            if not _cffi_logged:
                _cffi_logged = True
                log.info("cffi session OK with impersonate=%s", imp)
            return s
        except Exception as exc:
            if not _cffi_logged:
                log.debug("cffi impersonate=%s failed: %r", imp, exc)
    return None


def get_session():
    session = getattr(_local, "session", None)
    if session is None:
        session = _make_cffi_session()
        if session is None:
            session = requests.Session()
        session.headers.update({
            "User-Agent": random.choice(UA_POOL),
            "Accept-Language": "en-US,en;q=0.9,vi;q=0.8",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        })
        try:
            session.get("https://www.tiktok.com/", timeout=10)
        except Exception:
            pass
        _local.session = session
    return session


def parse_names(text):
    names = set()
    for m in re.finditer(r"tiktok\.com/@([A-Za-z0-9._]{2,24})/live", text):
        names.add(m.group(1))
    for m in re.finditer(r'@([A-Za-z0-9._]{2,24})/live', text):
        names.add(m.group(1))
    for m in re.finditer(r'"uniqueId"\s*:\s*"([A-Za-z0-9._]{2,24})"', text):
        names.add(m.group(1))
    for m in re.finditer(r'"unique_id"\s*:\s*"([A-Za-z0-9._]{2,24})"', text):
        names.add(m.group(1))
    for m in re.finditer(r'href="/@([A-Za-z0-9._]{2,24})/live', text):
        names.add(m.group(1))
    for m in re.finditer(r'data-username="([A-Za-z0-9._]{2,24})"', text):
        names.add(m.group(1))
    for m in re.finditer(r'https?://www\.tiktok\.com/@([A-Za-z0-9._]{2,24})', text):
        names.add(m.group(1))
    return {n for n in names if 2 <= len(n) <= 24}


def fetch_region(region):
    session = get_session()
    url = "https://www.tiktok.com/live" + (f"?region={region}" if region else "")
    headers = {"User-Agent": random.choice(UA_POOL), "Referer": "https://www.tiktok.com/"}
    try:
        r = session.get(url, headers=headers, timeout=12)
        if r.status_code != 200:
            return set(), r.status_code
        names = parse_names(r.text)
        try:
            soup = BeautifulSoup(r.text, "html.parser")
            for script in soup.find_all("script", type="application/json"):
                if script.string:
                    names |= parse_names(script.string)
        except Exception:
            pass
        return names, r.status_code
    except Exception as exc:
        return set(), f"err:{type(exc).__name__}"


async def fetch_tiktok_tag_live():
    urls = [
        "https://www.tiktok.com/tag/livestream",
        "https://www.tiktok.com/tag/live",
        "https://www.tiktok.com/discover/live",
        "https://www.tiktok.com/live",
        "https://www.tiktok.com/explore",
        "https://www.tiktok.com/foryou",
        "https://www.tiktok.com/search/live?q=live",
    ]

    async def _one(url):
        def _run():
            session = get_session()
            try:
                r = session.get(url, headers={"User-Agent": random.choice(UA_POOL)}, timeout=12)
                if r.status_code != 200:
                    return set(), r.status_code
                return parse_names(r.text), r.status_code
            except Exception as exc:
                return set(), f"err:{type(exc).__name__}"
        return await asyncio.to_thread(_run)

    results = await asyncio.gather(*[_one(u) for u in urls])
    pool = set()
    statuses = []
    for names, st in results:
        pool |= names
        statuses.append(st)
    return pool, statuses


def fetch_livemira_free():
    session = get_session()
    headers = {"User-Agent": random.choice(UA_POOL), "Accept-Language": "vi,en;q=0.8"}
    urls = [
        "https://dichvu321.com/live/",
        "https://dichvu321.com/live/?lang=vi",
        "https://dichvu321.com/live/?lang=en",
        "https://dichvu321.com/live/?lang=es",
        "https://dichvumxh.net/live/",
        "https://dichvumxh.net/",
        "https://dichvu321.com/",
    ]
    pool = set()
    statuses = []
    for url in urls:
        try:
            r = session.get(url, headers=headers, timeout=12)
            statuses.append(r.status_code)
            if r.status_code == 200:
                pool |= parse_names(r.text)
        except Exception as exc:
            statuses.append(f"err:{type(exc).__name__}")
    return pool, statuses


def _candidates_from_json(obj, out):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in ("uniqueId", "unique_id", "username") and isinstance(v, str):
                if re.fullmatch(r"[A-Za-z0-9._]{2,24}", v):
                    out.add(v)
            else:
                _candidates_from_json(v, out)
    elif isinstance(obj, list):
        for item in obj:
            _candidates_from_json(item, out)


def fetch_livestream_api():
    session = get_session()
    headers = {
        "User-Agent": random.choice(UA_POOL),
        "Referer": "https://www.tiktok.com/live",
        "Accept": "application/json, text/plain, */*",
    }
    pool = set()
    statuses = []
    base = "https://www.tiktok.com/api/live/list/?aid=1988&app_name=tiktok_web&device_platform=web_pc&device_type=web&cookie_enabled=true&screen_width=1920&screen_height=1080&browser_language=en-US&browser_platform=Win32&browser_name=Mozilla&browser_online=true&tz_name=Asia/Ho_Chi_Minh&count=100&offset=0"
    urls = [
        base,
        base + "&region=VN&priority_region=VN",
        base + "&region=US&priority_region=US",
        base + "&region=ID&priority_region=ID",
        "https://www.tiktok.com/api/recommend/item_list/?aid=1988&app_name=tiktok_web&device_platform=web_pc&count=30",
    ]
    for url in urls:
        try:
            r = session.get(url, headers=headers, timeout=12)
            statuses.append(r.status_code)
            if r.status_code == 200:
                try:
                    data = r.json()
                    _candidates_from_json(data, pool)
                except Exception:
                    pool |= parse_names(r.text)
        except Exception as exc:
            statuses.append(f"err:{type(exc).__name__}")
    return pool, statuses


async def discover_batch(limit=600, with_stats=False):
    global _logged_sources_once, _last_discovery_stats

    async def one_region(region):
        return await asyncio.to_thread(fetch_region, region)

    region_results = await asyncio.gather(*[one_region(r) for r in REGIONS])
    tag_pool, tag_statuses = await fetch_tiktok_tag_live()
    api_pool, api_statuses = await asyncio.to_thread(fetch_livestream_api)
    lm_pool, lm_statuses = await asyncio.to_thread(fetch_livemira_free)

    stats = {
        "regions": {},
        "tag": {"names": len(tag_pool), "status": tag_statuses},
        "api": {"names": len(api_pool), "status": api_statuses},
        "livemira": {"names": len(lm_pool), "status": lm_statuses},
        "cffi": _HAS_CFFI,
    }
    pool = set()
    for i, (names, st) in enumerate(region_results):
        label = REGIONS[i] or "global"
        stats["regions"][label] = {"names": len(names), "status": st}
        pool |= names
    pool |= tag_pool
    pool |= api_pool
    pool |= lm_pool
    stats["total"] = len(pool)

    _last_discovery_stats = stats
    if not _logged_sources_once:
        _logged_sources_once = True
        log.info("discovery stats: %s", json.dumps(stats, ensure_ascii=False))

    names = list(pool)
    random.shuffle(names)
    names = names[:limit]
    if with_stats:
        return names, stats
    return names


def set_room(username, online, viewers):
    rooms[username] = {
        "online": bool(online),
        "viewers": int(viewers),
        "updated": time.time(),
    }


async def monitor_room(username, on_event, probe, lifetime):
    client = TikTokLiveClient(unique_id=username)
    viewers = {"n": -1}
    found = asyncio.Event()

    @client.on(ConnectEvent)
    async def on_connect(_):
        val = room_viewers(client)
        viewers["n"] = val
        set_room(username, True, val)

    @client.on(RoomUserSeqEvent)
    async def on_seq(event):
        total = event_total(event)
        if total is not None:
            viewers["n"] = total
            set_room(username, True, total)

    @client.on(EnvelopeEvent)
    async def on_env(event):
        info = get_attr(event, "envelope_info", default=event)
        if info is None:
            return
        diamonds = int(get_attr(info, "diamond_count", "diamondCount", "diamonds", default=0) or 0)
        people = int(get_attr(info, "people_count", "peopleCount", "participant_count", default=0) or 0)
        eid = str(get_attr(info, "envelope_id", "envelopeId", "id", default="") or "")
        opens_raw = get_attr(info, "opens_at", "opensAt", "open_at", "openAt", "expire_at", default=None)
        opens_at = None
        if opens_raw:
            try:
                ts = int(opens_raw)
                if ts > 10**12:
                    ts //= 1000
                opens_at = datetime.fromtimestamp(ts)
            except Exception:
                opens_at = None
        if opens_at is None:
            opens_at = datetime.now() + timedelta(seconds=DEFAULT_OPEN)
        if opens_at > datetime.now() + timedelta(hours=24):
            opens_at = datetime.now() + timedelta(seconds=DEFAULT_OPEN)
        sender = str(get_attr(info, "send_user_name", "sendUserName", "sender_name", "senderName", default="") or "")
        if not eid:
            raw = f"{username}:{diamonds}:{people}:{int(opens_at.timestamp())}"
            eid = hashlib.md5(raw.encode()).hexdigest()
        v = viewers["n"] if viewers["n"] >= 0 else room_viewers(client)
        set_room(username, True, v)
        room_hits[username] = room_hits.get(username, 0) + 1
        item = {
            "username": username,
            "viewers": v,
            "diamonds": diamonds,
            "people": people,
            "ratio": round(diamonds / max(people, 1), 2),
            "envelope_id": eid,
            "eid_key": eid_key(eid),
            "opens_at": opens_at,
            "detected_at": datetime.now(),
            "sender": sender,
        }
        found.set()
        await on_event(item)

    conn_task = asyncio.create_task(client.connect())
    found_task = asyncio.create_task(found.wait())
    try:
        done, _ = await asyncio.wait({found_task, conn_task}, timeout=probe, return_when=asyncio.FIRST_COMPLETED)
        if found_task in done:
            pass
        elif conn_task in done:
            if conn_task.cancelled():
                return "cancelled"
            exc = conn_task.exception()
            if isinstance(exc, UserOfflineError):
                return "offline"
            if exc:
                log.debug("[%s] connect error: %r", username, exc)
                return "error"
            try:
                await asyncio.wait_for(found.wait(), timeout=probe)
            except asyncio.TimeoutError:
                return "idle"
        else:
            return "idle"
        done2, _ = await asyncio.wait({conn_task}, timeout=lifetime)
        if conn_task in done2:
            if conn_task.cancelled():
                return "cancelled"
            exc = conn_task.exception()
            if isinstance(exc, UserOfflineError):
                return "offline"
            if exc:
                return "error"
            return "stopped"
        return "lifetime"
    except asyncio.CancelledError:
        return "cancelled"
    except Exception:
        return "error"
    finally:
        set_room(username, False, viewers["n"])
        found_task.cancel()
        conn_task.cancel()
        for task in (found_task, conn_task):
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        try:
            if hasattr(client, "disconnect"):
                res = client.disconnect()
                if inspect.isawaitable(res):
                    await res
        except Exception:
            pass


def room_live_text(username):
    st = rooms.get(username)
    if not st:
        return "⚪ Chưa xác định"
    if st.get("online"):
        return "🟢 Đang LIVE"
    if st.get("viewers", -1) >= 0:
        return "🟡 Đã rời kết nối"
    return "⚪ Chưa xác định"


def latest_viewers(username, fallback):
    st = rooms.get(username)
    if st and st.get("online") and st.get("viewers", -1) >= 0:
        return st["viewers"]
    return fallback


def seconds_left(opens_at):
    return int((opens_at - datetime.now()).total_seconds())


def countdown_text(opens_at):
    left = seconds_left(opens_at)
    if left > 0:
        if left <= URGENT_SECONDS:
            return "🔥", f"<b>SẮP MỞ — còn {left} giây</b>"
        if left >= 3600:
            h, rem = divmod(left, 3600)
            m, s = divmod(rem, 60)
            return "🟡", f"còn <b>{h:02d}:{m:02d}:{s:02d}</b>"
        m, s = divmod(left, 60)
        return "🟡", f"còn <b>{m:02d}:{s:02d}</b>"
    if -left > 15 * 60:
        return "🔴", "đã hết hạn"
    return "🟢", "<b>có thể mở ngay</b>"


def status_now(item):
    emoji, _ = countdown_text(item["opens_at"])
    return emoji


def fmt(item):
    emoji, cd = countdown_text(item["opens_at"])
    u_raw = item["username"]
    u = html.escape(u_raw)
    v = latest_viewers(u_raw, item["viewers"])
    sender_line = ""
    if item.get("sender"):
        sender_line = f"\n🙋 Người tặng: <b>{html.escape(item['sender'])}</b>"
    return (
        f"🎁 <b>@{u}</b>\n"
        f"{emoji} Trạng thái: {cd}\n"
        f"📡 Phiên LIVE: <b>{room_live_text(u_raw)}</b>\n"
        f"👥 Viewer: <b>{v if v >= 0 else '?'}</b>\n"
        f"💎 Xu: <b>{item['diamonds']}</b> · 👤 People: <b>{item['people']}</b> · ⚖️ Ratio: <b>{item['ratio']}</b>"
        f"{sender_line}\n"
        f"⏰ Phát hiện: {item['detected_at'].strftime('%H:%M:%S')} · Mở lúc: <b>{item['opens_at'].strftime('%H:%M:%S')}</b>\n"
        f"🔗 https://www.tiktok.com/@{u_raw}/live"
    )


def kb(item):
    u_raw = item["username"]
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🚀 Vào xem", url=f"https://www.tiktok.com/@{u_raw}/live"),
            InlineKeyboardButton("🔄 Cập nhật", callback_data=f"refresh:{item['eid_key']}"),
        ]
    ])


async def tg_send(bot, chat_id, text, reply_markup=None):
    global _last_tg
    async with _tg_lock:
        last_exc = None
        for _ in range(4):
            wait = 1.05 - (time.time() - _last_tg)
            if wait > 0:
                await asyncio.sleep(wait)
            try:
                msg = await bot.send_message(
                    chat_id=chat_id,
                    text=text,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
                _last_tg = time.time()
                return msg
            except RetryAfter as exc:
                last_exc = exc
                ra = getattr(exc, "retry_after", 5)
                if hasattr(ra, "total_seconds"):
                    ra = ra.total_seconds()
                await asyncio.sleep(float(ra) + 1)
        if last_exc:
            raise last_exc
        raise RuntimeError("telegram send failed")


async def tg_edit(bot, chat_id, message_id, text, reply_markup=None):
    global _last_tg
    async with _tg_lock:
        for _ in range(3):
            wait = 1.05 - (time.time() - _last_tg)
            if wait > 0:
                await asyncio.sleep(wait)
            try:
                await bot.edit_message_text(
                    chat_id=chat_id,
                    message_id=message_id,
                    text=text,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
                _last_tg = time.time()
                return True
            except BadRequest as exc:
                if "not modified" in str(exc).lower():
                    _last_tg = time.time()
                    return True
                raise
            except RetryAfter as exc:
                ra = getattr(exc, "retry_after", 5)
                if hasattr(ra, "total_seconds"):
                    ra = ra.total_seconds()
                await asyncio.sleep(float(ra) + 1)
        return False


async def on_event(item):
    key = item["eid_key"]
    async with _lock:
        if key in seen_envelopes:
            return
        seen_envelopes.add(key)
        if len(seen_envelopes) > 10000:
            seen_envelopes.clear()
        v = latest_viewers(item["username"], item["viewers"])
        if v >= 0 and v <= FAST_VIEWER and item["diamonds"] >= FAST_DIAMONDS:
            fast_pending.append(item)
        else:
            pending.append(item)
            if len(pending) > 500:
                pending[:] = pending[-500:]
    log.info(
        "[%s] rương | v=%s d=%s p=%s r=%s opens=%s left=%ss",
        item["username"], item["viewers"], item["diamonds"], item["people"],
        item["ratio"], item["opens_at"].strftime("%H:%M:%S"),
        seconds_left(item["opens_at"]),
    )


def sort_key(item):
    v = latest_viewers(item["username"], item["viewers"])
    if v < 0:
        rank = 5
    elif v == 0:
        rank = 0
    elif v <= 5:
        rank = 1
    elif v <= 15:
        rank = 2
    elif v <= 40:
        rank = 3
    elif v <= 80:
        rank = 4
    else:
        rank = 5
    hits = room_hits.get(item["username"], 0)
    return (rank, v if v >= 0 else 10**9, -hits, -item["diamonds"], -item["ratio"])


async def send_startup(app):
    if not _chat["id"] or _chat["started"]:
        return
    text = (
        "🟢 <b>Bot rương/túi đã online</b>\n"
        f"⏱️ {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
        f"⚡ <b>{MAX_ROOMS}</b> phòng song song · discovery <b>{DISCOVERY_INTERVAL}s</b> · gửi tối đa <b>{TOP_PER_BATCH}</b> link mỗi <b>{BATCH_SECONDS:.0f}s</b>\n"
        f"🎯 Ưu tiên: viewer thấp nhất · 🔥 fast-path viewer≤<b>{FAST_VIEWER}</b> + xu≥<b>{FAST_DIAMONDS}</b>\n"
        f"🧬 TLS: <b>{'cffi Chrome' if _HAS_CFFI else 'requests'}</b>\n"
        f"▶️ Trạng thái: <b>{'ĐANG CHẠY' if _running else 'ĐÃ DỪNG'}</b>\n\n"
        "Lệnh: /status · /scan · /top · /stop · /resume"
    )
    try:
        await tg_send(app.bot, _chat["id"], text)
        _chat["started"] = True
    except Exception:
        log.exception("startup ping failed")


async def fast_loop(app):
    while True:
        await asyncio.sleep(1.0)
        if not _running or not _chat["id"]:
            continue
        async with _lock:
            if not fast_pending:
                continue
            fast_pending.sort(key=sort_key)
            top = fast_pending[:3]
            fast_pending.clear()
        for item in top:
            try:
                msg = await tg_send(app.bot, _chat["id"], fmt(item), kb(item))
                key = item["eid_key"]
                tracked[key] = {
                    "chat_id": _chat["id"],
                    "message_id": msg.message_id,
                    "item": item,
                    "last_text": fmt(item),
                    "last_edit": 0.0,
                    "alerts_sent": set(),
                    "created": time.time(),
                }
            except Exception:
                log.exception("fast send failed")


async def flush_loop(app):
    while True:
        await asyncio.sleep(BATCH_SECONDS)
        if not _running or not _chat["id"]:
            continue
        async with _lock:
            if not pending:
                continue
            now = datetime.now()
            filtered = [
                item for item in pending
                if (latest_viewers(item["username"], item["viewers"]) < 0
                    or latest_viewers(item["username"], item["viewers"]) <= MAX_VIEWERS)
                and item["ratio"] >= MIN_RATIO
                and item["diamonds"] >= MIN_DIAMONDS
                and (now - item["opens_at"]) < timedelta(minutes=15)
            ]
            pending.clear()
            if not filtered:
                continue
            filtered.sort(key=sort_key)
            top = filtered[:TOP_PER_BATCH]
        for item in top:
            try:
                msg = await tg_send(app.bot, _chat["id"], fmt(item), kb(item))
                key = item["eid_key"]
                tracked[key] = {
                    "chat_id": _chat["id"],
                    "message_id": msg.message_id,
                    "item": item,
                    "last_text": fmt(item),
                    "last_edit": 0.0,
                    "alerts_sent": set(),
                    "created": time.time(),
                }
                if len(tracked) > 500:
                    for old_key in list(tracked.keys())[:100]:
                        tracked.pop(old_key, None)
            except Exception:
                log.exception("gửi Telegram thất bại")


async def status_loop(app):
    while True:
        await asyncio.sleep(COUNTDOWN_TICK)
        if not tracked:
            continue
        keys = sorted(tracked.keys(), key=lambda k: tracked[k]["item"]["opens_at"])
        for key in keys:
            info = tracked.get(key)
            if not info:
                continue
            item = info["item"]
            left = seconds_left(item["opens_at"])
            emoji = status_now(item)
            expired = emoji == "🔴"
            urgent = 0 < left <= URGENT_SECONDS
            now = time.time()
            min_gap = 0.9 if urgent else 4.0
            if not expired and now - info.get("last_edit", 0) < min_gap:
                continue
            text = fmt(item)
            if not expired and text == info.get("last_text"):
                continue
            try:
                ok = await tg_edit(app.bot, info["chat_id"], info["message_id"], text, kb(item))
                if ok:
                    info["last_text"] = text
                    info["last_edit"] = time.time()
            except Exception as exc:
                low = str(exc).lower()
                if "not found" in low or "can't be edited" in low or "message_id_invalid" in low:
                    tracked.pop(key, None)
                    continue
            if urgent and left in ALERT_AT and left not in info["alerts_sent"]:
                info["alerts_sent"].add(left)
                u = html.escape(item["username"])
                alert_text = (
                    f"🔥 <b>CÒN {left} GIÂY — @{u}</b>\n"
                    f"🔗 https://www.tiktok.com/@{item['username']}/live"
                )
                try:
                    await tg_send(app.bot, info["chat_id"], alert_text)
                except Exception:
                    pass
            if expired:
                tracked.pop(key, None)
                log.info("[%s] envelope expired", item["username"])
            elif time.time() - info.get("created", 0) > 7200:
                tracked.pop(key, None)


async def discovery_loop(app):
    last_success = time.time()
    while True:
        if not _running:
            try:
                await asyncio.wait_for(_discovery_wake.wait(), timeout=3)
                _discovery_wake.clear()
            except asyncio.TimeoutError:
                pass
            continue
        try:
            names = await discover_batch(limit=600)
            if names:
                last_success = time.time()
                log.info("discovery: %d candidates", len(names))
            else:
                log.warning("discovery: 0 candidates | stats=%s", json.dumps(_last_discovery_stats, ensure_ascii=False))
            async with _lock:
                hot = sorted(room_hits.items(), key=lambda x: -x[1])
                for h_user, _ in hot[:30]:
                    if h_user not in queued and h_user not in active:
                        candidates.append(h_user)
                        queued.add(h_user)
                for name in names:
                    if name not in queued and name not in active:
                        candidates.append(name)
                        queued.add(name)
                while len(candidates) > 1000:
                    old = candidates.popleft()
                    queued.discard(old)
        except Exception:
            log.exception("discovery lỗi")
        if time.time() - last_success > 600:
            log.warning("discovery 10 phút không có kết quả")
        try:
            await asyncio.wait_for(_discovery_wake.wait(), timeout=DISCOVERY_INTERVAL + random.randint(0, 3))
            _discovery_wake.clear()
        except asyncio.TimeoutError:
            pass


async def worker_runner(username):
    try:
        reason = await monitor_room(username, on_event, probe=PROBE, lifetime=LIFETIME)
        log.info("[%s] done: %s", username, reason)
    except asyncio.CancelledError:
        log.info("[%s] cancelled", username)
        raise
    except Exception:
        log.exception("[%s] worker crash", username)
    finally:
        async with _lock:
            active.pop(username, None)
            queued.discard(username)


async def scheduler_loop(app):
    while True:
        if not _running:
            await asyncio.sleep(1.5)
            continue
        started = 0
        async with _lock:
            while len(active) < MAX_ROOMS and candidates and started < 8:
                username = candidates.popleft()
                queued.discard(username)
                if username in active:
                    continue
                if time.time() - last_attempt.get(username, 0) < RETRY_COOLDOWN:
                    continue
                last_attempt[username] = time.time()
                if len(last_attempt) > 10000:
                    for old in list(last_attempt.keys())[:2000]:
                        last_attempt.pop(old, None)
                active[username] = asyncio.create_task(worker_runner(username))
                started += 1
        await asyncio.sleep(0.5 if started else 1.5)


async def state_loop(app):
    while True:
        await asyncio.sleep(60)
        save_state()
        now = time.time()
        for username in list(rooms.keys()):
            if now - rooms[username].get("updated", 0) > 3600:
                rooms.pop(username, None)
        for username in list(room_hits.keys()):
            if username not in rooms:
                room_hits.pop(username, None)


async def capture_chat(update: Update, context):
    chat = update.effective_chat
    if not chat:
        return

    mcm = update.my_chat_member
    if mcm is not None:
        status = getattr(mcm.new_chat_member, "status", "") or ""
        if status in ("left", "kicked"):
            if _chat["id"] == chat.id:
                _chat["id"] = 0
                _chat["started"] = False
                save_chat_id()
                log.info("bot removed from chat %s", chat.id)
            return
        if chat.type not in ("group", "supergroup"):
            return
    else:
        user = update.effective_user
        if user and user.is_bot:
            return
        if chat.type not in ("group", "supergroup", "private"):
            return
        if chat.type == "private" and _chat["id"] and _chat["id"] != chat.id:
            return

    if _chat["id"] != chat.id:
        _chat["id"] = chat.id
        _chat["started"] = False
        save_chat_id()
        log.info("captured chat %s (%s)", chat.id, chat.title or chat.type)
        try:
            await tg_send(
                context.bot,
                chat.id,
                f"✅ Đã nhận nhóm (chat_id: <code>{chat.id}</code>).\n"
                "Lệnh: /status · /scan · /top · /stop · /resume",
            )
        except Exception:
            pass
    await send_startup(context.application)


async def _stop_everything():
    global _running
    _running = False
    async with _lock:
        to_cancel = list(active.values())
        active.clear()
        queued.clear()
        candidates.clear()
        pending.clear()
        fast_pending.clear()
        tracked.clear()
        rooms.clear()
        room_hits.clear()
    for task in to_cancel:
        task.cancel()
    await asyncio.gather(*to_cancel, return_exceptions=True)


def _wake_discovery():
    _discovery_wake.set()


async def cmd_start(update, context):
    global _running
    await capture_chat(update, context)
    _running = True
    _wake_discovery()
    await update.message.reply_text(
        "🟢 <b>Bot rương/túi TikTok</b>\n\n"
        f"▶️ Đang chạy — tự động quét liên tục + gửi link.\n"
        f"⚡ {MAX_ROOMS} phòng song song · discovery {DISCOVERY_INTERVAL}s\n"
        f"🎯 Ưu tiên viewer thấp nhất + xu cao · fast-path viewer≤{FAST_VIEWER}\n"
        f"🧬 TLS: {'cffi Chrome' if _HAS_CFFI else 'requests'}\n\n"
        "Lệnh:\n"
        "/status — trạng thái bot\n"
        "/scan — quét ngay lập tức\n"
        "/top — rương đang theo dõi\n"
        "/stop — DỪNG hoàn toàn\n"
        "/resume — CHẠY LẠI",
        parse_mode="HTML",
    )


async def cmd_status(update, context):
    await capture_chat(update, context)
    async with _lock:
        a = len(active)
        q = len(candidates)
        s = len(seen_envelopes)
        t = len(tracked)
        fp = len(fast_pending)
        p = len(pending)
    online = sum(1 for st in rooms.values() if st.get("online"))
    await update.message.reply_text(
        f"📊 <b>TRẠNG THÁI</b>\n\n"
        f"▶️ Hoạt động: <b>{'ĐANG CHẠY' if _running else 'ĐÃ DỪNG'}</b>\n"
        f"🎛️ Đang bám: <b>{a}</b>/{MAX_ROOMS} · LIVE: <b>{online}</b>\n"
        f"📥 Hàng đợi: <b>{q}</b>\n"
        f"🎁 Đã bắt: <b>{s}</b> · Đang theo dõi: <b>{t}</b>\n"
        f"⚡ Chờ gửi: <b>{p}</b> · Fast-path: <b>{fp}</b>\n"
        f"📈 Lọc: viewer≤<b>{MAX_VIEWERS}</b> · ratio≥<b>{MIN_RATIO}</b> · xu≥<b>{MIN_DIAMONDS}</b>",
        parse_mode="HTML",
    )


async def cmd_scan(update, context):
    global _running
    await capture_chat(update, context)
    _running = True
    _wake_discovery()
    msg = await update.message.reply_text("🔍 Đang quét đa nguồn...")
    try:
        names, stats = await discover_batch(limit=400, with_stats=True)
    except Exception as exc:
        await msg.edit_text(f"❌ Discovery lỗi: {exc}")
        return
    if not names:
        reg_summary = []
        for label, info in stats.get("regions", {}).items():
            if info.get("names", 0) > 0:
                reg_summary.append(f"{label}:{info['names']}")
        lines = [
            "❌ <b>Không tìm thấy phòng LIVE nào.</b>",
            "",
            f"🧬 TLS: <b>{'cffi Chrome' if stats.get('cffi') else 'requests'}</b>",
            f"🌍 Region có data: {', '.join(reg_summary) if reg_summary else 'không có'}",
            f"🏷️ Tag/discover: <b>{stats['tag']['names']}</b> phòng · status={stats['tag']['status']}",
            f"📡 API live/list: <b>{stats['api']['names']}</b> phòng · status={stats['api']['status']}",
            f"🎁 Livemira/dichvumxh: <b>{stats['livemira']['names']}</b> phòng · status={stats['livemira']['status']}",
            "",
            "→ Nếu tất cả status là 403: IP Render bị chặn hoàn toàn. Cần đổi nền tảng hoặc proxy.",
        ]
        await msg.edit_text("\n".join(lines), parse_mode="HTML")
        return
    async with _lock:
        added = 0
        for n in names:
            if n not in queued and n not in active:
                candidates.append(n)
                queued.add(n)
                added += 1
    await msg.edit_text(
        f"✅ <b>Đang chạy</b> — tìm thấy <b>{len(names)}</b> phòng, thêm <b>{added}</b> vào hàng đợi.\n"
        f"🤖 Tự động quét + gửi link. Dừng bằng /stop.\n"
        f"Ví dụ: {html.escape(', '.join(names[:5]))}",
        parse_mode="HTML",
    )


async def cmd_top(update, context):
    await capture_chat(update, context)
    if not tracked:
        await update.message.reply_text("🎁 Chưa có rương nào đang theo dõi.")
        return
    rows = sorted(tracked.values(), key=lambda x: x["item"]["opens_at"])[:10]
    lines = ["🎁 <b>RƯƠNG ĐANG THEO DÕI</b>", ""]
    for info in rows:
        item = info["item"]
        emoji, cd = countdown_text(item["opens_at"])
        u = html.escape(item["username"])
        v = latest_viewers(item["username"], item["viewers"])
        lines.append(
            f"{emoji} <b>@{u}</b> — 👥 <b>{v if v >= 0 else '?'}</b> · 💎 <b>{item['diamonds']}</b> · {cd}"
        )
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


async def cmd_stop(update, context):
    await capture_chat(update, context)
    await _stop_everything()
    await update.message.reply_text(
        "⏹️ <b>ĐÃ DỪNG HOÀN TOÀN</b>\n"
        "→ Discovery tắt · worker cancel · hàng đợi xoá sạch · không gửi link nữa.\n"
        "Bật lại bằng /resume hoặc /start.",
        parse_mode="HTML",
    )


async def cmd_resume(update, context):
    global _running
    await capture_chat(update, context)
    _running = True
    _wake_discovery()
    await update.message.reply_text(
        "▶️ <b>ĐANG CHẠY LẠI</b>\n"
        "→ Discovery quét ngay · worker bám phòng · tự động gửi link.\n"
        "Dừng bằng /stop.",
        parse_mode="HTML",
    )


async def cb_refresh(update, context):
    q = update.callback_query
    await q.answer("Đã cập nhật")
    key = q.data.split(":", 1)[1]
    info = tracked.get(key)
    if not info:
        await q.edit_message_text("Rương này đã hết hạn hoặc không còn theo dõi.")
        return
    item = info["item"]
    try:
        await tg_edit(context.bot, info["chat_id"], info["message_id"], fmt(item), kb(item))
        info["last_text"] = fmt(item)
        info["last_edit"] = time.time()
    except Exception:
        pass


async def validate_token(app):
    try:
        me = await app.bot.get_me()
        log.info("token ok @%s", me.username)
    except Exception as exc:
        log.error("TOKEN lỗi: %s", exc)
        raise SystemExit("TOKEN Telegram không hợp lệ")


async def on_error(update, context):
    log.error("handler error: %s", context.error)


async def post_init(app):
    load_state()
    load_chat_id()
    await validate_token(app)
    log.info(
        "box online | rooms=%d probe=%ss lifetime=%ss tick=%.1fs fast=%d cffi=%s chat=%s",
        MAX_ROOMS, PROBE, LIFETIME, COUNTDOWN_TICK, FAST_VIEWER, _HAS_CFFI, _chat["id"] or "chưa có",
    )
    spawn(discovery_loop(app))
    spawn(scheduler_loop(app))
    spawn(fast_loop(app))
    spawn(flush_loop(app))
    spawn(status_loop(app))
    spawn(state_loop(app))
    if not _chat["id"]:
        log.info("Chưa có nhóm. Gõ /start trong nhóm.")


async def post_shutdown(app):
    save_state()
    log.info("shutdown saved state")


def main():
    token = resolve_token_sync()
    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
    except Exception:
        pass
    app = (
        Application.builder()
        .token(token)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_handler(ChatMemberHandler(capture_chat, ChatMemberHandler.MY_CHAT_MEMBER))
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("scan", cmd_scan))
    app.add_handler(CommandHandler("top", cmd_top))
    app.add_handler(CommandHandler("stop", cmd_stop))
    app.add_handler(CommandHandler("resume", cmd_resume))
    app.add_handler(CallbackQueryHandler(cb_refresh, pattern=r"^refresh:"))
    app.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, capture_chat), group=-1)
    app.add_error_handler(on_error)
    app.run_polling(
        allowed_updates=["message", "callback_query", "my_chat_member"],
        drop_pending_updates=False,
    )


if __name__ == "__main__":
    main()
