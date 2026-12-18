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
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("telegram").setLevel(logging.WARNING)
logging.getLogger("TikTokLive").setLevel(logging.WARNING)
logging.getLogger("websockets").setLevel(logging.WARNING)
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
MAX_ROOMS = env_int("MAX_ROOMS", 25)
PROBE = env_float("PROBE_SECONDS", 45)
LIFETIME = env_float("ROOM_LIFETIME", 600)
DISCOVERY_INTERVAL = env_int("DISCOVERY_INTERVAL", 30)
BATCH_SECONDS = env_float("BATCH_SECONDS", 6)
DEFAULT_MAX_VIEWERS = env_int("MAX_VIEWERS", 80)
DEFAULT_MIN_RATIO = env_float("MIN_RATIO", 1.2)
DEFAULT_MIN_DIAMONDS = env_int("MIN_DIAMONDS", 1)
DEFAULT_OPEN = env_int("DEFAULT_OPEN_SECONDS", 900)
COUNTDOWN_TICK = env_float("COUNTDOWN_TICK", 1.0)
URGENT_SECONDS = env_int("URGENT_SECONDS", 60)
ALERT_AT = [30, 15, 5]
STATE_DIR = Path(os.getenv("STATE_DIR", "data"))
STATE_FILE = STATE_DIR / "seen.json"
CHAT_FILE = STATE_DIR / "chat_id.txt"

candidates = deque()
queued = set()
active = {}
last_attempt = {}
seen_envelopes = set()
pending = []
tracked = {}
rooms = {}
_bg_tasks = set()
_lock = asyncio.Lock()
_tg_lock = asyncio.Lock()
_last_tg = 0.0
_running = True
_max_viewers = DEFAULT_MAX_VIEWERS
_min_ratio = DEFAULT_MIN_RATIO
_min_diamonds = DEFAULT_MIN_DIAMONDS
_chat = {"id": ENV_CHAT, "started": False}

REGIONS = ["", "vn", "us", "id", "ph", "th", "my", "br", "mx", "tr"]
UA_POOL = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0 Safari/537.36",
]
_local = threading.local()

HELP_TEXT = (
    "📖 <b>HƯỚNG DẪN LỆNH BOT</b>\n\n"
    "🔹 <b>Cơ bản</b>\n"
    "/start — nhận nhóm + bật bot\n"
    "/help — bảng lệnh này\n"
    "/test — bot gửi 1 tin kiểm tra\n"
    "/status — tình trạng bot đầy đủ\n\n"
    "🔹 <b>Xem dữ liệu</b>\n"
    "/live — phòng LIVE đang bám (ít viewer lên đầu)\n"
    "/top — rương đang theo dõi + đếm ngược\n\n"
    "🔹 <b>Bật / tắt gửi link</b>\n"
    "/stop — tạm dừng gửi link (vẫn quét)\n"
    "/resume — bật lại gửi link\n\n"
    "🔹 <b>Bộ lọc</b>\n"
    "/filters — xem ngưỡng hiện tại\n"
    "/setviewer 30 — viewer tối đa\n"
    "/setratio 1.5 — ratio tối thiểu\n"
    "/setxu 10 — xu tối thiểu\n"
)


def spawn(coro):
    task = asyncio.create_task(coro)
    _bg_tasks.add(task)
    task.add_done_callback(_bg_tasks.discard)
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
        tmp.write_text(json.dumps({"seen": list(seen_envelopes)[-3000:]}), encoding="utf-8")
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


def get_session():
    session = getattr(_local, "session", None)
    if session is None:
        session = requests.Session()
        session.headers.update({
            "User-Agent": random.choice(UA_POOL),
            "Accept-Language": "en-US,en;q=0.9,vi;q=0.8",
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
    for m in re.finditer(r'"uniqueId"\s*:\s*"([A-Za-z0-9._]{2,24})"', text):
        names.add(m.group(1))
    for m in re.finditer(r'href="/@([A-Za-z0-9._]{2,24})/live', text):
        names.add(m.group(1))
    return names


def fetch_region(region):
    session = get_session()
    url = "https://www.tiktok.com/live" + (f"?region={region}" if region else "")
    headers = {"User-Agent": random.choice(UA_POOL), "Referer": "https://www.tiktok.com/"}
    try:
        r = session.get(url, headers=headers, timeout=15)
        if r.status_code != 200:
            return set()
        names = parse_names(r.text)
        try:
            soup = BeautifulSoup(r.text, "html.parser")
            for script in soup.find_all("script", type="application/json"):
                if script.string:
                    names |= parse_names(script.string)
        except Exception:
            pass
        return names
    except Exception:
        return set()


def fetch_livemira_free():
    session = get_session()
    headers = {"User-Agent": random.choice(UA_POOL), "Accept-Language": "vi,en;q=0.8"}
    try:
        r = session.get("https://dichvu321.com/live/", headers=headers, timeout=15)
        if r.status_code != 200:
            return set()
        return parse_names(r.text)
    except Exception:
        return set()


def load_seed_file():
    names = set()
    path = Path("usernames.txt")
    if path.exists():
        try:
            for line in path.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if line and not line.startswith("#"):
                    names.add(line.lstrip("@"))
        except Exception:
            pass
    seed = os.getenv("SEED_USERS", "")
    if seed:
        for user in seed.split(","):
            user = user.strip().lstrip("@")
            if user:
                names.add(user)
    return names


async def discover_batch(limit=300):
    async def one(region):
        return await asyncio.to_thread(fetch_region, region)

    results = await asyncio.gather(*[one(r) for r in REGIONS])
    pool = set()
    for result in results:
        pool |= result
    if not pool:
        pool = await asyncio.to_thread(fetch_livemira_free)
    pool |= load_seed_file()
    names = list(pool)
    random.shuffle(names)
    return names[:limit]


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
        return "🟡 Đã rời kết nối (số liệu gần nhất)"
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
        if len(seen_envelopes) > 5000:
            seen_envelopes.clear()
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
    known = v >= 0
    return (0 if known else 1, v if known else 10**9, -item["diamonds"], -item["ratio"])


async def send_startup(app):
    if not _chat["id"] or _chat["started"]:
        return
    text = (
        "🟢 <b>Box rương/túi đã online</b>\n"
        f"⏱️ {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
        f"🎛️ Phòng: <b>{MAX_ROOMS}</b> · tick <b>{COUNTDOWN_TICK:.1f}s</b> · 🔥 <b>{URGENT_SECONDS}s</b>\n"
        f"📊 Lọc: viewer≤<b>{_max_viewers}</b> · ratio≥<b>{_min_ratio}</b> · xu≥<b>{_min_diamonds}</b>\n"
        "Gõ /help để xem toàn bộ lệnh."
    )
    try:
        await tg_send(app.bot, _chat["id"], text)
        _chat["started"] = True
    except Exception:
        log.exception("startup ping failed")


async def flush_loop(app):
    while True:
        await asyncio.sleep(BATCH_SECONDS)
        if not _chat["id"]:
            continue
        async with _lock:
            if not pending:
                continue
            now = datetime.now()
            filtered = [
                item for item in pending
                if _running
                and (latest_viewers(item["username"], item["viewers"]) < 0
                     or latest_viewers(item["username"], item["viewers"]) <= _max_viewers)
                and item["ratio"] >= _min_ratio
                and item["diamonds"] >= _min_diamonds
                and (now - item["opens_at"]) < timedelta(minutes=15)
            ]
            pending.clear()
            if not filtered:
                continue
            filtered.sort(key=sort_key)
            top = filtered[:3]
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
        try:
            names = await discover_batch(limit=300)
            if names:
                last_success = time.time()
            log.info("discovery: %d candidates", len(names))
            async with _lock:
                for name in names:
                    if name not in queued and name not in active:
                        candidates.append(name)
                        queued.add(name)
                while len(candidates) > 500:
                    old = candidates.popleft()
                    queued.discard(old)
        except Exception:
            log.exception("discovery lỗi")
        if time.time() - last_success > 900:
            log.warning("discovery không có kết quả 15 phút")
        await asyncio.sleep(DISCOVERY_INTERVAL + random.randint(0, 10))


async def worker_runner(username):
    try:
        reason = await monitor_room(username, on_event, probe=PROBE, lifetime=LIFETIME)
        log.info("[%s] done: %s", username, reason)
    except Exception:
        log.exception("[%s] worker crash", username)
    finally:
        async with _lock:
            active.pop(username, None)
            queued.discard(username)


async def scheduler_loop(app):
    while True:
        started_one = False
        async with _lock:
            while len(active) < MAX_ROOMS and candidates:
                username = candidates.popleft()
                queued.discard(username)
                if username in active:
                    continue
                if time.time() - last_attempt.get(username, 0) < 60:
                    continue
                last_attempt[username] = time.time()
                if len(last_attempt) > 5000:
                    for old in list(last_attempt.keys())[:1000]:
                        last_attempt.pop(old, None)
                active[username] = asyncio.create_task(worker_runner(username))
                started_one = True
                break
        await asyncio.sleep(2 if started_one else 1)


async def state_loop(app):
    while True:
        await asyncio.sleep(60)
        save_state()
        now = time.time()
        for username in list(rooms.keys()):
            if now - rooms[username].get("updated", 0) > 3600:
                rooms.pop(username, None)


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
                f"✅ Đã nhận nhóm này (chat_id: <code>{chat.id}</code>). Gõ /help để xem lệnh.",
            )
        except Exception:
            pass
    await send_startup(context.application)


async def cmd_start(update, context):
    await capture_chat(update, context)
    await update.message.reply_text(
        "🟢 <b>Bot rương/túi TikTok đang chạy</b>\n\n"
        f"👥 Viewer tối đa: <b>{_max_viewers}</b>\n"
        f"⚖️ Ratio tối thiểu: <b>{_min_ratio}</b>\n"
        f"💎 Xu tối thiểu: <b>{_min_diamonds}</b>\n"
        f"▶️ Gửi link: <b>{'BẬT' if _running else 'TẮT'}</b>\n\n"
        "Gõ /help để xem toàn bộ lệnh.",
        parse_mode="HTML",
    )


async def cmd_help(update, context):
    await capture_chat(update, context)
    await update.message.reply_text(HELP_TEXT, parse_mode="HTML")


async def cmd_test(update, context):
    await capture_chat(update, context)
    await update.message.reply_text(
        f"✅ Bot hoạt động bình thường.\n⏱️ {datetime.now().strftime('%H:%M:%S')}"
    )


async def cmd_status(update, context):
    await capture_chat(update, context)
    async with _lock:
        a, q, s = len(active), len(candidates), len(seen_envelopes)
        t = len(tracked)
    online = sum(1 for st in rooms.values() if st.get("online"))
    await update.message.reply_text(
        f"📊 <b>TRẠNG THÁI BOT</b>\n\n"
        f"🆔 Nhóm: <code>{_chat['id'] or 'chưa có'}</code>\n"
        f"🎛️ Đang bám: <b>{a}</b>/{MAX_ROOMS} · LIVE: <b>{online}</b>\n"
        f"📥 Hàng đợi: <b>{q}</b>\n"
        f"🎁 Đã bắt: <b>{s}</b> · Đang theo dõi: <b>{t}</b>\n"
        f"⚡ Tick: <b>{COUNTDOWN_TICK:.1f}s</b> · 🔥 dưới <b>{URGENT_SECONDS}s</b>\n"
        f"📈 Lọc: viewer≤<b>{_max_viewers}</b> · ratio≥<b>{_min_ratio}</b> · xu≥<b>{_min_diamonds}</b>\n"
        f"▶️ Gửi link: <b>{'BẬT' if _running else 'TẮT'}</b>",
        parse_mode="HTML",
    )


async def cmd_live(update, context):
    await capture_chat(update, context)
    live_rooms = [(st.get("viewers", -1), u) for u, st in rooms.items() if st.get("online")]
    live_rooms.sort(key=lambda x: (x[0] < 0, x[0]))
    if not live_rooms:
        await update.message.reply_text("📡 Chưa có phòng LIVE nào đang kết nối.")
        return
    lines = ["📡 <b>PHÒNG LIVE ĐANG BÁM</b>", "— ít viewer nhất lên đầu —", ""]
    for viewers, u in live_rooms[:15]:
        lines.append(f"• <b>@{html.escape(u)}</b> — 👥 <b>{viewers if viewers >= 0 else '?'}</b>")
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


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


async def cmd_filters(update, context):
    await capture_chat(update, context)
    await update.message.reply_text(
        "🎚️ <b>BỘ LỌC HIỆN TẠI</b>\n\n"
        f"👥 Viewer tối đa: <b>{_max_viewers}</b>\n"
        f"⚖️ Ratio tối thiểu: <b>{_min_ratio}</b>\n"
        f"💎 Xu tối thiểu: <b>{_min_diamonds}</b>\n\n"
        "Đổi bằng: /setviewer 30 · /setratio 1.5 · /setxu 10",
        parse_mode="HTML",
    )


async def cmd_stop(update, context):
    global _running
    _running = False
    await update.message.reply_text("⏸️ Đã TẮT gửi link. Bot vẫn quét phòng. Bật lại: /resume")


async def cmd_resume(update, context):
    global _running
    _running = True
    await update.message.reply_text("▶️ Đã BẬT gửi link.")


async def cmd_setviewer(update, context):
    global _max_viewers
    try:
        val = int(context.args[0])
        if val < 1 or val > 10000:
            raise ValueError
    except (IndexError, ValueError):
        await update.message.reply_text("Dùng: /setviewer 30")
        return
    _max_viewers = val
    await update.message.reply_text(f"✅ Viewer tối đa: ≤ {val}")


async def cmd_setratio(update, context):
    global _min_ratio
    try:
        val = float(context.args[0])
        if val < 0 or val > 100:
            raise ValueError
    except (IndexError, ValueError):
        await update.message.reply_text("Dùng: /setratio 1.5")
        return
    _min_ratio = val
    await update.message.reply_text(f"✅ Ratio tối thiểu: ≥ {val}")


async def cmd_setxu(update, context):
    global _min_diamonds
    try:
        val = int(context.args[0])
        if val < 0 or val > 100000:
            raise ValueError
    except (IndexError, ValueError):
        await update.message.reply_text("Dùng: /setxu 10")
        return
    _min_diamonds = val
    await update.message.reply_text(f"✅ Xu tối thiểu: ≥ {val}")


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
        "box online | rooms=%d probe=%ss lifetime=%ss tick=%.1fs chat=%s",
        MAX_ROOMS, PROBE, LIFETIME, COUNTDOWN_TICK, _chat["id"] or "chưa có",
    )
    spawn(discovery_loop(app))
    spawn(scheduler_loop(app))
    spawn(flush_loop(app))
    spawn(status_loop(app))
    spawn(state_loop(app))
    if not _chat["id"]:
        log.info("Chưa có nhóm. Gõ /start trong nhóm để bot nhận nhóm.")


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
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("test", cmd_test))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("live", cmd_live))
    app.add_handler(CommandHandler("top", cmd_top))
    app.add_handler(CommandHandler("filters", cmd_filters))
    app.add_handler(CommandHandler("stop", cmd_stop))
    app.add_handler(CommandHandler("resume", cmd_resume))
    app.add_handler(CommandHandler("setviewer", cmd_setviewer))
    app.add_handler(CommandHandler("setratio", cmd_setratio))
    app.add_handler(CommandHandler("setxu", cmd_setxu))
    app.add_handler(CallbackQueryHandler(cb_refresh, pattern=r"^refresh:"))
    app.add_handler(MessageHandler(filters.ALL & ~filters.COMMAND, capture_chat), group=-1)
    app.add_error_handler(on_error)
    app.run_polling(
        allowed_updates=["message", "callback_query", "my_chat_member"],
        drop_pending_updates=False,
    )


if __name__ == "__main__":
    main()
