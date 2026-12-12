import asyncio
import html
import logging
import os
import re
import sqlite3
import time
from collections import defaultdict, deque
from contextlib import closing
from typing import Optional

from attapy import Robot, Button

TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_IDS = set()
ADMIN_USERNAME = "mahdimirpour"
DATABASE = "anonymous_chat.db"
WORKERS = 8
QUEUE_LIMIT = 500
MAX_MESSAGE = 1200
MIN_AGE = 13
MAX_AGE = 35
CHAT_COOLDOWN = 1.5
REPORT_LIMIT = 7
SUSPENSION_SECONDS = 10 * 24 * 60 * 60
PROFILE_NAME_LIMIT = 28
CITY_LIMIT = 32

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger("anonymous_chat")

bot = Robot(TOKEN)
db_lock = asyncio.Lock()
user_locks = defaultdict(asyncio.Lock)
user_states = {}
waiting_queue = asyncio.Queue(maxsize=QUEUE_LIMIT)
last_message_at = defaultdict(float)
pending_profiles = {}
active_workers = []
shutdown_event = asyncio.Event()

LINK_PATTERN = re.compile(
    r"(?i)(https?://|www\.|t\.me/|telegram\.me/|instagram\.com/|"
    r"rubika\.ir/|splus\.ir/|eitaa\.com/|ble\.ir/|"
    r"\b[a-z0-9][a-z0-9.-]+\.(?:com|ir|net|org|io|me|app|info)\b)"
)
PHONE_PATTERN = re.compile(r"(?<!\d)(?:\+?\d[\d\s().-]{7,}\d)(?!\d)")
USERNAME_PATTERN = re.compile(r"(?i)(@[\w\d_]{3,})")
INVITE_PATTERN = re.compile(r"(?i)(joinchat|invite|/join/|/add/)")
BAD_WORDS = {
    "کثافت", "احمق", "خفه شو", "بی‌شعور", "بی شعور"
}

MAIN_MENU = [
    [Button.keyboard("🔎 پیدا کردن هم‌صحبت"), Button.keyboard("👤 پروفایل من")],
    [Button.keyboard("✏️ ویرایش پروفایل"), Button.keyboard("💡 سؤال روزانه")],
    [Button.keyboard("🚫 مسدودشده‌ها"), Button.keyboard("📘 راهنما")],
    [Button.keyboard("🧹 حذف حساب")]
]

CHAT_MENU = [
    [Button.keyboard("👤 مشاهده پروفایل"), Button.keyboard("⏭ نفر بعدی")],
    [Button.keyboard("🛑 پایان گفتگو"), Button.keyboard("🚨 گزارش و مسدودسازی")]
]

CANCEL_MENU = [
    [Button.keyboard("لغو")]
]


class Database:
    def __init__(self, path):
        self.path = path
        self._initialize()

    def connect(self):
        connection = sqlite3.connect(self.path, timeout=30)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    def _initialize(self):
        with closing(self.connect()) as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    display_name TEXT NOT NULL DEFAULT '',
                    age INTEGER NOT NULL DEFAULT 0,
                    city TEXT NOT NULL DEFAULT '',
                    completed INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    is_banned INTEGER NOT NULL DEFAULT 0,
                    is_deleted INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS sessions (
                    user_id TEXT PRIMARY KEY,
                    partner_id TEXT,
                    status TEXT NOT NULL DEFAULT 'idle',
                    started_at REAL,
                    FOREIGN KEY(user_id) REFERENCES users(user_id)
                );
                CREATE TABLE IF NOT EXISTS blocks (
                    owner_id TEXT NOT NULL,
                    blocked_id TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    PRIMARY KEY(owner_id, blocked_id)
                );
                CREATE TABLE IF NOT EXISTS reports (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    reporter_id TEXT NOT NULL,
                    reported_id TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS moderation (
                    user_id TEXT PRIMARY KEY,
                    report_count INTEGER NOT NULL DEFAULT 0,
                    muted_until REAL NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS idx_users_ready
                ON users(completed, is_banned, is_deleted);
                CREATE INDEX IF NOT EXISTS idx_reports_target
                ON reports(reported_id);
                CREATE TABLE IF NOT EXISTS bot_stats (
                    key TEXT PRIMARY KEY,
                    value INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS bot_settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                """
            )
            columns = {row["name"] for row in connection.execute("PRAGMA table_info(users)")}
            if "gender" not in columns:
                connection.execute("ALTER TABLE users ADD COLUMN gender TEXT NOT NULL DEFAULT ''")
            connection.execute("""
                DELETE FROM reports
                WHERE id NOT IN (
                    SELECT MIN(id) FROM reports GROUP BY reporter_id, reported_id
                )
            """)
            connection.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_reports_once
                ON reports(reporter_id, reported_id)
            """)
            connection.commit()

    def ensure_user_sync(self, user_id):
        now = time.time()
        with closing(self.connect()) as connection:
            connection.execute(
                "INSERT OR IGNORE INTO users(user_id, created_at, updated_at) VALUES(?,?,?)",
                (str(user_id), now, now)
            )
            connection.execute(
                "INSERT OR IGNORE INTO sessions(user_id, status) VALUES(?, 'idle')",
                (str(user_id),)
            )
            connection.commit()

    def get_user_sync(self, user_id):
        with closing(self.connect()) as connection:
            row = connection.execute(
                "SELECT * FROM users WHERE user_id=?",
                (str(user_id),)
            ).fetchone()
            return dict(row) if row else None

    def save_profile_sync(self, user_id, name, age, city, gender):
        now = time.time()
        with closing(self.connect()) as connection:
            connection.execute(
                """
                UPDATE users
                SET display_name=?, age=?, city=?, gender=?, completed=1, updated_at=?
                WHERE user_id=?
                """,
                (name, age, city, gender, now, str(user_id))
            )
            connection.commit()

    def update_session_sync(self, user_id, partner_id, status):
        now = time.time()
        with closing(self.connect()) as connection:
            connection.execute(
                """
                INSERT INTO sessions(user_id, partner_id, status, started_at)
                VALUES(?,?,?,?)
                ON CONFLICT(user_id) DO UPDATE SET
                partner_id=excluded.partner_id,
                status=excluded.status,
                started_at=excluded.started_at
                """,
                (str(user_id), str(partner_id) if partner_id else None, status,
                 now if status == "chatting" else None)
            )
            connection.commit()

    def get_session_sync(self, user_id):
        with closing(self.connect()) as connection:
            row = connection.execute(
                "SELECT * FROM sessions WHERE user_id=?",
                (str(user_id),)
            ).fetchone()
            return dict(row) if row else None

    def find_waiting_sync(self, user_id):
        with closing(self.connect()) as connection:
            row = connection.execute(
                """
                SELECT u.user_id
                FROM users u
                JOIN sessions s ON s.user_id=u.user_id
                LEFT JOIN moderation m ON m.user_id=u.user_id
                WHERE u.user_id<>?
                AND u.completed=1
                AND u.is_banned=0
                AND u.is_deleted=0
                AND COALESCE(m.muted_until, 0) <= ?
                AND s.status='waiting'
                AND (
                    (u.age BETWEEN 13 AND 17 AND
                     (SELECT age FROM users WHERE user_id=?) BETWEEN 13 AND 17)
                    OR
                    (u.age BETWEEN 18 AND 35 AND
                     (SELECT age FROM users WHERE user_id=?) BETWEEN 18 AND 35)
                )
                ORDER BY s.started_at ASC
                LIMIT 1
                """,
                (str(user_id), time.time(), str(user_id), str(user_id))
            ).fetchone()
            return str(row["user_id"]) if row else None

    def add_block_sync(self, owner_id, blocked_id):
        with closing(self.connect()) as connection:
            connection.execute(
                "INSERT OR IGNORE INTO blocks(owner_id, blocked_id, created_at) VALUES(?,?,?)",
                (str(owner_id), str(blocked_id), time.time())
            )
            connection.commit()

    def is_blocked_sync(self, first_id, second_id):
        with closing(self.connect()) as connection:
            row = connection.execute(
                """
                SELECT 1 FROM blocks
                WHERE (owner_id=? AND blocked_id=?)
                OR (owner_id=? AND blocked_id=?)
                LIMIT 1
                """,
                (str(first_id), str(second_id), str(second_id), str(first_id))
            ).fetchone()
            return bool(row)

    def list_blocks_sync(self, user_id):
        with closing(self.connect()) as connection:
            rows = connection.execute(
                """
                SELECT u.display_name, b.blocked_id
                FROM blocks b
                LEFT JOIN users u ON u.user_id=b.blocked_id
                WHERE b.owner_id=?
                ORDER BY b.created_at DESC
                LIMIT 30
                """,
                (str(user_id),)
            ).fetchall()
            return [dict(row) for row in rows]

    def remove_user_sync(self, user_id):
        with closing(self.connect()) as connection:
            connection.execute(
                "UPDATE users SET is_deleted=1, completed=0 WHERE user_id=?",
                (str(user_id),)
            )
            connection.execute(
                "UPDATE sessions SET partner_id=NULL, status='idle' WHERE user_id=?",
                (str(user_id),)
            )
            connection.execute(
                "DELETE FROM blocks WHERE owner_id=? OR blocked_id=?",
                (str(user_id), str(user_id))
            )
            connection.commit()

    def add_report_sync(self, reporter_id, reported_id, reason):
        now = time.time()
        with closing(self.connect()) as connection:
            try:
                connection.execute(
                    "INSERT INTO reports(reporter_id, reported_id, reason, created_at) VALUES(?,?,?,?)",
                    (str(reporter_id), str(reported_id), reason, now)
                )
            except sqlite3.IntegrityError:
                count = connection.execute(
                    "SELECT COUNT(DISTINCT reporter_id) AS n FROM reports WHERE reported_id=?",
                    (str(reported_id),)
                ).fetchone()["n"]
                return {"accepted": False, "count": int(count), "suspended_until": 0}
            count = int(connection.execute(
                "SELECT COUNT(DISTINCT reporter_id) AS n FROM reports WHERE reported_id=?",
                (str(reported_id),)
            ).fetchone()["n"])
            until = now + SUSPENSION_SECONDS if count >= REPORT_LIMIT else 0
            connection.execute(
                "INSERT INTO moderation(user_id, report_count, muted_until) VALUES(?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET report_count=excluded.report_count, "
                "muted_until=MAX(moderation.muted_until, excluded.muted_until)",
                (str(reported_id), count, until)
            )
            if until:
                connection.execute(
                    "UPDATE sessions SET status='idle', partner_id=NULL WHERE user_id=?",
                    (str(reported_id),)
                )
            connection.commit()
            return {"accepted": True, "count": count, "suspended_until": until}

    def moderation_sync(self, user_id):
        with closing(self.connect()) as connection:
            row = connection.execute(
                "SELECT * FROM moderation WHERE user_id=?",
                (str(user_id),)
            ).fetchone()
            return dict(row) if row else {"report_count": 0, "muted_until": 0}

    def ban_user_sync(self, user_id):
        until = time.time() + SUSPENSION_SECONDS
        with closing(self.connect()) as connection:
            connection.execute(
                "INSERT INTO moderation(user_id, report_count, muted_until) VALUES(?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET muted_until=excluded.muted_until",
                (str(user_id), REPORT_LIMIT, until)
            )
            connection.execute(
                "UPDATE sessions SET status='idle', partner_id=NULL WHERE user_id=?",
                (str(user_id),)
            )
            connection.commit()
        return until

    def suspension_until_sync(self, user_id):
        with closing(self.connect()) as connection:
            row = connection.execute(
                "SELECT muted_until FROM moderation WHERE user_id=?",
                (str(user_id),)
            ).fetchone()
            return float(row["muted_until"]) if row else 0.0

    def delete_waiting_sync(self, user_id):
        self.update_session_direct(user_id, None, "idle")

    def update_session_direct(self, user_id, partner_id, status):
        self.update_session_sync(user_id, partner_id, status)


db = Database(DATABASE)


def stat_add_sync(key, amount=1):
    with closing(db.connect()) as connection:
        connection.execute(
            """
            INSERT INTO bot_stats(key, value) VALUES(?,?)
            ON CONFLICT(key) DO UPDATE SET value=value+excluded.value
            """,
            (key, int(amount))
        )
        connection.commit()

def stats_sync():
    with closing(db.connect()) as connection:
        users = connection.execute(
            "SELECT COUNT(*) AS n FROM users WHERE is_deleted=0"
        ).fetchone()["n"]
        profiles = connection.execute(
            "SELECT COUNT(*) AS n FROM users WHERE completed=1 AND is_deleted=0"
        ).fetchone()["n"]
        waiting = connection.execute(
            "SELECT COUNT(*) AS n FROM sessions WHERE status='waiting'"
        ).fetchone()["n"]
        chatting = connection.execute(
            "SELECT COUNT(*) AS n FROM sessions WHERE status='chatting'"
        ).fetchone()["n"] // 2
        stats = {
            row["key"]: row["value"]
            for row in connection.execute("SELECT key, value FROM bot_stats")
        }
        reports = connection.execute(
            "SELECT COUNT(*) AS n FROM reports"
        ).fetchone()["n"]
        return {
            "users": users,
            "profiles": profiles,
            "waiting": waiting,
            "chatting": chatting,
            "messages": stats.get("messages", 0),
            "matches": stats.get("matches", 0),
            "broadcasts": stats.get("broadcasts", 0),
            "reports": reports
        }

def all_user_ids_sync():
    with closing(db.connect()) as connection:
        rows = connection.execute(
            "SELECT user_id FROM users WHERE is_deleted=0 AND is_banned=0"
        ).fetchall()
        return [str(row["user_id"]) for row in rows]

def set_setting_sync(key, value):
    with closing(db.connect()) as connection:
        connection.execute(
            """
            INSERT INTO bot_settings(key, value) VALUES(?,?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (key, str(value))
        )
        connection.commit()

def get_setting_sync(key, default=""):
    with closing(db.connect()) as connection:
        row = connection.execute(
            "SELECT value FROM bot_settings WHERE key=?",
            (key,)
        ).fetchone()
        return row["value"] if row else default

async def db_call(function, *args):
    async with db_lock:
        return await asyncio.to_thread(function, *args)


def user_id_of(message):
    sender = getattr(message, "from_user", None)
    if sender is not None and getattr(sender, "id", None) is not None:
        return str(sender.id)
    return str(getattr(message, "chat_id", ""))


def clean_text(value):
    value = str(value or "").strip()
    value = re.sub(r"\s+", " ", value)
    return value


def valid_name(value):
    value = clean_text(value)
    if not 2 <= len(value) <= PROFILE_NAME_LIMIT:
        return False
    if LINK_PATTERN.search(value) or PHONE_PATTERN.search(value):
        return False
    if any(ord(char) < 32 for char in value):
        return False
    return True


def valid_city(value):
    value = clean_text(value)
    if not 2 <= len(value) <= CITY_LIMIT:
        return False
    if LINK_PATTERN.search(value) or PHONE_PATTERN.search(value):
        return False
    if any(char.isdigit() for char in value):
        return False
    return True


def valid_age(value):
    value = clean_text(value)
    if not value.isdigit():
        return False
    age = int(value)
    return MIN_AGE <= age <= MAX_AGE


def contains_link(text):
    return bool(LINK_PATTERN.search(text or ""))


def contains_contact_details(text):
    return bool(PHONE_PATTERN.search(text or "") or USERNAME_PATTERN.search(text or ""))


def is_safe_message(text):
    text = clean_text(text)
    if not text:
        return False, "پیام خالی قابل ارسال نیست."
    if len(text) > MAX_MESSAGE:
        return False, f"پیام نباید بیشتر از {MAX_MESSAGE} نویسه باشد."
    if contains_link(text):
        return False, "ارسال لینک در این ربات غیرفعال است."
    if contains_contact_details(text):
        return False, "ارسال شماره، آیدی و اطلاعات تماس مجاز نیست."
    if INVITE_PATTERN.search(text):
        return False, "ارسال دعوت‌نامه و لینک عضویت مجاز نیست."
    return True, ""


def profile_keyboard():
    return Button.keyboard_markup(MAIN_MENU, resize_keyboard=True)


def gender_keyboard():
    return Button.keyboard_markup([
        [Button.keyboard("👧 دختر"), Button.keyboard("👦 پسر")],
        [Button.keyboard("ترجیح می‌دهم نگویم")],
        [Button.keyboard("لغو")]
    ], resize_keyboard=True)


def chat_keyboard():
    return Button.keyboard_markup(CHAT_MENU, resize_keyboard=True)


def cancel_keyboard():
    return Button.keyboard_markup(CANCEL_MENU, resize_keyboard=True)


def inline_confirm_profile():
    return Button.inline_markup([
        [Button.inline("✅ تأیید پروفایل", "profile:confirm")],
        [Button.inline("✏️ اصلاح اطلاعات", "profile:edit")]
    ])


def inline_report_menu():
    return Button.inline_markup([
        [Button.inline("مزاحمت", "report:harassment")],
        [Button.inline("محتوای نامناسب", "report:inappropriate")],
        [Button.inline("اسپم یا تبلیغ", "report:spam")],
        [Button.inline("لغو", "report:cancel")]
    ])


def inline_delete_confirm():
    return Button.inline_markup([
        [Button.inline("بله، حذف حساب", "account:delete")],
        [Button.inline("خیر", "account:keep")]
    ])


async def send(message, text, markup=None):
    try:
        await message.reply(
            text,
            reply_markup=markup,
            disable_web_page_preview=True
        )
    except Exception:
        logger.exception("message reply failed")


async def send_to(user_id, text, markup=None):
    try:
        await bot.send_message(
            chat_id=int(user_id),
            text=text,
            reply_markup=markup,
            disable_web_page_preview=True
        )
        return True
    except Exception:
        logger.exception("send message failed")
        return False


async def get_user(user_id):
    await db_call(db.ensure_user_sync, user_id)
    return await db_call(db.get_user_sync, user_id)


async def get_session(user_id):
    return await db_call(db.get_session_sync, user_id)


async def set_session(user_id, partner_id, status):
    await db_call(db.update_session_sync, user_id, partner_id, status)


async def is_user_blocked(user_id):
    user = await get_user(user_id)
    if not user:
        return True
    if user["is_banned"] or user["is_deleted"]:
        return True
    until = await db_call(db.suspension_until_sync, user_id)
    return until > time.time()


async def show_main(message, user_id):
    user = await get_user(user_id)
    if user and user["completed"]:
        await send(
            message,
            "🏠 منوی اصلی\n\nاز دکمه‌های زیر استفاده کن.",
            profile_keyboard()
        )
    else:
        await send(
            message,
            "👋 به چت ناشناس خوش اومدی.\n\n"
            "برای استفاده باید پروفایلت رو کامل کنی.\n"
            "فقط نام نمایشی، سن، جنسیت اختیاری و شهر لازم است.\n\n"
            "⚠️ نام واقعی، شماره، آدرس دقیق یا اطلاعات خصوصی وارد نکن.",
            cancel_keyboard()
        )
        await begin_profile(user_id, message)


async def begin_profile(user_id, message=None):
    user_states[user_id] = {"step": "name", "data": {}}
    text = "۱ از ۴ · نام نمایشی\\n\\nیک نام یا لقب انتخاب کن؛ از نام واقعی و اطلاعات شخصی استفاده نکن:"
    if message:
        await send(message, text, cancel_keyboard())
    else:
        await send_to(user_id, text, cancel_keyboard())


async def ask_age(user_id, message=None):
    user_states[user_id] = {
        "step": "age",
        "data": user_states.get(user_id, {}).get("data", {})
    }
    text = "۲ از ۴ · سن\\n\\nسن خودت را به عدد وارد کن."
    if message:
        await send(message, text, cancel_keyboard())
    else:
        await send_to(user_id, text, cancel_keyboard())


async def ask_gender(user_id, message=None):
    user_states[user_id] = {
        "step": "gender",
        "data": user_states.get(user_id, {}).get("data", {})
    }
    text = "۳ از ۴ · جنسیت\\n\\nیکی از گزینه‌ها را انتخاب کن:"
    if message:
        await send(message, text, gender_keyboard())
    else:
        await send_to(user_id, text, gender_keyboard())


async def ask_city(user_id, message=None):
    user_states[user_id] = {
        "step": "city",
        "data": user_states.get(user_id, {}).get("data", {})
    }
    text = "۴ از ۴ · شهر\\n\\nفقط نام شهر را وارد کن؛ نه محله، مدرسه یا آدرس دقیق."
    if message:
        await send(message, text, cancel_keyboard())
    else:
        await send_to(user_id, text, cancel_keyboard())


async def show_profile(message, user_id, own=True):
    user = await get_user(user_id)
    if not user or not user["completed"]:
        await send(message, "هنوز پروفایلت کامل نشده است.")
        return
    age_group = f"{user['age']} سال"
    city = html.escape(user["city"])
    name = html.escape(user["display_name"])
    await send(
        message,
        "👤 پروفایل\n\n"
        f"نام نمایشی: {name}\n"
        f"سن: {age_group}\n"
        f"جنسیت: {html.escape(user.get('gender') or 'ثبت نشده')}\n"
        f"شهر: {city}\n\n"
        "🔒 شناسه و اطلاعات حساب تو به طرف مقابل نمایش داده نمی‌شود."
    )


async def show_partner_profile(message, user_id):
    session = await get_session(user_id)
    if not session or session["status"] != "chatting" or not session["partner_id"]:
        await send(message, "الان داخل گفتگویی نیستی.")
        return
    partner = await get_user(session["partner_id"])
    if not partner or not partner["completed"]:
        await send(message, "پروفایل این کاربر در دسترس نیست.")
        return
    await send(
        message,
        "👤 پروفایل طرف مقابل\n\n"
        f"نام نمایشی: {html.escape(partner['display_name'])}\n"
        f"سن: {partner['age']} سال\n"
        f"جنسیت: {html.escape(partner.get('gender') or 'ثبت نشده')}\n"
        f"شهر: {html.escape(partner['city'])}\n\n"
        "این اطلاعات فقط همان چیزهایی است که کاربر در پروفایل وارد کرده."
    )


async def disconnect_user(user_id, notify=True):
    async with user_locks[user_id]:
        session = await get_session(user_id)
        if not session:
            return None
        partner_id = session.get("partner_id")
        status = session.get("status")
        await set_session(user_id, None, "idle")
        if partner_id:
            async with user_locks[str(partner_id)]:
                other = await get_session(str(partner_id))
                if other and other.get("partner_id") == str(user_id):
                    await set_session(str(partner_id), None, "idle")
                    if notify:
                        await send_to(
                            str(partner_id),
                            "گفتگو توسط طرف مقابل پایان یافت.",
                            profile_keyboard()
                        )
        return partner_id


async def mutual_blocked(first_id, second_id):
    return await db_call(db.is_blocked_sync, first_id, second_id)


async def find_partner(user_id):
    candidate = await db_call(db.find_waiting_sync, user_id)
    if not candidate:
        return None
    if await mutual_blocked(user_id, candidate):
        await set_session(candidate, None, "idle")
        return None
    candidate_user = await get_user(candidate)
    current_user = await get_user(user_id)
    if not candidate_user or not current_user:
        return None
    if candidate_user["is_banned"] or candidate_user["is_deleted"]:
        await set_session(candidate, None, "idle")
        return None
    return candidate


def daily_icebreaker():
    import datetime
    prompts = [
        "اگر می‌توانستی یک مهارت را همین امروز یاد بگیری، چه چیزی انتخاب می‌کردی؟",
        "بهترین فیلم یا کتابی که اخیراً دیدی یا خواندی چی بوده؟",
        "اگر یک روز کامل وقت آزاد داشتی، چطور می‌گذراندی؟",
        "چه چیزی همیشه حالت را بهتر می‌کند؟",
        "دوست داری امسال چه چیز تازه‌ای یاد بگیری؟"
    ]
    return prompts[datetime.date.today().toordinal() % len(prompts)]


async def start_matching(user_id, message=None):
    user = await get_user(user_id)
    if not user or not user["completed"]:
        if message:
            await begin_profile(user_id, message)
        else:
            await begin_profile(user_id)
        return
    if await is_user_blocked(user_id):
        if message:
            await send(message, "حساب کاربری در دسترس نیست.")
        return
    current = await get_session(user_id)
    if current and current["status"] == "chatting":
        if message:
            await send(message, "همین الان داخل یک گفتگو هستی.", chat_keyboard())
        return
    await set_session(user_id, None, "waiting")
    partner = await find_partner(user_id)
    if partner:
        async with user_locks[user_id]:
            async with user_locks[str(partner)]:
                first_session = await get_session(user_id)
                second_session = await get_session(partner)
                if (
                    first_session
                    and second_session
                    and first_session["status"] == "waiting"
                    and second_session["status"] == "waiting"
                ):
                    await set_session(user_id, partner, "chatting")
                    await set_session(partner, user_id, "chatting")
                    await db_call(stat_add_sync, "matches", 1)
                    await send_to(
                        user_id,
                        "🎉 یک هم‌صحبت پیدا شد!\n"
                        "گفتگو ناشناس است. برای دیدن پروفایل از دکمه مربوطه استفاده کن.\n\n"
                        f"💡 موضوع پیشنهادی امروز:\n{daily_icebreaker()}",
                        chat_keyboard()
                    )
                    await send_to(
                        partner,
                        "🎉 یک هم‌صحبت پیدا شد!\n"
                        "گفتگو ناشناس است. برای دیدن پروفایل از دکمه مربوطه استفاده کن.\n\n"
                        f"💡 موضوع پیشنهادی امروز:\n{daily_icebreaker()}",
                        chat_keyboard()
                    )
                    return
    if message:
        await send(message, "🔎 در حال پیدا کردن یک نفر... وقتی کسی پیدا شود خبر می‌دهم.", profile_keyboard())
    else:
        await send_to(user_id, "🔎 در حال پیدا کردن یک نفر... وقتی کسی پیدا شود خبر می‌دهم.", profile_keyboard())


async def stop_matching(user_id, message=None):
    session = await get_session(user_id)
    if session and session["status"] == "waiting":
        await set_session(user_id, None, "idle")
        text = "جست‌وجو متوقف شد."
    else:
        partner = await disconnect_user(user_id, True)
        text = "گفتگو پایان یافت." if partner else "گفتگوی فعالی نداری."
    if message:
        await send(message, text, profile_keyboard())
    else:
        await send_to(user_id, text, profile_keyboard())


async def relay_message(user_id, text):
    session = await get_session(user_id)
    if not session or session["status"] != "chatting" or not session["partner_id"]:
        await send_to(user_id, "برای ارسال پیام، ابتدا یک گفتگوی ناشناس شروع کن.", profile_keyboard())
        return
    partner_id = str(session["partner_id"])
    allowed, reason = is_safe_message(text)
    if not allowed:
        await send_to(user_id, f"⛔ {reason}")
        return
    if await mutual_blocked(user_id, partner_id):
        await set_session(user_id, None, "idle")
        await send_to(user_id, "این گفتگو در دسترس نیست.", profile_keyboard())
        return
    now = time.monotonic()
    if now - last_message_at[user_id] < CHAT_COOLDOWN:
        await send_to(user_id, "کمی آهسته‌تر پیام بده.")
        return
    last_message_at[user_id] = now
    success = await send_to(partner_id, f"💬 {html.escape(clean_text(text))}")
    if success:
        await db_call(stat_add_sync, "messages", 1)
    if not success:
        await send_to(user_id, "ارسال پیام انجام نشد؛ گفتگو را دوباره شروع کن.")


async def report_partner(user_id, reason):
    session = await get_session(user_id)
    if not session or session["status"] != "chatting" or not session["partner_id"]:
        await send_to(user_id, "گفتگوی فعالی برای گزارش وجود ندارد.")
        return
    partner_id = str(session["partner_id"])
    result = await db_call(db.add_report_sync, user_id, partner_id, reason)
    await db_call(db.add_block_sync, user_id, partner_id)
    await disconnect_user(user_id, True)
    if not result["accepted"]:
        await send_to(
            user_id,
            "⚠️ قبلاً این کاربر را گزارش کرده‌ای؛ گزارش تکراری ثبت نشد. "
            "کاربر برای تو مسدود باقی ماند.",
            profile_keyboard()
        )
        return
    count = result["count"]
    await send_to(
        user_id,
        f"✅ گزارش ثبت شد. گزارش‌های یکتای ثبت‌شده برای این حساب: {count}/{REPORT_LIMIT}. "
        "کاربر برای تو مسدود شد.",
        profile_keyboard()
    )
    if result["suspended_until"]:
        await send_to(
            partner_id,
            "⛔ دسترسی حساب به‌دلیل رسیدن گزارش‌های یکتا به حدنصاب، "
            "برای ۱۰ روز به‌صورت موقت تعلیق شده است. "
            "اگر فکر می‌کنی اشتباهی رخ داده، با پشتیبانی تماس بگیر.",
            None
        )


async def delete_account(user_id):
    await disconnect_user(user_id, True)
    await db_call(db.remove_user_sync, user_id)
    user_states.pop(user_id, None)
    await send_to(
        user_id,
        "اطلاعات پروفایل از دسترس خارج شد. برای استفاده دوباره /start را بزن.",
        None
    )


async def process_profile_text(message, user_id, text):
    state = user_states.get(user_id)
    if not state:
        return False
    step = state.get("step")
    value = clean_text(text)
    if value == "لغو":
        user_states.pop(user_id, None)
        await send(message, "فرایند لغو شد.", profile_keyboard())
        return True
    if step == "name":
        if not valid_name(value):
            await send(message, "نام باید ۲ تا ۲۸ نویسه باشد و نباید لینک یا شماره داشته باشد.")
            return True
        state["data"]["name"] = value
        await ask_age(user_id, message)
        return True
    if step == "age":
        if not valid_age(value):
            await send(message, "سن معتبر نیست؛ لطفاً سن را به عدد وارد کن.")
            return True
        state["data"]["age"] = int(value)
        await ask_gender(user_id, message)
        return True
    if step == "gender":
        if value not in {"👧 دختر", "👦 پسر", "دختر", "پسر", "ترجیح می‌دهم نگویم"}:
            await send(message, "لطفاً یکی از گزینه‌ها را انتخاب کن.", gender_keyboard())
            return True
        state["data"]["gender"] = (
            "دختر" if "دختر" in value else
            "پسر" if "پسر" in value else "ثبت نشده"
        )
        await ask_city(user_id, message)
        return True
    if step == "city":
        if not valid_city(value):
            await send(message, "نام شهر معتبر نیست. فقط نام شهر را بدون عدد، آدرس یا محله وارد کن.")
            return True
        state["data"]["city"] = value
        preview = (
            "📋 پیش‌نمایش پروفایل\n\n"
            f"نام: {html.escape(state['data']['name'])}\n"
            f"سن: {state['data']['age']} سال\n"
            f"جنسیت: {html.escape(state['data']['gender'])}\n"
            f"شهر: {html.escape(value)}\n\n"
            "با تأیید، این اطلاعات برای فردی که با او چت می‌کنی قابل مشاهده می‌شود."
        )
        pending_profiles[user_id] = dict(state["data"])
        user_states.pop(user_id, None)
        await send(message, preview, inline_confirm_profile())
        return True
    return False


async def process_menu_text(message, user_id, text):
    if text in {"🎲 شروع گفتگوی ناشناس", "🔎 پیدا کردن هم‌صحبت"}:
        await start_matching(user_id, message)
        return True
    if text == "👤 پروفایل من":
        await show_profile(message, user_id)
        return True
    if text == "✏️ ویرایش پروفایل":
        await begin_profile(user_id, message)
        return True
    if text == "💡 سؤال روزانه":
        import datetime
        prompts = [
            "اگر می‌توانستی یک مهارت را همین امروز یاد بگیری، چه چیزی انتخاب می‌کردی؟",
            "بهترین فیلم یا کتابی که اخیراً دیدی یا خواندی چی بوده؟",
            "اگر یک روز کامل وقت آزاد داشتی، چطور می‌گذراندی؟",
            "چه چیزی همیشه حالت را بهتر می‌کند؟",
            "دوست داری امسال چه چیز تازه‌ای یاد بگیری؟"
        ]
        index = datetime.date.today().toordinal() % len(prompts)
        await send(message, "💡 سؤال امروز NaxoChat\\n\\n" + prompts[index], profile_keyboard())
        return True
    if text == "📘 راهنما":
        await send(
            message,
            "📘 راهنمای ربات\n\n"
            "۱. پروفایل را کامل کن.\n"
            "۲. پیدا کردن هم‌صحبت را بزن.\n"
            "۳. پیام‌ها بدون نمایش شناسه منتقل می‌شوند.\n"
            "۴. برای پایان گفتگو از دکمه توقف استفاده کن.\n"
            "۵. در صورت مزاحمت، گزارش و مسدودسازی را بزن.\n\n"
            "⛔ لینک، شماره تلفن، آیدی و اطلاعات تماس ارسال نمی‌شود.\n"
            "🔒 اطلاعات خصوصی، رمز، کد ورود و آدرس دقیق را برای دیگران نفرست.",
            profile_keyboard()
        )
        return True
    if text in {"🛑 توقف گفتگو", "🛑 پایان گفتگو"}:
        await stop_matching(user_id, message)
        return True
    if text in {"👀 مشاهده پروفایل", "👤 مشاهده پروفایل"}:
        await show_partner_profile(message, user_id)
        return True
    if text == "⏭ نفر بعدی":
        await stop_matching(user_id)
        await start_matching(user_id)
        return True
    if text == "🚨 گزارش و مسدودسازی":
        await send(message, "دلیل گزارش را انتخاب کن:", inline_report_menu())
        return True
    if text == "🚫 مسدودشده‌ها":
        blocks = await db_call(db.list_blocks_sync, user_id)
        if not blocks:
            await send(message, "فهرست مسدودشده‌ها خالی است.", profile_keyboard())
        else:
            lines = []
            for item in blocks:
                label = item["display_name"] or "کاربر"
                lines.append(f"• {html.escape(label)}")
            await send(message, "🚫 فهرست مسدودشده‌ها\n\n" + "\n".join(lines), profile_keyboard())
        return True
    if text == "⚠️ گزارش مشکل":
        await send(message, "اگر داخل گفتگو هستی از دکمه گزارش و مسدودسازی استفاده کن. برای پشتیبانی با مدیر ربات تماس بگیر.")
        return True
    if text == "🧹 حذف حساب":
        await send(message, "با حذف حساب، پروفایل از دسترس خارج می‌شود. مطمئنی؟", inline_delete_confirm())
        return True
    return False


def get_sender_username(message):
    sender = getattr(message, "from_user", None)
    username = getattr(sender, "username", "") if sender else ""
    return str(username or "").lstrip("@").lower()


def is_admin_message(message, user_id):
    return (
        user_id in ADMIN_IDS
        or get_sender_username(message) == ADMIN_USERNAME.lower()
    )


async def check_channel_membership(user_id, channel):
    method = getattr(bot, "get_chat_member", None)
    if method is None:
        return None
    try:
        result = await method(chat_id=channel, user_id=int(user_id))
        status = getattr(result, "status", None)
        if status is None and isinstance(result, dict):
            status = result.get("status")
        return str(status).lower() in {"member", "administrator", "creator", "owner"}
    except Exception:
        logger.exception("channel membership check failed")
        return False


async def enforce_join(message, user_id):
    enabled = await db_call(get_setting_sync, "join_enabled", "0")
    channel = await db_call(get_setting_sync, "join_channel", "")
    join_link = await db_call(get_setting_sync, "join_link", "")
    if enabled != "1" or not channel:
        return True
    membership = await check_channel_membership(user_id, channel)
    if membership is True:
        return True
    if membership is None:
        await send(
            message,
            "⚠️ بررسی خودکار عضویت در نسخه فعلی کتابخانه ربات در دسترس نیست. "
            "مدیر باید متد get_chat_member را فعال کند."
        )
        return False
    link_text = join_link or channel
    await send(
        message,
        "🔒 برای استفاده از ربات، ابتدا باید عضو کانال اعلام‌شده شوی.\n\n"
        f"کانال: {html.escape(channel)}\n"
        f"لینک عضویت: {html.escape(link_text)}\n\n"
        "بعد از عضویت دوباره /start را بزن."
    )
    return False


async def admin_command(message, user_id, text):
    if not is_admin_message(message, user_id):
        return False
    parts = text.strip().split(maxsplit=2)
    command = parts[0].lower()

    if command in {"/stats", "/amar"}:
        data = await db_call(stats_sync)
        report = (
            "📊 آمار مدیریتی ربات\n\n"
            f"👥 کل کاربران فعال: {data['users']}\n"
            f"🪪 پروفایل‌های تکمیل‌شده: {data['profiles']}\n"
            f"💬 گفتگوهای فعال: {data['chatting']}\n"
            f"🔎 افراد در صف انتظار: {data['waiting']}\n"
            f"✉️ پیام‌های ردوبدل‌شده: {data['messages']}\n"
            f"🤝 اتصال‌های انجام‌شده: {data['matches']}\n"
            f"🚨 گزارش‌های ثبت‌شده: {data['reports']}\n"
            f"📣 پیام‌های همگانی ارسال‌شده: {data['broadcasts']}"
        )
        await send(message, report)
        return True

    if command in {"/broadcast", "/hamgani"}:
        if len(parts) < 2:
            await send(message, "روش استفاده:\n/broadcast متن پیام")
            return True
        broadcast_text = text.split(maxsplit=1)[1].strip()
        if not broadcast_text or len(broadcast_text) > 1800:
            await send(message, "متن پیام باید بین ۱ تا ۱۸۰۰ نویسه باشد.")
            return True
        targets = await db_call(all_user_ids_sync)
        await send(message, f"📣 ارسال پیام همگانی به {len(targets)} کاربر شروع شد.")
        sent = 0
        failed = 0
        for target in targets:
            if target == user_id:
                continue
            if await send_to(
                target,
                "📢 پیام مدیریت ربات\n\n" + html.escape(broadcast_text)
            ):
                sent += 1
            else:
                failed += 1
            await asyncio.sleep(0.04)
        await db_call(stat_add_sync, "broadcasts", 1)
        await send(message, f"✅ ارسال تمام شد.\nموفق: {sent}\nناموفق: {failed}")
        return True

    if command == "/join":
        if len(parts) < 2:
            enabled = await db_call(get_setting_sync, "join_enabled", "0")
            channel = await db_call(get_setting_sync, "join_channel", "")
            link = await db_call(get_setting_sync, "join_link", "")
            await send(
                message,
                "تنظیم عضویت اجباری\n"
                f"وضعیت: {'فعال' if enabled == '1' else 'غیرفعال'}\n"
                f"کانال: {channel or 'تنظیم نشده'}\n"
                f"لینک: {link or 'تنظیم نشده'}\n\n"
                "دستورات:\n"
                "/join on @ChannelUsername\n"
                "/join link https://splus.ir/...\n"
                "/join off"
            )
            return True
        action = parts[1].lower()
        if action == "on":
            if getattr(bot, "get_chat_member", None) is None:
                await send(
                    message,
                    "⚠️ در نسخه مستندشده attapy متد بررسی عضویت کانال وجود ندارد؛ "
                    "برای جلوگیری از قفل شدن کاربران، عضویت اجباری فعال نشد. "
                    "باید این بخش با API پشتیبانی‌شدهٔ سروش تکمیل شود."
                )
                return True
            if len(parts) < 3 or not parts[2].strip().startswith("@"):
                await send(message, "روش استفاده: /join on @ChannelUsername")
                return True
            channel = parts[2].strip().split()[0]
            await db_call(set_setting_sync, "join_channel", channel)
            await db_call(set_setting_sync, "join_enabled", "1")
            await send(
                message,
                f"✅ عضویت اجباری فعال شد.\nکانال: {html.escape(channel)}\n"
                "برای تنظیم لینک قابل کلیک، دستور /join link را اجرا کن."
            )
            return True
        if action == "link":
            if len(parts) < 3:
                await send(message, "روش استفاده: /join link https://...")
                return True
            link = parts[2].strip()
            if not re.match(r"^https?://", link, re.I):
                await send(message, "لینک باید با http:// یا https:// شروع شود.")
                return True
            await db_call(set_setting_sync, "join_link", link)
            await send(message, "✅ لینک عضویت ذخیره شد.")
            return True
        if action == "off":
            await db_call(set_setting_sync, "join_enabled", "0")
            await send(message, "✅ عضویت اجباری غیرفعال شد.")
            return True
        await send(message, "دستور نامعتبر است. /join را برای راهنما بزن.")
        return True

    if command in {"/admin", "/panel"}:
        await send(
            message,
            "🛠 دستورات مدیریت\n\n"
            "/stats — آمار ربات\n"
            "/broadcast متن — پیام همگانی\n"
            "/join on @Channel — فعال‌سازی عضویت اجباری\n"
            "/join link https://... — لینک عضویت\n"
            "/join off — غیرفعال‌سازی عضویت اجباری\n"
            "/join — وضعیت تنظیمات"
        )
        return True
    return False


async def handle_text(message):
    user_id = user_id_of(message)
    text = clean_text(getattr(message, "text", ""))
    if not user_id or not text:
        return
    await get_user(user_id)
    if await admin_command(message, user_id, text):
        return
    if not text.startswith(("/start", "/help", "/cancel")):
        if not await enforce_join(message, user_id):
            return
    user = await get_user(user_id)
    if user and user["is_banned"]:
        await send(message, "دسترسی این حساب متوقف شده است.")
        return
    suspended_until = await db_call(db.suspension_until_sync, user_id)
    if suspended_until > time.time():
        remaining = max(1, int((suspended_until - time.time()) / 86400) + 1)
        await send(message, f"⛔ حسابت موقتاً تعلیق شده است. حدود {remaining} روز دیگر دوباره تلاش کن.")
        return
    if text.startswith("/start"):
        if await enforce_join(message, user_id):
            await show_main(message, user_id)
        return
    if text.startswith("/help"):
        await process_menu_text(message, user_id, "📘 راهنما")
        return
    if text.startswith("/cancel"):
        user_states.pop(user_id, None)
        await send(message, "لغو شد.", profile_keyboard())
        return
    if await process_profile_text(message, user_id, text):
        return
    if not user or not user["completed"]:
        await begin_profile(user_id, message)
        return
    if await process_menu_text(message, user_id, text):
        return
    session = await get_session(user_id)
    if session and session["status"] == "chatting":
        await relay_message(user_id, text)
        return
    await send(message, "از منوی اصلی یکی از گزینه‌ها را انتخاب کن.", profile_keyboard())


async def handle_callback(callback):
    user = getattr(callback, "from_user", None)
    user_id = str(getattr(user, "id", ""))
    data = str(getattr(callback, "data", "") or "")
    if not user_id:
        await callback.answer("شناسه کاربر دریافت نشد.")
        return
    await get_user(user_id)
    if data == "profile:confirm":
        profile = pending_profiles.pop(user_id, None)
        if not profile:
            await callback.answer("پیش‌نمایش منقضی شده است.")
            return
        await db_call(
            db.save_profile_sync,
            user_id,
            profile["name"],
            profile["age"],
            profile["city"],
            profile.get("gender", "")
        )
        await callback.answer("پروفایل ذخیره شد.")
        await send_to(user_id, "✅ پروفایلت تکمیل شد. حالا می‌توانی گفتگو را شروع کنی.", profile_keyboard())
        return
    if data == "profile:edit":
        pending_profiles.pop(user_id, None)
        await callback.answer("ویرایش پروفایل")
        await begin_profile(user_id)
        return
    if data.startswith("report:"):
        reason = data.split(":", 1)[1]
        if reason == "cancel":
            await callback.answer("لغو شد.")
            await send_to(user_id, "گزارش لغو شد.", chat_keyboard())
            return
        await callback.answer("گزارش ثبت می‌شود.")
        await report_partner(user_id, reason)
        return
    if data == "account:delete":
        await callback.answer("در حال حذف حساب")
        await delete_account(user_id)
        return
    if data == "account:keep":
        await callback.answer("حساب حفظ شد.")
        await send_to(user_id, "حذف حساب لغو شد.", profile_keyboard())
        return
    await callback.answer("این دکمه معتبر نیست.")


async def queue_worker(worker_number):
    while not shutdown_event.is_set():
        try:
            item = await asyncio.wait_for(waiting_queue.get(), timeout=1)
        except asyncio.TimeoutError:
            continue
        try:
            kind, payload = item
            if kind == "text":
                await handle_text(payload)
            elif kind == "callback":
                await handle_callback(payload)
        except Exception:
            logger.exception("worker %s failed", worker_number)
        finally:
            waiting_queue.task_done()


async def enqueue(kind, payload):
    try:
        waiting_queue.put_nowait((kind, payload))
    except asyncio.QueueFull:
        if kind == "text":
            await send(payload, "ربات شلوغ است؛ چند لحظه دیگر دوباره تلاش کن.")


@bot.on_message(commands=["start"], priority=0)
async def start_command(message):
    await enqueue("text", message)


@bot.on_message(commands=["help"], priority=0)
async def help_command(message):
    await enqueue("text", message)


@bot.on_message(commands=["cancel"], priority=0)
async def cancel_command(message):
    await enqueue("text", message)


@bot.on_message(priority=50)
async def all_messages(message):
    await enqueue("text", message)


@bot.on_callback_query()
async def all_callbacks(callback):
    await enqueue("callback", callback)


async def startup():
    if not TOKEN or TOKEN.startswith("توکن_"):
        raise RuntimeError("متغیر محیطی BOT_TOKEN تنظیم نشده است.")
    for index in range(WORKERS):
        task = asyncio.create_task(queue_worker(index + 1))
        active_workers.append(task)
    logger.info("Anonymous chat bot started with %s workers", WORKERS)


async def shutdown():
    shutdown_event.set()
    for task in active_workers:
        task.cancel()
    if active_workers:
        await asyncio.gather(*active_workers, return_exceptions=True)
    await bot.close()


async def main():
    await startup()
    try:
        await bot.poll(interval=0.5, timeout=25, limit=100)
    finally:
        await shutdown()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
