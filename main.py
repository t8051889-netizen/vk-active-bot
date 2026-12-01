import asyncio
import datetime
import gc
import io
import json
import logging
import os
import re
import time
from typing import Dict, List, Set, Tuple

import aiosqlite
import openpyxl
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
import pytz
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from vkbottle import API, DocMessagesUploader
from vkbottle.bot import Bot, Message
from vkbottle.dispatch.views.bot.message import BotMessageView
from vkbottle_types.events import GroupEventType


@classmethod
def _ignore_unknown_group_event(cls, value):
    obj = str.__new__(cls, value)
    obj._name_ = str(value).upper()
    obj._value_ = value
    return obj


GroupEventType._missing_ = _ignore_unknown_group_event

# ==============================================================================
# ПАТЧ ДЛЯ VKBOTTLE: ОЧИСТКА НОВЫХ ТИПОВ РАЗМЕРОВ ФОТО ДО ВАЛИДАЦИИ PYDANTIC
# ==============================================================================
ALLOWED_PHOTO_SIZES = {
    "s", "m", "x", "o", "p", "q", "r", "k", "l", "y", "z", "c", "w",
    "a", "b", "e", "i", "d", "j", "temp", "h", "g", "n", "f", "max",
}


def _sanitize_vk_object(obj):
    if isinstance(obj, dict):
        if "sizes" in obj and isinstance(obj["sizes"], list):
            obj["sizes"] = [
                sz for sz in obj["sizes"]
                if not isinstance(sz, dict) or sz.get("type") in ALLOWED_PHOTO_SIZES
            ]
        for v in obj.values():
            _sanitize_vk_object(v)
    elif isinstance(obj, list):
        for item in obj:
            _sanitize_vk_object(item)


_orig_get_message = BotMessageView.get_message


@staticmethod
async def _patched_get_message(event, ctx_api, replace_mention):
    _sanitize_vk_object(event)
    return await _orig_get_message(event, ctx_api, replace_mention)


BotMessageView.get_message = _patched_get_message

# ==============================================================================
# НАСТРОЙКИ БОТА
# ==============================================================================
GROUP_TOKEN = os.getenv("BOT_TOKEN") or os.getenv("GROUP_TOKEN")
USER_TOKEN = os.getenv("USER_TOKEN")

SUPER_ADMINS = [524426501]

SOURCE_CHAT_PEER_ID = 2000000015   # Чат сбора ссылок на посты и клипы
MEMBERS_CHAT_PEER_ID = 2000000015  # Чат синхронизации участников
ADMIN_CHAT_PEER_ID = 2000000016    # Закрытый админ-чат для отчётов

MAX_POSTS_PER_DAY = 2      # Базовый лимит публикаций (постов + клипов суммарно) в сутки
TOP_BONUS_POSTS = 3        # Лимит публикаций в сутки для ТОП-3 победителей недели
MIN_COMMENT_WORDS = 5      # Минимальное количество слов в комментарии
DELETE_DELAY = 120         # Через сколько секунд удалять временные уведомления в чате (2 мин)
CLEANUP_INTERVAL = 10      # Интервал проверки очереди удаления (сек)
TIMEZONE = pytz.timezone("Europe/Moscow")

# Часы работы чата (по МСК): с 09:00 до 21:00 открыто, с 21:00 до 09:00 закрыто
CHAT_OPEN_HOUR = 9
CHAT_CLOSE_HOUR = 21

# Начальный список исключённых ID
INITIAL_EXCLUDED_IDS = [
    # 111222333,
]

# --- ТЕКСТОВЫЕ СООБЩЕНИЯ БОТА ---
CHAT_CLOSE_MSG = (
    "🌙 Приём ссылок на сегодня завершён — чат уходит на ночной перерыв до 09:00 по МСК! "
    "Ночные сообщения бот бережно удалит, чтобы ленту не завалило. "
    "Самое время спокойно закрыть оставшиеся лайки и отлично отдохнуть! ✨"
)

CHAT_OPEN_MSG = (
    "☀️ Доброе утро! Чат открыт, начинаем новый день круговорота поддержки! "
    "Кидайте ссылки на свои посты и клипы и дарите ❤️ другим участникам! 🚀"
)

LIMIT_EXCEEDED_MSG = (
    "Ого, какая активность, {mention}! ⚡ На сегодня твой дневной лимит ({limit} шт. в сутки) "
    "уже выполнен. Эта ссылка пока в очередь не пойдёт, но ждём тебя со свежими постами "
    "завтра с 09:00 по МСК! ❤️✨"
)
# ==============================================================================

logging.basicConfig(level=logging.WARNING)
logging.getLogger("vkbottle").setLevel(logging.WARNING)
logging.getLogger("aiosqlite").setLevel(logging.WARNING)

bot = Bot(token=GROUP_TOKEN)
user_api = API(token=USER_TOKEN)
doc_uploader = DocMessagesUploader(bot.api)
DB_NAME = "activity_bot.db"
db_conn: aiosqlite.Connection | None = None

ITEM_URL_REGEX = re.compile(
    r"(https?://(?:[a-zA-Z0-9-]+\.)?vk\.(?:com|ru)/(wall|clip)(-?\d+)_(\d+)[^\s]*)"
)
SHORT_ITEM_REGEX = re.compile(r"(wall|clip)(-?\d+)_(\d+)")

TYPE_MAP = {
    "wall": "post",
    "clip": "video",
}


# ==============================================================================
# ТИХИЙ РЕЖИМ (RETRY ПРИ ВРЕМЕННЫХ СБОЯХ API VK)
# ==============================================================================
async def api_call_with_retry(coro_factory, retries: int = 3):
    """Выполняет запрос к API ВК с 3 попытками и экспоненциальной паузой 1 -> 2 -> 4 сек."""
    delay = 1.0
    last_exc = None
    for attempt in range(retries):
        try:
            return await coro_factory()
        except Exception as e:
            last_exc = e
            if attempt < retries - 1:
                await asyncio.sleep(delay)
                delay *= 2
    raise last_exc


# ==============================================================================
# ИНИЦИАЛИЗАЦИЯ БАЗЫ ДАННЫХ
# ==============================================================================
async def init_db():
    global db_conn
    db_conn = await aiosqlite.connect(DB_NAME)
    await db_conn.execute("PRAGMA journal_mode=WAL;")

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS collected_posts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            item_type TEXT DEFAULT 'post',
            owner_id INTEGER,
            item_id INTEGER,
            author_id INTEGER,
            url TEXT,
            created_at TEXT,
            date_msk TEXT
        )
    """)
    try:
        await db_conn.execute("ALTER TABLE collected_posts ADD COLUMN item_type TEXT DEFAULT 'post'")
    except Exception:
        pass

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS excluded_users (
            user_id INTEGER PRIMARY KEY
        )
    """)

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS extra_users (
            user_id INTEGER PRIMARY KEY
        )
    """)

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS delete_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            peer_id INTEGER,
            cmid INTEGER,
            delete_at REAL
        )
    """)

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS sent_reports (
            report_key TEXT PRIMARY KEY,
            sent_at TEXT
        )
    """)

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS weekly_top_bonus (
            user_id INTEGER PRIMARY KEY,
            expires_at REAL,
            awarded_at TEXT
        )
    """)

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS report_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            report_key TEXT,
            user_id INTEGER,
            user_name TEXT,
            completed INTEGER,
            required INTEGER,
            percent REAL,
            created_at TEXT
        )
    """)

    for uid in INITIAL_EXCLUDED_IDS:
        await db_conn.execute(
            "INSERT OR IGNORE INTO excluded_users (user_id) VALUES (?)", (int(uid),)
        )

    await db_conn.commit()


# ==============================================================================
# ФОНОВАЯ ОЧЕРЕДЬ УДАЛЕНИЯ И МОНИТОРИНГ USER_TOKEN
# ==============================================================================
async def send_temp_chat_message(peer_id: int, text: str, delay: int = DELETE_DELAY):
    """Отправляет уведомление в чат и ставит его в SQLite-очередь на автоудаление."""
    try:
        res = await api_call_with_retry(
            lambda: bot.api.messages.send(peer_id=peer_id, message=text, random_id=0)
        )
        cmid = getattr(res, "conversation_message_id", None)
        if not cmid and isinstance(res, int) and res > 0:
            msg_info = await api_call_with_retry(
                lambda: bot.api.messages.get_by_id(message_ids=[res])
            )
            if msg_info and msg_info.items:
                cmid = msg_info.items[0].conversation_message_id
        if cmid and db_conn is not None:
            await db_conn.execute(
                "INSERT INTO delete_queue (peer_id, cmid, delete_at) VALUES (?, ?, ?)",
                (peer_id, int(cmid), time.time() + delay),
            )
            await db_conn.commit()
    except Exception as e:
        print(f"Ошибка отправки временного сообщения в {peer_id}: {e}")


async def background_cleanup_loop():
    """Каждые 10 сек удаляет просроченные временные сообщения бота из SQLite-очереди."""
    while True:
        await asyncio.sleep(CLEANUP_INTERVAL)
        if db_conn is None:
            continue
        now = time.time()
        try:
            cursor = await db_conn.execute(
                "SELECT id, peer_id, cmid FROM delete_queue WHERE delete_at <= ?",
                (now,),
            )
            rows = await cursor.fetchall()
            if not rows:
                continue

            by_peer: Dict[int, List[int]] = {}
            row_ids: List[int] = []
            for row_id, peer_id, cmid in rows:
                by_peer.setdefault(peer_id, []).append(cmid)
                row_ids.append(row_id)

            for peer_id, cmids in by_peer.items():
                try:
                    await api_call_with_retry(
                        lambda p=peer_id, c=cmids: bot.api.messages.delete(
                            peer_id=p, cmids=c, delete_for_all=True
                        )
                    )
                except Exception as e:
                    print(f"Ошибка автоудаления в чате {peer_id}: {e}")

            placeholders = ",".join("?" for _ in row_ids)
            await db_conn.execute(
                f"DELETE FROM delete_queue WHERE id IN ({placeholders})", row_ids
            )
            await db_conn.commit()
        except Exception as e:
            print(f"Ошибка цикла очистки delete_queue: {e}")

async def check_user_token_health():
    """Проверяет работоспособность USER_TOKEN и при ошибке пишет в личку супер-админам."""
    try:
        users = await api_call_with_retry(lambda: user_api.users.get(user_ids=SUPER_ADMINS[:1]))
        if not users:
            raise RuntimeError("Пустой ответ от users.get")
    except Exception as e:
        alert_text = (
            f"🚨 Техническая пауза (бот-аналитик активности): похоже, у USER_TOKEN истёк срок "
            f"действия или возник сбой (ошибка: {e}). Нужно заглянуть в настройки Bothost.ru "
            f"и обновить токен, чтобы статистика снова считалась как часы! 🛠️✨"
        )
        for admin_id in SUPER_ADMINS:
            try:
                await bot.api.messages.send(peer_id=admin_id, message=alert_text, random_id=0)
            except Exception as send_err:
                print(f"Не удалось отправить тревогу админу {admin_id}: {send_err}")


# ==============================================================================
# ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ
# ==============================================================================
def is_chat_open_now(now_msk: datetime.datetime | None = None) -> bool:
    """Проверяет, открыт ли чат (с 09:00 включительно до 21:00 по МСК)."""
    if now_msk is None:
        now_msk = datetime.datetime.now(TIMEZONE)
    return CHAT_OPEN_HOUR <= now_msk.hour < CHAT_CLOSE_HOUR


def count_words(text: str) -> int:
    """Считает количество слов в комментарии (игнорируя знаки препинания и упоминания)."""
    if not text:
        return 0
    clean_text = re.sub(r"\[(?:id|club)\d+\|([^\]]+)\]", r"\1", text)
    words = re.findall(r"[а-яА-ЯёЁa-zA-Z0-9]+", clean_text)
    return len(words)


async def resolve_user_id(raw_str: str) -> int | None:
    """Превращает ссылку vk.ru/durov, vk.ru/id1 или число в цифровой user_id."""
    raw_str = raw_str.strip()
    if raw_str.isdigit():
        return int(raw_str)

    screen_name = re.sub(r"^https?://(?:m\.)?vk\.(?:com|ru)/", "", raw_str).split("?")[0].split("/")[0]
    if screen_name.startswith("id") and screen_name[2:].isdigit():
        return int(screen_name[2:])

    try:
        res = await api_call_with_retry(
            lambda: bot.api.utils.resolve_screen_name(screen_name=screen_name)
        )
        if res and res.type.value == "user":
            return res.object_id
    except Exception as e:
        print(f"Ошибка определения ID для {raw_str}: {e}")
    return None


async def is_chat_admin_or_owner(peer_id: int, user_id: int) -> bool:
    """Проверяет, является ли пользователь супер-админом, админом или создателем беседы."""
    if user_id in SUPER_ADMINS:
        return True
    try:
        chat_members = await api_call_with_retry(
            lambda: bot.api.messages.get_conversation_members(peer_id=peer_id)
        )
        for item in chat_members.items:
            if item.member_id == user_id:
                return bool(getattr(item, "is_admin", False) or getattr(item, "is_owner", False))
    except Exception as e:
        print(f"Ошибка проверки прав админа в {peer_id}: {e}")
    return False


async def get_user_daily_limit(user_id: int) -> int:
    """Возвращает дневной лимит постов для участника (3 для ТОП-3 недели, 2 для остальных)."""
    now = time.time()
    cursor = await db_conn.execute(
        "SELECT expires_at FROM weekly_top_bonus WHERE user_id = ?", (user_id,)
    )
    row = await cursor.fetchone()
    if row:
        if row[0] > now:
            return TOP_BONUS_POSTS
        await db_conn.execute("DELETE FROM weekly_top_bonus WHERE user_id = ?", (user_id,))
        await db_conn.commit()
    return MAX_POSTS_PER_DAY


async def get_target_members() -> List[Dict]:
    """Собирает список проверяемых участников (исключая админов/создателя чата и excluded_users)."""
    member_ids: Set[int] = set()

    if MEMBERS_CHAT_PEER_ID != 0:
        try:
            chat_members = await api_call_with_retry(
                lambda: bot.api.messages.get_conversation_members(peer_id=MEMBERS_CHAT_PEER_ID)
            )
            for item in chat_members.items:
                is_admin = bool(getattr(item, "is_admin", False) or getattr(item, "is_owner", False))
                if item.member_id > 0 and not is_admin:
                    member_ids.add(item.member_id)
        except Exception as e:
            print(f"Ошибка получения участников чата {MEMBERS_CHAT_PEER_ID}: {e}")

    cursor = await db_conn.execute("SELECT user_id FROM extra_users")
    for (uid,) in await cursor.fetchall():
        member_ids.add(uid)

    cursor = await db_conn.execute("SELECT user_id FROM excluded_users")
    excluded = {uid for (uid,) in await cursor.fetchall()}
    final_ids = sorted(list(member_ids - excluded))

    if not final_ids:
        return []

    users_info = []
    for i in range(0, len(final_ids), 100):
        chunk = final_ids[i : i + 100]
        try:
            vk_users = await api_call_with_retry(lambda c=chunk: bot.api.users.get(user_ids=c))
            for u in vk_users:
                users_info.append({
                    "id": u.id,
                    "name": f"{u.first_name} {u.last_name}",
                    "url": f"https://vk.ru{u.id}",
                })
        except Exception as e:
            print(f"Ошибка users.get: {e}")

    return users_info
# ==============================================================================
# УСКОРЕННЫЙ БАТЧЕВЫЙ СБОР ЛАЙКОВ И КОММЕНТАРИЕВ (EXECUTE + ПАГИНАЦИЯ)
# ==============================================================================
async def fetch_items_activity_batched(posts: List[Tuple]) -> List[Dict]:
    """
    Собирает лайки, комментарии (>= MIN_COMMENT_WORDS слов) и длину слов для списка публикаций.
    Первая страница (до 1000 лайков и 100 комментов) собирается батчами по 10 постов за 1 execute.
    """
    results: List[Dict] = []
    batch_size = 10

    for start in range(0, len(posts), batch_size):
        batch = posts[start : start + batch_size]
        js_items = [
            {
                "type": it_type,
                "owner_id": int(owner_id),
                "item_id": int(item_id),
            }
            for it_type, owner_id, item_id, _, _, _ in batch
        ]
        items_json = json.dumps(js_items, ensure_ascii=False)

        vk_script = f"""
        var items = {items_json};
        var out = [];
        var i = 0;
        while (i < items.length) {{
            var it = items[i];
            var likes = API.likes.getList({{
                "type": it.type,
                "owner_id": it.owner_id,
                "item_id": it.item_id,
                "count": 1000
            }});
            var comms = null;
            if (it.type == "video") {{
                comms = API.video.getComments({{
                    "owner_id": it.owner_id,
                    "video_id": it.item_id,
                    "count": 100,
                    "thread_items_count": 10
                }});
            }} else {{
                comms = API.wall.getComments({{
                    "owner_id": it.owner_id,
                    "post_id": it.item_id,
                    "count": 100,
                    "thread_items_count": 10
                }});
            }}
            out.push({{"likes": likes, "comms": comms}});
            i = i + 1;
        }}
        return out;
        """

        raw_res = await api_call_with_retry(
            lambda code=vk_script: user_api.request("execute", {"code": code})
        )
        batch_data = raw_res.get("response", []) if isinstance(raw_res, dict) else list(raw_res or [])

        for idx, (item_type, owner_id, item_id, author_id, url, date_msk) in enumerate(batch):
            liked_users: Set[int] = set()
            commented_users: Set[int] = set()
            words_by_user: Dict[int, int] = {}

            entry = batch_data[idx] if idx < len(batch_data) else {}
            likes_obj = entry.get("likes") or {}
            comms_obj = entry.get("comms") or {}

            # 1. Обработка лайков + пагинация (>1000)
            like_items = likes_obj.get("items", []) if isinstance(likes_obj, dict) else []
            liked_users.update(int(u) for u in like_items if int(u) > 0)
            total_likes = int(likes_obj.get("count", len(like_items))) if isinstance(likes_obj, dict) else 0

            if total_likes > 1000:
                for offset in range(1000, total_likes, 1000):
                    try:
                        more_likes = await api_call_with_retry(
                            lambda off=offset: user_api.request(
                                "likes.getList",
                                {
                                    "type": item_type,
                                    "owner_id": owner_id,
                                    "item_id": item_id,
                                    "offset": off,
                                    "count": 1000,
                                },
                            )
                        )
                        more_items = more_likes.get("response", {}).get("items", [])
                        liked_users.update(int(u) for u in more_items if int(u) > 0)
                    except Exception as e:
                        print(f"Ошибка пагинации лайков {owner_id}_{item_id}: {e}")

            # 2. Обработка комментариев + веток + пагинация (>100)
            def _parse_comments_list(c_list):
                for c in c_list:
                    from_id = int(c.get("from_id", 0))
                    w_cnt = count_words(c.get("text", ""))
                    if from_id > 0 and w_cnt >= MIN_COMMENT_WORDS:
                        commented_users.add(from_id)
                        words_by_user[from_id] = words_by_user.get(from_id, 0) + w_cnt

                    for tc in c.get("thread", {}).get("items", []):
                        t_from_id = int(tc.get("from_id", 0))
                        tw_cnt = count_words(tc.get("text", ""))
                        if t_from_id > 0 and tw_cnt >= MIN_COMMENT_WORDS:
                            commented_users.add(t_from_id)
                            words_by_user[t_from_id] = words_by_user.get(t_from_id, 0) + tw_cnt

            comm_items = comms_obj.get("items", []) if isinstance(comms_obj, dict) else []
            _parse_comments_list(comm_items)
            total_comms = int(comms_obj.get("count", len(comm_items))) if isinstance(comms_obj, dict) else 0

            if total_comms > 100:
                for offset in range(100, total_comms, 100):
                    try:
                        if item_type == "video":
                            more_c = await api_call_with_retry(
                                lambda off=offset: user_api.request(
                                    "video.getComments",
                                    {
                                        "owner_id": owner_id,
                                        "video_id": item_id,
                                        "offset": off,
                                        "count": 100,
                                        "thread_items_count": 10,
                                    },
                                )
                            )
                        else:
                            more_c = await api_call_with_retry(
                                lambda off=offset: user_api.request(
                                    "wall.getComments",
                                    {
                                        "owner_id": owner_id,
                                        "post_id": item_id,
                                        "offset": off,
                                        "count": 100,
                                        "thread_items_count": 10,
                                    },
                                )
                            )
                        _parse_comments_list(more_c.get("response", {}).get("items", []))
                    except Exception as e:
                        print(f"Ошибка пагинации комментариев {owner_id}_{item_id}: {e}")

            label = "Клип" if item_type == "video" else "Пост"
            results.append({
                "label": label,
                "url": url,
                "author_id": author_id,
                "date": date_msk,
                "likes": liked_users,
                "comments": commented_users,
                "words_by_user": words_by_user,
            })

        await asyncio.sleep(0.25)

    return results


# ==============================================================================
# ФОРМИРОВАНИЕ ОТЧЁТОВ, ТОП-3, ХРОНИЧЕСКИЕ ПРОГУЛЬЩИКИ И БЭКАПЫ
# ==============================================================================
async def send_db_backups(dest_id: int):
    """Отправляет резервные копии файлов SQLite-баз в личку супер-админу."""
    sent_any = False
    for db_file in ("activity_bot.db", "likes_bot.db"):
        if os.path.exists(db_file):
            try:
                with open(db_file, "rb") as f:
                    data = f.read()
                buf = io.BytesIO(data)
                stamp = datetime.datetime.now(TIMEZONE).strftime("%Y-%m-%d_%H-%M")
                fname = f"backup_{stamp}_{db_file}"
                buf.name = fname
                att = await doc_uploader.upload(
                    title=fname,
                    file_source=buf,
                    peer_id=dest_id,
                )
                await bot.api.messages.send(
                    peer_id=dest_id,
                    message=f"💾 Резервная копия базы данных: {db_file}",
                    attachment=att,
                    random_id=0,
                )
                sent_any = True
            except Exception as e:
                await bot.api.messages.send(
                    peer_id=dest_id,
                    message=f"⚠️ Ошибка бэкапа {db_file}: {e}",
                    random_id=0,
                )
    if not sent_any:
        await bot.api.messages.send(
            peer_id=dest_id,
            message="⚠️ Файлы баз данных для резервного копирования не найдены.",
            random_id=0,
        )


async def award_weekly_top_3(member_stats: List[Dict]):
    """Выбирает ТОП-3 участников (100% закрытых постов + макс. слов в комментах) и даёт бонус на 7 дней."""
    eligible = [
        m for m in member_stats
        if m["total_required"] > 0 and m["completed_both"] == m["total_required"]
    ]
    eligible.sort(key=lambda x: (x["total_words"], x["completed_both"]), reverse=True)
    top3 = eligible[:3]

    if not top3:
        return

    now = time.time()
    expires_at = now + 7 * 86400
    now_str = datetime.datetime.now(TIMEZONE).strftime("%Y-%m-%d %H:%M:%S")

    await db_conn.execute("DELETE FROM weekly_top_bonus")
    medals = ["🥇", "🥈", "🥉"]
    winners_lines = []

    for idx, m in enumerate(top3):
        await db_conn.execute(
            "INSERT INTO weekly_top_bonus (user_id, expires_at, awarded_at) VALUES (?, ?, ?)",
            (m["id"], expires_at, now_str),
        )
        medal = medals[idx] if idx < len(medals) else "🏅"
        winners_lines.append(
            f"{medal} [id{m['id']}|{m['name']}] — 100% закрыто ({m['total_words']} слов в комментариях)"
        )

    await db_conn.commit()

    if SOURCE_CHAT_PEER_ID != 0:
        msg = (
            "🏆 ИТОГИ НЕДЕЛИ И ТОП-3 САМЫХ АКТИВНЫХ УЧАСТНИКОВ!\n\n"
            "От всей души поздравляем наших звёздочек, которые закрыли 100% публикаций "
            "и написали самые тёплые, развёрнутые комментарии:\n"
            + "\n".join(winners_lines)
            + "\n\n🎁 Ваш бонус: на всю следующую неделю (до следующего воскресного отчёта) "
            "ваш дневной лимит увеличен с 2 до 3 публикаций в день! Вы супер, так держать! 🚀❤️"
        )
        await bot.api.messages.send(peer_id=SOURCE_CHAT_PEER_ID, message=msg, random_id=0)


async def record_history_and_check_chronic(report_key: str, member_stats: List[Dict]):
    """Сохраняет итоги отчёта в БД и присылает в админ-чат тех, кто набрал <50% два отчёта подряд."""
    now_str = datetime.datetime.now(TIMEZONE).strftime("%Y-%m-%d %H:%M:%S")
    for m in member_stats:
        await db_conn.execute(
            """
            INSERT INTO report_history (report_key, user_id, user_name, completed, required, percent, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                report_key,
                m["id"],
                m["name"],
                m["completed_both"],
                m["total_required"],
                m["percent"],
                now_str,
            ),
        )
    await db_conn.commit()

    chronic_lines = []
    for m in member_stats:
        if m["total_required"] == 0:
            continue
        cursor = await db_conn.execute(
            """
            SELECT report_key, completed, required, percent
            FROM report_history
            WHERE user_id = ? AND required > 0
            ORDER BY id DESC LIMIT 2
            """,
            (m["id"],),
        )
        last_two = await cursor.fetchall()
        if len(last_two) == 2 and last_two[0][3] < 50.0 and last_two[1][3] < 50.0:
            r1 = f"{last_two[1][1]}/{last_two[1][2]} ({last_two[1][3]}%)"
            r2 = f"{last_two[0][1]}/{last_two[0][2]} ({last_two[0][3]}%)"
            chronic_lines.append(
                f"• [id{m['id']}|{m['name']}] — прошлый отчёт: {r1}, текущий: {r2}"
            )

    if chronic_lines and ADMIN_CHAT_PEER_ID != 0:
        alert = (
            "👀 Пора обратить внимание: эти ребята немного выпали из нашего круговорота "
            "(менее 50% активности 2 отчёта подряд) и попадают в список кандидатов на исключение:\n\n"
            + "\n".join(chronic_lines)
        )
        await bot.api.messages.send(peer_id=ADMIN_CHAT_PEER_ID, message=alert, random_id=0)


async def generate_and_send_report(
    report_title: str,
    target_dates: List[str],
    destination_peer_id: int,
    is_scheduled: bool = False,
    report_key: str | None = None,
    award_top: bool = False,
):
    """Формирует цветную Excel-таблицу и текстовую сводку за указанные даты."""
    if not target_dates:
        return

    try:
        placeholders = ",".join("?" for _ in target_dates)
        cursor = await db_conn.execute(
            f"""
            SELECT COALESCE(item_type, 'post'), owner_id, item_id, author_id, url, date_msk 
            FROM collected_posts 
            WHERE date_msk IN ({placeholders})
            ORDER BY id ASC
            """,
            target_dates,
        )
        posts = await cursor.fetchall()

        if not posts:
            await bot.api.messages.send(
                peer_id=destination_peer_id,
                message=(
                    f"📊 {report_title}\n"
                    f"За выбранные дни ({', '.join(target_dates)}) постов и клипов в чате пока не было — отдыхаем! 😊"
                ),
                random_id=0,
            )
            return

        members = await get_target_members()
        if not members:
            await bot.api.messages.send(
                peer_id=destination_peer_id,
                message=f"⚠️ {report_title}: список проверяемых участников пуст (проверьте MEMBERS_CHAT_PEER_ID).",
                random_id=0,
            )
            return

        await bot.api.messages.send(
            peer_id=destination_peer_id,
            message=(
                f"⏳ Собираю статистику для отчёта «{report_title}» "
                f"(публикаций: {len(posts)}, участников: {len(members)})... Скоро всё будет готово! ✨"
            ),
            random_id=0,
        )

        posts_activity = await fetch_items_activity_batched(posts)

        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = "Активность"

        headers = ["№", "Участник", "Ссылка на профиль", "Выполнено (Лайк+Комм)", "Всего к проверке", "% выполнения"]
        for idx, p in enumerate(posts_activity, start=1):
            headers.append(f"{p['label']} {idx} ({p['date']})\n{p['url']}")
        ws.append(headers)

        header_fill = PatternFill(start_color="D9E1F2", end_color="D9E1F2", fill_type="solid")
        header_font = Font(bold=True)
        for col_idx in range(1, len(headers) + 1):
            cell = ws.cell(row=1, column=col_idx)
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        ws.row_dimensions[1].height = 42

        fill_green = PatternFill(start_color="C6EFCE", end_color="C6EFCE", fill_type="solid")
        fill_yellow = PatternFill(start_color="FFEB9C", end_color="FFEB9C", fill_type="solid")
        fill_red = PatternFill(start_color="FFC7CE", end_color="FFC7CE", fill_type="solid")
        fill_gray = PatternFill(start_color="EDEDED", end_color="EDEDED", fill_type="solid")

        debtors = []
        member_stats = []

        for row_idx, member in enumerate(members, start=1):
            uid = member["id"]
            name = member["name"]
            profile_url = member["url"]

            total_required = 0
            completed_both = 0
            total_words = 0
            cells_status = []
            cells_fills = []

            for p in posts_activity:
                if p["author_id"] == uid:
                    cells_status.append("Автор")
                    cells_fills.append(fill_gray)
                    continue

                total_required += 1
                has_like = uid in p["likes"]
                has_comm = uid in p["comments"]
                total_words += p["words_by_user"].get(uid, 0)

                if has_like and has_comm:
                    completed_both += 1
                    cells_status.append("✅ Лайк + Комм")
                    cells_fills.append(fill_green)
                elif has_like:
                    cells_status.append("❤️ Только лайк")
                    cells_fills.append(fill_yellow)
                elif has_comm:
                    cells_status.append(f"💬 Только комм (или <{MIN_COMMENT_WORDS} слов)")
                    cells_fills.append(fill_yellow)
                else:
                    cells_status.append("❌ Нет")
                    cells_fills.append(fill_red)

            percent = round((completed_both / total_required * 100), 1) if total_required > 0 else 100.0
            row_data = [row_idx, name, profile_url, completed_both, total_required, f"{percent}%"] + cells_status
            ws.append(row_data)

            excel_row = row_idx + 1
            for offset_idx, fl in enumerate(cells_fills):
                c = ws.cell(row=excel_row, column=7 + offset_idx)
                c.fill = fl
                c.alignment = Alignment(horizontal="center", vertical="center")

            if completed_both < total_required:
                debtors.append(f"• [id{uid}|{name}] — {completed_both}/{total_required} ({percent}%)")

            member_stats.append({
                "id": uid,
                "name": name,
                "completed_both": completed_both,
                "total_required": total_required,
                "percent": percent,
                "total_words": total_words,
            })

        ws.freeze_panes = "C2"
        fixed_widths = {1: 6, 2: 26, 3: 24, 4: 18, 5: 16, 6: 14}
        for col_idx in range(1, len(headers) + 1):
            col_letter = get_column_letter(col_idx)
            ws.column_dimensions[col_letter].width = fixed_widths.get(col_idx, 28)

        excel_buffer = io.BytesIO()
        wb.save(excel_buffer)
        excel_buffer.seek(0)
        filename = f"otchet_{target_dates[-1]}.xlsx"
        excel_buffer.name = filename

        upload_peer = destination_peer_id if destination_peer_id < 2000000000 else SUPER_ADMINS
        attachment = await api_call_with_retry(
            lambda: doc_uploader.upload(
                title=filename,
                file_source=excel_buffer,
                peer_id=upload_peer,
            )
        )

        text_report = (
            f"📊 {report_title}\n"
            f"📅 Даты: {', '.join(target_dates)}\n"
            f"🔎 Проверено публикаций (посты + клипы): {len(posts)}\n\n"
            f"⚠️ Немного не дотянули до полной нормы (лайк + комм от {MIN_COMMENT_WORDS} слов):\n"
            + ("\n".join(debtors) if debtors else "🎉 Ура! Все участники выполнили норму на 100%!")
        )

        if len(text_report) > 3800:
            text_report = text_report[:3750] + "\n... (полный список смотрите в Excel-таблице)"

        await api_call_with_retry(
            lambda: bot.api.messages.send(
                peer_id=destination_peer_id,
                message=text_report,
                attachment=attachment,
                random_id=0,
            )
        )

        if is_scheduled and report_key:
            await db_conn.execute(
                "INSERT OR REPLACE INTO sent_reports (report_key, sent_at) VALUES (?, ?)",
                (report_key, datetime.datetime.now(TIMEZONE).strftime("%Y-%m-%d %H:%M:%S")),
            )
            await db_conn.commit()
            await record_history_and_check_chronic(report_key, member_stats)

        if award_top:
            await award_weekly_top_3(member_stats)
            for admin_id in SUPER_ADMINS:
                await send_db_backups(admin_id)

        gc.collect()

    except Exception as e:
        await bot.api.messages.send(
            peer_id=destination_peer_id,
            message=f"⚠️ Ошибка при формировании отчёта «{report_title}»: {e}",
            random_id=0,
        )


# ==============================================================================
# НАПОМИНАНИЯ ДОЛЖНИКАМ (В 18:00), РЕЖИМ ЧАТА (09:00 / 21:00) И ПЛАНОВЫЕ ОТЧЁТЫ
# ==============================================================================
async def send_debtors_reminder(target_dates: List[str]):
    """Отправляет в основной чат напоминание должникам за 3 часа до отчёта (в 18:00 МСК)."""
    if SOURCE_CHAT_PEER_ID == 0 or not target_dates:
        return

    placeholders = ",".join("?" for _ in target_dates)
    cursor = await db_conn.execute(
        f"""
        SELECT COALESCE(item_type, 'post'), owner_id, item_id, author_id, url, date_msk 
        FROM collected_posts 
        WHERE date_msk IN ({placeholders})
        ORDER BY id ASC
        """,
        target_dates,
    )
    posts = await cursor.fetchall()
    if not posts:
        return

    members = await get_target_members()
    if not members:
        return

    posts_activity = await fetch_items_activity_batched(posts)
    debtor_mentions = []

    for m in members:
        uid = m["id"]
        req = 0
        done = 0
        for p in posts_activity:
            if p["author_id"] == uid:
                continue
                req += 1
            if uid in p["likes"] and uid in p["comments"]:
                done += 1
        if req > 0 and done < req:
            debtor_mentions.append(f"• [id{uid}|{m['name']}] ({done}/{req})")

    if debtor_mentions:
        msg = (
            "⏰ Дружеское напоминание перед итоговым отчётом в 21:00 по МСК!\n\n"
            "Ребята, до закрытия круговорота осталось всего 3 часа — проверьте свои хвостики, "
            "чтобы успеть закрыть лайки и комментарии:\n"
            + "\n".join(debtor_mentions)
            + "\n\nПосмотреть все свои незакрытые ссылки можно командой !профиль в личке с ботом. "
            "Давайте дружно всё закроем! ❤️✨"
        )
        await bot.api.messages.send(peer_id=SOURCE_CHAT_PEER_ID, message=msg[:4000], random_id=0)


async def scheduled_reminder_wednesday():
    now_msk = datetime.datetime.now(TIMEZONE)
    mon = (now_msk - datetime.timedelta(days=2)).strftime("%Y-%m-%d")
    tue = (now_msk - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
    await send_debtors_reminder([mon, tue])


async def scheduled_reminder_sunday():
    now_msk = datetime.datetime.now(TIMEZONE)
    thu = (now_msk - datetime.timedelta(days=3)).strftime("%Y-%m-%d")
    fri = (now_msk - datetime.timedelta(days=2)).strftime("%Y-%m-%d")
    sat = (now_msk - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
    await send_debtors_reminder([thu, fri, sat])


async def scheduled_chat_open():
    """Ежедневно в 09:00 МСК открывает чат для ссылок."""
    if SOURCE_CHAT_PEER_ID != 0:
        await api_call_with_retry(
            lambda: bot.api.messages.send(
                peer_id=SOURCE_CHAT_PEER_ID,
                message=CHAT_OPEN_MSG,
                random_id=0,
            )
        )


async def scheduled_chat_close():
    """Ежедневно в 21:00 МСК закрывает чат на ночной перерыв."""
    if SOURCE_CHAT_PEER_ID != 0:
        await api_call_with_retry(
            lambda: bot.api.messages.send(
                peer_id=SOURCE_CHAT_PEER_ID,
                message=CHAT_CLOSE_MSG,
                random_id=0,
            )
        )


async def scheduled_report_wednesday(dest_id: int = ADMIN_CHAT_PEER_ID, is_scheduled: bool = True):
    """Среда 21:00: проверка за Понедельник (-2 дня) и Вторник (-1 день)."""
    now_msk = datetime.datetime.now(TIMEZONE)
    mon = (now_msk - datetime.timedelta(days=2)).strftime("%Y-%m-%d")
    tue = (now_msk - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
    r_key = f"wed_{now_msk.strftime('%Y-%m-%d')}"
    if dest_id != 0:
        await generate_and_send_report(
            "Отчёт №1 (Понедельник - Вторник)",
            [mon, tue],
            dest_id,
            is_scheduled=is_scheduled,
            report_key=r_key,
            award_top=False,
        )


async def scheduled_report_sunday(dest_id: int = ADMIN_CHAT_PEER_ID, is_scheduled: bool = True):
    """Воскресенье 21:00: проверка за Четверг (-3 дня), Пятницу (-2 дня) и Субботу (-1 день)."""
    now_msk = datetime.datetime.now(TIMEZONE)
    thu = (now_msk - datetime.timedelta(days=3)).strftime("%Y-%m-%d")
    fri = (now_msk - datetime.timedelta(days=2)).strftime("%Y-%m-%d")
    sat = (now_msk - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
    r_key = f"sun_{now_msk.strftime('%Y-%m-%d')}"
    if dest_id != 0:
        await generate_and_send_report(
            "Отчёт №2 (Четверг - Суббота)",
            [thu, fri, sat],
            dest_id,
            is_scheduled=is_scheduled,
            report_key=r_key,
            award_top=is_scheduled,
        )


async def check_missed_scheduled_reports():
    """Страховка от перезагрузки Bothost.ru в 21:00: если плановый отчёт не ушёл, отправляет его."""
    now_msk = datetime.datetime.now(TIMEZONE)
    if now_msk.hour < 21:
        return

    weekday = now_msk.weekday()
    today_str = now_msk.strftime("%Y-%m-%d")

    if weekday == 2:
        r_key = f"wed_{today_str}"
        cursor = await db_conn.execute("SELECT 1 FROM sent_reports WHERE report_key = ?", (r_key,))
        if not await cursor.fetchone():
            print(f"Обнаружен пропущенный отчёт среды ({r_key}), запускаю доотправку...")
            await scheduled_report_wednesday(dest_id=ADMIN_CHAT_PEER_ID, is_scheduled=True)
    elif weekday == 6:
        r_key = f"sun_{today_str}"

        cursor = await db_conn.execute("SELECT 1 FROM sent_reports WHERE report_key = ?", (r_key,))
        if not await cursor.fetchone():
            print(f"Обнаружен пропущенный отчёт воскресенья ({r_key}), запускаю доотправку...")
            await scheduled_report_sunday(dest_id=ADMIN_CHAT_PEER_ID, is_scheduled=True)


# ==============================================================================
# ОБРАБОТЧИК СООБЩЕНИЙ (ЛИЧКА, АДМИН-ЧАТ И ЧАТ СБОРА ПОСТОВ)
# ==============================================================================
@bot.on.message()
async def handle_all_messages(message: Message):
    if message.from_id < 0 or db_conn is None:
        return

    text = (message.text or "").strip()
    lower_text = text.lower()
    peer_id = message.peer_id
    user_id = message.from_id
    cmid = message.conversation_message_id

    is_private = peer_id == user_id
    is_admin_chat = ADMIN_CHAT_PEER_ID != 0 and peer_id == ADMIN_CHAT_PEER_ID
    is_source_chat = SOURCE_CHAT_PEER_ID != 0 and peer_id == SOURCE_CHAT_PEER_ID

    # --- 1. ОБЩЕДОСТУПНАЯ КОМАНДА !профиль В ЛИЧКЕ ДЛЯ ЛЮБОГО УЧАСТНИКА ---
    if is_private and (lower_text == "!профиль" or lower_text.startswith("!профиль ")):
        target_uid = user_id
        if lower_text.startswith("!профиль ") and user_id in SUPER_ADMINS:
            arg = text.split(maxsplit=1)[1]
            resolved = await resolve_user_id(arg)
            if not resolved:
                await message.answer("❌ Не удалось распознать пользователя. Укажите ссылку или ID.")
                return
            target_uid = resolved

        now_msk = datetime.datetime.now(TIMEZONE)
        days_since_monday = now_msk.weekday()
        week_dates = [
            (now_msk - datetime.timedelta(days=i)).strftime("%Y-%m-%d")
            for i in range(days_since_monday, -1, -1)
        ]
        month_start = (now_msk - datetime.timedelta(days=30)).strftime("%Y-%m-%d")

        u_info = await api_call_with_retry(lambda: bot.api.users.get(user_ids=[target_uid]))
        u_name = f"{u_info[0].first_name} {u_info[0].last_name}" if u_info else f"id{target_uid}"
        daily_limit = await get_user_daily_limit(target_uid)

        w_placeholders = ",".join("?" for _ in week_dates)
        cur = await db_conn.execute(
            f"""
            SELECT COALESCE(item_type, 'post'), owner_id, item_id, author_id, url, date_msk
            FROM collected_posts WHERE date_msk IN ({w_placeholders}) ORDER BY id ASC
            """,
            week_dates,
        )
        week_posts = await cur.fetchall()
        my_posts_week = sum(1 for p in week_posts if p[3] == target_uid)

        cur_m = await db_conn.execute(
            """
            SELECT COALESCE(item_type, 'post'), owner_id, item_id, author_id, url, date_msk
            FROM collected_posts WHERE date_msk >= ? ORDER BY id ASC
            """,
            (month_start,),
        )
        month_posts = await cur_m.fetchall()
        my_posts_month = sum(1 for p in month_posts if p[3] == target_uid)

        await message.answer("⏳ Собираю вашу персональную статистику...")

        month_act = await fetch_items_activity_batched(month_posts) if month_posts else []
        week_urls_set = {p[4] for p in week_posts}

        req_week, done_week = 0, 0
        req_month, done_month = 0, 0
        uncompleted_urls = []

        for p in month_act:
            if p["author_id"] == target_uid:
                continue
            req_month += 1
            ok = target_uid in p["likes"] and target_uid in p["comments"]
            if ok:
                done_month += 1

            if p["url"] in week_urls_set:
                req_week += 1
                if ok:
                    done_week += 1
                else:
                    uncompleted_urls.append(p["url"])

        pct_week = round((done_week / req_week * 100), 1) if req_week > 0 else 100.0
        pct_month = round((done_month / req_month * 100), 1) if req_month > 0 else 100.0

        card = (
            f"✨ Твой профиль активности: [id{target_uid}|{u_name}]\n"
            f"🎯 Дневной лимит публикаций: {daily_limit} шт./день\n\n"
            f"📊 Успехи за эту неделю (с Пн):\n"
            f"• Выложено публикаций: {my_posts_week}\n"
            f"• Выполнено (лайк + комм): {done_week}/{req_week} ({pct_week}%)\n\n"
            f"📈 Статистика за последние 30 дней:\n"
            f"• Выложено публикаций: {my_posts_month}\n"
            f"• Выполнено (лайк + комм): {done_month}/{req_month} ({pct_month}%)\n\n"
        )
        if uncompleted_urls:
            card += f"🔍 Хвостики на этой неделе ({len(uncompleted_urls)} шт.):\n" + "\n".join(
                f"👉 {u}" for u in uncompleted_urls[:20]
            )
        else:
            card += "🎉 Супер! Все публикации этой недели закрыты на 100%! ❤️"

        await message.answer(card[:4000])
        return

    # --- 2. АДМИН-КОМАНДЫ (В ЛИЧКЕ ИЛИ В ЗАКРЫТОМ АДМИН-ЧАТЕ) ---
    if (is_private or is_admin_chat) and user_id in SUPER_ADMINS:
        if lower_text in ("!команды", "!помощь", "помощь", "команды", "/help"):
            await message.answer(
                "🛠 Команды управления ботом аналитики:\n\n"
                "1️⃣ !отчет — отчёт с Excel за текущую неделю (с Пн по сегодня)\n"
                "2️⃣ !отчет сегодня — отчёт с Excel за сегодняшний день\n"
                "3️⃣ !отчет 1 — Отчёт №1 (Пн-Вт)\n"
                "4️⃣ !отчет 2 — Отчёт №2 (Чт-Сб)\n"
                "5️⃣ !должники — быстрая текстовая сводка должников за неделю (без Excel)\n"
                "6️⃣ !топ — рейтинг ТОП-3 самых активных участников текущей недели\n"
                "7️⃣ !профиль [ссылка/ID] — статистика и долги конкретного участника\n"
                "8️⃣ !список — актуальный список проверяемых участников\n"
                "9️⃣ !исключить [ссылка/ID] — добавить человека в исключения\n"
                "🔟 !вернуть [ссылка/ID] — убрать человека из исключений\n"
                "1️⃣1️⃣ !исключения — показать список исключённых\n"
                "1️⃣2️⃣ !добавить [ссылка/ID] — вручную добавить человека в проверку\n"
                "1️⃣3️⃣ !посты — количество собранных постов и клипов по дням\n"
                "1️⃣4️⃣ !удалить_пост [ссылка] — удалить ошибочную ссылку из базы\n"
                "1️⃣5️⃣ !сброс_постов сегодня — очистить собранные ссылки за сегодня\n"
                "1️⃣6️⃣ !бэкап — скачать резервную копию базы данных (.db)"
            )
            return

        if lower_text == "!бэкап":
            await send_db_backups(user_id)
            if not is_private:
                await message.answer("💾 Резервная копия базы данных отправлена вам в личные сообщения.")
            return

        if lower_text == "!должники":
            now_msk = datetime.datetime.now(TIMEZONE)
            days_since_monday = now_msk.weekday()
            week_dates = [
                (now_msk - datetime.timedelta(days=i)).strftime("%Y-%m-%d")
                for i in range(days_since_monday, -1, -1)
            ]
            placeholders = ",".join("?" for _ in week_dates)
            cur = await db_conn.execute(
                f"""
                SELECT COALESCE(item_type, 'post'), owner_id, item_id, author_id, url, date_msk
                FROM collected_posts WHERE date_msk IN ({placeholders}) ORDER BY id ASC
                """,
                week_dates,
            )
            posts = await cur.fetchall()
            if not posts:
                await message.answer("За текущую неделю публикаций пока нет.")
                return
            members = await get_target_members()
            posts_act = await fetch_items_activity_batched(posts)
            debtors = []
            for m in members:
                uid = m["id"]
                req, done = 0, 0
                for p in posts_act:
                    if p["author_id"] == uid:
                        continue
                    req += 1
                    if uid in p["likes"] and uid in p["comments"]:
                        done += 1
                if req > 0 and done < req:
                    pct = round((done / req * 100), 1)
                    debtors.append(f"• [id{uid}|{m['name']}] — {done}/{req} ({pct}%)")

            if debtors:
                await message.answer(
                    f"⚠️ Быстрая сводка должников за неделю ({len(debtors)} чел.):\n\n"
                    + "\n".join(debtors)[:3800]
                )
            else:
                await message.answer("🎉 На данный момент должников нет — все закрыли 100% публикаций!")
            return

        if lower_text == "!топ":
            now_msk = datetime.datetime.now(TIMEZONE)
            days_since_monday = now_msk.weekday()
            week_dates = [
                (now_msk - datetime.timedelta(days=i)).strftime("%Y-%m-%d")
                for i in range(days_since_monday, -1, -1)
            ]
            placeholders = ",".join("?" for _ in week_dates)
            cur = await db_conn.execute(
                f"""
                SELECT COALESCE(item_type, 'post'), owner_id, item_id, author_id, url, date_msk
                FROM collected_posts WHERE date_msk IN ({placeholders}) ORDER BY id ASC
                """,
                week_dates,
            )
            posts = await cur.fetchall()
            if not posts:
                await message.answer("За текущую неделю публикаций пока нет.")
                return
            members = await get_target_members()
            posts_act = await fetch_items_activity_batched(posts)

            ranking = []
            for m in members:
                uid = m["id"]
                req, done, words = 0, 0, 0
                for p in posts_act:
                    if p["author_id"] == uid:
                        continue
                    req += 1
                    words += p["words_by_user"].get(uid, 0)
                    if uid in p["likes"] and uid in p["comments"]:
                        done += 1
                if req > 0 and done == req:
                    ranking.append((words, m["name"], uid))

            ranking.sort(reverse=True)
            if not ranking:
                await message.answer("Пока никто из участников не закрыл 100% публикаций этой недели.")
                return
            lines = [
                f"{idx}. [id{uid}|{name}] — 100% закрыто ({w} слов в комментариях)"
                for idx, (w, name, uid) in enumerate(ranking[:5], 1)
            ]
            await message.answer("🏆 Текущие лидеры недели (100% закрытия):\n\n" + "\n".join(lines))
            return

        if lower_text.startswith("!удалить_пост "):
            arg = text.split(maxsplit=1)[1].strip()
            m_url = SHORT_ITEM_REGEX.search(arg)
            if not m_url:
                await message.answer("❌ Укажите корректную ссылку на пост или клип (например, https://vk.ru...).")
                return
            it_type = TYPE_MAP[m_url.group(1)]
            o_id = int(m_url.group(2))
            i_id = int(m_url.group(3))
            cur = await db_conn.execute(
                "DELETE FROM collected_posts WHERE item_type = ? AND owner_id = ? AND item_id = ?",
                (it_type, o_id, i_id),
            )
            await db_conn.commit()
            await message.answer(f"🗑 Удалено записей из базы: {cur.rowcount}.")
            return

        if lower_text == "!сброс_постов сегодня":
            today_str = datetime.datetime.now(TIMEZONE).strftime("%Y-%m-%d")
            cur = await db_conn.execute("DELETE FROM collected_posts WHERE date_msk = ?", (today_str,))
            await db_conn.commit()
            await message.answer(f"🧹 База публикаций за сегодня ({today_str}) очищена (удалено: {cur.rowcount}).")
            return

        if lower_text == "!список":
            members = await get_target_members()
            if not members:
                await message.answer("Список проверяемых участников пока пуст.")
                return
            lines = [f"{i}. [id{m['id']}|{m['name']}] (id{m['id']})" for i, m in enumerate(members, 1)]
            msg_text = f"👥 Проверяемых участников: {len(members)}\n\n" + "\n".join(lines)
            await message.answer(msg_text[:4000])
            return

        if lower_text == "!исключения":
            cursor = await db_conn.execute("SELECT user_id FROM excluded_users")
            rows = await cursor.fetchall()
            if not rows:
                await message.answer("Список исключений пуст.")
                return
            ids = [r[0] for r in rows]
            users = await api_call_with_retry(lambda: bot.api.users.get(user_ids=ids))
            lines = [f"• [id{u.id}|{u.first_name} {u.last_name}] (id{u.id})" for u in users]
            await message.answer("🚫 Исключены из проверки:\n\n" + "\n".join(lines))
            return

        if lower_text.startswith("!исключить "):
            arg = text.split(maxsplit=1)[1]
            target_id = await resolve_user_id(arg)
            if not target_id:
                await message.answer("❌ Не удалось распознать пользователя. Укажите ссылку вида vk.ru/id1 или ID.")
                return
            await db_conn.execute("INSERT OR IGNORE INTO excluded_users (user_id) VALUES (?)", (target_id,))
            await db_conn.commit()
            await message.answer(f"✅ Пользователь [id{target_id}|id{target_id}] добавлен в исключения.")
            return

        if lower_text.startswith("!вернуть "):
            arg = text.split(maxsplit=1)[1]
            target_id = await resolve_user_id(arg)
            if not target_id:
                await message.answer("❌ Не удалось распознать пользователя.")
                return
            await db_conn.execute("DELETE FROM excluded_users WHERE user_id = ?", (target_id,))
            await db_conn.commit()
            await message.answer(f"✅ Пользователь [id{target_id}|id{target_id}] возвращён в список проверок.")
            return

        if lower_text.startswith("!добавить "):
            arg = text.split(maxsplit=1)[1]
            target_id = await resolve_user_id(arg)
            if not target_id:
                await message.answer("❌ Не удалось распознать пользователя.")
                return
            await db_conn.execute("INSERT OR IGNORE INTO extra_users (user_id) VALUES (?)", (target_id,))
            await db_conn.commit()
            await message.answer(f"✅ Пользователь [id{target_id}|id{target_id}] добавлен в список проверок.")
            return

        if lower_text == "!посты":
            now_msk = datetime.datetime.now(TIMEZONE)
            week_ago = (now_msk - datetime.timedelta(days=7)).strftime("%Y-%m-%d")
            cursor = await db_conn.execute(
                "SELECT date_msk, COUNT(*) FROM collected_posts WHERE date_msk >= ? GROUP BY date_msk ORDER BY date_msk ASC",
                (week_ago,),
            )
            rows = await cursor.fetchall()
            if not rows:
                await message.answer("За последние 7 дней публикаций не собрано.")
                return
            lines = [f"📅 {d}: {cnt} шт." for d, cnt in rows]
            await message.answer("📥 Собранные публикации (посты + клипы) по дням:\n\n" + "\n".join(lines))
            return

        if lower_text == "!отчет":
            now_msk = datetime.datetime.now(TIMEZONE)
            days_since_monday = now_msk.weekday()
            week_dates = [
                (now_msk - datetime.timedelta(days=i)).strftime("%Y-%m-%d")
                for i in range(days_since_monday, -1, -1)
            ]
            await generate_and_send_report("Внеочередной отчёт за текущую неделю", week_dates, peer_id)
            return

        if lower_text == "!отчет сегодня":
            today = datetime.datetime.now(TIMEZONE).strftime("%Y-%m-%d")
            await generate_and_send_report("Внеочередной отчёт за сегодня", [today], peer_id)
            return

        if lower_text in ("!отчет 1", "!отчет1"):
            await scheduled_report_wednesday(dest_id=peer_id, is_scheduled=False)
            return

        if lower_text in ("!отчет 2", "!отчет2"):
            await scheduled_report_sunday(dest_id=peer_id, is_scheduled=False)
            return

    # --- 3. ОБРАБОТКА СООБЩЕНИЙ В ЧАТЕ СБОРА ПОСТОВ (SOURCE_CHAT_PEER_ID) ---
    if not is_source_chat:
        return

    now_msk = datetime.datetime.now(TIMEZONE)

    # Ночной режим работы чата (с 21:00 до 09:00 МСК): удаляем все сообщения не-админов
    if not is_chat_open_now(now_msk):
        if not await is_chat_admin_or_owner(peer_id, user_id):
            if cmid:
                try:
                    await api_call_with_retry(
                        lambda: bot.api.messages.delete(
                            peer_id=peer_id, cmids=[cmid], delete_for_all=True
                        )
                    )
                except Exception as e:
                    print(f"Не удалось удалить ночное сообщение (cmid={cmid}): {e}")
        return

    # Поиск ссылок на посты (wall) и клипы (clip)
    full_match = ITEM_URL_REGEX.search(text)
    short_match = SHORT_ITEM_REGEX.search(text)

    item_type, owner_id, item_id, post_url = None, None, None, None

    if full_match:
        post_url = full_match.group(1)
        prefix = full_match.group(2)
        item_type = TYPE_MAP[prefix]
        owner_id = int(full_match.group(3))
        item_id = int(full_match.group(4))
    elif short_match:
        prefix = short_match.group(1)
        item_type = TYPE_MAP[prefix]
        owner_id = int(short_match.group(2))
        item_id = int(short_match.group(3))
        post_url = f"https://vk.ru{prefix}{owner_id}_{item_id}"
    elif message.attachments:
        for att in message.attachments:
            if att.wall:
                item_type = "post"
                owner_id = att.wall.owner_id
                item_id = att.wall.id
                post_url = f"https://vk.ru{owner_id}_{item_id}"
                break
            elif att.video:
                item_type = "video"
                owner_id = att.video.owner_id
                item_id = att.video.id
                post_url = f"https://vk.ruclip{owner_id}_{item_id}"
                break

    if not item_type or not owner_id or not item_id:
        return

    today_str = now_msk.strftime("%Y-%m-%d")

    # Проверка дубликата этой же ссылки за сегодня
    cursor = await db_conn.execute(
        "SELECT id FROM collected_posts WHERE item_type = ? AND owner_id = ? AND item_id = ? AND date_msk = ?",
        (item_type, owner_id, item_id, today_str),
    )
    if await cursor.fetchone():
        return

    # Проверка индивидуального дневного лимита (2 по умолчанию, 3 для ТОП-3 недели)
    user_limit = await get_user_daily_limit(user_id)
    cursor = await db_conn.execute(
        "SELECT COUNT(*) FROM collected_posts WHERE author_id = ? AND date_msk = ?",
        (user_id, today_str),
    )
    (items_today,) = await cursor.fetchone()

    if items_today >= user_limit:
        try:
            u_res = await api_call_with_retry(lambda: bot.api.users.get(user_ids=[user_id]))
            mention = f"[id{user_id}|{u_res[0].first_name} {u_res[0].last_name}]" if u_res else f"[id{user_id}|Участник]"
        except Exception:
            mention = f"[id{user_id}|Участник]"

        warn_text = LIMIT_EXCEEDED_MSG.format(mention=mention, limit=user_limit)
        await send_temp_chat_message(peer_id, warn_text, delay=DELETE_DELAY)
        return

    await db_conn.execute(
        """
        INSERT INTO collected_posts (item_type, owner_id, item_id, author_id, url, created_at, date_msk)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (item_type, owner_id, item_id, user_id, post_url, now_msk.strftime("%Y-%m-%d %H:%M:%S"), today_str),
    )

    await db_conn.commit()
    print(f"Сохранено ({item_type}): {post_url} от {user_id} за {today_str} ({items_today + 1}/{user_limit})")


# ==============================================================================
# ЗАПУСК БОТА И ПЛАНИРОВЩИКА ЗАДАЧ
# ==============================================================================
async def on_startup():
    await init_db()
    await check_user_token_health()

    asyncio.create_task(background_cleanup_loop())

    scheduler = AsyncIOScheduler(timezone=TIMEZONE)

    # Ежедневный режим работы чата (09:00 открытие, 21:00 закрытие)
    scheduler.add_job(scheduled_chat_open, "cron", hour=CHAT_OPEN_HOUR, minute=0)
    scheduler.add_job(scheduled_chat_close, "cron", hour=CHAT_CLOSE_HOUR, minute=0)

    # Напоминания должникам в 18:00 по МСК (Ср и Вс)
    scheduler.add_job(scheduled_reminder_wednesday, "cron", day_of_week="wed", hour=18, minute=0)
    scheduler.add_job(scheduled_reminder_sunday, "cron", day_of_week="sun", hour=18, minute=0)

    # Итоговые отчёты в 21:00 по МСК (Ср и Вс)
    scheduler.add_job(scheduled_report_wednesday, "cron", day_of_week="wed", hour=21, minute=0)
    scheduler.add_job(scheduled_report_sunday, "cron", day_of_week="sun", hour=21, minute=0)

    # Ежедневная проверка валидности USER_TOKEN (в 10:00 по МСК)
    scheduler.add_job(check_user_token_health, "cron", hour=10, minute=0)

    scheduler.start()

    # Проверка, не был ли пропущен отчёт 21:00 из-за перезагрузки хостинга
    await check_missed_scheduled_reports()

    print("Бот-аналитик запущен со всеми модулями (режим чата 09:00-21:00, execute-батчи, ТОП-3 недели).")


if __name__ == "__main__":
    bot.loop_wrapper.on_startup.append(on_startup())
    bot.run_forever()
