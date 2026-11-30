import asyncio
import datetime
import gc
import io
import logging
import os
import re
from typing import Dict, List, Set, Tuple

import aiosqlite
import openpyxl
import pytz
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from vkbottle import API, DocMessagesUploader
from vkbottle.bot import Bot, Message
from vkbottle.dispatch.views.bot.message import BotMessageView

# ==============================================================================
# ПАТЧ ДЛЯ VKBOTTLE: ОЧИСТКА НЕИЗВЕСТНЫХ РАЗМЕРОВ ФОТО ДО ВАЛИДАЦИИ PYDANTIC
# ==============================================================================
ALLOWED_PHOTO_SIZES = {
    "s", "m", "x", "o", "p", "q", "r", "k", "l", "y", "z", "c", "w",
    "a", "b", "e", "i", "d", "j", "temp", "h", "g", "n", "f", "max"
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

# Ваш цифровой ID ВКонтакте (можно добавить других админов через запятую)
SUPER_ADMINS = [524426501]

# ID бесед
SOURCE_CHAT_PEER_ID = 2000000015   # 1. Чат, откуда бот собирает ссылки на посты и клипы
MEMBERS_CHAT_PEER_ID = 2000000015  # 2. Чат, откуда синхронизируется список участников
ADMIN_CHAT_PEER_ID = 2000000016    # 3. Закрытый админ-чат для плановых отчётов (Ср и Вс в 21:00)

# Правила проверки
MAX_POSTS_PER_DAY = 2   # Максимум публикаций (постов + клипов суммарно) от человека в день
MIN_COMMENT_WORDS = 5   # Минимальное количество слов в комментарии
TIMEZONE = pytz.timezone("Europe/Moscow")

# Начальный список ID людей, которые НЕ участвуют в проверках
INITIAL_EXCLUDED_IDS = [
    # 111222333,
]
# ==============================================================================

logging.basicConfig(level=logging.WARNING)
logging.getLogger("vkbottle").setLevel(logging.WARNING)
logging.getLogger("aiosqlite").setLevel(logging.WARNING)

bot = Bot(token=GROUP_TOKEN)
user_api = API(token=USER_TOKEN)
doc_uploader = DocMessagesUploader(bot.api)
DB_NAME = "activity_bot.db"
db_conn: aiosqlite.Connection | None = None

# Поиск ссылок на посты (wall) и клипы (clip) с поддержкой vk.ru и vk.com
ITEM_URL_REGEX = re.compile(
    r"(https?://(?:[a-zA-Z0-9-]+\.)?vk\.(?:com|ru)/(wall|clip)(-?\d+)_(\d+)[^\s]*)"
)
SHORT_ITEM_REGEX = re.compile(r"(wall|clip)(-?\d+)_(\d+)")

TYPE_MAP = {
    "wall": "post",
    "clip": "video",
}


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

    for uid in INITIAL_EXCLUDED_IDS:
        await db_conn.execute(
            "INSERT OR IGNORE INTO excluded_users (user_id) VALUES (?)", (int(uid),)
        )

    await db_conn.commit()


def count_words(text: str) -> int:
    """Считает количество слов в комментарии (игнорируя знаки препинания и упоминания)."""
    if not text:
        return 0
    clean_text = re.sub(r"\[(?:id|club)\d+\|([^\]]+)\]", r"", text)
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
        res = await bot.api.utils.resolve_screen_name(screen_name=screen_name)
        if res and res.type.value == "user":
            return res.object_id
    except Exception as e:
        print(f"Ошибка определения ID для {raw_str}: {e}")
    return None


async def get_target_members() -> List[Dict]:
    """
    Собирает список участников из MEMBERS_CHAT_PEER_ID + extra_users минус excluded_users.
    Администраторы и создатель чата (is_admin / is_owner) автоматически исключаются из проверки.
    """
    member_ids: Set[int] = set()
    chat_admins: Set[int] = set()

    if MEMBERS_CHAT_PEER_ID != 0:
        try:
            chat_members = await bot.api.messages.get_conversation_members(
                peer_id=MEMBERS_CHAT_PEER_ID
            )
            for item in chat_members.items:
                if item.member_id > 0:
                    is_admin = bool(getattr(item, "is_admin", False) or getattr(item, "is_owner", False))
                    if is_admin:
                        chat_admins.add(item.member_id)
                    else:
                        member_ids.add(item.member_id)
        except Exception as e:
            print(f"Ошибка получения участников чата {MEMBERS_CHAT_PEER_ID}: {e}")

    cursor = await db_conn.execute("SELECT user_id FROM extra_users")
    for (uid,) in await cursor.fetchall():
        if uid not in chat_admins:
            member_ids.add(uid)

    cursor = await db_conn.execute("SELECT user_id FROM excluded_users")
    excluded = {uid for (uid,) in await cursor.fetchall()}
    final_ids = sorted(list(member_ids - excluded - chat_admins))

    if not final_ids:
        return []

    users_info = []
    for i in range(0, len(final_ids), 100):
        chunk = final_ids[i : i + 100]
        try:
            vk_users = await bot.api.users.get(user_ids=chunk)
            for u in vk_users:
                users_info.append({
                    "id": u.id,
                    "name": f"{u.first_name} {u.last_name}",
                    "url": f"https://vk.ru/id{u.id}",
                })
        except Exception as e:
            print(f"Ошибка users.get: {e}")

    return users_info


async def fetch_item_activity(item_type: str, owner_id: int, item_id: int) -> Tuple[Set[int], Set[int]]:
    """
    Проверяет лайки и комментарии для поста (item_type='post') или клипа (item_type='video').
    """
    liked_users: Set[int] = set()
    commented_users: Set[int] = set()

    try:
        likes_res = await user_api.request(
            "likes.getList",
            {
                "type": item_type,
                "owner_id": owner_id,
                "item_id": item_id,
                "count": 1000,
            },
        )
        items = likes_res.get("response", {}).get("items", [])
        liked_users.update(int(uid) for uid in items if int(uid) > 0)
    except Exception as e:
        print(f"Ошибка likes.getList для {item_type} {owner_id}_{item_id}: {e}")

    await asyncio.sleep(0.35)

    try:
        if item_type == "video":
            comm_res = await user_api.request(
                "video.getComments",
                {
                    "owner_id": owner_id,
                    "video_id": item_id,
                    "count": 100,
                    "thread_items_count": 10,
                },
            )
        else:
            comm_res = await user_api.request(
                "wall.getComments",
                {
                    "owner_id": owner_id,
                    "post_id": item_id,
                    "count": 100,
                    "thread_items_count": 10,
                },
            )

        comments = comm_res.get("response", {}).get("items", [])
        for c in comments:
            from_id = int(c.get("from_id", 0))
            if from_id > 0 and count_words(c.get("text", "")) >= MIN_COMMENT_WORDS:
                commented_users.add(from_id)

            thread_items = c.get("thread", {}).get("items", [])
            for tc in thread_items:
                t_from_id = int(tc.get("from_id", 0))
                if t_from_id > 0 and count_words(tc.get("text", "")) >= MIN_COMMENT_WORDS:
                    commented_users.add(t_from_id)
    except Exception as e:
        print(f"Ошибка получения комментариев для {item_type} {owner_id}_{item_id}: {e}")

    await asyncio.sleep(0.35)
    return liked_users, commented_users


async def generate_and_send_report(report_title: str, target_dates: List[str], destination_peer_id: int):
    """Формирует Excel-таблицу и текстовую сводку за указанные даты (YYYY-MM-DD)."""
    if not target_dates:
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
        await bot.api.messages.send(
            peer_id=destination_peer_id,
            message=f"📊 {report_title}\nЗа выбранные дни ({', '.join(target_dates)}) постов и клипов в чате не найдено.",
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
        message=f"⏳ Начинаю сбор статистики для отчёта «{report_title}» (публикаций: {len(posts)}, участников: {len(members)})...",
        random_id=0,
    )

    posts_activity = []
    for item_type, owner_id, item_id, author_id, url, date_msk in posts:
        likes, comments = await fetch_item_activity(item_type, owner_id, item_id)
        label = "Клип" if item_type == "video" else "Пост"
        posts_activity.append({
            "label": label,
            "url": url,
            "author_id": author_id,
            "date": date_msk,
            "likes": likes,
            "comments": comments,
        })

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Активность"

    headers = ["№", "Участник", "Ссылка на профиль", "Выполнено (Лайк+Комм)", "Всего к проверке", "% выполнения"]
    for idx, p in enumerate(posts_activity, start=1):
        headers.append(f"{p['label']} {idx} ({p['date']})\n{p['url']}")
    ws.append(headers)

    debtors = []
    for row_idx, member in enumerate(members, start=1):
        uid = member["id"]
        name = member["name"]
        profile_url = member["url"]

        total_required = 0
        completed_both = 0
        cells_status = []

        for p in posts_activity:
            if p["author_id"] == uid:
                cells_status.append("Автор")
                continue

            total_required += 1
            has_like = uid in p["likes"]
            has_comm = uid in p["comments"]

            if has_like and has_comm:
                completed_both += 1
                cells_status.append("✅ Лайк + Комм")
            elif has_like:
                cells_status.append("❤️ Только лайк")
            elif has_comm:
                cells_status.append(f"💬 Только комм (или <{MIN_COMMENT_WORDS} слов)")
            else:
                cells_status.append("❌ Нет")

        percent = round((completed_both / total_required * 100), 1) if total_required > 0 else 100.0
        row_data = [row_idx, name, profile_url, completed_both, total_required, f"{percent}%"] + cells_status
        ws.append(row_data)

        if completed_both < total_required:
            debtors.append(f"• [id{uid}|{name}] — {completed_both}/{total_required} ({percent}%)")

    excel_buffer = io.BytesIO()
    wb.save(excel_buffer)
    excel_bytes = excel_buffer.getvalue()
    filename = f"otchet_{target_dates[-1]}.xlsx"

    attachment = await doc_uploader.upload(
        title=filename,
        file_source=excel_bytes,
        peer_id=destination_peer_id,
    )

    text_report = (
        f"📊 {report_title}\n"
        f"📅 Даты: {', '.join(target_dates)}\n"
        f"📝 Проверено публикаций (посты + клипы): {len(posts)}\n\n"
        f"⚠️ Не выполнили полную норму (лайк + комм от {MIN_COMMENT_WORDS} слов):\n"
        + ("\n".join(debtors) if debtors else "🎉 Все участники выполнили норму на 100%!")
    )

    if len(text_report) > 3800:
        text_report = text_report[:3750] + "\n... (полный список смотрите в Excel-таблице)"

    await bot.api.messages.send(
        peer_id=destination_peer_id,
        message=text_report,
        attachment=attachment,
        random_id=0,
    )
    gc.collect()


# ==============================================================================
# ПЛАНИРОВЩИК ОТЧЁТОВ ПО РАСПИСАНИЮ (МСК)
# ==============================================================================
async def scheduled_report_wednesday(dest_id: int = ADMIN_CHAT_PEER_ID):
    """Среда 21:00: проверка за Понедельник (-2 дня) и Вторник (-1 день)."""
    now_msk = datetime.datetime.now(TIMEZONE)
    mon = (now_msk - datetime.timedelta(days=2)).strftime("%Y-%m-%d")
    tue = (now_msk - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
    if dest_id != 0:
        await generate_and_send_report("Отчёт №1 (Понедельник - Вторник)", [mon, tue], dest_id)


async def scheduled_report_sunday(dest_id: int = ADMIN_CHAT_PEER_ID):
    """Воскресенье 21:00: проверка за Четверг (-3 дня), Пятницу (-2 дня) и Субботу (-1 день)."""
    now_msk = datetime.datetime.now(TIMEZONE)
    thu = (now_msk - datetime.timedelta(days=3)).strftime("%Y-%m-%d")
    fri = (now_msk - datetime.timedelta(days=2)).strftime("%Y-%m-%d")
    sat = (now_msk - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
    if dest_id != 0:
        await generate_and_send_report("Отчёт №2 (Четверг - Суббота)", [thu, fri, sat], dest_id)


# ==============================================================================
# ОБРАБОТКА КОМАНД АДМИНИСТРАТОРА (РАБОТАЕТ И В ЛИЧКЕ, И В АДМИН-ЧАТЕ)
# ==============================================================================
async def process_admin_command(message: Message) -> bool:
    """
    Обрабатывает команды управления от SUPER_ADMINS.
    Возвращает True, если сообщение было распознано как команда.
    """
    user_id = message.from_id
    peer_id = message.peer_id
    is_private = (peer_id == user_id)
    is_admin_chat = (ADMIN_CHAT_PEER_ID != 0 and peer_id == ADMIN_CHAT_PEER_ID)

    if user_id not in SUPER_ADMINS or (not is_private and not is_admin_chat):
        return False

    # Убираем возможное упоминание бота в чате вида [club123|@bot]
    raw_text = re.sub(r"^\[(?:club|public)\d+\|[^\]]+\]\s*,?\s*", "", (message.text or "").strip())
    lower_text = raw_text.lower()

    if lower_text in ("!команды", "!помощь", "помощь", "команды", "/help"):
        await message.answer(
            "🛠 Команды управления ботом аналитики (в личке или админ-чате):\n\n"
            "1️⃣ !отчет — сформировать отчёт за текущую неделю (с Пн по сегодня)\n"
            "2️⃣ !отчет сегодня — внеочередной отчёт только за сегодняшний день\n"
            "3️⃣ !отчет 1 — сформировать Отчёт №1 (Пн-Вт)\n"
            "4️⃣ !отчет 2 — сформировать Отчёт №2 (Чт-Сб)\n"
            "5️⃣ !список — показать актуальный список проверяемых участников\n"
            "6️⃣ !исключить [ссылка или ID] — добавить человека в исключения\n"
            "7️⃣ !вернуть [ссылка или ID] — убрать человека из исключений\n"
            "8️⃣ !исключения — показать список всех исключённых людей\n"
            "9️⃣ !добавить [ссылка или ID] — вручную добавить человека в проверку\n"
            "🔟 !посты — посмотреть, сколько постов и клипов собрано по дням"
        )
        return True

    if lower_text == "!список":
        members = await get_target_members()
        if not members:
            await message.answer("Список проверяемых участников пока пуст.")
            return True
        lines = [f"{i}. [id{m['id']}|{m['name']}] (id{m['id']})" for i, m in enumerate(members, 1)]
        msg_text = f"👥 Проверяемых участников (без админов и исключений): {len(members)}\n\n" + "\n".join(lines)
        await message.answer(msg_text[:4000])
        return True

    if lower_text == "!исключения":
        cursor = await db_conn.execute("SELECT user_id FROM excluded_users")
        rows = await cursor.fetchall()
        if not rows:
            await message.answer("Список исключений пуст.")
            return True
        ids = [r[0] for r in rows]
        users = await bot.api.users.get(user_ids=ids)
        lines = [f"• [id{u.id}|{u.first_name} {u.last_name}] (id{u.id})" for u in users]
        await message.answer("🚫 Исключены из проверки:\n\n" + "\n".join(lines))
        return True

    if lower_text.startswith("!исключить "):
        arg = raw_text.split(maxsplit=1)[1]
        target_id = await resolve_user_id(arg)
        if not target_id:
            await message.answer("❌ Не удалось распознать пользователя. Укажите ссылку вида vk.ru/id... или цифровой ID.")
            return True
        await db_conn.execute("INSERT OR IGNORE INTO excluded_users (user_id) VALUES (?)", (target_id,))
        await db_conn.commit()
        await message.answer(f"✅ Пользователь [id{target_id}|id{target_id}] добавлен в исключения.")
        return True

    if lower_text.startswith("!вернуть "):
        arg = raw_text.split(maxsplit=1)[1]
        target_id = await resolve_user_id(arg)
        if not target_id:
            await message.answer("❌ Не удалось распознать пользователя.")
            return True
        await db_conn.execute("DELETE FROM excluded_users WHERE user_id = ?", (target_id,))
        await db_conn.commit()
        await message.answer(f"✅ Пользователь [id{target_id}|id{target_id}] возвращён в список проверок.")
        return True

    if lower_text.startswith("!добавить "):
        arg = raw_text.split(maxsplit=1)[1]
        target_id = await resolve_user_id(arg)
        if not target_id:
            await message.answer("❌ Не удалось распознать пользователя.")
            return True
        await db_conn.execute("INSERT OR IGNORE INTO extra_users (user_id) VALUES (?)", (target_id,))
        await db_conn.commit()
        await message.answer(f"✅ Пользователь [id{target_id}|id{target_id}] добавлен в список проверок.")
        return True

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
            return True
        lines = [f"📅 {d}: {cnt} шт." for d, cnt in rows]
        await message.answer("📥 Собранные публикации (посты + клипы) по дням:\n\n" + "\n".join(lines))
        return True

    if lower_text == "!отчет":
        now_msk = datetime.datetime.now(TIMEZONE)
        days_since_monday = now_msk.weekday()
        week_dates = [
            (now_msk - datetime.timedelta(days=i)).strftime("%Y-%m-%d")
            for i in range(days_since_monday, -1, -1)
        ]
        await generate_and_send_report("Внеочередной отчёт за текущую неделю", week_dates, peer_id)
        return True

    if lower_text == "!отчет сегодня":
        today = datetime.datetime.now(TIMEZONE).strftime("%Y-%m-%d")
        await generate_and_send_report("Внеочередной отчёт за сегодня", [today], peer_id)
        return True

    if lower_text == "!отчет 1":
        await scheduled_report_wednesday(dest_id=peer_id)
        return True

    if lower_text == "!отчет 2":
        await scheduled_report_sunday(dest_id=peer_id)
        return True

    return False


# ==============================================================================
# ЕДИНЫЙ ОБРАБОТЧИК ВСЕХ СООБЩЕНИЙ (ЛИЧНЫЕ + ЧАТЫ)
# ==============================================================================
@bot.on.message()
async def handle_all_messages(message: Message):
    if message.from_id < 0 or db_conn is None:
        return

    text = (message.text or "").strip()
    peer_id = message.peer_id
    user_id = message.from_id

    # 1. Команда !айди в любом чате для супер-админа
    if "!айди" in text.lower() and user_id in SUPER_ADMINS:
        await message.answer(f"🆔 ID этого диалога (peer_id): {peer_id}")
        return

    # 2. Команды управления (в личке с ботом или в закрытом админ-чате)
    if await process_admin_command(message):
        return

    # 3. Сбор ссылок на посты и клипы из целевого чата SOURCE_CHAT_PEER_ID
    if SOURCE_CHAT_PEER_ID == 0 or peer_id != SOURCE_CHAT_PEER_ID:
        return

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
        post_url = f"https://vk.ru/{prefix}{owner_id}_{item_id}"
    elif message.attachments:
        for att in message.attachments:
            if att.wall:
                item_type = "post"
                owner_id = att.wall.owner_id
                item_id = att.wall.id
                post_url = f"https://vk.ru/wall{owner_id}_{item_id}"
                break
            elif att.video:
                item_type = "video"
                owner_id = att.video.owner_id
                item_id = att.video.id
                post_url = f"https://vk.ru/clip{owner_id}_{item_id}"
                break

    if not item_type or not owner_id or not item_id:
        return

    now_msk = datetime.datetime.now(TIMEZONE)
    today_str = now_msk.strftime("%Y-%m-%d")

    cursor = await db_conn.execute(
        "SELECT COUNT(*) FROM collected_posts WHERE author_id = ? AND date_msk = ?",
        (user_id, today_str),
    )
    (items_today,) = await cursor.fetchone()
    if items_today >= MAX_POSTS_PER_DAY:
        print(f"Лимит {MAX_POSTS_PER_DAY} публикаций в день исчерпан для user_id={user_id}, пропущено.")
        return

    cursor = await db_conn.execute(
        "SELECT id FROM collected_posts WHERE item_type = ? AND owner_id = ? AND item_id = ? AND date_msk = ?",
        (item_type, owner_id, item_id, today_str),
    )
    if await cursor.fetchone():
        return

    await db_conn.execute(
        """
        INSERT INTO collected_posts (item_type, owner_id, item_id, author_id, url, created_at, date_msk)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (item_type, owner_id, item_id, user_id, post_url, now_msk.strftime("%Y-%m-%d %H:%M:%S"), today_str),
    )
    await db_conn.commit()
    print(f"Сохранено ({item_type}): {post_url} от {user_id} за {today_str} ({items_today + 1}/{MAX_POSTS_PER_DAY})")


async def on_startup():
    await init_db()
    scheduler = AsyncIOScheduler(timezone=TIMEZONE)
    scheduler.add_job(scheduled_report_wednesday, "cron", day_of_week="wed", hour=21, minute=0)
    scheduler.add_job(scheduled_report_sunday, "cron", day_of_week="sun", hour=21, minute=0)
    scheduler.start()
    print("Бот-аналитик запущен. Расписание: Среда 21:00 и Воскресенье 21:00 (МСК).")


if __name__ == "__main__":
    bot.on_startup.append(on_startup)
    bot.run()
