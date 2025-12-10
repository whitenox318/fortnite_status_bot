import asyncio
import logging
import os
from datetime import datetime

from aiogram import Bot, Dispatcher, F, types
from aiogram.types import Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from bs4 import BeautifulSoup
import aiohttp
from dotenv import load_dotenv, find_dotenv

load_dotenv(find_dotenv())
# --- Конфигурация ---
BOT_TOKEN = os.getenv("TOKEN")
MIN_INTERVAL_MINUTES = 10
MAX_INTERVAL_MINUTES = 120
DEFAULT_INTERVAL_SECONDS = 600  # 10 минут

# Глобальный словарь для хранения состояния чатов
# Структура: {chat_id: {"message_id": int | None, "task": asyncio.Task | None, "interval_sec": int, "start_reply_id": int | None}}
chats_status_storage = {}

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# --- Машина состояний (FSM) ---

class StatusMonitorStates(StatesGroup):
    """Состояния для управления процессом ввода нового интервала."""
    waiting_for_new_interval = State()


# --- Вспомогательные функции для UI ---

def get_interval_button(current_interval_sec: int) -> InlineKeyboardMarkup:
    """Создает инлайн-клавиатуру для изменения периода."""
    current_minutes = current_interval_sec // 60
    button = InlineKeyboardButton(
        text=f"Изменить период (текущий: {current_minutes} мин)",
        callback_data="change_interval"
    )
    return InlineKeyboardMarkup(inline_keyboard=[[button]])


# --- Функции парсинга ---

FORTNITE_STATUS_URL = "https://status.epicgames.com/"


async def fetch_fortnite_status() -> str:
    """Парсит статус Fortnite с сайта status.epicgames.com."""
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(FORTNITE_STATUS_URL) as response:
                if response.status != 200:
                    return f"❌ Ошибка: Не удалось получить статус. Код: {response.status}"

                html_content = await response.text()
                soup = BeautifulSoup(html_content, 'html.parser')

                status_text = None
                status_classes = None

                fortnite_names = soup.find_all('span', string=lambda t: t and 'Fortnite' in t)

                for name_element in fortnite_names:
                    container = name_element.find_parent('div')

                    if container:
                        status_element = container.find('span', class_='component-status')

                        if status_element:
                            status_text = status_element.text.strip()
                            status_classes = status_element.get('class')
                            break

                if status_text:
                    emoji = "🎮"
                    emoji_status = "🟢"
                    if status_classes and status_classes[0]:
                        status_class_lower = status_classes[0].lower()
                        if 'operational' in status_class_lower:
                            emoji_status = "🟢"
                        elif 'degraded' in status_class_lower or 'minor' in status_class_lower:
                            emoji_status = "🟡"
                        elif 'down' in status_class_lower or 'major' in status_class_lower:
                            emoji_status = "🔴"

                    incidents = soup.find_all('div', class_='incident')
                    incident_info = ""
                    if incidents:
                        incident_info = "\n\n⚠️ Активные инциденты:\n"
                        for incident in incidents:
                            name_elem = incident.find('a', class_='incident-title')
                            status_elem = incident.find('span', class_='status-tag')
                            if name_elem and status_elem:
                                incident_info += f"- **{name_elem.text.strip()}**: `{status_elem.text.strip()}`\n"

                    return (
                        f"{emoji} Статус серверов Fortnite\n"
                        f"Статус: {emoji_status}{status_text}{emoji_status}\n"
                        f"Последнее обновление: `{datetime.now().strftime('%H:%M:%S %d.%m.%Y')}`"
                        f"{incident_info}"
                    )

                return "❓ Статус Fortnite не найден на странице. Проблема с селекторами или структурой сайта."

    except Exception as e:
        logger.error(f"Ошибка при парсинге статуса Fortnite: {e}")
        return f"❌ Произошла ошибка при парсинге данных: {e}"


# --- Вспомогательная функция для запуска/перезапуска мониторинга ---

def start_or_restart_monitor(bot: Bot, chat_id: int, new_interval_sec: int | None = None,
                             start_reply_id: int | None = None) -> None:
    """Запускает или перезапускает фоновый мониторинг для чата."""
    if chat_id in chats_status_storage and chats_status_storage[chat_id].get("task"):
        old_task = chats_status_storage[chat_id]["task"]
        if not old_task.done():
            old_task.cancel()

    interval_to_use = new_interval_sec if new_interval_sec is not None else DEFAULT_INTERVAL_SECONDS
    existing_data = chats_status_storage.get(chat_id, {})
    reply_id_to_save = start_reply_id if start_reply_id is not None else existing_data.get("start_reply_id")
    chats_status_storage[chat_id] = {
        "message_id": existing_data.get("message_id"),
        "task": None,
        "interval_sec": interval_to_use,
        "start_reply_id": reply_id_to_save,  # <-- Сохранено
    }

    task = asyncio.create_task(status_updater_task(bot, chat_id))
    chats_status_storage[chat_id]["task"] = task


# --- Периодическая задача ---

async def status_updater_task(bot: Bot, chat_id: int) -> None:
    """Периодически проверяет статус и обновляет сообщение в конкретном чате."""
    await asyncio.sleep(5)

    while True:
        try:
            current_data = chats_status_storage.get(chat_id)
            if not current_data:
                break

            new_status_text = await fetch_fortnite_status()
            current_message_id = current_data.get("message_id")
            interval_sec = current_data.get("interval_sec", DEFAULT_INTERVAL_SECONDS)

            keyboard = get_interval_button(interval_sec)

            if current_message_id is None:
                message = await bot.send_message(
                    chat_id=chat_id,
                    text=new_status_text,
                    parse_mode='Markdown',
                    reply_markup=keyboard
                )
                chats_status_storage[chat_id]["message_id"] = message.message_id

                start_reply_id = current_data.get("start_reply_id")
                if start_reply_id:
                    try:
                        await bot.delete_message(chat_id, start_reply_id)
                        # Удаляем ID из хранилища, чтобы не удалять снова
                        chats_status_storage[chat_id]["start_reply_id"] = None
                    except Exception as e:
                        logger.warning(f"Не удалось удалить сообщение-ответ /start ID {start_reply_id}: {e}")

            else:
                await bot.edit_message_text(
                    chat_id=chat_id,
                    message_id=current_message_id,
                    text=new_status_text,
                    parse_mode='Markdown',
                    reply_markup=keyboard
                )

        except Exception as e:
            logger.error(f"Ошибка в задаче обновления статуса для чата {chat_id}: {e}")
            if 'message is not found' in str(e) or 'message to edit not found' in str(e):
                chats_status_storage[chat_id]["message_id"] = None

        if asyncio.current_task().cancelled():
            break

        await asyncio.sleep(interval_sec)

    logger.info(f"Задача обновления статуса для чата {chat_id} завершена.")
    chats_status_storage.pop(chat_id, None)


# --- Обработчики команд ---

async def cmd_start(message: Message, bot: Bot) -> None:
    """Обработчик команды /start. Запускает периодическое обновление статуса."""
    chat_id = message.chat.id

    if chat_id in chats_status_storage and chats_status_storage[chat_id].get("task") and not \
    chats_status_storage[chat_id]["task"].done():
        await message.reply("✅ Обновление статуса уже запущенно для этого чата.")
        return

    reply_message = await message.reply(
        "🚀 **Мониторинг запущен!**\n"
        "Я начинаю отслеживать статус серверов Fortnite и буду **обновлять** "
        "сообщение каждые 10 минут."
    )
    start_reply_id = reply_message.message_id
    start_or_restart_monitor(bot, chat_id, start_reply_id=start_reply_id)


async def cmd_stop(message: Message) -> None:
    """Обработчик команды /stop. Останавливает периодическое обновление статуса."""
    chat_id = message.chat.id

    if chat_id in chats_status_storage:
        task = chats_status_storage[chat_id].get("task")
        message_id = chats_status_storage[chat_id].get("message_id")

        if task and not task.done():
            task.cancel()
            await message.reply("🛑 **Мониторинг остановлен.**")

            if message_id:
                try:
                    await message.bot.delete_message(chat_id, message_id)
                except Exception:
                    logger.warning(f"Не удалось удалить сообщение статуса ID {message_id}.")

            return

    await message.reply("Мониторинг статуса не запущен в этом чате.")


async def cmd_chatid(message: Message) -> None:
    """Обработчик команды /chatid, возвращает ID текущего чата."""
    chat_id = message.chat.id
    user_id = message.from_user.id if message.from_user else "Неизвестен"

    await message.reply(
        f"🗝️ **Информация о чате**\n\n"
        f"**ID этого чата:** `{chat_id}`\n"
        f"ID вашего пользователя: `{user_id}`"
    )


# --- Обработчики инлайн-кнопок (FSM) ---

async def process_change_interval_callback(callback: CallbackQuery, state: FSMContext) -> None:
    """Обрабатывает нажатие кнопки 'Изменить период'."""
    chat_id = callback.message.chat.id
    message_id = callback.message.message_id

    if chats_status_storage.get(chat_id, {}).get("message_id") != message_id:
        await callback.answer("Ошибка: Это старое сообщение.")
        return

    await state.set_state(StatusMonitorStates.waiting_for_new_interval)
    await state.update_data(original_message_id=message_id)

    await callback.message.edit_text(
        f"**Введите период проверки статуса (от {MIN_INTERVAL_MINUTES} до {MAX_INTERVAL_MINUTES} минут):**",
        parse_mode='Markdown',
        reply_markup=None
    )

    await callback.answer()


async def process_new_interval_input(message: Message, state: FSMContext, bot: Bot) -> None:
    """Обрабатывает ввод нового интервала и проверяет его."""
    chat_id = message.chat.id
    user_input = message.text

    try:
        new_interval_minutes = int(user_input)
    except ValueError:
        error_msg = await message.reply("❌ **Ошибка:** Введите целое число.")
        await asyncio.sleep(5)
        await message.bot.delete_message(chat_id, message.message_id)
        await message.bot.delete_message(chat_id, error_msg.message_id)
        return

    if not (MIN_INTERVAL_MINUTES <= new_interval_minutes <= MAX_INTERVAL_MINUTES):
        error_msg = await message.reply(
            f"❌ **Ошибка:** Период должен быть от {MIN_INTERVAL_MINUTES} до {MAX_INTERVAL_MINUTES} минут.")
        await asyncio.sleep(5)
        await message.bot.delete_message(chat_id, message.message_id)
        await message.bot.delete_message(chat_id, error_msg.message_id)
        return

    new_interval_sec = new_interval_minutes * 60

    start_or_restart_monitor(bot, chat_id, new_interval_sec)

    data = await state.get_data()
    original_message_id = data.get("original_message_id")

    await state.clear()

    await message.bot.delete_message(chat_id, message.message_id)

    if original_message_id:
        await bot.edit_message_text(
            chat_id=chat_id,
            message_id=original_message_id,
            text=f"✅ **Период обновлён!** Новый интервал: **{new_interval_minutes} минут**.\n\n"
                 f"Бот сейчас проверит статус и обновит это сообщение.",
            parse_mode='Markdown'
        )


# --- Запуск бота ---

async def main() -> None:
    """Основная функция для запуска бота."""
    if BOT_TOKEN == "ТОКЕН":
        logger.error("Пожалуйста, установите BOT_TOKEN в коде или в переменных окружения.")
        return

    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher()

    dp.message.register(cmd_start, F.text == '/start')
    dp.message.register(cmd_stop, F.text == '/stop')
    dp.message.register(cmd_chatid, F.text == '/chatid')

    dp.callback_query.register(process_change_interval_callback, F.data == "change_interval")
    dp.message.register(process_new_interval_input, StatusMonitorStates.waiting_for_new_interval)

    dp.startup.register(lambda bot, dispatcher: logger.info("Бот запущен. Мониторинг запускается по команде /start."))

    await dp.start_polling(bot, skip_updates=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Бот остановлен вручную.")