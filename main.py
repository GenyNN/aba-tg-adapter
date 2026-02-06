import json
import logging
import asyncio
import os
from datetime import datetime
from contextlib import asynccontextmanager

import aio_pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from telethon import TelegramClient, functions, types, events  # ПРОВЕРЬТЕ ЭТУ СТРОКУ
from telethon.errors import FloodWaitError
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Настройки
API_ID = int(os.getenv("TELEGRAM_API_ID"))
API_HASH = os.getenv("TELEGRAM_API_HASH")
SESSION_NAME = os.getenv("TELEGRAM_SESSION_NAME", "aba_tg_adapter")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://127.0.0.1/")

# Инициализация клиента без .start()
client = TelegramClient(SESSION_NAME, API_ID, API_HASH)

# Временное хранилище задач на напоминание
# Структура: {phone: {"last_msg_id": int, "sent_at": datetime, "text": str, "is_answered": bool}}
pending_reminders = {}


async def check_read_status(phone: str, message_id: int):
    """Проверяет, прочитано ли конкретное сообщение."""
    try:
        # check
        entity = await client.get_input_entity(phone)
        async for dialog in client.iter_dialogs(limit=20):
            if dialog.id == entity.user_id:
                # Если ID нашего сообщения меньше или равно ID последнего прочитанного пользователем
                return message_id <= dialog.read_outbox_max_id
    except Exception as e:
        logger.error(f"Error checking read status for {phone}: {e}")
    return False


@client.on(events.NewMessage(incoming=True))
async def handle_incoming_message(event):
    """Если пользователь ответил, помечаем задачу как завершенную."""
    if event.is_private:
        sender = await event.get_sender()
        if sender and sender.phone:
            phone = f"+{sender.phone}" if not sender.phone.startswith('+') else sender.phone
            if phone in pending_reminders:
                await send_telegram_message(phone, f"Спасибо за ответ!")
                logger.info(f"User {phone} answered. Stopping reminders.")
                pending_reminders[phone]["is_answered"] = True


async def reminder_scheduler():
    """Фоновая задача, проверяющая необходимость повторного сообщения каждые 5 минут."""
    while True:
        await asyncio.sleep(185)  # Проверка раз в 5 минут
        now = datetime.now()
        to_delete = []

        for phone, data in list(pending_reminders.items()):
            # Если ответил — удаляем из списка слежения
            if data["is_answered"]:
                to_delete.append(phone)
                continue

            # Проверяем, прошел ли час
            if now - data["sent_at"] > timedelta(minutes=3):  # timedelta(hours=1):
                is_read = await check_read_status(phone, data["last_msg_id"])

                # Если прочитал, но не ответил ИЛИ не прочитал вовсе (условие на ваш выбор)
                # Здесь: шлем напоминание, если еще не было ответа

                #reminder_text = f"{data['text']}"
                logger.info(f"Sending reminder to {phone}")
                # нужно отправить сообщение с подтверждением
                await send_telegram_message_with_confirmation(phone, f"{data['text']}")
                # await send_telegram_message_with_confirmation(phone, f"Напоминание: {reminder_text}")

                # Чтобы не слать напоминание вечно, удаляем после первого ремайндера
                # Или обновляем sent_at, чтобы прислать еще через час

                # to_delete.append(phone)

        for phone in to_delete:
            pending_reminders.pop(phone, None)


async def send_telegram_message(phone: str, text: str, client_name: str = "", client_surname: str = ""):
    """Логика отправки сообщения с обработкой отсутствующего контакта."""
    try:
        # Пытаемся отправить напрямую (если контакт уже был в истории)
        await client.send_message(phone, text)
        logger.info(f"Successfully sent message to {phone}")
    except ValueError:
        # Если номер не найден в сущностях (entities)
        logger.info(f"Phone {phone} not found in entities. Attempting to import contact...")
        try:
            # Импортируем контакт в записную книжку Telegram
            contact = types.InputPhoneContact(client_id=0, phone=phone, first_name=client_name,
                                              last_name=client_surname)
            result = await client(functions.contacts.ImportContactsRequest([contact]))

            if result.users:
                # Если импорт прошел успешно, отправляем по объекту пользователя
                user = result.users[0]
                await client.send_message(user, text)
                logger.info(f"Sent message to {phone} after contact import")
            else:
                logger.error(f"Failed to import contact {phone}. User might not be on Telegram.")
        except Exception as e:
            logger.error(f"Error during contact import for {phone}: {e}")
    except FloodWaitError as e:
        logger.warning(f"Flood wait for {e.seconds} seconds. Waiting...")
        await asyncio.sleep(e.seconds)
        await send_telegram_message(phone, text)
    except Exception as e:
        logger.error(f"General error sending to {phone}: {e}")


async def send_telegram_message_with_confirmation(phone: str, text: str, client_name: str = "",
                                                  client_surname: str = ""):
    """Логика отправки с сохранением ID сообщения для трекинга."""
    msg_id = None
    #
    try:
        sent_msg = await client.send_message(phone, text)
        msg_id = sent_msg.id
        logger.info(f"Successfully sent message to {phone}")
    except ValueError:
        logger.info(f"Phone {phone} not found. Importing...")
        try:
            # try fill contact data
            contact = types.InputPhoneContact(client_id=0, phone=phone, first_name=client_name,
                                              last_name=client_surname)
            result = await client(functions.contacts.ImportContactsRequest([contact]))
            if result.users:
                sent_msg = await client.send_message(result.users[0], text)
                msg_id = sent_msg.id
        except Exception as e:
            logger.error(f"Import failed: {e}")

    # Сохраняем данные для планировщика напоминаний
    if msg_id:
        pending_reminders[phone] = {
            "last_msg_id": msg_id,
            "sent_at": datetime.now(),
            "text": text,
            "is_answered": False
        }


async def consume_rabbitmq():
    """Асинхронный воркер для RabbitMQ."""
    while True:
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            async with connection:
                channel = await connection.channel()
                queue = await channel.declare_queue('telegram_tasks', durable=True)

                logger.info(' [*] Waiting for messages in RabbitMQ...')

                async with queue.iterator() as queue_iter:
                    async for message in queue_iter:
                        async with message.process():
                            try:
                                data = json.loads(message.body)
                                logger.info(f"Received: {json.dumps(data, indent=2)}")

                                meta = data.get("meta", {})
                                target = data.get("target", {})
                                content = data.get("content", {})

                                phone = target.get("phone")
                                client_name = target.get("client_name")
                                client_surname = target.get("client_surname")
                                text = content.get("text")
                                message_type = target.get("type")

                                # Template replacement logic
                                if text:
                                    salon_name = meta.get("salon_name", "")
                                    timestamp_schedule = meta.get("timestamp_schedule")
                                    timename_schedule = ""

                                    if timestamp_schedule:
                                        try:
                                            # Parse ISO format and format to readable string
                                            dt = datetime.fromisoformat(timestamp_schedule.replace("Z", "+00:00"))
                                            timename_schedule = dt.strftime("%d.%m.%Y в %H:%M")
                                        except ValueError:
                                            logger.error(f"Invalid timestamp format: {timestamp_schedule}")
                                            timename_schedule = str(timestamp_schedule)

                                    text = text.replace("{client_name}", str(client_name))
                                    text = text.replace("{salon_name}", str(salon_name))
                                    text = text.replace("{timename_schedule}", timename_schedule)

                                if phone and text:
                                    if message_type == "base_greeting":
                                        await send_telegram_message(phone, text, client_name, client_surname)
                                    if message_type == "base_confirmation":
                                        await send_telegram_message_with_confirmation(phone, text, client_name,
                                                                                      client_surname)
                                else:
                                    logger.warning("Missing phone or text in message")
                            except Exception as e:
                                logger.error(f"Error processing message: {e}")
        except Exception as e:
            logger.error(f"RabbitMQ connection lost. Retrying in 5 seconds... ({e})")
            await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 1. Запуск Telegram
    logger.info("Connecting to Telegram...")
    await client.connect()

    # Проверка авторизации (если не авторизован, нужно запустить login.py)
    if not await client.is_user_authorized():
        logger.error("Telegram client is NOT authorized! Run login.py first.")

    logger.info("Telegram Client connected.")

    # 2. Запуск фоновой задачи RabbitMQ (без блокировки основного потока)
    bg_task = asyncio.create_task(consume_rabbitmq())
    bg_scheduler = asyncio.create_task(reminder_scheduler())

    yield

    # 3. Отключение
    logger.info("Shutting down...")
    bg_task.cancel()
    bg_scheduler.cancel()
    await client.disconnect()


app = FastAPI(lifespan=lifespan)


class LoginRequest(BaseModel):
    phone: str


class VerifyRequest(BaseModel):
    phone: str
    code: str
    phone_code_hash: str
    password: str | None = None


@app.get("/")
async def read_root():
    return {"status": "ok", "telegram_connected": client.is_connected()}


@app.post("/login")
async def login(request: LoginRequest):
    if not client.is_connected():
        await client.connect()

    if await client.is_user_authorized():
        return {"status": "already_logged_in"}

    try:
        sent = await client.send_code_request(request.phone)
        return {"status": "code_sent", "phone_code_hash": sent.phone_code_hash}
    except Exception as e:
        logger.error(f"Failed to send code: {e}")
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/verify")
async def verify(request: VerifyRequest):
    if not client.is_connected():
        await client.connect()

    try:
        await client.sign_in(
            phone=request.phone,
            code=request.code,
            phone_code_hash=request.phone_code_hash,
            password=request.password
        )
        return {"status": "logged_in"}
    except Exception as e:
        logger.error(f"Login failed: {e}")
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/logout")
async def logout():
    if client.is_connected():
        await client.log_out()
    return {"status": "logged_out"}


if __name__ == "__main__":
    import uvicorn

    # ВАЖНО: reload=False для работы дебаггера PyCharm
    uvicorn.run("main:app", host="127.0.0.1", port=8000, reload=False)
