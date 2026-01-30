import json
import logging
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime
import aio_pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from telethon import TelegramClient, functions, types
from telethon.errors import FloodWaitError

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Настройки (лучше вынести в .env)
API_ID = 39121715
API_HASH = "647781026fa273595fc5fad073c09e9b"
SESSION_NAME = "aba_tg_adapter"
RABBITMQ_URL = "amqp://127.0.0.1/"

# Инициализация клиента без .start()
client = TelegramClient(SESSION_NAME, API_ID, API_HASH)


async def send_telegram_message(phone: str, text: str):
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
            contact = types.InputPhoneContact(client_id=0, phone=phone, first_name="Client", last_name="")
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
                                text = content.get("text")
                                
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

                                    text = text.replace("{salon_name}", str(salon_name))
                                    text = text.replace("{timename_schedule}", timename_schedule)

                                if phone and text:
                                    await send_telegram_message(phone, text)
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

    yield

    # 3. Отключение
    logger.info("Shutting down...")
    bg_task.cancel()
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