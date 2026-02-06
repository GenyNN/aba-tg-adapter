import asyncio
import os
from telethon import TelegramClient
from dotenv import load_dotenv

load_dotenv()

# Загружаем настройки из .env
api_id = int(os.getenv("TELEGRAM_API_ID"))
api_hash = os.getenv("TELEGRAM_API_HASH")
session_name = os.getenv("TELEGRAM_SESSION_NAME", "aba_tg_adapter")


async def main():
    print(f"--- Инициализация сессии: {session_name} ---")
    client = TelegramClient(session_name, api_id, api_hash)

    await client.connect()

    if not await client.is_user_authorized():
        phone = input("Введите ваш номер телефона (в формате +7...): ")
        print(f"Запрашиваю код для {phone}...")

        # Отправляем запрос кода явно
        try:
            # force_sms=False позволяет Telegram сначала прислать код в приложение
            sent_code = await client.send_code_request(phone)
            print("✅ Код отправлен!")
            print("💡 ПРОВЕРЬТЕ: Сначала загляните в приложение Telegram на телефоне/ПК.")
            print("Если там нет сообщения от 'Telegram', подождите 2 минуты для СМС.")

            code = input("Введите полученный код: ")

            try:
                await client.sign_in(phone, code, phone_code_hash=sent_code.phone_code_hash)
            except Exception as e:
                # Проверка на двухфакторную аутентификацию (2FA)
                from telethon.errors import SessionPasswordNeededError
                if isinstance(e, SessionPasswordNeededError):
                    pw = input("Введите пароль двухфакторной защиты (2FA): ")
                    await client.sign_in(password=pw)
                else:
                    raise e

        except Exception as e:
            print(f"❌ Ошибка при запросе кода: {e}")
            return

    print("\n🎉 УСПЕХ! Вы вошли в систему.")
    me = await client.get_me()
    print(f"Аккаунт: {me.first_name} (@{me.username})")
    await client.disconnect()


if __name__ == '__main__':
    asyncio.run(main())