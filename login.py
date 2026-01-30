from telethon import TelegramClient

api_id = 39121715
api_hash = '647781026fa273595fc5fad073c09e9b'
session_name = 'aba_tg_adapter'

client = TelegramClient(session_name, api_id, api_hash)

async def main():
    await client.start()
    print("Success! You are logged in.")
    me = await client.get_me()
    print(f"Logged in as: {me.username} ({me.first_name} {me.last_name})")

if __name__ == '__main__':
    import asyncio
    asyncio.run(main())
