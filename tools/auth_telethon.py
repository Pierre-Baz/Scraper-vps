import os
from dotenv import load_dotenv
from telethon.sync import TelegramClient

load_dotenv(".env")
api_id = int(os.environ["TELETHON_API_ID"])
api_hash = os.environ["TELETHON_API_HASH"]
session = os.environ.get("TELETHON_SESSION") or "media_pipeline_server"

with TelegramClient(session, api_id, api_hash) as client:
    client.start()  # interactive phone/code/2FA prompts
    print("Authorized:", session + ".session")
