from telethon import TelegramClient

api_id = 31085406
api_hash = "55c484006d484db85326af1d9c07c32f"

with TelegramClient("media_pipeline", api_id, api_hash) as client:
    for d in client.iter_dialogs():
        # d.is_channel includes channels; d.is_group includes groups
        if d.is_channel:
            print(f"{d.name}  ->  -100{d.entity.id}")