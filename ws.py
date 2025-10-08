
# WSS = "wss://api.vapi.ai/realtime"        # wss://api.vapi.ai/realtime
# API_KEY = "68e7744b-0370-4240-8f35-9ca99bff9ee1"

# async def check():
#     headers = [("Authorization", f"Bearer {API_KEY}")]
#     # Prefer 'extra_headers'; fall back to 'additional_headers' if your version uses that
#     kwargs = {"extra_headers": headers}
#     try:
#         async with websockets.connect(WSS, **kwargs):
#             print("Connected OK with extra_headers")
#     except TypeError:
#         kwargs = {"additional_headers": headers}
#         async with websockets.connect(WSS, **kwargs):
#             print("Connected OK with additional_headers")

# asyncio.run(check())

# test_vapi_direct.py
import os, requests, asyncio, websockets

# Load environment variables from .env if present
try:
    from env import load_env_from_dotenv
    load_env_from_dotenv()
except Exception:
    pass

API = "https://api.vapi.ai/call"
API_KEY = os.getenv("VAPI_API_KEY")
ASSISTANT_ID = os.getenv("VAPI_ASSISTANT_ID")

def create_ws():
    r = requests.post(
        API,
        headers={"authorization": f"Bearer {API_KEY}", "content-type": "application/json"},
        json={
            "assistantId": ASSISTANT_ID,
            "transport": {
                "provider": "vapi.websocket",
                "audioFormat": {"format":"mulaw","container":"raw","sampleRate":8000}
            }
        }, timeout=15
    )
    r.raise_for_status()
    return r.json()["transport"]["websocketCallUrl"]

async def main():
    wss = create_ws()
    async with websockets.connect(wss, extra_headers=[("Authorization", f"Bearer {API_KEY}")]) as ws:
        print("Vapi WS connected:", wss)
        # optional: send/recv here
        await ws.close()

asyncio.run(main())
