import os
import asyncio
from typing import Optional

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import PlainTextResponse
from twilio.twiml.voice_response import VoiceResponse, Dial
from twilio.rest import Client
import websockets

# ------------------ env/config ------------------
TWILIO_ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID", "")
TWILIO_AUTH_TOKEN  = os.getenv("TWILIO_AUTH_TOKEN", "")
# Your TwiML will stream to this app's WS endpoint (wss://host/twilio?call_sid=...)
# The bridge then connects OUT to Vapi:
VAPI_REALTIME_WSS  = os.getenv("VAPI_REALTIME_WSS", "wss://api.vapi.ai/realtime")  # adjust to your Vapi realtime WS
VAPI_API_KEY       = os.getenv("VAPI_API_KEY", "")  # e.g., sk_live_xxx
# Where Twilio should transfer the caller for a human (non-forwarding MC target)
MC_RETURN_DEST     = os.getenv("MC_RETURN_DEST", "sip:support-queue@sip.mightycall.com")

client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)
app = FastAPI()


# ------------------ helpers ------------------
def twiml_response(vr: VoiceResponse) -> PlainTextResponse:
    return PlainTextResponse(str(vr), media_type="text/xml")


async def relay(src_recv, dst_send, label: str):
    """
    Relay messages between endpoints. For FastAPI WebSocket:
    - src_recv = websocket.receive_text
    - dst_send = websocket.send_text
    For python websockets client:
    - src_recv = vapi_ws.recv
    - dst_send = vapi_ws.send
    """
    try:
        while True:
            msg = await src_recv()
            await dst_send(msg)
    except (WebSocketDisconnect, websockets.ConnectionClosedOK, websockets.ConnectionClosedError):
        pass
    except Exception:
        pass


# ------------------ HTTP: Twilio webhooks ------------------

@app.post("/voice")
async def voice(request: Request):
    form = await request.form()
    call_sid = form.get("CallSid", "")

    # TwiML: start media stream to *this app's* WS endpoint /twilio
    # NOTE: Twilio requires WSS in production; terminate TLS in a proxy or run uvicorn with certs.
    ws_url = request.url.replace(path="/twilio", query=f"call_sid={call_sid}").replace(path="/voice")
    # The trick above builds https://host/voice -> https://host/twilio?call_sid=...
    # but Twilio needs WSS; if your HTTPS terminates to WSS at same host, you can hardcode:
    # ws_url = f"wss://{request.url.hostname}/twilio?call_sid={call_sid}"

    vr = VoiceResponse()
    start = vr.start()
    # Bi-directional so Vapi can speak back
    start.stream(url=str(ws_url).replace("https://", "wss://").replace("/voice", "/twilio"), track="both_tracks")
    vr.say("Connecting you to our assistant.")
    vr.pause(length=60)
    return twiml_response(vr)


@app.post("/handoff")
async def handoff(request: Request):
    # Vapi calls this to escalate
    if request.headers.get("content-type", "").startswith("application/json"):
        data = await request.json()
    else:
        data = dict(await request.form())
    call_sid = data.get("callSid") or data.get("CallSid")
    if not call_sid:
        return PlainTextResponse("missing callSid", status_code=400)

    await asyncio.to_thread(
        client.calls(call_sid).update,
        url=str(request.url).replace("/handoff", "/transfer"),
        method="POST",
    )
    return PlainTextResponse("", status_code=204)


@app.post("/transfer")
async def transfer(request: Request):
    form = await request.form()
    from_number = form.get("From")

    vr = VoiceResponse()
    vr.stop()  # stop the media stream

    dial = Dial(caller_id=from_number, record="record-from-answer", timeout=20, action="/failover")
    dest = (MC_RETURN_DEST or "").strip()
    if dest.lower().startswith("sip:"):
        dial.sip(dest)
    else:
        dial.number(dest)

    vr.append(dial)
    return twiml_response(vr)


@app.post("/failover")
async def failover():
    vr = VoiceResponse()
    vr.say("Sorry, no one was available. Please leave a message after the beep.")
    vr.record(max_length=120, play_beep=True)
    return twiml_response(vr)


@app.post("/status")
async def status(request: Request):
    form = await request.form()
    print("[STATUS]", dict(form))  # replace with structured logging
    return PlainTextResponse("", status_code=204)


# ------------------ WS: Twilio <-> Vapi bridge ------------------

@app.websocket("/twilio")
async def twilio_ws(websocket: WebSocket):
    await websocket.accept()

    # Connect OUT to Vapi realtime with Authorization header
    headers = {}
    if VAPI_API_KEY:
        headers["Authorization"] = f"Bearer {VAPI_API_KEY}"

    try:
        async with websockets.connect(VAPI_REALTIME_WSS, extra_headers=headers) as vapi_ws:

            # Map FastAPI websocket methods to callables for relay()
            async def ws_recv_text():
                msg = await websocket.receive_text()
                return msg

            async def ws_send_text(msg: str):
                await websocket.send_text(msg)

            async def vapi_recv_text():
                return await vapi_ws.recv()

            async def vapi_send_text(msg: str):
                await vapi_ws.send(msg)

            # Run both relays concurrently
            r1 = asyncio.create_task(relay(ws_recv_text, vapi_send_text, "twilio->vapi"))
            r2 = asyncio.create_task(relay(vapi_recv_text, ws_send_text, "vapi->twilio"))
            done, pending = await asyncio.wait({r1, r2}, return_when=asyncio.FIRST_COMPLETED)
            for t in pending:
                t.cancel()

    except Exception:
        # swallow; connection closed or failed
        pass
    finally:
        await websocket.close()
