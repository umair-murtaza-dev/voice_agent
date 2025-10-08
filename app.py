# app.py  (FastAPI + Twilio Media Streams <-> Vapi WebSocket bridge)
# NOTE: If you committed real creds, rotate after testing.

import os
import asyncio
import base64
import json
from urllib.parse import urlunsplit
from env import load_env_from_dotenv

import requests
import websockets
from fastapi import FastAPI, Request, WebSocket
from fastapi.responses import PlainTextResponse
from twilio.twiml.voice_response import VoiceResponse, Dial
from twilio.rest import Client
import math
import struct


"""
Load environment variables early. For local development, values are read from a
.env file (if present). In production, provide variables via the process
environment (e.g., container env, secrets manager, or hosting config). No
secrets are hardcoded in the source code.
"""
load_env_from_dotenv()

# --------- Credentials / Numbers ----------
required_env_keys = [
    "TWILIO_ACCOUNT_SID",
    "TWILIO_AUTH_TOKEN",
    "VAPI_API_KEY",
    "ASSISTANT_ID",
    "OUTBOUND_CALLER_ID",
    "PRIMARY_NUMBER",
    "FALLBACK_NUMBER" 
]

missing = [k for k in required_env_keys if not os.getenv(k)]
if missing:
    raise RuntimeError(
        "Missing required environment variables: " + ", ".join(missing)
    )

TWILIO_ACCOUNT_SID = os.environ["TWILIO_ACCOUNT_SID"]
TWILIO_AUTH_TOKEN  = os.environ["TWILIO_AUTH_TOKEN"]

VAPI_API_KEY = os.environ["VAPI_API_KEY"]
ASSISTANT_ID = os.environ["ASSISTANT_ID"]

# Outbound caller ID (Twilio number you own), primary and fallback humans (PSTN)
OUTBOUND_CALLER_ID = os.environ["OUTBOUND_CALLER_ID"]
PRIMARY_NUMBER     = os.environ["PRIMARY_NUMBER"]
FALLBACK_NUMBER    = os.environ["FALLBACK_NUMBER"]  # optional; set in .env for real fallback

twilio_client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)
app = FastAPI()

LAST_CALL_SID = None
# ------------------ Helpers / Audio utils ------------------

def twiml_response(vr: VoiceResponse) -> PlainTextResponse:
    return PlainTextResponse(str(vr), media_type="text/xml")

def pcm16_to_mulaw_sample(sample: int) -> int:
    # G.711 μ-law encoder for one 16-bit signed sample
    BIAS = 0x84
    CLIP = 32635
    sign = 0x00
    if sample < 0:
        sign = 0x80
        sample = -sample
    if sample > CLIP:
        sample = CLIP
    sample = sample + BIAS
    exp = 7
    mask = 0x4000
    while exp > 0 and not (sample & mask):
        mask >>= 1
        exp -= 1
    mant = (sample >> (exp + 3)) & 0x0F
    ulaw = ~(sign | (exp << 4) | mant) & 0xFF
    return ulaw

def pcm16le_frame_to_mulaw(frame16: bytes) -> bytes:
    # frame16: 320 bytes (160 little-endian int16 samples) -> 160 μ-law bytes
    if len(frame16) < 320:
        return b""
    out = bytearray(160)
    samples = struct.unpack('<160h', frame16[:320])
    for i, s in enumerate(samples):
        out[i] = pcm16_to_mulaw_sample(s)
    return bytes(out)

def tone_mulaw_8k(duration_sec=1.0, freq=440.0, amp=12000):
    # Generates a μ-law 8kHz single-channel tone (useful for sanity checks)
    sr = 8000
    n = int(sr * duration_sec)
    out = bytearray(n)
    for i in range(n):
        s = int(amp * math.sin(2 * math.pi * freq * i / sr))
        out[i] = pcm16_to_mulaw_sample(s)
    return bytes(out)

async def send_mark(ws: WebSocket, stream_sid: str, name: str):
    await ws.send_text(json.dumps({"event": "mark", "streamSid": stream_sid, "mark": {"name": name}}))


# ------------------ HTTP: Twilio webhooks ------------------
MODE = os.getenv("STREAM_MODE", "connect")  # "connect" or "start"

@app.post("/voice")
async def voice(request: Request):
    form = await request.form()
    call_sid = form.get("CallSid", "")
    global LAST_CALL_SID
    if call_sid:
        LAST_CALL_SID = call_sid
    host = request.url.hostname
    port = request.url.port
    netloc = f"{host}" + (f":{port}" if port else "")
    ws_url = urlunsplit(("wss", netloc, "/twilio", f"call_sid={call_sid}", ""))

    vr = VoiceResponse()
    if MODE == "start":
        s = vr.start()
        s.stream(url=ws_url, track="both_tracks")
        vr.pause(length=60)
    else:
        with vr.connect() as c:
            c.stream(url=ws_url)
    return PlainTextResponse(str(vr), media_type="text/xml")



@app.post("/handoff")
async def handoff(request: Request):
    """
    Called by Vapi API Request tool to escalate to a human.
    Accept callSid via JSON, form, or query string, plus several alias keys.
    """
    # Parse body safely (json or form)
    content_type = request.headers.get("content-type", "")
    try:
        if content_type.startswith("application/json"):
            body = await request.json()
        else:
            body = dict(await request.form())
    except Exception:
        body = {}

    # Also read query params
    qp = dict(request.query_params)
    print("[/handoff] query params:", qp)

    # Try common keys
    def pick_call_sid(d: dict) -> str:
        if not isinstance(d, dict):
            return ""
        for k in ("callSid", "CallSid", "callId", "call_id", "twilioCallSid"):
            if k in d and d[k]:
                return d[k]
        # nested shapes often seen in integrations
        call = d.get("call") or {}
        if isinstance(call, dict):
            for k in ("sid", "callSid", "id"):
                if k in call and call[k]:
                    return call[k]
        telephony = d.get("telephony") or {}
        if isinstance(telephony, dict):
            tw = telephony.get("twilio") or {}
            if isinstance(tw, dict) and tw.get("callSid"):
                return tw["callSid"]
        return ""

    call_sid = pick_call_sid(body) or pick_call_sid(qp) or qp.get("callSid") or qp.get("CallSid")

    # Development fallback: use last observed CallSid from /voice
    global LAST_CALL_SID
    if not call_sid and LAST_CALL_SID:
        print("[/handoff] using LAST_CALL_SID fallback:", LAST_CALL_SID)
        call_sid = LAST_CALL_SID

    if not call_sid:
        print("[/handoff] 400 missing callSid",
              "headers=", dict(request.headers),
              "query=", qp,
              "body=", body)
        return PlainTextResponse("missing callSid", status_code=400)

    # Tell Twilio to fetch /transfer TwiML (your existing transfer logic handles number + fallback)
    try:
        await asyncio.to_thread(
            twilio_client.calls(call_sid).update,
            url=str(request.url).replace("/handoff", "/transfer"),
            method="POST",
        )
        print("[/handoff] handoff requested for", call_sid)
        return PlainTextResponse("", status_code=204)
    except Exception as e:
        print("[/handoff] Twilio update error:", e)
        return PlainTextResponse("twilio update failed", status_code=500)


@app.post("/transfer")
async def transfer(request: Request):
    """
    Stop the Twilio <Start><Stream> to Vapi and dial a human (PRIMARY_NUMBER).
    On end/no-answer, Twilio POSTs to /transfer/result with DialCallStatus.
    """
    _ = await request.form()  # not strictly needed here
    vr = VoiceResponse()
    vr.stop()  # stop <Start><Stream> (ends the Vapi media bridge)

    dial = vr.dial(
        caller_id=OUTBOUND_CALLER_ID,  # MUST be a Twilio-owned/verified number
        answer_on_bridge=True,
        timeout=20,                    # seconds to ring the human before fallback
        action="/transfer/result",
        method="POST",
        record="record-from-answer"    # optional; remove if you don't want recordings
    )
    dial.number(PRIMARY_NUMBER)
    return twiml_response(vr)


@app.post("/transfer/result")
async def transfer_result(request: Request):
    """
    Handle the result of dialing the PRIMARY number.
    If not answered, try FALLBACK number. Otherwise, we’re done.
    """
    form = await request.form()
    dial_status = (form.get("DialCallStatus") or "").lower()
    print("[/transfer/result] DialCallStatus =", dial_status)

    if dial_status in ("completed", "answered"):
        # Agent answered and the leg completed – end cleanly.
        return twiml_response(VoiceResponse())

    # Fallback to a second number
    vr = VoiceResponse()
    dial = vr.dial(
        caller_id=OUTBOUND_CALLER_ID,
        answer_on_bridge=True,
        timeout=20,
        action="/transfer/final",
        method="POST",
        record="record-from-answer"  # optional
    )
    dial.number(FALLBACK_NUMBER)
    return twiml_response(vr)


@app.post("/transfer/final")
async def transfer_final(request: Request):
    """
    Handle the result of dialing the FALLBACK number.
    If still not answered, go to voicemail.
    """
    form = await request.form()
    dial_status = (form.get("DialCallStatus") or "").lower()
    print("[/transfer/final] DialCallStatus =", dial_status)

    vr = VoiceResponse()
    if dial_status in ("completed", "answered"):
        # The fallback agent answered and finished; nothing else to do.
        return twiml_response(vr)

    # Neither number answered – voicemail
    vr.say("Sorry, no one is available right now. Please leave a message after the beep.")
    vr.record(max_length=120, play_beep=True)
    return twiml_response(vr)


@app.post("/status")
async def status(request: Request):
    form = await request.form()
    print("[STATUS]", dict(form))
    return PlainTextResponse("", status_code=204)


# ------------------ Vapi WebSocket helper ------------------

def create_vapi_ws_url() -> str:
    """
    Create a Vapi WebSocket call and return its one-time URL.
    We request μ-law 8kHz raw both ways to match Twilio Media Streams.
    """
    r = requests.post(
        "https://api.vapi.ai/call",
        headers={
            "authorization": f"Bearer {VAPI_API_KEY}",
            "content-type": "application/json",
        },
        json={
            "assistantId": ASSISTANT_ID,
            "transport": {
                "provider": "vapi.websocket",
                "audioFormat": {"format": "mulaw", "container": "raw", "sampleRate": 8000}
            },
        },
        timeout=15,
    )
    print("[VAPI] POST /call ->", r.status_code)
    print("[VAPI] body:", r.text[:600])
    r.raise_for_status()
    data = r.json()
    url = (data.get("transport") or {}).get("websocketCallUrl")
    if not url:
        raise RuntimeError("No websocketCallUrl in Vapi response")
    return url


# ------------------ WS: Twilio <-> Vapi bridge ------------------

@app.websocket("/twilio")
async def twilio_ws(ws: WebSocket):
    await ws.accept()
    print("INFO:     connection open")

    # Set up per-call state
    stream_sid_box = {"sid": None}          # filled when we see Twilio "start"
    stream_sid_ready = asyncio.Event()

    # Queue of 160-byte μ-law frames to send back to Twilio
    vapi_ulaw_queue: asyncio.Queue[bytes] = asyncio.Queue()

    # 1) Create Vapi websocket call and connect
    vapi_wss = create_vapi_ws_url()

    vapi = await websockets.connect(
        vapi_wss,
        ping_interval=20,
        ping_timeout=20,
        max_size=1_000_000,
    )
    print("[VAPI] WS connected")

    # ---- Direction 1: Twilio -> Vapi (caller audio to assistant) ----
    async def twilio_to_vapi(ws_: WebSocket, vapi_):
        while True:
            msg = await ws_.receive_text()
            try:
                obj = json.loads(msg)
            except Exception:
                continue

            evt = obj.get("event")
            if evt == "start":
                # Capture streamSid and signal ready
                sid = (obj.get("start") or {}).get("streamSid")
                stream_sid_box["sid"] = sid
                stream_sid_ready.set()
                print("[TWILIO] start streamSid:", sid)

                # (Optional) sanity mark events for debugging
                # try:
                #     # await send_mark(ws_, sid, "connected-0")
                # except Exception:
                #     pass

                # (Optional) 1s test tone to caller (useful for sanity checks)
                # try:
                #     test = tone_mulaw_8k(1.0, 880.0)
                #     # 160 bytes = 20ms @ 8kHz μ-law
                #     for i in range(0, len(test), 160):
                #         frame = test[i:i + 160]
                #         payload = base64.b64encode(frame).decode("ascii")
                #         await ws_.send_text(json.dumps({
                #             "event": "media",
                #             "streamSid": sid,
                #             "media": {"payload": payload, "track": "outbound"}
                #         }))
                #         await asyncio.sleep(0.02)
                #     print("[TEST] 1s tone sent to Twilio (after start)")
                # except Exception as e:
                #     print("[TEST] tone error:", e)

                continue

            if evt == "stop":
                print("[TWILIO] stop")
                try:
                    await vapi_.close()
                except Exception:
                    pass
                return

            if evt == "media":
                # Twilio -> μ-law base64 -> raw bytes -> forward to Vapi
                try:
                    b = base64.b64decode(obj["media"]["payload"])
                    if b:
                        await vapi_.send(b)
                except Exception as e:
                    print("[TW->VAPI] media decode/send error:", e)

            # ignore 'mark'/'clear'/'dtmf' etc for bridging

    # ---- Direction 2: Vapi -> buffer (assistant audio into 160-byte frames) ----
    async def vapi_to_buffer(vapi_):
        partial = bytearray()
        while True:
            data = await vapi_.recv()
            if isinstance(data, bytes) and data:
                # We asked Vapi for μ-law 8k raw. Chunk into 160-byte frames.
                partial.extend(data)
                while len(partial) >= 160:
                    frame = bytes(partial[:160])
                    del partial[:160]
                    await vapi_ulaw_queue.put(frame)
            else:
                # Control / transcript messages from Vapi
                txt = (data or "")[:300]
                print("[VAPI text]", txt)
                # If any JSON message includes base64 audio, handle it too
                try:
                    obj = json.loads(data)
                    b64 = (obj.get("audio") or {}).get("base64") \
                          or obj.get("chunk") \
                          or (obj.get("data") or {}).get("audioBase64")
                    if b64:
                        raw = base64.b64decode(b64)
                        partial.extend(raw)
                        while len(partial) >= 160:
                            frame = bytes(partial[:160])
                            del partial[:160]
                            await vapi_ulaw_queue.put(frame)
                except Exception:
                    pass

    # ---- Direction 3: drain buffer -> Twilio (play assistant audio to caller) ----
    async def drain_to_twilio(ws_: WebSocket, stream_sid_box_: dict, stream_sid_ready_: asyncio.Event):
        # Wait until we know the Twilio streamSid
        try:
            await asyncio.wait_for(stream_sid_ready_.wait(), timeout=10.0)
        except asyncio.TimeoutError:
            print("[drain_to_twilio] no streamSid; exiting")
            return

        stream_sid = stream_sid_box_.get("sid")
        if not stream_sid:
            print("[drain_to_twilio] streamSid missing after event; exiting")
            return

        try:
            while True:
                frame = await vapi_ulaw_queue.get()
                if frame is None:
                    break

                # Ensure 160-byte frames; pad or split if needed
                if len(frame) == 160:
                    chunks = [frame]
                elif len(frame) < 160:
                    chunks = [frame + b"\xFF" * (160 - len(frame))]
                else:
                    chunks = [frame[i:i+160] for i in range(0, len(frame), 160) if len(frame[i:i+160]) == 160]

                for c in chunks:
                    payload = base64.b64encode(c).decode("ascii")
                    await ws_.send_text(json.dumps({
                        "event": "media",
                        "streamSid": stream_sid,
                        "media": {"payload": payload, "track": "outbound"}
                    }))
                    # 20ms pacing per 160-byte chunk (8kHz μ-law)
                    await asyncio.sleep(0.02)
        except Exception as e:
            print("[drain_to_twilio] error:", e)

    # Wrappers to ensure we close everything cleanly on first exception
    async def twilio_to_vapi_wrapper():
        try:
            await twilio_to_vapi(ws, vapi)
        except Exception as e:
            print("[twilio_to_vapi] error:", e)

    async def vapi_to_buffer_wrapper():
        try:
            await vapi_to_buffer(vapi)
        except Exception as e:
            print("[vapi_to_buffer] error:", e)

    async def drain_to_twilio_wrapper():
        try:
            await drain_to_twilio(ws, stream_sid_box, stream_sid_ready)
        except Exception as e:
            print("[drain_to_twilio wrapper] error:", e)

    # Run all three until one ends
    t1 = asyncio.create_task(twilio_to_vapi_wrapper())
    t2 = asyncio.create_task(vapi_to_buffer_wrapper())
    t3 = asyncio.create_task(drain_to_twilio_wrapper())
    done, pending = await asyncio.wait({t1, t2, t3}, return_when=asyncio.FIRST_EXCEPTION)
    for t in pending:
        t.cancel()
    try:
        await vapi.close()
    except Exception:
        pass
    print("INFO:     connection closed")


if __name__ == "__main__":
    import uvicorn
    host = os.getenv("HOST", "0.0.0.0")
    port = int(os.getenv("PORT", "8080"))
    reload = os.getenv("RELOAD", "false").strip().lower() in ("1", "true", "yes", "on")
    uvicorn.run("app:app", host=host, port=port, reload=reload)
