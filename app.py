
import os
import asyncio
import base64
import json
from urllib.parse import urlunsplit

import requests
import websockets
from fastapi import FastAPI, Request, WebSocket
from fastapi.responses import PlainTextResponse
from twilio.twiml.voice_response import VoiceResponse, Dial
from twilio.rest import Client
from fastapi.responses import JSONResponse
from typing import Optional
import math
import struct
import re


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

try:
    from dotenv import load_dotenv
    load_dotenv(override=True)
except Exception:
    pass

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

def _mask(n: Optional[str]) -> str:
    if not n: return ""
    s = re.sub(r"[^\d+]", "", n)
    return s[:4] + "…" + s[-2:] if len(s) > 6 else s

print("[CONFIG] OUTBOUND_CALLER_ID=", _mask(OUTBOUND_CALLER_ID),
      "PRIMARY_NUMBER=", _mask(PRIMARY_NUMBER),
      "FALLBACK_NUMBER=", _mask(FALLBACK_NUMBER))

twilio_client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)
app = FastAPI()

LAST_CALL_SID = None
# ------------------ Helpers / Audio utils ------------------

INBOUND_META = {"from": None, "to": None}

def same_number(a: str, b: str) -> bool:
    """Normalize and compare E.164-ish numbers safely."""
    if not a or not b:
        return False
    import re
    na = re.sub(r"[^\d+]", "", str(a))
    nb = re.sub(r"[^\d+]", "", str(b))
    return na == nb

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

    # NEW: record inbound legs for anti-loop
    INBOUND_META["from"] = form.get("From")
    INBOUND_META["to"]   = form.get("To")
    print(f"[VOICE] inbound From={INBOUND_META['from']} To={INBOUND_META['to']} CallSid={call_sid}")
    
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
        s.stream(url=ws_url)
        vr.pause(length=60)
    else:
        with vr.connect() as c:
            c.stream(url=ws_url)
    return PlainTextResponse(str(vr), media_type="text/xml")



CALLSID_RE = re.compile(r"^CA[a-fA-F0-9]{32}$")

def normalize_call_sid(val: Optional[str]) -> Optional[str]:
    if not val:
        return None
    v = str(val).strip()
    if "{{" in v or "}}" in v:   # unrendered template; treat as invalid
        return None
    return v if CALLSID_RE.match(v) else None

@app.post("/handoff")
async def handoff(request: Request):
    content_type = (request.headers.get("content-type") or "").lower()
    try:
        if content_type.startswith("application/json"):
            body = await request.json()
        else:
            body = dict(await request.form())
    except Exception:
        body = {}
    qp = dict(request.query_params)

    # If Vapi put a JSON string into "arguments", merge it into body
    if isinstance(body.get("arguments"), str):
        try:
            arg_obj = json.loads(body["arguments"])
            if isinstance(arg_obj, dict):
                body.update(arg_obj)
        except Exception:
            pass

    def pick_call_sid(d: dict) -> str:
        if not isinstance(d, dict):
            return ""
        for k in ("callSid", "CallSid", "callId", "call_id", "twilioCallSid"):
            if d.get(k):
                return d[k]
        call = d.get("call") or {}
        if isinstance(call, dict):
            for k in ("sid", "callSid", "id"):
                if call.get(k):
                    return call[k]
        telephony = d.get("telephony") or {}
        if isinstance(telephony, dict):
            tw = telephony.get("twilio") or {}
            if isinstance(tw, dict) and tw.get("callSid"):
                return tw["callSid"]
        return ""

    candidate = (
        pick_call_sid(body)
        or pick_call_sid(qp)
        or qp.get("callSid")
        or qp.get("CallSid")
    )

    # Validate; fall back to LAST_CALL_SID if needed
    global LAST_CALL_SID
    call_sid = normalize_call_sid(candidate) or normalize_call_sid(LAST_CALL_SID)

    if not call_sid:
        return JSONResponse(
            {"ok": False, "error": "missing or invalid callSid", "received": {"body": body, "query": qp}},
            status_code=400
        )

    try:
        transfer_url = str(request.url).replace("/handoff", "/transfer")
        await asyncio.to_thread(
            twilio_client.calls(call_sid).update,
            url=transfer_url,
            method="POST",
        )
        return JSONResponse({"ok": True, "callSid": call_sid, "redirectedTo": transfer_url}, status_code=200)
    except Exception as e:
        return JSONResponse({"ok": False, "error": "twilio update failed", "detail": str(e), "callSid": call_sid}, status_code=500)

@app.api_route("/transfer", methods=["GET", "POST", "HEAD"])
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
    print("=============>> [/transfer] PRIMARY_NUMBER =", PRIMARY_NUMBER)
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
    print("=============>> [/transfer_result] FALLBACK_NUMBER =", FALLBACK_NUMBER)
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
