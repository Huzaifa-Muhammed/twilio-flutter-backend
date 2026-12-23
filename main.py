import os
import uuid
from datetime import datetime, date
from typing import List, Dict, Any

from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response, HTMLResponse
from pydantic import BaseModel
from twilio.jwt.access_token import AccessToken
from twilio.jwt.access_token.grants import VoiceGrant
from twilio.rest import Client
from twilio.twiml.voice_response import VoiceResponse

load_dotenv()

app = FastAPI(title="WhatsApp & Call Bridge for Flutter")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

TWILIO_SID = os.getenv("TWILIO_ACCOUNT_SID", "")
TWILIO_TOKEN = os.getenv("TWILIO_AUTH_TOKEN", "")
TWILIO_WA_FROM = os.getenv("TWILIO_WHATSAPP_NUMBER", "whatsapp:+14155238886")
TWILIO_VOICE_FROM = os.getenv("TWILIO_VOICE_NUMBER", "")
TWILIO_API_KEY = os.getenv("TWILIO_API_KEY", "")
TWILIO_API_SECRET = os.getenv("TWILIO_API_SECRET", "")
TWILIO_TWIML_APP_SID = os.getenv("TWILIO_TWIML_APP_SID", "")

twilio_client = Client(TWILIO_SID, TWILIO_TOKEN) if (TWILIO_SID and TWILIO_TOKEN) else None

# In-memory store for free-trial testing
messages_db: List[Dict[str, Any]] = []
calls_db: List[Dict[str, Any]] = []


class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, event: Dict[str, Any]):
        for conn in list(self.active_connections):
            try:
                await conn.send_json(event)
            except Exception:
                self.disconnect(conn)


manager = ConnectionManager()


def compute_today_stats() -> Dict[str, int]:
    today_str = date.today().isoformat()
    today_calls = [c for c in calls_db if c["timestamp"].startswith(today_str)]
    today_msgs = [m for m in messages_db if m["timestamp"].startswith(today_str)]

    return {
        "calls_today": len(today_calls),
        "calls_answered": sum(1 for c in today_calls if c["status"] == "answered"),
        "calls_missed": sum(1 for c in today_calls if c["status"] == "missed"),
        "calls_outgoing": sum(1 for c in today_calls if c["direction"] == "outgoing"),
        "messages_sent_today": sum(1 for m in today_msgs if m["direction"] == "outgoing"),
        "messages_received_today": sum(1 for m in today_msgs if m["direction"] == "incoming"),
    }


@app.get("/")
async def health_check():
    return {
        "status": "running",
        "twilio_configured": twilio_client is not None,
        "webrtc_configured": bool(TWILIO_API_KEY and TWILIO_API_SECRET and TWILIO_TWIML_APP_SID),
        "stats": compute_today_stats(),
    }


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)


@app.get("/api/bootstrap")
async def get_bootstrap():
    return {
        "messages": messages_db,
        "calls": calls_db,
        "stats": compute_today_stats(),
    }


class SendMessagePayload(BaseModel):
    to: str
    body: str


@app.post("/api/messages/send")
async def send_whatsapp_message(payload: SendMessagePayload):
    to_number = payload.to.strip()
    wa_to = to_number if to_number.startswith("whatsapp:") else f"whatsapp:{to_number}"
    clean_number = wa_to.replace("whatsapp:", "")

    twilio_sid = None
    if twilio_client:
        try:
            msg = twilio_client.messages.create(
                from_=TWILIO_WA_FROM,
                to=wa_to,
                body=payload.body,
            )
            twilio_sid = msg.sid
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"Twilio Error: {str(e)}")

    record = {
        "id": twilio_sid or str(uuid.uuid4()),
        "peer": clean_number,
        "body": payload.body,
        "direction": "outgoing",
        "timestamp": datetime.now().isoformat(),
    }
    messages_db.append(record)
    await manager.broadcast({"type": "new_message", "data": record})
    await manager.broadcast({"type": "stats_updated", "data": compute_today_stats()})
    return record


class StartCallPayload(BaseModel):
    to: str


@app.post("/api/calls/start")
async def start_outbound_call(payload: StartCallPayload):
    clean_number = payload.to.strip()
    call_id = str(uuid.uuid4())

    if twilio_client and TWILIO_VOICE_FROM:
        try:
            call = twilio_client.calls.create(
                url="https://webhooks.twilio.com/v1/Voice/Template/voice_speech_recognition",
                to=clean_number,
                from_=TWILIO_VOICE_FROM,
            )
            call_id = call.sid
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"Twilio Call Error: {str(e)}")

    record = {
        "id": call_id,
        "peer": clean_number,
        "direction": "outgoing",
        "status": "answered",
        "duration_sec": 0,
        "timestamp": datetime.now().isoformat(),
    }
    calls_db.insert(0, record)
    await manager.broadcast({"type": "call_logged", "data": record})
    await manager.broadcast({"type": "stats_updated", "data": compute_today_stats()})
    return record


class UpdateCallPayload(BaseModel):
    status: str  # "answered" or "missed"
    duration_sec: int = 0


@app.post("/api/calls/{call_id}/update")
async def update_call_status(call_id: str, payload: UpdateCallPayload):
    for c in calls_db:
        if c["id"] == call_id:
            c["status"] = payload.status
            c["duration_sec"] = payload.duration_sec
            await manager.broadcast({"type": "call_updated", "data": c})
            await manager.broadcast({"type": "stats_updated", "data": compute_today_stats()})
            return c
    raise HTTPException(status_code=404, detail="Call not found")


class SimulateCallPayload(BaseModel):
    from_number: str = "+447700900123"


@app.post("/api/simulate/incoming-call")
async def simulate_incoming_call(payload: SimulateCallPayload):
    record = {
        "id": str(uuid.uuid4()),
        "peer": payload.from_number,
        "direction": "incoming",
        "status": "ringing",
        "duration_sec": 0,
        "timestamp": datetime.now().isoformat(),
    }
    calls_db.insert(0, record)
    await manager.broadcast({"type": "incoming_call", "data": record})
    await manager.broadcast({"type": "stats_updated", "data": compute_today_stats()})
    return record


@app.post("/webhook/whatsapp")
async def twilio_whatsapp_webhook(request: Request):
    form = await request.form()
    from_raw = str(form.get("From", ""))
    body = str(form.get("Body", ""))
    clean_number = from_raw.replace("whatsapp:", "")

    record = {
        "id": str(form.get("MessageSid", uuid.uuid4())),
        "peer": clean_number,
        "body": body,
        "direction": "incoming",
        "timestamp": datetime.now().isoformat(),
    }
    messages_db.append(record)
    await manager.broadcast({"type": "new_message", "data": record})
    await manager.broadcast({"type": "stats_updated", "data": compute_today_stats()})
    return Response(content="<Response></Response>", media_type="application/xml")


@app.post("/webhook/voice")
async def twilio_voice_webhook(request: Request):
    form = await request.form()
    from_number = str(form.get("From", "Unknown"))
    call_sid = str(form.get("CallSid", uuid.uuid4()))

    record = {
        "id": call_sid,
        "peer": from_number,
        "direction": "incoming",
        "status": "ringing",
        "duration_sec": 0,
        "timestamp": datetime.now().isoformat(),
    }
    calls_db.insert(0, record)
    await manager.broadcast({"type": "incoming_call", "data": record})
    await manager.broadcast({"type": "stats_updated", "data": compute_today_stats()})

    vr = VoiceResponse()
    vr.say("Please hold while we connect you to an agent.")
    vr.pause(length=15)
    return Response(content=str(vr), media_type="application/xml")


# ---------- Live Two-Way WebRTC Voice (Laptop Mic) ----------
@app.get("/api/token")
async def get_voice_token():
    if not (TWILIO_SID and TWILIO_API_KEY and TWILIO_API_SECRET and TWILIO_TWIML_APP_SID):
        raise HTTPException(
            status_code=500,
            detail="Missing TWILIO_API_KEY, TWILIO_API_SECRET, or TWILIO_TWIML_APP_SID",
        )

    token = AccessToken(TWILIO_SID, TWILIO_API_KEY, TWILIO_API_SECRET, identity="agent_1")
    token.add_grant(VoiceGrant(outgoing_application_sid=TWILIO_TWIML_APP_SID, incoming_allow=True))
    return {"token": token.to_jwt()}


@app.post("/webhook/voice-outbound")
async def voice_outbound(request: Request):
    form = await request.form()
    to_number = str(form.get("To", "")).strip()
    vr = VoiceResponse()
    if to_number:
        dial = vr.dial(caller_id=TWILIO_VOICE_FROM)
        dial.number(to_number)
    else:
        vr.say("No destination number provided.")
    return Response(content=str(vr), media_type="application/xml")


@app.get("/dialer", response_class=HTMLResponse)
async def web_dialer():
    return """
    <!DOCTYPE html>
    <html>
    <head>
      <title>Twilio Live Voice Test</title>
      <script src="https://cdn.jsdelivr.net/npm/@twilio/voice-sdk@2.12.1/dist/twilio.min.js"></script>
      <style>
        body { font-family: sans-serif; background: #0b141a; color: white; display: flex; justify-content: center; align-items: center; height: 100vh; margin: 0; }
        .box { background: #1f2c34; padding: 28px; border-radius: 12px; width: 320px; text-align: center; }
        input { width: 90%; padding: 10px; border-radius: 8px; border: none; margin-bottom: 14px; font-size: 16px; }
        button { padding: 12px 20px; border: none; border-radius: 8px; font-size: 16px; cursor: pointer; margin: 4px; color: white; }
        .call { background: #00a884; } .hangup { background: #e53935; }
        #status { margin-top: 14px; color: #00a884; font-size: 14px; }
      </style>
    </head>
    <body>
      <div class="box">
        <h2>Live Voice Call</h2>
        <input id="phone" value="+971565097373" placeholder="+971..." />
        <div>
          <button class="call" onclick="makeCall()">Call</button>
          <button class="hangup" onclick="hangUp()">Hang Up</button>
        </div>
        <div id="status">Ready</div>
      </div>
      <script>
        let device, activeCall;
        async function initDevice() {
          if (device) return;
          document.getElementById('status').innerText = 'Connecting mic...';
          const res = await fetch('/api/token');
          const data = await res.json();
          if (!res.ok) throw new Error(data.detail || 'Token error');
          device = new Twilio.Device(data.token, { logLevel: 1 });
          await device.register();
        }
        async function makeCall() {
          try {
            await initDevice();
            const to = document.getElementById('phone').value.trim();
            document.getElementById('status').innerText = 'Calling ' + to + '...';
            activeCall = await device.connect({ params: { To: to } });
            activeCall.on('accept', () => document.getElementById('status').innerText = 'Connected - Speak now!');
            activeCall.on('disconnect', () => document.getElementById('status').innerText = 'Call ended');
            activeCall.on('error', (e) => document.getElementById('status').innerText = 'Error: ' + e.message);
          } catch (e) {
            document.getElementById('status').innerText = 'Error: ' + e.message;
          }
        }
        function hangUp() {
          if (activeCall) activeCall.disconnect();
        }
      </script>
    </body>
    </html>
    """