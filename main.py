import os
import uuid
from datetime import datetime, date
from typing import List, Dict, Any

from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from pydantic import BaseModel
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
                twiml="<Response><Say>Hello! This is a test call from your Flutter WhatsApp interface.</Say></Response>",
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