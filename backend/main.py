"""
main.py — FastAPI app with WebSocket-based HITL chatbot
Run with: uvicorn main:app --reload
"""
import uuid
from datetime import datetime
from typing import List

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles

from backend.database import Message, SessionLocal, Base, engine
from backend.llm import get_ai_draft

# Make sure tables exist
Base.metadata.create_all(engine)

app = FastAPI(title="HITL Chatbot")


# ── WebSocket connection managers ─────────────────────────────────────

class UserManager:
    """Tracks one WebSocket per user session."""
    def __init__(self):
        self.active: dict[str, WebSocket] = {}

    async def connect(self, session_id: str, ws: WebSocket):
        await ws.accept()
        self.active[session_id] = ws

    def disconnect(self, session_id: str):
        self.active.pop(session_id, None)

    async def send(self, session_id: str, data: dict):
        ws = self.active.get(session_id)
        if ws:
            try:
                await ws.send_json(data)
            except Exception:
                pass


class ReviewerManager:
    """Broadcasts to all connected reviewer dashboards."""
    def __init__(self):
        self.active: List[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.active.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.active:
            self.active.remove(ws)

    async def broadcast(self, data: dict):
        dead = []
        for ws in self.active:
            try:
                await ws.send_json(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


user_mgr = UserManager()
reviewer_mgr = ReviewerManager()


# ── Helper: DB session ────────────────────────────────────────────────

def db_session():
    return SessionLocal()


# ── WebSocket: User Chat ──────────────────────────────────────────────

@app.websocket("/ws/chat/{session_id}")
async def user_websocket(session_id: str, ws: WebSocket):
    """
    User connects here to chat.
    - Sends:    { "message": "hello" }
    - Receives: { "type": "pending"|"response", "msg_id": "...", "text": "..." }
    """
    await user_mgr.connect(session_id, ws)
    try:
        while True:
            data = await ws.receive_json()
            message = data.get("message", "").strip()
            if not message:
                continue

            # 1. Get AI draft + decide if review needed
            draft, needs_review = get_ai_draft(message)

            # 2. Save to DB
            db = db_session()
            msg = Message(
                id=str(uuid.uuid4()),
                session_id=session_id,
                user_message=message,
                ai_draft=draft,
                status="pending" if needs_review else "auto",
                created_at=datetime.utcnow(),
            )
            db.add(msg)

            if needs_review:
                # 3a. Tell user to wait
                db.commit()
                await ws.send_json({
                    "type": "pending",
                    "msg_id": msg.id,
                    "text": "⏳ Your message is being reviewed by a human. Please wait…",
                })
                # 4. Notify reviewer dashboard
                await reviewer_mgr.broadcast({
                    "type": "new_item",
                    "id": msg.id,
                    "session_id": session_id,
                    "user_message": message,
                    "ai_draft": draft,
                    "created_at": msg.created_at.isoformat(),
                })
            else:
                # 3b. Auto-approved — reply immediately
                msg.final_response = draft
                db.commit()
                await ws.send_json({
                    "type": "response",
                    "msg_id": msg.id,
                    "text": draft,
                    "status": "auto",
                })
            db.close()

    except WebSocketDisconnect:
        user_mgr.disconnect(session_id)


# ── WebSocket: Reviewer Dashboard ─────────────────────────────────────

@app.websocket("/ws/review")
async def reviewer_websocket(ws: WebSocket):
    """
    Reviewer connects here.
    - Receives: { "type": "init_queue"|"new_item"|"resolved", ... }
    - Sends:    { "action": "approve"|"reject", "msg_id": "...",
                  "edited_text": "...", "note": "..." }
    """
    await reviewer_mgr.connect(ws)

    # Send the current pending queue when reviewer connects
    db = db_session()
    pending = db.query(Message).filter(Message.status == "pending").all()
    queue = [
        {
            "id": m.id,
            "session_id": m.session_id,
            "user_message": m.user_message,
            "ai_draft": m.ai_draft,
            "created_at": m.created_at.isoformat(),
        }
        for m in pending
    ]
    stats = _get_stats(db)
    db.close()

    await ws.send_json({"type": "init_queue", "queue": queue, "stats": stats})

    try:
        while True:
            data = await ws.receive_json()
            action     = data.get("action")       # "approve" or "reject"
            msg_id     = data.get("msg_id", "")
            edited_text= data.get("edited_text", "").strip()
            note       = data.get("note", "").strip()

            if action not in ("approve", "reject"):
                continue

            # Update DB
            db = db_session()
            msg = db.query(Message).filter(Message.id == msg_id).first()
            if not msg or msg.status != "pending":
                db.close()
                continue

            if action == "approve":
                final = edited_text or msg.ai_draft
                msg.status = "approved"
            else:
                final = edited_text or "❌ Your request was declined by our support team."
                msg.status = "rejected"

            msg.final_response = final
            msg.reviewer_note  = note
            # capture before closing session to avoid DetachedInstanceError
            msg_session_id = msg.session_id
            stats = _get_stats(db)
            db.commit()
            db.close()

            # Push final answer to the waiting user
            await user_mgr.send(msg_session_id, {
                "type":   "response",
                "msg_id": msg_id,
                "text":   final,
                "status": action,
                "note":   note,
            })

            # Tell all reviewer dashboards this item is resolved
            await reviewer_mgr.broadcast({
                "type":   "resolved",
                "id":     msg_id,
                "action": action,
                "stats":  stats,
            })

    except WebSocketDisconnect:
        reviewer_mgr.disconnect(ws)


# ── Stats helper ───────────────────────────────────────────────────────

def _get_stats(db) -> dict:
    counts = {}
    for s in ("pending", "approved", "rejected", "auto"):
        counts[s] = db.query(Message).filter(Message.status == s).count()
    return counts


# ── Serve Frontend ─────────────────────────────────────────────────────

app.mount("/", StaticFiles(directory="frontend", html=True), name="static")
