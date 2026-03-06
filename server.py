"""
Chess multiplayer server — deploy on Render.com
  Build command:  pip install -r requirements.txt
  Start command:  uvicorn server:app --host 0.0.0.0 --port $PORT
"""

import asyncio, json, random, time, secrets
from collections import deque
from typing import Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

rooms: dict[str, "Room"] = {}

def gen_code() -> str:
    chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    for _ in range(500):
        c = "".join(random.choices(chars, k=6))
        if c not in rooms:
            return c
    return "".join(random.choices(chars, k=8))

DISCONNECT_GRACE = 300  # 5 minutes in seconds

class Room:
    def __init__(self, code: str, tc: Optional[int]):
        self.code = code
        self.tc = tc
        self.ws: dict[str, WebSocket] = {}
        self.tokens: dict[str, str] = {}          # color -> token
        self.disconnected_at: dict[str, Optional[float]] = {"w": None, "b": None}
        self.times: dict[str, Optional[float]] = {
            "w": float(tc) if tc else None,
            "b": float(tc) if tc else None
        }
        self.turn = "w"
        self.turn_start: Optional[float] = None
        self.started = False
        self.over = False
        self.chat: deque = deque(maxlen=10)        # last 10 messages

    async def send(self, color: str, msg: dict):
        ws = self.ws.get(color)
        if ws:
            try:
                await ws.send_text(json.dumps(msg))
            except Exception:
                pass

    async def broadcast(self, msg: dict):
        for color in list(self.ws):
            await self.send(color, msg)

    def commit_time(self, color: str) -> bool:
        if self.tc is None or self.turn_start is None:
            self.turn_start = time.time()
            return False
        elapsed = time.time() - self.turn_start
        self.times[color] = max(0.0, (self.times[color] or 0.0) - elapsed)
        self.turn_start = time.time()
        return self.times[color] <= 0

    def live_snapshot(self) -> dict:
        snap = dict(self.times)
        if self.tc is not None and self.turn_start is not None and not self.over:
            col = self.turn
            elapsed = time.time() - self.turn_start
            snap[col] = max(0.0, (snap[col] or 0.0) - elapsed)
        return snap

    def token_for(self, color: str) -> str:
        if color not in self.tokens:
            self.tokens[color] = secrets.token_hex(16)
        return self.tokens[color]

    def is_reconnect(self, color: str, token: str) -> bool:
        """Check if token matches and grace period is still valid."""
        if self.tokens.get(color) != token:
            return False
        disc = self.disconnected_at.get(color)
        if disc is None:
            return False
        if time.time() - disc > DISCONNECT_GRACE:
            return False
        return True

# ── Background ticker ───────────────────────────────────────
@app.on_event("startup")
async def on_startup():
    asyncio.create_task(_ticker())
    asyncio.create_task(_cleaner())

async def _ticker():
    while True:
        await asyncio.sleep(0.5)
        for room in list(rooms.values()):
            if not room.started or room.over or room.tc is None:
                continue
            snap = room.live_snapshot()
            await room.broadcast({"type": "tick", "times": snap})
            if snap.get(room.turn, 1) <= 0:
                room.over = True
                winner = "b" if room.turn == "w" else "w"
                await room.broadcast({"type": "timeout", "winner": winner})

async def _cleaner():
    """Remove rooms where both players have been disconnected for >10 min."""
    while True:
        await asyncio.sleep(60)
        now = time.time()
        to_del = []
        for code, room in rooms.items():
            if not room.ws:  # no active connections
                d_w = room.disconnected_at.get("w") or 0
                d_b = room.disconnected_at.get("b") or 0
                if now - max(d_w, d_b) > 600:
                    to_del.append(code)
        for code in to_del:
            del rooms[code]

# ── Health ───────────────────────────────────────────────────
@app.get("/")
@app.get("/health")
async def health():
    return {"status": "ok", "rooms": len(rooms)}

# ── WebSocket ────────────────────────────────────────────────
@app.websocket("/ws")
async def ws_handler(websocket: WebSocket):
    await websocket.accept()
    my_color: Optional[str] = None
    my_room:  Optional[Room] = None

    try:
        while True:
            raw = await websocket.receive_text()
            msg = json.loads(raw)
            t = msg.get("type")

            # CREATE ────────────────────────────────────────
            if t == "create":
                tc = msg.get("tc")
                if tc is not None:
                    tc = int(tc)
                code = gen_code()
                room = Room(code, tc)
                room.ws["w"] = websocket
                room.disconnected_at["w"] = None
                my_color = "w"
                my_room = room
                rooms[code] = room
                token = room.token_for("w")
                await websocket.send_text(json.dumps({
                    "type": "created", "code": code, "color": "w",
                    "tc": tc, "token": token
                }))

            # JOIN ──────────────────────────────────────────
            elif t == "join":
                code = str(msg.get("code", "")).upper().strip()
                room = rooms.get(code)
                if room is None:
                    await websocket.send_text(json.dumps(
                        {"type": "error", "msg": "Комната не найдена"}))
                elif len(room.ws) >= 2:
                    await websocket.send_text(json.dumps(
                        {"type": "error", "msg": "Комната уже заполнена"}))
                else:
                    room.ws["b"] = websocket
                    room.disconnected_at["b"] = None
                    my_color = "b"
                    my_room = room
                    room.started = True
                    room.turn_start = time.time()
                    token = room.token_for("b")
                    # send chat history to new joiner
                    await websocket.send_text(json.dumps({
                        "type": "chat_history",
                        "messages": list(room.chat)
                    }))
                    await room.broadcast({
                        "type": "start", "tc": room.tc,
                        "times": {"w": room.times["w"], "b": room.times["b"]},
                        "token": token
                    })

            # REJOIN ────────────────────────────────────────
            elif t == "rejoin":
                code  = str(msg.get("code", "")).upper().strip()
                token = msg.get("token", "")
                color = msg.get("color", "")
                room  = rooms.get(code)
                if room is None:
                    await websocket.send_text(json.dumps(
                        {"type": "error", "msg": "Комната не найдена"}))
                elif not room.is_reconnect(color, token):
                    await websocket.send_text(json.dumps(
                        {"type": "error", "msg": "Сессия истекла"}))
                else:
                    room.ws[color] = websocket
                    room.disconnected_at[color] = None
                    my_color = color
                    my_room = room
                    opp = "b" if color == "w" else "w"
                    await websocket.send_text(json.dumps({
                        "type": "rejoined",
                        "color": color,
                        "tc": room.tc,
                        "times": room.live_snapshot(),
                        "turn": room.turn,
                        "started": room.started,
                        "over": room.over,
                        "chat_history": list(room.chat)
                    }))
                    # notify opponent they're back
                    await room.send(opp, {"type": "opp_reconnected"})

            # MOVE ──────────────────────────────────────────
            elif t == "move" and my_room and my_color:
                if my_room.over:
                    continue
                timed_out = my_room.commit_time(my_color)
                new_turn = "b" if my_color == "w" else "w"
                my_room.turn = new_turn
                if timed_out:
                    my_room.over = True
                    winner = "b" if my_color == "w" else "w"
                    await my_room.broadcast({"type": "timeout", "winner": winner})
                else:
                    opp = "b" if my_color == "w" else "w"
                    await my_room.send(opp, {
                        "type": "move",
                        "move": msg["move"],
                        "times": {"w": my_room.times["w"], "b": my_room.times["b"]}
                    })

            # CHAT ──────────────────────────────────────────
            elif t == "chat" and my_room and my_color:
                text = str(msg.get("text", "")).strip()[:200]
                if not text:
                    continue
                entry = {"color": my_color, "text": text, "ts": int(time.time())}
                my_room.chat.append(entry)
                await my_room.broadcast({"type": "chat", "msg": entry})

            # REACT (emoji or text flash) ───────────────────
            elif t == "react" and my_room and my_color:
                content = str(msg.get("content", "")).strip()[:40]
                if not content:
                    continue
                await my_room.broadcast({
                    "type": "react",
                    "color": my_color,
                    "content": content
                })

            # GAMEOVER ──────────────────────────────────────
            elif t == "gameover" and my_room and my_color:
                if not my_room.over:
                    my_room.over = True
                    opp = "b" if my_color == "w" else "w"
                    await my_room.send(opp, {
                        "type": "gameover", "result": msg.get("result")
                    })

            # RESIGN ────────────────────────────────────────
            elif t == "resign" and my_room and my_color:
                if not my_room.over:
                    my_room.over = True
                    await my_room.broadcast({"type": "resign", "color": my_color})

    except WebSocketDisconnect:
        await _disconnect(my_room, my_color)
    except Exception as e:
        print(f"WS error: {e}")
        await _disconnect(my_room, my_color)


async def _disconnect(room: Optional["Room"], color: Optional[str]):
    if not room or not color:
        return
    room.ws.pop(color, None)
    room.disconnected_at[color] = time.time()
    opp = "b" if color == "w" else "w"
    # Notify opponent with grace period info
    await room.send(opp, {
        "type": "opp_disconnected",
        "grace": DISCONNECT_GRACE
    })
    # Schedule cleanup after grace period
    asyncio.create_task(_grace_cleanup(room, color))


async def _grace_cleanup(room: "Room", color: str):
    await asyncio.sleep(DISCONNECT_GRACE + 5)
    # If still disconnected after grace, the game is considered abandoned
    if room.disconnected_at.get(color) is not None and not room.over:
        room.over = True
        opp = "b" if color == "w" else "w"
        await room.send(opp, {"type": "opp_abandoned"})