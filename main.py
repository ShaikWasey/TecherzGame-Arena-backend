import os
import random
import string
from collections import deque
from datetime import datetime, timezone
from typing import Any, Dict, Optional
import certifi
import socketio
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from motor.motor_asyncio import AsyncIOMotorClient

MONGO_URI = os.getenv("MONGO_URI", "").strip()
mongo_client: Optional[AsyncIOMotorClient] = None
stats_col = None

if MONGO_URI:
    mongo_client = AsyncIOMotorClient(MONGO_URI, tlsCAFile=certifi.where(), serverSelectionTimeoutMS=5000)
    db = mongo_client["nexus_arena_db"]
    stats_col = db["match_stats"]

sio = socketio.AsyncServer(async_mode="asgi", cors_allowed_origins="*")
app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
socket_app = socketio.ASGIApp(sio, other_asgi_app=app)

online_sids: set[str] = set()
queues: Dict[str, deque[str]] = {
    "tictactoe": deque(),
    "connect4": deque(),
    "rps": deque(),
    "draw": deque(),
    "thisorthat": deque(),
    "twotruths": deque(),
}
sid_queue: Dict[str, str] = {}
sid_room: Dict[str, str] = {}
rooms: Dict[str, Dict[str, Any]] = {}
memory_total_matches = 0

DRAW_WORDS = [
    "Rocket", "Dragon", "Bicycle", "Castle", "Volcano", "Penguin", "Telescope",
    "Guitar", "Submarine", "Lighthouse", "Pizza", "Cactus", "Helicopter", "Robot",
    "Pyramid", "Sunflower", "Snowman", "Anchor", "Crown", "Skateboard", "Camera",
    "Jellyfish", "Tornado", "Campfire", "Astronaut", "Microscope", "Waterfall"
]

THIS_OR_THAT_BANK = [
    ["Coffee", "Tea"], ["Mountains", "Beach"], ["Early Bird", "Night Owl"],
    ["Dogs", "Cats"], ["Movies", "Books"], ["Summer", "Winter"],
    ["Sweet", "Savory"], ["City Life", "Countryside"], ["iOS", "Android"],
    ["Video Games", "Board Games"], ["Pizza", "Burgers"], ["Rainy Day", "Sunny Day"],
    ["Road Trip", "Flight"], ["Marvel", "DC"], ["PC Gaming", "Console Gaming"],
    ["Sneakers", "Boots"], ["Cooking", "Takeout"], ["Comedy", "Horror"],
    ["Ocean", "Outer Space"], ["Introvert", "Extrovert"], ["Sunrise", "Sunset"],
    ["Past", "Future"], ["Rich & Famous", "Rich & Unknown"], ["Music", "Podcasts"],
    ["Ice Cream", "Cake"], ["Camping", "Luxury Hotel"], ["Texting", "Calling"]
]


async def record_completed_match(game: str, mode: str) -> int:
    global memory_total_matches
    memory_total_matches += 1
    if stats_col is not None:
        try:
            await stats_col.insert_one({
                "game": game,
                "mode": mode,
                "completedAt": datetime.now(timezone.utc),
            })
            return await stats_col.count_documents({})
        except Exception:
            return memory_total_matches
    return memory_total_matches


async def get_total_matches() -> int:
    if stats_col is not None:
        try:
            return await stats_col.count_documents({})
        except Exception:
            return memory_total_matches
    return memory_total_matches


def gen_code(length: int = 6) -> str:
    chars = string.ascii_uppercase + string.digits
    while True:
        code = "".join(random.choices(chars, k=length))
        if code not in rooms:
            return code


def remove_from_queues(sid: str) -> None:
    q_name = sid_queue.pop(sid, None)
    if q_name and q_name in queues:
        try:
            queues[q_name].remove(sid)
        except ValueError:
            pass


def init_game_state(game: str) -> Dict[str, Any]:
    if game == "tictactoe":
        return {"board": [""] * 9, "turn": 0, "winner": None, "line": []}
    if game == "connect4":
        return {"board": [[0] * 7 for _ in range(6)], "turn": 0, "winner": None, "line": []}
    if game == "rps":
        return {"scores": [0, 0], "round": 1, "choices": {}, "history": [], "winner": None}
    if game == "draw":
        word = random.choice(DRAW_WORDS)
        return {"round": 1, "maxRounds": 4, "drawer": 0, "word": word, "score": 0, "usedWords": [word], "solved": False}
    if game == "thisorthat":
        questions = random.sample(THIS_OR_THAT_BANK, 7)
        return {"questions": questions, "index": 0, "answers": {}, "matches": 0, "done": False}
    if game == "twotruths":
        return {"phase": "submit", "submissions": {}, "guesses": {}, "winner": None}
    return {}


async def broadcast_lobby_stats() -> None:
    total = await get_total_matches()
    await sio.emit("lobby_stats", {"online": len(online_sids), "totalMatches": total})


async def leave_current_room(sid: str, notify_peer: bool = True) -> None:
    room_id = sid_room.pop(sid, None)
    if not room_id:
        return
    await sio.leave_room(sid, room_id)
    room = rooms.get(room_id)
    if not room:
        return
    if sid in room["players"]:
        room["players"].remove(sid)
    if notify_peer and room["players"]:
        peer_sid = room["players"][0]
        await sio.emit("peer_left", {"mode": room["mode"]}, to=peer_sid)
        if room["mode"] == "random":
            sid_room.pop(peer_sid, None)
            await sio.leave_room(peer_sid, room_id)
            rooms.pop(room_id, None)
            return
    if not room["players"]:
        rooms.pop(room_id, None)


async def create_match(sid_a: str, sid_b: str, game: str, mode: str = "random", room_id: Optional[str] = None) -> None:
    rid = room_id or gen_code(8)
    chosen_game = game if game in queues else "tictactoe"
    state = init_game_state(chosen_game)
    rooms[rid] = {
        "id": rid,
        "mode": mode,
        "players": [sid_a, sid_b],
        "game": chosen_game,
        "state": state,
    }
    sid_room[sid_a] = rid
    sid_room[sid_b] = rid
    await sio.enter_room(sid_a, rid)
    await sio.enter_room(sid_b, rid)

    for idx, player_sid in enumerate([sid_a, sid_b]):
        client_state = dict(state)
        if chosen_game == "draw" and idx != state["drawer"]:
            client_state["word"] = "_" * len(state["word"])
        await sio.emit(
            "match_found",
            {
                "roomId": rid,
                "mode": mode,
                "playerIndex": idx,
                "game": chosen_game,
                "state": client_state,
            },
            to=player_sid,
        )


@app.get("/")
async def root_status() -> Dict[str, Any]:
    return {"service": "Nexus Arena Backend", "status": "live", "dbConnected": stats_col is not None}


@app.get("/health")
async def health_check() -> Dict[str, str]:
    return {"status": "ok"}


@sio.event
async def connect(sid: str, environ: Dict[str, Any]) -> None:
    online_sids.add(sid)
    await broadcast_lobby_stats()


@sio.event
async def disconnect(sid: str) -> None:
    online_sids.discard(sid)
    remove_from_queues(sid)
    await leave_current_room(sid, notify_peer=True)
    await broadcast_lobby_stats()


@sio.event
async def find_random(sid: str, data: Dict[str, Any]) -> None:
    game = data.get("game", "tictactoe")
    if game not in queues:
        game = "tictactoe"
    remove_from_queues(sid)
    await leave_current_room(sid, notify_peer=True)

    opponent: Optional[str] = None
    q = queues[game]
    while q:
        candidate = q.popleft()
        sid_queue.pop(candidate, None)
        if candidate != sid and candidate in online_sids:
            opponent = candidate
            break

    if opponent:
        await create_match(opponent, sid, game, mode="random")
    else:
        queues[game].append(sid)
        sid_queue[sid] = game
        await sio.emit("queued", {"game": game}, to=sid)


@sio.event
async def cancel_queue(sid: str) -> None:
    remove_from_queues(sid)
    await sio.emit("queue_cancelled", {}, to=sid)


@sio.event
async def create_private_room(sid: str, data: Dict[str, Any]) -> None:
    remove_from_queues(sid)
    await leave_current_room(sid, notify_peer=True)
    game = data.get("game", "tictactoe")
    if game not in queues:
        game = "tictactoe"
    rid = gen_code(6)
    rooms[rid] = {
        "id": rid,
        "mode": "private",
        "players": [sid],
        "game": game,
        "state": init_game_state(game),
    }
    sid_room[sid] = rid
    await sio.enter_room(sid, rid)
    await sio.emit("private_room_created", {"roomId": rid, "game": game}, to=sid)


@sio.event
async def join_private_room(sid: str, data: Dict[str, Any]) -> None:
    rid = str(data.get("roomId", "")).strip().upper()
    room = rooms.get(rid)
    if not room or room["mode"] != "private":
        await sio.emit("room_error", {"message": "Room not found or expired."}, to=sid)
        return
    if sid in room["players"]:
        return
    if len(room["players"]) >= 2:
        await sio.emit("room_error", {"message": "Room is already full."}, to=sid)
        return

    remove_from_queues(sid)
    await leave_current_room(sid, notify_peer=True)
    host_sid = room["players"][0]
    await create_match(host_sid, sid, room["game"], mode="private", room_id=rid)


@sio.event
async def leave_room(sid: str) -> None:
    remove_from_queues(sid)
    await leave_current_room(sid, notify_peer=True)


@sio.event
async def e2ee_pubkey(sid: str, data: Dict[str, Any]) -> None:
    rid = sid_room.get(sid)
    if not rid:
        return
    await sio.emit("e2ee_pubkey", {"publicKey": data.get("publicKey")}, room=rid, skip_sid=sid)


@sio.event
async def e2ee_message(sid: str, data: Dict[str, Any]) -> None:
    rid = sid_room.get(sid)
    if not rid:
        return
    await sio.emit(
        "e2ee_message",
        {"iv": data.get("iv"), "ciphertext": data.get("ciphertext"), "ts": data.get("ts")},
        room=rid,
        skip_sid=sid,
    )


@sio.event
async def typing(sid: str, data: Dict[str, Any]) -> None:
    rid = sid_room.get(sid)
    if not rid:
        return
    await sio.emit("typing", {"isTyping": bool(data.get("isTyping"))}, room=rid, skip_sid=sid)


@sio.event
async def switch_game(sid: str, data: Dict[str, Any]) -> None:
    rid = sid_room.get(sid)
    room = rooms.get(rid) if rid else None
    if not room or len(room["players"]) < 2:
        return
    new_game = data.get("game", "tictactoe")
    if new_game not in queues:
        return
    room["game"] = new_game
    room["state"] = init_game_state(new_game)
    for idx, player_sid in enumerate(room["players"]):
        client_state = dict(room["state"])
        if new_game == "draw" and idx != room["state"]["drawer"]:
            client_state["word"] = "_" * len(room["state"]["word"])
        await sio.emit(
            "game_switched",
            {"game": new_game, "playerIndex": idx, "state": client_state},
            to=player_sid,
        )


@sio.event
async def game_action(sid: str, data: Dict[str, Any]) -> None:
    rid = sid_room.get(sid)
    room = rooms.get(rid) if rid else None
    if not room or len(room["players"]) < 2:
        return
    p_idx = room["players"].index(sid)
    game = room["game"]
    state = room["state"]
    action = data.get("action")

    if action == "rematch":
        room["state"] = init_game_state(game)
        for idx, player_sid in enumerate(room["players"]):
            c_state = dict(room["state"])
            if game == "draw" and idx != room["state"]["drawer"]:
                c_state["word"] = "_" * len(room["state"]["word"])
            await sio.emit("game_state", {"game": game, "state": c_state}, to=player_sid)
        return

    if game == "tictactoe" and action == "move":
        cell = int(data.get("cell", -1))
        if state["winner"] is None and state["turn"] == p_idx and 0 <= cell < 9 and state["board"][cell] == "":
            state["board"][cell] = "X" if p_idx == 0 else "O"
            wins = [(0,1,2),(3,4,5),(6,7,8),(0,3,6),(1,4,7),(2,5,8),(0,4,8),(2,4,6)]
            for a, b, c in wins:
                if state["board"][a] and state["board"][a] == state["board"][b] == state["board"][c]:
                    state["winner"] = p_idx
                    state["line"] = [a, b, c]
                    break
            if state["winner"] is None and "" not in state["board"]:
                state["winner"] = "draw"
            if state["winner"] is None:
                state["turn"] = 1 - p_idx
            else:
                await record_completed_match(game, room["mode"])
                await broadcast_lobby_stats()
            await sio.emit("game_state", {"game": game, "state": state}, room=rid)

    elif game == "connect4" and action == "drop":
        col = int(data.get("col", -1))
        if state["winner"] is None and state["turn"] == p_idx and 0 <= col < 7:
            placed_row = -1
            for r in range(5, -1, -1):
                if state["board"][r][col] == 0:
                    state["board"][r][col] = p_idx + 1
                    placed_row = r
                    break
            if placed_row != -1:
                token = p_idx + 1
                board = state["board"]
                dirs = [(0,1),(1,0),(1,1),(1,-1)]
                for dr, dc in dirs:
                    cells = [(placed_row, col)]
                    for step in (1, -1):
                        nr, nc = placed_row + dr * step, col + dc * step
                        while 0 <= nr < 6 and 0 <= nc < 7 and board[nr][nc] == token:
                            cells.append((nr, nc))
                            nr += dr * step
                            nc += dc * step
                    if len(cells) >= 4:
                        state["winner"] = p_idx
                        state["line"] = cells
                        break
                if state["winner"] is None and all(board[0][c] != 0 for c in range(7)):
                    state["winner"] = "draw"
                if state["winner"] is None:
                    state["turn"] = 1 - p_idx
                else:
                    await record_completed_match(game, room["mode"])
                    await broadcast_lobby_stats()
                await sio.emit("game_state", {"game": game, "state": state}, room=rid)

    elif game == "rps" and action == "pick":
        choice = data.get("choice")
        if state["winner"] is None and choice in ("rock", "paper", "scissors") and str(p_idx) not in state["choices"]:
            state["choices"][str(p_idx)] = choice
            if len(state["choices"]) == 2:
                c0, c1 = state["choices"]["0"], state["choices"]["1"]
                if c0 == c1:
                    r_win = "draw"
                elif (c0 == "rock" and c1 == "scissors") or (c0 == "paper" and c1 == "rock") or (c0 == "scissors" and c1 == "paper"):
                    r_win = 0
                    state["scores"][0] += 1
                else:
                    r_win = 1
                    state["scores"][1] += 1
                state["history"].append({"round": state["round"], "c0": c0, "c1": c1, "winner": r_win})
                state["choices"] = {}
                state["round"] += 1
                if state["scores"][0] >= 3:
                    state["winner"] = 0
                elif state["scores"][1] >= 3:
                    state["winner"] = 1
                if state["winner"] is not None:
                    await record_completed_match(game, room["mode"])
                    await broadcast_lobby_stats()
                await sio.emit("game_state", {"game": game, "state": state}, room=rid)
            else:
                await sio.emit("rps_locked", {"lockedBy": p_idx}, room=rid)

    elif game == "draw":
        if action == "stroke" and p_idx == state["drawer"]:
            await sio.emit("draw_stroke", data.get("stroke"), room=rid, skip_sid=sid)
        elif action == "clear" and p_idx == state["drawer"]:
            await sio.emit("draw_clear", {}, room=rid, skip_sid=sid)
        elif action == "undo" and p_idx == state["drawer"]:
            await sio.emit("draw_undo", {}, room=rid, skip_sid=sid)
        elif action == "guess" and p_idx != state["drawer"] and not state["solved"]:
            guess = str(data.get("guess", "")).strip()
            if guess.lower() == state["word"].lower():
                state["score"] += 1
                state["solved"] = True
                await sio.emit("draw_solved", {"word": state["word"], "score": state["score"]}, room=rid)
            else:
                await sio.emit("draw_wrong_guess", {"guess": guess}, room=rid)
        elif action == "next_round":
            if state["round"] < state["maxRounds"]:
                state["round"] += 1
                state["drawer"] = 1 - state["drawer"]
                state["solved"] = False
                avail = [w for w in DRAW_WORDS if w not in state["usedWords"]] or DRAW_WORDS
                word = random.choice(avail)
                state["word"] = word
                state["usedWords"].append(word)
                for idx, player_sid in enumerate(room["players"]):
                    c_state = dict(state)
                    if idx != state["drawer"]:
                        c_state["word"] = "_" * len(word)
                    await sio.emit("game_state", {"game": game, "state": c_state}, to=player_sid)
            else:
                state["done"] = True
                await record_completed_match(game, room["mode"])
                await broadcast_lobby_stats()
                await sio.emit("game_state", {"game": game, "state": state}, room=rid)

    elif game == "thisorthat" and action == "answer":
        opt = int(data.get("option", -1))
        if not state["done"] and opt in (0, 1) and str(p_idx) not in state["answers"]:
            state["answers"][str(p_idx)] = opt
            if len(state["answers"]) == 2:
                a0, a1 = state["answers"]["0"], state["answers"]["1"]
                matched = a0 == a1
                if matched:
                    state["matches"] += 1
                q_pair = state["questions"][state["index"]]
                await sio.emit(
                    "tot_reveal",
                    {"a0": a0, "a1": a1, "matched": matched, "matches": state["matches"], "index": state["index"], "pair": q_pair},
                    room=rid,
                )
                state["answers"] = {}
                state["index"] += 1
                if state["index"] >= len(state["questions"]):
                    state["done"] = True
                    pct = round((state["matches"] / len(state["questions"])) * 100)
                    await record_completed_match(game, room["mode"])
                    await broadcast_lobby_stats()
                    await sio.emit("tot_complete", {"matches": state["matches"], "total": len(state["questions"]), "percent": pct}, room=rid)
            else:
                await sio.emit("tot_locked", {"lockedBy": p_idx}, room=rid)

    elif game == "twotruths":
        if action == "submit" and state["phase"] == "submit":
            items = data.get("statements", [])
            lie_idx = int(data.get("lieIndex", -1))
            if len(items) == 3 and lie_idx in (0, 1, 2):
                state["submissions"][str(p_idx)] = {"statements": items, "lieIndex": lie_idx}
                if len(state["submissions"]) == 2:
                    state["phase"] = "guess"
                    for idx, player_sid in enumerate(room["players"]):
                        opp_idx = str(1 - idx)
                        await sio.emit(
                            "tt_guess_phase",
                            {"opponentStatements": state["submissions"][opp_idx]["statements"]},
                            to=player_sid,
                        )
                else:
                    await sio.emit("tt_waiting", {"submittedBy": p_idx}, room=rid)
        elif action == "guess" and state["phase"] == "guess":
            guess_idx = int(data.get("guessIndex", -1))
            if guess_idx in (0, 1, 2) and str(p_idx) not in state["guesses"]:
                state["guesses"][str(p_idx)] = guess_idx
                if len(state["guesses"]) == 2:
                    state["phase"] = "reveal"
                    g0_correct = state["guesses"]["0"] == state["submissions"]["1"]["lieIndex"]
                    g1_correct = state["guesses"]["1"] == state["submissions"]["0"]["lieIndex"]
                    await record_completed_match(game, room["mode"])
                    await broadcast_lobby_stats()
                    await sio.emit(
                        "tt_reveal",
                        {
                            "submissions": state["submissions"],
                            "guesses": state["guesses"],
                            "results": [g0_correct, g1_correct],
                        },
                        room=rid,
                    )
                else:
                    await sio.emit("tt_guess_locked", {"lockedBy": p_idx}, room=rid)