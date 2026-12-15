"""
SYCOARD online server  (FastAPI + WebSockets + Neon Postgres)  -  single file.

Deploy on Render
----------------
  requirements.txt :  fastapi
                      uvicorn[standard]
                      asyncpg
  Build command    :  pip install -r requirements.txt
  Start command    :  uvicorn main:app --host 0.0.0.0 --port $PORT
  Environment      :  DATABASE_URL      Neon connection string of the *Sycoard* database (needed for persistence)
                      ALLOWED_ORIGINS   optional, comma separated, default "*"
                      TURN_URLS         optional, comma separated  e.g. turn:global.relay.metered.ca:80,turns:global.relay.metered.ca:443?transport=tcp
                      TURN_USERNAME     optional  } static TURN credentials (Metered, Twilio, ...)
                      TURN_CREDENTIAL   optional  }
                      TURN_SECRET       optional  shared secret of your own coturn ("use-auth-secret"); makes short-lived credentials
                      UPDATES_JSON      optional  JSON list that replaces the built-in "Updates" news, e.g.
                                        [{"date":"2026-12-01","title":"New board","body":"..."}]

Health check (for your cron job)
--------------------------------
  GET/HEAD /health              -> instant {"ok": true, ...}               (keeps Render awake)
  GET/HEAD /health?deep=1       -> also runs SELECT 1 on Neon, and retries the DB connection if it was down
  /healthz and /api/health are aliases.  Ping every 5-10 minutes (Render free instances sleep after 15 idle minutes).

How it works
------------
The server is the *referee*: it hosts the rooms (5-letter code, 2 seats; seat colour "blue" = the SILVER pieces on the orange half, "red" = the ORANGE pieces on the grey half), stores
every move in Neon, accepts a move only from the player it belongs to, in the right sequence, validates it with the
Sycoard rules engine (a Python port of the engine in index.html, checked move-for-move against the JavaScript one),
and relays each accepted move to both players, who apply it with the same engine.  Sycoard has no dice and no hidden
information, so the server never has to roll or shuffle anything.  The server also

  * rejects illegal moves,
  * knows when a game is over (7 dominated positions, both Safe spots, blocked position, or the clock of a TIMED
    match running out) and who won  ->  online LEADER BOARD (Elo rating, wins, losses) and TOURNAMENTS.

Features
  * rooms          POST /api/rooms {name,color,mode,minutes,watch}, POST /api/rooms/{code}/join
                   mode = "first7" (first to dominate 7 positions / both Safe spots)  or  "timed" (15 or 20 minutes,
                   most dominated positions wins, equal = draw).
  * chat + voice   text chat, emoji reactions, WebRTC voice (server only relays signalling)
  * WATCH          GET /api/live  lists watchable matches;  WebSocket /ws/{code}?watch=1  spectates one (read-only)
  * LEADER BOARD   GET /api/leaderboard?limit=20&me=<client id>
  * UPDATES        GET /api/updates   (edit UPDATES below, or set UPDATES_JSON)
  * TOURNAMENTS    knockout brackets for 4 or 8 players (always "first to dominate 7"):
                     POST /api/tournaments                create   -> {code, token, idx}
                     POST /api/tournaments/{code}/join    join     -> {code, token, idx}
                     GET  /api/tournaments/{code}         peek at a tournament (name, size, joined, status)
                     WebSocket /ws/t/{code}?token=...     live bracket + "your match is ready" (room code + seat token)
                   When the bracket is full the server creates every match room itself, and creates the next round
                   as soon as both semi-finalists are known.  A player who is absent for 5 minutes forfeits.
  * STORE          "Remove ads" (1 year / permanent) paid through PESAPAL (card / mobile money)
                     GET  /api/store                     price list
                     GET  /api/wallet                    {ads, ads_forever, ads_until}
                     POST /api/pay/order                 {item,phone,return_url} -> {ref, redirect_url}   (Pesapal checkout)
                     GET  /api/pay/status?ref=           asks Pesapal, credits the order once, returns the wallet
                     GET  /api/pay/ipn                   Pesapal instant payment notification (credits the order once)

ACCOUNTS         every purchase belongs to a signed-in account (email + password, optional Google sign-in)
                     POST /api/auth/register {email,password,name}   POST /api/auth/login {email,password}
                     POST /api/auth/google {credential}              GET  /api/auth/me     POST /api/auth/logout
                     POST /api/auth/forgot {email}  /  POST /api/auth/reset {email,code,password}   (reset code is e-mailed)
                     GET  /api/auth/config           {google_client_id, email_reset}
                   The browser sends  Authorization: Bearer <token>.  Passwords are stored as salted scrypt hashes, session
                   tokens only as SHA-256 hashes.  Signed-in players also keep their leader-board rating on every device.
                   Optional env:  GOOGLE_CLIENT_ID  (enables "Continue with Google")
                                  SMTP_HOST SMTP_PORT(587) SMTP_USER SMTP_PASS SMTP_FROM   (enables password-reset e-mails)

Pesapal environment variables (never put the keys in the code)
  PESAPAL_CONSUMER_KEY / PESAPAL_CONSUMER_SECRET   your Pesapal API 3.0 credentials
  PESAPAL_ENV        "live" (default) or "sandbox"
  PESAPAL_CURRENCY   default USD (must be a currency enabled on your Pesapal account)
  PESAPAL_IPN_ID     optional - if empty the server registers its own IPN url once (needs PUBLIC_URL)
  PUBLIC_URL         this server's public https address (Render sets RENDER_EXTERNAL_URL, which is used when this is empty)
  SITE_URL           optional - address of the game page (Vercel) Pesapal sends the player back to

If DATABASE_URL is missing or Neon is unreachable the server keeps working in memory only.
"""
import asyncio
import base64
import copy
import hashlib
import hmac
import json
import logging
import math
import os
import re
import secrets
import smtplib
import ssl
from email.message import EmailMessage
import time
import unicodedata
import urllib.error
import urllib.request
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg
from fastapi import FastAPI, Header, HTTPException, Request, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from starlette.websockets import WebSocketDisconnect

try:    # newer Starlette raises this when the peer vanished mid-handshake
    from starlette.websockets import WebSocketDisconnected
except ImportError:
    WebSocketDisconnected = WebSocketDisconnect
DISCONNECTS = (WebSocketDisconnect, WebSocketDisconnected)

log = logging.getLogger("sycoard")
logging.basicConfig(level=logging.INFO)

SERVER_VERSION = "1.0"
COLORS = ["blue", "red"]                                 # blue = orange half (pid 0), red = grey half (pid 1)
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"      # no 0/O/1/I
CODE_LEN = 5
ALLOWED_ACTIONS = {"move"}                    # "timeup" is only ever created by the server
RTC_KINDS = {"offer", "answer", "ice", "hangup", "decline", "busy"}
MAX_ROOMS = 5000
MAX_TOURS = 500
MAX_SPECTATORS = 50             # per match
MAX_MSG = 24000                 # biggest accepted WebSocket frame (SDP offers are a few KB)
CHAT_MAX = 300                  # characters per chat message
CHAT_KEEP = 100                 # messages kept per room
MEMORY_TTL = 6 * 3600           # drop idle rooms from memory after 6 h (they stay in Neon)
DB_TTL_DAYS = 3                 # delete rooms / tournaments from Neon after 3 days without activity
NOSHOW_SECONDS = int(os.getenv("TOUR_NOSHOW_SECONDS", "300"))   # tournament: a player absent this long forfeits the match
TOUR_SIZES = (4, 8)
TIMED_MINUTES = (15, 20)         # allowed lengths of a timed match

# ---- store: price list (the server is the only authority on what is charged) ------------------------------------
ADS = {                         # "Remove ads": one year, or permanent (days = None)
    "adsyear":    {"name": "Remove ads - 1 year", "days": 365, "usd": 1.99},
    "adsforever": {"name": "Remove ads - permanent", "days": None, "usd": 4.99},
}
FOREVER = 4102444800            # 2100-01-01: "permanent" is stored as this timestamp
PP_KEY = os.getenv("PESAPAL_CONSUMER_KEY", "").strip()
PP_SECRET = os.getenv("PESAPAL_CONSUMER_SECRET", "").strip()
PP_BASE = "https://cybqa.pesapal.com/pesapalv3" if os.getenv("PESAPAL_ENV", "live").lower().startswith("sand") else "https://pay.pesapal.com/v3"
PP_CURRENCY = os.getenv("PESAPAL_CURRENCY", "USD").strip().upper() or "USD"
ELO_START, ELO_K = 1000, 32
STARTED = time.time()

# "Updates" news shown in the game (newest first).  Edit here, or set the UPDATES_JSON environment variable.
UPDATES = [
    {"date": "2026-12-04", "title": "Sycoard is online",
     "body": "Play the Sycoard board game against the computer, a friend on the same device, or anyone online - with rooms, chat, voice, watch mode, tournaments and a leader board."},
]

POOL: Optional[asyncpg.Pool] = None
ROOMS: "dict[str, Room]" = {}
TOURS: "dict[str, Tournament]" = {}
BOARD: "dict[str, dict]" = {}
WALLET: "dict[str, dict]" = {}
ORDERS: "dict[str, dict]" = {}
MONEY_LOCK = asyncio.Lock()
USERS: "dict[str, dict]" = {}            # memory-only fallback (no database): id -> user
SESSIONS: "dict[str, dict]" = {}         # th -> {uid, expires}
RESETS: "dict[str, dict]" = {}           # email -> {ch, expires, tries}
SESSION_DAYS = 90
GOOGLE_CLIENT_ID = os.getenv("GOOGLE_CLIENT_ID", "").strip()
SMTP_HOST = os.getenv("SMTP_HOST", "").strip()
PP_TOKEN = {"t": "", "exp": 0.0}
PP_IPN = {"id": os.getenv("PESAPAL_IPN_ID", "").strip()}
LOAD_LOCK = asyncio.Lock()
DB_LOCK = asyncio.Lock()


# ----------------------------------------------------------------------------- database
def make_dsn(url: str):
    """Neon URLs carry sslmode / channel_binding query params that asyncpg does not take."""
    parts = urlsplit(url)
    q = [(k, v) for k, v in parse_qsl(parts.query) if k not in ("sslmode", "channel_binding")]
    return urlunsplit(parts._replace(query=urlencode(q))), parts.hostname or ""


SCHEMA = """
CREATE TABLE IF NOT EXISTS sycoard_rooms (
    code        TEXT PRIMARY KEY,
    status      TEXT NOT NULL,
    seats       JSONB NOT NULL,
    cfg         JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sycoard_moves (
    code    TEXT NOT NULL REFERENCES sycoard_rooms(code) ON DELETE CASCADE,
    seq     INT  NOT NULL,
    pid     INT  NOT NULL,
    action  JSONB NOT NULL,
    PRIMARY KEY (code, seq)
);
ALTER TABLE sycoard_rooms ADD COLUMN IF NOT EXISTS meta JSONB NOT NULL DEFAULT '{}'::jsonb;
CREATE TABLE IF NOT EXISTS sycoard_board (
    cid         TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    wins        INT  NOT NULL DEFAULT 0,
    losses      INT  NOT NULL DEFAULT 0,
    rating      INT  NOT NULL DEFAULT 1000,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS sycoard_board_rating ON sycoard_board(rating DESC);
CREATE TABLE IF NOT EXISTS sycoard_tours (
    code        TEXT PRIMARY KEY,
    data        JSONB NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sycoard_wallet (
    cid         TEXT PRIMARY KEY,
    ads_until   BIGINT NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sycoard_users (
    id          TEXT PRIMARY KEY,
    email       TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL,
    pw_hash     TEXT,
    google_sub  TEXT UNIQUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sycoard_sessions (
    th          TEXT PRIMARY KEY,
    uid         TEXT NOT NULL REFERENCES sycoard_users(id) ON DELETE CASCADE,
    expires     BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS sycoard_resets (
    email       TEXT PRIMARY KEY,
    ch          TEXT NOT NULL,
    expires     BIGINT NOT NULL,
    tries       INT NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS sycoard_orders (
    ref         TEXT PRIMARY KEY,
    cid         TEXT NOT NULL,
    item        TEXT NOT NULL,
    amount      NUMERIC(10,2) NOT NULL,
    currency    TEXT NOT NULL,
    tracking_id TEXT,
    status      TEXT NOT NULL DEFAULT 'PENDING',
    credited    BOOLEAN NOT NULL DEFAULT false,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sycoard_chat (
    code    TEXT NOT NULL REFERENCES sycoard_rooms(code) ON DELETE CASCADE,
    mid     INT  NOT NULL,
    seat    INT  NOT NULL,
    kind    TEXT NOT NULL,
    body    TEXT NOT NULL,
    ts      BIGINT NOT NULL,
    PRIMARY KEY (code, mid)
);
"""


async def init_db():
    global POOL
    url = os.getenv("DATABASE_URL", "").strip()
    if not url:
        log.warning("DATABASE_URL not set - running in memory-only mode")
        return
    dsn, host = make_dsn(url)
    try:
        pool = await asyncpg.create_pool(
            dsn,
            min_size=1,
            max_size=5,
            ssl=False if host in ("localhost", "127.0.0.1") else "require",
            statement_cache_size=0,                 # Neon's pooled endpoint (pgbouncer) needs this
            max_inactive_connection_lifetime=120,   # Neon suspends idle connections
            command_timeout=30,
            timeout=40,                             # first connect can wake a suspended Neon compute
        )
        async with pool.acquire() as con:
            await con.execute(SCHEMA)
        POOL = pool
        log.info("Neon connected")
    except Exception:
        log.exception("Could not connect to the database - running in memory-only mode")
        POOL = None


async def db_exec(sql: str, *args):
    if not POOL:
        return
    try:
        await POOL.execute(sql, *args)
    except Exception:
        log.exception("db write failed")


# ----------------------------------------------------------------------------- rules engine
# ---------------------------------------------------------------------------
# SYCOARD ENGINE  (rules are identical to the JavaScript engine in index.html)
# ---------------------------------------------------------------------------
_ROWS = [
    [(1, "O", 11), (3, "O", 9), (5, "O", 8), (7, "O", 10)],
    [(0, "O", 13), (2, "O", 7), (4, "O", "c"), (6, "O", 6), (8, "O", 12)],
    [(1, "O", 5), (3, "O", 3), (5, "O", 4), (7, "O", 2)],
    [(0, "G", "g"), (2, "G", 1), (4, "-", "ct"), (6, "O", 1), (8, "O", "g")],
    [(1, "G", 2), (3, "G", 4), (5, "G", 3), (7, "G", 5)],
    [(0, "G", 12), (2, "G", 6), (4, "G", "c"), (6, "G", 7), (8, "G", 13)],
    [(1, "G", 10), (3, "G", 8), (5, "G", 9), (7, "G", 11)],
]
SY_POS: List[Dict[str, Any]] = []
for _r, _row in enumerate(_ROWS):
    for _c, _side, _n in _row:
        SY_POS.append({"id": len(SY_POS), "c": _c, "r": _r, "side": _side,
                       "n": _n if isinstance(_n, int) else None})
SY_N = len(SY_POS)
SY_CENTER = 15
_BYCR = {(p["c"], p["r"]): p["id"] for p in SY_POS}
_DIRS = [(1, 1), (1, -1), (-1, 1), (-1, -1), (2, 0), (-2, 0), (0, 2), (0, -2)]   # diagonals + sideways / up / down
SY_NB = [[_BYCR.get((p["c"] + dc, p["r"] + dr), -1) for dc, dr in _DIRS] for p in SY_POS]
SY_LN = [[_BYCR.get((p["c"] + 2 * dc, p["r"] + 2 * dr), -1) for dc, dr in _DIRS] for p in SY_POS]
SY_GREEN_DIR: Dict[int, int] = {}                    # the green circles of the final board are ordinary positions
SY_SAFE_ROUTE = {0: 10, 3: 11, 27: 19, 30: 20}      # safe-spot arrows printed on the board (11 -> 3, 10 -> 4)
SY_HOME: List[Dict[int, int]] = [{}, {}]
for _p in SY_POS:
    if _p["n"] is not None:
        SY_HOME[0 if _p["side"] == "O" else 1][_p["n"]] = _p["id"]
SY_TARGET = [SY_HOME[1], SY_HOME[0]]                # piece n dominates the opponent's position n
_RULE = {6: {"max": 1, "own": True}, 12: {"max": 2, "own": True}, 13: {"max": 2}, 8: {"sp": 2}, 9: {"sp": 5}}


def _rule(n: int) -> Dict[str, Any]:
    return _RULE.get(n, {"max": 1})


SY_OPEN = {p["id"] for p in SY_POS if p["n"] is None}   # green, centre and lock spots: where the very first move of a game must land


class _Occ(list):
    rs: Optional[Dict[str, Any]] = None


def sy_occ(st: Dict[str, Any]) -> List[int]:
    occ = _Occ([-1] * SY_N)
    for p in range(2):
        for n in range(1, 14):
            occ[st["pos"][p][n - 1]] = p * 14 + n
    occ.rs = {"ban": st.get("ban") or [0, 0], "open": not st.get("moves")}   # ban[p] = piece p moved last turn · open = opening move
    return occ


def sy_reach(occ: List[int], pid: int, n: int, frm: int) -> Dict[int, List[int]]:
    """positions piece (pid, n) can reach this turn -> list of positions jumped over"""
    out: Dict[int, Tuple[int, List[int]]] = {}
    R = _rule(n)
    saved = occ[frm]
    occ[frm] = -1

    def put(pos: int, plen: int, over: List[int]) -> None:
        if pos == frm:
            return
        o = out.get(pos)
        if o is None or o[0] > plen:
            out[pos] = (plen, list(over))

    def rec(pos: int, jumps: int, jsp: bool, bonus_used: bool, plen: int, over: List[int], first: bool, ld: int = -1) -> None:
        dirs = [SY_GREEN_DIR[pos]] if (first and pos in SY_GREEN_DIR) else [0, 1, 2, 3, 4, 5, 6, 7]
        for d in dirs:
            m = SY_NB[pos][d]
            if m < 0:
                continue
            v = occ[m]
            if v < 0:
                if first:
                    put(m, plen + 1, over)
                elif R.get("sp") and jsp and not bonus_used:
                    put(m, plen + 1, over)
                continue
            land = SY_LN[pos][d]
            if land < 0 or occ[land] >= 0:
                continue
            yp, yn = v // 14, v % 14
            if R.get("own") and yp != pid:
                continue
            if m == SY_CENTER and yp != pid and yn == n and yn in (1, 3, 4):
                continue
            ok = False
            nb = bonus_used
            if R.get("sp"):
                if jumps == 0:
                    ok = True
                elif jsp and not bonus_used:
                    ok = True
                    nb = True
            else:
                ok = jumps < R["max"]
            if not ok:
                continue
            nj = jsp or (bool(R.get("sp")) and yn == R["sp"])
            no = over + [m]
            put(land, plen + 1, no)
            rec(land, jumps + 1, nj, nb, plen + 1, no, False, d)

    rec(frm, 0, False, False, 1, [], True)
    if n in (12, 13):               # straight leap over TWO adjacent pieces (12: own colour only - 13: any colour)
        for d in range(8):
            m1 = SY_NB[frm][d]
            m2 = SY_NB[m1][d] if m1 >= 0 else -1
            land = SY_NB[m2][d] if m2 >= 0 else -1
            if land < 0 or occ[m1] < 0 or occ[m2] < 0 or occ[land] >= 0:
                continue
            a, b = occ[m1], occ[m2]
            if n == 12 and (a // 14 != pid or b // 14 != pid):
                continue
            if (m1 == SY_CENTER and a // 14 != pid and a % 14 == n and a % 14 in (1, 3, 4)) or \
               (m2 == SY_CENTER and b // 14 != pid and b % 14 == n and b % 14 in (1, 3, 4)):
                continue
            put(land, 2, [m1, m2])
    sr = SY_SAFE_ROUTE.get(frm)
    if sr is not None and occ[sr] < 0:
        put(sr, 2, [])
    occ[frm] = saved
    res = {k: v[1] for k, v in out.items()}
    rs = getattr(occ, "rs", None)
    if rs:
        if rs["ban"][pid] == n:
            return {}                                       # the same piece may not move two turns in a row
        if rs["open"]:
            res = {k: v for k, v in res.items() if k in SY_OPEN}   # opening move: green, centre or lock spot only
    return res


def sy_has_moves(st: Dict[str, Any], pid: int, occ: Optional[List[int]] = None) -> bool:
    occ = occ or sy_occ(st)
    return any(sy_reach(occ, pid, n, st["pos"][pid][n - 1]) for n in range(1, 14))


def sy_dom_count(st: Dict[str, Any], pid: int) -> int:
    return sum(1 for n in range(1, 14) if st["pos"][pid][n - 1] == SY_TARGET[pid][n])


def sy_is_dom(st: Dict[str, Any], pid: int, n: int) -> bool:
    return st["pos"][pid][n - 1] == SY_TARGET[pid][n]


def sy_safe_win(st: Dict[str, Any], pid: int) -> bool:
    return sy_is_dom(st, pid, 10) and sy_is_dom(st, pid, 11)


def eng_init(cfg: Dict[str, Any]) -> Dict[str, Any]:
    pos = [[SY_HOME[p][n] for n in range(1, 14)] for p in range(2)]
    players = []
    for i, pl in enumerate(cfg.get("players") or []):
        players.append({"id": i, "name": pl.get("name") or f"Player {i + 1}", "color": "blue" if i == 0 else "red",
                        "type": pl.get("type") or "human", "difficulty": pl.get("difficulty") or "medium",
                        "uid": pl.get("uid")})
    turn = 1 if cfg.get("start") == 1 else 0
    return {"v": 1, "players": players, "pos": pos, "turn": turn, "awaiting": turn, "phase": "play",
            "winner": None, "reason": None, "mode": "timed" if cfg.get("mode") == "timed" else "first7",
            "minutes": int(cfg.get("minutes") or 15), "moves": 0, "jumps": [0, 0], "last": None,
            "lastN": [0, 0], "ban": [0, 0]}


def _end_by_count(s: Dict[str, Any], ev: List[Dict[str, Any]], reason: str) -> None:
    a, b = sy_dom_count(s, 0), sy_dom_count(s, 1)
    s["phase"], s["reason"], s["awaiting"] = "over", reason, -1
    s["winner"] = -1 if a == b else (0 if a > b else 1)
    ev.append({"t": "draw" if s["winner"] == -1 else "win", "pi": s["winner"], "reason": reason})


def _finish_turn(s: Dict[str, Any], ev: List[Dict[str, Any]]) -> None:
    occ = sy_occ(s)
    nxt = 1 - s["turn"]
    if sy_has_moves(s, nxt, occ):
        s["turn"] = nxt
    elif sy_has_moves(s, s["turn"], occ):
        ev.append({"t": "nomove", "pi": nxt})
    else:
        _end_by_count(s, ev, "blocked")
        return
    s["awaiting"] = s["turn"]


def eng_apply(state: Dict[str, Any], a: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]], Optional[str]]:
    s = copy.deepcopy(state)
    ev: List[Dict[str, Any]] = []
    if s["phase"] != "play":
        return None, [], "game over"
    if a.get("type") == "timeup":
        _end_by_count(s, ev, "time")
        return s, ev, None
    if a.get("type") != "move":
        return None, [], "bad action"
    pid = s["turn"]
    try:
        n, to = int(a.get("n")), int(a.get("to"))
    except (TypeError, ValueError):
        return None, [], "bad move"
    if n < 1 or n > 13 or to < 0 or to >= SY_N:
        return None, [], "bad move"
    occ = sy_occ(s)
    frm = s["pos"][pid][n - 1]
    r = sy_reach(occ, pid, n, frm)
    if to not in r:
        return None, [], "illegal move"
    over = r[to]
    was = sy_is_dom(s, pid, n)
    s["pos"][pid][n - 1] = to
    s["moves"] += 1
    s["jumps"][pid] += len(over)
    ev.append({"t": "move", "pi": pid, "n": n, "from": frm, "to": to,
               "over": [{"pi": occ[m] // 14, "n": occ[m] % 14} for m in over]})
    s["last"] = {"pi": pid, "n": n, "from": frm, "to": to}
    s.setdefault("lastN", [0, 0])[pid] = n
    now = sy_is_dom(s, pid, n)
    if now and not was:
        ev.append({"t": "dominate", "pi": pid, "n": n, "pos": to})
    if was and not now:
        ev.append({"t": "release", "pi": pid, "n": n, "pos": frm})
    if sy_dom_count(s, pid) >= 7 or sy_safe_win(s, pid):
        s["phase"], s["winner"], s["awaiting"] = "over", pid, -1
        s["reason"] = "safe" if sy_safe_win(s, pid) else "seven"
        ev.append({"t": "win", "pi": pid, "reason": s["reason"]})
        return s, ev, None
    o2 = sy_occ(s)
    o2.rs = {"ban": [0, 0], "open": False}                  # a piece is only barred while its owner has another piece that can move
    s["ban"] = [next((L for L in [s["lastN"][p]] if L and any(k != L and sy_reach(o2, p, k, s["pos"][p][k - 1]) for k in range(1, 14))), 0) for p in range(2)]
    _finish_turn(s, ev)
    return s, ev, None


def eng_replay(cfg: Dict[str, Any], log: List[Dict[str, Any]]) -> Tuple[Dict[str, Any], int]:
    """Replays a move log; returns (state, how many log entries were valid)."""
    st = eng_init(cfg)
    n = 0
    for m in log:
        act = m["action"] if isinstance(m, dict) and "action" in m else m
        ns, _ev, err = eng_apply(st, act)
        if err or ns is None:
            break
        st = ns
        n += 1
    return st, n


# ----------------------------------------------------------------------------- rooms
class Room:
    def __init__(self, code, status, seats, cfg=None, moves=None, chat=None, meta=None):
        self.code = code
        self.status = status            # waiting | playing | closed
        self.seats = seats              # [{name, color, token, cid}]
        self.cfg = cfg                  # engine config once two players are seated
        self.log = moves or []          # [{seq, pid, action}]
        self.chat = chat or []          # [{id, seat, kind('m'|'e'), text, ts}]
        self.chat_next = (self.chat[-1]["id"] + 1) if self.chat else 0
        self.meta = meta or {}          # {watch, scored, winner, tcode, r, m}
        self.game = None                # engine state (rebuilt from the log)
        self.rate: dict = {}            # (seat, bucket) -> [timestamps]
        self.sockets: "dict[int, WebSocket]" = {}
        self.spectators: "set[WebSocket]" = set()
        self.offline: "dict[int, float]" = {}   # seat -> since when it has been disconnected
        self.lock = asyncio.Lock()
        self.touched = time.time()
        self.pending = None             # open undo / restart request: {kind, seat, ts}


def rebuild_game(room: Room):
    """Replays the move log with the Python engine (also trims a log that no longer replays)."""
    if not room.cfg:
        room.game = None
        return
    room.game, n = eng_replay(room.cfg, room.log)
    if n < len(room.log):
        room.log = room.log[:n]


def pid_of(room: Room, seat: int) -> Optional[int]:
    """Player id the engine gives this seat: players are sorted by colour order."""
    if len(room.seats) < 2:
        return None
    order = sorted(range(len(room.seats)), key=lambda i: COLORS.index(room.seats[i]["color"]))
    return order.index(seat)


def seat_of_pid(room: Room, pid: int) -> Optional[int]:
    return next((i for i in range(len(room.seats)) if pid_of(room, i) == pid), None)


def seats_public(room: Room):
    return [
        {"name": s["name"], "color": s["color"], "pid": pid_of(room, i), "online": i in room.sockets}
        for i, s in enumerate(room.seats)
    ]


def ice_servers():
    """STUN is free; TURN (relay) is needed when both players are behind strict / mobile NATs."""
    servers = [{"urls": ["stun:stun.l.google.com:19302", "stun:stun1.l.google.com:19302"]}]
    urls = [u.strip() for u in os.getenv("TURN_URLS", "").split(",") if u.strip()]
    if urls:
        secret = os.getenv("TURN_SECRET", "")
        if secret:                                   # coturn "use-auth-secret": short-lived credentials
            user = f"{int(time.time()) + 6 * 3600}:sycoard"
            cred = base64.b64encode(hmac.new(secret.encode(), user.encode(), hashlib.sha1).digest()).decode()
            servers.append({"urls": urls, "username": user, "credential": cred})
        elif os.getenv("TURN_USERNAME"):
            servers.append({"urls": urls, "username": os.getenv("TURN_USERNAME"), "credential": os.getenv("TURN_CREDENTIAL", "")})
    return servers


def state_for(room: Room, seat: int, force: bool = False, spectator: bool = False):
    if spectator:       # read-only view: no seat, no chat, no voice servers
        return {"type": "state", "code": room.code, "status": room.status, "seat": -1, "pid": -1, "spectator": True,
                "seats": seats_public(room), "cfg": room.cfg, "log": room.log, "chat": [], "ice": [], "force": force,
                "watchers": len(room.spectators), "now": time.time()}
    return {
        "type": "state", "code": room.code, "status": room.status, "seat": seat,
        "pid": pid_of(room, seat), "seats": seats_public(room), "cfg": room.cfg,
        "log": room.log, "chat": room.chat, "ice": ice_servers(), "force": force,
        "watchers": len(room.spectators), "watch": bool(room.meta.get("watch")), "now": time.time(),
    }


async def send_safe(ws: WebSocket, payload: dict):
    try:
        await ws.send_json(payload)
    except Exception:
        pass


async def broadcast(room: Room, payload: dict, spectators: bool = True):
    targets = list(room.sockets.values()) + (list(room.spectators) if spectators else [])
    await asyncio.gather(*[send_safe(ws, payload) for ws in targets])


async def broadcast_state(room: Room):
    await asyncio.gather(
        *[send_safe(ws, state_for(room, seat)) for seat, ws in list(room.sockets.items())],
        *[send_safe(ws, state_for(room, -1, spectator=True)) for ws in list(room.spectators)])


async def presence(room: Room):
    await broadcast(room, {"type": "presence", "seats": seats_public(room), "watchers": len(room.spectators)})


async def load_room(code: str) -> Optional[Room]:
    if not POOL:
        return None
    try:
        row = await POOL.fetchrow("SELECT status, seats, cfg, meta FROM sycoard_rooms WHERE code=$1", code)
        if not row:
            return None
        rows = await POOL.fetch("SELECT seq, pid, action FROM sycoard_moves WHERE code=$1 ORDER BY seq", code)
        crow = await POOL.fetch(
            "SELECT mid, seat, kind, body, ts FROM sycoard_chat WHERE code=$1 ORDER BY mid DESC LIMIT $2", code, CHAT_KEEP)
    except Exception:
        log.exception("db read failed")
        return None
    moves = [{"seq": r["seq"], "pid": r["pid"], "action": json.loads(r["action"])} for r in rows]
    if any(m["seq"] != i for i, m in enumerate(moves)):
        moves = moves[: next(i for i, m in enumerate(moves) if m["seq"] != i)]
    chat = [{"id": c["mid"], "seat": c["seat"], "kind": c["kind"], "text": c["body"], "ts": c["ts"]} for c in reversed(crow)]
    meta = json.loads(row["meta"]) if row["meta"] else {}
    room = Room(code, row["status"], json.loads(row["seats"]), json.loads(row["cfg"]) if row["cfg"] else None, moves, chat, meta)
    rebuild_game(room)
    return room


async def get_room(code: str) -> Optional[Room]:
    code = (code or "").strip().upper()
    room = ROOMS.get(code)
    if room:
        room.touched = time.time()
        return room
    async with LOAD_LOCK:
        room = ROOMS.get(code)
        if not room:
            room = await load_room(code)
            if room:
                ROOMS[code] = room
    if room:
        room.touched = time.time()
        if room.game and room.game["phase"] == "over" and not room.meta.get("scored"):   # server restarted before scoring
            await conclude(room, seat_of_pid(room, room.game["winner"]) if room.game["winner"] in (0, 1) else None)
    return room


async def save_meta(room: Room):
    await db_exec("UPDATE sycoard_rooms SET meta=$2::jsonb, updated_at=now() WHERE code=$1", room.code, json.dumps(room.meta))


async def insert_room(code: str, status: str, seats, cfg, meta) -> bool:
    """Reserves a room code in Neon.  False when the code already exists."""
    if not POOL:
        return True
    try:
        got = await POOL.fetchval(
            "INSERT INTO sycoard_rooms(code,status,seats,cfg,meta) VALUES($1,$2,$3::jsonb,$4::jsonb,$5::jsonb) "
            "ON CONFLICT DO NOTHING RETURNING code", code, status, json.dumps(seats),
            json.dumps(cfg) if cfg else None, json.dumps(meta))
        return bool(got)
    except Exception:
        log.exception("db insert failed - room kept in memory only")
        return True


def new_code() -> str:
    return "".join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_LEN))


def clean_name(name: str, fallback: str) -> str:
    n = " ".join((name or "").split())[:18]
    return n or fallback


def clean_color(color: str) -> str:
    return color if color in COLORS else "blue"


def clean_cid(value) -> str:
    """Anonymous, browser-generated player id (used only for the leader board)."""
    v = value if isinstance(value, str) else ""
    if v.startswith("u_"):                           # "u_..." ids belong to signed-in accounts and are only ever set by the server
        return ""
    return v if 8 <= len(v) <= 64 and re.fullmatch(r"[A-Za-z0-9_-]+", v) else ""


def clean_action(a) -> Optional[dict]:
    """Only {"type":"move","n":1..13,"to":0..30} is ever accepted from a player."""
    if not isinstance(a, dict) or a.get("type") not in ALLOWED_ACTIONS:
        return None
    n, to = a.get("n"), a.get("to")
    if any(isinstance(v, bool) or not isinstance(v, int) for v in (n, to)) or not (1 <= n <= 13) or not (0 <= to < SY_N):
        return None
    return {"type": "move", "n": n, "to": to}


def clean_text(value, limit: int = CHAT_MAX) -> str:
    """Collapse whitespace, drop control characters (zero-width joiners used by emoji are kept)."""
    if not isinstance(value, str):
        return ""
    t = " ".join(value.split())
    t = "".join(ch for ch in t if unicodedata.category(ch) not in ("Cc", "Cs"))
    return t[:limit].strip()


def clean_emoji(value) -> str:
    e = clean_text(value, 12)
    return "" if (not e or any(ch.isalnum() for ch in e)) else e


def rate_ok(room, seat: int, bucket: str, limit: int, per: float) -> bool:
    now = time.time()
    lst = [t for t in room.rate.get((seat, bucket), []) if now - t < per]
    ok = len(lst) < limit
    if ok:
        lst.append(now)
    room.rate[(seat, bucket)] = lst
    return ok


# ----------------------------------------------------------------------------- leader board (Elo)
async def board_get(cid: str, name: str = "") -> dict:
    rec = BOARD.get(cid)
    if rec is None:
        rec = {"name": name or "Player", "wins": 0, "losses": 0, "rating": ELO_START}
        if POOL:
            try:
                row = await POOL.fetchrow("SELECT name, wins, losses, rating FROM sycoard_board WHERE cid=$1", cid)
                if row:
                    rec = dict(row)
            except Exception:
                log.exception("board read failed")
        if len(BOARD) > 20000 and POOL:
            BOARD.clear()
        BOARD[cid] = rec
    return rec


async def board_save(cid: str, rec: dict):
    await db_exec(
        "INSERT INTO sycoard_board(cid,name,wins,losses,rating,updated_at) VALUES($1,$2,$3,$4,$5,now()) "
        "ON CONFLICT (cid) DO UPDATE SET name=$2, wins=$3, losses=$4, rating=$5, updated_at=now()",
        cid, rec["name"], rec["wins"], rec["losses"], rec["rating"])


async def board_record(wcid: str, wname: str, lcid: str, lname: str):
    if not wcid or not lcid or wcid == lcid:
        return
    w, l = await board_get(wcid, wname), await board_get(lcid, lname)
    exp_w = 1 / (1 + 10 ** ((l["rating"] - w["rating"]) / 400))
    delta = max(1, round(ELO_K * (1 - exp_w)))
    w.update(name=wname or w["name"], wins=w["wins"] + 1, rating=w["rating"] + delta)
    l.update(name=lname or l["name"], losses=l["losses"] + 1, rating=max(100, l["rating"] - delta))
    await board_save(wcid, w)
    await board_save(lcid, l)


async def board_top(limit: int, me: str):
    limit = max(1, min(limit, 50))
    top, mine = [], None
    if POOL:
        try:
            rows = await POOL.fetch(
                "SELECT cid, name, wins, losses, rating FROM sycoard_board WHERE wins+losses>0 "
                "ORDER BY rating DESC, wins DESC, updated_at ASC LIMIT $1", limit)
            top = [dict(r) for r in rows]
            if me:
                r = await POOL.fetchrow("SELECT name, wins, losses, rating FROM sycoard_board WHERE cid=$1 AND wins+losses>0", me)
                if r:
                    mine = dict(r)
                    mine["rank"] = 1 + await POOL.fetchval(
                        "SELECT count(*) FROM sycoard_board WHERE wins+losses>0 AND rating>$1", mine["rating"])
        except Exception:
            log.exception("board query failed")
    else:
        ranked = sorted(((c, r) for c, r in BOARD.items() if r["wins"] + r["losses"] > 0),
                        key=lambda x: (-x[1]["rating"], -x[1]["wins"]))
        top = [dict(r, cid=c) for c, r in ranked[:limit]]
        if me and me in BOARD and BOARD[me]["wins"] + BOARD[me]["losses"] > 0:
            mine = dict(BOARD[me])
            mine["rank"] = 1 + sum(1 for _, r in ranked if r["rating"] > mine["rating"])
    out = []
    for i, r in enumerate(top):
        rank = 1 + sum(1 for x in top if x["rating"] > r["rating"])
        out.append({"rank": rank, "name": r["name"], "rating": r["rating"], "wins": r["wins"], "losses": r["losses"],
                    "me": bool(me) and r.get("cid") == me})
    if mine:
        mine = {"rank": mine["rank"], "name": mine["name"], "rating": mine["rating"], "wins": mine["wins"], "losses": mine["losses"]}
    return {"top": out, "me": mine}


# ----------------------------------------------------------------------------- game over -> scoring
async def conclude(room: Room, winner_seat: Optional[int]):
    """Called exactly once per match: records the result on the leader board and advances a tournament."""
    if room.meta.get("scored"):
        return
    if winner_seat is None:                  # draw (equal dominated positions when the clock ran out / nobody can move)
        room.meta["scored"] = True
        room.meta["winner"] = None
        await save_meta(room)
        return
    room.meta["scored"] = True
    room.meta["winner"] = winner_seat
    await save_meta(room)
    try:
        w, l = room.seats[winner_seat], room.seats[1 - winner_seat]
        await board_record(w.get("cid", ""), w["name"], l.get("cid", ""), l["name"])
    except Exception:
        log.exception("scoring failed")
    if room.meta.get("tcode"):
        try:
            await tour_match_done(room, winner_seat)
        except Exception:
            log.exception("tournament advance failed")


async def forfeit(room: Room, seat: int):
    """`seat` gave up (left, or stayed away too long): the other player wins."""
    async with room.lock:
        if room.status == "closed" or room.meta.get("scored"):
            return
        over = room.game is not None and room.game["phase"] == "over"
        room.status = "closed"
        await db_exec("UPDATE sycoard_rooms SET status='closed', updated_at=now() WHERE code=$1", room.code)
    await broadcast(room, {"type": "forfeit", "seat": seat})
    if not over and room.cfg:
        await conclude(room, 1 - seat)


# ----------------------------------------------------------------------------- app
async def janitor():
    while True:
        await asyncio.sleep(1800)
        now = time.time()
        for code, room in list(ROOMS.items()):
            if not room.sockets and now - room.touched > MEMORY_TTL:
                ROOMS.pop(code, None)
        for code, t in list(TOURS.items()):
            if not t.sockets and now - t.touched > MEMORY_TTL:
                TOURS.pop(code, None)
        await db_exec(f"DELETE FROM sycoard_rooms WHERE updated_at < now() - interval '{DB_TTL_DAYS} days'")
        await db_exec(f"DELETE FROM sycoard_tours WHERE updated_at < now() - interval '{DB_TTL_DAYS} days'")


async def timeup_room(room: Room):
    """The clock of a TIMED match ran out: the server ends the game (most dominated positions wins)."""
    async with room.lock:
        if room.status != "playing" or room.game is None or room.game["phase"] != "play":
            return
        nxt, _ev, err = eng_apply(room.game, {"type": "timeup"})
        if err or nxt is None:
            return
        room.game = nxt
        entry = {"seq": len(room.log), "pid": 0, "action": {"type": "timeup"}}
        room.log.append(entry)
        await broadcast(room, {"type": "action", **entry})
        if POOL:
            await db_exec(
                "WITH ins AS (INSERT INTO sycoard_moves(code,seq,pid,action) VALUES($1,$2,$3,$4::jsonb) "
                "ON CONFLICT DO NOTHING RETURNING 1) UPDATE sycoard_rooms SET updated_at=now() WHERE code=$1",
                room.code, entry["seq"], 0, json.dumps(entry["action"]))
        winner = nxt["winner"]
    await conclude(room, seat_of_pid(room, winner) if winner in (0, 1) else None)


async def watchdog():
    """Timed matches end when their clock runs out.  Tournament matches: a player who stays away for NOSHOW_SECONDS
    forfeits (so a bracket can never get stuck)."""
    tick = 0
    while True:
        await asyncio.sleep(3)
        tick += 1
        now = time.time()
        for room in list(ROOMS.values()):
            dl = (room.cfg or {}).get("deadline")
            if dl and room.status == "playing" and room.game and room.game["phase"] == "play" and now >= dl:
                try:
                    await timeup_room(room)
                except Exception:
                    log.exception("timeup failed")
        if tick % max(1, int(min(20, max(1, NOSHOW_SECONDS // 3)) // 3)) != 0:
            continue
        for t in list(TOURS.values()):
            if t.status != "running":
                continue
            for rnd in t.rounds:
                for mt in rnd:
                    room = ROOMS.get(mt["room"]) if mt.get("room") and mt["winner"] is None else None
                    if not room or room.meta.get("scored"):
                        continue
                    gone = [(since, s) for s, since in room.offline.items() if s not in room.sockets and now - since > NOSHOW_SECONDS]
                    if gone:
                        try:
                            await forfeit(room, min(gone)[1])
                        except Exception:
                            log.exception("watchdog forfeit failed")


@asynccontextmanager
async def lifespan(_: FastAPI):
    await init_db()
    task = asyncio.create_task(janitor())
    dog = asyncio.create_task(watchdog())
    yield
    task.cancel()
    dog.cancel()
    if POOL:
        await POOL.close()


app = FastAPI(title="SYCOARD online", lifespan=lifespan)
origins = [o.strip() for o in os.getenv("ALLOWED_ORIGINS", "*").split(",") if o.strip()]
app.add_middleware(CORSMiddleware, allow_origins=origins, allow_methods=["*"], allow_headers=["*"])


class RoomIn(BaseModel):
    name: str = ""
    color: str = "blue"
    cid: str = ""
    watch: bool = False
    mode: str = "first7"        # "first7" | "timed"  (create only)
    minutes: int = 15           # 15 or 20, timed matches only (create only)


class TourIn(BaseModel):
    name: str = ""          # player name
    color: str = "blue"
    cid: str = ""
    title: str = ""         # tournament name (create only)
    size: int = 4           # 4 or 8 (create only)


@app.api_route("/", methods=["GET", "HEAD"])
async def root():
    return {"service": "sycoard-online", "ok": True}


@app.api_route("/health", methods=["GET", "HEAD"])
@app.api_route("/healthz", methods=["GET", "HEAD"])
@app.api_route("/api/health", methods=["GET", "HEAD"])
async def health(deep: int = 0):
    """Cron-job target.  Plain call = instant.  ?deep=1 also touches Neon (and reconnects to it if it was down)."""
    db_ok = None
    if deep:
        if POOL is None and os.getenv("DATABASE_URL"):
            async with DB_LOCK:
                if POOL is None:
                    await init_db()
        if POOL is not None:
            try:
                await POOL.fetchval("SELECT 1")
                db_ok = True
            except Exception:
                log.exception("health: db check failed")
                db_ok = False
    return {
        "ok": True,
        "db": POOL is not None,
        "db_ok": db_ok,
        "rooms": len(ROOMS),
        "uptime_s": int(time.time() - STARTED),
        "time": int(time.time()),
    }


@app.post("/api/rooms")
async def create_room(body: RoomIn, authorization: Optional[str] = Header(None)):
    if len(ROOMS) >= MAX_ROOMS:
        raise HTTPException(503, "Server is busy, try again in a minute")
    token = secrets.token_urlsafe(24)
    seat = {"name": clean_name(body.name, "Player 1"), "color": clean_color(body.color), "token": token, "cid": await seat_cid(authorization, body.cid)}
    meta = {"watch": bool(body.watch), "mode": "timed" if body.mode == "timed" else "first7",
            "minutes": body.minutes if body.minutes in TIMED_MINUTES else 15}
    for _ in range(30):
        code = new_code()
        if code in ROOMS or not await insert_room(code, "waiting", [seat], None, meta):
            continue
        ROOMS[code] = Room(code, "waiting", [seat], meta=meta)
        return {"code": code, "token": token, "seat": 0}
    raise HTTPException(503, "Could not allocate a room code")


@app.post("/api/rooms/{code}/join")
async def join_room(code: str, body: RoomIn, authorization: Optional[str] = Header(None)):
    room = await get_room(code)
    if not room:
        raise HTTPException(404, "Room not found - check the code")
    async with room.lock:
        if room.status != "waiting" or len(room.seats) >= 2:
            raise HTTPException(409, "That room is already full")
        host = room.seats[0]
        color = clean_color(body.color)
        if color == host["color"]:
            color = next(c for c in COLORS if c != host["color"])
        name = clean_name(body.name, "Player 2")
        if name.lower() == host["name"].lower():
            name = name[:12] + " 2"
        token = secrets.token_urlsafe(24)
        cid = await seat_cid(authorization, body.cid)
        room.seats.append({"name": name, "color": color, "token": token, "cid": cid if cid != host.get("cid") else ""})
        room.status = "playing"
        timed = room.meta.get("mode") == "timed"
        room.cfg = {
            "players": [{"name": s["name"], "color": s["color"], "type": "human"} for s in sorted(room.seats, key=lambda s: COLORS.index(s["color"]))],
            "start": secrets.randbelow(2),
            "mode": "timed" if timed else "first7",
            "minutes": room.meta.get("minutes", 15),
        }
        if timed:
            room.cfg["deadline"] = int(time.time()) + room.cfg["minutes"] * 60
        rebuild_game(room)
        await db_exec(
            "UPDATE sycoard_rooms SET status='playing', seats=$2::jsonb, cfg=$3::jsonb, updated_at=now() WHERE code=$1",
            room.code, json.dumps(room.seats), json.dumps(room.cfg))
    await broadcast_state(room)         # tells the host (already in the lobby) that the game starts
    return {"code": room.code, "token": token, "seat": 1}


@app.get("/api/leaderboard")
async def leaderboard(limit: int = 20, me: str = "", authorization: Optional[str] = Header(None)):
    """Top players by Elo rating (everyone starts at 1000).  `me` = the browser's anonymous id (or the signed-in account) to get its own rank."""
    u = await user_from_header(authorization)
    return await board_top(limit, ("u_" + u["id"]) if u else clean_cid(me))


@app.get("/api/updates")
async def updates():
    items = UPDATES
    raw = os.getenv("UPDATES_JSON", "").strip()
    if raw:
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                items = [{"date": str(i.get("date", ""))[:20], "title": str(i.get("title", ""))[:80], "body": str(i.get("body", ""))[:400]}
                         for i in parsed if isinstance(i, dict)][:20]
        except ValueError:
            log.warning("UPDATES_JSON is not valid JSON - using the built-in list")
    return {"version": SERVER_VERSION, "items": items}


@app.get("/api/live")
async def live():
    """Matches that can be watched right now (rooms created with 'watch', and every tournament match)."""
    now, out = time.time(), []
    for room in list(ROOMS.values()):
        if room.status != "playing" or not room.meta.get("watch") or room.meta.get("scored") or len(room.seats) != 2:
            continue
        if now - room.touched > 900:
            continue
        t = TOURS.get(room.meta.get("tcode", ""))
        out.append({"code": room.code, "moves": len(room.log), "watchers": len(room.spectators), "touched": room.touched,
                    "players": [{"name": s["name"], "color": s["color"]} for s in room.seats],
                    "tournament": t.name if t else None})
    out.sort(key=lambda x: -x["touched"])
    for o in out:
        o.pop("touched")
    return {"matches": out[:30]}


@app.websocket("/ws/{code}")
async def ws_endpoint(ws: WebSocket, code: str, token: str = "", watch: int = 0):
    await ws.accept()
    room = await get_room(code)
    if watch:
        await spectate(ws, room)
        return
    seat = None
    if room:
        seat = next((i for i, s in enumerate(room.seats) if secrets.compare_digest(s["token"], token or "")), None)
    if room is None or seat is None:
        await send_safe(ws, {"type": "error", "fatal": True, "error": "Room not found or invalid session"})
        await ws.close(code=4404)
        return

    old = room.sockets.get(seat)
    room.sockets[seat] = ws
    room.offline.pop(seat, None)
    if old is not None and old is not ws:
        try:
            await old.close(code=4000)
        except Exception:
            pass
    await send_safe(ws, state_for(room, seat))
    await presence(room)

    try:
        while True:
            raw = await ws.receive_text()
            if len(raw) > MAX_MSG:
                continue
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(msg, dict):
                continue
            room.touched = time.time()
            kind = msg.get("type")
            if kind == "ping":
                await send_safe(ws, {"type": "pong"})
            elif kind == "sync":
                await send_safe(ws, state_for(room, seat, force=True))
            elif kind == "leave":
                playing = room.status == "playing" and room.game is not None and room.game["phase"] != "over" and not room.meta.get("scored")
                if playing:
                    await forfeit(room, seat)
                else:
                    async with room.lock:
                        if room.status != "closed":
                            room.status = "closed"
                            await db_exec("UPDATE sycoard_rooms SET status='closed', updated_at=now() WHERE code=$1", room.code)
                await broadcast(room, {"type": "left", "seat": seat})
                break
            elif kind == "action":
                await handle_action(room, seat, ws, msg)
            elif kind == "drag":
                await handle_drag(room, seat, msg)
            elif kind == "req":
                await handle_req(room, seat, ws, msg)
            elif kind == "req_reply":
                await handle_req_reply(room, seat, ws, msg)
            elif kind in ("chat", "emoji"):
                await handle_chat(room, seat, ws, msg, kind)
            elif kind == "rtc":
                await handle_rtc(room, seat, ws, msg)
    except DISCONNECTS:
        pass
    except Exception:
        log.exception("ws error")
    finally:
        if room.sockets.get(seat) is ws:
            room.sockets.pop(seat, None)
            room.offline[seat] = time.time()
            await presence(room)
        try:
            await ws.close()
        except Exception:
            pass


async def spectate(ws: WebSocket, room: Optional[Room]):
    """Read-only viewer: gets the state, every move, presence - never chat or voice, and cannot act."""
    if room is None or room.status != "playing" or not room.meta.get("watch"):
        await send_safe(ws, {"type": "error", "fatal": True, "error": "That match can't be watched (wrong code, finished, or the host did not allow viewers)"})
        await ws.close(code=4404)
        return
    if len(room.spectators) >= MAX_SPECTATORS:
        await send_safe(ws, {"type": "error", "fatal": True, "error": "Too many people are watching this match"})
        await ws.close(code=4429)
        return
    room.spectators.add(ws)
    await send_safe(ws, state_for(room, -1, spectator=True))
    await presence(room)
    try:
        while True:
            raw = await ws.receive_text()
            if len(raw) > 200:
                continue
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            kind = msg.get("type") if isinstance(msg, dict) else None
            if kind == "ping":
                await send_safe(ws, {"type": "pong"})
            elif kind == "sync":
                await send_safe(ws, state_for(room, -1, force=True, spectator=True))
            elif kind == "leave":
                break
    except DISCONNECTS:
        pass
    except Exception:
        log.exception("spectator error")
    finally:
        room.spectators.discard(ws)
        await presence(room)
        try:
            await ws.close()
        except Exception:
            pass


async def handle_action(room: Room, seat: int, ws: WebSocket, msg: dict):
    async with room.lock:
        if room.status != "playing" or room.game is None:
            await send_safe(ws, {"type": "reject", "reason": "status"})
            return
        pid = pid_of(room, seat)
        action = clean_action(msg.get("action"))
        seq = msg.get("seq")
        if action is None or msg.get("pid") != pid:
            await send_safe(ws, {"type": "reject", "reason": "invalid"})
            return
        if seq != len(room.log):                     # stale / duplicate / out of order
            await send_safe(ws, {"type": "reject", "reason": "seq", "expected": len(room.log)})
            return
        if room.game["awaiting"] != pid:             # not this player's turn
            await send_safe(ws, {"type": "reject", "reason": "turn"})
            return
        dl = (room.cfg or {}).get("deadline")
        if dl and time.time() > dl + 1:              # the clock is out - the watchdog ends the game
            await send_safe(ws, {"type": "reject", "reason": "time"})
            return
        nxt, _ev, err = eng_apply(room.game, action)
        if err or nxt is None:                       # not a legal move in this position
            await send_safe(ws, {"type": "reject", "reason": "illegal"})
            return
        room.game = nxt
        room.pending = None
        entry = {"seq": seq, "pid": pid, "action": action}
        room.log.append(entry)
        await broadcast(room, {"type": "action", **entry})
        if POOL:
            await db_exec(
                "WITH ins AS (INSERT INTO sycoard_moves(code,seq,pid,action) VALUES($1,$2,$3,$4::jsonb) "
                "ON CONFLICT DO NOTHING RETURNING 1) UPDATE sycoard_rooms SET updated_at=now() WHERE code=$1",
                room.code, seq, pid, json.dumps(action))
        won = nxt["phase"] == "over"
        winner = nxt["winner"]
    if won:
        await conclude(room, seat_of_pid(room, winner) if winner in (0, 1) else None)


async def handle_drag(room: Room, seat: int, msg: dict):
    """Live drag preview: the player on turn is sliding a piece.  Relayed (not stored, never changes the game) to the
    opponent and the spectators so they can see the piece and its direction in real time."""
    g = room.game
    if room.status != "playing" or g is None or g["phase"] != "play":
        return
    pid = pid_of(room, seat)
    if pid is None or g["awaiting"] != pid:
        return
    if not rate_ok(room, seat, "drag", 60, 1.0):
        return
    phase, n, x, y, to = msg.get("phase"), msg.get("n"), msg.get("x"), msg.get("y"), msg.get("to", -1)
    if phase not in ("start", "move", "end") or isinstance(n, bool) or not isinstance(n, int) or not 1 <= n <= 13:
        return
    for v in (x, y):
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
            return
    if isinstance(to, bool) or not isinstance(to, int) or not -1 <= to < SY_N:
        to = -1
    out = {"type": "drag", "pid": pid, "n": n, "phase": phase,
           "x": round(max(-15.0, min(115.0, float(x))), 2), "y": round(max(-15.0, min(115.0, float(y))), 2), "to": to}
    targets = [w for s, w in list(room.sockets.items()) if s != seat] + list(room.spectators)
    await asyncio.gather(*[send_safe(w, out) for w in targets])


async def handle_req(room: Room, seat: int, ws: WebSocket, msg: dict):
    """A player asks to undo their last move or to restart the match; the opponent has to accept."""
    async with room.lock:
        kind = msg.get("kind")
        if kind not in ("undo", "restart"):
            return

        async def no(reason: str):
            await send_safe(ws, {"type": "req_result", "ok": False, "kind": kind, "reason": reason})

        if room.status != "playing" or room.game is None or room.game["phase"] != "play":
            return await no("The match is not in progress")
        if room.meta.get("tcode"):
            return await no("Not available in tournament matches")
        pid = pid_of(room, seat)
        if kind == "undo" and not any(e["pid"] == pid and e["action"].get("type") == "move" for e in room.log):
            return await no("You have not made a move yet")
        opp = room.sockets.get(1 - seat)
        if opp is None:
            return await no("Your opponent is offline")
        room.pending = {"kind": kind, "seat": seat, "ts": time.time()}
        await send_safe(ws, {"type": "req_sent", "kind": kind})
        await send_safe(opp, {"type": "req", "kind": kind, "seat": seat})


async def handle_req_reply(room: Room, seat: int, ws: WebSocket, msg: dict):
    async with room.lock:
        pend = room.pending
        if not pend or pend["seat"] == seat or time.time() - pend["ts"] > 90:
            room.pending = None
            return
        room.pending = None
        kind = pend["kind"]
        if room.status != "playing" or room.game is None or room.game["phase"] != "play":
            return
        if not msg.get("accept"):
            await broadcast(room, {"type": "req_result", "ok": False, "kind": kind, "reason": "declined"}, spectators=False)
            return
        if kind == "undo":
            rp = pid_of(room, pend["seat"])
            idx = max((i for i, e in enumerate(room.log) if e["pid"] == rp and e["action"].get("type") == "move"), default=None)
            if idx is None:
                return
            room.log = room.log[:idx]                   # back to the position before the requester's last move
            keep = idx
        else:
            room.log = []
            keep = 0
            if (room.cfg or {}).get("deadline"):
                room.cfg["deadline"] = int(time.time()) + int(room.cfg.get("minutes") or 15) * 60
                await db_exec("UPDATE sycoard_rooms SET cfg=$2::jsonb, updated_at=now() WHERE code=$1", room.code, json.dumps(room.cfg))
        rebuild_game(room)
        if POOL:
            await db_exec("DELETE FROM sycoard_moves WHERE code=$1 AND seq>=$2", room.code, keep)
            await db_exec("UPDATE sycoard_rooms SET updated_at=now() WHERE code=$1", room.code)
        await broadcast(room, {"type": "req_result", "ok": True, "kind": kind}, spectators=False)
        await asyncio.gather(
            *[send_safe(w, state_for(room, s, force=True)) for s, w in list(room.sockets.items())],
            *[send_safe(w, state_for(room, -1, force=True, spectator=True)) for w in list(room.spectators)])


async def handle_chat(room: Room, seat: int, ws: WebSocket, msg: dict, kind: str):
    """Text message ('chat') or floating emoji reaction ('emoji'); both are stored and sent to both players."""
    if room.status != "playing":
        return
    if not rate_ok(room, seat, "chat", 10, 10.0):
        await send_safe(ws, {"type": "chat_err", "error": "You are sending too fast - wait a moment"})
        return
    if kind == "chat":
        text, k = clean_text(msg.get("text")), "m"
    else:
        text, k = clean_emoji(msg.get("emoji")), "e"
    if not text:
        return
    async with room.lock:
        entry = {"id": room.chat_next, "seat": seat, "kind": k, "text": text, "ts": int(time.time())}
        room.chat_next += 1
        room.chat.append(entry)
        del room.chat[:-CHAT_KEEP]
    await broadcast(room, {"type": "chat", "msg": entry}, spectators=False)
    await db_exec(
        "INSERT INTO sycoard_chat(code,mid,seat,kind,body,ts) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING",
        room.code, entry["id"], seat, k, text, entry["ts"])


async def handle_rtc(room: Room, seat: int, ws: WebSocket, msg: dict):
    """Voice-call signalling: validated and forwarded to the other player only."""
    k = msg.get("kind")
    if k not in RTC_KINDS or not rate_ok(room, seat, "rtc", 150, 10.0):
        return
    out = {"type": "rtc", "kind": k}
    if k in ("offer", "answer"):
        sdp = msg.get("sdp")
        if not isinstance(sdp, str) or not (10 < len(sdp) <= 16000):
            return
        out["sdp"] = sdp
    elif k == "ice":
        c = msg.get("candidate")
        if not isinstance(c, dict) or not isinstance(c.get("candidate"), str) or len(c["candidate"]) > 1000:
            return
        mid, idx = c.get("sdpMid"), c.get("sdpMLineIndex")
        out["candidate"] = {
            "candidate": c["candidate"],
            "sdpMid": mid if isinstance(mid, str) and len(mid) < 64 else None,
            "sdpMLineIndex": idx if isinstance(idx, int) and not isinstance(idx, bool) else None,
        }
    other = room.sockets.get(1 - seat)
    if other is None:
        if k == "offer":
            await send_safe(ws, {"type": "rtc", "kind": "unavailable"})
        return
    await send_safe(other, out)


# ----------------------------------------------------------------------------- accounts
def hash_pw(pw: str) -> str:
    salt = secrets.token_bytes(16)
    h = hashlib.scrypt(pw.encode(), salt=salt, n=2**14, r=8, p=1, dklen=32)
    return "scrypt$" + base64.b64encode(salt).decode() + "$" + base64.b64encode(h).decode()


def check_pw(pw: str, stored: Optional[str]) -> bool:
    try:
        kind, salt, h = (stored or "").split("$")
        if kind != "scrypt":
            return False
        calc = hashlib.scrypt(pw.encode(), salt=base64.b64decode(salt), n=2**14, r=8, p=1, dklen=32)
        return hmac.compare_digest(calc, base64.b64decode(h))
    except Exception:
        return False


def sha(x: str) -> str:
    return hashlib.sha256(x.encode()).hexdigest()


EMAIL_RE = re.compile(r"^[^@\s]{1,64}@[^@\s]+\.[^@\s]{2,}$")
AUTH_RATE: "dict[str, list]" = {}


def throttle(key: str, limit: int, per: float):
    now = time.time()
    lst = [t for t in AUTH_RATE.get(key, []) if now - t < per]
    if len(lst) >= limit:
        raise HTTPException(429, "Too many attempts - please wait a few minutes")
    AUTH_RATE[key] = lst + [now]
    if len(AUTH_RATE) > 20000:
        AUTH_RATE.clear()


def client_ip(req: Request) -> str:
    fwd = req.headers.get("x-forwarded-for", "")
    return (fwd.split(",")[0].strip() if fwd else (req.client.host if req.client else "?")) or "?"


async def user_by(field: str, value: str) -> Optional[dict]:
    if POOL:
        try:
            row = await POOL.fetchrow(f"SELECT id, email, name, pw_hash, google_sub FROM sycoard_users WHERE {field}=$1", value)
            return dict(row) if row else None
        except Exception:
            log.exception("user read failed")
            raise HTTPException(503, "Accounts are temporarily unavailable")
    return next((u for u in USERS.values() if u.get(field) == value), None)


async def user_create(email: str, name: str, pw_hash: Optional[str], google_sub: Optional[str] = None) -> dict:
    u = {"id": secrets.token_hex(16), "email": email, "name": name, "pw_hash": pw_hash, "google_sub": google_sub}
    if POOL:
        try:
            await POOL.execute("INSERT INTO sycoard_users(id,email,name,pw_hash,google_sub) VALUES($1,$2,$3,$4,$5)",
                               u["id"], email, name, pw_hash, google_sub)
        except asyncpg.UniqueViolationError:
            raise HTTPException(409, "That email already has an account - sign in instead") from None
        except Exception:
            log.exception("user insert failed")
            raise HTTPException(503, "Accounts are temporarily unavailable") from None
    else:
        if any(x["email"] == email for x in USERS.values()):
            raise HTTPException(409, "That email already has an account - sign in instead")
        USERS[u["id"]] = u
    return u


async def user_update(uid: str, **fields):
    if POOL:
        sets = ", ".join(f"{k}=${i + 2}" for i, k in enumerate(fields))
        await db_exec(f"UPDATE sycoard_users SET {sets} WHERE id=$1", uid, *fields.values())
    elif uid in USERS:
        USERS[uid].update(fields)


async def session_create(uid: str) -> str:
    tok = secrets.token_urlsafe(32)
    exp = int(time.time() + SESSION_DAYS * 86400)
    if POOL:
        await db_exec("INSERT INTO sycoard_sessions(th,uid,expires) VALUES($1,$2,$3)", sha(tok), uid, exp)
    else:
        SESSIONS[sha(tok)] = {"uid": uid, "expires": exp}
    return tok


async def user_from_header(authorization: Optional[str]) -> Optional[dict]:
    if not authorization or not authorization.lower().startswith("bearer "):
        return None
    th = sha(authorization[7:].strip())
    uid = None
    if POOL:
        try:
            row = await POOL.fetchrow("SELECT uid FROM sycoard_sessions WHERE th=$1 AND expires>$2", th, int(time.time()))
            uid = row["uid"] if row else None
        except Exception:
            log.exception("session read failed")
            return None
    else:
        ss = SESSIONS.get(th)
        uid = ss["uid"] if ss and ss["expires"] > time.time() else None
    if not uid:
        return None
    if POOL:
        return await user_by("id", uid)
    return USERS.get(uid)


async def require_user(authorization: Optional[str]) -> dict:
    u = await user_from_header(authorization)
    if not u:
        raise HTTPException(401, "Please sign in")
    return u


async def seat_cid(authorization: Optional[str], anon_cid) -> str:
    """Leader-board / wallet identity of a player: the account when signed in, otherwise the anonymous browser id."""
    u = await user_from_header(authorization)
    return ("u_" + u["id"]) if u else clean_cid(anon_cid)


def public_user(u: dict) -> dict:
    return {"id": u["id"], "email": u["email"], "name": u["name"]}


def clean_email(e) -> str:
    e = (e or "").strip().lower()[:120] if isinstance(e, str) else ""
    if not EMAIL_RE.match(e):
        raise HTTPException(400, "Enter a valid email address")
    return e


def clean_password(p) -> str:
    if not isinstance(p, str) or not 8 <= len(p) <= 128:
        raise HTTPException(400, "Password must be 8 to 128 characters")
    return p


def send_mail(to: str, subject: str, text: str):
    host = SMTP_HOST
    msg = EmailMessage()
    msg["From"] = os.getenv("SMTP_FROM", os.getenv("SMTP_USER", "no-reply@sycoard.app"))
    msg["To"], msg["Subject"] = to, subject
    msg.set_content(text)
    port = int(os.getenv("SMTP_PORT", "587"))
    ctx = ssl.create_default_context()
    if port == 465:
        with smtplib.SMTP_SSL(host, port, context=ctx, timeout=20) as sm:
            if os.getenv("SMTP_USER"):
                sm.login(os.getenv("SMTP_USER"), os.getenv("SMTP_PASS", ""))
            sm.send_message(msg)
    else:
        with smtplib.SMTP(host, port, timeout=20) as sm:
            sm.starttls(context=ctx)
            if os.getenv("SMTP_USER"):
                sm.login(os.getenv("SMTP_USER"), os.getenv("SMTP_PASS", ""))
            sm.send_message(msg)


class RegIn(BaseModel):
    email: str = ""
    password: str = ""
    name: str = ""


class GoogleIn(BaseModel):
    credential: str = ""


class ResetIn(BaseModel):
    email: str = ""
    code: str = ""
    password: str = ""


@app.get("/api/auth/config")
async def auth_config():
    return {"google_client_id": GOOGLE_CLIENT_ID, "email_reset": bool(SMTP_HOST)}


@app.post("/api/auth/register")
async def auth_register(body: RegIn, req: Request):
    throttle("reg:" + client_ip(req), 10, 3600)
    email, pw = clean_email(body.email), clean_password(body.password)
    name = clean_name(body.name, "") or email.split("@")[0][:18]
    u = await user_create(email, name, await asyncio.to_thread(hash_pw, pw))
    return {"token": await session_create(u["id"]), "user": public_user(u)}


@app.post("/api/auth/login")
async def auth_login(body: RegIn, req: Request):
    email = clean_email(body.email)
    throttle("login:" + client_ip(req), 30, 900)
    throttle("loginmail:" + email, 10, 900)
    u = await user_by("email", email)
    ok = await asyncio.to_thread(check_pw, body.password or "", u.get("pw_hash") if u else "scrypt$AAAA$AAAA")
    if not u or not ok:
        raise HTTPException(401, "Wrong email or password")
    return {"token": await session_create(u["id"]), "user": public_user(u)}


@app.post("/api/auth/google")
async def auth_google(body: GoogleIn, req: Request):
    if not GOOGLE_CLIENT_ID:
        raise HTTPException(503, "Google sign-in is not set up")
    throttle("google:" + client_ip(req), 30, 900)
    def _tokeninfo() -> dict:
        try:
            with urllib.request.urlopen("https://oauth2.googleapis.com/tokeninfo?id_token=" + urllib.request.quote(body.credential[:4000], safe=""), timeout=15) as r:
                return json.loads(r.read().decode() or "{}")
        except Exception:
            return {}
    info = await asyncio.to_thread(_tokeninfo)
    if info.get("aud") != GOOGLE_CLIENT_ID or str(info.get("email_verified")).lower() != "true" or not info.get("sub") or not info.get("email"):
        raise HTTPException(401, "Google sign-in failed")
    email = clean_email(info["email"])
    u = await user_by("google_sub", info["sub"]) or await user_by("email", email)
    if u is None:
        u = await user_create(email, clean_name(info.get("given_name") or info.get("name") or "", "") or email.split("@")[0][:18], None, info["sub"])
    elif not u.get("google_sub"):
        await user_update(u["id"], google_sub=info["sub"])
    return {"token": await session_create(u["id"]), "user": public_user(u)}


@app.get("/api/auth/me")
async def auth_me(authorization: Optional[str] = Header(None)):
    return {"user": public_user(await require_user(authorization))}


@app.post("/api/auth/logout")
async def auth_logout(authorization: Optional[str] = Header(None)):
    if authorization and authorization.lower().startswith("bearer "):
        th = sha(authorization[7:].strip())
        if POOL:
            await db_exec("DELETE FROM sycoard_sessions WHERE th=$1", th)
        SESSIONS.pop(th, None)
    return {"ok": True}


@app.post("/api/auth/forgot")
async def auth_forgot(body: RegIn, req: Request):
    if not SMTP_HOST:
        raise HTTPException(503, "Password reset by email is not set up yet - contact support")
    email = clean_email(body.email)
    throttle("forgot:" + client_ip(req), 10, 3600)
    throttle("forgotmail:" + email, 3, 3600)
    u = await user_by("email", email)
    if u:
        code = f"{secrets.randbelow(1000000):06d}"
        rec = {"ch": sha(email + code), "expires": int(time.time() + 900), "tries": 0}
        RESETS[email] = rec
        await db_exec("INSERT INTO sycoard_resets(email,ch,expires,tries) VALUES($1,$2,$3,0) "
                      "ON CONFLICT (email) DO UPDATE SET ch=$2, expires=$3, tries=0", email, rec["ch"], rec["expires"])
        try:
            await asyncio.to_thread(send_mail, email, "Your SYCOARD password reset code",
                                    f"Your SYCOARD password reset code is {code}\n\nIt works for 15 minutes. If you did not ask for it, ignore this email - your account is safe.")
        except Exception:
            log.exception("could not send reset email")
            raise HTTPException(502, "Could not send the email - try again later") from None
    return {"ok": True}                # same answer whether or not the account exists


@app.post("/api/auth/reset")
async def auth_reset(body: ResetIn, req: Request):
    email, pw = clean_email(body.email), clean_password(body.password)
    throttle("reset:" + client_ip(req), 20, 3600)
    rec = RESETS.get(email)
    if rec is None and POOL:
        row = await POOL.fetchrow("SELECT ch, expires, tries FROM sycoard_resets WHERE email=$1", email)
        rec = dict(row) if row else None
    if not rec or rec["expires"] < time.time() or rec["tries"] >= 5:
        raise HTTPException(400, "That code has expired - ask for a new one")
    if not hmac.compare_digest(rec["ch"], sha(email + re.sub(r"\D", "", body.code))):
        rec["tries"] += 1
        RESETS[email] = rec
        await db_exec("UPDATE sycoard_resets SET tries=$2 WHERE email=$1", email, rec["tries"])
        raise HTTPException(400, "That code is not right")
    u = await user_by("email", email)
    if not u:
        raise HTTPException(400, "That code has expired - ask for a new one")
    await user_update(u["id"], pw_hash=await asyncio.to_thread(hash_pw, pw))
    RESETS.pop(email, None)
    await db_exec("DELETE FROM sycoard_resets WHERE email=$1", email)
    if POOL:                                           # sign out everywhere else
        await db_exec("DELETE FROM sycoard_sessions WHERE uid=$1", u["id"])
    else:
        for k in [k for k, v in SESSIONS.items() if v["uid"] == u["id"]]:
            SESSIONS.pop(k, None)
    return {"token": await session_create(u["id"]), "user": public_user(u)}


# ----------------------------------------------------------------------------- store: wallet, orders, Pesapal
async def wallet_get(cid: str) -> dict:
    w = WALLET.get(cid)
    if w is None:
        w = {"ads_until": 0}
        if POOL:
            try:
                row = await POOL.fetchrow("SELECT ads_until FROM sycoard_wallet WHERE cid=$1", cid)
                if row:
                    w = dict(row)
            except Exception:
                log.exception("wallet read failed")
        if len(WALLET) > 20000 and POOL:
            WALLET.clear()
        WALLET[cid] = w
    return w


async def wallet_save(cid: str, w: dict):
    await db_exec(
        "INSERT INTO sycoard_wallet(cid,ads_until,updated_at) VALUES($1,$2,now()) "
        "ON CONFLICT (cid) DO UPDATE SET ads_until=$2, updated_at=now()", cid, w.get("ads_until", 0))


def wallet_view(w: dict) -> dict:
    ads = w.get("ads_until", 0)
    return {"ads": ads > time.time(), "ads_forever": ads >= FOREVER, "ads_until": ads if 0 < ads < FOREVER else 0}


def money(x) -> str:
    return f"{float(x):.2f}"


def item_of(item: str):
    if item in ADS:
        return "ads", ADS[item]
    return None, None


async def order_get(ref: str) -> Optional[dict]:
    o = ORDERS.get(ref)
    if o is None and POOL:
        try:
            row = await POOL.fetchrow("SELECT ref, cid, item, amount, currency, tracking_id, status, credited FROM sycoard_orders WHERE ref=$1", ref)
            if row:
                o = dict(row)
                o["amount"] = money(o["amount"])
                ORDERS[ref] = o
        except Exception:
            log.exception("order read failed")
    return o


async def order_save(o: dict):
    await db_exec(
        "INSERT INTO sycoard_orders(ref,cid,item,amount,currency,tracking_id,status,credited,updated_at) VALUES($1,$2,$3,$4::numeric,$5,$6,$7,$8,now()) "
        "ON CONFLICT (ref) DO UPDATE SET tracking_id=$6, status=$7, credited=$8, updated_at=now()",
        o["ref"], o["cid"], o["item"], o["amount"], o["currency"], o.get("tracking_id"), o["status"], o["credited"])


async def credit_order(o: dict, info: dict) -> bool:
    """Called with Pesapal's own transaction status.  Adds the ad-free time exactly once, only when the amount is right."""
    async with MONEY_LOCK:
        if o["credited"]:
            return False
        code = info.get("status_code")
        desc = str(info.get("payment_status_description", "")).upper()
        if code in (2, 3) or desc in ("FAILED", "REVERSED", "INVALID"):
            o["status"] = desc or "FAILED"
            await order_save(o)
            return False
        if not (code == 1 or desc == "COMPLETED"):
            return False
        try:
            paid_ok = abs(float(info.get("amount", 0)) - float(o["amount"])) < 0.005 and str(info.get("currency", o["currency"])).upper() == o["currency"]
        except (TypeError, ValueError):
            paid_ok = False
        if not paid_ok:
            log.error("order %s: Pesapal amount/currency does not match - not credited (%s)", o["ref"], info)
            o["status"] = "MISMATCH"
            await order_save(o)
            return False
        kind, it = item_of(o["item"])
        w = await wallet_get(o["cid"])
        if kind == "ads":
            w["ads_until"] = FOREVER if it["days"] is None else int(min(FOREVER, max(w.get("ads_until", 0), time.time()) + it["days"] * 86400))
        o["credited"], o["status"] = True, "COMPLETED"
        await wallet_save(o["cid"], w)
        await order_save(o)
        return True


def _http(method: str, url: str, body, token: str) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={
        "Accept": "application/json", "Content-Type": "application/json", "User-Agent": "SycoardServer/2.1",
        **({"Authorization": f"Bearer {token}"} if token else {})})
    try:
        with urllib.request.urlopen(req, timeout=25) as r:
            return json.loads(r.read().decode() or "{}")
    except urllib.error.HTTPError as e:
        txt = e.read().decode(errors="replace")[:300]
        log.error("Pesapal HTTP %s on %s: %s", e.code, url.split("/v3")[-1], txt)
        raise HTTPException(502, "The payment provider refused the request") from None
    except Exception:
        log.exception("Pesapal request failed")
        raise HTTPException(502, "Could not reach the payment provider") from None


async def pp_call(method: str, path: str, body=None, auth: bool = True) -> dict:
    token = await pp_token() if auth else ""
    return await asyncio.to_thread(_http, method, PP_BASE + path, body, token)


async def pp_token() -> str:
    if PP_TOKEN["t"] and time.time() < PP_TOKEN["exp"]:
        return PP_TOKEN["t"]
    if not (PP_KEY and PP_SECRET):
        raise HTTPException(503, "Payments are not set up on the server yet")
    r = await asyncio.to_thread(_http, "POST", PP_BASE + "/api/Auth/RequestToken", {"consumer_key": PP_KEY, "consumer_secret": PP_SECRET}, "")
    if not r.get("token"):
        log.error("Pesapal token error: %s", r.get("error") or r.get("message"))
        raise HTTPException(502, "Payment provider login failed - check the Pesapal keys")
    PP_TOKEN.update(t=r["token"], exp=time.time() + 240)
    return PP_TOKEN["t"]


async def pp_ipn_id() -> str:
    if PP_IPN["id"]:
        return PP_IPN["id"]
    base = (os.getenv("PUBLIC_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").strip().rstrip("/")
    if not base.startswith("https://"):
        raise HTTPException(503, "Set PUBLIC_URL (this server's https address) or PESAPAL_IPN_ID")
    r = await pp_call("POST", "/api/URLSetup/RegisterIPN", {"url": base + "/api/pay/ipn", "ipn_notification_type": "GET"})
    if not r.get("ipn_id"):
        log.error("Pesapal IPN registration failed: %s", r)
        raise HTTPException(502, "Could not register the payment notification address")
    PP_IPN["id"] = r["ipn_id"]
    return PP_IPN["id"]


async def verify_order(o: dict) -> dict:
    """Asks Pesapal what really happened to the order (never trusts the browser) and credits it if paid."""
    if not o.get("tracking_id"):
        return o
    if not o["credited"]:
        info = await pp_call("GET", "/api/Transactions/GetTransactionStatus?orderTrackingId=" + urllib.request.quote(o["tracking_id"]))
        await credit_order(o, info)
    return o


class OrderIn(BaseModel):
    item: str = ""
    email: str = ""
    phone: str = ""
    return_url: str = ""


ORDER_RATE: "dict[str, list]" = {}


@app.get("/api/store")
async def store():
    return {"currency": PP_CURRENCY, "enabled": bool(PP_KEY and PP_SECRET), "ads": [{"id": k, **v} for k, v in ADS.items()]}


@app.get("/api/wallet")
async def wallet(authorization: Optional[str] = Header(None)):
    c = "u_" + (await require_user(authorization))["id"]
    async with MONEY_LOCK:
        return wallet_view(await wallet_get(c))


@app.post("/api/pay/order")
async def pay_order(body: OrderIn, authorization: Optional[str] = Header(None)):
    user = await require_user(authorization)
    cid = "u_" + user["id"]
    kind, it = item_of(body.item)
    if not it:
        raise HTTPException(400, "Unknown item")
    email = user["email"]
    phone = re.sub(r"[^0-9+]", "", body.phone)[:20]
    now = time.time()
    hist = [t for t in ORDER_RATE.get(cid, []) if now - t < 3600]
    if len(hist) >= 12:
        raise HTTPException(429, "Too many payment attempts - try again later")
    ORDER_RATE[cid] = hist + [now]
    site = (os.getenv("SITE_URL") or body.return_url or "").strip()
    if not re.match(r"^https?://[^\s]+$", site):
        raise HTTPException(400, "Missing return address")
    site = site.split("#")[0].split("?")[0]
    ref = "SY" + secrets.token_hex(8).upper()
    amount = money(it["usd"])
    desc = f"SYCOARD {it['name']}"[:100]
    ipn = await pp_ipn_id()
    res = await pp_call("POST", "/api/Transactions/SubmitOrderRequest", {
        "id": ref, "currency": PP_CURRENCY, "amount": float(amount), "description": desc,
        "callback_url": f"{site}?paid={ref}", "notification_id": ipn,
        "billing_address": {"email_address": email, "phone_number": phone, "first_name": "SYCOARD", "last_name": "Player"}})
    if not res.get("redirect_url") or not res.get("order_tracking_id"):
        log.error("Pesapal order rejected: %s", res)
        raise HTTPException(502, "The payment provider could not start the payment")
    o = {"ref": ref, "cid": cid, "item": body.item, "amount": amount, "currency": PP_CURRENCY,
         "tracking_id": res["order_tracking_id"], "status": "PENDING", "credited": False}
    ORDERS[ref] = o
    await order_save(o)
    return {"ref": ref, "redirect_url": res["redirect_url"]}


@app.get("/api/pay/status")
async def pay_status(ref: str = "", authorization: Optional[str] = Header(None)):
    user = await require_user(authorization)
    o = await order_get(re.sub(r"[^A-Za-z0-9]", "", ref)[:40])
    if not o or o["cid"] != "u_" + user["id"]:
        raise HTTPException(404, "Order not found")
    await verify_order(o)
    async with MONEY_LOCK:
        w = wallet_view(await wallet_get(o["cid"]))
    return {"ref": o["ref"], "item": o["item"], "status": o["status"], "credited": o["credited"], "wallet": w}


@app.api_route("/api/pay/ipn", methods=["GET", "POST"])
async def pay_ipn(OrderTrackingId: str = "", OrderMerchantReference: str = "", OrderNotificationType: str = "IPNCHANGE"):
    """Pesapal calls this when a payment changes.  The browser never decides - we ask Pesapal for the status ourselves."""
    ref = re.sub(r"[^A-Za-z0-9]", "", OrderMerchantReference)[:40]
    o = await order_get(ref)
    if o:
        try:
            await verify_order(o)
        except HTTPException:
            pass
    return {"orderNotificationType": OrderNotificationType, "orderTrackingId": OrderTrackingId,
            "orderMerchantReference": OrderMerchantReference, "status": 200}


# ----------------------------------------------------------------------------- tournaments
class Tournament:
    """Single-elimination bracket.  players[idx] = {name,color,token,cid} (None = open seat while in the lobby).
    rounds[r][m] = {a, b, room, winner}: player indexes, the match room code, and the winner's index."""

    def __init__(self, code, name, size, status="lobby", players=None, rounds=None, champion=None):
        self.code, self.name, self.size, self.status = code, name, size, status
        self.players = players if players is not None else []
        self.rounds = rounds or []
        self.champion = champion
        self.sockets: "dict[int, WebSocket]" = {}
        self.lock = asyncio.Lock()
        self.touched = time.time()

    def to_json(self):
        return {"code": self.code, "name": self.name, "size": self.size, "status": self.status,
                "players": self.players, "rounds": self.rounds, "champion": self.champion}

    def joined(self):
        return sum(1 for p in self.players if p)


async def save_tour(t: Tournament):
    t.touched = time.time()
    await db_exec(
        "INSERT INTO sycoard_tours(code,data,updated_at) VALUES($1,$2::jsonb,now()) "
        "ON CONFLICT (code) DO UPDATE SET data=$2::jsonb, updated_at=now()", t.code, json.dumps(t.to_json()))


async def get_tour(code: str) -> Optional[Tournament]:
    code = (code or "").strip().upper()
    t = TOURS.get(code)
    if t:
        t.touched = time.time()
        return t
    if not POOL:
        return None
    try:
        row = await POOL.fetchrow("SELECT data FROM sycoard_tours WHERE code=$1", code)
    except Exception:
        log.exception("tournament read failed")
        return None
    if not row:
        return None
    d = json.loads(row["data"])
    t = TOURS.setdefault(code, Tournament(d["code"], d["name"], d["size"], d["status"], d["players"], d["rounds"], d.get("champion")))
    for rnd in t.rounds:                       # bring unfinished match rooms back into memory
        for mt in rnd:
            if mt.get("room") and mt["winner"] is None:
                await get_room(mt["room"])
    return t


def my_match(t: Tournament, idx: int):
    for r, rnd in enumerate(t.rounds):
        for mt in rnd:
            if mt.get("room") and mt["winner"] is None and idx in (mt["a"], mt["b"]):
                room = ROOMS.get(mt["room"])
                if room and room.status == "playing" and not room.meta.get("scored"):
                    seat = 0 if mt["a"] == idx else 1
                    return {"room": mt["room"], "token": room.seats[seat]["token"], "seat": seat, "round": r}
    return None


def tour_view(t: Tournament, idx: Optional[int]):
    players = [None if not p else {"name": p["name"], "color": p["color"], "online": i in t.sockets} for i, p in enumerate(t.players)]
    rounds = []
    for rnd in t.rounds:
        row = []
        for mt in rnd:
            room = ROOMS.get(mt["room"]) if mt.get("room") else None
            row.append({"a": mt["a"], "b": mt["b"], "winner": mt["winner"], "room": mt.get("room"),
                        "live": bool(room and room.status == "playing" and not room.meta.get("scored"))})
        rounds.append(row)
    return {"type": "t_state", "code": t.code, "name": t.name, "size": t.size, "status": t.status, "idx": idx,
            "players": players, "rounds": rounds, "champion": t.champion,
            "match": my_match(t, idx) if idx is not None and t.status == "running" else None}


async def tour_broadcast(t: Tournament):
    await asyncio.gather(*[send_safe(ws, tour_view(t, i)) for i, ws in list(t.sockets.items())])


async def start_match(t: Tournament, r: int, m: int):
    mt = t.rounds[r][m]
    pa, pb = t.players[mt["a"]], t.players[mt["b"]]
    seats = [{"name": p["name"], "color": p["color"], "token": secrets.token_urlsafe(24), "cid": p.get("cid", "")} for p in (pa, pb)]
    if seats[1]["color"] == seats[0]["color"]:
        seats[1]["color"] = next(c for c in COLORS if c != seats[0]["color"])
    cfg = {"players": [{"name": s["name"], "color": s["color"], "type": "human"} for s in sorted(seats, key=lambda s: COLORS.index(s["color"]))],
           "start": secrets.randbelow(2), "mode": "first7", "minutes": 15}
    meta = {"watch": True, "tcode": t.code, "r": r, "m": m}
    for _ in range(30):
        code = new_code()
        if code not in ROOMS and await insert_room(code, "playing", seats, cfg, meta):
            break
    room = Room(code, "playing", seats, cfg, meta=meta)
    room.game = eng_init(cfg)
    now = time.time()
    room.offline = {0: now, 1: now}
    ROOMS[code] = room
    mt["room"] = code


async def start_tournament(t: Tournament):
    order = list(range(t.size))
    secrets.SystemRandom().shuffle(order)
    t.rounds = []
    n = t.size // 2
    while n >= 1:
        t.rounds.append([{"a": None, "b": None, "room": None, "winner": None} for _ in range(n)])
        n //= 2
    for m, mt in enumerate(t.rounds[0]):
        mt["a"], mt["b"] = order[2 * m], order[2 * m + 1]
    t.status = "running"
    for m in range(len(t.rounds[0])):
        await start_match(t, 0, m)


async def tour_match_done(room: Room, winner_seat: int):
    t = await get_tour(room.meta["tcode"])
    if t is None:
        return
    r, m = room.meta["r"], room.meta["m"]
    async with t.lock:
        mt = t.rounds[r][m]
        if mt["winner"] is not None:
            return
        mt["winner"] = mt["a"] if winner_seat == 0 else mt["b"]
        if r == len(t.rounds) - 1:
            t.status, t.champion = "done", mt["winner"]
        else:
            nxt = t.rounds[r + 1][m // 2]
            nxt["a" if m % 2 == 0 else "b"] = mt["winner"]
            if nxt["a"] is not None and nxt["b"] is not None:
                await start_match(t, r + 1, m // 2)
        await save_tour(t)
    await tour_broadcast(t)


def unique_name(t: Tournament, name: str) -> str:
    taken = {p["name"].lower() for p in t.players if p}
    if name.lower() not in taken:
        return name
    for i in range(2, 10):
        cand = f"{name[:12]} {i}"
        if cand.lower() not in taken:
            return cand
    return name[:10] + secrets.token_hex(2)


@app.post("/api/tournaments")
async def create_tournament(body: TourIn, authorization: Optional[str] = Header(None)):
    if len(TOURS) >= MAX_TOURS:
        raise HTTPException(503, "Server is busy, try again in a minute")
    if body.size not in TOUR_SIZES:
        raise HTTPException(400, "A tournament has 4 or 8 players")
    token = secrets.token_urlsafe(24)
    me = {"name": clean_name(body.name, "Player 1"), "color": clean_color(body.color), "token": token, "cid": await seat_cid(authorization, body.cid)}
    for _ in range(30):
        code = new_code()
        if code in TOURS:
            continue
        t = Tournament(code, clean_name(body.title, "") or f"{me['name']}'s cup", body.size, "lobby", [me] + [None] * (body.size - 1))
        TOURS[code] = t
        await save_tour(t)
        return {"code": code, "token": token, "idx": 0, "size": t.size}
    raise HTTPException(503, "Could not allocate a tournament code")


@app.get("/api/tournaments/{code}")
async def peek_tournament(code: str):
    t = await get_tour(code)
    if not t:
        raise HTTPException(404, "Tournament not found - check the code")
    return {"code": t.code, "name": t.name, "size": t.size, "status": t.status, "joined": t.joined()}


@app.post("/api/tournaments/{code}/join")
async def join_tournament(code: str, body: TourIn, authorization: Optional[str] = Header(None)):
    t = await get_tour(code)
    if not t:
        raise HTTPException(404, "Tournament not found - check the code")
    async with t.lock:
        if t.status != "lobby":
            raise HTTPException(409, "That tournament has already started")
        idx = next((i for i, p in enumerate(t.players) if not p), None)
        if idx is None:
            raise HTTPException(409, "That tournament is full")
        token = secrets.token_urlsafe(24)
        cid = await seat_cid(authorization, body.cid)
        if cid and any(p and p.get("cid") == cid for p in t.players):
            cid = ""                                     # same browser twice: counts for the first seat only
        t.players[idx] = {"name": unique_name(t, clean_name(body.name, f"Player {idx + 1}")), "color": clean_color(body.color),
                          "token": token, "cid": cid}
        if t.joined() == t.size:
            await start_tournament(t)
        await save_tour(t)
    await tour_broadcast(t)
    return {"code": t.code, "token": token, "idx": idx, "size": t.size}


@app.websocket("/ws/t/{code}")
async def tour_ws(ws: WebSocket, code: str, token: str = ""):
    await ws.accept()
    t = await get_tour(code)
    idx = None
    if t:
        idx = next((i for i, p in enumerate(t.players) if p and secrets.compare_digest(p["token"], token or "")), None)
    if t is None or idx is None:
        await send_safe(ws, {"type": "error", "fatal": True, "error": "Tournament not found or you are no longer in it"})
        await ws.close(code=4404)
        return
    old = t.sockets.get(idx)
    t.sockets[idx] = ws
    if old is not None and old is not ws:
        try:
            await old.close(code=4000)
        except Exception:
            pass
    await tour_broadcast(t)
    try:
        while True:
            raw = await ws.receive_text()
            if len(raw) > 400:
                continue
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            kind = msg.get("type") if isinstance(msg, dict) else None
            t.touched = time.time()
            if kind == "ping":
                await send_safe(ws, {"type": "pong"})
            elif kind == "sync":
                await send_safe(ws, tour_view(t, idx))
            elif kind == "leave":
                await tour_leave(t, idx)
                break
    except DISCONNECTS:
        pass
    except Exception:
        log.exception("tournament ws error")
    finally:
        if t.sockets.get(idx) is ws:
            t.sockets.pop(idx, None)
            await tour_broadcast(t)
        try:
            await ws.close()
        except Exception:
            pass


async def tour_leave(t: Tournament, idx: int):
    if t.status == "lobby":
        async with t.lock:
            if idx == 0:                                 # the host leaving cancels the tournament
                t.status = "closed"
            else:
                t.players[idx] = None
            await save_tour(t)
        if t.status == "closed":
            await asyncio.gather(*[send_safe(w, {"type": "error", "fatal": True, "error": "The host cancelled the tournament"})
                                   for w in list(t.sockets.values())])
        else:
            t.sockets.pop(idx, None)
            await tour_broadcast(t)
    elif t.status == "running":
        for rnd in t.rounds:
            for mt in rnd:
                room = ROOMS.get(mt["room"]) if mt.get("room") and mt["winner"] is None and idx in (mt["a"], mt["b"]) else None
                if room:
                    await forfeit(room, 0 if mt["a"] == idx else 1)
