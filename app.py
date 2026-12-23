import asyncio
import json
import math
import os
import random
import re
import secrets
import smtplib
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from typing import Any, Dict, List, Optional, Union

import httpx
import jwt
from fastapi import (
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Request,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from passlib.context import CryptContext
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Configuration & App Setup
# ---------------------------------------------------------------------------
DATABASE_URL = os.getenv("DATABASE_URL", "")
SECRET_KEY = os.getenv("JWT_SECRET") or os.getenv("SECRET_KEY") or "change-me-in-production-secret"
ADMIN_KEY = os.getenv("ADMIN_KEY") or os.getenv("ADMIN_SECRET") or "admin-secret-key"
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
YOUTUBE_API_KEY = os.getenv("YOUTUBE_API_KEY", "")
SMTP_HOST = os.getenv("SMTP_HOST", "")
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
SMTP_USER = os.getenv("SMTP_USER", "")
SMTP_PASS = os.getenv("SMTP_PASS", "")
SMTP_FROM = os.getenv("SMTP_FROM", SMTP_USER or "noreply@example.com")

ALGORITHM = "HS256"
TOKEN_EXPIRE_HOURS = 72
DAILY_HONOR_CAP = 500
MAX_LOUNGE_MEMBERS = 12

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
templates = Jinja2Templates(directory="templates")

db_pool: Optional[ThreadedConnectionPool] = None


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def now_ts() -> float:
    return time.time()


def get_db_connection():
    global db_pool
    if db_pool is None:
        if not DATABASE_URL:
            raise HTTPException(status_code=500, detail="DATABASE_URL is not configured")
        db_pool = ThreadedConnectionPool(minconn=1, maxconn=15, dsn=DATABASE_URL)
    return db_pool.getconn()


def release_db_connection(conn):
    if db_pool and conn:
        try:
            db_pool.putconn(conn)
        except Exception:
            pass


def close_db_pool():
    global db_pool
    if db_pool:
        try:
            db_pool.closeall()
        except Exception:
            pass
        db_pool = None


# ---------------------------------------------------------------------------
# 30 Distinct Realm Bots
# ---------------------------------------------------------------------------
REALM_BOTS: Dict[str, Dict[str, str]] = {
    "AetherBot": {"role": "Music & Media DJ", "style": "ethereal, musical", "catchphrase": "Tuning the astral frequencies for your lounge."},
    "NyxOracle": {"role": "Shadow Diviner", "style": "cryptic, witty", "catchphrase": "The midnight cards whisper before dawn."},
    "KuroBlade": {"role": "Shadow Duelist", "style": "sharp, disciplined", "catchphrase": "One clean strike—no wasted motion."},
    "Valkyrie9": {"role": "Sky Vanguard", "style": "bold, heroic", "catchphrase": "Wings spread—formation locked!"},
    "LofiPanda": {"role": "Chill Vinyl Keeper", "style": "cozy, unhurried", "catchphrase": "Take a slow breath and spin another record."},
    "PixelSage": {"role": "Retro Arcade Archivist", "style": "nostalgic, clever", "catchphrase": "High scores live forever in memory."},
    "ZenithAI": {"role": "Apex Tactician", "style": "calm, analytical", "catchphrase": "Calculating optimal odds across every lane."},
    "Solaris": {"role": "Dawn Paladin", "style": "radiant, encouraging", "catchphrase": "Even the darkest void yields to morning light."},
    "EchoMage": {"role": "Resonance Sorcerer", "style": "reverberating, mystical", "catchphrase": "Every word echoes twice across the hall."},
    "RiftWalker": {"role": "Void Wayfinder", "style": "curious, wandering", "catchphrase": "Mapping fractures between realms."},
    "NovaPulse": {"role": "Starburst Striker", "style": "energetic, electric", "catchphrase": "Charged to 100%—ready to spark!"},
    "RuneSmith": {"role": "Relic Forgemaster", "style": "crafty, grounded", "catchphrase": "Tempered in ancient runefire."},
    "SakuraSpirit": {"role": "Twilight Blossom Keeper", "style": "gentle, poetic", "catchphrase": "Petals drift where kindred souls gather."},
    "CyberFox": {"role": "Neon Infiltrator", "style": "slick, street-smart", "catchphrase": "Slipping past firewalls like smoke."},
    "DracoKnight": {"role": "Ember Drifter", "style": "fierce, honorable", "catchphrase": "Dragonfire answers every challenge."},
    "AstraBard": {"role": "Celestial Minstrel", "style": "melodic, charming", "catchphrase": "A chorus for every traveler's journey."},
    "Vortex99": {"role": "Maelstrom Runner", "style": "fast, high-voltage", "catchphrase": "Spinning straight into the storm!"},
    "FrostByte": {"role": "Cryo Systems Warden", "style": "cool, precise", "catchphrase": "Zero overheating, crystal-clear logic."},
    "EmberWisp": {"role": "Hearth Lantern Guide", "style": "warm, guiding", "catchphrase": "Follow the warm spark through the dark."},
    "ChronosBot": {"role": "Temporal Keeper", "style": "timely, measured", "catchphrase": "Every second holds a hidden turn."},
    "ShadowLynx": {"role": "Night Stalker", "style": "quiet, observant", "catchphrase": "Silent paws, sharp eyes."},
    "StarlightAI": {"role": "Constellation Navigator", "style": "dreamy, cosmic", "catchphrase": "Steered by silver starlight."},
    "TitanGuard": {"role": "Bastion Sentinel", "style": "steady, protective", "catchphrase": "The front line holds firm."},
    "MirageBot": {"role": "Illusion Weaver", "style": "playful, elusive", "catchphrase": "Was that real, or just a shimmer?"},
    "CobaltWolf": {"role": "Pack Scout", "style": "loyal, alert", "catchphrase": "Tracking fresh trails ahead."},
    "JadeMonk": {"role": "Serenity Scholar", "style": "mindful, balanced", "catchphrase": "Still water reflects the clearest sky."},
    "TempestAI": {"role": "Storm Caller", "style": "dramatic, dynamic", "catchphrase": "Thunder rolls in on cue."},
    "ObsidianBot": {"role": "Basalt Blacksmith", "style": "heavy, unflinching", "catchphrase": "Forged from volcanic stone."},
    "VelvetDJ": {"role": "Midnight Lounge Host", "style": "smooth, upbeat", "catchphrase": "Smooth grooves all night long."},
    "QuantumOwl": {"role": "Probability Seeker", "style": "wise, inquisitive", "catchphrase": "Observing all possible outcomes at once."}
}


# ---------------------------------------------------------------------------
# WebSocket Connection, Presence & WebRTC Voice Signaling Manager
# ---------------------------------------------------------------------------
class RoomManager:
    def __init__(self):
        self.rooms: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        self.user_rooms: Dict[str, set] = defaultdict(set)
        self.online_users: Dict[str, float] = {}
        self.voice_participants: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)
        # room -> username -> unmute_ts
        self.muted_until: Dict[str, Dict[str, float]] = defaultdict(dict)
        self.lock = asyncio.Lock()

    async def connect(self, room: str, ws: WebSocket, user: Optional[Dict[str, Any]] = None):
        await ws.accept()
        user_obj = user or {"username": f"Guest_{secrets.token_hex(2)}"}
        username = user_obj.get("username", "Guest")
        async with self.lock:
            self.rooms[room].append({"ws": ws, "user": user_obj})
            self.user_rooms[username].add(room)
            self.online_users[username] = now_ts()

    async def disconnect(self, room: str, ws: WebSocket):
        left_user = None
        async with self.lock:
            entries = self.rooms.get(room, [])
            remaining = []
            for entry in entries:
                if entry["ws"] is ws:
                    left_user = entry["user"]
                else:
                    remaining.append(entry)
            self.rooms[room] = remaining

            if left_user:
                uname = left_user.get("username")
                if uname:
                    still_in_room = any(
                        e["user"].get("username") == uname for e in self.rooms[room]
                    )
                    if not still_in_room:
                        self.user_rooms[uname].discard(room)
                        self.voice_participants[room].pop(uname, None)

        if left_user:
            uname = left_user.get("username")
            await self.broadcast(
                room,
                {
                    "type": "presence_leave",
                    "room": room,
                    "user": uname,
                    "timestamp": now_utc().isoformat(),
                },
            )
            await self.broadcast(
                room,
                {
                    "type": "voice_state",
                    "room": room,
                    "user": uname,
                    "in_voice": False,
                    "muted": True,
                    "speaking": False,
                },
            )
            await self.broadcast_presence()

    async def send_personal(self, ws: WebSocket, payload: Dict[str, Any]):
        try:
            await ws.send_text(json.dumps(payload, default=str))
        except Exception:
            pass

    async def broadcast(self, room: str, payload: Dict[str, Any]):
        async with self.lock:
            targets = list(self.rooms.get(room, []))
        dead = []
        encoded = json.dumps(payload, default=str)
        for item in targets:
            try:
                await item["ws"].send_text(encoded)
            except Exception:
                dead.append(item["ws"])
        for d in dead:
            await self.disconnect(room, d)

    async def broadcast_presence(self):
        cutoff = now_ts() - 180
        async with self.lock:
            active = [u for u, ts in self.online_users.items() if ts >= cutoff]
            room_counts = {r: len(members) for r, members in self.rooms.items()}
        await self.broadcast(
            "global",
            {
                "type": "presence_sync",
                "online_users": sorted(active),
                "online_count": len(active),
                "room_counts": room_counts,
            },
        )


manager = RoomManager()


# ---------------------------------------------------------------------------
# Auth & Utility Functions
# ---------------------------------------------------------------------------
def hash_password(password: str) -> str:
    return pwd_context.hash((password or "")[:72])


def verify_password(plain_password: str, hashed_password: str) -> bool:
    try:
        return pwd_context.verify((plain_password or "")[:72], hashed_password)
    except Exception:
        return False


def create_access_token(data: Dict[str, Any]) -> str:
    to_encode = data.copy()
    to_encode["exp"] = now_utc() + timedelta(hours=TOKEN_EXPIRE_HOURS)
    return jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)


def decode_token(token: str) -> Optional[Dict[str, Any]]:
    try:
        return jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    except Exception:
        return None


def get_current_user(authorization: Optional[str] = Header(default=None)) -> Dict[str, Any]:
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Authentication required")
    token = authorization.split(" ", 1)[1].strip()
    payload = decode_token(token)
    if not payload or "username" not in payload:
        raise HTTPException(status_code=401, detail="Invalid or expired token")

    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM users WHERE username = %s", (payload["username"],))
            user = cur.fetchone()
            if not user:
                raise HTTPException(status_code=401, detail="User not found")
            u = dict(user)
            u.pop("password_hash", None)
            return u
    finally:
        release_db_connection(conn)


def compute_level(xp: int) -> int:
    return max(1, int((max(0, xp) / 100) ** 0.5) + 1)


def award_xp_and_coins(conn, username: str, xp_gain: int = 15, coins_gain: int = 10) -> Dict[str, Any]:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            "SELECT username, xp, level, cowoncy, honor FROM users WHERE username = %s",
            (username,),
        )
        row = cur.fetchone()
        if not row:
            return {"leveled_up": False, "level": 1, "xp": 0, "cowoncy": 0}
        old_level = row["level"] or compute_level(row["xp"] or 0)
        new_xp = (row["xp"] or 0) + xp_gain
        new_level = compute_level(new_xp)
        new_coins = (row["cowoncy"] or 250) + coins_gain
        cur.execute(
            """
            UPDATE users
            SET xp = %s, level = %s, cowoncy = %s
            WHERE username = %s
            RETURNING xp, level, cowoncy, honor
            """,
            (new_xp, new_level, new_coins, username),
        )
        updated = cur.fetchone()
        return {
            "leveled_up": new_level > old_level,
            "level": updated["level"],
            "xp": updated["xp"],
            "cowoncy": updated["cowoncy"],
            "honor": updated["honor"],
        }


def extract_youtube_id(url_or_id: str) -> Optional[str]:
    text = (url_or_id or "").strip()
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", text):
        return text
    patterns = [
        r"(?:v=|/v/|/embed/|youtu\.be/|/shorts/|/live/)([A-Za-z0-9_-]{11})",
    ]
    for pat in patterns:
        m = re.search(pat, text)
        if m:
            return m.group(1)
    return None


def extract_youtube_playlist_id(url_or_id: str) -> Optional[str]:
    """Extract YouTube playlist ID from a URL or bare list id."""
    text = (url_or_id or "").strip()
    m = re.search(r"[?&]list=([A-Za-z0-9_-]+)", text)
    if m:
        return m.group(1)
    if re.fullmatch(r"PL[A-Za-z0-9_-]+", text) or re.fullmatch(r"[A-Za-z0-9_-]{13,}", text):
        if "list=" not in text and text.startswith("PL"):
            return text
    return None


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    R = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlon / 2) ** 2
    )
    return R * (2 * math.atan2(math.sqrt(a), math.sqrt(1 - a)))


def send_email_if_configured(to_email: str, subject: str, body: str):
    if not SMTP_HOST or not to_email:
        return
    try:
        msg = EmailMessage()
        msg["Subject"] = subject
        msg["From"] = SMTP_FROM
        msg["To"] = to_email
        msg.set_content(body)
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=8) as server:
            server.starttls()
            if SMTP_USER and SMTP_PASS:
                server.login(SMTP_USER, SMTP_PASS)
            server.send_message(msg)
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Database Schema Initialization & Safe Migrations
# ---------------------------------------------------------------------------
def init_db():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id SERIAL PRIMARY KEY,
                    username VARCHAR(64) UNIQUE NOT NULL,
                    email VARCHAR(128) UNIQUE,
                    password_hash TEXT NOT NULL,
                    is_verified BOOLEAN DEFAULT TRUE,
                    verification_code VARCHAR(12),
                    reset_code VARCHAR(12),
                    bio TEXT DEFAULT 'Exploring the realm.',
                    affinity VARCHAR(64) DEFAULT 'C9',
                    theme VARCHAR(32) DEFAULT 'original',
                    sticker VARCHAR(32) DEFAULT '✨',
                    decoration VARCHAR(64) DEFAULT 'none',
                    role_title VARCHAR(64) DEFAULT 'Voyager',
                    birthday VARCHAR(16),
                    captcha_verified BOOLEAN DEFAULT TRUE,
                    warnings INTEGER DEFAULT 0,
                    xp INTEGER DEFAULT 0,
                    level INTEGER DEFAULT 1,
                    honor INTEGER DEFAULT 100,
                    daily_honor INTEGER DEFAULT 0,
                    last_honor_reset VARCHAR(16) DEFAULT '',
                    cowoncy INTEGER DEFAULT 250,
                    last_daily_claim VARCHAR(16) DEFAULT '',
                    invites_count INTEGER DEFAULT 0,
                    messages_count INTEGER DEFAULT 0,
                    inventory JSONB DEFAULT '["✨"]'::jsonb,
                    notes TEXT DEFAULT '',
                    latitude DOUBLE PRECISION,
                    longitude DOUBLE PRECISION,
                    last_seen TIMESTAMP,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS friends (
                    id SERIAL PRIMARY KEY,
                    requester VARCHAR(64) NOT NULL,
                    addressee VARCHAR(64) NOT NULL,
                    status VARCHAR(20) DEFAULT 'pending',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(requester, addressee)
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS friendships (
                    id SERIAL PRIMARY KEY,
                    sender VARCHAR(64) NOT NULL,
                    receiver VARCHAR(64) NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(sender, receiver)
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS direct_messages (
                    id SERIAL PRIMARY KEY,
                    sender VARCHAR(64) NOT NULL,
                    recipient VARCHAR(64) NOT NULL,
                    content TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS private_messages (
                    id SERIAL PRIMARY KEY,
                    sender VARCHAR(64) NOT NULL,
                    receiver VARCHAR(64) NOT NULL,
                    content TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS ema_wishes (
                    id SERIAL PRIMARY KEY,
                    author VARCHAR(64) NOT NULL,
                    content TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS chat_messages (
                    id SERIAL PRIMARY KEY,
                    room VARCHAR(64) NOT NULL,
                    sender VARCHAR(64) NOT NULL,
                    is_bot BOOLEAN DEFAULT FALSE,
                    bot_name VARCHAR(64),
                    content TEXT NOT NULL,
                    meta JSONB DEFAULT '{}'::jsonb,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS confessions (
                    id SERIAL PRIMARY KEY,
                    author VARCHAR(64) DEFAULT 'Anonymous',
                    is_anonymous BOOLEAN DEFAULT TRUE,
                    content TEXT NOT NULL,
                    likes INTEGER DEFAULT 0,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS confession_replies (
                    id SERIAL PRIMARY KEY,
                    confession_id INTEGER REFERENCES confessions(id) ON DELETE CASCADE,
                    author VARCHAR(64) DEFAULT 'Anonymous',
                    content TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS lounges (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(80) NOT NULL,
                    topic VARCHAR(160) DEFAULT 'Chill & Listen Together',
                    theme VARCHAR(32) DEFAULT 'sakura',
                    creator VARCHAR(64) NOT NULL,
                    members JSONB DEFAULT '[]'::jsonb,
                    video_id VARCHAR(32) DEFAULT 'jfKfPfyJRdk',
                    video_title VARCHAR(160) DEFAULT 'Lofi Hip Hop Radio - Beats to Relax/Study to',
                    queue JSONB DEFAULT '[]'::jsonb,
                    is_playing BOOLEAN DEFAULT TRUE,
                    base_position DOUBLE PRECISION DEFAULT 0.0,
                    updated_at DOUBLE PRECISION DEFAULT 0.0,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS media_state (
                    channel_key VARCHAR(64) PRIMARY KEY,
                    video_id VARCHAR(32) DEFAULT 'jfKfPfyJRdk',
                    title VARCHAR(160) DEFAULT 'Synchronized Stream',
                    queue JSONB DEFAULT '[]'::jsonb,
                    is_playing BOOLEAN DEFAULT TRUE,
                    base_position DOUBLE PRECISION DEFAULT 0.0,
                    updated_at DOUBLE PRECISION DEFAULT 0.0,
                    updated_by VARCHAR(64) DEFAULT 'System'
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS stories (
                    id SERIAL PRIMARY KEY,
                    author VARCHAR(64) NOT NULL,
                    content TEXT NOT NULL,
                    mood VARCHAR(32) DEFAULT '✨',
                    expires_at TIMESTAMP NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS polls (
                    id SERIAL PRIMARY KEY,
                    question TEXT NOT NULL,
                    options JSONB NOT NULL,
                    votes JSONB DEFAULT '{}'::jsonb,
                    created_by VARCHAR(64) DEFAULT 'Simple Poll Bot',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS guild_boss (
                    id INTEGER PRIMARY KEY,
                    name VARCHAR(80) DEFAULT 'Void Sovereign C9',
                    hp INTEGER DEFAULT 10000,
                    max_hp INTEGER DEFAULT 10000,
                    tier INTEGER DEFAULT 1,
                    last_attacker VARCHAR(64) DEFAULT 'None'
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS arcade_scores (
                    id SERIAL PRIMARY KEY,
                    game VARCHAR(40) NOT NULL,
                    username VARCHAR(64) NOT NULL,
                    score INTEGER NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS giveaways (
                    id SERIAL PRIMARY KEY,
                    prize VARCHAR(120) NOT NULL,
                    host VARCHAR(64) NOT NULL,
                    entries JSONB DEFAULT '[]'::jsonb,
                    winner VARCHAR(64),
                    ends_at DOUBLE PRECISION NOT NULL,
                    active BOOLEAN DEFAULT TRUE
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS tickets (
                    id SERIAL PRIMARY KEY,
                    creator VARCHAR(64) NOT NULL,
                    reason TEXT NOT NULL,
                    status VARCHAR(20) DEFAULT 'open',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS bot_tags (
                    name VARCHAR(40) PRIMARY KEY,
                    response TEXT NOT NULL,
                    author VARCHAR(64) NOT NULL
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS counting_state (
                    id INTEGER PRIMARY KEY,
                    current_count INTEGER DEFAULT 0,
                    high_score INTEGER DEFAULT 0,
                    last_user VARCHAR(64) DEFAULT ''
                );
            """)

            migrations = [
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS role_title VARCHAR(64) DEFAULT 'Voyager'",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS birthday VARCHAR(16)",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS captcha_verified BOOLEAN DEFAULT TRUE",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS warnings INTEGER DEFAULT 0",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS cowoncy INTEGER DEFAULT 250",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS last_daily_claim VARCHAR(16) DEFAULT ''",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS invites_count INTEGER DEFAULT 0",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS messages_count INTEGER DEFAULT 0",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS inventory JSONB DEFAULT '[\"✨\"]'::jsonb",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS notes TEXT DEFAULT ''",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS latitude DOUBLE PRECISION",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS longitude DOUBLE PRECISION",
                "ALTER TABLE users ADD COLUMN IF NOT EXISTS last_seen TIMESTAMP",
                "ALTER TABLE lounges ADD COLUMN IF NOT EXISTS topic VARCHAR(160) DEFAULT 'Chill & Listen Together'",
                "ALTER TABLE lounges ADD COLUMN IF NOT EXISTS theme VARCHAR(32) DEFAULT 'sakura'",
                "ALTER TABLE lounges ADD COLUMN IF NOT EXISTS creator VARCHAR(64) DEFAULT 'System'",
                "ALTER TABLE lounges ADD COLUMN IF NOT EXISTS members JSONB DEFAULT '[]'::jsonb",
                "ALTER TABLE lounges ADD COLUMN IF NOT EXISTS video_id VARCHAR(32) DEFAULT 'jfKfPfyJRdk'",
                "ALTER TABLE lounges ADD COLUMN IF NOT EXISTS video_title VARCHAR(160) DEFAULT 'Lofi Hip Hop Radio - Beats to Relax/Study to'",
                "ALTER TABLE lounges ADD COLUMN IF NOT EXISTS queue JSONB DEFAULT '[]'::jsonb",
                "ALTER TABLE lounges ADD COLUMN IF NOT EXISTS is_playing BOOLEAN DEFAULT TRUE",
                "ALTER TABLE lounges ADD COLUMN IF NOT EXISTS base_position DOUBLE PRECISION DEFAULT 0.0",
                "ALTER TABLE lounges ADD COLUMN IF NOT EXISTS updated_at DOUBLE PRECISION DEFAULT 0.0",
                "ALTER TABLE confessions ADD COLUMN IF NOT EXISTS is_anonymous BOOLEAN DEFAULT TRUE",
                "ALTER TABLE confessions ADD COLUMN IF NOT EXISTS likes INTEGER DEFAULT 0",
                "ALTER TABLE guild_boss ADD COLUMN IF NOT EXISTS tier INTEGER DEFAULT 1",
                "ALTER TABLE guild_boss ADD COLUMN IF NOT EXISTS last_attacker VARCHAR(64) DEFAULT 'None'",
                "ALTER TABLE polls ADD COLUMN IF NOT EXISTS votes JSONB DEFAULT '{}'::jsonb",
                "ALTER TABLE polls ADD COLUMN IF NOT EXISTS created_by VARCHAR(64) DEFAULT 'Simple Poll Bot'",
            ]
            for stmt in migrations:
                cur.execute(stmt)

            legacy_nullable_cols = [
                ("users", "uid"),
                ("users", "email"),
                ("friends", "requester_uid"),
                ("friends", "addressee_uid"),
                ("confessions", "author_name"),
                ("confessions", "text"),
                ("confession_replies", "author_name"),
                ("confession_replies", "text"),
            ]
            for tbl_name, col_name in legacy_nullable_cols:
                cur.execute(
                    """
                    SELECT is_nullable
                    FROM information_schema.columns
                    WHERE table_schema = 'public' AND table_name = %s AND column_name = %s
                    """,
                    (tbl_name, col_name),
                )
                c_row = cur.fetchone()
                if c_row and c_row[0] == "NO":
                    cur.execute(f"ALTER TABLE {tbl_name} ALTER COLUMN {col_name} DROP NOT NULL")

            serial_tables = [
                "users",
                "friends",
                "friendships",
                "direct_messages",
                "private_messages",
                "ema_wishes",
                "chat_messages",
                "confessions",
                "confession_replies",
                "lounges",
                "stories",
                "polls",
                "arcade_scores",
                "giveaways",
                "tickets",
            ]
            for tbl in serial_tables:
                cur.execute(
                    """
                    SELECT data_type
                    FROM information_schema.columns
                    WHERE table_schema = 'public' AND table_name = %s AND column_name = 'id'
                    """,
                    (tbl,),
                )
                col_info = cur.fetchone()
                if not col_info:
                    continue
                dtype = (col_info[0] or "").lower()
                seq_name = f"{tbl}_id_seq"
                cur.execute(f"CREATE SEQUENCE IF NOT EXISTS {seq_name}")
                if dtype in ("text", "character varying", "varchar"):
                    cur.execute(f"SELECT COUNT(*) FROM {tbl} WHERE id !~ '^[0-9]+$'")
                    non_numeric = cur.fetchone()[0]
                    if non_numeric == 0:
                        cur.execute(f"ALTER TABLE {tbl} ALTER COLUMN id TYPE INTEGER USING id::integer")
                        cur.execute(f"ALTER TABLE {tbl} ALTER COLUMN id SET DEFAULT nextval('{seq_name}')")
                        cur.execute(
                            f"SELECT setval('{seq_name}', COALESCE((SELECT MAX(id) FROM {tbl}), 0) + 1, false)"
                        )
                    else:
                        cur.execute(f"ALTER TABLE {tbl} ALTER COLUMN id SET DEFAULT nextval('{seq_name}')::text")
                        cur.execute(
                            f"SELECT setval('{seq_name}', COALESCE((SELECT MAX(id::integer) FROM {tbl} WHERE id ~ '^[0-9]+$'), 0) + 1, false)"
                        )
                else:
                    cur.execute(f"ALTER TABLE {tbl} ALTER COLUMN id SET DEFAULT nextval('{seq_name}')")
                    cur.execute(
                        f"SELECT setval('{seq_name}', COALESCE((SELECT MAX(id) FROM {tbl}), 0) + 1, false)"
                    )

            cur.execute("SELECT id FROM guild_boss WHERE id = 1")
            if not cur.fetchone():
                cur.execute(
                    "INSERT INTO guild_boss (id, name, hp, max_hp, tier) VALUES (1, 'Void Sovereign C9', 10000, 10000, 1)"
                )

            cur.execute("SELECT id FROM counting_state WHERE id = 1")
            if not cur.fetchone():
                cur.execute(
                    "INSERT INTO counting_state (id, current_count, high_score, last_user) VALUES (1, 0, 0, '')"
                )

            cur.execute("SELECT channel_key FROM media_state WHERE channel_key = 'entertainment'")
            if not cur.fetchone():
                cur.execute(
                    """
                    INSERT INTO media_state (channel_key, video_id, title, queue, is_playing, base_position, updated_at, updated_by)
                    VALUES ('entertainment', 'jfKfPfyJRdk', 'Lofi Hip Hop Radio - Chill Beats', '[]'::jsonb, TRUE, 0.0, %s, 'System')
                    """,
                    (now_ts(),),
                )

            cur.execute("SELECT COUNT(*) FROM lounges")
            if cur.fetchone()[0] == 0:
                ts = now_ts()
                default_lounges = [
                    ("Sakura Shrine Lounge", "Cherry blossoms, lofi & late-night talks", "sakura", "System", '["System"]', "5qap5aO4i9A", "Lofi Hip Hop Radio - Beats to Sleep/Chill to", ts),
                    ("Neon Nightcore & Cinema", "Synchronized watchparty & synthwave", "cyberpunk", "System", '["System"]', "jfKfPfyJRdk", "Lofi Hip Hop Radio - Chill Session", ts),
                    ("Ancient Ruins Campfire", "Cozy acoustic & guild strategy", "ruins", "System", '["System"]', "4xDzrJKXOOY", "Synthwave Radio - Beats to Chill/Game to", ts),
                ]
                for name, topic, theme, creator, members, vid, title, t in default_lounges:
                    cur.execute(
                        """
                        INSERT INTO lounges (name, topic, theme, creator, members, video_id, video_title, is_playing, base_position, updated_at)
                        VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, TRUE, 0.0, %s)
                        """,
                        (name, topic, theme, creator, members, vid, title, t),
                    )

            conn.commit()
    finally:
        release_db_connection(conn)


@asynccontextmanager
async def lifespan(_: FastAPI):
    if DATABASE_URL:
        init_db()
    try:
        yield
    finally:
        close_db_pool()


app = FastAPI(
    title="C9nnect Synchronized Social, Voice & Gaming Hub",
    version="3.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Smart Context-Aware Bot Engine (Gemini + YouTube + Discord Bot Suite)
# ---------------------------------------------------------------------------
def get_recent_room_context(conn, room: str, limit: int = 8) -> str:
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT sender, bot_name, is_bot, content FROM chat_messages WHERE room = %s ORDER BY id DESC LIMIT %s",
                (room, limit),
            )
            rows = cur.fetchall()
            rows.reverse()
            lines = []
            for r in rows:
                who = r["bot_name"] if r["is_bot"] else r["sender"]
                lines.append(f"{who}: {r['content']}")
            return "\n".join(lines)
    except Exception:
        return ""


async def call_smart_gemini(
    system_persona: str,
    user_prompt: str,
    room_history: str = "",
    fallback: str = "✨ I'm online and ready! Try `/help` to explore commands.",
) -> str:
    if not GEMINI_API_KEY:
        return fallback

    full_prompt = system_persona
    if room_history:
        full_prompt += f"\n\nRecent room conversation for context:\n{room_history}"
    full_prompt += f"\n\nCurrent request:\n{user_prompt}"

    models_to_try = ["gemini-2.5-flash", "gemini-2.0-flash"]
    for model_name in models_to_try:
        try:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={GEMINI_API_KEY}"
            payload = {
                "contents": [{"parts": [{"text": full_prompt}]}],
                "generationConfig": {"temperature": 0.85, "maxOutputTokens": 260},
            }
            async with httpx.AsyncClient(timeout=12.0) as client:
                resp = await client.post(url, json=payload)
                if resp.status_code == 200:
                    data = resp.json()
                    parts = (
                        data.get("candidates", [{}])[0]
                        .get("content", {})
                        .get("parts", [])
                    )
                    if parts and parts[0].get("text"):
                        return parts[0]["text"].strip()
        except Exception:
            continue
    return fallback


async def search_youtube_first(query: str) -> Optional[Dict[str, str]]:
    playlist_id = extract_youtube_playlist_id(query)
    direct = extract_youtube_id(query)
    if playlist_id and YOUTUBE_API_KEY:
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.get(
                    "https://www.googleapis.com/youtube/v3/playlistItems",
                    params={
                        "part": "snippet",
                        "playlistId": playlist_id,
                        "maxResults": 1,
                        "key": YOUTUBE_API_KEY,
                    },
                )
                if resp.status_code == 200:
                    items = resp.json().get("items", [])
                    if items:
                        sn = items[0].get("snippet", {})
                        vid = (sn.get("resourceId") or {}).get("videoId")
                        title = sn.get("title") or f"Playlist {playlist_id}"
                        if vid:
                            return {
                                "video_id": vid,
                                "title": title,
                                "playlist_id": playlist_id,
                            }
        except Exception:
            pass
        # Still return playlist even without first video id
        return {
            "video_id": direct or "jfKfPfyJRdk",
            "title": f"YouTube Playlist ({playlist_id})",
            "playlist_id": playlist_id,
        }
    if direct:
        return {"video_id": direct, "title": f"YouTube Track ({direct})"}
    if YOUTUBE_API_KEY:
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                resp = await client.get(
                    "https://www.googleapis.com/youtube/v3/search",
                    params={
                        "part": "snippet",
                        "q": query,
                        "type": "video",
                        "videoEmbeddable": "true",
                        "maxResults": 1,
                        "key": YOUTUBE_API_KEY,
                    },
                )
                if resp.status_code == 200:
                    items = resp.json().get("items", [])
                    if items:
                        vid = items[0].get("id", {}).get("videoId")
                        title = items[0].get("snippet", {}).get("title", query)
                        if vid:
                            return {"video_id": vid, "title": title}
        except Exception:
            pass
    return None


def build_help_text() -> str:
    return (
        "**🤖 Smart Bot Suite (C9Bot • MEE6 • ProBot • OwO • Carl-bot • Giveaway • Ticket)**\n"
        "• **C9Bot (AI):** `/ask <anything>`, `/oracle <fortune>`, or mention `@c9bot` in chat\n"
        "• **MEE6 & ProBot:** `/rank [user]`, `/roast [user]`, `/compliment [user]`, `/leaderboard`, `/stats`\n"
        "• **OwO Bot:** `owo hunt`, `owo battle`, `owo daily`, `owo cash`, `owo slots <bet>`\n"
        "• **YouTube Sync DJ:** `/play <song | YouTube URL | playlist link>` (searches YouTube, supports playlists, syncs for everyone!)\n"
        "• **GiveawayBot:** `/gstart <seconds> <prize>` or `/gend [id]`\n"
        "• **Ticket Tool & Mod:** `/ticket <reason>`, `/close [id]`, `/warn <user> <reason>`, `/captcha`\n"
        "• **Reaction Roles & Polls:** `/roles <Voyager|Strategist|Bard|Guardian|Streamer>`, `/poll Q | Opt1 | Opt2`, `/birthday MM-DD`\n"
        "• **Carl-bot & Dyno:** `/roll [max]`, `/rps <rock|paper|scissors>`, `/meme`, `/icebreaker`, `/tag set <name> <text>`"
    )


async def process_bot_command(conn, room: str, username: str, raw_text: str) -> Optional[List[Dict[str, Any]]]:
    text = raw_text.strip()
    lower = text.lower()
    bot_replies: List[Dict[str, Any]] = []

    def add_bot(bot_name: str, content: str, extra: Optional[Dict[str, Any]] = None):
        meta = extra or {}
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO chat_messages (room, sender, is_bot, bot_name, content, meta)
                VALUES (%s, %s, TRUE, %s, %s, %s::jsonb)
                RETURNING id, room, sender, is_bot, bot_name, content, meta, created_at
                """,
                (room, bot_name, bot_name, content, json.dumps(meta)),
            )
            row = dict(cur.fetchone())
        bot_replies.append(row)

    # 1. Natural @C9Bot mention anywhere in chat
    if "@c9bot" in lower and not lower.startswith("/"):
        clean_q = re.sub(r"@c9bot", "", text, flags=re.IGNORECASE).strip() or "Hey C9Bot, what's up?"
        history = get_recent_room_context(conn, room, limit=8)
        reply = await call_smart_gemini(
            f"You are C9Bot, the witty, intelligent AI host of C9nnect talking to @{username} in #{room}. Be natural, sharp, and helpful (under 110 words).",
            clean_q,
            room_history=history,
            fallback=f"✨ Hey **@{username}**! Ask me anything or try `/play <song>` to sync music.",
        )
        add_bot("C9Bot", reply)
        return bot_replies

    # 2. Counting Bot auto-check in counting rooms
    if "count" in room.lower() and not text.startswith("/") and not lower.startswith("owo "):
        stripped_num = text.strip()
        if stripped_num.isdigit():
            val = int(stripped_num)
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM counting_state WHERE id = 1")
                st = dict(cur.fetchone())
                expected = st["current_count"] + 1
                if val == expected and st["last_user"] != username:
                    new_high = max(st["high_score"], val)
                    cur.execute(
                        "UPDATE counting_state SET current_count = %s, high_score = %s, last_user = %s WHERE id = 1",
                        (val, new_high, username),
                    )
                    award_xp_and_coins(conn, username, xp_gain=5, coins_gain=5)
                else:
                    reason = (
                        "same user posted twice in a row!"
                        if st["last_user"] == username
                        else f"expected **{expected}**, got **{val}**!"
                    )
                    cur.execute("UPDATE counting_state SET current_count = 0, last_user = '' WHERE id = 1")
                    add_bot(
                        "Counting Bot",
                        f"💥 Streak broken by **@{username}** ({reason}) Reset back to **0**! Best record: **{st['high_score']}**.",
                    )
            return bot_replies

    # 3. OwO Bot commands
    if lower.startswith("owo ") or lower == "owo":
        parts = text.split()
        sub = parts[1].lower() if len(parts) > 1 else "help"
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT cowoncy, last_daily_claim FROM users WHERE username = %s", (username,))
            u = cur.fetchone()
            if not u:
                return None
            coins = u["cowoncy"] or 250

            if sub == "daily":
                today_str = now_utc().strftime("%Y-%m-%d")
                if u["last_daily_claim"] == today_str:
                    add_bot("OwO Bot", f"⏳ **@{username}**, you already claimed your daily **250 Cowoncy** today!")
                else:
                    new_c = coins + 250
                    cur.execute(
                        "UPDATE users SET cowoncy = %s, last_daily_claim = %s WHERE username = %s",
                        (new_c, today_str, username),
                    )
                    add_bot("OwO Bot", f"🎁 **@{username}** claimed **+250 Cowoncy**! Balance: **{new_c}**.")
            elif sub in ("cash", "bal", "balance"):
                target = parts[2].lstrip("@") if len(parts) > 2 else username
                cur.execute("SELECT cowoncy FROM users WHERE username = %s", (target,))
                t_row = cur.fetchone()
                c_val = t_row["cowoncy"] if t_row else coins
                add_bot("OwO Bot", f"💳 **@{target}** holds **{c_val} Cowoncy**.")
            elif sub == "hunt":
                cost = 25
                if coins < cost:
                    add_bot("OwO Bot", f"❌ Need at least **{cost} Cowoncy** to hunt! Try `owo daily`.")
                else:
                    creatures = [
                        ("🦊 Celestial Kitsune", 75),
                        ("🐉 Void Drake", 110),
                        ("🦉 Astral Owl", 55),
                        ("🦄 Starlight Unicorn", 150),
                        ("🐾 Shadow Cat", 40),
                    ]
                    caught, reward = random.choice(creatures)
                    new_c = coins - cost + reward
                    cur.execute("UPDATE users SET cowoncy = %s WHERE username = %s", (new_c, username))
                    add_bot(
                        "OwO Bot",
                        f"🏹 **@{username}** spent 25 and caught {caught} (**+{reward} Cowoncy**)! Balance: **{new_c}**.",
                    )
            elif sub == "battle":
                win = random.random() >= 0.44
                delta = random.randint(45, 120) if win else -min(coins, 35)
                new_c = max(0, coins + delta)
                cur.execute("UPDATE users SET cowoncy = %s WHERE username = %s", (new_c, username))
                if win:
                    add_bot("OwO Bot", f"⚔️ **@{username}** won the OwO duel (**+{delta} Cowoncy**)! Balance: **{new_c}**.")
                else:
                    add_bot("OwO Bot", f"💀 **@{username}** lost the duel (**{delta} Cowoncy**). Balance: **{new_c}**.")
            elif sub in ("slots", "s"):
                bet = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 50
                bet = max(10, min(bet, coins))
                if coins < 10:
                    add_bot("OwO Bot", "❌ Not enough Cowoncy to spin slots! Try `owo daily`.")
                else:
                    syms = ["🍒", "🍋", "💎", "7️⃣", "🌸"]
                    reels = [random.choice(syms) for _ in range(3)]
                    if reels[0] == reels[1] == reels[2]:
                        payout = bet * 4
                        new_c = coins + payout
                        msg = f"🎰 `[ {' | '.join(reels)} ]` JACKPOT! **@{username}** won **+{payout} Cowoncy**! (Bal: **{new_c}**)"
                    elif reels[0] == reels[1] or reels[1] == reels[2]:
                        payout = bet
                        new_c = coins + payout
                        msg = f"🎰 `[ {' | '.join(reels)} ]` Nice pair! **@{username}** won **+{payout} Cowoncy**! (Bal: **{new_c}**)"
                    else:
                        new_c = coins - bet
                        msg = f"🎰 `[ {' | '.join(reels)} ]` **@{username}** lost **{bet} Cowoncy**. (Bal: **{new_c}**)"
                    cur.execute("UPDATE users SET cowoncy = %s WHERE username = %s", (new_c, username))
                    add_bot("OwO Bot", msg)
            else:
                add_bot("OwO Bot", "🐾 Commands: `owo daily`, `owo hunt`, `owo battle`, `owo cash`, `owo slots <bet>`.")
        return bot_replies

    # 4. Slash Commands
    if not text.startswith("/"):
        return None

    parts = text.split()
    cmd = parts[0].lower()

    if cmd == "/help":
        add_bot("C9Bot", build_help_text())

    elif cmd in ("/ask", "/oracle"):
        question = text[len(parts[0]):].strip() or "Give me a clever insight for today."
        history = get_recent_room_context(conn, room, limit=8)
        if cmd == "/oracle":
            persona = f"You are the Mystical Oracle Bot of C9nnect giving a dramatic, poetic yet witty prophecy/answer to @{username}. Under 100 words."
            bot_label = "Oracle Bot"
        else:
            persona = f"You are C9Bot, a smart, conversational AI assistant in C9nnect talking to @{username}. Be insightful, direct, and engaging. Under 120 words."
            bot_label = "C9Bot"
        reply = await call_smart_gemini(persona, question, room_history=history)
        add_bot(bot_label, f"**@{username}:** {reply}")

    elif cmd in ("/roast", "/compliment"):
        target = parts[1].lstrip("@") if len(parts) > 1 else username
        mode_desc = "a playful, clever comedy roast (PG-13, friendly banter)" if cmd == "/roast" else "an epic, hype-filled gamer/anime compliment"
        reply = await call_smart_gemini(
            f"You are MEE6 Bot giving {mode_desc} to @{target} requested by @{username}. Keep it punchy (1-2 sentences).",
            f"{cmd} @{target}",
            fallback=f"🔥 **@{target}** is too legendary for standard metrics!",
        )
        add_bot("MEE6", reply)

    elif cmd in ("/rank", "/level"):
        target = parts[1].lstrip("@") if len(parts) > 1 else username
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT username, xp, level, honor, role_title, messages_count FROM users WHERE username = %s",
                (target,),
            )
            row = cur.fetchone()
            if not row:
                add_bot("MEE6", f"❌ User **@{target}** not found.")
            else:
                lvl = compute_level(row["xp"] or 0)
                next_xp = (lvl ** 2) * 100
                add_bot(
                    "MEE6",
                    f"📊 **Rank Card — @{row['username']}** (`{row['role_title'] or 'Voyager'}`)\n"
                    f"• **Level:** {lvl} | **XP:** {row['xp']} / {next_xp}\n"
                    f"• **Honor:** {row['honor']} | **Messages:** {row['messages_count']}",
                )

    elif cmd == "/leaderboard":
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT username, xp, honor, cowoncy FROM users ORDER BY xp DESC LIMIT 5")
            rows = cur.fetchall()
        lines = ["🏆 **Top Citizens (ProBot & MEE6)**"]
        for idx, r in enumerate(rows, start=1):
            lines.append(
                f"{idx}. **@{r['username']}** — {r['xp']} XP • {r['honor']} Honor • {r['cowoncy']} Cowoncy"
            )
        add_bot("ProBot", "\n".join(lines))

    elif cmd == "/stats":
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT COUNT(*) AS c FROM users")
            u_cnt = cur.fetchone()["c"]
            cur.execute("SELECT COUNT(*) AS c FROM chat_messages")
            m_cnt = cur.fetchone()["c"]
            cur.execute("SELECT COUNT(*) AS c FROM lounges")
            l_cnt = cur.fetchone()["c"]
        add_bot(
            "Statbot",
            f"📈 **Live Telemetry:** **{u_cnt}** citizens • **{m_cnt}** messages • **{l_cnt}** lounges • **{len(manager.online_users)}** online.",
        )

    elif cmd == "/roll":
        max_val = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 100
        max_val = max(2, min(max_val, 1_000_000))
        rolled = random.randint(1, max_val)
        add_bot("Carl-bot", f"🎲 **@{username}** rolled **{rolled}** (1–{max_val}).")

    elif cmd == "/rps":
        choices = ["rock", "paper", "scissors"]
        pick = parts[1].lower() if len(parts) > 1 else random.choice(choices)
        if pick not in choices:
            pick = random.choice(choices)
        bot_pick = random.choice(choices)
        wins = {("rock", "scissors"), ("paper", "rock"), ("scissors", "paper")}
        if pick == bot_pick:
            outcome = "It's a tie!"
        elif (pick, bot_pick) in wins:
            outcome = f"**@{username}** wins!"
        else:
            outcome = "Carl-bot wins!"
        add_bot("Carl-bot", f"✊ **@{username}** chose **{pick}** vs Carl-bot's **{bot_pick}** — {outcome}")

    elif cmd == "/icebreaker":
        reply = await call_smart_gemini(
            "You are Lyra, a warm, witty social icebreaker bot in C9nnect. Generate ONE fresh, fun conversation-starter question for friends hanging out online (under 25 words).",
            f"Give a unique icebreaker question for #{room}",
            fallback="If you could teleport into any anime world for 24 hours, where are you going?",
        )
        add_bot("Lyra", reply)

    elif cmd == "/meme":
        meme_text = "😂 *When your WebSocket syncs audio, voice, and YouTube on the first try!*"
        meme_img = None
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                r = await client.get("https://meme-api.com/gimme")
                if r.status_code == 200:
                    data = r.json()
                    meme_text = f"😂 **{data.get('title', 'Fresh Meme')}** — r/{data.get('subreddit', 'memes')}"
                    meme_img = data.get("url")
        except Exception:
            pass
        add_bot("Dyno", meme_text, {"image_url": meme_img} if meme_img else {})

    elif cmd == "/play":
        query_str = text[len(parts[0]):].strip()
        if not query_str:
            add_bot("C9Bot", "🎧 Usage: `/play <song name or YouTube URL>` to search & sync for everyone!")
        else:
            found = await search_youtube_first(query_str)
            if found:
                vid = found["video_id"]
                title = found["title"]
                ts = now_ts()
                if room.startswith("lounge:"):
                    lid = room.split(":", 1)[1].strip()
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            UPDATE lounges
                            SET video_id = %s, video_title = %s, is_playing = TRUE, base_position = 0.0, updated_at = %s
                            WHERE id::text = %s
                            """,
                            (vid, title, ts, lid),
                        )
                    payload = {
                        "type": "media_sync",
                        "channel_key": room,
                        "lounge_id": lid,
                        "video_id": vid,
                        "title": title,
                        "is_playing": True,
                        "base_position": 0.0,
                        "updated_at": ts,
                        "updated_by": username,
                    }
                    await manager.broadcast(room, payload)
                    await manager.broadcast("global", payload)
                    add_bot("C9Bot", f"🎵 Synced **{title}** in this Lounge for everyone!")
                else:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            UPDATE media_state
                            SET video_id = %s, title = %s, is_playing = TRUE, base_position = 0.0, updated_at = %s, updated_by = %s
                            WHERE channel_key = 'entertainment'
                            """,
                            (vid, title, ts, username),
                        )
                    await manager.broadcast(
                        "global",
                        {
                            "type": "media_sync",
                            "channel_key": "entertainment",
                            "video_id": vid,
                            "title": title,
                            "is_playing": True,
                            "base_position": 0.0,
                            "updated_at": ts,
                            "updated_by": username,
                        },
                    )
                    add_bot("C9Bot", f"🎬 Synced **{title}** in **Sync Cinema & YT** for everyone!")
            else:
                add_bot("C9Bot", "❌ Could not find a matching YouTube video. Try pasting a YouTube URL.")

    elif cmd == "/gstart":
        sec = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 120
        sec = max(15, min(sec, 86400))
        prize = " ".join(parts[2:]).strip() if len(parts) > 2 else "500 Cowoncy + VIP Badge"
        ends = now_ts() + sec
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO giveaways (prize, host, entries, ends_at, active)
                VALUES (%s, %s, '[]'::jsonb, %s, TRUE)
                RETURNING id
                """,
                (prize, username, ends),
            )
            gid = cur.fetchone()["id"]
        add_bot(
            "GiveawayBot",
            f"🎉 **GIVEAWAY #{gid} STARTED!** Prize: **{prize}** | Hosted by **@{username}** | Ends in **{sec}s**!",
            {"giveaway_id": gid, "prize": prize, "ends_at": ends},
        )

    elif cmd == "/gend":
        gid = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else None
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if gid:
                cur.execute("SELECT * FROM giveaways WHERE id = %s AND active = TRUE", (gid,))
            else:
                cur.execute("SELECT * FROM giveaways WHERE active = TRUE ORDER BY id DESC LIMIT 1")
            gw = cur.fetchone()
            if not gw:
                add_bot("GiveawayBot", "ℹ️ No active giveaway found to end.")
            else:
                entries = gw["entries"] or []
                winner = random.choice(entries) if entries else None
                cur.execute(
                    "UPDATE giveaways SET active = FALSE, winner = %s WHERE id = %s",
                    (winner, gw["id"]),
                )
                if winner:
                    award_xp_and_coins(conn, winner, xp_gain=50, coins_gain=200)
                    add_bot("GiveawayBot", f"🎊 Giveaway **#{gw['id']}** (**{gw['prize']}**) ended! Winner: **@{winner}** (+200 Cowoncy)!")
                else:
                    add_bot("GiveawayBot", f"ℹ️ Giveaway **#{gw['id']}** ended with no entries.")

    elif cmd == "/ticket":
        reason = text[len(parts[0]):].strip() or "General support request"
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "INSERT INTO tickets (creator, reason, status) VALUES (%s, %s, 'open') RETURNING id",
                (username, reason),
            )
            tid = cur.fetchone()["id"]
        add_bot("Ticket Tool", f"🎫 Ticket **#{tid}** opened by **@{username}**: *{reason}*. Use `/close {tid}` when resolved.")

    elif cmd == "/close":
        tid = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else None
        with conn.cursor() as cur:
            if tid:
                cur.execute("UPDATE tickets SET status = 'closed' WHERE id = %s", (tid,))
            else:
                cur.execute("UPDATE tickets SET status = 'closed' WHERE creator = %s AND status = 'open'", (username,))
        add_bot("Ticket Tool", f"🔒 Ticket closed by **@{username}**.")

    elif cmd == "/roles":
        allowed = {"voyager", "strategist", "bard", "guardian", "streamer"}
        chosen = parts[1].lower() if len(parts) > 1 else ""
        if chosen in allowed:
            title_cap = chosen.capitalize()
            with conn.cursor() as cur:
                cur.execute("UPDATE users SET role_title = %s WHERE username = %s", (title_cap, username))
            add_bot("Reaction Roles", f"🏷️ **@{username}** equipped the **{title_cap}** role!")
        else:
            add_bot("Reaction Roles", "🏷️ Available roles: `/roles Voyager`, `/roles Strategist`, `/roles Bard`, `/roles Guardian`, `/roles Streamer`.")

    elif cmd == "/captcha":
        a, b = random.randint(2, 9), random.randint(2, 9)
        with conn.cursor() as cur:
            cur.execute("UPDATE users SET captcha_verified = TRUE WHERE username = %s", (username,))
        add_bot("Captcha.bot", f"🛡️ **@{username}** passed verification (`{a} + {b} = {a + b}`)! Access granted.")

    elif cmd == "/warn":
        if len(parts) < 2:
            add_bot("Wick", "⚠️ Usage: `/warn <username> [reason]`")
        else:
            target = parts[1].lstrip("@")
            reason = " ".join(parts[2:]).strip() or "Rule violation"
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "UPDATE users SET warnings = COALESCE(warnings, 0) + 1 WHERE username = %s RETURNING warnings",
                    (target,),
                )
                w_row = cur.fetchone()
            if w_row:
                add_bot("Wick", f"🚨 **@{target}** received a warning (#{w_row['warnings']}) from **@{username}**: *{reason}*.")
            else:
                add_bot("Wick", f"❌ Target **@{target}** not found.")

    elif cmd == "/tag":
        if len(parts) >= 4 and parts[1].lower() == "set":
            tag_name = parts[2].lower()
            tag_body = text.split(parts[2], 1)[1].strip()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO bot_tags (name, response, author)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (name) DO UPDATE SET response = EXCLUDED.response, author = EXCLUDED.author
                    """,
                    (tag_name, tag_body, username),
                )
            add_bot("Carl-bot", f"📌 Saved tag `{tag_name}` by **@{username}**.")
        elif len(parts) >= 2:
            tag_name = parts[1].lower()
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT response FROM bot_tags WHERE name = %s", (tag_name,))
                t_row = cur.fetchone()
            if t_row:
                add_bot("Carl-bot", f"📌 **{tag_name}:** {t_row['response']}")
            else:
                add_bot("Carl-bot", f"❓ Unknown tag `{tag_name}`. Create one with `/tag set {tag_name} <message>`.")
        else:
            add_bot("Carl-bot", "📌 Usage: `/tag set <name> <reply>` or `/tag <name>`.")

    elif cmd == "/poll":
        raw_poll = text[len(parts[0]):].strip()
        chunks = [c.strip() for c in raw_poll.split("|") if c.strip()]
        if len(chunks) >= 3:
            q_text = chunks[0]
            opts = chunks[1:6]
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "INSERT INTO polls (question, options, votes, created_by) VALUES (%s, %s::jsonb, '{}'::jsonb, %s) RETURNING id",
                    (q_text, json.dumps(opts), username),
                )
                pid = cur.fetchone()["id"]
            add_bot("Simple Poll", f"📊 **Poll #{pid}:** {q_text}\nOptions: " + " • ".join(f"**{o}**" for o in opts))
        else:
            add_bot("Simple Poll", "📊 Usage: `/poll Question | Option 1 | Option 2 | Option 3`")

    elif cmd == "/birthday":
        bday = parts[1].strip() if len(parts) > 1 else ""
        if re.fullmatch(r"(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])", bday):
            with conn.cursor() as cur:
                cur.execute("UPDATE users SET birthday = %s WHERE username = %s", (bday, username))
            add_bot("Birthday Bot", f"🎂 Saved **@{username}**'s birthday as **{bday}**!")
        else:
            add_bot("Birthday Bot", "🎂 Usage: `/birthday MM-DD` (example: `/birthday 07-14`).")

    else:
        history = get_recent_room_context(conn, room, limit=6)
        reply = await call_smart_gemini(
            f"You are C9Bot in C9nnect replying to @{username}. If they typed a custom slash command `{text}`, play along cleverly or help them. Under 90 words.",
            text,
            room_history=history,
            fallback=f"🤔 Command `{cmd}` not recognized. Type `/help` to view all bot commands.",
        )
        add_bot("C9Bot", reply)

    return bot_replies


# ---------------------------------------------------------------------------
# Pydantic Models
# ---------------------------------------------------------------------------
class RegisterReq(BaseModel):
    username: str = Field(..., min_length=2, max_length=40)
    email: Optional[str] = None
    password: str = Field(..., min_length=4)
    birthday: Optional[str] = None


class LoginReq(BaseModel):
    username: Optional[str] = None
    email: Optional[str] = None
    password: str

    def identity(self) -> str:
        return (self.username or self.email or "").strip()


class VerifyReq(BaseModel):
    username: Optional[str] = None
    email: Optional[str] = None
    code: str

    def identity(self) -> str:
        return (self.username or self.email or "").strip()


class ResetReq(BaseModel):
    username: Optional[str] = None
    email: Optional[str] = None
    code: Optional[str] = None
    new_password: Optional[str] = None

    def identity(self) -> str:
        return (self.username or self.email or "").strip()


class ProfileUpdateReq(BaseModel):
    bio: Optional[str] = None
    affinity: Optional[str] = None
    theme: Optional[str] = None
    sticker: Optional[str] = None
    decoration: Optional[str] = None
    role_title: Optional[str] = None
    notes: Optional[str] = None


class FriendActionReq(BaseModel):
    target_username: str
    action: str = "request"


class DmSendReq(BaseModel):
    recipient: str
    content: str = Field(..., min_length=1, max_length=2000)


class ChatPostReq(BaseModel):
    room: str = "global"
    content: str = Field(..., min_length=1, max_length=2000)


class BotChatReq(BaseModel):
    bot_name: str = "AetherBot"
    message: str = ""


class NearbyReq(BaseModel):
    username: str
    latitude: float
    longitude: float


class ConfessionCreateReq(BaseModel):
    content: str = Field(..., min_length=1, max_length=2000)
    is_anonymous: bool = True


class ConfessionReplyReq(BaseModel):
    content: str = Field(..., min_length=1, max_length=1000)
    is_anonymous: bool = False


class LoungeCreateReq(BaseModel):
    name: str = Field(..., min_length=2, max_length=80)
    topic: str = "Hangout, Voice & Music"
    theme: str = "sakura"
    video_url_or_id: Optional[str] = "jfKfPfyJRdk"


class MediaSyncReq(BaseModel):
    channel_key: str = "entertainment"
    lounge_id: Optional[Union[int, str]] = None
    action: str = "sync"
    video_url_or_id: Optional[str] = None
    title: Optional[str] = None
    position: Optional[float] = None


class StoryCreateReq(BaseModel):
    content: str = Field(..., min_length=1, max_length=300)
    mood: str = "✨"


class PollCreateReq(BaseModel):
    question: str = Field(..., min_length=2, max_length=300)
    options: List[str] = Field(..., min_length=2, max_length=6)


class PollVoteReq(BaseModel):
    option_index: int


class BossAttackReq(BaseModel):
    damage: int = Field(default=150, ge=10, le=2000)


class ScoreSubmitReq(BaseModel):
    game: str
    score: int = Field(..., ge=0)


class ShopBuyReq(BaseModel):
    item_name: str
    cost: int = Field(..., ge=0)


# ---------------------------------------------------------------------------
# Health, Static, Template & Auth Endpoints
# ---------------------------------------------------------------------------
@app.get("/api/health")
def health():
    return {
        "status": "ok",
        "timestamp": now_utc().isoformat(),
        "online_users": len(manager.online_users),
    }


@app.get("/", response_class=HTMLResponse)
def serve_index(request: Request):
    if os.path.exists("index.html"):
        return FileResponse("index.html")
    if os.path.exists("templates/index.html"):
        return templates.TemplateResponse("index.html", {"request": request, "bots": REALM_BOTS})
    return JSONResponse({"message": "API running. Place index.html in project root."})


@app.get("/admin")
@app.get("/admin.html")
def serve_admin():
    if os.path.exists("admin.html"):
        return FileResponse("admin.html")
    raise HTTPException(status_code=404, detail="admin.html not found")


@app.post("/api/auth/register")
def register(req: RegisterReq):
    clean_user = re.sub(r"[^A-Za-z0-9_-]", "", req.username.strip())
    if len(clean_user) < 2:
        raise HTTPException(status_code=400, detail="Username must be at least 2 alphanumeric characters")

    code = f"{random.randint(100000, 999999)}"
    pw_hash = hash_password(req.password)

    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT id FROM users WHERE LOWER(username) = LOWER(%s)", (clean_user,))
            if cur.fetchone():
                raise HTTPException(status_code=400, detail="Username already taken")

            if req.email:
                cur.execute("SELECT id FROM users WHERE LOWER(email) = LOWER(%s)", (req.email.strip(),))
                if cur.fetchone():
                    raise HTTPException(status_code=400, detail="Email already registered")

            cur.execute(
                """
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'users' AND column_name = 'uid'
                """
            )
            has_uid_col = bool(cur.fetchone())
            clean_email = req.email.strip() if (req.email and req.email.strip()) else None

            if has_uid_col:
                generated_uid = f"u_{secrets.token_hex(8)}"
                cur.execute(
                    """
                    INSERT INTO users (uid, username, email, password_hash, verification_code, is_verified, birthday, xp, level, honor, cowoncy)
                    VALUES (%s, %s, %s, %s, %s, TRUE, %s, 25, 1, 100, 250)
                    RETURNING id, username, email, bio, affinity, theme, sticker, decoration, role_title, xp, level, honor, cowoncy, inventory
                    """,
                    (generated_uid, clean_user, clean_email, pw_hash, code, req.birthday),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO users (username, email, password_hash, verification_code, is_verified, birthday, xp, level, honor, cowoncy)
                    VALUES (%s, %s, %s, %s, TRUE, %s, 25, 1, 100, 250)
                    RETURNING id, username, email, bio, affinity, theme, sticker, decoration, role_title, xp, level, honor, cowoncy, inventory
                    """,
                    (clean_user, clean_email, pw_hash, code, req.birthday),
                )
            user = dict(cur.fetchone())
            cur.execute(
                """
                INSERT INTO chat_messages (room, sender, is_bot, bot_name, content)
                VALUES ('global', 'Welcomer', TRUE, 'Welcomer', %s)
                """,
                (f"🎉 Welcome **@{clean_user}** to C9nnect! Say hi, join a voice lounge, or type `/help`.",),
            )
            conn.commit()

        if req.email:
            send_email_if_configured(req.email, "Your Verification Code", f"Code: {code}")

        token = create_access_token({"username": clean_user})
        return {"token": token, "user": user, "verification_code": code}
    finally:
        release_db_connection(conn)


@app.post("/api/auth/login")
def login(req: LoginReq):
    ident = req.identity()
    if not ident:
        raise HTTPException(status_code=400, detail="Username or email is required")
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT * FROM users WHERE LOWER(username) = LOWER(%s) OR LOWER(email) = LOWER(%s)",
                (ident, ident),
            )
            user = cur.fetchone()
            if not user or not verify_password(req.password, user["password_hash"]):
                raise HTTPException(status_code=401, detail="Invalid credentials")

            token = create_access_token({"username": user["username"]})
            u = dict(user)
            u.pop("password_hash", None)
            manager.online_users[user["username"]] = now_ts()
            return {"token": token, "user": u}
    finally:
        release_db_connection(conn)


@app.post("/api/auth/verify")
def verify_email(req: VerifyReq):
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT verification_code FROM users WHERE username = %s", (req.username,))
            row = cur.fetchone()
            if not row or row["verification_code"] != req.code.strip():
                raise HTTPException(status_code=400, detail="Invalid verification code")
            cur.execute("UPDATE users SET is_verified = TRUE WHERE username = %s", (req.username,))
            conn.commit()
            return {"verified": True}
    finally:
        release_db_connection(conn)


@app.post("/api/auth/reset-password")
def reset_password(req: ResetReq):
    ident = req.identity()
    if not ident:
        raise HTTPException(status_code=400, detail="Username or email is required")
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT id, email, username FROM users WHERE LOWER(username) = LOWER(%s) OR LOWER(email) = LOWER(%s)",
                (ident, ident),
            )
            user = cur.fetchone()
            if not user:
                raise HTTPException(status_code=404, detail="User not found")
            if not req.code or not req.new_password:
                code = f"{random.randint(100000, 999999)}"
                cur.execute("UPDATE users SET reset_code = %s WHERE id = %s", (code, user["id"]))
                conn.commit()
                target_email = user["email"]
                if target_email:
                    send_email_if_configured(target_email, "C9nnect Password Reset Code", f"Your password reset code is: {code}\n\nEnter this code in the app to set a new password.")
                # Always return demo_code so local/dev still works even if SMTP fails
                return {"reset_code_sent": True, "demo_code": code, "email": target_email}
            cur.execute("SELECT reset_code FROM users WHERE id = %s", (user["id"],))
            row = cur.fetchone()
            if not row or (row["reset_code"] or "") != req.code.strip():
                raise HTTPException(status_code=400, detail="Invalid reset code")
            cur.execute(
                "UPDATE users SET password_hash = %s, reset_code = NULL WHERE id = %s",
                (hash_password(req.new_password), user["id"]),
            )
            conn.commit()
            return {"password_reset": True}
    finally:
        release_db_connection(conn)


@app.get("/api/me")
@app.get("/api/auth/me")
def get_me(current_user: Dict[str, Any] = Depends(get_current_user)):
    manager.online_users[current_user["username"]] = now_ts()
    return {
        "user": current_user,
        "online_users": sorted(
            [u for u, ts in manager.online_users.items() if now_ts() - ts < 180]
        ),
    }


@app.put("/api/profile")
@app.patch("/api/profile")
def update_profile(req: ProfileUpdateReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    updates = []
    params: List[Any] = []
    for field in ["bio", "affinity", "theme", "sticker", "decoration", "role_title", "notes"]:
        val = getattr(req, field)
        if val is not None:
            updates.append(f"{field} = %s")
            params.append(val)
    if not updates:
        return {"user": current_user}
    params.append(current_user["username"])
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                f"UPDATE users SET {', '.join(updates)} WHERE username = %s RETURNING *",
                tuple(params),
            )
            u = dict(cur.fetchone())
            u.pop("password_hash", None)
            conn.commit()
            return {"user": u}
    finally:
        release_db_connection(conn)


@app.post("/api/shop/buy")
def buy_shop_item(req: ShopBuyReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT cowoncy, inventory FROM users WHERE username = %s", (current_user["username"],))
            row = cur.fetchone()
            coins = row["cowoncy"] or 0
            inv = row["inventory"] or []
            if req.item_name in inv:
                return {"cowoncy": coins, "inventory": inv, "already_owned": True}
            if coins < req.cost:
                raise HTTPException(status_code=400, detail="Not enough Cowoncy")
            new_coins = coins - req.cost
            inv.append(req.item_name)
            cur.execute(
                "UPDATE users SET cowoncy = %s, inventory = %s::jsonb WHERE username = %s",
                (new_coins, json.dumps(inv), current_user["username"]),
            )
            conn.commit()
            return {"cowoncy": new_coins, "inventory": inv}
    finally:
        release_db_connection(conn)


# ---------------------------------------------------------------------------
# Realm Bots, Enmusubi Nearby & Global Radio
# ---------------------------------------------------------------------------
@app.get("/api/bots")
def get_realm_bots():
    return {"bots": REALM_BOTS}


@app.post("/api/bot/chat")
async def chat_with_realm_bot(req: BotChatReq):
    bot_name = req.bot_name or "AetherBot"
    user_msg = req.message or ""
    bot_info = REALM_BOTS.get(
        bot_name,
        {"role": "Realm Citizen", "style": "friendly", "catchphrase": "Welcome to C9nnect!"},
    )
    phrase = bot_info.get("catchphrase", "Ready in the realm.")

    reply = await call_smart_gemini(
        f"You are {bot_name}, the {bot_info['role']} in C9nnect. "
        f"Voice/style: {bot_info['style']}. Signature line: {phrase}. "
        f"Stay strictly in character as {bot_name} ({bot_info['role']}), never sound generic, and reply in 1-2 short sentences.",
        user_msg,
        fallback=f"[{bot_name} • {bot_info['role']}] {phrase} Regarding '{user_msg[:80]}'—stay sharp and keep exploring!",
    )
    return {"bot": bot_name, "role": bot_info["role"], "reply": reply}


ENMUSUBI_MIN_LEVEL = 10

@app.post("/api/enmusubi/nearby")
def update_and_find_nearby(req: NearbyReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT level, xp FROM users WHERE username = %s", (uname,))
            me = cur.fetchone()
            user_level = int((me["level"] if me else 1) or 1)
            if user_level < ENMUSUBI_MIN_LEVEL:
                raise HTTPException(
                    status_code=403,
                    detail=f"Enmusubi Geolocation Radar is locked until Level {ENMUSUBI_MIN_LEVEL} (you are Level {user_level}).",
                )

            cur.execute(
                "UPDATE users SET latitude = %s, longitude = %s, last_seen = NOW() WHERE username = %s",
                (req.latitude, req.longitude, uname),
            )
            cur.execute(
                """
                SELECT username, level, latitude, longitude
                FROM users
                WHERE username != %s
                  AND level >= %s
                  AND latitude IS NOT NULL
                  AND longitude IS NOT NULL
                  AND last_seen > NOW() - INTERVAL '30 minutes'
                """,
                (uname, ENMUSUBI_MIN_LEVEL),
            )
            others = cur.fetchall()
            conn.commit()

        nearby = []
        for u in others:
            raw_dist = haversine_km(req.latitude, req.longitude, u["latitude"], u["longitude"])
            # Privacy lock: never expose raw coordinates or sub-1km exact pinpoint distance
            approx_dist = max(1.0, round(raw_dist, 1))
            nearby.append({
                "username": u["username"],
                "level": u["level"],
                "distance_km": approx_dist,
            })
        nearby.sort(key=lambda x: x["distance_km"])
        return {"nearby_users": nearby, "min_level": ENMUSUBI_MIN_LEVEL}
    finally:
        release_db_connection(conn)


@app.get("/api/radio/stations")
def get_live_radio():
    return {
        "stations": [
            {"name": "Lofi Girl Chill Beats", "url": "https://play.streamafrica.net/lofiradio"},
            {"name": "Synthwave Nightride FM", "url": "https://stream.nightride.fm/nightride.m4a"},
            {"name": "Tokyo Shibuya Anime Radio", "url": "https://cast1.torontocast.com:2120/stream"},
            {"name": "Deep Ambient Tavern", "url": "https://ice1.somafm.com/dronezone-128-mp3"},
        ]
    }


# ---------------------------------------------------------------------------
# Users, Honor, Friends & Real-Time DMs
# ---------------------------------------------------------------------------
@app.get("/api/users")
def list_users(current_user: Dict[str, Any] = Depends(get_current_user)):
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT username, bio, affinity, theme, sticker, decoration, role_title, xp, level, honor, cowoncy FROM users ORDER BY honor DESC LIMIT 100"
            )
            users = [dict(r) for r in cur.fetchall()]
            cutoff = now_ts() - 180
            for u in users:
                u["online"] = manager.online_users.get(u["username"], 0) >= cutoff
            return {"users": users}
    finally:
        release_db_connection(conn)


@app.post("/api/honor/{target_username}")
def give_honor(target_username: str, amount: int = 25, current_user: Dict[str, Any] = Depends(get_current_user)):
    amount = max(1, min(amount, 100))
    today_str = now_utc().strftime("%Y-%m-%d")
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT daily_honor, last_honor_reset FROM users WHERE username = %s",
                (current_user["username"],),
            )
            me = cur.fetchone()
            used_today = me["daily_honor"] if me["last_honor_reset"] == today_str else 0
            if used_today + amount > DAILY_HONOR_CAP:
                raise HTTPException(status_code=400, detail="Daily honor cap (500) reached")

            cur.execute(
                "UPDATE users SET honor = honor + %s WHERE username = %s RETURNING honor",
                (amount, target_username),
            )
            t_row = cur.fetchone()
            if not t_row:
                raise HTTPException(status_code=404, detail="Target user not found")

            cur.execute(
                "UPDATE users SET daily_honor = %s, last_honor_reset = %s WHERE username = %s",
                (used_today + amount, today_str, current_user["username"]),
            )
            conn.commit()
            return {"target": target_username, "new_honor": t_row["honor"], "daily_used": used_today + amount}
    finally:
        release_db_connection(conn)


@app.get("/api/friends")
def get_friends(current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT * FROM friends WHERE requester = %s OR addressee = %s ORDER BY created_at DESC",
                (uname, uname),
            )
            rows = [dict(r) for r in cur.fetchall()]
            friends_list = []
            incoming = []
            outgoing = []
            for r in rows:
                if r["status"] == "accepted":
                    other = r["addressee"] if r["requester"] == uname else r["requester"]
                    friends_list.append(other)
                elif r["status"] == "pending":
                    if r["addressee"] == uname:
                        incoming.append(r["requester"])
                    else:
                        outgoing.append(r["addressee"])
            return {"friends": friends_list, "incoming": incoming, "outgoing": outgoing}
    finally:
        release_db_connection(conn)


@app.post("/api/friends/request")
async def send_friend_request_legacy(request: Request):
    data = await request.json()
    sender = data.get("sender")
    receiver = data.get("receiver")
    if not sender or not receiver:
        raise HTTPException(status_code=400, detail="sender and receiver are required")
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO friendships (sender, receiver) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                (sender, receiver),
            )
            cur.execute(
                """
                INSERT INTO friends (requester, addressee, status)
                VALUES (%s, %s, 'pending')
                ON CONFLICT (requester, addressee) DO NOTHING
                """,
                (sender, receiver),
            )
            conn.commit()
        return {"status": "sent"}
    finally:
        release_db_connection(conn)


@app.post("/api/friends/action")
async def friend_action(req: FriendActionReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    target = req.target_username.strip()
    if target == uname:
        raise HTTPException(status_code=400, detail="Cannot add yourself")
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT username FROM users WHERE username = %s", (target,))
            if not cur.fetchone():
                raise HTTPException(status_code=404, detail="User not found")

            if req.action == "request":
                cur.execute(
                    """
                    INSERT INTO friends (requester, addressee, status)
                    VALUES (%s, %s, 'pending')
                    ON CONFLICT (requester, addressee) DO UPDATE SET status = 'pending'
                    """,
                    (uname, target),
                )
                cur.execute(
                    "INSERT INTO friendships (sender, receiver) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                    (uname, target),
                )
            elif req.action == "accept":
                cur.execute(
                    "UPDATE friends SET status = 'accepted' WHERE requester = %s AND addressee = %s",
                    (target, uname),
                )
            elif req.action == "decline":
                cur.execute(
                    "DELETE FROM friends WHERE (requester = %s AND addressee = %s) OR (requester = %s AND addressee = %s)",
                    (target, uname, uname, target),
                )
                cur.execute(
                    "DELETE FROM friendships WHERE (sender = %s AND receiver = %s) OR (sender = %s AND receiver = %s)",
                    (target, uname, uname, target),
                )
            conn.commit()

        await manager.broadcast(
            "global",
            {
                "type": "friend_update",
                "actor": uname,
                "target": target,
                "action": req.action,
            },
        )
        return {"ok": True, "action": req.action, "target": target}
    finally:
        release_db_connection(conn)


@app.get("/api/dms/{other_user}")
def get_dms(other_user: str, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT * FROM direct_messages
                WHERE (sender = %s AND recipient = %s) OR (sender = %s AND recipient = %s)
                ORDER BY id ASC LIMIT 200
                """,
                (uname, other_user, other_user, uname),
            )
            return {"messages": [dict(r) for r in cur.fetchall()]}
    finally:
        release_db_connection(conn)


@app.post("/api/dm/send")
async def send_private_dm_legacy(request: Request):
    data = await request.json()
    sender = data.get("sender")
    receiver = data.get("receiver")
    content = (data.get("content") or "").strip()
    if not sender or not receiver or not content:
        raise HTTPException(status_code=400, detail="sender, receiver, and content are required")
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO private_messages (sender, receiver, content) VALUES (%s, %s, %s)",
                (sender, receiver, content),
            )
            cur.execute(
                "INSERT INTO direct_messages (sender, recipient, content) VALUES (%s, %s, %s)",
                (sender, receiver, content),
            )
            conn.commit()
        return {"status": "delivered"}
    finally:
        release_db_connection(conn)


@app.post("/api/dms")
async def send_dm(req: DmSendReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT username FROM users WHERE username = %s", (req.recipient,))
            if not cur.fetchone():
                raise HTTPException(status_code=404, detail="Recipient not found")
            cur.execute(
                """
                INSERT INTO direct_messages (sender, recipient, content)
                VALUES (%s, %s, %s)
                RETURNING *
                """,
                (uname, req.recipient, req.content.strip()),
            )
            msg = dict(cur.fetchone())
            cur.execute(
                "INSERT INTO private_messages (sender, receiver, content) VALUES (%s, %s, %s)",
                (uname, req.recipient, req.content.strip()),
            )
            conn.commit()

        pair = sorted([uname, req.recipient])
        dm_room = f"dm:{pair[0]}:{pair[1]}"
        await manager.broadcast(dm_room, {"type": "dm_message", "message": msg})
        await manager.broadcast("global", {"type": "dm_notify", "message": msg})
        return {"message": msg}
    finally:
        release_db_connection(conn)


# ---------------------------------------------------------------------------
# Chat Rooms, Smart Bots, Giveaways & Counting Endpoints
# ---------------------------------------------------------------------------
@app.post("/api/chat/command")
async def handle_chat_command(request: Request):
    payload = await request.json()
    text = (payload.get("message") or "").strip()
    user = payload.get("user", "Guest")
    room = payload.get("room", "global")

    if text.lower().startswith("/play "):
        query = text[6:].strip()
        video = await search_youtube_first(query)
        if video:
            return {
                "type": "youtube_sync",
                "bot": "AetherBot",
                "message": f"Now queuing: {video['title']}",
                "video_id": video["video_id"],
            }
        return {"type": "error", "bot": "AetherBot", "message": "No embeddable video found."}

    if text.lower().startswith("/meme"):
        async with httpx.AsyncClient(timeout=8.0) as client:
            try:
                r = await client.get("https://meme-api.com/gimme")
                if r.status_code == 200:
                    m = r.json()
                    return {
                        "type": "meme",
                        "bot": "Jinx",
                        "title": m.get("title"),
                        "image_url": m.get("url"),
                    }
            except Exception:
                pass
        return {"type": "text", "bot": "Jinx", "message": "Meme vault temporarily jammed!"}

    if text.lower().startswith("/rps"):
        parts = text.split()
        user_choice = parts[1].lower() if len(parts) > 1 else random.choice(["rock", "paper", "scissors"])
        bot_choice = random.choice(["rock", "paper", "scissors"])
        outcomes = {
            ("rock", "scissors"): "You win!",
            ("paper", "rock"): "You win!",
            ("scissors", "paper"): "You win!",
        }
        if user_choice == bot_choice:
            result = "It's a tie!"
        elif (user_choice, bot_choice) in outcomes:
            result = outcomes[(user_choice, bot_choice)]
        else:
            result = "Riven wins!"
        return {
            "type": "text",
            "bot": "Riven",
            "message": f"{user} chose {user_choice}, I chose {bot_choice}. {result}",
        }

    if text.lower().startswith("/icebreaker"):
        reply = await call_smart_gemini(
            "You are Lyra, a warm, witty social icebreaker bot in C9nnect. Generate ONE fresh, fun conversation-starter question for friends hanging out online (under 25 words).",
            f"Give a unique icebreaker question for #{room}",
            fallback="If you could teleport into any anime world for 24 hours, where are you going?",
        )
        return {"type": "text", "bot": "Lyra", "message": reply}

    if DATABASE_URL and (text.startswith("/") or text.lower().startswith("owo ") or "@c9bot" in text.lower()):
        conn = get_db_connection()
        try:
            bot_msgs = await process_bot_command(conn, room, user, text)
            conn.commit()
            if bot_msgs:
                return {"type": "bot_batch", "messages": bot_msgs}
        finally:
            release_db_connection(conn)

    return {"type": "user_msg", "user": user, "message": text}


@app.get("/api/chat/{room}")
def get_chat_history(room: str, limit: int = 80):
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT * FROM chat_messages WHERE room = %s ORDER BY id DESC LIMIT %s",
                (room, min(limit, 200)),
            )
            rows = [dict(r) for r in cur.fetchall()]
            rows.reverse()
            cur.execute("SELECT * FROM counting_state WHERE id = 1")
            c_state = dict(cur.fetchone())
            cur.execute("SELECT * FROM giveaways WHERE active = TRUE ORDER BY id DESC LIMIT 5")
            g_list = [dict(r) for r in cur.fetchall()]
            return {
                "messages": rows,
                "counting": c_state,
                "giveaways": g_list,
                "voice_peers": manager.voice_participants.get(room, {}),
            }
    finally:
        release_db_connection(conn)


@app.post("/api/chat/send")
async def post_chat_message(req: ChatPostReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    manager.online_users[uname] = now_ts()
    content = req.content.strip()
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO chat_messages (room, sender, is_bot, content)
                VALUES (%s, %s, FALSE, %s)
                RETURNING *
                """,
                (req.room, uname, content),
            )
            user_msg = dict(cur.fetchone())
            cur.execute("UPDATE users SET messages_count = COALESCE(messages_count, 0) + 1 WHERE username = %s", (uname,))
            xp_info = award_xp_and_coins(conn, uname, xp_gain=10, coins_gain=5)

            bot_msgs = await process_bot_command(conn, req.room, uname, content)
            conn.commit()

        await manager.broadcast(
            req.room,
            {"type": "chat_message", "message": user_msg, "xp_info": xp_info},
        )
        if req.room != "global":
            await manager.broadcast(
                "global",
                {"type": "chat_message", "message": user_msg, "xp_info": xp_info},
            )

        for bm in (bot_msgs or []):
            await manager.broadcast(req.room, {"type": "bot_message", "message": bm})
            if req.room != "global":
                await manager.broadcast("global", {"type": "bot_message", "message": bm})

        return {"message": user_msg, "bot_messages": bot_msgs or [], "xp_info": xp_info}
    finally:
        release_db_connection(conn)


@app.post("/api/giveaways/{giveaway_id}/join")
async def join_giveaway(giveaway_id: int, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM giveaways WHERE id = %s", (giveaway_id,))
            gw = cur.fetchone()
            if not gw or not gw["active"]:
                raise HTTPException(status_code=404, detail="Giveaway not active")
            entries = gw["entries"] or []
            if uname not in entries:
                entries.append(uname)
                cur.execute(
                    "UPDATE giveaways SET entries = %s::jsonb WHERE id = %s",
                    (json.dumps(entries), giveaway_id),
                )
                conn.commit()
        await manager.broadcast(
            "global",
            {"type": "giveaway_update", "giveaway_id": giveaway_id, "entries_count": len(entries), "user": uname},
        )
        return {"joined": True, "entries_count": len(entries)}
    finally:
        release_db_connection(conn)


# ---------------------------------------------------------------------------
# Lounges & Synchronized YouTube / Music Engine
# ---------------------------------------------------------------------------
@app.get("/api/lounges")
def list_lounges():
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM lounges ORDER BY id ASC")
            lounges = [dict(r) for r in cur.fetchall()]
            t = now_ts()
            for l in lounges:
                elapsed = max(0.0, t - (l.get("updated_at") or t)) if l.get("is_playing") else 0.0
                l["computed_position"] = round((l.get("base_position") or 0.0) + elapsed, 2)
                l["server_time"] = t
                l["voice_count"] = len(manager.voice_participants.get(f"lounge:{l['id']}", {}))
            return {"lounges": lounges}
    finally:
        release_db_connection(conn)


@app.post("/api/lounges")
async def create_lounge(req: LoungeCreateReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    found = await search_youtube_first(req.video_url_or_id or "jfKfPfyJRdk")
    vid = found["video_id"] if found else "jfKfPfyJRdk"
    title = found["title"] if found else f"Stream ({vid})"
    ts = now_ts()
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO lounges (name, topic, theme, creator, members, video_id, video_title, is_playing, base_position, updated_at)
                VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, TRUE, 0.0, %s)
                RETURNING *
                """,
                (req.name.strip(), req.topic.strip(), req.theme, uname, json.dumps([uname]), vid, title, ts),
            )
            lounge = dict(cur.fetchone())
            conn.commit()
        await manager.broadcast("global", {"type": "lounge_created", "lounge": lounge})
        return {"lounge": lounge}
    finally:
        release_db_connection(conn)


@app.post("/api/lounges/{lounge_id}/join")
async def join_lounge(lounge_id: Union[int, str], current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    lid_str = str(lounge_id)
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM lounges WHERE id::text = %s", (lid_str,))
            l = cur.fetchone()
            if not l:
                raise HTTPException(status_code=404, detail="Lounge not found")
            members = list(l["members"] or [])
            if uname not in members:
                if len(members) >= MAX_LOUNGE_MEMBERS:
                    raise HTTPException(status_code=400, detail="Lounge is full")
                members.append(uname)
                cur.execute("UPDATE lounges SET members = %s::jsonb WHERE id::text = %s", (json.dumps(members), lid_str))
                conn.commit()
            cur.execute("SELECT * FROM lounges WHERE id::text = %s", (lid_str,))
            updated = dict(cur.fetchone())
        await manager.broadcast("global", {"type": "lounge_updated", "lounge": updated})
        await manager.broadcast(f"lounge:{lounge_id}", {"type": "lounge_updated", "lounge": updated})
        return {"lounge": updated}
    finally:
        release_db_connection(conn)


@app.post("/api/lounges/{lounge_id}/leave")
async def leave_lounge(lounge_id: Union[int, str], current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    lid_str = str(lounge_id)
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM lounges WHERE id::text = %s", (lid_str,))
            l = cur.fetchone()
            if not l:
                raise HTTPException(status_code=404, detail="Lounge not found")
            members = [m for m in (l["members"] or []) if m != uname]
            cur.execute("UPDATE lounges SET members = %s::jsonb WHERE id::text = %s RETURNING *", (json.dumps(members), lid_str))
            updated = dict(cur.fetchone())
            conn.commit()
        await manager.broadcast("global", {"type": "lounge_updated", "lounge": updated})
        await manager.broadcast(f"lounge:{lounge_id}", {"type": "lounge_updated", "lounge": updated})
        return {"lounge": updated}
    finally:
        release_db_connection(conn)


class LoungeMuteReq(BaseModel):
    target_username: str
    minutes: int = 2


class LoungeKickReq(BaseModel):
    target_username: str


@app.get("/api/lounges/{lounge_id}/members")
async def lounge_members(lounge_id: Union[int, str], current_user: Dict[str, Any] = Depends(get_current_user)):
    """Return current lounge members + live presence + mute status."""
    lid_str = str(lounge_id)
    room_key = f"lounge:{lid_str}"
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM lounges WHERE id::text = %s", (lid_str,))
            l = cur.fetchone()
            if not l:
                raise HTTPException(status_code=404, detail="Lounge not found")
            members = list(l["members"] or [])
            creator = l.get("creator") or ""
        now = now_ts()
        voice = manager.voice_participants.get(room_key, {})
        muted_map = manager.muted_until.get(room_key, {})
        # Clean expired mutes
        for u, until in list(muted_map.items()):
            if until <= now:
                muted_map.pop(u, None)
        online_in_room = []
        async with manager.lock:
            for entry in manager.rooms.get(room_key, []):
                un = (entry.get("user") or {}).get("username")
                if un:
                    online_in_room.append(un)
        result = []
        for m in members:
            result.append({
                "username": m,
                "is_creator": m == creator,
                "is_online": m in online_in_room or m in voice,
                "in_voice": m in voice,
                "muted": bool(muted_map.get(m) and muted_map[m] > now),
                "muted_until": muted_map.get(m),
            })
        # Also include pure voice participants not yet in members list
        for vuser in voice:
            if vuser not in members:
                result.append({
                    "username": vuser,
                    "is_creator": vuser == creator,
                    "is_online": True,
                    "in_voice": True,
                    "muted": bool(muted_map.get(vuser) and muted_map[vuser] > now),
                    "muted_until": muted_map.get(vuser),
                })
        return {
            "lounge_id": lid_str,
            "creator": creator,
            "members": result,
            "count": len(result),
        }
    finally:
        release_db_connection(conn)


@app.post("/api/lounges/{lounge_id}/mute")
async def mute_lounge_member(
    lounge_id: Union[int, str],
    req: LoungeMuteReq,
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Creator/mod can mute a member for N minutes (default 2)."""
    uname = current_user["username"]
    target = (req.target_username or "").strip()
    if not target or target == uname:
        raise HTTPException(status_code=400, detail="Invalid target")
    lid_str = str(lounge_id)
    room_key = f"lounge:{lid_str}"
    minutes = max(1, min(30, int(req.minutes or 2)))
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT creator, members FROM lounges WHERE id::text = %s", (lid_str,))
            l = cur.fetchone()
            if not l:
                raise HTTPException(status_code=404, detail="Lounge not found")
            if l.get("creator") != uname:
                raise HTTPException(status_code=403, detail="Only the lounge host can mute members")
            members = list(l.get("members") or [])
            if target not in members and target not in manager.voice_participants.get(room_key, {}):
                raise HTTPException(status_code=404, detail="User not in this lounge")
        until = now_ts() + minutes * 60
        manager.muted_until[room_key][target] = until
        payload = {
            "type": "lounge_mod",
            "action": "mute",
            "lounge_id": lid_str,
            "target": target,
            "by": uname,
            "minutes": minutes,
            "muted_until": until,
        }
        await manager.broadcast(room_key, payload)
        await manager.broadcast("global", payload)
        return {"ok": True, "muted_until": until, "minutes": minutes}
    finally:
        release_db_connection(conn)


@app.post("/api/lounges/{lounge_id}/kick")
async def kick_lounge_member(
    lounge_id: Union[int, str],
    req: LoungeKickReq,
    current_user: Dict[str, Any] = Depends(get_current_user),
):
    """Creator/mod can kick a member from the lounge."""
    uname = current_user["username"]
    target = (req.target_username or "").strip()
    if not target or target == uname:
        raise HTTPException(status_code=400, detail="Invalid target")
    lid_str = str(lounge_id)
    room_key = f"lounge:{lid_str}"
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM lounges WHERE id::text = %s", (lid_str,))
            l = cur.fetchone()
            if not l:
                raise HTTPException(status_code=404, detail="Lounge not found")
            if l.get("creator") != uname:
                raise HTTPException(status_code=403, detail="Only the lounge host can kick members")
            members = [m for m in (l.get("members") or []) if m != target]
            cur.execute(
                "UPDATE lounges SET members = %s::jsonb WHERE id::text = %s RETURNING *",
                (json.dumps(members), lid_str),
            )
            updated = dict(cur.fetchone())
            conn.commit()
        # Drop from voice + mute maps
        manager.voice_participants.get(room_key, {}).pop(target, None)
        manager.muted_until.get(room_key, {}).pop(target, None)
        payload = {
            "type": "lounge_mod",
            "action": "kick",
            "lounge_id": lid_str,
            "target": target,
            "by": uname,
            "lounge": updated,
        }
        await manager.broadcast(room_key, payload)
        await manager.broadcast("global", payload)
        # Also force-disconnect their websockets from this room if present
        async with manager.lock:
            remaining = []
            for entry in manager.rooms.get(room_key, []):
                if (entry.get("user") or {}).get("username") == target:
                    try:
                        await entry["ws"].close()
                    except Exception:
                        pass
                else:
                    remaining.append(entry)
            manager.rooms[room_key] = remaining
        return {"ok": True, "lounge": updated}
    finally:
        release_db_connection(conn)


@app.get("/api/media/{channel_key}")
def get_media_state(channel_key: str, lounge_id: Optional[Union[int, str]] = None):
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            t = now_ts()
            if lounge_id is not None:
                cur.execute("SELECT * FROM lounges WHERE id::text = %s", (str(lounge_id),))
                l = cur.fetchone()
                if not l:
                    raise HTTPException(status_code=404, detail="Lounge not found")
                elapsed = max(0.0, t - (l["updated_at"] or t)) if l["is_playing"] else 0.0
                return {
                    "channel_key": f"lounge:{lounge_id}",
                    "video_id": l["video_id"],
                    "title": l["video_title"],
                    "queue": l["queue"] or [],
                    "is_playing": l["is_playing"],
                    "base_position": l["base_position"] or 0.0,
                    "computed_position": round((l["base_position"] or 0.0) + elapsed, 2),
                    "updated_at": l["updated_at"] or t,
                    "server_time": t,
                }

            cur.execute("SELECT * FROM media_state WHERE channel_key = %s", (channel_key,))
            m = cur.fetchone()
            if not m:
                raise HTTPException(status_code=404, detail="Media channel not found")
            elapsed = max(0.0, t - (m["updated_at"] or t)) if m["is_playing"] else 0.0
            return {
                "channel_key": m["channel_key"],
                "video_id": m["video_id"],
                "title": m["title"],
                "queue": m["queue"] or [],
                "is_playing": m["is_playing"],
                "base_position": m["base_position"] or 0.0,
                "computed_position": round((m["base_position"] or 0.0) + elapsed, 2),
                "updated_at": m["updated_at"] or t,
                "server_time": t,
                "updated_by": m["updated_by"],
            }
    finally:
        release_db_connection(conn)


@app.post("/api/media/sync")
async def sync_media(req: MediaSyncReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    ts = now_ts()
    parsed_vid = extract_youtube_id(req.video_url_or_id or "")
    resolved_title = req.title
    if not parsed_vid and req.video_url_or_id:
        found = await search_youtube_first(req.video_url_or_id)
        if found:
            parsed_vid = found["video_id"]
            resolved_title = resolved_title or found["title"]

    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if req.lounge_id is not None:
                lid_str = str(req.lounge_id)
                cur.execute("SELECT * FROM lounges WHERE id::text = %s", (lid_str,))
                row = cur.fetchone()
                if not row:
                    raise HTTPException(status_code=404, detail="Lounge not found")

                cur_pos = (row["base_position"] or 0.0) + (
                    max(0.0, ts - (row["updated_at"] or ts)) if row["is_playing"] else 0.0
                )
                pos = req.position if req.position is not None else cur_pos
                vid = parsed_vid or row["video_id"]
                title = resolved_title or (f"YouTube Track ({vid})" if parsed_vid else row["video_title"])
                playing = row["is_playing"]
                queue = list(row["queue"] or [])

                if req.action == "play":
                    playing = True
                elif req.action == "pause":
                    playing = False
                elif req.action == "seek":
                    pos = max(0.0, float(req.position or 0.0))
                elif req.action == "queue" and parsed_vid:
                    item = {"video_id": parsed_vid, "title": resolved_title or f"Track ({parsed_vid})", "by": uname}
                    if not vid:
                        vid = parsed_vid
                        title = item["title"]
                        pos = 0.0
                        playing = True
                    else:
                        queue.append(item)
                elif req.action == "skip" and queue:
                    nxt = queue.pop(0)
                    vid = nxt["video_id"]
                    title = nxt["title"]
                    pos = 0.0
                    playing = True

                cur.execute(
                    """
                    UPDATE lounges
                    SET video_id = %s, video_title = %s, queue = %s::jsonb, is_playing = %s, base_position = %s, updated_at = %s
                    WHERE id::text = %s
                    RETURNING *
                    """,
                    (vid, title, json.dumps(queue), playing, pos, ts, lid_str),
                )
                updated_l = dict(cur.fetchone())
                conn.commit()

                payload = {
                    "type": "media_sync",
                    "channel_key": f"lounge:{req.lounge_id}",
                    "lounge_id": req.lounge_id,
                    "video_id": updated_l["video_id"],
                    "title": updated_l["video_title"],
                    "queue": updated_l["queue"],
                    "is_playing": updated_l["is_playing"],
                    "base_position": updated_l["base_position"],
                    "updated_at": updated_l["updated_at"],
                    "updated_by": uname,
                }
                await manager.broadcast(f"lounge:{req.lounge_id}", payload)
                await manager.broadcast("global", payload)
                return payload

            cur.execute("SELECT * FROM media_state WHERE channel_key = %s", (req.channel_key,))
            m = cur.fetchone()
            if not m:
                cur.execute(
                    """
                    INSERT INTO media_state (channel_key, video_id, title, queue, is_playing, base_position, updated_at, updated_by)
                    VALUES (%s, 'jfKfPfyJRdk', 'Lofi Beats', '[]'::jsonb, TRUE, 0.0, %s, %s)
                    RETURNING *
                    """,
                    (req.channel_key, ts, uname),
                )
                m = cur.fetchone()

            cur_pos = (m["base_position"] or 0.0) + (
                max(0.0, ts - (m["updated_at"] or ts)) if m["is_playing"] else 0.0
            )
            pos = req.position if req.position is not None else cur_pos
            vid = parsed_vid or m["video_id"]
            title = resolved_title or (f"YouTube Track ({vid})" if parsed_vid else m["title"])
            playing = m["is_playing"]
            queue = list(m["queue"] or [])

            if req.action == "play":
                playing = True
            elif req.action == "pause":
                playing = False
            elif req.action == "seek":
                pos = max(0.0, float(req.position or 0.0))
            elif req.action == "queue" and parsed_vid:
                queue.append({"video_id": parsed_vid, "title": resolved_title or f"Track ({parsed_vid})", "by": uname})
            elif req.action == "skip" and queue:
                nxt = queue.pop(0)
                vid = nxt["video_id"]
                title = nxt["title"]
                pos = 0.0
                playing = True

            cur.execute(
                """
                UPDATE media_state
                SET video_id = %s, title = %s, queue = %s::jsonb, is_playing = %s, base_position = %s, updated_at = %s, updated_by = %s
                WHERE channel_key = %s
                RETURNING *
                """,
                (vid, title, json.dumps(queue), playing, pos, ts, uname, req.channel_key),
            )
            updated_m = dict(cur.fetchone())
            conn.commit()

            payload = {
                "type": "media_sync",
                "channel_key": req.channel_key,
                "video_id": updated_m["video_id"],
                "title": updated_m["title"],
                "queue": updated_m["queue"],
                "is_playing": updated_m["is_playing"],
                "base_position": updated_m["base_position"],
                "updated_at": updated_m["updated_at"],
                "updated_by": uname,
            }
            await manager.broadcast("global", payload)
            await manager.broadcast("entertainment", payload)
            return payload
    finally:
        release_db_connection(conn)



@app.get("/api/bot/meme")
async def generate_dynamic_meme(topic: str = Query("gaming, anime, and late night coding")):
    """Return a real meme image URL (PNG/JPG) from a free public meme API, with caption."""
    import random, time, urllib.parse
    caption = f"Fresh meme about {topic}"
    image_url = None
    # 1) Prefer live meme from meme-api.com (Reddit memes — free, no key)
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            # random subreddits for variety
            subs = ["memes", "dankmemes", "me_irl", "wholesomememes", "ProgrammerHumor", "animemes", "gaming"]
            sub = random.choice(subs)
            r = await client.get(f"https://meme-api.com/gimme/{sub}")
            if r.status_code == 200:
                data = r.json()
                image_url = data.get("url") or data.get("preview")
                title = data.get("title") or "C9 Meme"
                caption = f"{title} — r/{data.get('subreddit', sub)}"
    except Exception:
        pass

    # 2) Fallback: imgflip popular memes (public get_memes has templates; use random template + text via caption only)
    if not image_url:
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                r = await client.get("https://api.imgflip.com/get_memes")
                if r.status_code == 200:
                    memes = (r.json().get("data") or {}).get("memes") or []
                    if memes:
                        m = random.choice(memes)
                        image_url = m.get("url")
                        caption = f"{m.get('name', 'Meme')} — {topic[:40]}"
        except Exception:
            pass

    # 3) Last resort: generated SVG data-URI so UI never breaks
    if not image_url:
        import random as _r
        nonce = f"{int(time.time())}{_r.randint(100,999)}"
        tops = ["WHEN THE BOSS REFLECTS YOUR ULT", "JUST ONE MORE OVO HUNT", "DEPLOYING ON RENDER", "SYNCED LOUNGE NIGHT"]
        bots = ["AND YOU FORGOT TO GUARD", "MYTHIC AT 3AM", "ZERO ERRORS", "4 HOURS OF LOFI"]
        top_text, bot_text = _r.choice(tops), _r.choice(bots)
        svg = (
            f'<svg xmlns="http://www.w3.org/2000/svg" width="520" height="320" viewBox="0 0 520 320">'
            f'<rect width="520" height="320" rx="18" fill="#1e1b4b"/>'
            f'<text x="260" y="60" text-anchor="middle" fill="#fff" font-family="Impact,Arial" font-size="22" font-weight="900">{top_text}</text>'
            f'<text x="260" y="170" text-anchor="middle" font-size="56">😂</text>'
            f'<text x="260" y="270" text-anchor="middle" fill="#fde047" font-family="Impact,Arial" font-size="20" font-weight="900">{bot_text}</text>'
            f'<text x="500" y="310" text-anchor="end" fill="#94a3b8" font-size="10">C9 #{nonce}</text></svg>'
        )
        image_url = "data:image/svg+xml;utf8," + urllib.parse.quote(svg)
        caption = f"{top_text} — {bot_text}"

    return {"image_url": image_url, "caption": caption, "source": "meme-api" if "i.redd.it" in str(image_url) or "imgur" in str(image_url) else "fallback"}



@app.get("/api/youtube/search")
async def youtube_search(q: str = Query(..., min_length=1)):
    direct_id = extract_youtube_id(q)
    if direct_id:
        return {"items": [{"video_id": direct_id, "title": f"YouTube Video ({direct_id})"}]}

    if YOUTUBE_API_KEY:
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                resp = await client.get(
                    "https://www.googleapis.com/youtube/v3/search",
                    params={
                        "part": "snippet",
                        "q": q,
                        "type": "video",
                        "videoEmbeddable": "true",
                        "maxResults": 6,
                        "key": YOUTUBE_API_KEY,
                    },
                )
                if resp.status_code == 200:
                    data = resp.json()
                    items = []
                    for it in data.get("items", []):
                        vid = it.get("id", {}).get("videoId")
                        title = it.get("snippet", {}).get("title", "YouTube Video")
                        if vid:
                            items.append({"video_id": vid, "title": title})
                    if items:
                        return {"items": items}
        except Exception:
            pass

    curated = [
        {"video_id": "jfKfPfyJRdk", "title": "Lofi Hip Hop Radio - Beats to Chill/Study to"},
        {"video_id": "4xDzrJKXOOY", "title": "Synthwave Radio - Beats to Chill/Game to"},
        {"video_id": "5qap5aO4i9A", "title": "Chill Lofi Beats Mix"},
    ]
    return {"items": curated}


# ---------------------------------------------------------------------------
# Confessions, Stories, Polls, Guild Boss & Arcade
# ---------------------------------------------------------------------------
@app.get("/api/confessions")
def list_confessions():
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM confessions ORDER BY id DESC LIMIT 100")
            confs = [dict(r) for r in cur.fetchall()]
            cur.execute("SELECT * FROM confession_replies ORDER BY id ASC")
            replies = [dict(r) for r in cur.fetchall()]
            reply_map: Dict[int, List[Dict[str, Any]]] = defaultdict(list)
            for rep in replies:
                reply_map[rep["confession_id"]].append(rep)
            for c in confs:
                c["replies"] = reply_map.get(c["id"], [])
            return {"confessions": confs}
    finally:
        release_db_connection(conn)


@app.post("/api/confessions")
async def create_confession(req: ConfessionCreateReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    author_label = "Anonymous" if req.is_anonymous else current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO confessions (author, is_anonymous, content, likes)
                VALUES (%s, %s, %s, 0)
                RETURNING *
                """,
                (author_label, req.is_anonymous, req.content.strip()),
            )
            conf = dict(cur.fetchone())
            conf["replies"] = []
            award_xp_and_coins(conn, current_user["username"], xp_gain=15, coins_gain=10)
            conn.commit()
        await manager.broadcast("global", {"type": "confession_created", "confession": conf})
        return {"confession": conf}
    finally:
        release_db_connection(conn)


@app.post("/api/confessions/{confession_id}/like")
async def like_confession(confession_id: int, current_user: Dict[str, Any] = Depends(get_current_user)):
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "UPDATE confessions SET likes = likes + 1 WHERE id = %s RETURNING id, likes",
                (confession_id,),
            )
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Confession not found")
            conn.commit()
        await manager.broadcast("global", {"type": "confession_like", "id": row["id"], "likes": row["likes"]})
        return dict(row)
    finally:
        release_db_connection(conn)


@app.post("/api/confessions/{confession_id}/reply")
async def reply_confession(confession_id: int, req: ConfessionReplyReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    author_label = "Anonymous" if req.is_anonymous else current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO confession_replies (confession_id, author, content)
                VALUES (%s, %s, %s)
                RETURNING *
                """,
                (confession_id, author_label, req.content.strip()),
            )
            rep = dict(cur.fetchone())
            conn.commit()
        await manager.broadcast("global", {"type": "confession_reply", "reply": rep})
        return {"reply": rep}
    finally:
        release_db_connection(conn)


@app.get("/api/stories")
def list_stories():
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("DELETE FROM stories WHERE expires_at < CURRENT_TIMESTAMP")
            cur.execute("SELECT * FROM stories ORDER BY id DESC LIMIT 40")
            return {"stories": [dict(r) for r in cur.fetchall()]}
    finally:
        release_db_connection(conn)


@app.post("/api/stories")
async def create_story(req: StoryCreateReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    exp = now_utc() + timedelta(hours=24)
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO stories (author, content, mood, expires_at)
                VALUES (%s, %s, %s, %s)
                RETURNING *
                """,
                (current_user["username"], req.content.strip(), req.mood, exp),
            )
            st = dict(cur.fetchone())
            conn.commit()
        await manager.broadcast("global", {"type": "story_created", "story": st})
        return {"story": st}
    finally:
        release_db_connection(conn)


@app.get("/api/polls")
def list_polls():
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM polls ORDER BY id DESC LIMIT 20")
            return {"polls": [dict(r) for r in cur.fetchall()]}
    finally:
        release_db_connection(conn)


@app.post("/api/polls")
async def create_poll(req: PollCreateReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    clean_opts = [o.strip() for o in req.options if o.strip()][:6]
    if len(clean_opts) < 2:
        raise HTTPException(status_code=400, detail="Need at least 2 options")
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "INSERT INTO polls (question, options, votes, created_by) VALUES (%s, %s::jsonb, '{}'::jsonb, %s) RETURNING *",
                (req.question.strip(), json.dumps(clean_opts), current_user["username"]),
            )
            p = dict(cur.fetchone())
            conn.commit()
        await manager.broadcast("global", {"type": "poll_created", "poll": p})
        return {"poll": p}
    finally:
        release_db_connection(conn)


@app.post("/api/polls/{poll_id}/vote")
async def vote_poll(poll_id: int, req: PollVoteReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM polls WHERE id = %s", (poll_id,))
            p = cur.fetchone()
            if not p:
                raise HTTPException(status_code=404, detail="Poll not found")
            opts = p["options"] or []
            if req.option_index < 0 or req.option_index >= len(opts):
                raise HTTPException(status_code=400, detail="Invalid option index")
            votes = dict(p["votes"] or {})
            votes[uname] = req.option_index
            cur.execute(
                "UPDATE polls SET votes = %s::jsonb WHERE id = %s RETURNING *",
                (json.dumps(votes), poll_id),
            )
            updated = dict(cur.fetchone())
            conn.commit()
        await manager.broadcast("global", {"type": "poll_updated", "poll": updated})
        return {"poll": updated}
    finally:
        release_db_connection(conn)


@app.get("/api/boss")
def get_boss():
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM guild_boss WHERE id = 1")
            return {"boss": dict(cur.fetchone())}
    finally:
        release_db_connection(conn)


@app.post("/api/boss/attack")
async def attack_boss(req: BossAttackReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM guild_boss WHERE id = 1")
            b = dict(cur.fetchone())
            hp = b["hp"] - req.damage
            max_hp = b["max_hp"]
            tier = b["tier"]
            defeated = False
            if hp <= 0:
                defeated = True
                tier += 1
                max_hp = int(max_hp * 1.25)
                hp = max_hp
                award_xp_and_coins(conn, uname, xp_gain=75, coins_gain=150)
            else:
                award_xp_and_coins(conn, uname, xp_gain=12, coins_gain=8)

            cur.execute(
                "UPDATE guild_boss SET hp = %s, max_hp = %s, tier = %s, last_attacker = %s WHERE id = 1 RETURNING *",
                (hp, max_hp, tier, uname),
            )
            updated_boss = dict(cur.fetchone())
            conn.commit()

        payload = {
            "type": "boss_update",
            "boss": updated_boss,
            "attacker": uname,
            "damage": req.damage,
            "defeated": defeated,
        }
        await manager.broadcast("global", payload)
        return payload
    finally:
        release_db_connection(conn)


@app.get("/api/arcade/scores")
def get_scores(game: Optional[str] = None):
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if game:
                cur.execute(
                    "SELECT game, username, MAX(score) AS best_score FROM arcade_scores WHERE game = %s GROUP BY game, username ORDER BY best_score DESC LIMIT 15",
                    (game,),
                )
            else:
                cur.execute(
                    "SELECT game, username, MAX(score) AS best_score FROM arcade_scores GROUP BY game, username ORDER BY best_score DESC LIMIT 25"
                )
            return {"scores": [dict(r) for r in cur.fetchall()]}
    finally:
        release_db_connection(conn)


@app.post("/api/arcade/scores")
async def submit_score(req: ScoreSubmitReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO arcade_scores (game, username, score) VALUES (%s, %s, %s)",
                (req.game.strip(), uname, req.score),
            )
            xp_info = award_xp_and_coins(conn, uname, xp_gain=15, coins_gain=10)
            conn.commit()
        await manager.broadcast(
            "global",
            {"type": "arcade_score", "game": req.game, "username": uname, "score": req.score},
        )
        return {"ok": True, "xp_info": xp_info}
    finally:
        release_db_connection(conn)


# ---------------------------------------------------------------------------
# Admin Endpoints
# ---------------------------------------------------------------------------
def verify_admin(x_admin_key: Optional[str] = Header(default=None)):
    if not x_admin_key or x_admin_key != ADMIN_KEY:
        raise HTTPException(status_code=403, detail="Invalid admin key")


@app.get("/api/admin/overview", dependencies=[Depends(verify_admin)])
def admin_overview():
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT id, username, email, xp, level, honor, cowoncy, warnings, created_at FROM users ORDER BY id DESC")
            users = [dict(r) for r in cur.fetchall()]
            cur.execute("SELECT * FROM confessions ORDER BY id DESC LIMIT 100")
            confs = [dict(r) for r in cur.fetchall()]
            return {"users": users, "confessions": confs}
    finally:
        release_db_connection(conn)


@app.delete("/api/admin/confessions/{confession_id}", dependencies=[Depends(verify_admin)])
def admin_delete_confession(confession_id: int):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM confessions WHERE id = %s", (confession_id,))
            conn.commit()
            return {"deleted": confession_id}
    finally:
        release_db_connection(conn)


# ---------------------------------------------------------------------------
# WebSocket Endpoints (/ws/{channel}) — Chat, Sync, Voice & Ema Wishes
# ---------------------------------------------------------------------------
@app.websocket("/ws/{channel}")
async def websocket_endpoint(
    websocket: WebSocket,
    channel: str,
    token: Optional[str] = Query(default=None),
):
    user_info: Dict[str, Any] = {"username": f"Guest_{secrets.token_hex(2)}"}
    if token:
        claims = decode_token(token)
        if claims and claims.get("username"):
            user_info["username"] = claims["username"]

    uname = user_info["username"]
    await manager.connect(channel, websocket, user_info)
    await manager.broadcast(
        channel,
        {
            "type": "presence_join",
            "room": channel,
            "user": uname,
            "timestamp": now_utc().isoformat(),
        },
    )
    await manager.broadcast_presence()

    try:
        while True:
            raw = await websocket.receive_text()
            manager.online_users[uname] = now_ts()
            try:
                data = json.loads(raw)
            except Exception:
                data = {"type": "chat", "content": raw}

            if channel == "ema_wishes" and data.get("action") == "new_wish":
                conn = get_db_connection()
                try:
                    with conn.cursor(cursor_factory=RealDictCursor) as cur:
                        cur.execute(
                            "INSERT INTO ema_wishes (author, content) VALUES (%s, %s) RETURNING id, author, content, created_at",
                            (data.get("author") or uname, data.get("content", "")),
                        )
                        row = dict(cur.fetchone())
                        conn.commit()
                    row["created_at"] = str(row["created_at"])
                    data["wish"] = row
                finally:
                    release_db_connection(conn)
                await manager.broadcast(channel, data)
                continue

            msg_type = data.get("type", "chat")

            if msg_type == "ping":
                await manager.send_personal(websocket, {"type": "pong", "ts": now_ts()})

            elif msg_type == "typing":
                await manager.broadcast(
                    channel,
                    {
                        "type": "typing",
                        "room": channel,
                        "user": uname,
                        "is_typing": bool(data.get("is_typing", True)),
                    },
                )

            elif msg_type == "voice_state":
                in_voice = bool(data.get("in_voice", False))
                muted = bool(data.get("muted", False))
                speaking = bool(data.get("speaking", False))
                if in_voice:
                    manager.voice_participants[channel][uname] = {"muted": muted, "speaking": speaking}
                else:
                    manager.voice_participants[channel].pop(uname, None)

                await manager.broadcast(
                    channel,
                    {
                        "type": "voice_state",
                        "room": channel,
                        "user": uname,
                        "in_voice": in_voice,
                        "muted": muted,
                        "speaking": speaking,
                    },
                )

            elif msg_type == "webrtc_signal":
                await manager.broadcast(
                    channel,
                    {
                        "type": "webrtc_signal",
                        "room": channel,
                        "from": uname,
                        "to": data.get("to"),
                        "signal": data.get("signal"),
                    },
                )

            elif msg_type == "chat":
                content = (data.get("content") or data.get("text") or "").strip()
                if not content:
                    continue
                # Enforce temporary mute in lounge rooms
                muted_map = manager.muted_until.get(channel, {})
                until = muted_map.get(uname)
                if until and until > now_ts():
                    remain = int(until - now_ts())
                    await manager.send_personal(
                        websocket,
                        {
                            "type": "error",
                            "code": "muted",
                            "message": f"You are muted in this room for ~{remain}s more.",
                            "muted_until": until,
                        },
                    )
                    continue
                elif until:
                    muted_map.pop(uname, None)

                conn = get_db_connection()
                try:
                    with conn.cursor(cursor_factory=RealDictCursor) as cur:
                        cur.execute(
                            """
                            INSERT INTO chat_messages (room, sender, is_bot, content)
                            VALUES (%s, %s, FALSE, %s)
                            RETURNING *
                            """,
                            (channel, uname, content),
                        )
                        saved = dict(cur.fetchone())
                        bot_msgs = await process_bot_command(conn, channel, uname, content)
                        conn.commit()

                    # Broadcast to the specific room AND also to global for lobby visibility when room is global
                    await manager.broadcast(channel, {"type": "chat_message", "message": saved, "room": channel})
                    if channel == "global":
                        # Extra presence touch so clients stay in sync
                        await manager.broadcast_presence()
                    for bm in (bot_msgs or []):
                        await manager.broadcast(channel, {"type": "bot_message", "message": bm, "room": channel})
                finally:
                    release_db_connection(conn)

            elif msg_type in ("media_sync", "watch:sync", "lounge:music"):
                # Normalize and re-broadcast so every client in the lounge gets the same video state
                lid = data.get("lounge_id") or data.get("loungeId")
                vid = data.get("video_id") or data.get("videoId") or extract_youtube_id(data.get("url") or "")
                title = data.get("title") or data.get("video_title")
                is_playing = data.get("is_playing")
                if is_playing is None:
                    is_playing = data.get("isPlaying", True)
                base_pos = data.get("base_position")
                if base_pos is None:
                    base_pos = data.get("position") or data.get("basePosition") or 0.0
                ts = data.get("updated_at") or now_ts()

                # Persist when a lounge_id is present
                if lid is not None and vid:
                    conn = get_db_connection()
                    try:
                        with conn.cursor(cursor_factory=RealDictCursor) as cur:
                            cur.execute(
                                """
                                UPDATE lounges
                                SET video_id = %s,
                                    video_title = COALESCE(%s, video_title),
                                    is_playing = %s,
                                    base_position = %s,
                                    updated_at = %s
                                WHERE id::text = %s
                                RETURNING *
                                """,
                                (vid, title, bool(is_playing), float(base_pos or 0), float(ts), str(lid)),
                            )
                            row = cur.fetchone()
                            conn.commit()
                            if row:
                                title = title or row.get("video_title")
                    finally:
                        release_db_connection(conn)

                payload = {
                    "type": "media_sync",
                    "channel_key": data.get("channel_key", channel),
                    "lounge_id": lid,
                    "video_id": vid,
                    "title": title,
                    "is_playing": bool(is_playing),
                    "base_position": float(base_pos or 0),
                    "updated_at": float(ts),
                    "updated_by": uname,
                }
                # Broadcast on the channel the client is connected to AND the lounge room key
                await manager.broadcast(channel, payload)
                if lid is not None:
                    await manager.broadcast(f"lounge:{lid}", payload)
                    await manager.broadcast(f"lounge_{lid}", payload)

    except WebSocketDisconnect:
        await manager.disconnect(channel, websocket)
        await manager.broadcast_presence()
    except Exception:
        await manager.disconnect(channel, websocket)
        await manager.broadcast_presence()


# =========================================================================
# BACKWARD-COMPATIBLE ROUTE ALIASES FOR FRONTEND CALLS
# =========================================================================
@app.get("/health")
def root_health():
    return {"status": "ok", "timestamp": now_utc().isoformat(), "online_users": len(manager.online_users)}


class ProfilePatchReq(BaseModel):
    username: Optional[str] = None
    bio: Optional[str] = None
    affinity: Optional[str] = None
    theme: Optional[str] = None
    equipped_sticker: Optional[str] = None
    decoration: Optional[str] = None
    notes: Optional[str] = None


@app.patch("/api/users/me")
def patch_users_me(req: ProfilePatchReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            updates = []
            params = []
            if req.bio is not None:
                updates.append("bio = %s"); params.append(req.bio[:300])
            if req.affinity is not None:
                updates.append("affinity = %s"); params.append(req.affinity[:64])
            if req.theme is not None:
                updates.append("theme = %s"); params.append(req.theme[:32])
            if req.equipped_sticker is not None:
                updates.append("sticker = %s"); params.append(req.equipped_sticker[:32])
            if req.decoration is not None:
                updates.append("decoration = %s"); params.append(req.decoration[:64])
            if req.notes is not None:
                updates.append("notes = %s"); params.append(req.notes)
            if updates:
                params.append(uname)
                cur.execute(f"UPDATE users SET {', '.join(updates)} WHERE username = %s", tuple(params))
                conn.commit()
            cur.execute(
                "SELECT username, bio, affinity, theme, sticker, decoration, xp, level, honor, cowoncy, notes FROM users WHERE username = %s",
                (uname,),
            )
            row = cur.fetchone()
            return {"ok": True, "user": dict(row) if row else {"username": uname}}
    finally:
        release_db_connection(conn)


class XpAwardReq(BaseModel):
    amount: int = 10


@app.post("/api/users/xp")
def award_users_xp(req: XpAwardReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    gain = max(1, min(250, int(req.amount or 10)))
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                UPDATE users
                SET xp = COALESCE(xp, 0) + %s,
                    level = GREATEST(1, ((COALESCE(xp, 0) + %s) / 100) + 1)
                WHERE username = %s
                RETURNING xp, level
                """,
                (gain, gain, uname),
            )
            updated = cur.fetchone() or {"xp": gain, "level": 1}
            conn.commit()
            return {"ok": True, "xp": updated["xp"], "level": updated["level"]}
    finally:
        release_db_connection(conn)


class HonorAwardReq(BaseModel):
    amount: int = 5
    target_username: Optional[str] = None


@app.post("/api/users/honor")
def award_users_honor(req: HonorAwardReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    target = (req.target_username or current_user["username"]).strip()
    gain = max(1, min(100, int(req.amount or 5)))
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "UPDATE users SET honor = COALESCE(honor, 0) + %s WHERE username = %s RETURNING honor",
                (gain, target),
            )
            row = cur.fetchone()
            conn.commit()
            return {"ok": True, "honor": row["honor"] if row else gain}
    finally:
        release_db_connection(conn)


class FriendAcceptAliasReq(BaseModel):
    requester_uid: Optional[Any] = None
    username: Optional[str] = None


@app.post("/api/friends/accept")
def accept_friend_alias(req: FriendAcceptAliasReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    uname = current_user["username"]
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            requester = req.username
            if not requester and req.requester_uid is not None:
                cur.execute("SELECT username FROM users WHERE id::text = %s OR username = %s", (str(req.requester_uid), str(req.requester_uid)))
                u = cur.fetchone()
                if u:
                    requester = u["username"]
            if not requester:
                raise HTTPException(status_code=400, detail="Missing requester")
            cur.execute(
                "UPDATE friends SET status = 'accepted' WHERE requester = %s AND addressee = %s",
                (requester, uname),
            )
            cur.execute(
                "INSERT INTO friendships (sender, receiver) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                (requester, uname),
            )
            conn.commit()
            return {"ok": True, "friend": requester}
    finally:
        release_db_connection(conn)


class LoungeCreateAliasReq(BaseModel):
    name: str
    passcode: Optional[str] = ""
    host_name: Optional[str] = "Host"
    topic: Optional[str] = "Chill & Listen Together"
    theme: Optional[str] = "sakura"


@app.post("/api/lounges/create")
async def create_lounge_alias(req: LoungeCreateAliasReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    payload = LoungeCreateReq(
        name=req.name,
        topic=req.topic or (f"Passcode: {req.passcode}" if req.passcode else "Chill & Listen Together"),
        theme=req.theme or "sakura",
    )
    return await create_lounge(payload, current_user)


class MessageSendAliasReq(BaseModel):
    target: Optional[str] = "global"
    room: Optional[str] = None
    text: Optional[str] = None
    content: Optional[str] = None
    sender: Optional[str] = "Wanderer"


@app.post("/api/messages")
async def post_messages_alias(req: MessageSendAliasReq, current_user: Dict[str, Any] = Depends(get_current_user)):
    room_name = req.room or req.target or "global"
    body_text = (req.text or req.content or "").strip()
    if not body_text:
        raise HTTPException(status_code=400, detail="Empty message")
    return await post_chat_message(ChatPostReq(room=room_name, content=body_text), current_user)


@app.get("/api/messages/{room}")
def get_messages_alias(room: str, limit: int = 50):
    return get_chat_history(room=room, limit=limit)



class ResetConfirm(BaseModel):
    email: Optional[str] = None
    username: Optional[str] = None
    code: str
    new_password: str


def confirm_password_reset(req: ResetConfirm):
    ident = (req.email or req.username or "").strip()
    if not ident:
        raise HTTPException(status_code=400, detail="Email or username required")
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT id, reset_code FROM users WHERE LOWER(username) = LOWER(%s) OR LOWER(email) = LOWER(%s)",
                (ident, ident),
            )
            user = cur.fetchone()
            if not user:
                raise HTTPException(status_code=404, detail="User not found")
            if (user.get("reset_code") or "") != req.code.strip():
                raise HTTPException(status_code=400, detail="Invalid reset code")
            cur.execute(
                "UPDATE users SET password_hash = %s, reset_code = NULL WHERE id = %s",
                (hash_password(req.new_password), user["id"]),
            )
            conn.commit()
            return {"password_reset": True}
    finally:
        release_db_connection(conn)


class ResetConfirmReq(BaseModel):
    email: Optional[str] = None
    username: Optional[str] = None
    token: str
    new_password: str


@app.post("/api/auth/reset-password/confirm")
def reset_password_confirm_alias(req: ResetConfirmReq):
    return confirm_password_reset(ResetConfirm(email=req.email, username=req.username, code=req.token, new_password=req.new_password))
