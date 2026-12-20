#!/usr/bin/env python3
"""
LAS VEGAS REAL-TIME COMMUTE & TRAFFIC ALERT BOT (V7)
- TomTom Orbis Maps V2 Incidents (present + future), Reverse Geocode v2 & Geocode v2
- Dual TomTom Orbis Maps V3 Commute Watchers:
    * Outbound (Home -> Work): Mon-Fri 4:00 PM PT alert (4:30 PM PT baseline)
    * Return   (Work -> Home): Tue-Sat 1:30 AM PT alert (2:00 AM PT baseline)
- Private Discord DM delivery with <@user_id> mention (auto-fallback to channel on DM block)
- Pinned CC-215 / Summerlin Pkwy waypoints (auto-reversed for return leg) + fastest-alt check
- Orbis V2 Vector Flow Tile speed enrichment (prefers mainline over *_link ramps)
- Background discord.py Gateway presence thread (Online + dynamic All Clear status)
- Automatic cleared-condition updates (edit/reply/both) with anti-flap miss threshold
"""

import argparse
import asyncio
import io
import json
import logging
import math
import os
import re
import shutil
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from dotenv import load_dotenv
from PIL import Image, ImageDraw

try:
    from azure.storage.blob import BlobServiceClient
    AZURE_AVAILABLE = True
except ImportError:
    AZURE_AVAILABLE = False

try:
    import mapbox_vector_tile
    MVT_AVAILABLE = True
except ImportError:
    MVT_AVAILABLE = False

try:
    import discord
    DISCORD_PY_AVAILABLE = True
except ImportError:
    DISCORD_PY_AVAILABLE = False

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TOMTOM_API_KEY = os.getenv("TOMTOM_API", "").strip()
DISCORD_TOKEN = os.getenv("DISCORD_TOKEN", "").strip()
CHANNEL_ID = os.getenv("CHANNEL_ID", "").strip()
SERVER_ID = os.getenv("SERVER_ID", "").strip()

MENTION_USER_ID = os.getenv("MENTION_USER_ID", "1105681243867193444").strip()
COMMUTE_DELIVERY = os.getenv("COMMUTE_DELIVERY", "dm").strip().lower()  # "dm" or "channel"
BOT_STATUS_TEXT = os.getenv("BOT_STATUS_TEXT", "Las Vegas Traffic").strip()

CLEAR_ALERT_MODE = os.getenv("CLEAR_ALERT_MODE", "edit").strip().lower()
if CLEAR_ALERT_MODE not in {"edit", "reply", "both", "none"}:
    CLEAR_ALERT_MODE = "edit"
CLEAR_MISS_THRESHOLD = max(1, int(os.getenv("CLEAR_MISS_THRESHOLD", "2")))

AZURE_CONN_STR = os.getenv("AZURE_STORAGE_CONNECTION_STRING", "").strip()
AZURE_CONTAINER = os.getenv("AZURE_ALERTS_CONTAINER", "traffic-alerts-state").strip()
AZURE_BLOB_NAME = os.getenv("AZURE_ALERTS_BLOB", "alerts.db").strip()

DATA_DIR = Path(os.getenv("ALERTS_DATA_DIR", str(BASE_DIR / "data")))
DB_PATH = DATA_DIR / "alerts.db"

LV_BBOX = os.getenv("LV_BBOX", "-115.38,35.95,-114.95,36.35")
PRIORITY_ZIPS = {
    "89129", "89113", "89108", "89109",
    "89148", "89117", "89147", "89146", "89128",
}

# Outbound (Home -> Work)
COMMUTE_ORIGIN_ADDRESS = os.getenv("COMMUTE_ORIGIN_ADDRESS", "3800 Dalecrest Dr, Las Vegas, NV 89129").strip()
COMMUTE_DEST_ADDRESS = os.getenv("COMMUTE_DEST_ADDRESS", "6330 W Sunset Rd, Las Vegas, NV 89118").strip()
COMMUTE_ALERT_TIME_PT = os.getenv("COMMUTE_ALERT_TIME_PT", "16:00").strip()
COMMUTE_DEPART_TIME_PT = os.getenv("COMMUTE_DEPART_TIME_PT", "16:30").strip()
COMMUTE_DAYS = {
    int(d.strip())
    for d in os.getenv("COMMUTE_DAYS", "0,1,2,3,4").split(",")
    if d.strip().isdigit()
}
COMMUTE_WINDOW_END_HOUR = 18

# Return (Work -> Home) -- Tue-Sat early morning after Mon-Fri shifts
RETURN_ALERT_TIME_PT = os.getenv("RETURN_ALERT_TIME_PT", "01:30").strip()
RETURN_DEPART_TIME_PT = os.getenv("RETURN_DEPART_TIME_PT", "02:00").strip()
RETURN_DAYS = {
    int(d.strip())
    for d in os.getenv("RETURN_DAYS", "1,2,3,4,5").split(",")
    if d.strip().isdigit()
}
RETURN_WINDOW_END_HOUR = 4

# Pinned corridor waypoints in Google Maps "lat,lon;lat,lon" order (reversed automatically on return)
DEFAULT_WAYPOINTS_LATLON = "36.193015,-115.332157;36.161972,-115.337432;36.066462,-115.247754"
COMMUTE_WAYPOINTS_LATLON = os.getenv("COMMUTE_WAYPOINTS_LATLON", DEFAULT_WAYPOINTS_LATLON).strip()
COMMUTE_CORRIDOR_MILES = 0.25

ICON_CATEGORIES = "jam,accident,laneClosed,roadClosed,dangerousConditions,flooding,brokenDownVehicle"
FUTURE_ICON_CATEGORIES = "roadWorks,roadClosed,laneClosed"

ORBIS_INCIDENTS_URL = "https://api.tomtom.com/maps/orbis/traffic/incidents/details"
ORBIS_ATTRIBUTES = (
    "incidents("
    "type,geometry(type,coordinates),"
    "properties(id,iconCategory,magnitudeOfDelay,startTime,endTime,from,to,"
    "lengthInMeters,delayInSeconds,roadNumbers,timeValidity,"
    "probabilityOfOccurrence,numberOfReports,lastReportTime,"
    "events(code,description,iconCategory))"
    ")"
)
ORBIS_GEOCODE_V2_URL = "https://api.tomtom.com/maps/orbis/places/geocode"
ORBIS_REVGEO_V2_URL = "https://api.tomtom.com/maps/orbis/places/reverseGeocode"
ORBIS_REVGEO_V1_URL = "https://api.tomtom.com/maps/orbis/places/reverseGeocode/{lat},{lon}.json"
ORBIS_ROUTE_V3_URL = "https://api.tomtom.com/maps/orbis/routing/routes/calculate"

ORBIS_BASE_TILE_URL = "https://api.tomtom.com/maps/orbis/display/raster/tile/{z}/{x}/{y}"
ORBIS_FLOW_TILE_URL = "https://api.tomtom.com/maps/orbis/traffic/flow/raster/tile/{z}/{x}/{y}"
ORBIS_INC_TILE_URL = "https://api.tomtom.com/maps/orbis/traffic/incidents/raster/tile/{z}/{x}/{y}"
ORBIS_FLOW_VECTOR_URL = "https://api.tomtom.com/maps/orbis/traffic/flow/vector/tile/{z}/{x}/{y}"

MINIMAP_ZOOM = 14
MINIMAP_TILE_SIZE = 256
MINIMAP_CROP_W = 512
MINIMAP_CROP_H = 340

COMMUTE_MAP_W = 640
COMMUTE_MAP_H = 420

DISCORD_API_BASE = "https://discord.com/api/v10"
DISCORD_USER_AGENT = "DiscordBot (https://github.com/configurenv/lv-traffic-alerts, 7.0)"

VEGAS_TZ = ZoneInfo("America/Los_Angeles")
PEAK_START_HOUR = 6
PEAK_END_HOUR = 22
PEAK_INTERVAL_SEC = 120
OFFPEAK_INTERVAL_SEC = 300
DIGEST_HOUR_PT = int(os.getenv("DIGEST_HOUR_PT", "7"))

ESCALATION_DELAY_JUMP_SEC = 600
RETENTION_HOURS = 72
LONG_TERM_CLOSURE_HOURS = 48
REVGEO_MIN_INTERVAL_SEC = 0.25
KMH_TO_MPH = 0.621371

_last_revgeo_ts = 0.0

# Gateway presence thread state (guarded by _presence_lock)
_presence_lock = threading.Lock()
_discord_client = None
_discord_loop: asyncio.AbstractEventLoop | None = None
_desired_presence_text: str = BOT_STATUS_TEXT
_last_presence_text: str | None = None

SEVERITY_RANK = {
    "unknown": 0,
    "minor": 1,
    "moderate": 2,
    "major": 3,
    "undefined": 4,
}

SEVERITY_DISPLAY = {
    "minor": "MINOR",
    "moderate": "MODERATE",
    "major": "MAJOR",
    "undefined": "FULL CLOSURE",
    "unknown": "ACTIVE",
}

CATEGORY_META = {
    "roadClosed":          ("ROAD CLOSED", 0xAD0000),
    "accident":            ("CRASH / ACCIDENT", 0xE22503),
    "jam":                 ("TRAFFIC JAM", 0xFB2D09),
    "laneClosed":          ("LANE CLOSED", 0xFF8C00),
    "roadWorks":           ("ROADWORKS", 0xD69E2E),
    "flooding":            ("FLOODING", 0x1E90FF),
    "dangerousConditions": ("ROAD HAZARD", 0xFFC105),
    "brokenDownVehicle":   ("STALLED VEHICLE", 0xDB9200),
}

ABBREV_RULES = [
    (r"\bBoulevard\b", "Blvd"),
    (r"\bParkway\b", "Pkwy"),
    (r"\bExpressway\b", "Expy"),
    (r"\bAvenue\b", "Ave"),
    (r"\bStreet\b", "St"),
    (r"\bDrive\b", "Dr"),
    (r"\bRoad\b", "Rd"),
    (r"\bLane\b", "Ln"),
    (r"\bPlace\b", "Pl"),
    (r"\bNorth\b", "N"),
    (r"\bSouth\b", "S"),
    (r"\bEast\b", "E"),
    (r"\bWest\b", "W"),
]

LANE_KEYWORD_PATTERNS = [
    (re.compile(r"\b(left|inner)\s+lane", re.I), "Left lane(s)"),
    (re.compile(r"\b(right|outer)\s+lane", re.I), "Right lane(s)"),
    (re.compile(r"\b(center|centre|middle)\s+lane", re.I), "Center lane(s)"),
    (re.compile(r"\b(shoulder|hard shoulder)\b", re.I), "Shoulder"),
    (re.compile(r"\b(hov|carpool)\b", re.I), "HOV / Carpool lane"),
    (re.compile(r"\b(on[- ]?ramp|off[- ]?ramp|exit ramp|ramp)\b", re.I), "Ramp"),
    (re.compile(r"\ball lanes\b", re.I), "All lanes"),
]

MAINLINE_CATS = {"motorway", "trunk", "primary", "secondary"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logging.getLogger("azure").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)
log = logging.getLogger("lv-traffic-alerts")


# ---------------------------------------------------------------------------
# Discord Gateway Presence Thread (Online Status + Dynamic Clear Updates)
# ---------------------------------------------------------------------------
def _format_presence_text(active_count: int) -> str:
    if active_count <= 0:
        return f"{BOT_STATUS_TEXT} | All Clear"
    if active_count == 1:
        return f"{BOT_STATUS_TEXT} | 1 Active Alert"
    return f"{BOT_STATUS_TEXT} | {active_count} Active Alerts"


def update_presence_status(active_count: int) -> None:
    """Thread-safely updates the Discord bot Watching status when alert counts change."""
    global _desired_presence_text, _last_presence_text
    status_text = _format_presence_text(active_count)

    with _presence_lock:
        _desired_presence_text = status_text
        client = _discord_client
        loop = _discord_loop
        if client is None or loop is None or not client.is_ready():
            return
        if status_text == _last_presence_text:
            return
        _last_presence_text = status_text

    async def _apply() -> None:
        try:
            activity = discord.Activity(type=discord.ActivityType.watching, name=status_text)
            await client.change_presence(status=discord.Status.online, activity=activity)
            log.info("Updated Discord presence -> Watching %s", status_text)
        except Exception as exc:
            log.debug("Failed to update Discord presence: %s", exc)

    try:
        asyncio.run_coroutine_threadsafe(_apply(), loop)
    except Exception as exc:
        log.debug("Presence update dispatch skipped: %s", exc)


def start_presence_thread() -> None:
    """Connects to the Discord Gateway in a daemon thread so the bot shows Online."""
    if not DISCORD_PY_AVAILABLE:
        log.warning("discord.py not installed; bot will post via REST and appear Offline.")
        return

    def _run() -> None:
        async def _connect() -> None:
            global _discord_client, _discord_loop, _last_presence_text
            # Intents.none() avoids needing any privileged intents in the Developer Portal
            intents = discord.Intents.none()
            with _presence_lock:
                initial_text = _desired_presence_text
            activity = discord.Activity(
                type=discord.ActivityType.watching,
                name=initial_text,
            )
            client = discord.Client(
                intents=intents,
                status=discord.Status.online,
                activity=activity,
            )

            @client.event
            async def on_ready() -> None:
                global _discord_client, _discord_loop, _last_presence_text
                with _presence_lock:
                    _discord_client = client
                    _discord_loop = asyncio.get_running_loop()
                    target_text = _desired_presence_text
                    _last_presence_text = target_text
                try:
                    if target_text != initial_text:
                        await client.change_presence(
                            status=discord.Status.online,
                            activity=discord.Activity(type=discord.ActivityType.watching, name=target_text),
                        )
                except Exception as exc:
                    log.debug("Initial presence sync skipped: %s", exc)
                log.info("Discord Gateway online as %s (Watching %s)", client.user, target_text)

            try:
                async with client:
                    await client.start(DISCORD_TOKEN)
            finally:
                with _presence_lock:
                    _discord_client = None
                    _discord_loop = None
                    _last_presence_text = None

        try:
            asyncio.run(_connect())
        except Exception as exc:
            log.warning("Discord Gateway presence stopped (REST alerts unaffected): %s", exc)

    thread = threading.Thread(target=_run, name="discord-presence", daemon=True)
    thread.start()


# ---------------------------------------------------------------------------
# Azure Blob Persistence
# ---------------------------------------------------------------------------
def _get_blob_client():
    if not AZURE_CONN_STR or not AZURE_AVAILABLE:
        return None
    svc = BlobServiceClient.from_connection_string(AZURE_CONN_STR)
    container = svc.get_container_client(AZURE_CONTAINER)
    if not container.exists():
        container.create_container()
    return container.get_blob_client(AZURE_BLOB_NAME)


def sync_db_from_azure() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    blob = _get_blob_client()
    if blob is None:
        log.info("Azure Blob sync disabled; using local SQLite: %s", DB_PATH)
        return
    try:
        if blob.exists():
            tmp = DB_PATH.with_suffix(".db.download")
            with open(tmp, "wb") as fh:
                fh.write(blob.download_blob().readall())
            shutil.move(str(tmp), str(DB_PATH))
            log.info("Synced %s from Azure Blob (%s/%s)", DB_PATH.name, AZURE_CONTAINER, AZURE_BLOB_NAME)
        else:
            log.info("No remote %s in Azure Blob yet; initializing fresh SQLite.", AZURE_BLOB_NAME)
    except Exception as exc:
        log.warning("Azure Blob download failed (using local DB): %s", exc)


def sync_db_to_azure(conn: sqlite3.Connection) -> None:
    blob = _get_blob_client()
    if blob is None:
        return
    snapshot = DB_PATH.with_suffix(".db.snap")
    try:
        if snapshot.exists():
            snapshot.unlink()
        conn.execute(f"VACUUM INTO '{snapshot.as_posix()}'")
        with open(snapshot, "rb") as fh:
            blob.upload_blob(fh, overwrite=True)
        log.info("Uploaded SQLite snapshot to Azure Blob (%s/%s)", AZURE_CONTAINER, AZURE_BLOB_NAME)
    except Exception as exc:
        log.warning("Azure Blob upload failed: %s", exc)
    finally:
        if snapshot.exists():
            snapshot.unlink()


# ---------------------------------------------------------------------------
# SQLite State Store, Geocode Cache & Metadata
# ---------------------------------------------------------------------------
def init_db() -> sqlite3.Connection:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH))
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS seen_incidents (
            incident_id   TEXT PRIMARY KEY,
            icon_category TEXT NOT NULL,
            magnitude     TEXT NOT NULL,
            delay_sec     INTEGER NOT NULL DEFAULT 0,
            zip_code      TEXT,
            road_label    TEXT,
            first_seen    TEXT NOT NULL,
            last_seen     TEXT NOT NULL,
            post_count    INTEGER NOT NULL DEFAULT 1,
            channel_id    TEXT,
            message_id    TEXT,
            corridor      TEXT,
            area_zip      TEXT,
            miss_count    INTEGER NOT NULL DEFAULT 0,
            is_cleared    INTEGER NOT NULL DEFAULT 0,
            cleared_at    TEXT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS geo_cache (
            grid_key      TEXT PRIMARY KEY,
            zip_code      TEXT,
            area_name     TEXT,
            street_name   TEXT,
            municipality  TEXT,
            cached_at     TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bot_meta (
            key   TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
        """
    )
    gc_cols = {row[1] for row in conn.execute("PRAGMA table_info(geo_cache)").fetchall()}
    if "street_name" not in gc_cols:
        conn.execute("ALTER TABLE geo_cache ADD COLUMN street_name TEXT")
    if "municipality" not in gc_cols:
        conn.execute("ALTER TABLE geo_cache ADD COLUMN municipality TEXT")

    si_cols = {row[1] for row in conn.execute("PRAGMA table_info(seen_incidents)").fetchall()}
    for col_name, col_def in (
        ("channel_id", "TEXT"),
        ("message_id", "TEXT"),
        ("corridor", "TEXT"),
        ("area_zip", "TEXT"),
        ("miss_count", "INTEGER NOT NULL DEFAULT 0"),
        ("is_cleared", "INTEGER NOT NULL DEFAULT 0"),
        ("cleared_at", "TEXT"),
    ):
        if col_name not in si_cols:
            conn.execute(f"ALTER TABLE seen_incidents ADD COLUMN {col_name} {col_def}")

    conn.execute("DELETE FROM geo_cache WHERE zip_code IS NULL OR zip_code = '' OR zip_code = 'Unknown'")
    conn.commit()
    return conn


def get_meta(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("SELECT value FROM bot_meta WHERE key = ?", (key,)).fetchone()
    return row[0] if row else None


def set_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute("INSERT OR REPLACE INTO bot_meta (key, value) VALUES (?, ?)", (key, value))
    conn.commit()


def prune_old_incidents(conn: sqlite3.Connection) -> int:
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=RETENTION_HOURS)).isoformat()
    cur = conn.execute("DELETE FROM seen_incidents WHERE last_seen < ?", (cutoff,))
    conn.commit()
    return cur.rowcount


# ---------------------------------------------------------------------------
# Geometry, Direction & Text Helpers
# ---------------------------------------------------------------------------
def parse_hhmm(raw: str, fallback: tuple[int, int]) -> tuple[int, int]:
    m = re.fullmatch(r"(\d{1,2}):(\d{2})", raw.strip())
    if not m:
        return fallback
    hh, mm = int(m.group(1)), int(m.group(2))
    if 0 <= hh <= 23 and 0 <= mm <= 59:
        return hh, mm
    return fallback


def parse_waypoints_latlon(raw: str) -> list[list[float]]:
    """Parses 'lat,lon;lat,lon' into TomTom Orbis [lon, lat] pairs."""
    pts: list[list[float]] = []
    if not raw:
        return pts
    for chunk in raw.split(";"):
        chunk = chunk.strip()
        if not chunk or "," not in chunk:
            continue
        parts = [p.strip() for p in chunk.split(",")]
        if len(parts) != 2:
            continue
        try:
            lat, lon = float(parts[0]), float(parts[1])
            pts.append([lon, lat])
        except ValueError:
            log.warning("Skipping invalid waypoint '%s'", chunk)
    return pts


def abbreviate_road(text: str) -> str:
    if not text:
        return ""
    out = text.strip()
    for pat, repl in ABBREV_RULES:
        out = re.sub(pat, repl, out)
    parts = [p.strip() for p in out.split("/") if p.strip()]
    deduped: list[str] = []
    seen_norm: set[str] = set()
    for p in parts:
        norm = " ".join(sorted(p.lower().split()))
        if norm not in seen_norm:
            seen_norm.add(norm)
            deduped.append(p)
    return " / ".join(deduped)


def clean_truncate(text: str, max_len: int = 72) -> str:
    if len(text) <= max_len:
        return text
    cut = text[: max_len - 3].rsplit(" ", 1)[0].rstrip(" /,-")
    if not cut:
        cut = text[: max_len - 3].rstrip(" /,-")
    return cut + "..."


def extract_anchor_lat_lon(geometry: dict) -> tuple[float, float] | None:
    gtype = geometry.get("type", "")
    coords = geometry.get("coordinates") or []
    if not coords:
        return None
    if gtype == "Point" and len(coords) >= 2:
        return float(coords[1]), float(coords[0])
    if gtype == "LineString" and isinstance(coords[0], list) and len(coords[0]) >= 2:
        mid = coords[len(coords) // 2]
        return float(mid[1]), float(mid[0])
    return None


def _extract_route_coords(route: dict) -> list[list[float]]:
    """Extracts [lon, lat] coordinates across known TomTom Orbis Routing v3 response shapes."""
    def _coerce_line(obj) -> list[list[float]]:
        if isinstance(obj, dict):
            gtype = obj.get("type", "")
            coords = obj.get("coordinates")
            if gtype == "LineString" and isinstance(coords, list):
                return [[float(c[0]), float(c[1])] for c in coords if isinstance(c, (list, tuple)) and len(c) >= 2]
            if gtype == "MultiLineString" and isinstance(coords, list):
                flat: list[list[float]] = []
                for seg in coords:
                    if isinstance(seg, list):
                        for c in seg:
                            if isinstance(c, (list, tuple)) and len(c) >= 2:
                                flat.append([float(c[0]), float(c[1])])
                return flat
            if isinstance(coords, list) and coords and isinstance(coords[0], (list, tuple)):
                return [[float(c[0]), float(c[1])] for c in coords if len(c) >= 2]
        elif isinstance(obj, list) and obj:
            if isinstance(obj[0], (list, tuple)) and len(obj[0]) >= 2:
                return [[float(c[0]), float(c[1])] for c in obj if len(c) >= 2]
            if isinstance(obj[0], dict) and "longitude" in obj[0] and "latitude" in obj[0]:
                return [[float(c["longitude"]), float(c["latitude"])] for c in obj]
        return []

    for field in ("path", "geometry"):
        if field in route:
            pts = _coerce_line(route.get(field))
            if len(pts) >= 2:
                return pts

    leg_pts: list[list[float]] = []
    for leg in route.get("legs") or []:
        if not isinstance(leg, dict):
            continue
        for field in ("path", "geometry", "points"):
            pts = _coerce_line(leg.get(field))
            if pts:
                leg_pts.extend(pts)
                break
    return leg_pts


def compute_travel_direction(geometry: dict) -> str:
    if geometry.get("type") != "LineString":
        return "Local"
    coords = geometry.get("coordinates") or []
    if len(coords) < 2:
        return "Local"
    lon1, lat1 = float(coords[0][0]), float(coords[0][1])
    lon2, lat2 = float(coords[-1][0]), float(coords[-1][1])
    if abs(lat2 - lat1) < 1e-6 and abs(lon2 - lon1) < 1e-6:
        return "Local"
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dlon = math.radians(lon2 - lon1)
    y = math.sin(dlon) * math.cos(phi2)
    x = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(dlon)
    bearing = (math.degrees(math.atan2(y, x)) + 360.0) % 360.0
    dirs = ["NB", "NE", "EB", "SE", "SB", "SW", "WB", "NW"]
    return dirs[int((bearing + 22.5) // 45.0) % 8]


def _point_to_segment_miles(lat: float, lon: float, a_lon: float, a_lat: float, b_lon: float, b_lat: float) -> float:
    cos_lat = math.cos(math.radians(lat))
    kx, ky = 69.172 * cos_lat, 68.972
    px, py = lon * kx, lat * ky
    ax, ay = a_lon * kx, a_lat * ky
    bx, by = b_lon * kx, b_lat * ky
    dx, dy = bx - ax, by - ay
    seg_sq = dx * dx + dy * dy
    if seg_sq < 1e-12:
        return math.hypot(px - ax, py - ay)
    t = max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / seg_sq))
    return math.hypot(px - (ax + t * dx), py - (ay + t * dy))


def incident_near_route(geometry: dict, route_coords: list[list[float]], max_miles: float = COMMUTE_CORRIDOR_MILES) -> bool:
    anchor = extract_anchor_lat_lon(geometry)
    if anchor is None or len(route_coords) < 2:
        return False
    lat, lon = anchor
    step = max(1, len(route_coords) // 180)
    pts = route_coords[::step]
    if pts[-1] != route_coords[-1]:
        pts.append(route_coords[-1])
    for i in range(len(pts) - 1):
        a_lon, a_lat = float(pts[i][0]), float(pts[i][1])
        b_lon, b_lat = float(pts[i + 1][0]), float(pts[i + 1][1])
        if abs(a_lat - lat) > 0.04 and abs(b_lat - lat) > 0.04:
            continue
        if abs(a_lon - lon) > 0.05 and abs(b_lon - lon) > 0.05:
            continue
        if _point_to_segment_miles(lat, lon, a_lon, a_lat, b_lon, b_lat) <= max_miles:
            return True
    return False


def merge_bidirectional_incidents(incidents: list[dict]) -> list[dict]:
    grouped: dict[tuple, dict] = {}
    passthrough: list[dict] = []

    for inc in incidents:
        props = inc.get("properties") or {}
        geom = inc.get("geometry") or {}
        coords = geom.get("coordinates") or []
        if geom.get("type") != "LineString" or len(coords) < 2:
            inc["_both_directions"] = False
            inc["_merged_ids"] = [props.get("id")] if props.get("id") else []
            passthrough.append(inc)
            continue

        p_start = (round(float(coords[0][0]), 3), round(float(coords[0][1]), 3))
        p_end = (round(float(coords[-1][0]), 3), round(float(coords[-1][1]), 3))
        endpoints = tuple(sorted([p_start, p_end]))
        key = (props.get("iconCategory", ""), endpoints)

        if key not in grouped:
            inc["_both_directions"] = False
            inc["_merged_ids"] = [props.get("id")] if props.get("id") else []
            grouped[key] = inc
        else:
            existing = grouped[key]
            existing["_both_directions"] = True
            if props.get("id"):
                existing["_merged_ids"].append(props["id"])
            e_props = existing.get("properties") or {}
            if SEVERITY_RANK.get(props.get("magnitudeOfDelay", ""), 0) > SEVERITY_RANK.get(e_props.get("magnitudeOfDelay", ""), 0):
                e_props["magnitudeOfDelay"] = props.get("magnitudeOfDelay")
            if int(props.get("delayInSeconds") or 0) > int(e_props.get("delayInSeconds") or 0):
                e_props["delayInSeconds"] = props.get("delayInSeconds")
            if not e_props.get("endTime") and props.get("endTime"):
                e_props["endTime"] = props.get("endTime")

    return list(grouped.values()) + passthrough


def extract_lane_hint(events: list[dict]) -> str | None:
    joined = " | ".join(str(e.get("description", "")) for e in events if e.get("description"))
    hits: list[str] = []
    for pat, label in LANE_KEYWORD_PATTERNS:
        if pat.search(joined) and label not in hits:
            hits.append(label)
    return ", ".join(hits) if hits else None


# ---------------------------------------------------------------------------
# TomTom Orbis V2/V3 APIs
# ---------------------------------------------------------------------------
def _throttle_revgeo() -> None:
    global _last_revgeo_ts
    elapsed = time.monotonic() - _last_revgeo_ts
    if elapsed < REVGEO_MIN_INTERVAL_SEC:
        time.sleep(REVGEO_MIN_INTERVAL_SEC - elapsed)
    _last_revgeo_ts = time.monotonic()


def fetch_tomtom_incidents(
    session: requests.Session,
    time_validity: str = "present",
    icon_categories: str = ICON_CATEGORIES,
) -> list[dict]:
    headers = {
        "TomTom-Api-Key": TOMTOM_API_KEY,
        "TomTom-Api-Version": "2",
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
        "Accept-Language": "en-US",
        "Attributes": ORBIS_ATTRIBUTES,
    }
    params = {
        "apiVersion": "2",
        "bbox": LV_BBOX,
        "timeValidity": time_validity,
        "iconCategories": icon_categories,
    }
    resp = session.get(ORBIS_INCIDENTS_URL, headers=headers, params=params, timeout=20)
    if resp.status_code == 204:
        return []
    resp.raise_for_status()
    return resp.json().get("incidents", [])


def geocode_address_cached(
    session: requests.Session,
    conn: sqlite3.Connection,
    cache_key: str,
    address: str,
) -> tuple[list[float] | None, bool]:
    meta_k = f"geocode:{cache_key}:{address.lower().strip()}"
    saved = get_meta(conn, meta_k)
    if saved:
        try:
            coords = json.loads(saved)
            if isinstance(coords, list) and len(coords) == 2:
                return [float(coords[0]), float(coords[1])], False
        except Exception:
            pass

    _throttle_revgeo()
    try:
        resp = session.get(
            ORBIS_GEOCODE_V2_URL,
            headers={
                "TomTom-Api-Key": TOMTOM_API_KEY,
                "TomTom-Api-Version": "2",
                "Attributes": "results",
                "Accept": "application/json",
            },
            params={"query": address, "countryCodesIso2": "US", "maxResults": 1, "bbox": LV_BBOX},
            timeout=15,
        )
        if resp.status_code == 200:
            results = resp.json().get("results") or []
            if results:
                coords = (results[0].get("position") or {}).get("coordinates")
                if isinstance(coords, list) and len(coords) >= 2:
                    lonlat = [float(coords[0]), float(coords[1])]
                    set_meta(conn, meta_k, json.dumps(lonlat))
                    log.info("Geocoded %s (%s) -> lon=%.5f, lat=%.5f", cache_key, address, lonlat[0], lonlat[1])
                    return lonlat, True
        else:
            log.warning("Orbis V2 Geocode HTTP %s for '%s': %s", resp.status_code, address, resp.text[:180])
    except Exception as exc:
        log.warning("Orbis V2 Geocode error for '%s': %s", address, exc)
    return None, False


def _parse_address_dict(addr: dict) -> tuple[str, str, str, str]:
    raw_zip = str(addr.get("postalCode") or addr.get("extendedPostalCode") or "").strip()
    zip_code = raw_zip[:5] if len(raw_zip) >= 5 else "Unknown"
    municipality = str(addr.get("municipality") or "Las Vegas").strip()
    neighborhood = str(
        addr.get("neighborhood")
        or addr.get("municipalitySubdivision")
        or municipality
    ).strip()
    street = str(addr.get("street") or addr.get("streetName") or "").strip()
    return zip_code, neighborhood, street, municipality


def resolve_geo_cached(
    session: requests.Session,
    conn: sqlite3.Connection,
    lat: float,
    lon: float,
) -> tuple[dict, bool]:
    grid_key = f"{lat:.3f},{lon:.3f}"
    row = conn.execute(
        "SELECT zip_code, area_name, street_name, municipality FROM geo_cache WHERE grid_key = ?",
        (grid_key,),
    ).fetchone()
    if row is not None and row[0] and row[0] != "Unknown" and row[2] is not None:
        return {
            "zip": row[0],
            "area": row[1] or "Las Vegas",
            "street": row[2] or "",
            "city": row[3] or "Las Vegas",
        }, False

    zip_code, area_name, street_name, municipality = "Unknown", "Las Vegas", "", "Las Vegas"
    for attempt in range(2):
        _throttle_revgeo()
        try:
            r = session.get(
                ORBIS_REVGEO_V2_URL,
                headers={
                    "TomTom-Api-Key": TOMTOM_API_KEY,
                    "TomTom-Api-Version": "2",
                    "Attributes": "results",
                    "Accept": "application/json",
                },
                params={"position": f"{lon},{lat}", "radiusInMeters": 300},
                timeout=15,
            )
            if r.status_code == 200:
                results = r.json().get("results") or []
                if results:
                    zip_code, area_name, street_name, municipality = _parse_address_dict(
                        results[0].get("address") or {}
                    )
                break
            if r.status_code == 429 and attempt == 0:
                time.sleep(1.2)
                continue
            log.warning("Orbis V2 reverseGeocode HTTP %s: %s", r.status_code, r.text[:160])
            break
        except Exception as exc:
            log.warning("Orbis V2 reverseGeocode error for %s: %s", grid_key, exc)
            break

    if zip_code == "Unknown":
        _throttle_revgeo()
        try:
            r1 = session.get(
                ORBIS_REVGEO_V1_URL.format(lat=lat, lon=lon),
                params={"key": TOMTOM_API_KEY, "apiVersion": "1", "radius": 300},
                timeout=15,
            )
            if r1.status_code == 200:
                addrs = r1.json().get("addresses") or []
                if addrs:
                    zip_code, area_name, street_name, municipality = _parse_address_dict(
                        addrs[0].get("address") or {}
                    )
        except Exception as exc:
            log.warning("Orbis V1 reverseGeocode fallback error: %s", exc)

    geo = {"zip": zip_code, "area": area_name, "street": street_name, "city": municipality}
    if zip_code != "Unknown":
        now_iso = datetime.now(timezone.utc).isoformat()
        conn.execute(
            """
            INSERT OR REPLACE INTO geo_cache (grid_key, zip_code, area_name, street_name, municipality, cached_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (grid_key, zip_code, area_name, street_name, municipality, now_iso),
        )
        conn.commit()
        return geo, True
    return geo, False


def fetch_vector_flow_speed(session: requests.Session, lat: float, lon: float) -> dict | None:
    """Decodes an Orbis V2 Vector Flow Tile at z=14, preferring mainline roads over *_link ramps."""
    if not MVT_AVAILABLE:
        return None
    try:
        z = MINIMAP_ZOOM
        n = 2 ** z
        lat_rad = math.radians(lat)
        x_f = ((lon + 180.0) / 360.0) * n
        y_f = ((1.0 - math.asinh(math.tan(lat_rad)) / math.pi) / 2.0) * n
        tx, ty = int(math.floor(x_f)), int(math.floor(y_f))

        resp = session.get(
            ORBIS_FLOW_VECTOR_URL.format(z=z, x=tx, y=ty),
            headers={
                "TomTom-Api-Key": TOMTOM_API_KEY,
                "TomTom-Api-Version": "2",
                "Accept": "application/vnd.mapbox-vector-tile",
                "Accept-Encoding": "gzip",
                "Attributes": (
                    "tags(road_category,relative_speed,absolute_speed,road_closure,display_class),"
                    "roadCategories(motorway,motorway_link,trunk,trunk_link,primary,primary_link,secondary,secondary_link)"
                ),
            },
            params={"apiVersion": "2"},
            timeout=15,
        )
        if resp.status_code != 200 or not resp.content:
            return None

        decoded = mapbox_vector_tile.decode(
            resp.content,
            default_options={"geojson": True, "y_coord_down": True},
        )
        layer = decoded.get("Traffic flow") or (next(iter(decoded.values()), None) if decoded else None)
        if not layer:
            return None

        extent = float(layer.get("extent", 4096))
        target_x = (x_f - tx) * extent
        target_y = (y_f - ty) * extent

        best_score = 1e9
        best_props = None
        for feat in layer.get("features") or []:
            props = feat.get("properties") or {}
            road_cat = str(props.get("road_category") or "")
            geom = feat.get("geometry") or {}
            gtype = geom.get("type")
            coords = geom.get("coordinates") or []
            lines = [coords] if gtype == "LineString" else (coords if gtype == "MultiLineString" else [])
            min_d = 1e9
            for line in lines:
                for pt in line:
                    if isinstance(pt, (list, tuple)) and len(pt) >= 2:
                        d = math.hypot(float(pt[0]) - target_x, float(pt[1]) - target_y)
                        if d < min_d:
                            min_d = d
            if min_d > 320.0:
                continue
            penalty = 0.0 if road_cat in MAINLINE_CATS else 85.0
            score = min_d + penalty
            if score < best_score:
                best_score = score
                best_props = props

        if not best_props:
            return None
        abs_kmh = best_props.get("absolute_speed")
        rel_spd = best_props.get("relative_speed")
        road_cat = str(best_props.get("road_category") or "")
        return {
            "speed_mph": round(float(abs_kmh) * KMH_TO_MPH, 0) if abs_kmh is not None else None,
            "rel_pct": int(round(float(rel_spd) * 100)) if rel_spd is not None else None,
            "road_cat": road_cat,
            "is_ramp": road_cat.endswith("_link"),
        }
    except Exception as exc:
        log.debug("Vector flow lookup skipped: %s", exc)
        return None


def fetch_orbis_routes_v3(
    session: requests.Session,
    origin_lonlat: list[float],
    dest_lonlat: list[float],
    traffic_mode: str = "live",
    max_alternatives: int = 0,
    departure_iso: str | None = None,
    waypoints_lonlat: list[list[float]] | None = None,
    dump_tag: str | None = None,
) -> list[dict]:
    """Calls TomTom Orbis Routing v3 POST /maps/orbis/routing/routes/calculate."""
    rpl: dict = {
        "origin": {"type": "Point", "coordinates": origin_lonlat},
        "destination": {"type": "Point", "coordinates": dest_lonlat},
    }
    has_wps = bool(waypoints_lonlat)
    if has_wps:
        rpl["waypoints"] = {"type": "MultiPoint", "coordinates": waypoints_lonlat}

    body: dict = {
        "routePlanningLocations": rpl,
        "routeType": "fast",
        "traffic": traffic_mode,
    }
    if max_alternatives > 0 and not has_wps:
        body["maxPathAlternativeRoutes"] = max_alternatives
    if departure_iso:
        body["departureDateTime"] = departure_iso

    headers = {
        "Content-Type": "application/json",
        "TomTom-Api-Key": TOMTOM_API_KEY,
        "TomTom-Api-Version": "3",
        "Accept": "application/json",
        "Attributes": "routes",
    }
    resp = session.post(ORBIS_ROUTE_V3_URL, headers=headers, json=body, timeout=20)

    if resp.status_code == 400 and has_wps and "waypoint" in resp.text.lower():
        log.warning("Orbis v3 MultiPoint waypoints rejected (%s); retrying array-of-Points format.", resp.text[:160])
        body["routePlanningLocations"]["waypoints"] = [
            {"type": "Point", "coordinates": pt} for pt in waypoints_lonlat  # type: ignore[union-attr]
        ]
        resp = session.post(ORBIS_ROUTE_V3_URL, headers=headers, json=body, timeout=20)

    if resp.status_code != 200:
        log.warning("Orbis v3 Routing HTTP %s: %s", resp.status_code, resp.text[:300])
    resp.raise_for_status()
    data = resp.json()

    if dump_tag:
        out_path = BASE_DIR / f"sample_route_{dump_tag}.json"
        out_path.write_text(json.dumps(data, indent=2), encoding="utf-8")
        log.info("Saved raw Orbis v3 route JSON to %s", out_path.name)

    return data.get("routes") or []


# ---------------------------------------------------------------------------
# Mini-Map Renderers
# ---------------------------------------------------------------------------
def _latlon_to_world_px(lat: float, lon: float, zoom: int, tile_size: int) -> tuple[float, float]:
    lat_rad = math.radians(lat)
    n = 2 ** zoom
    wx = ((lon + 180.0) / 360.0) * n * tile_size
    wy = ((1.0 - math.asinh(math.tan(lat_rad)) / math.pi) / 2.0) * n * tile_size
    return wx, wy


def _fetch_composite_tile(
    session: requests.Session,
    z: int,
    tx: int,
    ty: int,
    include_incidents: bool = True,
) -> Image.Image | None:
    headers = {
        "TomTom-Api-Key": TOMTOM_API_KEY,
        "TomTom-Api-Version": "2",
        "Accept": "image/png",
    }
    base_resp = session.get(
        ORBIS_BASE_TILE_URL.format(z=z, x=tx, y=ty),
        headers=headers,
        params={"apiVersion": "2", "style": "street-dark", "tileSize": MINIMAP_TILE_SIZE},
        timeout=15,
    )
    if base_resp.status_code != 200:
        return None
    tile = Image.open(io.BytesIO(base_resp.content)).convert("RGBA")

    overlays = (ORBIS_FLOW_TILE_URL, ORBIS_INC_TILE_URL) if include_incidents else (ORBIS_FLOW_TILE_URL,)
    for overlay_url in overlays:
        ov_resp = session.get(
            overlay_url.format(z=z, x=tx, y=ty),
            headers=headers,
            params={"apiVersion": "2", "style": "dark", "tileSize": MINIMAP_TILE_SIZE},
            timeout=15,
        )
        if ov_resp.status_code == 200 and ov_resp.content:
            ov = Image.open(io.BytesIO(ov_resp.content)).convert("RGBA")
            if ov.size != tile.size:
                ov = ov.resize(tile.size)
            tile = Image.alpha_composite(tile, ov)
    return tile


def render_minimap_png(
    session: requests.Session,
    lat: float,
    lon: float,
    geometry: dict | None = None,
) -> bytes | None:
    try:
        world_x, world_y = _latlon_to_world_px(lat, lon, MINIMAP_ZOOM, MINIMAP_TILE_SIZE)
        left = int(round(world_x - MINIMAP_CROP_W / 2))
        top = int(round(world_y - MINIMAP_CROP_H / 2))
        right, bottom = left + MINIMAP_CROP_W, top + MINIMAP_CROP_H

        canvas = Image.new("RGBA", (MINIMAP_CROP_W, MINIMAP_CROP_H), (24, 28, 34, 255))
        tiles_drawn = 0
        for tx in range(left // MINIMAP_TILE_SIZE, (right - 1) // MINIMAP_TILE_SIZE + 1):
            for ty in range(top // MINIMAP_TILE_SIZE, (bottom - 1) // MINIMAP_TILE_SIZE + 1):
                tile = _fetch_composite_tile(session, MINIMAP_ZOOM, tx, ty)
                if tile is not None:
                    canvas.paste(tile, (tx * MINIMAP_TILE_SIZE - left, ty * MINIMAP_TILE_SIZE - top))
                    tiles_drawn += 1
        if tiles_drawn == 0:
            return None

        draw = ImageDraw.Draw(canvas)
        if geometry and geometry.get("type") == "LineString":
            pts = [
                (px - left, py - top)
                for c in (geometry.get("coordinates") or [])
                if isinstance(c, list) and len(c) >= 2
                for px, py in [_latlon_to_world_px(float(c[1]), float(c[0]), MINIMAP_ZOOM, MINIMAP_TILE_SIZE)]
            ]
            if len(pts) >= 2:
                draw.line(pts, fill=(255, 255, 255, 190), width=6, joint="curve")
                draw.line(pts, fill=(255, 45, 9, 235), width=3, joint="curve")

        cx, cy = MINIMAP_CROP_W // 2, MINIMAP_CROP_H // 2
        draw.ellipse((cx - 22, cy - 22, cx + 22, cy + 22), outline=(255, 255, 255, 235), width=4)
        draw.ellipse((cx - 19, cy - 19, cx + 19, cy + 19), outline=(255, 45, 9, 255), width=3)

        buf = io.BytesIO()
        canvas.convert("RGB").save(buf, format="PNG", optimize=True)
        return buf.getvalue()
    except Exception as exc:
        log.warning("Mini-map render failed: %s", exc)
        return None


def render_commute_map_png(session: requests.Session, primary_route: dict, alt_routes: list[dict]) -> bytes | None:
    p_coords = _extract_route_coords(primary_route)
    if len(p_coords) < 2:
        log.warning("Commute map skipped: no route coordinates found (route keys=%s)", list(primary_route.keys()))
        return None

    try:
        alt_coords_list = [c for c in (_extract_route_coords(rt) for rt in alt_routes) if len(c) >= 2]
        all_coords = list(p_coords)
        for ac in alt_coords_list:
            all_coords.extend(ac)

        lons = [float(c[0]) for c in all_coords]
        lats = [float(c[1]) for c in all_coords]
        min_lon, max_lon = min(lons), max(lons)
        min_lat, max_lat = min(lats), max(lats)
        center_lat, center_lon = (min_lat + max_lat) / 2.0, (min_lon + max_lon) / 2.0

        chosen_z = 10
        for z in (13, 12, 11, 10):
            x0, y0 = _latlon_to_world_px(max_lat, min_lon, z, MINIMAP_TILE_SIZE)
            x1, y1 = _latlon_to_world_px(min_lat, max_lon, z, MINIMAP_TILE_SIZE)
            if abs(x1 - x0) <= COMMUTE_MAP_W - 80 and abs(y1 - y0) <= COMMUTE_MAP_H - 80:
                chosen_z = z
                break

        cx_w, cy_w = _latlon_to_world_px(center_lat, center_lon, chosen_z, MINIMAP_TILE_SIZE)
        left = int(round(cx_w - COMMUTE_MAP_W / 2))
        top = int(round(cy_w - COMMUTE_MAP_H / 2))
        right, bottom = left + COMMUTE_MAP_W, top + COMMUTE_MAP_H

        canvas = Image.new("RGBA", (COMMUTE_MAP_W, COMMUTE_MAP_H), (24, 28, 34, 255))
        tiles_drawn = 0
        for tx in range(left // MINIMAP_TILE_SIZE, (right - 1) // MINIMAP_TILE_SIZE + 1):
            for ty in range(top // MINIMAP_TILE_SIZE, (bottom - 1) // MINIMAP_TILE_SIZE + 1):
                tile = _fetch_composite_tile(session, chosen_z, tx, ty, include_incidents=True)
                if tile is not None:
                    canvas.paste(tile, (tx * MINIMAP_TILE_SIZE - left, ty * MINIMAP_TILE_SIZE - top))
                    tiles_drawn += 1
        if tiles_drawn == 0:
            return None

        draw = ImageDraw.Draw(canvas)

        def _to_px(coords: list[list[float]]) -> list[tuple[float, float]]:
            return [
                (wx - left, wy - top)
                for c in coords
                for wx, wy in [_latlon_to_world_px(float(c[1]), float(c[0]), chosen_z, MINIMAP_TILE_SIZE)]
            ]

        for ac in alt_coords_list:
            draw.line(_to_px(ac), fill=(180, 140, 255, 190), width=4, joint="curve")

        p_pts = _to_px(p_coords)
        draw.line(p_pts, fill=(15, 25, 35, 220), width=7, joint="curve")
        draw.line(p_pts, fill=(0, 212, 255, 255), width=4, joint="curve")

        for sec in (primary_route.get("sections") or {}).get("traffic") or []:
            mag = sec.get("delayMagnitude", "unknown")
            if mag not in {"moderate", "major", "undefined"}:
                continue
            s_idx = max(0, int(sec.get("startPathIndex", 0)))
            e_idx = min(len(p_pts) - 1, int(sec.get("endPathIndex", s_idx)))
            if e_idx > s_idx:
                sec_col = (255, 45, 9, 255) if mag in {"major", "undefined"} else (255, 165, 0, 255)
                draw.line(p_pts[s_idx : e_idx + 1], fill=sec_col, width=5, joint="curve")

        ox, oy = p_pts[0]
        dx, dy = p_pts[-1]
        draw.ellipse((ox - 9, oy - 9, ox + 9, oy + 9), fill=(34, 197, 94, 255), outline=(255, 255, 255, 255), width=2)
        draw.ellipse((dx - 9, dy - 9, dx + 9, dy + 9), fill=(239, 68, 68, 255), outline=(255, 255, 255, 255), width=2)

        buf = io.BytesIO()
        canvas.convert("RGB").save(buf, format="PNG", optimize=True)
        return buf.getvalue()
    except Exception as exc:
        log.warning("Commute map render failed: %s", exc)
        return None


# ---------------------------------------------------------------------------
# Filtering, Corridor Strings & Embeds
# ---------------------------------------------------------------------------
def parse_iso_utc(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        return None


def format_time_pt(ts: str | None, fallback: str = "TBD") -> str:
    dt = parse_iso_utc(ts)
    if dt is None:
        return fallback
    return dt.astimezone(VEGAS_TZ).strftime("%b %d, %I:%M %p PT").replace(" 0", " ")


def format_active_age(start_s: str | None) -> str:
    dt = parse_iso_utc(start_s)
    if dt is None:
        return "Just reported"
    mins = int((datetime.now(timezone.utc) - dt).total_seconds() // 60)
    if mins < 2:
        return "Just started"
    if mins < 60:
        return f"{mins}m ago"
    hours = mins // 60
    if hours < 48:
        return f"{hours}h {mins % 60}m ago"
    return f"{hours // 24}d ago ({dt.astimezone(VEGAS_TZ).strftime('%b %d')})"


def format_duration_between(start_iso: str | None, end_iso: str | None) -> str:
    t0 = parse_iso_utc(start_iso)
    t1 = parse_iso_utc(end_iso) or datetime.now(timezone.utc)
    if t0 is None:
        return "N/A"
    mins = max(1, int((t1 - t0).total_seconds() // 60))
    if mins < 60:
        return f"{mins}m"
    hours, rem = divmod(mins, 60)
    if hours < 48:
        return f"{hours}h {rem}m"
    return f"{hours // 24}d {hours % 24}h"


def is_long_term_closure(props: dict) -> bool:
    t0 = parse_iso_utc(props.get("startTime"))
    t1 = parse_iso_utc(props.get("endTime"))
    now_utc = datetime.now(timezone.utc)
    if t0 and t1 and (t1 - t0) > timedelta(hours=LONG_TERM_CLOSURE_HOURS):
        return True
    if t0 and (now_utc - t0) > timedelta(hours=LONG_TERM_CLOSURE_HOURS):
        return True
    return False


def _dedupe_corridor_pair(clean_from: str, clean_to: str, both_dirs: bool) -> str:
    sep = " <-> " if both_dirs else " -> "
    if not clean_to or clean_to.lower() == clean_from.lower():
        return clean_from

    m_from = re.match(r"^(.*?)\s*\(([^)]+)\)\s*$", clean_from)
    m_to = re.match(r"^(.*?)\s*\(([^)]+)\)\s*$", clean_to)
    if m_from and m_to and m_from.group(2).strip().lower() == m_to.group(2).strip().lower():
        return f"{m_from.group(2).strip()} ({m_from.group(1).strip()}{sep}{m_to.group(1).strip()})"

    from_parts = [p.strip() for p in clean_from.split("/") if p.strip()]
    to_parts = [p.strip() for p in clean_to.split("/") if p.strip()]
    to_low = {p.lower() for p in to_parts}
    from_low = {p.lower() for p in from_parts}

    if len(from_parts) > 1:
        filtered_from = [p for p in from_parts if p.lower() not in to_low]
        if filtered_from:
            clean_from = " / ".join(filtered_from)
    if len(to_parts) > 1:
        filtered_to = [p for p in to_parts if p.lower() not in from_low]
        if filtered_to:
            clean_to = " / ".join(filtered_to)

    return f"{clean_from}{sep}{clean_to}"


def resolve_corridor_strings(props: dict, geo: dict, both_dirs: bool, direction: str) -> tuple[str, str]:
    roads = props.get("roadNumbers") or []
    rev_street = abbreviate_road(geo.get("street", ""))

    raw_from = str(props.get("from") or "").strip()
    raw_to = str(props.get("to") or "").strip()
    from_bad = not raw_from or raw_from.lower() == "clark"
    to_bad = not raw_to or raw_to.lower() == "clark"

    clean_from = rev_street if from_bad else abbreviate_road(raw_from)
    clean_to = "" if to_bad else abbreviate_road(raw_to)
    if not clean_from:
        clean_from = geo.get("area") or "Local Road"

    if clean_to and clean_to.lower() != clean_from.lower():
        corridor = _dedupe_corridor_pair(clean_from, clean_to, both_dirs)
    else:
        corridor = f"{clean_from} (near {geo.get('area', 'Las Vegas')})"

    if roads:
        headline_road = " / ".join(roads)
    elif rev_street:
        headline_road = rev_street
    else:
        headline_road = clean_from.split(" / ")[0]

    dir_label = "Both Ways" if both_dirs else direction
    return f"{headline_road} ({dir_label})", corridor


def qualifies_for_live_alert(props: dict, is_priority_zip: bool, allow_stale: bool = False) -> bool:
    icon_cat = props.get("iconCategory", "unknown")
    magnitude = props.get("magnitudeOfDelay", "unknown")
    has_highway = bool(props.get("roadNumbers"))

    if not allow_stale and icon_cat == "roadClosed" and not has_highway and is_long_term_closure(props):
        return False

    if is_priority_zip:
        if magnitude in {"moderate", "major", "undefined"}:
            return True
        if icon_cat in {"accident", "laneClosed", "roadClosed"} and magnitude in {"minor", "unknown"}:
            return True
        return False

    if magnitude in {"major", "undefined"} or icon_cat == "roadClosed":
        return True
    if icon_cat == "accident" and magnitude == "moderate":
        return True
    if icon_cat == "laneClosed" and has_highway:
        return True
    return False


def build_discord_embed(
    inc: dict,
    geo: dict,
    lat: float,
    lon: float,
    is_priority: bool,
    is_escalation: bool,
    has_minimap: bool,
    flow_info: dict | None = None,
) -> dict:
    props = inc.get("properties") or {}
    geom = inc.get("geometry") or {}
    both_dirs = bool(inc.get("_both_directions", False))
    direction = compute_travel_direction(geom)

    icon_cat = props.get("iconCategory", "jam")
    magnitude = props.get("magnitudeOfDelay", "unknown")
    label, color = CATEGORY_META.get(icon_cat, ("TRAFFIC ALERT", 0xFF8C00))
    sev_label = "LANE RESTRICTED" if (icon_cat == "laneClosed" and magnitude == "unknown") else SEVERITY_DISPLAY.get(magnitude, magnitude.upper())
    prob = str(props.get("probabilityOfOccurrence") or "reported").capitalize()

    headline_road, corridor = resolve_corridor_strings(props, geo, both_dirs, direction)
    prefix = "[ESCALATED] " if is_escalation else ""
    tier_tag = f"PRIORITY {geo['zip']}" if is_priority else f"LV {geo['zip']}"
    title = f"{prefix}{label} | {headline_road} | {tier_tag}"

    events = props.get("events") or []
    descs = [e.get("description", "").strip() for e in events if e.get("description")]
    desc_text = " | ".join(dict.fromkeys(descs)) or label
    lane_hint = extract_lane_hint(events)

    delay_sec = int(props.get("delayInSeconds") or 0)
    delay_min = round(delay_sec / 60.0, 1)
    length_mi = round(float(props.get("lengthInMeters") or 0.0) / 1609.34, 2)

    if delay_sec > 0:
        impact_str = f"+{delay_min} min delay"
    elif icon_cat == "roadClosed":
        impact_str = "Road Blocked"
    elif flow_info and flow_info.get("rel_pct") is not None and flow_info["rel_pct"] >= 85:
        impact_str = "Normal Flow"
    else:
        impact_str = "Slow / Restricted"

    if flow_info and flow_info.get("speed_mph") is not None:
        tag = " ramp" if flow_info.get("is_ramp") else ""
        spd_txt = f"{int(flow_info['speed_mph'])} mph{tag}"
        if flow_info.get("rel_pct") is not None:
            spd_txt += f" ({flow_info['rel_pct']}% normal)"
        impact_str += f" | {spd_txt}"

    area_str = f"{geo['area']}, {geo['city']} ({geo['zip']})" if geo["area"] != geo["city"] else f"{geo['city']} ({geo['zip']})"
    maps_url = f"https://www.google.com/maps/search/?api=1&query={lat:.5f},{lon:.5f}"
    waze_url = f"https://waze.com/ul?ll={lat:.5f},{lon:.5f}&navigate=yes"

    timing_val = f"Started: {format_active_age(props.get('startTime'))}"
    if props.get("endTime"):
        timing_val += f"\nEst. Clear: {format_time_pt(props.get('endTime'))}"

    fields = [
        {"name": "Affected Corridor", "value": f"**{corridor}**", "inline": False},
        {"name": "Area & Direction", "value": f"{area_str} | **{'Both Directions' if both_dirs else direction}**", "inline": False},
        {"name": "Condition", "value": f"{desc_text} ({prob})", "inline": True},
        {"name": "Severity", "value": sev_label, "inline": True},
        {"name": "Impact / Span", "value": f"{impact_str} | {length_mi} mi" if length_mi > 0 else impact_str, "inline": True},
    ]
    if lane_hint:
        fields.append({"name": "Lane / Side", "value": lane_hint, "inline": True})
    fields.extend([
        {"name": "Timeline", "value": timing_val, "inline": True},
        {"name": "Bypass / Navigate", "value": f"[Google Maps]({maps_url}) | [Waze]({waze_url})", "inline": True},
    ])
    if props.get("numberOfReports"):
        fields.append({"name": "User Reports", "value": str(props["numberOfReports"]), "inline": True})

    embed = {
        "title": title[:256],
        "color": 0xFF0000 if is_priority and magnitude in {"major", "undefined"} else color,
        "fields": fields,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    if has_minimap:
        embed["image"] = {"url": "attachment://minimap.png"}
    return embed


def _join_field_lines(lines: list[str], max_chars: int = 1000) -> str:
    out: list[str] = []
    total = 0
    for ln in lines:
        add_len = len(ln) + (1 if out else 0)
        if total + add_len > max_chars:
            out.append("...and more active incidents")
            break
        out.append(ln)
        total += add_len
    return "\n".join(out) if out else "None reported right now."


def send_morning_digest(
    session: requests.Session,
    conn: sqlite3.Connection,
    incidents: list[dict],
    future_incidents: list[dict],
    dry_run: bool = False,
) -> bool:
    closures: list[tuple[bool, bool, str]] = []
    active_events: list[tuple[bool, int, str]] = []
    planned: list[tuple[bool, bool, str]] = []

    for inc in incidents:
        props = inc.get("properties") or {}
        geom = inc.get("geometry") or {}
        icon_cat = props.get("iconCategory", "unknown")
        magnitude = props.get("magnitudeOfDelay", "unknown")
        both_dirs = bool(inc.get("_both_directions", False))

        if magnitude == "minor" and icon_cat not in {"accident", "roadClosed"}:
            continue
        anchor = extract_anchor_lat_lon(geom)
        if anchor is None:
            continue
        lat, lon = anchor
        geo, _ = resolve_geo_cached(session, conn, lat, lon)
        is_priority = geo["zip"] in PRIORITY_ZIPS
        has_hwy = bool(props.get("roadNumbers"))

        direction = compute_travel_direction(geom)
        _, corridor = resolve_corridor_strings(props, geo, both_dirs, direction)
        corridor_short = clean_truncate(corridor, 58)
        dir_tag = "Both Ways" if both_dirs else direction
        zip_tag = f"**{geo['zip']}**" if is_priority else geo["zip"]

        if icon_cat == "roadClosed" or magnitude == "undefined":
            if is_priority or has_hwy:
                until_str = format_time_pt(props.get("endTime"), fallback="Ongoing")
                closures.append((is_priority, has_hwy, f"- [{zip_tag} {dir_tag}] {corridor_short} (Until: {until_str})"))
        elif icon_cat in {"accident", "jam", "laneClosed"} and (
            magnitude in {"major", "moderate"} or has_hwy or (is_priority and icon_cat == "accident")
        ):
            delay_min = round(int(props.get("delayInSeconds") or 0) / 60.0, 1)
            sev_txt = "LANE RESTRICTED" if (icon_cat == "laneClosed" and magnitude == "unknown") else SEVERITY_DISPLAY.get(magnitude, "ACTIVE")
            d_txt = f"+{delay_min}m" if delay_min > 0 else sev_txt
            active_events.append((
                is_priority,
                SEVERITY_RANK.get(magnitude, 0),
                f"- [{zip_tag} {dir_tag}] {CATEGORY_META.get(icon_cat, (icon_cat.upper(), 0))[0]}: {corridor_short} ({d_txt})",
            ))

    horizon_utc = datetime.now(timezone.utc) + timedelta(hours=24)
    for inc in merge_bidirectional_incidents(future_incidents):
        props = inc.get("properties") or {}
        geom = inc.get("geometry") or {}
        t0 = parse_iso_utc(props.get("startTime"))
        if t0 and t0 > horizon_utc:
            continue
        anchor = extract_anchor_lat_lon(geom)
        if anchor is None:
            continue
        lat, lon = anchor
        geo, _ = resolve_geo_cached(session, conn, lat, lon)
        is_priority = geo["zip"] in PRIORITY_ZIPS
        has_hwy = bool(props.get("roadNumbers"))
        if not (is_priority or has_hwy):
            continue
        both_dirs = bool(inc.get("_both_directions", False))
        direction = compute_travel_direction(geom)
        _, corridor = resolve_corridor_strings(props, geo, both_dirs, direction)
        zip_tag = f"**{geo['zip']}**" if is_priority else geo["zip"]
        when = format_time_pt(props.get("startTime"), fallback="Today")
        cat_lbl = CATEGORY_META.get(props.get("iconCategory", "roadWorks"), ("PLANNED", 0))[0]
        planned.append((is_priority, has_hwy, f"- [{zip_tag}] {cat_lbl}: {clean_truncate(corridor, 50)} (Starts: {when})"))

    closures.sort(key=lambda x: (x[0], x[1]), reverse=True)
    active_events.sort(key=lambda x: (x[0], x[1]), reverse=True)
    planned.sort(key=lambda x: (x[0], x[1]), reverse=True)

    today_label = datetime.now(VEGAS_TZ).strftime("%A, %b %d")
    embed = {
        "title": f"LAS VEGAS MORNING COMMUTE BRIEFING | {today_label}",
        "description": "Deduplicated ongoing closures, active morning delays, and planned roadworks (Priority ZIPs bolded first).",
        "color": 0x2B6CB0,
        "fields": [
            {"name": f"Ongoing Road Closures ({len(closures)})", "value": _join_field_lines([c[2] for c in closures[:8]]), "inline": False},
            {"name": f"Active Crashes, Lane Closures & Jams ({len(active_events)})", "value": _join_field_lines([e[2] for e in active_events[:8]]), "inline": False},
            {"name": f"Planned Work / Closures Next 24h ({len(planned)})", "value": _join_field_lines([p[2] for p in planned[:6]]), "inline": False},
        ],
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return bool(post_discord_embed(session, embed, minimap_bytes=None, dry_run=dry_run))


# ---------------------------------------------------------------------------
# Discord REST v10 Delivery, DM Helper & Cleared-Condition Updaters
# ---------------------------------------------------------------------------
def get_or_create_dm_channel(session: requests.Session, conn: sqlite3.Connection, user_id: str) -> tuple[str | None, bool]:
    meta_k = f"dm_channel:{user_id}"
    cached = get_meta(conn, meta_k)
    if cached:
        return cached, False
    try:
        resp = session.post(
            f"{DISCORD_API_BASE}/users/@me/channels",
            headers={
                "Authorization": f"Bot {DISCORD_TOKEN}",
                "Content-Type": "application/json",
                "User-Agent": DISCORD_USER_AGENT,
            },
            json={"recipient_id": user_id},
            timeout=15,
        )
        if resp.status_code in (200, 201):
            dm_id = str(resp.json().get("id", "")).strip()
            if dm_id:
                set_meta(conn, meta_k, dm_id)
                log.info("Opened & cached Discord DM channel %s for user %s", dm_id, user_id)
                return dm_id, True
        log.warning("Could not open DM channel for %s (HTTP %s): %s", user_id, resp.status_code, resp.text[:200])
    except Exception as exc:
        log.warning("Error opening DM channel for %s: %s", user_id, exc)
    return None, False


def post_discord_embed(
    session: requests.Session,
    embed: dict,
    minimap_bytes: bytes | None = None,
    image_bytes: bytes | None = None,
    image_filename: str = "minimap.png",
    image_desc: str = "Las Vegas Traffic Mini-Map",
    target_channel_id: str | None = None,
    content: str | None = None,
    allowed_mentions: dict | None = None,
    message_reference: dict | None = None,
    dry_run: bool = False,
) -> str | None:
    """Posts a Discord embed and returns the created message ID (or None on failure)."""
    img_data = image_bytes if image_bytes is not None else minimap_bytes
    chan_id = target_channel_id or CHANNEL_ID
    if dry_run:
        log.info(
            "[DRY-RUN -> %s] %s | content=%s | img=%s",
            chan_id, embed["title"], content or "-", f"{len(img_data)}B" if img_data else "None",
        )
        return "dry-run"

    url = f"{DISCORD_API_BASE}/channels/{chan_id}/messages"
    headers = {
        "Authorization": f"Bot {DISCORD_TOKEN}",
        "User-Agent": DISCORD_USER_AGENT,
    }

    body: dict = {"embeds": [embed]}
    if content:
        body["content"] = content
    if allowed_mentions is not None:
        body["allowed_mentions"] = allowed_mentions
    if message_reference is not None:
        body["message_reference"] = message_reference

    for _ in range(3):
        if img_data:
            payload = {
                **body,
                "attachments": [{"id": 0, "filename": image_filename, "description": image_desc}],
            }
            files = {
                "payload_json": (None, json.dumps(payload), "application/json"),
                "files[0]": (image_filename, img_data, "image/png"),
            }
            resp = session.post(url, headers=headers, files=files, timeout=20)
        else:
            resp = session.post(
                url,
                headers={**headers, "Content-Type": "application/json"},
                json=body,
                timeout=15,
            )

        if resp.status_code in (200, 201):
            try:
                msg_id = str(resp.json().get("id", "")).strip()
                return msg_id or "posted"
            except Exception:
                return "posted"
        if resp.status_code == 429:
            retry_after = float(resp.json().get("retry_after", 2.0))
            log.warning("Discord rate limited; sleeping %.2fs", retry_after)
            time.sleep(retry_after + 0.25)
            continue
        log.error("Discord POST failed (%s) to %s: %s", resp.status_code, chan_id, resp.text[:300])
        return None
    return None


def mark_discord_embed_cleared(
    session: requests.Session,
    chan_id: str,
    msg_id: str,
    now_iso: str,
    duration_str: str,
    dry_run: bool = False,
) -> bool:
    """Edits an existing alert embed to green [CLEARED] while preserving its attached mini-map."""
    if dry_run:
        log.info("[DRY-RUN EDIT CLEARED -> %s/%s] Active=%s", chan_id, msg_id, duration_str)
        return True

    url = f"{DISCORD_API_BASE}/channels/{chan_id}/messages/{msg_id}"
    headers = {
        "Authorization": f"Bot {DISCORD_TOKEN}",
        "User-Agent": DISCORD_USER_AGENT,
    }

    try:
        get_resp = session.get(url, headers=headers, timeout=15)
        if get_resp.status_code == 404:
            log.warning("Original alert message %s not found (404); skipping edit.", msg_id)
            return False
        if get_resp.status_code != 200:
            log.warning("Failed to fetch message %s for clear edit (HTTP %s)", msg_id, get_resp.status_code)
            return False

        orig = get_resp.json()
        embeds = orig.get("embeds") or []
        if not embeds:
            return False
        orig_embed = embeds[0]
        orig_title = str(orig_embed.get("title") or "TRAFFIC ALERT")
        if orig_title.startswith("[CLEARED]"):
            return True

        clean_title = re.sub(r"^\[(?:ESCALATED|CLEARED)\]\s*", "", orig_title)
        new_fields: list[dict] = []
        for fld in orig_embed.get("fields") or []:
            fname = str(fld.get("name", ""))
            if fname == "Resolution":
                continue
            if fname == "Severity":
                new_fields.append({"name": "Severity", "value": "CLEARED", "inline": True})
            else:
                new_fields.append({
                    "name": fname,
                    "value": str(fld.get("value", "")),
                    "inline": bool(fld.get("inline", False)),
                })

        if len(new_fields) < 25:
            new_fields.append({
                "name": "Resolution",
                "value": f"Cleared: {format_time_pt(now_iso)}\nActive: {duration_str}",
                "inline": True,
            })

        updated_embed: dict = {
            "title": f"[CLEARED] {clean_title}"[:256],
            "color": 0x22C55E,
            "fields": new_fields,
            "timestamp": now_iso,
        }
        if orig_embed.get("description"):
            updated_embed["description"] = orig_embed["description"]

        # Preserve attached mini-map by omitting 'attachments' in the PATCH JSON body
        if any(a.get("filename") == "minimap.png" for a in (orig.get("attachments") or [])):
            updated_embed["image"] = {"url": "attachment://minimap.png"}

        for _ in range(3):
            patch_resp = session.patch(
                url,
                headers={**headers, "Content-Type": "application/json"},
                json={"embeds": [updated_embed]},
                timeout=15,
            )
            if patch_resp.status_code in (200, 204):
                return True
            if patch_resp.status_code == 429:
                retry_after = float(patch_resp.json().get("retry_after", 2.0))
                time.sleep(retry_after + 0.25)
                continue
            log.warning("Discord PATCH failed (%s) for %s: %s", patch_resp.status_code, msg_id, patch_resp.text[:250])
            return False
    except Exception as exc:
        log.warning("Error editing cleared alert %s: %s", msg_id, exc)
    return False


def post_cleared_reply(
    session: requests.Session,
    chan_id: str,
    msg_id: str,
    info: dict,
    now_iso: str,
    duration_str: str,
    dry_run: bool = False,
) -> bool:
    """Posts a compact green reply referencing the original alert when conditions clear."""
    cat_lbl = CATEGORY_META.get(info.get("icon_category", ""), ("TRAFFIC ALERT", 0))[0]
    road_lbl = info.get("road_label") or info.get("corridor") or "Las Vegas"
    corridor_txt = info.get("corridor") or road_lbl
    area_txt = info.get("area_zip") or info.get("zip_code") or "Las Vegas"

    embed = {
        "title": f"[CLEARED] {cat_lbl} | {road_lbl}"[:256],
        "description": f"**{corridor_txt}** ({area_txt}) is no longer reported in TomTom's live feed.",
        "color": 0x22C55E,
        "fields": [
            {"name": "Cleared", "value": format_time_pt(now_iso), "inline": True},
            {"name": "Active Duration", "value": duration_str, "inline": True},
        ],
        "timestamp": now_iso,
    }
    return bool(
        post_discord_embed(
            session,
            embed,
            target_channel_id=chan_id,
            allowed_mentions={"parse": [], "replied_user": False},
            message_reference={"message_id": msg_id, "fail_if_not_exists": False},
            dry_run=dry_run,
        )
    )


def process_cleared_incidents(
    session: requests.Session,
    conn: sqlite3.Connection,
    raw_incident_ids: set[str],
    now_iso: str,
    dry_run: bool = False,
) -> tuple[int, bool]:
    """
    Detects incidents absent from TomTom's live feed for CLEAR_MISS_THRESHOLD consecutive
    polls and updates Discord per CLEAR_ALERT_MODE. Skips clearing on empty responses.
    """
    if not raw_incident_ids:
        log.warning("Skipping clear check: TomTom returned 0 raw incidents.")
        return 0, False

    rows = conn.execute(
        """
        SELECT incident_id, message_id, channel_id, road_label, corridor,
               area_zip, icon_category, zip_code, first_seen, miss_count
        FROM seen_incidents
        WHERE is_cleared = 0
        """
    ).fetchall()
    if not rows:
        return 0, False

    db_dirty = False
    groups: dict[str, list[dict]] = {}

    for row in rows:
        inc_id, msg_id, chan_id, road_lbl, corridor, area_zip, icon_cat, zip_code, first_seen, miss_cnt = row
        cur_miss = int(miss_cnt or 0)
        if inc_id in raw_incident_ids:
            new_miss = 0
            if not dry_run:
                if cur_miss != 0:
                    conn.execute(
                        "UPDATE seen_incidents SET miss_count = 0, last_seen = ? WHERE incident_id = ?",
                        (now_iso, inc_id),
                    )
                    db_dirty = True
                else:
                    conn.execute(
                        "UPDATE seen_incidents SET last_seen = ? WHERE incident_id = ?",
                        (now_iso, inc_id),
                    )
        else:
            new_miss = cur_miss + 1
            if not dry_run:
                conn.execute(
                    "UPDATE seen_incidents SET miss_count = ? WHERE incident_id = ?",
                    (new_miss, inc_id),
                )
                db_dirty = True

        gkey = str(msg_id) if msg_id else f"__nomsg__:{inc_id}"
        groups.setdefault(gkey, []).append({
            "incident_id": inc_id,
            "message_id": msg_id,
            "channel_id": chan_id,
            "road_label": road_lbl,
            "corridor": corridor,
            "area_zip": area_zip,
            "icon_category": icon_cat,
            "zip_code": zip_code,
            "first_seen": first_seen,
            "new_miss": new_miss,
        })

    if not dry_run:
        conn.commit()

    cleared_count = 0
    for items in groups.values():
        if not all(item["new_miss"] >= CLEAR_MISS_THRESHOLD for item in items):
            continue
        rep = items[0]
        msg_id = rep["message_id"]
        chan_id = rep["channel_id"] or CHANNEL_ID
        duration_str = format_duration_between(rep["first_seen"], now_iso)

        if msg_id and chan_id and CLEAR_ALERT_MODE != "none":
            if CLEAR_ALERT_MODE in {"edit", "both"}:
                mark_discord_embed_cleared(session, chan_id, msg_id, now_iso, duration_str, dry_run=dry_run)
            if CLEAR_ALERT_MODE in {"reply", "both"}:
                post_cleared_reply(session, chan_id, msg_id, rep, now_iso, duration_str, dry_run=dry_run)
            time.sleep(0.5)

        if not dry_run:
            for item in items:
                conn.execute(
                    "UPDATE seen_incidents SET is_cleared = 1, cleared_at = ? WHERE incident_id = ?",
                    (now_iso, item["incident_id"]),
                )
            db_dirty = True
        cleared_count += 1
        log.info(
            "Cleared alert: %s (%s) | active=%s | mode=%s",
            rep["road_label"] or rep["incident_id"], rep["zip_code"] or "LV", duration_str, CLEAR_ALERT_MODE,
        )

    if not dry_run and cleared_count > 0:
        conn.commit()

    return cleared_count, db_dirty


# ---------------------------------------------------------------------------
# Dual Commute Watchers (Outbound 4:00 PM PT & Return 1:30 AM PT)
# ---------------------------------------------------------------------------
def _next_departure_rfc3339(depart_hh: int, depart_mm: int, allowed_days: set[int]) -> str:
    now_pt = datetime.now(VEGAS_TZ)
    cand = now_pt.replace(hour=depart_hh, minute=depart_mm, second=0, microsecond=0)
    if cand <= now_pt or cand.weekday() not in allowed_days:
        for offset in range(1, 8):
            nxt = (now_pt + timedelta(days=offset)).replace(hour=depart_hh, minute=depart_mm, second=0, microsecond=0)
            if nxt.weekday() in allowed_days:
                cand = nxt
                break
    return cand.isoformat(timespec="seconds")


def send_commute_watch_alert(
    session: requests.Session,
    conn: sqlite3.Connection,
    active_incidents: list[dict],
    direction_mode: str = "outbound",
    dry_run: bool = False,
    dump_route: bool = False,
) -> tuple[bool, bool]:
    is_return = direction_mode == "return"
    db_dirty = False

    home_ll, d_h = geocode_address_cached(session, conn, "origin", COMMUTE_ORIGIN_ADDRESS)
    work_ll, d_w = geocode_address_cached(session, conn, "dest", COMMUTE_DEST_ADDRESS)
    db_dirty = d_h or d_w
    if not home_ll or not work_ll:
        log.error("Commute Watcher (%s) aborted: missing geocoded origin/dest.", direction_mode)
        return False, db_dirty

    base_wps = parse_waypoints_latlon(COMMUTE_WAYPOINTS_LATLON)
    if is_return:
        origin_ll, dest_ll = work_ll, home_ll
        origin_lbl, dest_lbl = COMMUTE_DEST_ADDRESS, COMMUTE_ORIGIN_ADDRESS
        waypoints_ll = list(reversed(base_wps))
        dep_hh, dep_mm = parse_hhmm(RETURN_DEPART_TIME_PT, (2, 0))
        allowed_days = RETURN_DAYS
        trip_title = "to Home"
        corridor_label = "CC-215 North / Summerlin Pkwy"
    else:
        origin_ll, dest_ll = home_ll, work_ll
        origin_lbl, dest_lbl = COMMUTE_ORIGIN_ADDRESS, COMMUTE_DEST_ADDRESS
        waypoints_ll = base_wps
        dep_hh, dep_mm = parse_hhmm(COMMUTE_DEPART_TIME_PT, (16, 30))
        allowed_days = COMMUTE_DAYS
        trip_title = "to Work"
        corridor_label = "Summerlin Pkwy / CC-215 South"

    used_waypoints = bool(waypoints_ll)
    primary_route = None
    unconstrained_routes: list[dict] = []

    if waypoints_ll:
        try:
            pinned = fetch_orbis_routes_v3(
                session, origin_ll, dest_ll,
                traffic_mode="live",
                max_alternatives=0,
                waypoints_lonlat=waypoints_ll,
                dump_tag=f"{direction_mode}_pinned" if dump_route else None,
            )
            if pinned:
                primary_route = pinned[0]
        except Exception as exc:
            log.warning("Pinned waypoint route failed (%s); falling back to dynamic fastest.", exc)
            used_waypoints = False

    try:
        unconstrained_routes = fetch_orbis_routes_v3(
            session, origin_ll, dest_ll,
            traffic_mode="live",
            max_alternatives=2,
            dump_tag=f"{direction_mode}_fast" if dump_route else None,
        )
        unconstrained_routes.sort(key=lambda r: float((r.get("summary") or {}).get("travelDurationInSeconds") or 1e9))
    except Exception as exc:
        log.warning("Unconstrained alternatives route call failed: %s", exc)

    if primary_route is None:
        if not unconstrained_routes:
            log.error("Commute Watcher (%s): Orbis Routing v3 returned no routes.", direction_mode)
            return False, db_dirty
        primary_route = unconstrained_routes[0]
        alt_routes = unconstrained_routes[1:]
        used_waypoints = False
    else:
        alt_routes = unconstrained_routes[:2]

    planned_iso = _next_departure_rfc3339(dep_hh, dep_mm, allowed_days)
    typical_min = None
    try:
        hist_routes = fetch_orbis_routes_v3(
            session, origin_ll, dest_ll,
            traffic_mode="historical",
            max_alternatives=0,
            departure_iso=planned_iso,
            waypoints_lonlat=waypoints_ll if used_waypoints else None,
        )
        if hist_routes:
            typical_min = round(float((hist_routes[0].get("summary") or {}).get("travelDurationInSeconds") or 0) / 60.0, 1)
    except Exception as exc:
        log.warning("Historical baseline route call skipped: %s", exc)

    p_sum = primary_route.get("summary") or {}
    live_min = round(float(p_sum.get("travelDurationInSeconds") or 0) / 60.0, 1)
    delay_min = round(float(p_sum.get("trafficDelayDurationInSeconds") or 0) / 60.0, 1)
    dist_mi = round(float(p_sum.get("lengthInMeters") or 0) / 1609.34, 1)
    route_coords = _extract_route_coords(primary_route)

    slow_secs = 0
    min_speed_mph = None
    for sec in (primary_route.get("sections") or {}).get("traffic") or []:
        mag = sec.get("delayMagnitude", "unknown")
        if mag in {"moderate", "major", "undefined"}:
            slow_secs += 1
        eff_kmh = sec.get("effectiveSpeedInKilometersPerHour")
        if eff_kmh is not None and mag in {"moderate", "major"}:
            mph = round(float(eff_kmh) * KMH_TO_MPH, 0)
            if min_speed_mph is None or mph < min_speed_mph:
                min_speed_mph = mph

    corridor_hits: list[str] = []
    if route_coords:
        for inc in active_incidents:
            props = inc.get("properties") or {}
            geom = inc.get("geometry") or {}
            icon_cat = props.get("iconCategory", "unknown")
            mag = props.get("magnitudeOfDelay", "unknown")
            if mag == "minor" and icon_cat not in {"accident", "roadClosed", "laneClosed"}:
                continue
            if not incident_near_route(geom, route_coords, COMMUTE_CORRIDOR_MILES):
                continue
            anchor = extract_anchor_lat_lon(geom)
            if not anchor:
                continue
            geo, g_dirty = resolve_geo_cached(session, conn, anchor[0], anchor[1])
            if g_dirty:
                db_dirty = True
            both_dirs = bool(inc.get("_both_directions", False))
            direction = compute_travel_direction(geom)
            _, corridor_txt = resolve_corridor_strings(props, geo, both_dirs, direction)
            d_sec = int(props.get("delayInSeconds") or 0)
            d_tag = f"+{round(d_sec / 60.0, 1)}m" if d_sec > 0 else ("CLOSED" if icon_cat == "roadClosed" else mag.upper())
            cat_lbl = CATEGORY_META.get(icon_cat, (icon_cat.upper(), 0))[0]
            corridor_hits.append(f"- {cat_lbl}: {clean_truncate(corridor_txt, 54)} ({d_tag})")

    alt_lines: list[str] = []
    ref_label = "CC-215" if used_waypoints else "best"
    for idx, alt in enumerate(alt_routes, start=1):
        a_sum = alt.get("summary") or {}
        a_min = round(float(a_sum.get("travelDurationInSeconds") or 0) / 60.0, 1)
        a_delay = round(float(a_sum.get("trafficDelayDurationInSeconds") or 0) / 60.0, 1)
        a_mi = round(float(a_sum.get("lengthInMeters") or 0) / 1609.34, 1)
        diff = round(a_min - live_min, 1)
        lbl = f"Dynamic Alt {idx}" if used_waypoints else f"Alt {idx}"
        alt_lines.append(f"- {lbl}: **{a_min} min** ({diff:+.1f}m vs {ref_label}) | {a_mi} mi | +{a_delay}m delay")

    if delay_min >= 12 or any("CRASH" in h or "CLOSED" in h for h in corridor_hits):
        color, status_tag = 0xE22503, "HEAVY DELAY"
    elif delay_min >= 5:
        color, status_tag = 0xFF8C00, "MODERATE DELAY"
    else:
        color, status_tag = 0x22C55E, "CLEAR / MOVING"

    depart_label = f"{dep_hh % 12 or 12}:{dep_mm:02d} {'PM' if dep_hh >= 12 else 'AM'} PT"
    baseline_txt = f"Typical {depart_label}: **{typical_min} min**" if typical_min is not None else f"Target leave: {depart_label}"
    eta_field = f"Right Now: **{live_min} min** (+{delay_min}m delay)\n{baseline_txt}"

    flow_summary = f"{dist_mi} mi | {slow_secs} slow zone(s)"
    if min_speed_mph is not None:
        flow_summary += f" | Min ~{int(min_speed_mph)} mph"

    gmaps_dir = (
        f"https://www.google.com/maps/dir/?api=1"
        f"&origin={origin_ll[1]:.5f},{origin_ll[0]:.5f}"
        f"&destination={dest_ll[1]:.5f},{dest_ll[0]:.5f}&travelmode=driving"
    )
    if used_waypoints and waypoints_ll:
        wp_str = "|".join(f"{pt[1]:.5f},{pt[0]:.5f}" for pt in waypoints_ll)
        gmaps_dir += f"&waypoints={wp_str}"
    waze_dir = f"https://waze.com/ul?ll={dest_ll[1]:.5f},{dest_ll[0]:.5f}&navigate=yes"

    commute_map_bytes = render_commute_map_png(session, primary_route, alt_routes)
    route_note = f"Corridor: {corridor_label}" if used_waypoints else "Corridor: Dynamic Fastest (no pinned waypoints)"
    fields = [
        {"name": "ETA & Traffic Delay", "value": eta_field, "inline": False},
        {"name": "Distance / Flow", "value": flow_summary, "inline": True},
        {"name": "Live Nav", "value": f"[Google Maps Route]({gmaps_dir}) | [Waze]({waze_dir})", "inline": True},
        {"name": f"Alternative / Fastest Check ({len(alt_lines)})", "value": "\n".join(alt_lines) if alt_lines else "No alternate route returned.", "inline": False},
        {"name": f"Incidents Along Route ({len(corridor_hits)})", "value": _join_field_lines(corridor_hits[:8]) if corridor_hits else "No crashes, closures, or heavy jams reported on your corridor.", "inline": False},
    ]

    embed = {
        "title": f"COMMUTE WATCH | {status_tag} | {live_min} min {trip_title}",
        "description": f"{abbreviate_road(origin_lbl)} -> {abbreviate_road(dest_lbl)}\n{route_note}",
        "color": color,
        "fields": fields,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    if commute_map_bytes:
        embed["image"] = {"url": "attachment://commute_map.png"}

    mention_content = f"<@{MENTION_USER_ID}>" if MENTION_USER_ID else None
    allowed_mentions = {"users": [MENTION_USER_ID]} if MENTION_USER_ID else {"parse": []}

    target_chan = CHANNEL_ID
    if COMMUTE_DELIVERY == "dm" and MENTION_USER_ID and not dry_run:
        dm_id, dm_dirty = get_or_create_dm_channel(session, conn, MENTION_USER_ID)
        if dm_dirty:
            db_dirty = True
        if dm_id:
            target_chan = dm_id

    ok = bool(post_discord_embed(
        session, embed,
        image_bytes=commute_map_bytes,
        image_filename="commute_map.png",
        image_desc=f"Las Vegas Commute Map ({trip_title})",
        target_channel_id=target_chan,
        content=mention_content,
        allowed_mentions=allowed_mentions,
        dry_run=dry_run,
    ))
    if not ok and target_chan != CHANNEL_ID and CHANNEL_ID:
        log.warning("DM send failed; falling back to server channel %s", CHANNEL_ID)
        ok = bool(post_discord_embed(
            session, embed,
            image_bytes=commute_map_bytes,
            image_filename="commute_map.png",
            image_desc=f"Las Vegas Commute Map ({trip_title})",
            target_channel_id=CHANNEL_ID,
            content=mention_content,
            allowed_mentions=allowed_mentions,
            dry_run=dry_run,
        ))
    return ok, db_dirty


# ---------------------------------------------------------------------------
# Main Poll Cycle
# ---------------------------------------------------------------------------
def current_poll_interval() -> int:
    hour = datetime.now(VEGAS_TZ).hour
    return PEAK_INTERVAL_SEC if PEAK_START_HOUR <= hour < PEAK_END_HOUR else OFFPEAK_INTERVAL_SEC


def run_poll_cycle(
    session: requests.Session,
    conn: sqlite3.Connection,
    dry_run: bool = False,
    limit: int = 0,
    no_map: bool = False,
    no_flow: bool = False,
    force_digest: bool = False,
    force_commute: bool = False,
    force_return: bool = False,
    include_stale: bool = False,
    dump_route: bool = False,
) -> None:
    raw_incidents = fetch_tomtom_incidents(session)
    raw_incident_ids = {
        str((inc.get("properties") or {}).get("id"))
        for inc in raw_incidents
        if (inc.get("properties") or {}).get("id")
    }
    incidents = merge_bidirectional_incidents(raw_incidents)

    now_pt = datetime.now(VEGAS_TZ)
    today_str = now_pt.strftime("%Y-%m-%d")
    now_iso = datetime.now(timezone.utc).isoformat()
    db_dirty = False
    posted = 0

    # 1. Daily Morning Commute Briefing (7:00 AM PT)
    last_digest = get_meta(conn, "last_digest_date")
    if force_digest or (now_pt.hour >= DIGEST_HOUR_PT and last_digest != today_str):
        future_inc: list[dict] = []
        try:
            future_inc = fetch_tomtom_incidents(session, time_validity="future", icon_categories=FUTURE_ICON_CATEGORIES)
        except Exception as exc:
            log.warning("Future incidents fetch skipped: %s", exc)
        if send_morning_digest(session, conn, incidents, future_inc, dry_run=dry_run):
            if not dry_run:
                set_meta(conn, "last_digest_date", today_str)
                db_dirty = True
            log.info("Morning Commute Briefing sent for %s (future=%d)", today_str, len(future_inc))

    # 2. Outbound Commute Watch (Mon-Fri 4:00 PM PT, baseline 4:30 PM PT)
    c_hh, c_mm = parse_hhmm(COMMUTE_ALERT_TIME_PT, (16, 0))
    last_outbound = get_meta(conn, "last_commute_outbound_date")
    in_outbound_window = (
        (now_pt.weekday() in COMMUTE_DAYS)
        and ((now_pt.hour, now_pt.minute) >= (c_hh, c_mm))
        and (now_pt.hour < COMMUTE_WINDOW_END_HOUR)
    )
    if force_commute or (in_outbound_window and last_outbound != today_str):
        ok_o, dirty_o = send_commute_watch_alert(
            session, conn, incidents, direction_mode="outbound", dry_run=dry_run, dump_route=dump_route,
        )
        if dirty_o:
            db_dirty = True
        if ok_o and not dry_run:
            set_meta(conn, "last_commute_outbound_date", today_str)
            db_dirty = True
            log.info("Outbound Commute Watch sent for %s", today_str)

    # 3. Return Commute Watch (Tue-Sat 1:30 AM PT, baseline 2:00 AM PT)
    r_hh, r_mm = parse_hhmm(RETURN_ALERT_TIME_PT, (1, 30))
    last_return = get_meta(conn, "last_commute_return_date")
    in_return_window = (
        (now_pt.weekday() in RETURN_DAYS)
        and ((now_pt.hour, now_pt.minute) >= (r_hh, r_mm))
        and (now_pt.hour < RETURN_WINDOW_END_HOUR)
    )
    if force_return or (in_return_window and last_return != today_str):
        ok_r, dirty_r = send_commute_watch_alert(
            session, conn, incidents, direction_mode="return", dry_run=dry_run, dump_route=dump_route,
        )
        if dirty_r:
            db_dirty = True
        if ok_r and not dry_run:
            set_meta(conn, "last_commute_return_date", today_str)
            db_dirty = True
            log.info("Return Commute Watch sent for %s", today_str)

    # 4. Real-Time Incident Alerts (public channel feed)
    candidates: list[tuple[bool, int, dict, dict, float, float, bool]] = []
    for inc in incidents:
        props = inc.get("properties") or {}
        inc_id = props.get("id")
        if not inc_id:
            continue

        icon_cat = props.get("iconCategory", "unknown")
        magnitude = props.get("magnitudeOfDelay", "unknown")
        delay_sec = int(props.get("delayInSeconds") or 0)
        has_hwy = bool(props.get("roadNumbers"))

        if magnitude == "minor" and icon_cat not in {"accident", "laneClosed", "roadClosed"}:
            continue
        if magnitude == "unknown" and icon_cat not in {"accident", "roadClosed", "laneClosed"}:
            continue

        merged_ids = inc.get("_merged_ids") or [inc_id]
        existing = None
        for mid in merged_ids:
            row = conn.execute(
                "SELECT magnitude, delay_sec, zip_code, post_count FROM seen_incidents WHERE incident_id = ?",
                (mid,),
            ).fetchone()
            if row is not None:
                existing = row
                break

        is_escalation = False
        if existing is not None:
            prev_mag, prev_delay, _, _ = existing
            mag_upgraded = SEVERITY_RANK.get(magnitude, 0) > SEVERITY_RANK.get(prev_mag, 0)
            delay_jumped = (delay_sec - int(prev_delay or 0)) >= ESCALATION_DELAY_JUMP_SEC
            if not (mag_upgraded or delay_jumped):
                if not dry_run:
                    for mid in merged_ids:
                        conn.execute(
                            "UPDATE seen_incidents SET last_seen = ?, miss_count = 0 WHERE incident_id = ?",
                            (now_iso, mid),
                        )
                continue
            is_escalation = True

        anchor = extract_anchor_lat_lon(inc.get("geometry") or {})
        if anchor is None:
            continue
        lat, lon = anchor

        geo, geo_dirty = resolve_geo_cached(session, conn, lat, lon)
        if geo_dirty:
            db_dirty = True

        is_priority = geo["zip"] in PRIORITY_ZIPS
        if not qualifies_for_live_alert(props, is_priority, allow_stale=include_stale):
            continue

        score = SEVERITY_RANK.get(magnitude, 0) + (2 if has_hwy else 0) + (1 if icon_cat in {"accident", "jam"} else 0)
        candidates.append((is_priority, score, inc, geo, lat, lon, is_escalation))

    candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
    if limit > 0:
        candidates = candidates[:limit]

    for is_priority, _, inc, geo, lat, lon, is_escalation in candidates:
        props = inc["properties"]
        geom = inc.get("geometry") or {}
        both_dirs = bool(inc.get("_both_directions", False))
        direction = compute_travel_direction(geom)
        _, corridor_txt = resolve_corridor_strings(props, geo, both_dirs, direction)
        area_zip_txt = f"{geo['area']}, {geo['city']} ({geo['zip']})" if geo["area"] != geo["city"] else f"{geo['city']} ({geo['zip']})"

        icon_cat = props.get("iconCategory", "unknown")
        magnitude = props.get("magnitudeOfDelay", "unknown")
        delay_sec = int(props.get("delayInSeconds") or 0)
        road_label = " / ".join(props.get("roadNumbers") or []) or geo.get("street") or props.get("from", "")

        flow_info = None
        if not no_flow and icon_cat in {"jam", "accident", "laneClosed"}:
            flow_info = fetch_vector_flow_speed(session, lat, lon)

        minimap_bytes = None if no_map else render_minimap_png(session, lat, lon, geometry=geom)
        embed = build_discord_embed(
            inc, geo, lat, lon, is_priority, is_escalation,
            has_minimap=bool(minimap_bytes),
            flow_info=flow_info,
        )
        msg_id = post_discord_embed(session, embed, minimap_bytes=minimap_bytes, dry_run=dry_run)
        if msg_id:
            posted += 1
            stored_msg_id = None if msg_id in {"dry-run", "posted"} else msg_id
            if not dry_run:
                for mid in (inc.get("_merged_ids") or [props["id"]]):
                    conn.execute(
                        """
                        INSERT INTO seen_incidents
                            (incident_id, icon_category, magnitude, delay_sec, zip_code, road_label,
                             first_seen, last_seen, post_count, channel_id, message_id,
                             corridor, area_zip, miss_count, is_cleared, cleared_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, 0, 0, NULL)
                        ON CONFLICT(incident_id) DO UPDATE SET
                            magnitude = excluded.magnitude,
                            delay_sec = excluded.delay_sec,
                            zip_code = excluded.zip_code,
                            road_label = excluded.road_label,
                            last_seen = excluded.last_seen,
                            post_count = seen_incidents.post_count + 1,
                            channel_id = COALESCE(excluded.channel_id, seen_incidents.channel_id),
                            message_id = COALESCE(excluded.message_id, seen_incidents.message_id),
                            corridor = excluded.corridor,
                            area_zip = excluded.area_zip,
                            miss_count = 0,
                            is_cleared = 0,
                            cleared_at = NULL
                        """,
                        (
                            mid, icon_cat, magnitude, delay_sec, geo["zip"], road_label,
                            now_iso, now_iso, CHANNEL_ID, stored_msg_id, corridor_txt, area_zip_txt,
                        ),
                    )
                db_dirty = True
            time.sleep(0.7)

    if not dry_run:
        conn.commit()

    # 5. Cleared-Condition Updates (edits/replies once absent >= CLEAR_MISS_THRESHOLD polls)
    cleared, clear_dirty = process_cleared_incidents(session, conn, raw_incident_ids, now_iso, dry_run=dry_run)
    if clear_dirty:
        db_dirty = True

    # 6. Dynamic Presence Status Update (reflects active alerts vs All Clear)
    active_row = conn.execute(
        "SELECT COUNT(DISTINCT COALESCE(message_id, incident_id)) FROM seen_incidents WHERE is_cleared = 0"
    ).fetchone()
    active_count = int(active_row[0]) if active_row else 0
    if not dry_run:
        update_presence_status(active_count)

    pruned = prune_old_incidents(conn) if not dry_run else 0
    if pruned > 0:
        db_dirty = True

    if db_dirty and not dry_run:
        sync_db_to_azure(conn)

    log.info(
        "Poll complete | raw=%d | merged=%d | qualified=%d | posted=%d | cleared=%d | active=%d | pruned=%d | next_sleep=%ds",
        len(raw_incidents), len(incidents), len(candidates), posted, cleared, active_count, pruned, current_poll_interval(),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Las Vegas Real-Time Commute Traffic Bot (V7)")
    parser.add_argument("--once", action="store_true", help="Run one poll cycle and exit.")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and render without posting to Discord.")
    parser.add_argument("--limit", type=int, default=0, help="Cap real-time alerts posted in a single cycle.")
    parser.add_argument("--no-map", action="store_true", help="Skip mini-map rendering.")
    parser.add_argument("--no-flow", action="store_true", help="Skip Vector Flow Tile live speed lookups.")
    parser.add_argument("--reset-local", action="store_true", help="Clear seen_incidents locally before polling.")
    parser.add_argument("--digest-now", action="store_true", help="Force-send the Morning Commute Briefing now.")
    parser.add_argument("--commute-now", action="store_true", help="Force-send the Outbound (Home->Work) Commute Watch.")
    parser.add_argument("--return-now", action="store_true", help="Force-send the Return (Work->Home) Commute Watch.")
    parser.add_argument("--dump-route", action="store_true", help="Save raw Orbis v3 route JSON for diagnostics.")
    parser.add_argument("--include-stale", action="store_true", help="Allow >48h closures in live alerts.")
    args = parser.parse_args()

    if not TOMTOM_API_KEY:
        log.error("Missing TOMTOM_API in .env")
        sys.exit(1)
    if not args.dry_run and (not DISCORD_TOKEN or not CHANNEL_ID):
        log.error("Missing DISCORD_TOKEN or CHANNEL_ID in .env")
        sys.exit(1)

    sync_db_from_azure()
    conn = init_db()
    if args.reset_local:
        conn.execute("DELETE FROM seen_incidents")
        conn.commit()
        log.info("Cleared seen_incidents table for local re-test.")

    session = requests.Session()
    log.info(
        "Las Vegas Commute Bot V7 started | delivery=%s | clear_mode=%s (miss>=%d) | outbound=%s PT (Mon-Fri) | return=%s PT (Tue-Sat) | dry_run=%s",
        COMMUTE_DELIVERY, CLEAR_ALERT_MODE, CLEAR_MISS_THRESHOLD, COMMUTE_ALERT_TIME_PT, RETURN_ALERT_TIME_PT, args.dry_run,
    )

    if not args.once and not args.dry_run:
        start_presence_thread()

    try:
        while True:
            try:
                run_poll_cycle(
                    session, conn,
                    dry_run=args.dry_run,
                    limit=args.limit,
                    no_map=args.no_map,
                    no_flow=args.no_flow,
                    force_digest=args.digest_now,
                    force_commute=args.commute_now,
                    force_return=args.return_now,
                    include_stale=args.include_stale,
                    dump_route=args.dump_route,
                )
            except requests.HTTPError as exc:
                log.error("HTTP error during poll: %s", exc)
            except Exception as exc:
                log.exception("Unexpected error during poll: %s", exc)

            if args.once:
                break
            time.sleep(current_poll_interval())
    finally:
        conn.close()


if __name__ == "__main__":
    main()
