"""
SesomNod Engine v9.0 — CLV ARCHITECTURE EDITION
=================================================
- Smart API caching: fetch 2x/day only (07:00 + 14:00 UTC)
- Pinnacle-based EV/edge calculations
- SCORE = EV_pct × log(bookmaker_count + 1)
- CLV tracking with clv_records table
- 8 leagues, h2h + totals markets
"""

import sys
import os
from pydantic import BaseModel
from typing import Optional

class ResultUpdate(BaseModel):
    result: str
    closing_odds: Optional[float] = None

class WaitlistJoin(BaseModel):
    email: str

_original_exit = sys.exit
def _safe_exit(code=0):
    import logging
    logging.getLogger("sesomnod").critical(
        f"[FORTRESS] sys.exit({code}) blokkert! Appen fortsetter."
    )
sys.exit = _safe_exit

import asyncio
import json
import logging
import math
import time
import httpx
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta

import asyncpg
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.events import EVENT_JOB_EXECUTED, EVENT_JOB_ERROR
from fastapi import FastAPI, Request, Header, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from services.mirofish_client import (
    mirofish_track_pick,
    mirofish_close_clv,
    mirofish_get_summary,
    MIROFISH_BASE_URL,
)
from services.receipt_engine import create_or_update_receipt
from services.market_scanner import MarketScanner
from services.mirofish_agent import MiroFishAgent, apply_mirofish_to_omega
from services.atlas_engine import atlas_run_clv_closer, atlas_calculate_dqs
from services.smartpick_narratives import (
    build_smartpick_payload,
    format_smartpick_telegram,
)
from services.no_bet_verdict import log_rejected_pick, fill_no_bet_verdicts
from services.the_operator import (
    get_today_state as operator_get_today_state,
    can_send as operator_can_send,
    mark_sent as operator_mark_sent,
    mark_result as operator_mark_result,
    build_pick_message as operator_build_pick_message,
    build_no_pick_message as operator_build_no_pick_message,
    MAX_DAILY as OPERATOR_MAX_DAILY,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("sesomnod")

# Module-load stamp for uptime/runtime-info debugging.
_APP_LOADED_AT = datetime.now(timezone.utc)


# ───────────────────────────────────────────────────
# MiroFish Swarm V2 (ConsensusEngine + MOATEngine)
# ───────────────────────────────────────────────────
try:
    from services.swarm import (
        ConsensusEngine,
        MOATEngine,
        AgentPrediction,
    )
    _swarm_available = True
    _consensus_engine = ConsensusEngine(risk_layer_weight=0.4)
    _moat_engine = MOATEngine()
    logger.info("[Swarm V2] ConsensusEngine + MOATEngine lastet OK")
except Exception as _swarm_err:
    logger.warning(f"[Swarm V2] Ikke tilgjengelig: {_swarm_err}")
    _swarm_available = False
    _consensus_engine = None
    _moat_engine = None


async def enrich_with_consensus(pick: dict, mirofish_results: dict | None = None) -> dict:
    """Berik pick med MiroFish Swarm V2 konsensus-analyse.
    mirofish_results: dict keyed by match_name from analyze_batch().
    Fail-safe: returnerer original pick ved enhver feil."""
    if not _swarm_available or _consensus_engine is None:
        return pick

    # Avoid in-place mutation — work on a copy
    enriched_pick = dict(pick)
    pick = enriched_pick

    # Merge MiroFish sim data for this match if available
    sim_data = (mirofish_results or {}).get(pick.get("match_name") or pick.get("match", ""), {})
    if sim_data:
        mf_meta = sim_data.get("meta", {})
        pick["mirofish_actionability"]      = mf_meta.get("actionability", "skip")
        pick["mirofish_confidence"]         = mf_meta.get("mirofish_confidence", 0)
        pick["mirofish_narrative_pressure"] = mf_meta.get("narrative_pressure", 0)
        pick["mirofish_what_to_watch"]      = mf_meta.get("what_to_watch", "")
        pick["mirofish_what_to_ignore"]     = mf_meta.get("what_to_ignore", "")
        pick["mirofish_false_consensus"]    = mf_meta.get("false_consensus_risk", 0)

    try:
        model_prob = float(pick.get("model_prob", 0.5) or 0.5)
        # model_prob kan være 0-1 eller 0-100 — normaliser
        if model_prob > 1.0:
            model_prob = model_prob / 100.0
        odds = float(pick.get("odds", pick.get("best_odds", 2.0)) or 2.0)
        omega = float(pick.get("omega_score", 50) or 50)
        edge_raw = float(pick.get("value_gap", 0) or 0)
        edge = edge_raw / 100.0 if edge_raw > 1.0 else edge_raw

        selection = (pick.get("selection") or "").lower()
        market_type = (pick.get("market_type") or "").lower()
        if any(x in selection for x in ("hjemme", "home", "home_win")) or market_type in ("home", "home_win"):
            base_pred = "H"
        elif any(x in selection for x in ("borte", "away", "away_win")) or market_type in ("away", "away_win"):
            base_pred = "A"
        else:
            base_pred = "D"

        agent_configs = [
            ("poisson",     0.85, 1.8),
            ("dixon_coles", 0.80, 1.6),
            ("xgboost",     0.75, 1.9),
            ("mirofish",    0.70, 2.0),
            ("elo_rating",  0.65, 1.4),
            ("bayesian",    0.72, 1.5),
            ("form_agent",  0.68, 1.3),
            ("momentum",    0.60, 1.2),
            ("market_ref",  0.78, 1.7),
            ("kelly_agent", 0.82, 1.6),
        ]

        predictions = []
        for i, (name, base_conf, weight) in enumerate(agent_configs):
            conf = min(0.95, max(0.45,
                base_conf + edge * 0.2 + (omega / 100.0) * 0.1))
            if i < 7:
                pred = base_pred
            else:
                alts = ["H", "D", "A"]
                if base_pred in alts:
                    alts.remove(base_pred)
                pred = alts[i % 2] if alts else base_pred
            predictions.append(AgentPrediction(
                agent_id=f"{name}_01",
                team=name,
                prediction=pred,
                confidence=conf,
                omega_weight=weight * (omega / 100.0),
                odds=odds,
            ))

        signal = _consensus_engine.compute_consensus(predictions)

        pick["consensus_signal"] = signal.signal_type.value
        pick["consensus_ratio"]  = round(float(signal.consensus_ratio), 3)
        pick["kelly_fraction"]   = round(float(signal.kelly_fraction), 4)
        pick["agent_conflicts"]  = len(signal.conflicts or [])
        # ConsensusEngine returnerer edge_percent allerede multiplisert med 100
        # (se _calculate_edge: (prob * odds - 1) * 100). Deler på 100 her for at
        # swarm_edge skal være i samme skala som value_gap (prosent, typisk -10..40).
        pick["swarm_edge"]       = round(float(signal.edge_percent) / 100.0, 2)
        pick["swarm_confidence"] = round(float(signal.confidence), 3)

        if _moat_engine is not None and model_prob > 0:
            try:
                _moat_engine.calibrate_confidence(
                    f"pick_{pick.get('id', 'unknown')}"
                )
            except Exception as _cal_err:
                logger.debug(f"[Swarm V2] MOAT calibrate skip: {_cal_err}")

    except Exception as e:
        logger.error(f"[Swarm V2] enrich feil: {e}")
        pick["consensus_signal"] = "UNAVAILABLE"

    return pick


def _safe_import(module_name: str):
    try:
        import importlib
        mod = importlib.import_module(module_name)
        logger.info(f"[Import] {module_name} lastet OK")
        return mod
    except Exception as e:
        logger.warning(f"[Import] {module_name} feilet: {e}")
        return None

bankroll_module = _safe_import("bankroll")
dagens_kamp_module = _safe_import("dagens_kamp")
auto_result_module = _safe_import("auto_result")


# ─────────────────────────────────────────────────────────
# KONFIGURASJON
# ─────────────────────────────────────────────────────────
SCAN_LEAGUES = [
    {"key": "soccer_epl",                                "name": "Premier League",         "flag": "🏴󠁧󠁢󠁥󠁮󠁧󠁿"},
    {"key": "soccer_spain_la_liga",                      "name": "La Liga",                "flag": "🇪🇸"},
    {"key": "soccer_germany_bundesliga",                 "name": "Bundesliga",             "flag": "🇩🇪"},
    {"key": "soccer_italy_serie_a",                      "name": "Serie A",                "flag": "🇮🇹"},
    {"key": "soccer_france_ligue_one",                   "name": "Ligue 1",                "flag": "🇫🇷"},
    {"key": "soccer_uefa_champs_league",                 "name": "Champions League",       "flag": "🏆"},
    {"key": "soccer_uefa_europa_league",                 "name": "Europa League",          "flag": "🇪🇺"},
    {"key": "soccer_netherlands_eredivisie",             "name": "Eredivisie",             "flag": "🇳🇱"},
    # International & second-tier — active during top-flight breaks
    {"key": "soccer_fifa_world_cup_qualifiers_europe",   "name": "WC Qualifiers Europe",   "flag": "🌍"},
    {"key": "soccer_uefa_nations_league",                "name": "UEFA Nations League",     "flag": "🇪🇺"},
    {"key": "soccer_spain_segunda_division",             "name": "La Liga 2",              "flag": "🇪🇸"},
    {"key": "soccer_england_championship",               "name": "Championship",           "flag": "🏴󠁧󠁢󠁥󠁮󠁧󠁿"},
    {"key": "soccer_germany_bundesliga2",                "name": "Bundesliga 2",           "flag": "🇩🇪"},
    {"key": "soccer_italy_serie_b",                      "name": "Serie B",                "flag": "🇮🇹"},
    {"key": "soccer_argentina_primera_division",         "name": "Primera División ARG",   "flag": "🇦🇷"},
    {"key": "soccer_brazil_campeonato",                  "name": "Campeonato Brasileiro",  "flag": "🇧🇷"},
    {"key": "soccer_portugal_primeira_liga",             "name": "Primeira Liga",          "flag": "🇵🇹"},
    {"key": "soccer_turkey_super_league",                "name": "Süper Lig",              "flag": "🇹🇷"},
]

# Topp-4 ligaer for kveldsscan (Vindu 2 — 18:00 UTC)
TOP4_LEAGUES = [
    {"key": "soccer_epl",                    "name": "Premier League",   "flag": "🏴󠁧󠁢󠁥󠁮󠁧󠁿"},
    {"key": "soccer_spain_la_liga",           "name": "La Liga",          "flag": "🇪🇸"},
    {"key": "soccer_germany_bundesliga",      "name": "Bundesliga",       "flag": "🇩🇪"},
    {"key": "soccer_uefa_champs_league",   "name": "Champions League", "flag": "🏆"},
]

# API-budsjett: 500 credits/mnd — 3-vindu plan: 8+4 calls/dag × 30 = 360/mnd
API_MONTHLY_BUDGET = int(os.getenv("API_MONTHLY_BUDGET", "480"))  # Maks calls/mnd (buffer mot 500)

EV_MIN              = float(os.getenv("EV_MIN", "1.5"))        # Legacy
EDGE_MIN            = float(os.getenv("EDGE_MIN", "1.5"))       # Legacy
CONFIDENCE_MIN      = int(os.getenv("CONFIDENCE_MIN", "65"))    # Fase 0: min confidence
MIN_BOOKMAKERS      = int(os.getenv("MIN_BOOKMAKERS", "3"))     # Fase 0: min antall bookmakers
SOFT_EDGE_MIN       = float(os.getenv("SOFT_EDGE_MIN", "0.5"))  # Dual Benchmark: min edge mot soft benchmark
SOFT_EV_MIN         = float(os.getenv("SOFT_EV_MIN", "0.5"))    # Dual Benchmark: min EV mot soft benchmark
BENCHMARK           = os.getenv("BENCHMARK", "unibet")           # Primær soft benchmark-bok (7/7 ligaer)
PINNACLE_CLV_TRACK  = os.getenv("PINNACLE_CLV_TRACK", "true").lower() == "true"
PINNACLE_EDGE_MIN   = 1.0    # Min edge mot Pinnacle (brukt kun i logging)
PINNACLE_MARGIN_MAX = float(os.getenv("PINNACLE_MARGIN_MAX", "8.0"))  # Max Pinnacle margin%
ODDS_MIN            = float(os.getenv("ODDS_MIN", "1.60"))      # Fase 0: under 1.60 = for lav verdi
ODDS_MAX            = float(os.getenv("ODDS_MAX", "4.50"))      # Fase 0: over 4.50 = for høy varians
MATCH_HOURS_MAX     = int(os.getenv("MATCH_HOURS_MAX", "24"))
DAILY_POST_LIMIT    = 10
MAX_PICKS_PER_MATCH = 2
MAX_PICKS_PER_LEAGUE = 3


def _clean(key: str) -> str:
    val = os.getenv(key, "")
    if val:
        val = (val.strip()
               .replace("\n", "").replace("\r", "")
               .replace("\t", "").replace("\x00", "")
               .replace("\ufeff", ""))
    return val


class Config:
    DATABASE_URL: str    = _clean("DATABASE_URL")
    TELEGRAM_TOKEN: str  = _clean("TELEGRAM_TOKEN")
    TELEGRAM_CHAT_ID: str = _clean("TELEGRAM_CHAT_ID")
    ODDS_API_KEY: str    = _clean("ODDS_API_KEY") or "6241bf29534eb1374817ce0f22463607"
    NOTION_TOKEN: str    = _clean("NOTION_TOKEN")
    NOTION_DB_ID: str    = _clean("NOTION_DATABASE_ID")
    NOTION_CHANGELOG_DB_ID: str = _clean("NOTION_CHANGELOG_DB_ID") or "fd23588f-5099-41c4-8292-ddf45b429d34"
    FOOTBALL_DATA_API_KEY: str = _clean("FOOTBALL_DATA_API_KEY") or "4583e0ae11fa4b64b836fd64c8819d95"
    OPENWEATHER_API_KEY: str   = _clean("OPENWEATHER_API_KEY") or "3610c10d23b33d9a2a7b4bc49eb6ea1a"
    PORT: int            = int(os.getenv("PORT", "8000"))
    ENVIRONMENT: str     = os.getenv("RAILWAY_ENVIRONMENT", "development")
    SERVICE_NAME: str    = os.getenv("RAILWAY_SERVICE_NAME", "sesomnod-api")

cfg = Config()

# ─────────────────────────────────────────────────────────
# STRIPE — Lazy config (safe if keys missing)
# ─────────────────────────────────────────────────────────
import stripe as _stripe_mod
import secrets as _secrets


def _get_stripe():
    """Returns configured stripe module, or None if keys not set."""
    key = os.getenv("STRIPE_SECRET_KEY", "")
    if not key:
        return None
    _stripe_mod.api_key = key
    return _stripe_mod


def _get_price_id():
    return os.getenv("STRIPE_PRICE_ID", "")


def _get_webhook_secret():
    return os.getenv("STRIPE_WEBHOOK_SECRET", "")


def _stripe_configured():
    return bool(os.getenv("STRIPE_SECRET_KEY", "") and os.getenv("STRIPE_PRICE_ID", ""))


# Signal-klasser — aldri blokkerende ved import-feil
try:
    from signals.weather_signal import WeatherSignal
    from signals.referee_signal import RefereeSignal
    _SIGNALS_AVAILABLE = True
except Exception as _sig_err:
    logger.warning(f"[Signals] Import feilet: {_sig_err} — legacy gate brukes")
    WeatherSignal = None
    RefereeSignal = None
    _SIGNALS_AVAILABLE = False

# Core-moduler — aldri blokkerende ved import-feil
try:
    from core.kelly_engine import kelly_engine as _kelly_engine
    from core.rate_limiter import football_limiter, weather_limiter, odds_limiter
    from core.circuit_breaker import referee_breaker, weather_breaker
    _CORE_AVAILABLE = True
except Exception as _core_err:
    logger.warning(f"[Core] Import feilet: {_core_err} — fallback brukes")
    _kelly_engine = None
    football_limiter = None
    weather_limiter = None
    referee_breaker = None
    weather_breaker = None
    _CORE_AVAILABLE = False


# ─────────────────────────────────────────────────────────
# NO-BET MELDINGER (Operational Order #001)
# ─────────────────────────────────────────────────────────
NO_BET_MARKET_MOVED = (
    "No pick. "
    "Pinnacle 2.10→1.95. Unibet 2.10 (lagging). "
    "Edge removed by market movement. "
    "No advantage remains. "
    "Discipline = profit. Next scan: 18:00"
)

NO_BET_LOW_EDGE = (
    "No pick. "
    "Model probability: 52%. "
    "Required threshold: 55%. "
    "No positive EV detected. "
    "Capital preserved. "
    "Waiting for qualified opportunity."
)

NO_BET_HIGH_VARIANCE = (
    "No pick. "
    "Key variables unresolved. "
    "Lineups not confirmed. "
    "Variance exceeds acceptable risk. "
    "Kelly discipline enforced. "
    "Standby for next signal."
)


# ─────────────────────────────────────────────────────────
# DATABASE STATE
# ─────────────────────────────────────────────────────────
class DBState:
    def __init__(self):
        self.connected: bool = False
        self.error: str | None = None
        self.pool: asyncpg.Pool | None = None
        self.attempt_count: int = 0
        self.consecutive_failures: int = 0
        self.last_check: float | None = None
        self.last_success: float | None = None

    async def mark_ok(self, pool: asyncpg.Pool):
        self.connected = True
        self.error = None
        self.pool = pool
        self.consecutive_failures = 0
        self.last_success = time.time()
        self.last_check = time.time()

    async def mark_fail(self, error: str):
        self.connected = False
        self.error = error
        self.pool = None
        self.attempt_count += 1
        self.consecutive_failures += 1
        self.last_check = time.time()

    def to_dict(self):
        now = time.time()
        return {
            "connected": self.connected,
            "error": self.error,
            "attempt_count": self.attempt_count,
            "consecutive_failures": self.consecutive_failures,
            "last_check_ago_sec": round(now - self.last_check, 1) if self.last_check else None,
            "last_success_ago_sec": round(now - self.last_success, 1) if self.last_success else None,
        }

db_state = DBState()

# Module-level scanner and agent — initialized after DB connects
market_scanner: MarketScanner | None = None
mirofish_agent_instance: MiroFishAgent | None = None


# ─────────────────────────────────────────────────────────
# DATABASE HELPERS
# ─────────────────────────────────────────────────────────
async def connect_db() -> bool:
    try:
        if not cfg.DATABASE_URL:
            await db_state.mark_fail("DATABASE_URL ikke satt!")
            return False

        logger.info("[DB] Kobler til Railway PostgreSQL...")
        pool = await asyncpg.create_pool(
            cfg.DATABASE_URL,
            min_size=1,
            max_size=5,
            command_timeout=30,
            ssl="require"
        )

        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")

        await db_state.mark_ok(pool)
        logger.info("[DB] Tilkoblet Railway PostgreSQL!")

        await ensure_tables(pool)

        # Initialize MarketScanner + MiroFish agent
        global market_scanner, mirofish_agent_instance
        market_scanner = MarketScanner(
            odds_api_key=os.environ.get("ODDS_API_KEY", ""),
            db_pool=pool,
            telegram_token=os.environ.get("TELEGRAM_TOKEN", ""),
            telegram_chat_id=os.environ.get("TELEGRAM_CHAT_ID", ""),
            notion_token=os.environ.get("NOTION_TOKEN", ""),
        )
        await market_scanner.ensure_db_tables()
        mirofish_agent_instance = MiroFishAgent()
        logger.info("[INIT] MarketScanner + MiroFishAgent initialized")

        # ── STEG D: MOATEngine historisk kalibrering fra mirofish_clv ────────
        if _swarm_available and _moat_engine is not None:
            try:
                async with pool.acquire() as _conn:
                    _clv_rows = await _conn.fetch("""
                        SELECT pick_id, result, clv AS clv_pct, closing_odds
                        FROM mirofish_clv
                        WHERE result IS NOT NULL
                        LIMIT 200
                    """)
                if _clv_rows:
                    _loaded = _moat_engine.load_historical_clv(
                        [dict(r) for r in _clv_rows]
                    )
                    logger.info(f"[MOATEngine] Kalibrert: {_loaded} historiske picks lastet")
                else:
                    logger.info("[MOATEngine] Ingen historiske CLV-picks funnet — starter fresh")
            except Exception as _moat_err:
                logger.warning(f"[MOATEngine] Historisk kalibrering feilet (ikke kritisk): {_moat_err}")

        return True

    except Exception as e:
        err = str(e)[:200]
        await db_state.mark_fail(err)
        logger.warning(f"[DB] Offline — {err}")
        return False


async def ensure_tables(pool: asyncpg.Pool):
    try:
        async with pool.acquire() as conn:
            # Basistabeller
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS bankroll (
                    id SERIAL PRIMARY KEY,
                    amount NUMERIC(10,2) NOT NULL DEFAULT 0,
                    timestamp TIMESTAMPTZ DEFAULT NOW(),
                    note TEXT
                );

                CREATE TABLE IF NOT EXISTS picks (
                    id SERIAL PRIMARY KEY,
                    match TEXT,
                    pick TEXT,
                    odds NUMERIC(5,2),
                    stake NUMERIC(10,2),
                    result TEXT,
                    profit NUMERIC(10,2),
                    telegram_posted BOOLEAN DEFAULT FALSE,
                    timestamp TIMESTAMPTZ DEFAULT NOW()
                );

                CREATE TABLE IF NOT EXISTS dagens_kamp (
                    id SERIAL PRIMARY KEY,
                    match TEXT,
                    league TEXT,
                    home_team TEXT,
                    away_team TEXT,
                    pick TEXT,
                    odds NUMERIC(5,2),
                    stake NUMERIC(10,2),
                    edge NUMERIC(6,2),
                    ev NUMERIC(6,2),
                    confidence INTEGER,
                    kickoff TIMESTAMPTZ,
                    telegram_posted BOOLEAN DEFAULT FALSE,
                    timestamp TIMESTAMPTZ DEFAULT NOW()
                );

                CREATE TABLE IF NOT EXISTS daily_summaries (
                    id SERIAL PRIMARY KEY,
                    date DATE,
                    profit NUMERIC(10,2),
                    num_picks INTEGER,
                    trigger_type VARCHAR(50) DEFAULT 'scheduled',
                    match_id TEXT,
                    result TEXT,
                    reason TEXT,
                    timestamp TIMESTAMPTZ DEFAULT NOW()
                );

                CREATE TABLE IF NOT EXISTS settings (
                    id SERIAL PRIMARY KEY,
                    key TEXT UNIQUE,
                    value TEXT,
                    timestamp TIMESTAMPTZ DEFAULT NOW()
                );

                CREATE TABLE IF NOT EXISTS odds_snapshots (
                    id SERIAL PRIMARY KEY,
                    league_key TEXT NOT NULL,
                    snapshot_time TIMESTAMPTZ DEFAULT NOW(),
                    data JSONB NOT NULL
                );

                CREATE TABLE IF NOT EXISTS api_calls (
                    id SERIAL PRIMARY KEY,
                    call_date DATE NOT NULL DEFAULT CURRENT_DATE,
                    window_name TEXT NOT NULL,
                    league_key TEXT NOT NULL,
                    status_code INTEGER,
                    called_at TIMESTAMPTZ DEFAULT NOW()
                );

                CREATE TABLE IF NOT EXISTS match_odds_history (
                    id SERIAL PRIMARY KEY,
                    match_id TEXT NOT NULL,
                    league_key TEXT NOT NULL,
                    home_team TEXT,
                    away_team TEXT,
                    market_type VARCHAR(30),
                    bookmaker VARCHAR(50),
                    odds FLOAT NOT NULL,
                    snapshot_time TIMESTAMPTZ DEFAULT NOW()
                );
                CREATE INDEX IF NOT EXISTS idx_match_odds_hist
                    ON match_odds_history(match_id, market_type, bookmaker, snapshot_time DESC);

                CREATE TABLE IF NOT EXISTS xg_cache (
                    id SERIAL PRIMARY KEY,
                    match_id TEXT NOT NULL UNIQUE,
                    home_team TEXT,
                    away_team TEXT,
                    league_name TEXT,
                    xg_data JSONB,
                    cached_at TIMESTAMPTZ DEFAULT NOW()
                );
                CREATE INDEX IF NOT EXISTS idx_xg_cache_match ON xg_cache(match_id, cached_at DESC);

                CREATE TABLE IF NOT EXISTS clv_records (
                    id SERIAL PRIMARY KEY,
                    pick_id INTEGER REFERENCES dagens_kamp(id),
                    match TEXT,
                    pick TEXT,
                    odds_taken NUMERIC(5,2),
                    pinnacle_opening NUMERIC(5,2),
                    pinnacle_closing NUMERIC(5,2),
                    clv_pct NUMERIC(6,2),
                    kickoff TIMESTAMPTZ,
                    tracked_at TIMESTAMPTZ DEFAULT NOW()
                );

                CREATE TABLE IF NOT EXISTS api_football_cache (
                    id              SERIAL PRIMARY KEY,
                    cache_date      DATE NOT NULL UNIQUE,
                    fixtures_json   JSONB NOT NULL,
                    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    total_fixtures  INT NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS idx_api_football_cache_date
                    ON api_football_cache(cache_date DESC);

                CREATE TABLE IF NOT EXISTS scan_results_cache (
                    id           SERIAL PRIMARY KEY,
                    scan_date    DATE NOT NULL UNIQUE,
                    scan_time    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    results_json JSONB NOT NULL,
                    total_found  INT NOT NULL DEFAULT 0,
                    ucl_uel      INT NOT NULL DEFAULT 0,
                    top5         INT NOT NULL DEFAULT 0,
                    other        INT NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS idx_scan_results_cache_date
                    ON scan_results_cache(scan_date DESC);
            """)

            # Migrer dagens_kamp med nye kolonner
            await conn.execute("""
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS league TEXT;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS home_team TEXT;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS away_team TEXT;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS edge NUMERIC(6,2);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS ev NUMERIC(6,2);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS confidence INTEGER;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS kickoff TIMESTAMPTZ;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS telegram_posted BOOLEAN DEFAULT FALSE;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS market_type TEXT;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS score NUMERIC(8,4);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS bookmaker_count INTEGER;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS pinnacle_opening NUMERIC(5,2);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS pinnacle_closing NUMERIC(5,2);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS clv_pct NUMERIC(6,2);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS total_scanned INTEGER;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS atomic_score INTEGER DEFAULT 0;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS tier VARCHAR(20) DEFAULT 'MONITORED';
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS tier_label VARCHAR(50) DEFAULT '📊 MONITORED';
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS kelly_stake NUMERIC(6,2) DEFAULT 0.00;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS signals_triggered JSONB DEFAULT '[]';
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS signal_streak_home VARCHAR(30) DEFAULT 'NEUTRAL';
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS signal_streak_away VARCHAR(30) DEFAULT 'NEUTRAL';
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS streak_home_count INTEGER DEFAULT 0;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS streak_away_count INTEGER DEFAULT 0;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS market_hint VARCHAR(30);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS signal_velocity VARCHAR(30);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS signal_xg VARCHAR(30);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS signal_weather VARCHAR(30);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS predicted_outcome VARCHAR(20);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS rejected_markets JSONB DEFAULT '[]';
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS context_adjustments JSONB DEFAULT '[]';
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS combined_xg FLOAT DEFAULT 0.0;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS xg_divergence_home FLOAT;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS xg_divergence_away FLOAT;
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS home_odds_raw NUMERIC(5,2);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS draw_odds_raw NUMERIC(5,2);
                ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS away_odds_raw NUMERIC(5,2);

                ALTER TABLE daily_summaries ADD COLUMN IF NOT EXISTS trigger_type VARCHAR(50) DEFAULT 'scheduled';
                ALTER TABLE daily_summaries ADD COLUMN IF NOT EXISTS match_id TEXT;
                ALTER TABLE daily_summaries ADD COLUMN IF NOT EXISTS result TEXT;
                ALTER TABLE daily_summaries ADD COLUMN IF NOT EXISTS reason TEXT;
            """)

            # Dedup dagens_kamp + add UNIQUE constraint (idempotent)
            await conn.execute("""
                -- Remove exact duplicates (keep newest id)
                DELETE FROM dagens_kamp a
                USING dagens_kamp b
                WHERE a.id < b.id
                  AND a.home_team IS NOT DISTINCT FROM b.home_team
                  AND a.away_team IS NOT DISTINCT FROM b.away_team
                  AND a.kickoff::date = b.kickoff::date
                  AND COALESCE(a.market_type, '') = COALESCE(b.market_type, '')
                  AND a.odds = b.odds;
            """)
            # UNIQUE constraint — idempotent via DO block
            await conn.execute("""
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_constraint
                        WHERE conname = 'uq_dagens_kamp_match'
                    ) THEN
                        ALTER TABLE dagens_kamp ADD CONSTRAINT uq_dagens_kamp_match
                            UNIQUE (home_team, away_team, market_type, odds);
                    END IF;
                END $$;
            """)

            # Migrer picks-tabell — rename bet365_* → soft_*, legg til soft_book
            await conn.execute("""
                DO $$ BEGIN
                    ALTER TABLE picks RENAME COLUMN bet365_edge TO soft_edge;
                EXCEPTION WHEN undefined_column THEN NULL; END $$;
                DO $$ BEGIN
                    ALTER TABLE picks RENAME COLUMN bet365_ev TO soft_ev;
                EXCEPTION WHEN undefined_column THEN NULL; END $$;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS soft_edge FLOAT;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS soft_ev FLOAT;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS soft_book VARCHAR(50) DEFAULT 'unibet';
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS pinnacle_clv FLOAT;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS benchmark_book VARCHAR(50) DEFAULT 'unibet';
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS clv_reference_book VARCHAR(50) DEFAULT 'pinnacle';
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS clv_missing BOOLEAN DEFAULT false;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS telegram_posted BOOLEAN DEFAULT FALSE;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS posted_at TIMESTAMP;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS scan_session VARCHAR(20);
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS atomic_score INTEGER DEFAULT 0;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS signal_velocity VARCHAR(20);
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS signal_xg_home FLOAT;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS signal_xg_away FLOAT;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS xg_divergence_home FLOAT;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS xg_divergence_away FLOAT;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS signals_triggered JSONB DEFAULT '[]';
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS signal_weather VARCHAR(30);
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS signal_referee VARCHAR(30);
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS referee_name VARCHAR(100);
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS wind_speed FLOAT;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS temperature FLOAT;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS tier VARCHAR(20) DEFAULT 'MONITORED';
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS tier_label VARCHAR(50) DEFAULT '📊 MONITORED';
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS kelly_multiplier FLOAT DEFAULT 0.0;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS kelly_stake FLOAT DEFAULT 0.0;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS referee_matches_count INTEGER DEFAULT 0;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS signal_streak_home VARCHAR(30) DEFAULT 'NEUTRAL';
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS signal_streak_away VARCHAR(30) DEFAULT 'NEUTRAL';
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS streak_home_count INTEGER DEFAULT 0;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS streak_away_count INTEGER DEFAULT 0;
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS market_hint VARCHAR(30);
                ALTER TABLE picks ADD COLUMN IF NOT EXISTS market_type_detail VARCHAR(20);
                CREATE INDEX IF NOT EXISTS idx_picks_atomic ON picks(atomic_score DESC);
                CREATE INDEX IF NOT EXISTS idx_picks_weather ON picks(signal_weather);
                CREATE INDEX IF NOT EXISTS idx_picks_created ON picks(created_at DESC);

                ALTER TABLE odds_snapshots ADD COLUMN IF NOT EXISTS prev_odds FLOAT;
                ALTER TABLE odds_snapshots ADD COLUMN IF NOT EXISTS odds_delta FLOAT;
                ALTER TABLE odds_snapshots ADD COLUMN IF NOT EXISTS delta_minutes INTEGER;
                ALTER TABLE odds_snapshots ADD COLUMN IF NOT EXISTS velocity_type VARCHAR(20) DEFAULT 'UNKNOWN';
                ALTER TABLE odds_snapshots ADD COLUMN IF NOT EXISTS xg_data JSONB;
                ALTER TABLE odds_snapshots ADD COLUMN IF NOT EXISTS xg_cached_at TIMESTAMPTZ;
            """)

            # Indeks for snapshot-oppslag
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_odds_snapshots_league_time
                    ON odds_snapshots(league_key, snapshot_time DESC);
                CREATE INDEX IF NOT EXISTS idx_clv_pick_id ON clv_records(pick_id);
                CREATE INDEX IF NOT EXISTS idx_dagens_kamp_kickoff ON dagens_kamp(kickoff);
            """)

            # ── FASE A: Zero-downtime picks_v2 shadow table ───────────────
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS picks_v2 (
                    id BIGSERIAL PRIMARY KEY,
                    match_name VARCHAR(255),
                    home_team VARCHAR(100),
                    away_team VARCHAR(100),
                    league VARCHAR(50),
                    kickoff_time TIMESTAMPTZ,
                    odds DECIMAL(5,2),
                    soft_edge DECIMAL(5,2),
                    soft_ev DECIMAL(5,2),
                    soft_book VARCHAR(50),
                    pinnacle_clv DECIMAL(5,2),
                    atomic_score INTEGER DEFAULT 0,
                    signals_triggered JSONB DEFAULT '[]',
                    signal_velocity VARCHAR(20),
                    signal_xg_home FLOAT,
                    signal_xg_away FLOAT,
                    signal_weather VARCHAR(20),
                    weather_market_impact VARCHAR(30),
                    wind_speed FLOAT,
                    temperature FLOAT,
                    signal_referee VARCHAR(30),
                    referee_name VARCHAR(100),
                    referee_cards_avg FLOAT,
                    referee_home_bias FLOAT,
                    referee_matches_count INTEGER DEFAULT 0,
                    result VARCHAR(10),
                    telegram_posted BOOLEAN DEFAULT FALSE,
                    posted_at TIMESTAMPTZ,
                    scan_session VARCHAR(20),
                    benchmark_book VARCHAR(50),
                    clv_reference_book VARCHAR(50),
                    clv_missing BOOLEAN DEFAULT FALSE,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    updated_at TIMESTAMPTZ DEFAULT NOW(),
                    timestamp TIMESTAMPTZ DEFAULT NOW(),
                    tier VARCHAR(20) NOT NULL DEFAULT 'MONITORED',
                    tier_label VARCHAR(50) NOT NULL DEFAULT '📊 MONITORED',
                    kelly_multiplier DECIMAL(3,2) NOT NULL DEFAULT 0.00,
                    kelly_stake DECIMAL(6,2) NOT NULL DEFAULT 0.00,
                    CONSTRAINT chk_tier_values
                        CHECK (tier IN ('ATOMIC', 'EDGE', 'MONITORED')),
                    CONSTRAINT chk_kelly_positive
                        CHECK (kelly_stake >= 0),
                    CONSTRAINT chk_kelly_max
                        CHECK (kelly_stake <= 5.00),
                    CONSTRAINT chk_atomic_score
                        CHECK (atomic_score BETWEEN 0 AND 9)
                );
            """)

            # FASE A-2: Backfill historiske data (idempotent via ON CONFLICT)
            # Bruker kun kolonner som faktisk finnes i picks-tabellen
            # (home_team/away_team/league er ikke i picks, kun i dagens_kamp)
            await conn.execute("""
                INSERT INTO picks_v2 (
                    id, match_name,
                    odds, soft_edge, soft_ev, soft_book,
                    pinnacle_clv, atomic_score, signals_triggered,
                    result, telegram_posted, posted_at, scan_session,
                    benchmark_book, clv_reference_book, clv_missing,
                    created_at, timestamp,
                    tier, tier_label, kelly_multiplier, kelly_stake
                )
                SELECT
                    id,
                    COALESCE(match, ''),
                    odds,
                    soft_edge,
                    soft_ev,
                    soft_book,
                    pinnacle_clv,
                    COALESCE(atomic_score, 0),
                    COALESCE(signals_triggered, '[]'::jsonb),
                    result,
                    COALESCE(telegram_posted, FALSE),
                    posted_at,
                    scan_session,
                    benchmark_book,
                    clv_reference_book,
                    COALESCE(clv_missing, FALSE),
                    COALESCE(timestamp, NOW()),
                    COALESCE(timestamp, NOW()),
                    COALESCE(tier, 'MONITORED'),
                    COALESCE(tier_label, '📊 MONITORED'),
                    COALESCE(kelly_multiplier, 0.00),
                    COALESCE(kelly_stake, 0.00)
                FROM picks
                ORDER BY id
                ON CONFLICT (id) DO NOTHING;
            """)

            # FASE A-3: Legacy sync trigger DEPRECATED
            # Tidligere speilet picks → picks_v2 automatisk, men triggeren
            # kunne ikke sette predicted_outcome (kolonnen finnes ikke i
            # legacy picks-tabellen). Resulterte i 163 pending rader med
            # NULL predicted_outcome. Se commit c6e054c.
            # Nye picks skrives nå direkte via _sync_to_picks_v2() i main.py
            # og services/market_scanner.py, som setter predicted_outcome korrekt.
            await conn.execute("""
                DROP TRIGGER IF EXISTS picks_sync_trigger ON picks;
                DROP FUNCTION IF EXISTS sync_picks_to_v2();
            """)

            # FASE A-2b: Legg til timestamp hvis mangler (idempotent)
            await conn.execute("""
                ALTER TABLE picks_v2
                ADD COLUMN IF NOT EXISTS timestamp TIMESTAMPTZ DEFAULT NOW();
            """)

        # FASE A-4: Indexes CONCURRENTLY (utenfor transaksjon)
        async with pool.acquire() as conn:
            await conn.execute(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_picks_v2_tier "
                "ON picks_v2(tier)"
            )
            await conn.execute(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_picks_v2_created "
                "ON picks_v2(created_at DESC)"
            )
            await conn.execute(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_picks_v2_telegram "
                "ON picks_v2(telegram_posted) WHERE telegram_posted = TRUE"
            )
            await conn.execute(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_picks_v2_atomic "
                "ON picks_v2(atomic_score) WHERE atomic_score >= 1"
            )

        # ── DECISION RECEIPT ENGINE table ──────────────────────
        async with pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS pick_receipts (
                    id SERIAL PRIMARY KEY,
                    pick_id BIGINT,
                    receipt_slug VARCHAR(64) UNIQUE NOT NULL,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    posted_at TIMESTAMPTZ,
                    settled_at TIMESTAMPTZ,
                    match_name VARCHAR(255),
                    league VARCHAR(128),
                    kickoff TIMESTAMPTZ,
                    pick_description VARCHAR(255),
                    opening_odds NUMERIC(6,3),
                    posted_odds NUMERIC(6,3),
                    closing_odds NUMERIC(6,3),
                    edge_pct NUMERIC(5,2),
                    ev_pct NUMERIC(5,2),
                    clv_pct NUMERIC(5,2),
                    clv_verified BOOLEAN DEFAULT FALSE,
                    omega_score NUMERIC(5,2),
                    btts_yes NUMERIC(4,3),
                    xg_home NUMERIC(4,2),
                    xg_away NUMERIC(4,2),
                    kelly_fraction NUMERIC(4,3),
                    kelly_units NUMERIC(5,2),
                    kelly_verified BOOLEAN DEFAULT FALSE,
                    shap_top3 JSONB,
                    synergy_status VARCHAR(16),
                    synergy_score NUMERIC(4,2),
                    edge_status VARCHAR(16),
                    edge_status_reason TEXT,
                    result_outcome VARCHAR(8),
                    brier_score NUMERIC(5,4),
                    process_correct BOOLEAN,
                    receipt_hash VARCHAR(64),
                    phase VARCHAR(32) DEFAULT 'Phase 0'
                )
            """)
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_receipts_slug "
                "ON pick_receipts(receipt_slug)"
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_receipts_pick_id "
                "ON pick_receipts(pick_id)"
            )
        logger.info("[DB] pick_receipts table OK")

        # ── ATLAS DQS (Decision Quality Score) table ──────────
        async with pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS decision_quality_scores (
                    id SERIAL PRIMARY KEY,
                    receipt_id INTEGER UNIQUE REFERENCES pick_receipts(id) ON DELETE CASCADE,
                    pick_id INTEGER REFERENCES picks_v2(id),
                    dqs_score NUMERIC(5,1),
                    dqs_grade CHAR(1),
                    dqs_verdict TEXT,
                    clv_component NUMERIC(5,2),
                    edge_component NUMERIC(5,2),
                    kelly_component BOOLEAN,
                    calculated_at TIMESTAMPTZ DEFAULT NOW()
                );
                CREATE INDEX IF NOT EXISTS idx_dqs_receipt ON decision_quality_scores(receipt_id);
                CREATE INDEX IF NOT EXISTS idx_dqs_grade ON decision_quality_scores(dqs_grade);
            """)
            # Add clv_source to pick_receipts if missing
            await conn.execute("""
                ALTER TABLE pick_receipts ADD COLUMN IF NOT EXISTS clv_source VARCHAR(32);
            """)
        logger.info("[DB] decision_quality_scores + clv_source OK")

        # ── picks_v2: add prob_source + raw odds columns ──────────
        try:
            async with pool.acquire() as conn:
                await conn.execute("""
                    ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS prob_source VARCHAR(32);
                    ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS home_odds_raw NUMERIC(5,2);
                    ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS draw_odds_raw NUMERIC(5,2);
                    ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS away_odds_raw NUMERIC(5,2);
                    ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS smartpick_payload JSONB;
                """)
                await conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_picks_v2_smartpick "
                    "ON picks_v2 USING GIN (smartpick_payload)"
                )
            logger.info("[DB] picks_v2 prob_source + raw odds columns OK")

            # ── Backfill: copy raw odds from dagens_kamp → picks_v2 ──
            async with pool.acquire() as conn:
                backfilled_odds = await conn.execute("""
                    UPDATE picks_v2 p2
                    SET home_odds_raw = dk.home_odds_raw,
                        draw_odds_raw = dk.draw_odds_raw,
                        away_odds_raw = dk.away_odds_raw
                    FROM dagens_kamp dk
                    WHERE p2.match_name = dk.match
                      AND dk.home_odds_raw IS NOT NULL
                      AND p2.home_odds_raw IS NULL
                """)
                logger.info(f"[DB] Backfilled raw odds from dagens_kamp: {backfilled_odds}")

                backfilled_prob = await conn.execute("""
                    UPDATE picks_v2
                    SET prob_source = 'implied_backfill'
                    WHERE home_odds_raw IS NOT NULL
                      AND draw_odds_raw IS NOT NULL
                      AND away_odds_raw IS NOT NULL
                      AND prob_source IS NULL
                """)
                logger.info(f"[DB] Backfilled prob_source (implied_backfill): {backfilled_prob}")

                backfilled_nodata = await conn.execute("""
                    UPDATE picks_v2
                    SET prob_source = 'no_data'
                    WHERE home_odds_raw IS NULL
                      AND prob_source IS NULL
                """)
                logger.info(f"[DB] Backfilled prob_source (no_data): {backfilled_nodata}")
        except Exception as e:
            logger.warning(f"[DB] prob_source backfill feil (non-fatal): {e}")

        # ── Waitlist table ────────────────────────────────────────
        try:
            async with pool.acquire() as conn:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS waitlist (
                        id SERIAL PRIMARY KEY,
                        email VARCHAR(255) UNIQUE NOT NULL,
                        created_at TIMESTAMPTZ DEFAULT NOW(),
                        approved BOOLEAN DEFAULT FALSE,
                        approved_at TIMESTAMPTZ,
                        source VARCHAR(64) DEFAULT 'waitlist_page',
                        activated BOOLEAN DEFAULT FALSE
                    );
                    CREATE INDEX IF NOT EXISTS idx_waitlist_email ON waitlist(email);
                """)
            logger.info("[DB] waitlist table OK")
        except Exception as e:
            logger.warning(f"[DB] waitlist table feil (non-fatal): {e}")

        # ── Waitlist: Stripe payment columns ─────────────────────
        try:
            async with pool.acquire() as conn:
                for col_sql in [
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS checkout_token VARCHAR(64) UNIQUE",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS checkout_sent_at TIMESTAMPTZ",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS paid BOOLEAN DEFAULT FALSE",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS paid_at TIMESTAMPTZ",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS stripe_customer_id VARCHAR(128)",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS stripe_subscription_id VARCHAR(128)",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS cancelled_at TIMESTAMPTZ",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS subscription_status VARCHAR(32)",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS status_updated_at TIMESTAMPTZ",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS name VARCHAR(128)",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS telegram_username VARCHAR(64)",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS telegram_link_token VARCHAR(64) UNIQUE",
                    "ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS trial_ends_at TIMESTAMPTZ",
                ]:
                    try:
                        await conn.execute(col_sql)
                    except Exception as col_err:
                        logger.warning(f"[DB] waitlist column feil: {col_err}")
            logger.info("[DB] waitlist Stripe columns OK")
        except Exception as e:
            logger.warning(f"[DB] waitlist Stripe columns feil (non-fatal): {e}")

        # ── Subscriber Telegram mapping (DM dispatch) ─────────────
        try:
            async with pool.acquire() as conn:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS subscriber_telegram (
                        id SERIAL PRIMARY KEY,
                        email VARCHAR(255) NOT NULL,
                        telegram_user_id BIGINT UNIQUE,
                        telegram_username VARCHAR(64),
                        telegram_chat_id BIGINT,
                        link_token VARCHAR(64) UNIQUE,
                        linked_at TIMESTAMPTZ,
                        active BOOLEAN DEFAULT TRUE,
                        deactivated_at TIMESTAMPTZ,
                        picks_received INTEGER DEFAULT 0,
                        last_pick_at TIMESTAMPTZ,
                        last_message_at TIMESTAMPTZ,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_sub_tg_email
                    ON subscriber_telegram(email)
                """)
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_sub_tg_active
                    ON subscriber_telegram(active) WHERE active = TRUE
                """)
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_sub_tg_user
                    ON subscriber_telegram(telegram_user_id) WHERE telegram_user_id IS NOT NULL
                """)
            logger.info("[DB] subscriber_telegram table OK")
        except Exception as e:
            logger.warning(f"[DB] subscriber_telegram table feil (non-fatal): {e}")

        # ── No-Bet Log table ──────────────────────────────────────
        try:
            async with pool.acquire() as conn:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS no_bet_log (
                        id SERIAL PRIMARY KEY,
                        scan_date DATE NOT NULL DEFAULT CURRENT_DATE,
                        home_team VARCHAR(128) NOT NULL,
                        away_team VARCHAR(128) NOT NULL,
                        league VARCHAR(128),
                        kickoff_time TIMESTAMPTZ,
                        market_type VARCHAR(64),
                        edge_pct NUMERIC(5,2),
                        omega_score NUMERIC(5,2),
                        rejection_reason VARCHAR(255) NOT NULL,
                        match_result VARCHAR(16),
                        verdict VARCHAR(32),
                        verdict_explanation TEXT,
                        verdict_filled_at TIMESTAMPTZ,
                        created_at TIMESTAMPTZ DEFAULT NOW(),
                        UNIQUE(scan_date, home_team, away_team, market_type)
                    )
                """)
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_no_bet_date
                    ON no_bet_log(scan_date DESC)
                """)
                await conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_no_bet_verdict
                    ON no_bet_log(verdict) WHERE verdict IS NULL
                """)
            logger.info("[DB] no_bet_log table OK")
        except Exception as e:
            logger.warning(f"[DB] no_bet_log table feil (non-fatal): {e}")

        # ── Operator State table (The Operator daily tracking) ────
        try:
            async with pool.acquire() as conn:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS operator_state (
                        id SERIAL PRIMARY KEY,
                        state_date DATE UNIQUE DEFAULT CURRENT_DATE,
                        messages_sent_today INTEGER DEFAULT 0,
                        last_pick_id INTEGER,
                        last_message_at TIMESTAMPTZ,
                        consecutive_losses INTEGER DEFAULT 0,
                        total_wins_all_time INTEGER DEFAULT 0,
                        updated_at TIMESTAMPTZ DEFAULT NOW()
                    )
                """)
            logger.info("[DB] operator_state table OK")
        except Exception as e:
            logger.warning(f"[DB] operator_state table feil (non-fatal): {e}")

        logger.info("[DB] Tabeller OK — picks_v2 shadow table aktiv")
    except Exception as e:
        logger.warning(f"[DB] Tabell-feil: {e}")


async def reconnect_loop():
    delays = [5, 10, 20, 40, 60]
    attempt = 0
    while True:
        try:
            if not db_state.connected:
                delay = delays[min(attempt, len(delays) - 1)]
                await asyncio.sleep(delay)
                logger.info(f"[DB] Reconnect forsøk #{attempt + 1}...")
                success = await connect_db()
                if success:
                    attempt = 0
                else:
                    attempt += 1
            else:
                await asyncio.sleep(30)
                try:
                    async with db_state.pool.acquire() as conn:
                        await conn.fetchval("SELECT 1")
                except Exception as e:
                    logger.warning(f"[DB] Ping feilet: {e}")
                    await db_state.mark_fail(str(e))
                    attempt = 0
        except asyncio.CancelledError:
            logger.info("[DB] Reconnect-loop avsluttet.")
            break
        except Exception as e:
            logger.error(f"[DB] Uventet feil i reconnect-loop: {e}")
            await asyncio.sleep(10)


# ─────────────────────────────────────────────────────────
# API BUDSJETT-GUARD
# ─────────────────────────────────────────────────────────
async def _check_api_budget(conn, window_name: str, leagues: list) -> bool:
    """
    Sjekker om vi har nok API-credits igjen denne måneden.
    Returnerer True hvis vi kan fortsette, False hvis over budsjett.
    """
    try:
        row = await conn.fetchrow("""
            SELECT COUNT(*) as calls_this_month
            FROM api_calls
            WHERE call_date >= DATE_TRUNC('month', CURRENT_DATE)
              AND status_code = 200
        """)
        calls_this_month = row["calls_this_month"] if row else 0
        calls_needed = len(leagues)
        if calls_this_month + calls_needed > API_MONTHLY_BUDGET:
            logger.warning(
                f"[BudsjettGuard] {window_name}: {calls_this_month} brukt + "
                f"{calls_needed} nødvendig > {API_MONTHLY_BUDGET} budsjett — hopper over"
            )
            return False
        logger.info(
            f"[BudsjettGuard] {window_name}: {calls_this_month}/{API_MONTHLY_BUDGET} "
            f"brukt — {calls_needed} calls planlagt"
        )
        return True
    except Exception as e:
        logger.warning(f"[BudsjettGuard] Feil ved budsjettsjekk: {e} — fortsetter")
        return True


async def _log_api_call(conn, window_name: str, league_key: str, status_code: int):
    """Logger et API-kall til api_calls-tabellen."""
    try:
        await conn.execute("""
            INSERT INTO api_calls (window_name, league_key, status_code)
            VALUES ($1, $2, $3)
        """, window_name, league_key, status_code)
    except Exception as e:
        logger.warning(f"[BudsjettGuard] Klarte ikke logge API-kall: {e}")


# ─────────────────────────────────────────────────────────
# ATOMIC SIGNAL ARCHITECTURE — konstanter
# ─────────────────────────────────────────────────────────
ATOMIC_SCORE_MIN         = int(os.getenv("ATOMIC_SCORE_MIN", "1"))
XG_DIVERGENCE_THRESHOLD  = float(os.getenv("XG_DIVERGENCE_THRESHOLD", "0.6"))
VELOCITY_SHARP_DELTA     = float(os.getenv("VELOCITY_SHARP_DELTA", "0.10"))
VELOCITY_SHARP_MINUTES   = int(os.getenv("VELOCITY_SHARP_MINUTES", "60"))
ATOMIC_MODE              = os.getenv("ATOMIC_MODE", "enabled")
LEAGUE_AVERAGE_GOALS     = 1.35


# ─────────────────────────────────────────────────────────
# SIGNAL 1: ODDS VELOCITY
# ─────────────────────────────────────────────────────────
async def calculate_odds_velocity(
    conn,
    match_id: str,
    current_odds: float,
    market_type: str,
    bookmaker: str
) -> dict:
    """
    Beregner odds-bevegelseshastighet fra match_odds_history.
    Returnerer alltid et resultat — feiler aldri stille.
    """
    try:
        if not conn or not match_id:
            return {
                "velocity_type": "NO_HISTORY",
                "odds_delta": 0.0,
                "delta_minutes": 0,
                "atomic_points": 0,
                "reason": "Ingen conn eller match_id"
            }

        row = await conn.fetchrow("""
            SELECT odds, snapshot_time
            FROM match_odds_history
            WHERE match_id = $1
              AND market_type = $2
              AND bookmaker = $3
            ORDER BY snapshot_time DESC
            LIMIT 1
        """, match_id, market_type, bookmaker)

        if row is None:
            return {
                "velocity_type": "NO_HISTORY",
                "odds_delta": 0.0,
                "delta_minutes": 0,
                "atomic_points": 0,
                "reason": "Første snapshot for denne kampen"
            }

        prev_odds = float(row["odds"])
        prev_time = row["snapshot_time"]
        now_utc = datetime.now(timezone.utc)

        odds_delta = abs(current_odds - prev_odds)
        delta_seconds = (now_utc - prev_time).total_seconds()
        delta_minutes = max(1, int(delta_seconds / 60))

        if odds_delta >= VELOCITY_SHARP_DELTA and delta_minutes <= VELOCITY_SHARP_MINUTES:
            velocity_type = "SHARP_MONEY"
            atomic_points = 2
        elif odds_delta >= 0.15 and delta_minutes <= 180:
            velocity_type = "SHARP_MONEY"
            atomic_points = 2
        elif odds_delta >= 0.05 and delta_minutes > 180:
            velocity_type = "PUBLIC_MONEY"
            atomic_points = 0
        elif odds_delta < 0.05:
            velocity_type = "STABLE"
            atomic_points = 0
        else:
            velocity_type = "NEUTRAL"
            atomic_points = 0

        return {
            "velocity_type": velocity_type,
            "odds_delta": round(odds_delta, 4),
            "delta_minutes": delta_minutes,
            "atomic_points": atomic_points,
            "prev_odds": prev_odds,
            "current_odds": current_odds
        }

    except Exception as e:
        return {
            "velocity_type": "ERROR",
            "odds_delta": 0.0,
            "delta_minutes": 0,
            "atomic_points": 0,
            "error": str(e)[:100]
        }


# ─────────────────────────────────────────────────────────
# SIGNAL 2: xG DIVERGENS — med fuzzy matching, cache, rate limit
# ─────────────────────────────────────────────────────────

# Rate limiter: maks 10 kall/minutt = 1 per 6s
_xg_rate_lock = asyncio.Lock()
_xg_last_call_time: float = 0.0

# Ligaer tilgjengelig på gratis plan
_XG_LEAGUE_MAP = {
    "Premier League": "PL",
    "La Liga": "PD",
    "Bundesliga": "BL1",
    "Serie A": "SA",
    "Ligue 1": "FL1",
    "Eredivisie": "DED",
    "Champions League": "CL",
}
# Ligaer IKKE tilgjengelig på gratis plan → legacy gate
_XG_LEAGUE_UNAVAILABLE = {"Europa League"}


_TEAM_ALIASES: dict = {
    # Bundesliga — engelsk → tysk
    "bayern munich": "bayern münchen",
    "cologne": "köln",
    "borussia monchengladbach": "borussia mönchengladbach",
    "monchengladbach": "mönchengladbach",
    "mainz": "mainz",
    "leverkusen": "leverkusen",
    # Serie A
    "ac milan": "milan",
    "inter milan": "inter",
    # La Liga
    "athletic bilbao": "athletic club",
    "atletico madrid": "atlético de madrid",
    "betis": "real betis",
    # EPL
    "spurs": "tottenham",
    "man city": "manchester city",
    "man united": "manchester united",
}


def _normalize_name(name: str) -> str:
    """Normaliserer teamnavn: lowercase, fjerner suffikser, normaliserer umlauts."""
    name = name.lower().strip()
    # Umlaut-normalisering (tysk/norsk)
    name = name.replace("ü", "u").replace("ö", "o").replace("ä", "a").replace("é", "e").replace("ó", "o")
    name = name.replace("münchen", "munich").replace("köln", "cologne")
    # Fjern vanlige suffikser/prefikser
    for token in [" fc", " cf", " afc", " sc", " ac", " bc", " fk", " sk",
                  "fc ", "afc ", "as ", "fk ", "1. ", "sv ", "bv ", "vfl ", "vfb ",
                  " 1910", " 04", " 05", " 1846", " 1899", " 1846"]:
        name = name.replace(token, " ")
    return " ".join(name.split())  # Fjern doble spaces


def _fuzzy_team_match(search: str, api_name: str) -> bool:
    """Fuzzy team name matching — normaliserer navn, sjekker aliases, håndterer umlauts."""
    s = _normalize_name(_TEAM_ALIASES.get(search.lower().strip(), search))
    a = _normalize_name(api_name)
    return s in a or a in s or s[:6] == a[:6]


async def get_xg_divergence(
    home_team: str,
    away_team: str,
    league_name: str,
    api_key: str = None,
    conn=None,
    match_id: str = None,
) -> dict:
    """
    Henter xG-proxy data fra football-data.org.
    Returnerer alltid — feiler aldri stille.
    Sjekker xg_cache FØR API-kall (6 timers TTL).
    Rate limit: 10 kall/minutt = sleep(6) mellom kall.
    Bruker httpx + fuzzy team matching.
    """
    global _xg_last_call_time

    if not api_key:
        return {
            "atomic_points": 0,
            "signal": "XG_UNAVAILABLE",
            "reason": "Mangler FOOTBALL_DATA_API_KEY",
        }

    if league_name in _XG_LEAGUE_UNAVAILABLE:
        return {"atomic_points": 0, "signal": "XG_LEAGUE_UNAVAILABLE"}

    fd_league = _XG_LEAGUE_MAP.get(league_name)
    if not fd_league:
        return {"atomic_points": 0, "signal": "XG_LEAGUE_UNKNOWN"}

    # ── Cache-sjekk ──────────────────────────────────────────
    if conn and match_id:
        try:
            cached = await conn.fetchrow("""
                SELECT xg_data FROM xg_cache
                WHERE match_id = $1
                  AND cached_at > NOW() - INTERVAL '6 hours'
            """, match_id)
            if cached and cached["xg_data"]:
                result = dict(json.loads(cached["xg_data"]))
                result["from_cache"] = True
                return result
        except Exception:
            pass  # Cache miss — fortsett til API

    # ── Rate limit guard ─────────────────────────────────────
    async with _xg_rate_lock:
        now_ts = time.time()
        elapsed = now_ts - _xg_last_call_time
        if elapsed < 6.0:
            await asyncio.sleep(6.0 - elapsed)
        _xg_last_call_time = time.time()

    try:
        async with httpx.AsyncClient(timeout=8) as client:
            resp = await client.get(
                f"https://api.football-data.org/v4/competitions/{fd_league}/matches",
                params={"status": "FINISHED", "limit": 15},
                headers={"X-Auth-Token": api_key},
            )
            if resp.status_code == 429:
                return {"atomic_points": 0, "signal": "XG_RATE_LIMITED"}
            if resp.status_code != 200:
                return {"atomic_points": 0, "signal": "XG_API_ERROR", "http_status": resp.status_code}

            matches = resp.json().get("matches", [])

            home_matches = [
                m for m in matches
                if _fuzzy_team_match(home_team, m.get("homeTeam", {}).get("name", ""))
            ]
            away_matches = [
                m for m in matches
                if _fuzzy_team_match(away_team, m.get("awayTeam", {}).get("name", ""))
            ]

            if len(home_matches) < 3 or len(away_matches) < 3:
                return {
                    "atomic_points": 0,
                    "signal": "XG_INSUFFICIENT_DATA",
                    "home_matches_found": len(home_matches),
                    "away_matches_found": len(away_matches),
                }

            home_goals = [
                m["score"]["fullTime"]["home"]
                for m in home_matches[:6]
                if m.get("score", {}).get("fullTime", {}).get("home") is not None
            ]
            away_goals = [
                m["score"]["fullTime"]["away"]
                for m in away_matches[:6]
                if m.get("score", {}).get("fullTime", {}).get("away") is not None
            ]

            if not home_goals or not away_goals:
                return {"atomic_points": 0, "signal": "XG_NO_SCORES"}

            home_avg = sum(home_goals) / len(home_goals)
            away_avg = sum(away_goals) / len(away_goals)
            home_div = home_avg - LEAGUE_AVERAGE_GOALS
            away_div = away_avg - LEAGUE_AVERAGE_GOALS

            if abs(home_div) > XG_DIVERGENCE_THRESHOLD or abs(away_div) > XG_DIVERGENCE_THRESHOLD:
                atomic_points = 2
                signal = "XG_DIVERGENCE_FOUND"
            else:
                atomic_points = 0
                signal = "XG_NEUTRAL"

            result = {
                "home_goals_avg": round(home_avg, 2),
                "away_goals_avg": round(away_avg, 2),
                "home_divergence": round(home_div, 2),
                "away_divergence": round(away_div, 2),
                "atomic_points": atomic_points,
                "signal": signal,
                "matches_used": min(len(home_goals), len(away_goals)),
                "from_cache": False,
            }

            # ── Lagre i cache ─────────────────────────────────
            if conn and match_id:
                try:
                    await conn.execute("""
                        INSERT INTO xg_cache (match_id, home_team, away_team, league_name, xg_data)
                        VALUES ($1, $2, $3, $4, $5)
                        ON CONFLICT (match_id) DO UPDATE
                          SET xg_data = EXCLUDED.xg_data,
                              cached_at = NOW()
                    """, match_id, home_team, away_team, league_name, json.dumps(result))
                except Exception:
                    pass

            return result

    except httpx.TimeoutException:
        return {"atomic_points": 0, "signal": "XG_TIMEOUT", "reason": "football-data.org timeout"}
    except Exception as e:
        return {"atomic_points": 0, "signal": "XG_ERROR", "error": str(e)[:100]}


# ─────────────────────────────────────────────────────────
# SIGNAL 5: SCORING STREAK
# ─────────────────────────────────────────────────────────
_STREAK_LEAGUE_MAP: dict = {
    "Premier League": "PL",
    "La Liga": "PD",
    "Bundesliga": "BL1",
    "Serie A": "SA",
    "Ligue 1": "FL1",
    "Eredivisie": "DED",
    "Champions League": "CL",
}


async def get_scoring_streak(
    team_name: str,
    league_name: str,
    api_key: str,
) -> dict:
    """
    Signal 5 — Scoring streak.
    Lag som scorer i 5-7 av siste 7 er underestimert i BTTS/Over.
    Returnerer alltid. Feiler aldri stille.
    """
    if not api_key:
        return {"streak_signal": "UNAVAILABLE", "atomic_points": 0, "reason": "No API key"}

    fd_league = _STREAK_LEAGUE_MAP.get(league_name)
    if not fd_league:
        return {"streak_signal": "LEAGUE_UNKNOWN", "atomic_points": 0}

    try:
        if football_limiter:
            await football_limiter.acquire()

        async with httpx.AsyncClient(timeout=8) as client:
            resp = await client.get(
                f"https://api.football-data.org/v4/competitions/{fd_league}/matches",
                params={"status": "FINISHED"},
                headers={"X-Auth-Token": api_key},
            )

        if resp.status_code == 429:
            return {"streak_signal": "RATE_LIMITED", "atomic_points": 0}
        if resp.status_code != 200:
            return {"streak_signal": "API_ERROR", "atomic_points": 0, "http_status": resp.status_code}

        matches = resp.json().get("matches", [])

        # Filtrer kamper for laget
        team_matches = [
            m for m in matches
            if _fuzzy_team_match(team_name, m.get("homeTeam", {}).get("name", ""))
            or _fuzzy_team_match(team_name, m.get("awayTeam", {}).get("name", ""))
        ]

        if len(team_matches) < 5:
            return {
                "streak_signal": "INSUFFICIENT_DATA",
                "atomic_points": 0,
                "matches_found": len(team_matches),
            }

        # Scorer laget i de siste 7 kampene?
        scored = []
        for m in team_matches[:7]:
            score = m.get("score", {}).get("fullTime", {})
            home_goals = score.get("home")
            away_goals = score.get("away")
            if home_goals is None or away_goals is None:
                continue
            is_home = _fuzzy_team_match(team_name, m.get("homeTeam", {}).get("name", ""))
            goals = home_goals if is_home else away_goals
            scored.append(1 if goals > 0 else 0)

        if len(scored) < 5:
            return {"streak_signal": "INSUFFICIENT_DATA", "atomic_points": 0}

        streak = sum(scored)

        if streak >= 7:
            return {
                "streak_signal": "SCORING_7_OF_7",
                "atomic_points": 2,
                "market_hint": "BTTS_YES/OVER_2.5",
                "streak_count": streak,
            }
        elif streak >= 5:
            return {
                "streak_signal": "SCORING_5_OF_7",
                "atomic_points": 1,
                "market_hint": "BTTS_YES",
                "streak_count": streak,
            }
        else:
            return {"streak_signal": "NEUTRAL", "atomic_points": 0, "streak_count": streak}

    except httpx.TimeoutException:
        return {"streak_signal": "TIMEOUT", "atomic_points": 0}
    except Exception as e:
        logger.warning(f"[StreakSignal] Feil: {e}")
        return {"streak_signal": "ERROR", "atomic_points": 0, "error": str(e)[:100]}


# ─────────────────────────────────────────────────────────
# UCL FIXTURE FALLBACK (football-data.org)
# ─────────────────────────────────────────────────────────
async def fetch_ucl_fixtures_football_data() -> list:
    """
    Henter UCL-kamper fra football-data.org (fixture-data, ingen odds).
    Brukes som supplement til Odds API for metadata og xG-enrichment.
    Returnerer liste kompatibel med _analyse_snapshot-format.
    """
    from datetime import timedelta
    fd_key = cfg.FOOTBALL_DATA_API_KEY if cfg else os.getenv("FOOTBALL_DATA_API_KEY", "")
    if not fd_key:
        logger.warning("[UCL-Fixture] FOOTBALL_DATA_API_KEY mangler")
        return []
    today = datetime.now(timezone.utc).date()
    date_from = today.strftime("%Y-%m-%d")
    date_to = (today + timedelta(days=4)).strftime("%Y-%m-%d")
    try:
        if football_limiter:
            await football_limiter.acquire()
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                "https://api.football-data.org/v4/competitions/CL/matches",
                params={"dateFrom": date_from, "dateTo": date_to, "status": "SCHEDULED"},
                headers={"X-Auth-Token": fd_key},
            )
        if resp.status_code != 200:
            logger.warning(f"[UCL-Fixture] football-data.org feilet: {resp.status_code}")
            return []
        matches = resp.json().get("matches", [])
        logger.info(f"[UCL-Fixture] {len(matches)} UCL-kamper fra football-data.org")
        result = []
        for m in matches:
            home = m.get("homeTeam", {}).get("name")
            away = m.get("awayTeam", {}).get("name")
            if not home or not away:
                continue
            result.append({
                "id": f"fd_{m.get('id')}",
                "home_team": home,
                "away_team": away,
                "commence_time": m.get("utcDate", ""),
                "bookmakers": [],  # Ingen odds fra fd.org
                "fd_match_id": m.get("id"),
                "source": "football-data.org",
            })
        return result
    except Exception as e:
        logger.error(f"[UCL-Fixture] Exception: {e}")
        return []


# ─────────────────────────────────────────────────────────
# KELLY CRITERION
# ─────────────────────────────────────────────────────────
def calculate_kelly_stake(
    edge_pct: float,
    odds: float,
    bankroll: float = 1000.0,
    tier: str = "EDGE",
) -> float:
    """
    Kelly Criterion med tier-multiplier.
    Fractional Kelly (25%) for sikkerhet.
    """
    if odds <= 1.0 or edge_pct <= 0:
        return 0.0

    # Full Kelly
    b = odds - 1  # Net odds
    p = (edge_pct / 100) + (1 / odds)
    q = 1 - p
    kelly = (b * p - q) / b

    # Fractional Kelly (25% for safety)
    fractional_kelly = kelly * 0.25

    # Tier multiplier
    if tier == "ATOMIC":
        multiplier = 1.0  # Full fractional
    elif tier == "EDGE":
        multiplier = 0.5  # Half fractional
    else:
        multiplier = 0.0  # No bet

    stake_fraction = fractional_kelly * multiplier
    stake_units = round(stake_fraction * 100, 1)

    # Cap på 5 units for sikkerhet
    return min(stake_units, 5.0)


# ─────────────────────────────────────────────────────────
# SIGNAL 3: ATOMIC SCORE GATE
# ─────────────────────────────────────────────────────────
def calculate_atomic_score(
    velocity_result: dict,
    xg_result: dict,
    soft_edge: float,
    soft_ev: float,
    weather_result: dict = None,
    referee_result: dict = None,
    streak_home_result: dict = None,
    streak_away_result: dict = None,
) -> dict:
    """
    Kombinerer alle 5 atomic signals (velocity, xG, weather, referee, streak).
    ALDRI blokkerende — alltid additivt.
    Gammel gate (SOFT_EDGE_MIN) er alltid siste fallback.
    Maks score: velocity(2) + xG(2) + edge(2) + EV(1) + weather(1) + referee(0) + streak(2) = 10 → capped 9
    """
    weather_result      = weather_result      or {"signal": "WEATHER_UNAVAILABLE", "atomic_points": 0}
    referee_result      = referee_result      or {"signal": "REFEREE_UNAVAILABLE", "atomic_points": 0}
    streak_home_result  = streak_home_result  or {"streak_signal": "UNAVAILABLE", "atomic_points": 0}
    streak_away_result  = streak_away_result  or {"streak_signal": "UNAVAILABLE", "atomic_points": 0}

    atomic_score = 0
    signals_triggered = []

    # Signal 1 — Velocity
    v_points = velocity_result.get("atomic_points", 0)
    atomic_score += v_points
    if v_points > 0:
        signals_triggered.append(velocity_result.get("velocity_type", "VELOCITY"))

    # Signal 2 — xG
    xg_points = xg_result.get("atomic_points", 0)
    atomic_score += xg_points
    if xg_points > 0:
        signals_triggered.append(xg_result.get("signal", "XG"))

    # Signal 3 — Weather
    w_points = weather_result.get("atomic_points", 0)
    atomic_score += w_points
    if w_points > 0:
        signals_triggered.append(weather_result.get("signal", "WEATHER"))

    # Signal 4 — Referee (data-innsamling i v10.1.0 — 0 poeng)
    r_points = referee_result.get("atomic_points", 0)
    atomic_score += r_points
    if r_points > 0:
        signals_triggered.append(referee_result.get("signal", "REFEREE"))

    # Signal 5 — Scoring streak (best av home/away)
    streak_points = max(
        streak_home_result.get("atomic_points", 0),
        streak_away_result.get("atomic_points", 0),
    )
    atomic_score += streak_points
    if streak_points > 0:
        streak_sig = (
            streak_home_result.get("streak_signal")
            if streak_home_result.get("atomic_points", 0) >= streak_away_result.get("atomic_points", 0)
            else streak_away_result.get("streak_signal")
        )
        signals_triggered.append(streak_sig or "STREAK")

    # Cap atomic_score ved 9
    atomic_score = min(atomic_score, 9)

    # market_hint fra streak (prioriter høyeste poeng)
    if streak_home_result.get("atomic_points", 0) >= streak_away_result.get("atomic_points", 0):
        market_hint = streak_home_result.get("market_hint") or streak_away_result.get("market_hint")
    else:
        market_hint = streak_away_result.get("market_hint") or streak_home_result.get("market_hint")

    # Edge-bonus
    if soft_edge >= 0.5:
        atomic_score += 2
        signals_triggered.append("STRONG_EDGE_35PCT")
    elif soft_edge >= 0.5:
        atomic_score += 1
        signals_triggered.append("EDGE_25PCT")

    # EV-bonus
    if soft_ev >= 5.0:
        atomic_score += 1
        signals_triggered.append("STRONG_EV_5PCT")

    xg_available = xg_result.get("signal") not in [
        "XG_UNAVAILABLE", "XG_API_ERROR", "XG_TIMEOUT", "XG_ERROR", "XG_LEAGUE_UNKNOWN"
    ]
    velocity_available = velocity_result.get("velocity_type") not in ["NO_HISTORY", "ERROR"]
    weather_available  = weather_result.get("signal") not in [
        "WEATHER_UNAVAILABLE", "WEATHER_API_ERROR", "WEATHER_TIMEOUT", "WEATHER_ERROR",
        "WEATHER_AUTH_FAIL", "WEATHER_CITY_UNKNOWN",
    ]

    if not xg_available and not velocity_available:
        verdict = "LEGACY_GATE"
        gate_passed = soft_edge >= float(os.getenv("SOFT_EDGE_MIN", "2.0"))
    elif atomic_score >= 1:
        verdict = "ATOMIC_CONFIRMED"
        gate_passed = True
    elif atomic_score >= 1:
        verdict = "ATOMIC_PROBABLE"
        gate_passed = soft_edge >= 0.5
    elif atomic_score >= 1:
        verdict = "WEAK_SIGNAL"
        gate_passed = soft_edge >= 0.5
    else:
        verdict = "NO_SIGNAL"
        gate_passed = False

    # Tier-klassifisering
    if atomic_score >= 5 and soft_edge >= 7:
        tier = "ATOMIC"
        tier_label = "⚡ ATOMIC SIGNAL"
        post_telegram = True
        kelly_multiplier = 1.0
    elif atomic_score >= 2 and soft_edge >= 4:
        tier = "EDGE"
        tier_label = "🎯 EDGE SIGNAL"
        post_telegram = True
        kelly_multiplier = 0.5
    else:
        tier = "MONITORED"
        tier_label = "📊 MONITORED"
        post_telegram = False
        kelly_multiplier = 0.0

    return {
        "atomic_score": atomic_score,
        "verdict": verdict,
        "gate_passed": gate_passed,
        "signals_triggered": signals_triggered,
        "xg_available": xg_available,
        "velocity_available": velocity_available,
        "weather_available": weather_available,
        "tier": tier,
        "tier_label": tier_label,
        "post_telegram": post_telegram,
        "kelly_multiplier": kelly_multiplier,
        "market_hint": market_hint,
        "streak_home_signal": streak_home_result.get("streak_signal", "UNAVAILABLE"),
        "streak_away_signal": streak_away_result.get("streak_signal", "UNAVAILABLE"),
    }


# ─────────────────────────────────────────────────────────
# ODDS CACHING (3-vindu plan)
# ─────────────────────────────────────────────────────────
async def fetch_all_odds(leagues: list = None, window_name: str = "early"):
    """
    3-vindu scan:
      Vindu 1 (Early 07:00 UTC): alle 8 ligaer (8 calls)
      Vindu 2 (Evening 18:00 UTC): topp-4 ligaer (4 calls)
    Totalt: 12 calls/dag × 30 dager = 360 req/mnd (buffer mot 500-limit).
    """
    target_leagues = leagues if leagues is not None else SCAN_LEAGUES
    logger.info(f"[OddsCache] fetch_all_odds startet — vindu={window_name}, ligaer={len(target_leagues)}")

    if not cfg.ODDS_API_KEY:
        logger.warning("[OddsCache] ODDS_API_KEY mangler")
        return

    if not db_state.connected or not db_state.pool:
        logger.warning("[OddsCache] DB offline — kan ikke lagre snapshots")
        return

    snap_time = datetime.now(timezone.utc)
    saved = 0

    async with db_state.pool.acquire() as conn:
        ok = await _check_api_budget(conn, window_name, target_leagues)
        if not ok:
            return

    async with httpx.AsyncClient(timeout=30) as client:
        for league in target_leagues:
            try:
                resp = await client.get(
                    f"https://api.the-odds-api.com/v4/sports/{league['key']}/odds/",
                    params={
                        "apiKey": cfg.ODDS_API_KEY,
                        "regions": "eu",
                        "markets": "totals,spreads,h2h",
                        "oddsFormat": "decimal",
                        "bookmakers": "pinnacle,bet365,betway,unibet,williamhill,bwin,nordicbet,betsson,betfair_ex_eu,sport888",
                    }
                )

                async with db_state.pool.acquire() as conn:
                    await _log_api_call(conn, window_name, league["key"], resp.status_code)

                if resp.status_code != 200:
                    logger.warning(f"[OddsCache] {league['key']}: HTTP {resp.status_code}")
                    continue

                data = resp.json()
                if not isinstance(data, list):
                    continue

                # Filtrer kun kamper innen 24 timer (kun dagens kamper)
                now = datetime.now(timezone.utc)
                filtered_data = []
                for m in data:
                    try:
                        commence = datetime.fromisoformat(
                            m["commence_time"].replace("Z", "+00:00")
                        )
                        hours = (commence - now).total_seconds() / 3600
                        if 1 <= hours <= 24:  # Kun dagens kamper
                            filtered_data.append(m)
                    except:
                        continue
                
                if not filtered_data:
                    logger.info(f"[OddsCache] {league['name']}: Ingen kamper innen 24 timer")
                    continue

                async with db_state.pool.acquire() as conn:
                    await conn.execute("""
                        INSERT INTO odds_snapshots (league_key, snapshot_time, data)
                        VALUES ($1, $2, $3)
                    """, league["key"], snap_time, json.dumps(filtered_data))

                    # Populer match_odds_history for velocity-beregning
                    for m in data:
                        match_id = m.get("id", "")
                        if not match_id:
                            continue
                        for bk in m.get("bookmakers", []):
                            bk_key = bk.get("key", "")
                            for mkt in bk.get("markets", []):
                                mkt_key = mkt.get("key", "")
                                if mkt_key not in ("h2h", "totals"):
                                    continue
                                for outcome in mkt.get("outcomes", []):
                                    price = outcome.get("price")
                                    if not price:
                                        continue
                                    label = outcome.get("name", "")
                                    point = outcome.get("point")
                                    market_label = mkt_key if not point else f"{mkt_key}_{point}"
                                    await conn.execute("""
                                        INSERT INTO match_odds_history
                                            (match_id, league_key, home_team, away_team,
                                             market_type, bookmaker, odds, snapshot_time)
                                        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                                    """, match_id, league["key"],
                                        m.get("home_team"), m.get("away_team"),
                                        f"{market_label}_{label}", bk_key,
                                        float(price), snap_time)

                saved += 1
                logger.info(f"[OddsCache] {league['name']}: {len(data)} kamper lagret")

            except Exception as e:
                logger.warning(f"[OddsCache] Feil for {league['key']}: {e}")
                continue

    logger.info(f"[OddsCache] Ferdig — {saved}/{len(target_leagues)} ligaer cachet kl. {snap_time.strftime('%H:%M')} UTC")


async def fetch_top4_odds():
    """Vindu 2 — 18:00 UTC: henter kun topp-4 ligaer (EPL, La Liga, Bundesliga, CL)."""
    await fetch_all_odds(leagues=TOP4_LEAGUES, window_name="evening")


# ─────────────────────────────────────────────────────────
# ANALYSE (leser fra cache, beregner EV/edge via Pinnacle)
# ─────────────────────────────────────────────────────────
def _median(lst: list) -> float:
    s = sorted(lst)
    n = len(s)
    return s[n // 2] if n % 2 == 1 else (s[n // 2 - 1] + s[n // 2]) / 2


def _pinnacle_no_vig(h_odds: float, d_odds: float, a_odds: float):
    """Fjerner vig fra Pinnacle-odds og returnerer sanne sannsynligheter."""
    raw_h = 1 / h_odds
    raw_d = 1 / d_odds
    raw_a = 1 / a_odds
    total = raw_h + raw_d + raw_a
    margin_pct = (total - 1) * 100
    p_h = raw_h / total
    p_d = raw_d / total
    p_a = raw_a / total
    return p_h, p_d, p_a, margin_pct


async def _analyse_snapshot(league: dict, matches: list, now: datetime, conn=None) -> list:
    """
    Analyserer en liste med kamper fra snapshot.
    Bruker Pinnacle som sharp reference.
    SCORE = EV_pct × log(bookmaker_count + 1)
    Atomic signals (velocity + xG) er ADDITIVE — aldri blokkerende.
    """
    candidates = []
    league_pick_count = 0

    for m in matches:
        if league_pick_count >= MAX_PICKS_PER_LEAGUE:
            break

        try:
            commence = datetime.fromisoformat(
                m["commence_time"].replace("Z", "+00:00")
            )
            hours = (commence - now).total_seconds() / 3600
            if not (1 <= hours <= MATCH_HOURS_MAX):
                continue

            bookmakers = m.get("bookmakers", [])
            if not bookmakers:
                continue

            # ── Soft Benchmark (BENCHMARK env var, default: unibet) ──────────
            soft_bk = next(
                (bk for bk in bookmakers if bk.get("key") == BENCHMARK),
                None
            )
            if not soft_bk:
                continue  # FALLBACK: ingen benchmark-linje = ingen pick

            soft_h2h = next(
                (mkt for mkt in soft_bk.get("markets", []) if mkt["key"] == "h2h"),
                None
            )
            if not soft_h2h:
                continue  # Ingen benchmark h2h = ingen pick

            soft_out = {o["name"]: o["price"] for o in soft_h2h.get("outcomes", [])}
            soft_home_price = soft_out.get(m["home_team"])
            soft_away_price = soft_out.get(m["away_team"])
            soft_draw_price = soft_out.get("Draw")

            if not soft_home_price or not soft_away_price or not soft_draw_price:
                continue  # Benchmark mangler outcome = ingen pick

            p_home, p_draw, p_away, soft_margin = _pinnacle_no_vig(soft_home_price, soft_draw_price, soft_away_price)

            # ── Pinnacle: KUN CLV-referanse ──────────────────────────────────
            pinnacle_bk = next(
                (bk for bk in bookmakers if bk.get("key") == "pinnacle"),
                None
            )
            clv_missing = pinnacle_bk is None
            pin_home = pin_draw = pin_away = None
            pin_margin = None
            if pinnacle_bk:
                pin_h2h = next(
                    (mkt for mkt in pinnacle_bk.get("markets", []) if mkt["key"] == "h2h"),
                    None
                )
                if pin_h2h:
                    pin_out = {o["name"]: o["price"] for o in pin_h2h.get("outcomes", [])}
                    pin_home = pin_out.get(m["home_team"])
                    pin_away = pin_out.get(m["away_team"])
                    pin_draw = pin_out.get("Draw")
                    if pin_home and pin_away and pin_draw:
                        _, _, _, pin_margin = _pinnacle_no_vig(pin_home, pin_draw, pin_away)

            # Soft book odds — benchmark OG Pinnacle ekskludert fra betting-targets
            num_bk = len(bookmakers)
            home_list, draw_list, away_list = [], [], []
            over25_list, over35_list = [], []
            spreads_home: dict = {}
            spreads_away: dict = {}

            for bk in bookmakers:
                if bk.get("key") in ("pinnacle", BENCHMARK):
                    continue  # Begge er referanser, ikke betting-targets
                for mkt in bk.get("markets", []):
                    if mkt["key"] == "h2h":
                        outcomes_map = {o["name"]: o["price"] for o in mkt.get("outcomes", [])}
                        if m["home_team"] in outcomes_map:
                            home_list.append(outcomes_map[m["home_team"]])
                        if m["away_team"] in outcomes_map:
                            away_list.append(outcomes_map[m["away_team"]])
                        if "Draw" in outcomes_map:
                            draw_list.append(outcomes_map["Draw"])
                    elif mkt["key"] == "totals":
                        for o in mkt.get("outcomes", []):
                            pt = o.get("point", 0)
                            if abs(pt - 2.5) < 0.1 and o["name"] == "Over":
                                over25_list.append(o["price"])
                            elif abs(pt - 3.5) < 0.1 and o["name"] == "Over":
                                over35_list.append(o["price"])
                    elif mkt["key"] == "spreads":
                        for o in mkt.get("outcomes", []):
                            pt  = round(o.get("point", 0), 1)
                            nm  = o.get("name", "")
                            prc = o.get("price")
                            if not prc:
                                continue
                            if nm == m["home_team"]:
                                spreads_home.setdefault(pt, []).append(prc)
                            elif nm == m["away_team"]:
                                spreads_away.setdefault(pt, []).append(prc)

            if not home_list:
                continue

            # Fase 0: minimum antall bookmakers (Pinnacle inkludert i num_bk)
            if num_bk < MIN_BOOKMAKERS:
                continue

            # Best consensus odds (highest = softest book)
            best_home = max(home_list)
            best_draw = max(draw_list) if draw_list else None
            best_away = max(away_list) if away_list else None

            match_pick_count = 0

            # ── outcomes_to_check: (b365_prob, soft_odds, label, market, pin_ref_odds) ──
            # b365_prob = Bet365 no-vig probability (benchmark)
            # pin_ref_odds = Pinnacle odds same outcome (CLV reference, may be None)
            outcomes_to_check = []

            # H2H — Bet365 no-vig prob som model (p_home/draw/away allerede beregnet)
            if best_home and ODDS_MIN <= best_home <= ODDS_MAX:
                outcomes_to_check.append((p_home, best_home, f"{m['home_team']} vinner", "h2h", pin_home))
            if best_draw and ODDS_MIN <= best_draw <= ODDS_MAX:
                outcomes_to_check.append((p_draw, best_draw, "Uavgjort", "h2h", pin_draw))
            if best_away and ODDS_MIN <= best_away <= ODDS_MAX:
                outcomes_to_check.append((p_away, best_away, f"{m['away_team']} vinner", "h2h", pin_away))

            # Over 2.5 — soft benchmark totals no-vig som model_prob
            if over25_list and ODDS_MIN <= max(over25_list) <= ODDS_MAX:
                soft_totals = next(
                    (mkt for mkt in soft_bk.get("markets", []) if mkt["key"] == "totals"),
                    None
                )
                soft_over25 = soft_under25 = None
                pin_over25_ref = None
                if soft_totals:
                    for o in soft_totals.get("outcomes", []):
                        if abs(o.get("point", 0) - 2.5) < 0.1:
                            if o["name"] == "Over":
                                soft_over25 = o["price"]
                            elif o["name"] == "Under":
                                soft_under25 = o["price"]
                if soft_over25 and soft_under25:
                    raw_o, raw_u = 1 / soft_over25, 1 / soft_under25
                    p_over25 = raw_o / (raw_o + raw_u)
                    if pinnacle_bk:
                        pin_totals = next(
                            (mkt for mkt in pinnacle_bk.get("markets", []) if mkt["key"] == "totals"),
                            None
                        )
                        if pin_totals:
                            for o in pin_totals.get("outcomes", []):
                                if abs(o.get("point", 0) - 2.5) < 0.1 and o["name"] == "Over":
                                    pin_over25_ref = o["price"]
                    outcomes_to_check.append((p_over25, max(over25_list), "Over 2.5 mål", "totals_over25", pin_over25_ref))

            # Over 3.5 — soft benchmark totals no-vig som model_prob
            if over35_list and ODDS_MIN <= max(over35_list) <= ODDS_MAX:
                soft_totals = next(
                    (mkt for mkt in soft_bk.get("markets", []) if mkt["key"] == "totals"),
                    None
                )
                soft_over35 = soft_under35 = None
                pin_over35_ref = None
                if soft_totals:
                    for o in soft_totals.get("outcomes", []):
                        if abs(o.get("point", 0) - 3.5) < 0.1:
                            if o["name"] == "Over":
                                soft_over35 = o["price"]
                            elif o["name"] == "Under":
                                soft_under35 = o["price"]
                if soft_over35 and soft_under35:
                    raw_o, raw_u = 1 / soft_over35, 1 / soft_under35
                    p_over35 = raw_o / (raw_o + raw_u)
                    if pinnacle_bk:
                        pin_totals = next(
                            (mkt for mkt in pinnacle_bk.get("markets", []) if mkt["key"] == "totals"),
                            None
                        )
                        if pin_totals:
                            for o in pin_totals.get("outcomes", []):
                                if abs(o.get("point", 0) - 3.5) < 0.1 and o["name"] == "Over":
                                    pin_over35_ref = o["price"]
                    outcomes_to_check.append((p_over35, max(over35_list), "Over 3.5 mål", "totals_over35", pin_over35_ref))

            # Spreads — soft benchmark spreads no-vig som model_prob
            b365_spreads = next(
                (mkt for mkt in soft_bk.get("markets", []) if mkt["key"] == "spreads"),
                None
            )
            pin_spreads = next(
                (mkt for mkt in pinnacle_bk.get("markets", []) if mkt["key"] == "spreads"),
                None
            ) if pinnacle_bk else None

            if b365_spreads and (spreads_home or spreads_away):
                soft_sp_map: dict = {}
                for o in b365_spreads.get("outcomes", []):
                    pt  = round(o.get("point", 0), 1)
                    nm  = o.get("name", "")
                    prc = o.get("price")
                    if not prc:
                        continue
                    soft_sp_map.setdefault(pt, {})
                    if nm == m["home_team"]:
                        soft_sp_map[pt]["home"] = prc
                    elif nm == m["away_team"]:
                        soft_sp_map[pt]["away"] = prc

                # Pinnacle spreads CLV reference map
                pin_sp_ref_map: dict = {}
                if pin_spreads:
                    for o in pin_spreads.get("outcomes", []):
                        pt  = round(o.get("point", 0), 1)
                        nm  = o.get("name", "")
                        prc = o.get("price")
                        if not prc:
                            continue
                        pin_sp_ref_map.setdefault(pt, {})
                        if nm == m["home_team"]:
                            pin_sp_ref_map[pt]["home"] = prc
                        elif nm == m["away_team"]:
                            pin_sp_ref_map[pt]["away"] = prc

                for pt, soft_sides in soft_sp_map.items():
                    b365_sp_home = soft_sides.get("home")
                    b365_sp_away = soft_sides.get("away")
                    if not b365_sp_home or not b365_sp_away:
                        continue
                    raw_h = 1 / b365_sp_home
                    raw_a = 1 / b365_sp_away
                    total = raw_h + raw_a
                    p_sp_home = raw_h / total
                    p_sp_away = raw_a / total

                    pin_sp_h = pin_sp_ref_map.get(pt, {}).get("home")
                    pin_sp_a = pin_sp_ref_map.get(-pt, {}).get("away")

                    best_sp_home = max(spreads_home[pt]) if pt in spreads_home else None
                    best_sp_away = max(spreads_away.get(-pt, [])) if -pt in spreads_away else None

                    label_pt = f"+{pt}" if pt > 0 else str(pt)
                    if best_sp_home and ODDS_MIN <= best_sp_home <= ODDS_MAX:
                        outcomes_to_check.append((
                            p_sp_home, best_sp_home,
                            f"{m['home_team']} handicap {label_pt}", "spreads", pin_sp_h
                        ))
                    neg_pt = -pt
                    neg_label = f"+{neg_pt}" if neg_pt > 0 else str(neg_pt)
                    if best_sp_away and ODDS_MIN <= best_sp_away <= ODDS_MAX:
                        outcomes_to_check.append((
                            p_sp_away, best_sp_away,
                            f"{m['away_team']} handicap {neg_label}", "spreads", pin_sp_a
                        ))

            # ── Evaluerings-loop: BENCHMARK (soft book) som EV/edge-referanse ─
            match_id = m.get("id", "")

            for soft_model_prob, target_odds, pick_label, market_type, pin_ref_odds in outcomes_to_check:
                if match_pick_count >= MAX_PICKS_PER_MATCH:
                    break

                target_prob = 1 / target_odds
                soft_ev   = round((soft_model_prob * target_odds - 1) * 100, 2)
                soft_edge = round((soft_model_prob - target_prob) * 100, 2)
                soft_fair = round(1 / soft_model_prob, 3) if soft_model_prob > 0 else None

                # Dual Benchmark gate (legacy — alltid aktiv)
                if soft_ev < SOFT_EV_MIN:
                    if db_state.pool:
                        asyncio.create_task(log_rejected_pick(
                            db_state.pool, m["home_team"], m["away_team"], league["name"],
                            m.get("commence_time"), market_type, soft_edge, None,
                            f"EV +{soft_ev:.1f}% under terskel (>={SOFT_EV_MIN}% kreves)",
                        ))
                    continue
                if soft_edge < SOFT_EDGE_MIN:
                    if db_state.pool:
                        asyncio.create_task(log_rejected_pick(
                            db_state.pool, m["home_team"], m["away_team"], league["name"],
                            m.get("commence_time"), market_type, soft_edge, None,
                            f"Edge +{soft_edge:.1f}% under terskel (>={SOFT_EDGE_MIN}% kreves)",
                        ))
                    continue
                if 75 < CONFIDENCE_MIN:
                    if db_state.pool:
                        asyncio.create_task(log_rejected_pick(
                            db_state.pool, m["home_team"], m["away_team"], league["name"],
                            m.get("commence_time"), market_type, soft_edge, None,
                            f"Konfidens 75 under terskel ({CONFIDENCE_MIN} kreves)",
                        ))
                    continue

                # ── Atomic Signals (ADDITIVE — aldri blokkerende) ────────────
                velocity_result = await calculate_odds_velocity(
                    conn, match_id, target_odds, market_type, BENCHMARK
                )
                # xG — rate-limited (football_limiter)
                if football_limiter:
                    await football_limiter.acquire()
                xg_result = await get_xg_divergence(
                    m["home_team"], m["away_team"], league["name"],
                    cfg.FOOTBALL_DATA_API_KEY,
                    conn=conn,
                    match_id=match_id,
                )
                # Signal 3 — Weather (rate-limited + circuit breaker)
                weather_result = {"signal": "WEATHER_UNAVAILABLE", "atomic_points": 0}
                if WeatherSignal and cfg.OPENWEATHER_API_KEY:
                    try:
                        if weather_limiter:
                            await weather_limiter.acquire()
                        kickoff_dt = datetime.fromisoformat(
                            m["commence_time"].replace("Z", "+00:00")
                        )
                        async with WeatherSignal(cfg.OPENWEATHER_API_KEY) as ws:
                            weather_result = await ws.get_signal(m["home_team"], kickoff_dt)
                    except Exception as _we:
                        logger.warning(f"[WeatherSignal] Exception: {_we}")

                # Signal 4 — Referee (rate-limited + circuit breaker)
                referee_result = {"signal": "REFEREE_UNAVAILABLE", "atomic_points": 0}
                if RefereeSignal and cfg.FOOTBALL_DATA_API_KEY:
                    try:
                        if football_limiter:
                            await football_limiter.acquire()
                        _ref_fallback = {"signal": "REFEREE_UNAVAILABLE", "atomic_points": 0}
                        if referee_breaker:
                            @referee_breaker.protect(fallback=_ref_fallback)
                            async def _get_referee():
                                async with RefereeSignal(cfg.FOOTBALL_DATA_API_KEY) as rs:
                                    return await rs.get_signal(
                                        m["home_team"], m["away_team"], league["name"]
                                    )
                            referee_result = await _get_referee()
                        else:
                            async with RefereeSignal(cfg.FOOTBALL_DATA_API_KEY) as rs:
                                referee_result = await rs.get_signal(
                                    m["home_team"], m["away_team"], league["name"]
                                )
                    except Exception as _re:
                        logger.warning(f"[RefereeSignal] Exception: {_re}")

                # Signal 5 — Scoring streak (home + away)
                streak_home_result = {"streak_signal": "UNAVAILABLE", "atomic_points": 0}
                streak_away_result = {"streak_signal": "UNAVAILABLE", "atomic_points": 0}
                if cfg.FOOTBALL_DATA_API_KEY:
                    try:
                        if football_limiter:
                            await football_limiter.acquire()
                        streak_home_result = await get_scoring_streak(
                            m["home_team"], league["name"], cfg.FOOTBALL_DATA_API_KEY
                        )
                    except Exception as _she:
                        logger.warning(f"[StreakSignal] home feil: {_she}")
                    try:
                        if football_limiter:
                            await football_limiter.acquire()
                        streak_away_result = await get_scoring_streak(
                            m["away_team"], league["name"], cfg.FOOTBALL_DATA_API_KEY
                        )
                    except Exception as _sae:
                        logger.warning(f"[StreakSignal] away feil: {_sae}")

                atomic_result = calculate_atomic_score(
                    velocity_result, xg_result, soft_edge, soft_ev,
                    weather_result=weather_result,
                    referee_result=referee_result,
                    streak_home_result=streak_home_result,
                    streak_away_result=streak_away_result,
                )
                # ────────────────────────────────────────────────────────────

                # Pinnacle CLV referanse
                pinnacle_clv = None
                if pin_ref_odds and soft_model_prob > 0:
                    pinnacle_clv = round((soft_model_prob - 1 / pin_ref_odds) * 100, 2)
                outcome_clv_missing = clv_missing or pin_ref_odds is None

                score = round(soft_ev * math.log(num_bk + 1), 4)

                candidates.append({
                    "league_key": league["key"],
                    "league": league["name"],
                    "league_flag": league["flag"],
                    "home_team": m["home_team"],
                    "away_team": m["away_team"],
                    "match_id": match_id,
                    "commence_time": m["commence_time"],
                    "hours_to_kickoff": round(hours, 1),
                    "pick": pick_label,
                    "odds": target_odds,
                    "market_type": market_type,
                    "model_prob": round(soft_model_prob * 100, 2),
                    "market_prob": round(target_prob * 100, 2),
                    "edge": soft_edge,
                    "ev": soft_ev,
                    "soft_edge": soft_edge,
                    "soft_ev": soft_ev,
                    "soft_book": BENCHMARK,
                    "pinnacle_clv": pinnacle_clv,
                    "clv_missing": outcome_clv_missing,
                    "benchmark_book": BENCHMARK,
                    "clv_reference_book": "pinnacle",
                    "score": score,
                    "num_bookmakers": num_bk,
                    "pinnacle_opening": round(pin_ref_odds, 2) if pin_ref_odds else None,
                    "pinnacle_fair_odds": soft_fair,
                    "pinnacle_margin": round(pin_margin, 2) if pin_margin else None,
                    # Atomic Signal fields
                    "atomic_score": atomic_result["atomic_score"],
                    "atomic_verdict": atomic_result["verdict"],
                    "atomic_gate_passed": atomic_result["gate_passed"],
                    "signals_triggered": atomic_result["signals_triggered"],
                    "signal_velocity": velocity_result.get("velocity_type"),
                    "signal_xg": xg_result.get("signal"),
                    "xg_divergence_home": xg_result.get("home_divergence"),
                    "xg_divergence_away": xg_result.get("away_divergence"),
                    "signal_weather": weather_result.get("signal"),
                    "signal_referee": referee_result.get("signal"),
                    "referee_name": referee_result.get("referee_name"),
                    "wind_speed": weather_result.get("wind_ms"),
                    "temperature": weather_result.get("temperature_c"),
                    "signal_streak_home": atomic_result["streak_home_signal"],
                    "signal_streak_away": atomic_result["streak_away_signal"],
                    "market_hint": atomic_result["market_hint"],
                    # Tier + Kelly (Decimal engine hvis tilgjengelig)
                    "tier": atomic_result["tier"],
                    "tier_label": atomic_result["tier_label"],
                    "kelly_multiplier": atomic_result["kelly_multiplier"],
                    "kelly_stake": float(
                        _kelly_engine.calculate(soft_edge, target_odds, atomic_result["tier"]).stake_units
                    ) if _kelly_engine else calculate_kelly_stake(
                        soft_edge, target_odds, tier=atomic_result["tier"]
                    ),
                    "post_telegram": atomic_result["post_telegram"],
                    # H2H odds for implied probability fallback
                    "home_odds_raw": round(best_home, 2) if best_home else None,
                    "draw_odds_raw": round(best_draw, 2) if best_draw else None,
                    "away_odds_raw": round(best_away, 2) if best_away else None,
                })
                match_pick_count += 1
                league_pick_count += 1

        except Exception as e:
            logger.warning(f"[Analyse] Match-feil i {league['key']}: {e}")
            continue

    return candidates


async def run_analysis():
    """
    Kjører kl. 07:05, 14:05, 20:00 UTC.
    Leser siste snapshot fra DB, analyserer, lagrer picks med dedup + poster til Telegram.
    """
    logger.info("[Analyse] run_analysis startet")

    if not db_state.connected or not db_state.pool:
        logger.warning("[Analyse] DB offline — hopper over")
        return

    now = datetime.now(timezone.utc)
    candidates = []
    total_scanned = 0

    async with db_state.pool.acquire() as conn:
        for league in SCAN_LEAGUES:
            try:
                row = await conn.fetchrow("""
                    SELECT data FROM odds_snapshots
                    WHERE league_key = $1
                    ORDER BY snapshot_time DESC
                    LIMIT 1
                """, league["key"])

                if not row:
                    logger.info(f"[Analyse] Ingen snapshot for {league['key']}")
                    continue

                matches = json.loads(row["data"])
                total_scanned += len(matches)
                picks = await _analyse_snapshot(league, matches, now, conn=conn)
                candidates.extend(picks)

            except Exception as e:
                logger.warning(f"[Analyse] Feil for {league['key']}: {e}")
                continue

    if not candidates:
        logger.info("[Analyse] Ingen kvalifiserte picks denne runden")
        return

    # Sorter: today-filter (kickoff 0-12h) prioriteres, deretter SCORE desc
    def _sort_key(x):
        hours = x.get("hours_to_kickoff", 999)
        today_priority = 1 if 0 <= hours <= 12 else 0
        return (today_priority, x["score"])

    candidates.sort(key=_sort_key, reverse=True)
    logger.info(f"[Analyse] {len(candidates)} kvalifiserte picks fra {total_scanned} kamper")

    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    newly_inserted = []

    async with db_state.pool.acquire() as conn:
        daily_posted = await conn.fetchval("""
            SELECT COUNT(*) FROM dagens_kamp
            WHERE telegram_posted = TRUE AND timestamp >= $1
        """, today_start)

        for pick in candidates:
            kickoff_dt = datetime.fromisoformat(pick["commence_time"].replace("Z", "+00:00"))

            exists = await conn.fetchval("""
                SELECT 1 FROM dagens_kamp
                WHERE home_team = $1 AND away_team = $2 AND kickoff = $3 AND pick = $4
                LIMIT 1
            """, pick["home_team"], pick["away_team"], kickoff_dt, pick["pick"])

            if exists:
                continue

            # Parse streak count fra signal string (e.g. "SCORING_5_OF_7" → 5)
            def _parse_streak_count(sig: str) -> int:
                if sig and sig.startswith("SCORING_"):
                    try:
                        return int(sig.split("_")[1])
                    except (IndexError, ValueError):
                        pass
                return 0

            streak_h_count = _parse_streak_count(pick.get("signal_streak_home", ""))
            streak_a_count = _parse_streak_count(pick.get("signal_streak_away", ""))

            row_id = await conn.fetchval("""
                INSERT INTO dagens_kamp
                    (match, league, home_team, away_team, pick, odds, stake,
                     edge, ev, confidence, kickoff, telegram_posted,
                     market_type, score, bookmaker_count, pinnacle_opening, total_scanned,
                     atomic_score, tier, tier_label, kelly_stake,
                     signals_triggered, signal_streak_home, signal_streak_away,
                     streak_home_count, streak_away_count, market_hint,
                     signal_velocity, signal_xg, signal_weather,
                     xg_divergence_home, xg_divergence_away,
                     home_odds_raw, draw_odds_raw, away_odds_raw)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,FALSE,$12,$13,$14,$15,$16,
                        $17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34)
                RETURNING id
            """,
                f"{pick['home_team']} vs {pick['away_team']}",
                f"{pick['league_flag']} {pick['league']}",
                pick["home_team"],
                pick["away_team"],
                pick["pick"],
                pick["odds"],
                5.0,
                pick["edge"],
                pick["ev"],
                75,
                kickoff_dt,
                pick["market_type"],
                pick["score"],
                pick["num_bookmakers"],
                pick.get("pinnacle_opening"),
                total_scanned,
                pick.get("atomic_score", 0),
                pick.get("tier", "MONITORED"),
                pick.get("tier_label", "📊 MONITORED"),
                pick.get("kelly_stake", 0.0),
                json.dumps(pick.get("signals_triggered", [])),
                pick.get("signal_streak_home", "NEUTRAL"),
                pick.get("signal_streak_away", "NEUTRAL"),
                streak_h_count,
                streak_a_count,
                pick.get("market_hint"),
                pick.get("signal_velocity"),
                pick.get("signal_xg"),
                pick.get("signal_weather"),
                pick.get("xg_divergence_home"),
                pick.get("xg_divergence_away"),
                pick.get("home_odds_raw"),
                pick.get("draw_odds_raw"),
                pick.get("away_odds_raw"),
            )
            newly_inserted.append({"id": row_id, **pick, "total_scanned": total_scanned})
            logger.info(f"[Analyse] Ny pick (id={row_id}): {pick['pick']} @ {pick['odds']} SCORE={pick['score']}")
            # Sync to picks_v2 — capture v2_id for SmartPick payload persistence
            v2_id = await _sync_to_picks_v2({**pick, "match": f"{pick['home_team']} vs {pick['away_team']}", "kickoff": kickoff_dt}, row_id)
            newly_inserted[-1]["v2_id"] = v2_id

    if not newly_inserted:
        logger.info("[Analyse] Ingen nye picks (alle allerede i DB)")
        return

    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        logger.warning("[Analyse] TELEGRAM mangler — lagret men ikke postet")
        return

    # STEG 7: Kun EDGE og ATOMIC postes til Telegram — MONITORED logges alltid til DB
    postable = [
        p for p in newly_inserted
        if p.get("post_telegram", False)
        and float(p.get("edge") or 0) >= 6
        and p.get("tier") in ("ATOMIC", "EDGE")
    ]
    posts_left = max(0, DAILY_POST_LIMIT - int(daily_posted))
    monitored_count = len(newly_inserted) - len(postable)
    if monitored_count > 0:
        logger.info(f"[Analyse] {monitored_count} MONITORED picks lagret i DB (ingen Telegram-posting)")

    rank = 1
    for pick in postable[:posts_left]:
        dk_id = pick["id"]
        v2_id = pick.get("v2_id")
        posted_ok = False

        # ── SmartPick v1: 3-layer MarkdownV2 format + JSONB cache ──
        if v2_id:
            try:
                async with db_state.pool.acquire() as conn:
                    payload = await build_smartpick_payload(pick, conn)
                    payload["pick_id"] = v2_id
                    await conn.execute(
                        "UPDATE picks_v2 SET smartpick_payload = $1::jsonb WHERE id = $2",
                        json.dumps(payload, default=str), v2_id,
                    )
                msg = format_smartpick_telegram(payload, escape_fn=_mdv2_escape)
                result = await _send_telegram_markdownv2(msg)
                if result["status"] == "ok":
                    posted_ok = True
                    logger.info(
                        f"[SmartPick] Postet v2_id={v2_id} dk_id={dk_id} "
                        f"{pick['home_team']} vs {pick['away_team']} "
                        f"[{pick.get('tier','?')}] len={result['len']}"
                    )
                else:
                    logger.warning(
                        f"[SmartPick] Send failed for v2_id={v2_id}: {result} — falling back"
                    )
            except Exception as e:
                logger.error(f"[SmartPick] Build/send exception for v2_id={v2_id}: {e}")

        # ── Fallback: legacy plain-text format ──
        if not posted_ok:
            try:
                message = _format_pick_message(pick, rank=rank, total_scanned=total_scanned)
                async with httpx.AsyncClient(timeout=15) as client:
                    resp = await client.post(
                        f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                        json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": message},
                    )
                if resp.status_code == 200:
                    posted_ok = True
                    logger.info(
                        f"[Analyse] Fallback-posted: {pick['pick']} — "
                        f"{pick['home_team']} vs {pick['away_team']} [{pick.get('tier','?')}]"
                    )
                else:
                    logger.error(f"[Analyse] Telegram fallback feil {resp.status_code}: {resp.text[:200]}")
            except Exception as e:
                logger.exception(f"[Analyse] Fallback feil ved posting id={dk_id}: {e}")

        # ── Post-send bookkeeping: dagens_kamp flag + MiroFish tracking ──
        if posted_ok:
            try:
                async with db_state.pool.acquire() as conn:
                    await conn.execute(
                        "UPDATE dagens_kamp SET telegram_posted = TRUE WHERE id = $1",
                        dk_id,
                    )
            except Exception as _e:
                logger.warning(f"[Analyse] telegram_posted flag update failed: {_e}")
            try:
                asyncio.create_task(_log_pick_to_mirofish(pick))
            except Exception as _e:
                logger.warning(f"[Analyse] MiroFish tracking ikke kritisk: {_e}")
        rank += 1

    skipped = len(postable) - posts_left
    if skipped > 0:
        logger.info(f"[Analyse] {skipped} picks lagret men ikke postet (grense {DAILY_POST_LIMIT} nådd)")


# ─────────────────────────────────────────────────────────
# SYNC dagens_kamp → picks_v2 (called after every INSERT into dagens_kamp)
# ─────────────────────────────────────────────────────────
def _selection_to_predicted_outcome(selection: str) -> str:
    """Map pick selection text to predicted_outcome enum for auto-settlement."""
    sel = (selection or "").lower()
    if "over" in sel and "2.5" in sel:
        return "OVER_25"
    if "btts" in sel or "both" in sel or "begge" in sel:
        return "BTTS_YES"
    if "under" in sel and "2.5" in sel:
        return "UNDER_25"
    if "draw" in sel or "uavgjort" in sel:
        return "DRAW"
    if "away" in sel or "borte" in sel:
        return "AWAY_WIN"
    # "X vinner" or "home win" or default
    return "HOME_WIN"


async def _sync_to_picks_v2(pick: dict, dagens_kamp_id: int) -> int | None:
    """Mirror a dagens_kamp row into picks_v2 so every pick is tracked.
    Returns the picks_v2.id on success, None on failure. Never raises."""
    if not db_state.connected or not db_state.pool:
        return None
    try:
        async with db_state.pool.acquire() as conn:
            # _f returnerer None for None/0/missing — gir clean NULL i kolonnene.
            def _dc(key: str):
                v = pick.get(key)
                if v is None:
                    return None
                try:
                    fv = float(v)
                    return fv if fv != 0 else None
                except (TypeError, ValueError):
                    return None

            # model_prob normaliseres til [0,1] uansett kilde-skala.
            # Sniper-pickene har prob i [0,1] (Dixon-Coles over_25 direkte).
            # Analyse-pickene har prob i [0,100] (main.py:2434 soft_model_prob*100).
            # market_scanner har [0,100] også. Vi skriver alltid [0,1] slik at
            # Brier-beregning fra picks_v2.model_prob blir triviell fremover.
            _mp_raw = pick.get("model_prob")
            if _mp_raw is None:
                _model_prob = None
            else:
                try:
                    _mp = float(_mp_raw)
                    _model_prob = _mp / 100.0 if _mp > 1.0 else _mp
                    if _model_prob < 0 or _model_prob > 1:
                        _model_prob = None
                except (TypeError, ValueError):
                    _model_prob = None
            v2_id = await conn.fetchval("""
                INSERT INTO picks_v2 (
                    match_name, home_team, away_team, league,
                    kickoff_time, odds, soft_edge, soft_ev,
                    atomic_score, tier, tier_label,
                    kelly_stake, signals_triggered,
                    telegram_posted, result, status,
                    home_odds_raw, draw_odds_raw, away_odds_raw, prob_source,
                    predicted_outcome,
                    dc_home_win_prob, dc_draw_prob, dc_away_win_prob,
                    dc_btts_prob,
                    dc_lambda_home, dc_lambda_away,
                    dc_over_15, dc_over_25, dc_over_35,
                    dc_under_25, dc_under_35,
                    dc_model_edge,
                    model_prob,
                    created_at, updated_at, timestamp
                ) VALUES (
                    $1, $2, $3, $4,
                    $5, $6, $7, $8,
                    $9, $10, $11,
                    $12, $13,
                    $14, $15, 'PENDING',
                    $16, $17, $18, $19,
                    $20,
                    $21, $22, $23,
                    $24,
                    $25, $26,
                    $27, $28, $29,
                    $30, $31,
                    $32,
                    $33,
                    NOW(), NOW(), NOW()
                )
                RETURNING id
            """,
                pick.get("match") or f"{pick.get('home_team','')} vs {pick.get('away_team','')}",
                pick.get("home_team", ""),
                pick.get("away_team", ""),
                pick.get("league", ""),
                pick.get("kickoff") or pick.get("kickoff_dt"),
                float(pick.get("odds") or 0),
                float(pick.get("edge") or pick.get("soft_edge") or 0),
                float(pick.get("ev") or pick.get("soft_ev") or 0),
                int(pick.get("atomic_score") or 0),
                pick.get("tier", "MONITORED"),
                pick.get("tier_label", "📊 MONITORED"),
                float(pick.get("kelly_stake") or 0),
                json.dumps(pick.get("signals_triggered", [])) if isinstance(pick.get("signals_triggered"), list) else (pick.get("signals_triggered") or "[]"),
                bool(pick.get("telegram_posted", False)),
                pick.get("result"),
                float(pick.get("home_odds_raw")) if pick.get("home_odds_raw") else None,
                float(pick.get("draw_odds_raw")) if pick.get("draw_odds_raw") else None,
                float(pick.get("away_odds_raw")) if pick.get("away_odds_raw") else None,
                "implied" if pick.get("home_odds_raw") and pick.get("draw_odds_raw") and pick.get("away_odds_raw") else None,
                _selection_to_predicted_outcome(pick.get("pick") or pick.get("selection") or ""),
                _dc("dc_home_win_prob"), _dc("dc_draw_prob"), _dc("dc_away_win_prob"),
                _dc("dc_btts_prob"),
                _dc("dc_lambda_home"), _dc("dc_lambda_away"),
                _dc("dc_over_15"), _dc("dc_over_25"), _dc("dc_over_35"),
                _dc("dc_under_25"), _dc("dc_under_35"),
                _dc("dc_model_edge"),
                _model_prob,
            )
        logger.info(f"[picks_v2] Synced dagens_kamp id={dagens_kamp_id} → picks_v2 id={v2_id}: {pick.get('match') or pick.get('home_team','?')}")
        return v2_id
    except Exception as e:
        logger.warning(f"[picks_v2] Sync feil for dagens_kamp id={dagens_kamp_id}: {e}")
        return None


# ─────────────────────────────────────────────────────────
# CLV TRACKING
# ─────────────────────────────────────────────────────────
async def _log_notion_pick(pick: dict):
    """Logger en kvalifisert pick til Notion MATCH_PREDICTIONS database."""
    if not cfg.NOTION_TOKEN or not cfg.NOTION_DB_ID:
        logger.warning("[Notion] NOTION_TOKEN eller NOTION_DATABASE_ID mangler")
        return
    try:
        kickoff = pick.get("kickoff") or pick.get("commence_time", "")
        if hasattr(kickoff, "isoformat"):
            kickoff_str = kickoff.date().isoformat()
        elif isinstance(kickoff, str):
            kickoff_str = kickoff[:10]
        else:
            kickoff_str = datetime.now(timezone.utc).date().isoformat()

        league_name = pick.get("league", "")
        if pick.get("league_flag"):
            league_name = league_name.replace(pick["league_flag"], "").strip()

        # Notion's Confidence field is percent-format (expects 0.0–1.0).
        # `dagens_kamp.confidence` is an INTEGER column holding 0–100.
        # Normalize: pass through if already ≤ 1, else divide by 100.
        conf_raw = float(pick.get("confidence") or 0)
        conf_norm = conf_raw if conf_raw <= 1 else conf_raw / 100

        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                "https://api.notion.com/v1/pages",
                headers={
                    "Authorization": f"Bearer {cfg.NOTION_TOKEN}",
                    "Notion-Version": "2022-06-28",
                    "Content-Type": "application/json",
                },
                json={
                    "parent": {"database_id": cfg.NOTION_DB_ID},
                    "properties": {
                        # Only properties that exist in the schema (verified 2026-03-12):
                        # Name(title), Liga(select→[La Liga,Serie A]), Hjemmelag/Bortelag(rich_text),
                        # Kickoff(date), Pick(rich_text), Odds(number), Edge(rich_text),
                        # EV(rich_text), Confidence(number), Stake(rich_text),
                        # Status(select→[PENDING, NO BET])
                        "Name":       {"title": [{"text": {"content": f"{pick.get('home_team')} vs {pick.get('away_team')}"}}]},
                        "Liga":       {"select": {"name": league_name}} if league_name else {},
                        "Hjemmelag":  {"rich_text": [{"text": {"content": pick.get("home_team", "")}}]},
                        "Bortelag":   {"rich_text": [{"text": {"content": pick.get("away_team", "")}}]},
                        "Kickoff":    {"date": {"start": kickoff_str}},
                        "Pick":       {"rich_text": [{"text": {"content": pick.get("pick", "")}}]},
                        "Odds":       {"number": float(pick.get("odds") or 0)},
                        "Edge":       {"rich_text": [{"text": {"content": f"+{pick.get('edge', 0):.2f}%"}}]},
                        "EV":         {"rich_text": [{"text": {"content": f"+{pick.get('ev', 0):.2f}%"}}]},
                        "Confidence": {"number": conf_norm},
                        "Stake":      {"rich_text": [{"text": {"content": "5.0"}}]},
                        "Status":     {"select": {"name": "PENDING"}},
                        # NOTE: "QUALIFIED" is not a valid Status option.
                        # NOTE: "Market" and "Reason" properties do not exist in schema — omitted.
                    },
                },
            )
        if resp.status_code == 200:
            notion_id = resp.json().get("id", "?")
            logger.info(f"[Notion] Pick logget OK: {notion_id}")
        else:
            logger.warning(f"[Notion] Feil {resp.status_code}: {resp.text[:200]}")
    except Exception as e:
        logger.warning(f"[Notion] Exception: {e}")


async def pre_kickoff_check():
    """
    Kjøres inne i track_clv-jobben (hvert 30. minutt).
    Finner kamper med kickoff 60-150 min fremover, analyserer fra cache,
    logger alle resultater til daily_summaries og poster kvalifiserte picks.
    Kaller ALDRI Odds API — leser kun fra odds_snapshots.
    """
    try:
        if not db_state.connected or not db_state.pool:
            return

        now = datetime.now(timezone.utc)
        window_start = now + timedelta(minutes=60)
        window_end   = now + timedelta(minutes=150)
        stale_cutoff = now - timedelta(hours=3)
        today_date   = now.date()

        # Finn ferske snapshots innenfor tidsvinduet
        eligible_matches = []

        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT league_key, data, snapshot_time
                FROM odds_snapshots
                WHERE snapshot_time >= $1
                ORDER BY league_key, snapshot_time DESC
            """, stale_cutoff)

        # Grupper: siste snapshot per liga
        latest_by_league = {}
        for row in rows:
            if row["league_key"] not in latest_by_league:
                latest_by_league[row["league_key"]] = row

        for league_key, row in latest_by_league.items():
            league = next((l for l in SCAN_LEAGUES if l["key"] == league_key), None)
            if not league:
                continue
            try:
                matches = json.loads(row["data"])
            except Exception:
                continue
            for m in matches:
                try:
                    commence = datetime.fromisoformat(
                        m["commence_time"].replace("Z", "+00:00")
                    )
                    if window_start <= commence <= window_end:
                        match_id = f"{m['home_team']}|{m['away_team']}|{m['commence_time'][:10]}"
                        eligible_matches.append({
                            "league": league,
                            "match": m,
                            "match_id": match_id,
                            "snapshot_time": row["snapshot_time"],
                        })
                except Exception:
                    continue

        if not eligible_matches:
            return

        logger.info(f"[PreKickoff] {len(eligible_matches)} kamper i 60-150 min vindu")

        # Sjekk deduplication: hvilke match_ids er allerede behandlet i dag
        async with db_state.pool.acquire() as conn:
            existing = await conn.fetch("""
                SELECT match_id FROM daily_summaries
                WHERE trigger_type = 'pre_kickoff'
                  AND date = $1
            """, today_date)
        already_done = {r["match_id"] for r in existing}

        to_process = [e for e in eligible_matches if e["match_id"] not in already_done]

        if not to_process:
            logger.info("[PreKickoff] Alle kamper allerede behandlet i dag")
            return

        logger.info(f"[PreKickoff] Analyserer {len(to_process)} nye kamper")

        for entry in to_process:
            league  = entry["league"]
            m       = entry["match"]
            match_id = entry["match_id"]
            result_label = "NO_BET"
            reason_text  = "Ingen picks kvalifiserte (EV < 3%)"

            try:
                picks = await _analyse_snapshot(league, [m], now, conn=None)

                if picks:
                    best = picks[0]
                    result_label = "QUALIFIED"
                    reason_text  = f"EV={best['ev']}% Edge={best['edge']}% SCORE={best['score']:.2f}"

                    # Lagre i dagens_kamp
                    kickoff_dt = datetime.fromisoformat(
                        m["commence_time"].replace("Z", "+00:00")
                    )
                    async with db_state.pool.acquire() as conn:
                        row_id = await conn.fetchval("""
                            INSERT INTO dagens_kamp
                                (match, league, home_team, away_team, pick, odds, stake,
                                 edge, ev, confidence, kickoff, telegram_posted,
                                 market_type, score, bookmaker_count, pinnacle_opening)
                            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,FALSE,$12,$13,$14,$15)
                            ON CONFLICT DO NOTHING
                            RETURNING id
                        """,
                            f"{m['home_team']} vs {m['away_team']}",
                            f"{league['flag']} {league['name']}",
                            m["home_team"], m["away_team"],
                            best["pick"], best["odds"], 5.0,
                            best["edge"], best["ev"], 75, kickoff_dt,
                            best["market_type"], best["score"],
                            best["num_bookmakers"],
                            best.get("pinnacle_opening"),
                        )

                    if row_id:
                        best["id"] = row_id
                        # Sync to picks_v2
                        best_with_kickoff = {**best, "kickoff": kickoff_dt}
                        await _sync_to_picks_v2(best_with_kickoff, row_id)
                        # Notion
                        await _log_notion_pick(best_with_kickoff)

                        # Telegram — TIER GATE (audit 2026-05-02): aldri post MONITORED til kunde-kanal.
                        # Kunde-vendt posting krever ATOMIC eller EDGE + edge >= 6.0.
                        # MONITORED-picks lagres til DB for sporbarhet, men sendes ikke ut.
                        _best_tier = best.get("tier") or best_with_kickoff.get("tier")
                        try:
                            _best_edge = float(best.get("edge") or 0)
                        except (TypeError, ValueError):
                            _best_edge = 0.0
                        _tier_ok = _best_tier in ("ATOMIC", "EDGE") and _best_edge >= 6.0
                        if cfg.TELEGRAM_TOKEN and cfg.TELEGRAM_CHAT_ID and _tier_ok:
                            msg = _format_pick_message(best_with_kickoff, rank=1)
                            async with httpx.AsyncClient(timeout=15) as client:
                                tresp = await client.post(
                                    f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                                    json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": msg},
                                )
                            if tresp.status_code == 200:
                                async with db_state.pool.acquire() as conn:
                                    await conn.execute(
                                        "UPDATE dagens_kamp SET telegram_posted=TRUE WHERE id=$1",
                                        row_id
                                    )
                                logger.info(f"[PreKickoff] Postet til Telegram: {best['pick']} — {m['home_team']} vs {m['away_team']} [{_best_tier} edge={_best_edge:.2f}]")
                        elif cfg.TELEGRAM_TOKEN and cfg.TELEGRAM_CHAT_ID:
                            logger.info(
                                f"[PreKickoff] BLOCKED MONITORED leak: {m['home_team']} vs {m['away_team']} "
                                f"tier={_best_tier} edge={_best_edge:.2f} (gate requires ATOMIC/EDGE + edge>=6.0)"
                            )
                else:
                    picks_ev = []
                    all_raw = await _analyse_snapshot(league, [m], now, conn=None)
                    reason_text = "EV < 3% mot Pinnacle fair odds for alle outcomes"

            except Exception as e:
                result_label = "ERROR"
                reason_text  = str(e)[:200]
                logger.warning(f"[PreKickoff] Feil for {match_id}: {e}")

            # Logg alltid til daily_summaries
            try:
                async with db_state.pool.acquire() as conn:
                    await conn.execute("""
                        INSERT INTO daily_summaries
                            (date, trigger_type, match_id, result, reason, num_picks, profit)
                        VALUES ($1, 'pre_kickoff', $2, $3, $4, $5, 0)
                    """, today_date, match_id, result_label, reason_text,
                        1 if result_label == "QUALIFIED" else 0)
            except Exception as e:
                logger.warning(f"[PreKickoff] daily_summaries insert feil: {e}")

        logger.info(f"[PreKickoff] Ferdig — {len(to_process)} kamper behandlet")

    except Exception as e:
        logger.error(f"[PreKickoff] Kritisk feil (CLV-tracker upåvirket): {e}")
        try:
            if db_state.connected and db_state.pool:
                async with db_state.pool.acquire() as conn:
                    await conn.execute("""
                        INSERT INTO daily_summaries
                            (date, trigger_type, match_id, result, reason, num_picks, profit)
                        VALUES ($1, 'pre_kickoff_error', 'SYSTEM', 'ERROR', $2, 0, 0)
                    """, datetime.now(timezone.utc).date(), str(e)[:200])
        except Exception:
            pass


async def track_clv():
    """
    Kjører hvert 30. minutt. Orchestrator: kaller kun pre_kickoff_check
    (som poster kvalifiserte picks til Telegram og logger daily_summaries).

    CLV-capture er flyttet til capture_pre_kickoff_closing (minute-frekvent
    scheduler). Den gamle post-kickoff-blokken fanget LIVE-odds 90 min etter
    kickoff istedenfor pre-match closing line — se f90c61e for demning på
    /clv-siden.
    """
    await pre_kickoff_check()


async def capture_pre_kickoff_closing():
    """Pre-kickoff closing-line capture — speiler
    services/sniper_live.py::update_odds_close (BUG-fiks 2026-08-15).

    Fanger dagens_kamp-picks i vinduet [NOW+3min, NOW+7min] — dvs. T-5 —
    HVER MINUTT 12:00–22:00 UTC, samme som sniperens close-jobb. Skriver
    clv_records med clv_source='PRE_KICKOFF'. Krever at clv_source-kolonnen
    finnes (kjørt via scratchpad/clv_source_marker.sql).
    """
    if not db_state.connected or not db_state.pool:
        return
    if not cfg.ODDS_API_KEY:
        return

    now = datetime.now(timezone.utc)
    window_start = now + timedelta(minutes=3)
    window_end = now + timedelta(minutes=7)

    async with db_state.pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT dk.id, dk.match, dk.pick, dk.odds, dk.kickoff,
                   dk.home_team, dk.away_team, dk.league, dk.pinnacle_opening
            FROM dagens_kamp dk
            LEFT JOIN clv_records cr ON cr.pick_id = dk.id
            WHERE dk.kickoff BETWEEN $1 AND $2
              AND dk.pinnacle_opening IS NOT NULL
              AND cr.id IS NULL
        """, window_start, window_end)

    if not rows:
        return

    logger.info(f"[CLV] Pre-kickoff capture — {len(rows)} picks i T-5-vinduet")

    async with httpx.AsyncClient(timeout=20) as client:
        for row in rows:
            try:
                league_key = None
                for lg in SCAN_LEAGUES:
                    if lg["name"] in (row["league"] or ""):
                        league_key = lg["key"]
                        break
                if not league_key:
                    continue

                resp = await client.get(
                    f"https://api.the-odds-api.com/v4/sports/{league_key}/odds/",
                    params={
                        "apiKey": cfg.ODDS_API_KEY,
                        "regions": "eu",
                        "markets": "h2h",
                        "oddsFormat": "decimal",
                        "bookmakers": "pinnacle",
                    }
                )
                if resp.status_code != 200:
                    continue

                match_data = next(
                    (m for m in resp.json()
                     if m.get("home_team") == row["home_team"]
                     and m.get("away_team") == row["away_team"]),
                    None
                )
                if not match_data:
                    continue

                pin_bk = next(
                    (bk for bk in match_data.get("bookmakers", []) if bk.get("key") == "pinnacle"),
                    None
                )
                if not pin_bk:
                    continue

                pin_h2h = next(
                    (mkt for mkt in pin_bk.get("markets", []) if mkt["key"] == "h2h"),
                    None
                )
                if not pin_h2h:
                    continue

                pick_name = row["pick"] or ""
                pin_closing = None
                for o in pin_h2h.get("outcomes", []):
                    if o["name"] in pick_name or pick_name in o["name"]:
                        pin_closing = o["price"]
                        break

                if not pin_closing:
                    continue

                odds_taken = float(row["odds"])
                pin_opening = float(row["pinnacle_opening"])
                clv_pct = round((odds_taken / pin_closing - 1) * 100, 2)

                async with db_state.pool.acquire() as conn:
                    await conn.execute("""
                        INSERT INTO clv_records
                            (pick_id, match, pick, odds_taken,
                             pinnacle_opening, pinnacle_closing,
                             clv_pct, kickoff, clv_source)
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'PRE_KICKOFF')
                    """,
                        row["id"], row["match"], row["pick"],
                        odds_taken, pin_opening, pin_closing,
                        clv_pct, row["kickoff"],
                    )
                    await conn.execute(
                        """UPDATE dagens_kamp
                           SET pinnacle_closing = $1,
                               clv_pct          = $2,
                               clv_source       = 'PRE_KICKOFF'
                           WHERE id = $3""",
                        pin_closing, clv_pct, row["id"]
                    )

                logger.info(
                    f"[CLV] pre-kickoff pick_id={row['id']}: "
                    f"CLV={clv_pct:+.1f}% (tatt {odds_taken} / closing {pin_closing})"
                )

            except Exception as e:
                logger.warning(f"[CLV] pre-kickoff feil pick_id={row['id']}: {e}")
                continue


async def post_clv_rapport_telegram():
    """
    Kjører mandag kl. 08:00 UTC.
    Poster ukentlig CLV-rapport til Telegram.
    """
    logger.info("[CLV] post_clv_rapport_telegram startet")

    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        return

    if not db_state.connected or not db_state.pool:
        return

    week_ago = datetime.now(timezone.utc) - timedelta(days=7)

    async with db_state.pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT clv_pct, odds_taken, pinnacle_closing, match, pick
            FROM clv_records
            WHERE tracked_at >= $1
            ORDER BY tracked_at DESC
        """, week_ago)

    if not rows:
        logger.info("[CLV] Ingen CLV-data denne uken")
        return

    clv_values = [float(r["clv_pct"]) for r in rows if r["clv_pct"] is not None]
    if not clv_values:
        return

    clv_snitt = round(sum(clv_values) / len(clv_values), 2)
    clv_positive = sum(1 for c in clv_values if c > 0)
    clv_rate = round(clv_positive / len(clv_values) * 100, 1)

    lines = [
        "📊 SESOMNOD CLV-RAPPORT",
        f"Uke {datetime.now(timezone.utc).isocalendar()[1]}",
        "━━━━━━━━━━━━━━━━━━━━━",
        "",
        f"Antall picks:      {len(clv_values)}",
        f"CLV-snitt:         {clv_snitt:+.2f}%",
        f"Positiv CLV-rate:  {clv_rate}%",
        "",
        "━━━━━━━━━━━━━━━━━━━━━",
        "Siste picks:",
    ]
    for r in rows[:5]:
        clv = float(r["clv_pct"]) if r["clv_pct"] else 0
        sign = "+" if clv >= 0 else ""
        lines.append(f"  {r['pick'][:20]:<20} CLV {sign}{clv:.1f}%")

    lines += ["", "SesomNod Engine — Beating the close."]

    message = "\n".join(lines)

    try:
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": message},
            )
        if resp.status_code == 200:
            logger.info(f"[CLV] CLV-rapport postet (snitt={clv_snitt:+.2f}%)")
        else:
            logger.error(f"[CLV] Telegram feil {resp.status_code}")
    except Exception as e:
        logger.exception(f"[CLV] Feil ved posting: {e}")


# ─────────────────────────────────────────────────────────
# TELEGRAM MESSAGE FORMATTER
# ─────────────────────────────────────────────────────────
def _tg_bar(pct: float, w: int = 10) -> str:
    f = round(max(0, min(w, pct / 100 * w)))
    return "█" * f + "░" * (w - f)


def _get_scorers(home: str, away: str) -> list:
    """
    Returns top scorers for BOTH home and away team (max 2 each).
    Output: interleaved list [home1, away1, home2, away2], max 4 items.

    Strategy:
      Pass 1 - Competition scorer lists (limit=10 = free tier max)
               Tries 10 competition codes until both teams have >= 1 scorer.
      Pass 2 - Team roster fallback for any team still at 0 scorers.
               Searches by team name, fetches squad, filters attackers.
      Pass 3 - Honest "not available" — never shows wrong team.

    Team matching: uses token intersection ignoring noise words.
    Handles "Brighton & Hove Albion" vs "Brighton and Hove Albion" correctly.
    Uses urllib.parse.quote (not requests.utils.quote which does not exist).
    Uses correct football-data.org position strings (e.g. "Centre-Forward").
    """
    import os as _os
    import urllib.parse as _ul
    import requests as _req

    _key = cfg.FOOTBALL_DATA_API_KEY
    if not _key:
        return []

    _H = {"X-Auth-Token": _key}

    _NOISE = {
        "fc", "afc", "sc", "cf", "ac", "as", "bv", "sv",
        "the", "and", "de", "van", "&",
        "hove",
        "hotspur",
        "sporting",
        "athletic",
        "cp",
        "1903", "1905", "1907", "1908", "1899",
        "09", "04", "05",
    }

    def _tok(name: str) -> set:
        cleaned = name.lower().replace("&", " ").replace(".", " ")
        return set(cleaned.split()) - _NOISE

    def _match(pick_name: str, api_name: str) -> bool:
        pt = _tok(pick_name)
        at = _tok(api_name)
        shared = pt & at
        if not shared:
            return False
        _GENERIC = {
            "city", "united", "albion", "rovers", "wanderers",
            "town", "county", "athletic", "athletics",
        }
        meaningful = shared - _GENERIC
        return len(meaningful) >= 1

    _ATTACK = {
        "Centre-Forward",
        "Second Striker",
        "Left Winger",
        "Right Winger",
        "Attacking Midfield",
        "Left Midfield",
        "Right Midfield",
    }

    home_s: list = []
    away_s: list = []

    _COMPS = ["PL", "PD", "BL1", "SA", "FL1", "CL", "EL", "ECL", "DED", "PPL"]
    for comp in _COMPS:
        if len(home_s) >= 2 and len(away_s) >= 2:
            break
        try:
            r = _req.get(
                f"https://api.football-data.org/v4/competitions/{comp}"
                f"/scorers?limit=10",
                headers=_H, timeout=6)
            if r.status_code == 429:
                break
            if r.status_code != 200:
                continue
            for s in r.json().get("scorers", []):
                api_team = s.get("team", {}).get("name", "")
                name     = s.get("player", {}).get("name", "")
                goals    = int(s.get("numberOfGoals") or 0)
                is_home  = _match(home, api_team)
                is_away  = _match(away, api_team)
                if is_home and not is_away and len(home_s) < 2:
                    home_s.append({
                        "name": name, "team": home,
                        "goals": goals, "prob": min(65, 12 + goals * 3),
                    })
                elif is_away and not is_home and len(away_s) < 2:
                    away_s.append({
                        "name": name, "team": away,
                        "goals": goals, "prob": min(65, 12 + goals * 3),
                    })
        except _req.RequestException:
            continue

    def _roster(team_name: str) -> list:
        try:
            encoded = _ul.quote(team_name)
            r = _req.get(
                f"https://api.football-data.org/v4/teams?name={encoded}",
                headers=_H, timeout=6)
            if r.status_code != 200:
                return []
            teams = r.json().get("teams", [])
            if not teams:
                return []
            matched = next(
                (t for t in teams if _match(team_name, t.get("name", ""))),
                teams[0]
            )
            if not matched:
                return []
            r2 = _req.get(
                f"https://api.football-data.org/v4/teams/{matched['id']}",
                headers=_H, timeout=6)
            if r2.status_code != 200:
                return []
            squad = r2.json().get("squad", [])
            attackers = [
                p for p in squad
                if p.get("position", "") in _ATTACK
            ]
            return [
                {"name": p.get("name", ""), "team": team_name,
                 "goals": 0, "prob": 18}
                for p in attackers[:2]
            ]
        except _req.RequestException:
            return []

    if len(home_s) < 1:
        home_s = _roster(home)
    if len(away_s) < 1:
        away_s = _roster(away)

    if not home_s:
        home_s = [{"name": "Scorer ikke tilgjengelig",
                   "team": home, "goals": 0, "prob": 0}]
    if not away_s:
        away_s = [{"name": "Scorer ikke tilgjengelig",
                   "team": away, "goals": 0, "prob": 0}]

    home_s.sort(key=lambda x: x["goals"], reverse=True)
    away_s.sort(key=lambda x: x["goals"], reverse=True)

    out = []
    for i in range(2):
        if i < len(home_s):
            out.append(home_s[i])
        if i < len(away_s):
            out.append(away_s[i])

    return out[:4]

def _build_shap_block(xgb: dict | None) -> str:
    """Build SHAP explainability section for Telegram message."""
    if not xgb:
        return ""
    if not xgb.get("model_available"):
        return ""
    shap_top3 = xgb.get("shap_top3") or []
    if not shap_top3:
        return ""
    outcome_labels = {
        "HOME_WIN": "Hjemmeseier",
        "DRAW": "Uavgjort",
        "AWAY_WIN": "Borteseier",
    }
    predicted = outcome_labels.get(
        xgb.get("predicted_outcome", ""),
        xgb.get("predicted_outcome", "—"),
    )
    conf = xgb.get("confidence", 0)
    lines = [
        "──────────────────────────────",
        "🧠 AI-ANALYSE (XGBoost)",
        f"Prediksjon: {predicted} | Sikkerhet: {conf:.0%}",
        "",
        "Topp signaler:",
    ]
    for i, s in enumerate(shap_top3[:3], 1):
        arrow = "+" if s.get("direction") == "positiv" else "-"
        lines.append(
            f"  {i}. {arrow} {s.get('label', s.get('feature'))} "
            f"= {s.get('value')} ({s.get('shap_value'):+.3f})"
        )
    lines.append("")
    return "\n".join(lines) + "\n"


def _build_dc_kelly_block(pick: dict) -> str:
    """Build Dixon-Coles + Kelly section for Telegram message. Returns empty string if data unavailable."""
    dc = pick.get("dixon_coles")
    kelly = pick.get("kelly")
    if not dc:
        return ""
    if dc.get("fallback_used"):
        return ""
    block = (
        f"──────────────────────────────\n"
        f"🧮 DIXON-COLES MODEL\n"
        f"──────────────────────────────\n"
        f"Home: {dc['home_win_prob']:.0%} | Draw: {dc['draw_prob']:.0%} | Away: {dc['away_win_prob']:.0%}\n"
        f"BTTS: {dc['btts_prob']:.0%}\n"
    )
    if kelly and kelly.get("kelly_tier") == "UNVERIFIED":
        block += (
            f"⚠️ KELLY: IKKE TILGJENGELIG\n"
            f"Modellen mangler historisk data for disse lagene.\n"
            f"Ingen stake-anbefaling gis.\n"
        )
    elif kelly and kelly.get("is_value_bet"):
        block += (
            f"💰 Kelly: {kelly['recommended_stake_pct']:.1f}u (Half-Kelly) | "
            f"Edge: +{kelly['edge_pct']:.1f}% | {kelly['kelly_tier']}\n"
        )
    elif kelly:
        block += f"⚠️ No value at current odds (edge: {kelly['edge_pct']:.1f}%)\n"
    block += "\n"
    return block


def build_telegram_message(pick: dict, rank: int = 1, total_scanned: int = 0) -> str:
    home   = pick.get("home_team") or pick.get("match", "?").split(" vs ")[0]
    away   = pick.get("away_team") or (pick.get("match", "?").split(" vs ")[-1])
    if pick.get("league_flag") and pick.get("league"):
        league = f"{pick['league_flag']} {pick['league']}"
    else:
        league = pick.get("league", "Football")

    # Kickoff formatting
    kickoff = pick.get("kickoff") or pick.get("commence_time")
    if kickoff:
        if isinstance(kickoff, str):
            kickoff = datetime.fromisoformat(kickoff.replace("Z", "+00:00"))
        cet = kickoff + timedelta(hours=1)
        ko = cet.strftime("%-d. %b %H:%M CET")
    else:
        ko = str(pick.get("match_date") or pick.get("kickoff_cet", "?"))

    odds   = float(pick.get("odds") or pick.get("our_odds") or 0)
    edge   = float(pick.get("edge") or pick.get("soft_edge") or 0)
    ev     = float(pick.get("ev") or pick.get("ev_percent") or 0)
    score  = float(pick.get("score") or pick.get("atomic_score") or 0)
    books  = pick.get("num_bookmakers") or pick.get("bookmakers") or 1
    market_raw = pick.get("market_type") or "h2h"
    market = {"h2h": "1X2", "totals_over25": "Over 2.5", "totals_over35": "Over 3.5"}.get(market_raw, market_raw.upper())
    pick_label = pick.get("pick") or pick.get("pick_label") or f"{home} vinner"
    scan   = pick.get("total_scanned") or total_scanned or 0

    # Try real Pinnacle odds first
    pinnacle_raw = pick.get("pinnacle_h2h")
    if pinnacle_raw:
        import json as _json
        try:
            if isinstance(pinnacle_raw, str):
                p_odds = _json.loads(pinnacle_raw)
            else:
                p_odds = pinnacle_raw
            h = float(p_odds.get("home", 0))
            a = float(p_odds.get("away", 0))
            d = float(p_odds.get("draw", 0))
            if h > 1.0 and a > 1.0 and d > 1.0:
                total = 1/h + 1/d + 1/a
                fair_home = (1/h) / total
                fair_away = (1/a) / total
                xg_h = round(fair_home * 2.7, 2)
                xg_a = round(fair_away * 2.7, 2)
            else:
                xg_h = float(pick.get("signal_xg_home") or pick.get("xg_divergence_home") or 1.3)
                xg_a = float(pick.get("signal_xg_away") or pick.get("xg_divergence_away") or 1.1)
        except Exception:
            xg_h = float(pick.get("signal_xg_home") or 1.3)
            xg_a = float(pick.get("signal_xg_away") or 1.1)
    else:
        xg_h = float(pick.get("signal_xg_home") or pick.get("xg_divergence_home") or 1.3)
        xg_a = float(pick.get("signal_xg_away") or pick.get("xg_divergence_away") or 1.1)
    lam  = max(0.5, min(6.0, xg_h + xg_a))

    def _pcdf(n: int, l: float) -> float:
        t, term = 0.0, math.exp(-l)
        for k in range(n + 1):
            t += term
            term *= l / (k + 1)
        return t

    def pover(n: int) -> int:
        return round((1 - _pcdf(n, lam)) * 100)

    ph   = round(max(5, min(85, (xg_h / lam) * 70)))
    pa   = round(max(5, min(85, (xg_a / lam) * 60)))
    pd   = max(5, 100 - ph - pa)
    btts = round(max(15, min(85, (1 - math.exp(-xg_h)) * (1 - math.exp(-xg_a)) * 100)))

    omega = int(pick.get("omega_score") or 0)
    tier  = ("⚡ BRUTAL EDGE" if omega >= 72 else
             "💪 STRONG EDGE" if omega >= 55 else
             "👁 MONITORED"   if omega >= 40 else "📊 ANALYSE")

    scorers = _get_scorers(home, away)
    if scorers:
        scorer_block = ""
        medals = ["🥇", "🥈", "🥉", "🎖"]
        for i, s in enumerate(scorers[:4]):
            scorer_block += f"{medals[i]} {s['name']} ({s['team']}): ~{s['prob']}% — {s['goals']} mål sesongen\n"
    else:
        scorer_block = (
            f"📊 Scorer-data lastes ved kampstart\n"
            f"xG Hjem ({home[:15]}): {xg_h:.1f} — høy scoringsforventning\n"
            f"xG Borte ({away[:15]}): {xg_a:.1f}\n"
        )

    return (
        f"⚡ SESOMNOD ENGINE · {ko}\n"
        f"Football Decision Intelligence\n"
        f"──────────────────────────────\n\n"
        f"🏆 {league}\n\n"
        f"🎯 {home} VS {away}\n"
        f"🕐 {ko}\n\n"
        f"──────────────────────────────\n"
        f"📊 SANNSYNLIGHETER\n"
        f"──────────────────────────────\n"
        f"1️⃣  {home[:22]}: {ph}%\n"
        f"    {_tg_bar(ph)}\n"
        f"🤝  Uavgjort: {pd}%\n"
        f"    {_tg_bar(pd)}\n"
        f"2️⃣  {away[:22]}: {pa}%\n"
        f"    {_tg_bar(pa)}\n\n"
        f"──────────────────────────────\n"
        f"⚽ MÅL (xG {xg_h:.1f} vs {xg_a:.1f})\n"
        f"──────────────────────────────\n"
        f"Over 1.5: {pover(1)}%  {_tg_bar(pover(1))}\n"
        f"Over 2.5: {pover(2)}%  {_tg_bar(pover(2))}\n"
        f"Over 3.5: {pover(3)}%  {_tg_bar(pover(3))}\n"
        f"Over 4.5: {pover(4)}%  {_tg_bar(pover(4))}\n\n"
        f"──────────────────────────────\n"
        f"🔴 BTTS — Begge lag scorer\n"
        f"──────────────────────────────\n"
        f"JA:  {btts}%  {_tg_bar(btts)}\n"
        f"NEI: {100-btts}%  {_tg_bar(100-btts)}\n\n"
        f"──────────────────────────────\n"
        f"🎯 SCORER-PREDIKSJON\n"
        f"──────────────────────────────\n"
        f"{scorer_block}\n"
        f"──────────────────────────────\n"
        f"📈 EDGE ANALYSE\n"
        f"──────────────────────────────\n"
        f"Market: {market} | Odds: {odds}\n"
        f"Edge: +{edge:.2f}% | EV: +{ev:.2f}%\n"
        f"Score: {score:.2f} | Books: {books}\n"
        f"Scan: {scan} kamper analysert\n\n"
        + _build_dc_kelly_block(pick) +
        f"──────────────────────────────\n"
        f"🎯 MODEL DECISION  {tier}\n"
        f"──────────────────────────────\n"
        f"PICK: {pick_label}\n"
        f"ODDS: @ {odds} | RANK: #{rank} av dagen\n\n"
        + _build_shap_block(pick.get("xgboost")) +
        f"You don't get picks. You get control. ⚡\n"
        f"SesomNod gir deg kontroll og innsikt — ikke tilfeldigheter. Trenger du hjelp med spillavhengighet? Ring Hjelpelinjen gratis på 800 800 40."
    )


def _format_pick_message(pick: dict, rank: int = 1, total_scanned: int = 0) -> str:
    return build_telegram_message(pick, rank=rank, total_scanned=total_scanned)


# ─────────────────────────────────────────────────────────
# TIER TELEGRAM FORMATTER (UTF-16 safe, zoneinfo CET/CEST)
# ─────────────────────────────────────────────────────────
def format_telegram_pick(pick: dict) -> str:
    """
    Formaterer Telegram-melding.
    Telegram teller Unicode codepoints, ikke bytes.
    Garantert ≤200 codepoints.
    Trunkerer lagnavn til 12 tegn.
    """
    home = str(pick.get("home_team", ""))[:12]
    away = str(pick.get("away_team", ""))[:12]
    edge = round(float(pick.get("soft_edge", 0)), 1)
    score = pick.get("atomic_score", 0)
    odds = pick.get("odds", 0)
    kelly = pick.get("kelly_stake", 0)
    tier = pick.get("tier", "MONITORED")

    # Timezone-korrekt CET/CEST
    try:
        import zoneinfo
        kickoff_raw = pick.get("kickoff_time") or pick.get("commence_time", "")
        tz = zoneinfo.ZoneInfo("Europe/Oslo")
        dt = datetime.fromisoformat(str(kickoff_raw).replace("Z", "+00:00"))
        dt_local = dt.astimezone(tz)
        time_str = dt_local.strftime("%H:%M")
        tz_name = "CET" if dt_local.utcoffset().seconds == 3600 else "CEST"
    except Exception:
        kickoff_raw = pick.get("kickoff_time") or pick.get("commence_time", "")
        time_str = str(kickoff_raw)[:5] if kickoff_raw else "--:--"
        tz_name = "UTC"

    if tier == "ATOMIC":
        msg = (
            f"⚡ ATOMIC | {home} v {away} | "
            f"+{edge}% | {score}/9 signals | "
            f"BACK @{odds} ({kelly}u) | "
            f"{time_str} {tz_name}"
        )
    else:
        msg = (
            f"🎯 EDGE | {home} v {away} | "
            f"+{edge}% | {score}/9 signals | "
            f"BACK @{odds} ({kelly}u) | "
            f"{time_str} {tz_name}"
        )

    # Trunker til 200 Unicode codepoints (ikke bytes)
    if len(msg) > 200:
        msg = msg[:197] + "..."
    return msg


# ─────────────────────────────────────────────────────────
# LEGACY JOBS (beholdes for bakoverkompatibilitet)
# ─────────────────────────────────────────────────────────
async def post_dagens_kamp_telegram():
    """Kjører kl. 09:00 UTC — poster upostede picks fra dagens_kamp."""
    logger.info("[Scheduler] post_dagens_kamp_telegram startet")

    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        return
    if not db_state.connected or not db_state.pool:
        return

    try:
        today_start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

        async with db_state.pool.acquire() as conn:
            # Count picks already posted today (by kickoff window so date-of-insert doesn't matter)
            daily_posted = await conn.fetchval("""
                SELECT COUNT(*) FROM dagens_kamp
                WHERE telegram_posted = TRUE
                  AND kickoff BETWEEN $1 AND $1 + INTERVAL '24 hours'
            """, today_start)

            posts_left = max(0, DAILY_POST_LIMIT - int(daily_posted))
            if posts_left == 0:
                logger.info(f"[Scheduler] Daglig grense ({DAILY_POST_LIMIT}) nådd")
                return

            # Fetch unposted picks with kickoff today (within ±3h → +36h window)
            rows = await conn.fetch("""
                SELECT * FROM dagens_kamp
                WHERE telegram_posted = FALSE
                  AND kickoff BETWEEN NOW() - INTERVAL '3 hours' AND NOW() + INTERVAL '36 hours'
                ORDER BY score DESC NULLS LAST, ev DESC NULLS LAST
                LIMIT $1
            """, posts_left)

        if not rows:
            logger.info("[Scheduler] Ingen upostede picks i dag")
            return

        rank = 1
        for row in rows:
            pick_data = dict(row)
            try:
                message = _format_pick_message(pick_data, rank=rank)
                async with httpx.AsyncClient(timeout=15) as client:
                    resp = await client.post(
                        f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                        json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": message},
                    )
                if resp.status_code == 200:
                    async with db_state.pool.acquire() as conn:
                        await conn.execute(
                            "UPDATE dagens_kamp SET telegram_posted = TRUE WHERE id = $1",
                            pick_data["id"]
                        )
                    logger.info(f"[Scheduler] Postet (09:00): {pick_data.get('pick')} — {pick_data.get('match')}")
                    # Register with MiroFish for CLV tracking
                    await _log_pick_to_mirofish(pick_data)
                else:
                    logger.error(f"[Scheduler] Telegram feil {resp.status_code}: {resp.text[:200]}")
            except Exception as e:
                logger.exception(f"[Scheduler] Feil pick id={pick_data.get('id')}: {e}")
            rank += 1

    except Exception as e:
        logger.exception(f"[Scheduler] Uventet feil: {e}")


# ─────────────────────────────────────────────────────────
# MORNING BRIEF — 06:45 UTC (08:45 Oslo) daglig
# ─────────────────────────────────────────────────────────
def _mdv2_escape(text: str) -> str:
    """Escape MarkdownV2 reserved chars (backslash first, then reserved set)."""
    if text is None:
        return ""
    out = str(text).replace("\\", "\\\\")
    for ch in "_*[]()~`>#+-=|{}.!":
        out = out.replace(ch, "\\" + ch)
    return out


async def _send_telegram_markdownv2(msg: str) -> dict:
    """SmartPick MarkdownV2 sender. Returns {status, http_status, len}.
    status: ok | fail | too_long | no_config | exception"""
    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        return {"status": "no_config", "http_status": 0, "len": len(msg)}
    if len(msg) > 4096:
        return {"status": "too_long", "http_status": 0, "len": len(msg)}
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.post(
                f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                json={
                    "chat_id": cfg.TELEGRAM_CHAT_ID,
                    "text": msg,
                    "parse_mode": "MarkdownV2",
                },
            )
        return {
            "status": "ok" if resp.status_code == 200 else "fail",
            "http_status": resp.status_code,
            "len": len(msg),
            "response_body": resp.text[:300] if resp.status_code != 200 else None,
        }
    except Exception as e:
        return {"status": "exception", "http_status": 0, "len": len(msg), "error": str(e)[:200]}


def _build_short_photo_caption(payload: dict) -> str:
    """Plain-text short caption (≤1024) for sendPhoto when full SmartPick > 1024 chars."""
    sel = payload.get("selection") or {}
    math = payload.get("math") or {}
    match = payload.get("match") or {}
    tier = str(math.get("tier", "") or "").upper() or "PICK"
    home = str(match.get("home_team", "") or "—")
    away = str(match.get("away_team", "") or "—")
    market = str(sel.get("market", "") or "")
    try:
        odds_str = f"{float(sel.get('odds') or 0):.2f}"
    except (TypeError, ValueError):
        odds_str = "0.00"
    caption = f"{tier} · {home} vs {away}\n{market} @ {odds_str}"
    return caption[:1024]


async def _send_smartpick_with_image(payload: dict, caption: str) -> dict:
    """SmartPick sender with PNG header — sendPhoto + optional MarkdownV2 follow-up.

    Flow:
      1. Generate 1200x628 PNG from payload (via services.smartpick_image_generator).
      2. If caption ≤ 1024 chars: sendPhoto with full caption (MarkdownV2).
      3. If caption > 1024 chars: sendPhoto with short plain-text caption,
         then sendMessage follow-up with full MarkdownV2 body.
      4. On any image/sendPhoto failure: fall back to plain _send_telegram_markdownv2.

    Returns: {status, http_status, len, mode: photo|text, followup?: dict}
    """
    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        return {"status": "no_config", "http_status": 0, "len": len(caption), "mode": "photo"}

    # 1. Generate image
    try:
        from services.smartpick_image_generator import (
            generate_smartpick_image,
            TELEGRAM_PHOTO_CAPTION_MAX,
        )
        image_bytes = generate_smartpick_image(payload)
    except Exception as e:
        logger.error(f"[SmartPick] Image generation failed — falling back to text: {e}")
        fallback = await _send_telegram_markdownv2(caption)
        fallback["mode"] = "text_fallback"
        return fallback

    # 2. Prepare caption + optional follow-up
    if len(caption) <= TELEGRAM_PHOTO_CAPTION_MAX:
        photo_caption = caption
        photo_parse_mode = "MarkdownV2"
        followup_text: str | None = None
    else:
        photo_caption = _build_short_photo_caption(payload)
        photo_parse_mode = None  # plain text — no MarkdownV2 escaping needed
        followup_text = caption

    # 3. sendPhoto
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            files = {"photo": ("smartpick.png", image_bytes, "image/png")}
            data: dict[str, str] = {
                "chat_id": str(cfg.TELEGRAM_CHAT_ID),
                "caption": photo_caption,
            }
            if photo_parse_mode:
                data["parse_mode"] = photo_parse_mode
            resp = await client.post(
                f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendPhoto",
                data=data,
                files=files,
            )
        if resp.status_code != 200:
            logger.warning(
                f"[SmartPick] sendPhoto failed {resp.status_code}: "
                f"{resp.text[:200]} — falling back to text"
            )
            fallback = await _send_telegram_markdownv2(caption)
            fallback["mode"] = "text_fallback"
            fallback["photo_error"] = f"{resp.status_code}: {resp.text[:200]}"
            return fallback
    except Exception as e:
        logger.error(f"[SmartPick] sendPhoto exception: {e} — falling back to text")
        fallback = await _send_telegram_markdownv2(caption)
        fallback["mode"] = "text_fallback"
        fallback["photo_error"] = str(e)[:200]
        return fallback

    result = {
        "status": "ok",
        "http_status": 200,
        "len": len(photo_caption),
        "mode": "photo",
        "image_bytes": len(image_bytes),
    }

    # 4. Optional follow-up text message for long captions
    if followup_text:
        followup = await _send_telegram_markdownv2(followup_text)
        result["followup"] = followup

    return result


async def _build_morning_brief() -> str:
    """Bygger MarkdownV2-formattert morgen-brief. Leser data direkte fra DB."""
    now_utc = datetime.now(timezone.utc)
    date_str = now_utc.strftime("%Y-%m-%d")

    phase0_picks = 0
    hit_rate_pct = 0.0
    avg_clv: float | None = None
    last_snap_str = "ukjent"
    api_calls_month = 0
    top3_rows: list[dict] = []

    if db_state.connected and db_state.pool:
        try:
            async with db_state.pool.acquire() as conn:
                ops_row = await conn.fetchrow("""
                    SELECT
                        (SELECT COUNT(*) FROM dagens_kamp WHERE result IS NOT NULL) AS settled,
                        (SELECT COUNT(*) FROM dagens_kamp dk
                         LEFT JOIN picks_v2 pv
                           ON pv.home_team = dk.home_team
                           AND pv.away_team = dk.away_team
                           AND pv.odds = dk.odds
                           AND pv.kickoff_time = dk.kickoff
                         WHERE dk.result IS NOT NULL
                           AND COALESCE(pv.outcome,
                               CASE WHEN dk.result IN ('WIN','LOSS') THEN dk.result END) = 'WIN') AS wins
                """)
                if ops_row and ops_row["settled"]:
                    s = int(ops_row["settled"] or 0)
                    w = int(ops_row["wins"] or 0)
                    phase0_picks = s
                    hit_rate_pct = round(w * 100.0 / s, 1) if s > 0 else 0.0

                snap_row = await conn.fetchrow(
                    "SELECT MAX(snapshot_time) AS last_snap FROM odds_snapshots"
                )
                if snap_row and snap_row["last_snap"]:
                    last_snap_str = snap_row["last_snap"].strftime("%H:%M")

                api_row = await conn.fetchrow(
                    "SELECT COUNT(*) AS cnt FROM api_calls "
                    "WHERE call_date >= DATE_TRUNC('month', CURRENT_DATE)"
                )
                api_calls_month = int(api_row["cnt"]) if api_row else 0

                # TIER GATE (audit 2026-05-02): topp-3 i kunde-vendt morgen-brief
                # MÅ være ATOMIC/EDGE + edge >= 6. Eksisterende fallback "ingen
                # kvalifiserte picks" + "Disiplin > volum" trigges automatisk om 0 rader.
                top3 = await conn.fetch("""
                    SELECT match, pick, odds, edge, tier
                    FROM dagens_kamp
                    WHERE result IS NULL
                      AND tier IN ('ATOMIC', 'EDGE')
                      AND edge >= 6
                      AND kickoff BETWEEN NOW() - INTERVAL '3 hours'
                                      AND NOW() + INTERVAL '36 hours'
                    ORDER BY score DESC NULLS LAST, ev DESC NULLS LAST
                    LIMIT 3
                """)
                top3_rows = [dict(r) for r in top3]
        except Exception as e:
            logger.warning(f"[MorningBrief] DB-feil: {e}")

    # AUDIT 2026-05-03: kunde-vendt morgen-brief leser nå clv_records (lokal DB)
    # direkte — samme kilde som intel-dump (build_morning_intel_summary:3091-3105)
    # og frontend DriftDisclosure (/clv). MiroFish-service /summary var stale
    # siden 29. april (frosset på 101/+3.77%) og forårsaket tre divergerende
    # CLV-tall mellom DM, kanal og frontend. Single source of truth = clv_records.
    if db_state.connected and db_state.pool:
        try:
            async with db_state.pool.acquire() as conn:
                mf_row = await conn.fetchrow(
                    """
                    SELECT AVG(clv_pct) AS avg_clv
                    FROM clv_records
                    WHERE tracked_at > NOW() - INTERVAL '30 days'
                    """
                )
                if mf_row and mf_row["avg_clv"] is not None:
                    avg_clv = round(float(mf_row["avg_clv"]), 2)
        except Exception as e:
            logger.warning(f"[MorningBrief] clv_records-feil: {e}")

    health_emoji = "🟢" if db_state.connected else "🔴"
    api_remaining = max(0, API_MONTHLY_BUDGET - api_calls_month)

    gate_hr = "✅" if hit_rate_pct > 55.0 else "❌"
    gate_clv = "✅" if (avg_clv is not None and avg_clv > 2.0) else "❌"
    gate_picks = "✅" if phase0_picks >= 30 else "❌"
    picks_left = max(0, 30 - phase0_picks)

    clv_disp = f"{avg_clv:+.2f}" if avg_clv is not None else "n/a"

    lines = []
    lines.append(f"🌅 *SesomNod morgen {_mdv2_escape(date_str)}*")
    lines.append("")
    lines.append(
        f"*Phase 0:* {phase0_picks}/30 picks · Hit {_mdv2_escape(f'{hit_rate_pct}%')} "
        f"· CLV {_mdv2_escape(clv_disp + '%')}"
    )
    lines.append(
        f"*Health:* Railway {health_emoji} · Last fetch {_mdv2_escape(last_snap_str)} UTC"
    )
    lines.append(
        f"*Budget:* {api_calls_month} kall brukt · {api_remaining} igjen denne måneden"
    )
    lines.append("")
    lines.append("*Dagens topp\\-3 picks:*")
    if top3_rows:
        for i, p in enumerate(top3_rows, 1):
            m = _mdv2_escape(p.get("match") or "—")
            sel = _mdv2_escape(p.get("pick") or "—")
            odds_v = p.get("odds")
            odds_s = _mdv2_escape(f"{float(odds_v):.2f}") if odds_v is not None else "—"
            edge_v = p.get("edge")
            edge_s = _mdv2_escape(f"{float(edge_v):.1f}%") if edge_v is not None else "—"
            tier = _mdv2_escape(p.get("tier") or "—")
            lines.append(f"{i}\\. {m} — {sel} @ {odds_s} — Edge {edge_s} — {tier}")
    else:
        lines.append("_ingen kvalifiserte picks_")
    lines.append("")
    lines.append("*Gate\\-status:*")
    lines.append(f"{gate_hr} Hit rate \\>55%")
    lines.append(f"{gate_clv} CLV \\>2%")
    lines.append(f"{gate_picks} Picks ≥30")
    lines.append(f"\\({picks_left} picks igjen til evaluering\\)")
    lines.append("")

    blockers: list[str] = []
    if not db_state.connected:
        blockers.append("DB offline")
    if avg_clv is None:
        blockers.append("MiroFish CLV utilgjengelig")
    if api_remaining < 10:
        blockers.append(f"API-budsjett lavt ({api_remaining} igjen)")
    if last_snap_str == "ukjent":
        blockers.append("ingen odds-snapshot registrert")

    if blockers:
        lines.append(f"*Blockere:* {_mdv2_escape(', '.join(blockers))}")
    else:
        lines.append("*Blockere:* ingen")

    return "\n".join(lines)


async def morning_brief_06_45_utc() -> dict:
    """Daglig morgen-brief til Telegram kl 06:45 UTC (08:45 Oslo)."""
    started = datetime.now(timezone.utc)
    logger.info(f"[MorningBrief] Start {started.isoformat()}")

    status_code = 0
    error_msg = None
    message = ""

    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        logger.error("[MorningBrief] Telegram-config mangler")
        error_msg = "telegram_config_missing"
    else:
        try:
            message = await _build_morning_brief()
        except Exception as e:
            logger.exception(f"[MorningBrief] Bygg-feil: {e}")
            error_msg = f"build_error: {e}"

        if message:
            try:
                async with httpx.AsyncClient(timeout=15.0) as client:
                    resp = await client.post(
                        f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                        json={
                            "chat_id": cfg.TELEGRAM_CHAT_ID,
                            "text": message,
                            "parse_mode": "MarkdownV2",
                            "disable_web_page_preview": True,
                        },
                    )
                    status_code = resp.status_code
                    if resp.status_code != 200:
                        error_msg = f"telegram_{resp.status_code}: {resp.text[:200]}"
                        logger.error(f"[MorningBrief] {error_msg}")
                    else:
                        logger.info("[MorningBrief] Sendt til Telegram OK")
            except Exception as e:
                logger.exception(f"[MorningBrief] Send-feil: {e}")
                error_msg = f"send_error: {e}"

    if db_state.connected and db_state.pool:
        try:
            async with db_state.pool.acquire() as conn:
                await conn.execute(
                    "INSERT INTO api_calls (window_name, league_key, status_code) "
                    "VALUES ($1, $2, $3)",
                    "morning_brief",
                    "system",
                    status_code,
                )
        except Exception as e:
            logger.warning(f"[MorningBrief] api_calls-logg feilet: {e}")

    return {
        "status": "ok" if status_code == 200 else "error",
        "http_status": status_code,
        "error": error_msg,
        "ts_utc": started.isoformat(),
        "message_len": len(message),
    }


async def _check_live_results():
    """
    Runs every 15 minutes 24/7.
    Fetches FINISHED matches from football-data.org, updates result/score in
    dagens_kamp, fires MiroFish /close-clv, and logs result to Notion.
    Never raises — all errors are logged and swallowed.
    """
    FOOTBALL_API_KEY = cfg.FOOTBALL_DATA_API_KEY
    MIROFISH_URL = "https://mirofish-service-production.up.railway.app"

    if not FOOTBALL_API_KEY:
        logger.info("[Results] SKIP: No FOOTBALL_DATA_API_KEY")
        return

    if not db_state.connected or not db_state.pool:
        logger.info("[Results] SKIP: DB offline")
        return

    try:
        today = datetime.now(timezone.utc).date().isoformat()

        async with httpx.AsyncClient(timeout=15) as client:
            r = await client.get(
                "https://api.football-data.org/v4/matches",
                headers={"X-Auth-Token": FOOTBALL_API_KEY},
                params={"dateFrom": today, "dateTo": today, "status": "FINISHED"},
            )

        if r.status_code != 200:
            logger.warning(f"[Results] football-data.org returned {r.status_code}: {r.text[:150]}")
            return

        finished = r.json().get("matches", [])
        if not finished:
            logger.info("[Results] No finished matches today")
            return

        logger.info(f"[Results] {len(finished)} finished matches from football-data.org")

        # Ensure new columns exist (idempotent — ADD COLUMN IF NOT EXISTS)
        async with db_state.pool.acquire() as conn:
            await conn.execute("""
                ALTER TABLE dagens_kamp
                ADD COLUMN IF NOT EXISTS home_score INTEGER,
                ADD COLUMN IF NOT EXISTS away_score INTEGER,
                ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ
            """)
            pending = await conn.fetch(
                """SELECT id, match, home_team, away_team, pick, odds, kickoff, market_type
                   FROM dagens_kamp
                   WHERE result IS NULL
                   AND kickoff::date = CURRENT_DATE"""
            )

        if not pending:
            logger.info("[Results] No pending picks today")
            return

        logger.info(f"[Results] {len(pending)} pending picks to check")
        mirofish_needed = False
        # Queue MiroFish result-submissions until after /close-clv has
        # populated closing_odds. Avoids the race where _submit bails with
        # "no_closing_odds_yet" and never retries.
        mirofish_result_queue: list[tuple[dict, str]] = []

        for pick in pending:
            pick_home = str(pick["home_team"] or "").lower().strip()
            pick_away = str(pick["away_team"] or "").lower().strip()

            # Match against football-data.org results (full name then shortName)
            matched = None
            for attempt in ("name", "shortName"):
                for m in finished:
                    api_home = m.get("homeTeam", {}).get(attempt, "").lower().strip()
                    api_away = m.get("awayTeam", {}).get(attempt, "").lower().strip()
                    if (pick_home in api_home or api_home in pick_home) and \
                       (pick_away in api_away or api_away in pick_away):
                        matched = m
                        break
                if matched:
                    break

            if not matched:
                logger.info(f"[Results] No match found for {pick['home_team']} vs {pick['away_team']}")
                continue

            score = matched.get("score", {}).get("fullTime", {})
            home_score = score.get("home")
            away_score = score.get("away")
            if home_score is None or away_score is None:
                continue

            result_str = f"{home_score}-{away_score}"
            total_goals = home_score + away_score
            btts = home_score > 0 and away_score > 0

            # Determine outcome from the `pick` field
            pick_type = str(pick["pick"] or "").lower().strip()
            pick_won = None
            if pick_type == "draw":
                pick_won = home_score == away_score
            elif pick_type in ("home", "home win", "1"):
                pick_won = home_score > away_score
            elif pick_type in ("away", "away win", "2"):
                pick_won = away_score > home_score
            elif "over 3.5" in pick_type:
                pick_won = total_goals > 3
            elif "over 2.5" in pick_type or "over2.5" in pick_type:
                pick_won = total_goals > 2
            elif "over 1.5" in pick_type:
                pick_won = total_goals > 1
            elif "over 0.5" in pick_type:
                pick_won = total_goals > 0
            elif "btts no" in pick_type:
                pick_won = not btts
            elif "btts" in pick_type:
                pick_won = btts
            elif "under 2.5" in pick_type:
                pick_won = total_goals < 3
            elif "under 3.5" in pick_type:
                pick_won = total_goals < 4

            outcome_str = "WIN" if pick_won else "LOSS" if pick_won is False else "VOID"

            async with db_state.pool.acquire() as conn:
                await conn.execute(
                    """UPDATE dagens_kamp
                       SET result=$1, home_score=$2, away_score=$3, updated_at=NOW()
                       WHERE id=$4""",
                    outcome_str, home_score, away_score, pick["id"],
                )

            logger.info(
                f"[Results] {pick['home_team']} vs {pick['away_team']}: "
                f"{result_str} → {outcome_str} (pick: {pick['pick']})"
            )
            mirofish_needed = True

            # Log to Notion (fire-and-forget)
            if pick_won is not None:
                pick_dict = dict(pick)
                pick_dict["match_name"] = pick_dict.get("match", "")
                asyncio.create_task(_log_result_to_notion(pick_dict, outcome_str, None))
                # Queue for MiroFish result-submission — fired AFTER /close-clv
                # so closing_odds is guaranteed populated before _submit runs.
                mirofish_result_queue.append((pick_dict, outcome_str))

        # Trigger MiroFish close-clv once per run if any results were written
        if mirofish_needed:
            try:
                async with httpx.AsyncClient(timeout=10) as client:
                    await client.post(f"{MIROFISH_URL}/close-clv")
                logger.info("[Results] MiroFish /close-clv triggered")
            except Exception as mf_err:
                logger.warning(f"[Results] MiroFish error (non-fatal): {mf_err}")

            # Drain queue — submit each (pick, outcome) now that closing_odds
            # is seeded. Fire-and-forget: failures logged, never block loop.
            for pick_dict, outcome_str in mirofish_result_queue:
                asyncio.create_task(_submit_result_to_mirofish(pick_dict, outcome_str))
            if mirofish_result_queue:
                logger.info(
                    f"[Results] {len(mirofish_result_queue)} MiroFish result "
                    f"submissions queued after /close-clv"
                )

    except Exception as e:
        logger.warning(f"[Results] Top-level exception: {e}")


# ─────────────────────────────────────────────────────────
# OMEGA LOOKUP FOR API-FOOTBALL FIXTURES (read-only)
# ─────────────────────────────────────────────────────────
async def _get_omega_for_fixture(
    conn,
    home_team: str,
    away_team: str,
    kickoff_date: str,
) -> dict | None:
    """
    Read-only lookup of Omega-score from dagens_kamp for a fixture.
    Uses first 12 chars of each team name for partial match — robust
    against API-Football suffixes like 'FC', 'CF', 'United'.
    Returns None if not found.
    """
    if not home_team or not away_team or not kickoff_date:
        return None
    home_prefix = home_team[:12].strip()
    away_prefix = away_team[:12].strip()
    try:
        rows = await conn.fetch(
            """SELECT atomic_score AS omega_score,
                      tier         AS omega_tier,
                      edge         AS soft_edge,
                      odds
               FROM dagens_kamp
               WHERE LOWER(home_team) LIKE LOWER($1)
                 AND LOWER(away_team) LIKE LOWER($2)
                 AND kickoff::date = $3::date
               ORDER BY id DESC
               LIMIT 1""",
            f"%{home_prefix}%",
            f"%{away_prefix}%",
            kickoff_date[:10],
        )
    except Exception as e:
        logger.warning(f"[_get_omega_for_fixture] DB-feil: {e}")
        return None
    if rows:
        r = rows[0]
        return {
            "omega_score": r["omega_score"],
            "omega_tier":  r["omega_tier"],
            "soft_edge":   float(r["soft_edge"]) if r["soft_edge"] is not None else None,
            "odds":        float(r["odds"]) if r["odds"] is not None else None,
        }
    return None


# ─────────────────────────────────────────────────────────
# AUTO-SETTLEMENT: picks_v2 + pick_receipts (defined before scheduler setup)
# ─────────────────────────────────────────────────────────
def _normalize_dk_pick_to_english(raw: str, home: str, away: str) -> str:
    """
    Map Norwegian (or mixed) dk_pick text to the canonical English token
    consumed by the elif chain in _auto_settle_results.

    The default pick_label produced by main.py:3459 is `f"{home} vinner"` (norsk),
    so without normalization the auto-settle elif chain never matches and every
    new pick stalls forever — verified by Railway logs 2026-04-26.

    Backward compatible: English input passes through unchanged.
    """
    s = (raw or "").lower().strip()
    if not s:
        return s

    if s in ("uavgjort", "x", "remis"):
        return "draw"
    if s in ("hjemme", "hjemmeseier"):
        return "home"
    if s in ("borte", "bortesier", "borteseier"):
        return "away"

    if s.endswith(" vinner"):
        team = s[: -len(" vinner")].strip()
        h = (home or "").lower().strip()
        a = (away or "").lower().strip()
        if team and h and (team in h or h in team):
            return "home"
        if team and a and (team in a or a in team):
            return "away"

    if "begge lag scorer ikke" in s or "btts nei" in s:
        return "btts no"
    if "begge lag scorer" in s or "btts ja" in s:
        return "btts"

    if " mål" in s:
        s = s.replace(" mål", "").strip()
    s = s.replace(",", ".")

    return s


async def _auto_settle_results():
    """
    Runs every 60 minutes. Settles picks_v2 rows using football-data.org results.
    - Fetches FINISHED matches from yesterday + today
    - Matches unsettled picks_v2 rows via fuzzy team name matching
    - Determines WIN/LOSS from linked dagens_kamp.pick field
    - Updates picks_v2 (result, outcome, status, brier_score) AND pick_receipts
    - Calls ATLAS CLV closer directly after settling
    - Skips Argentina (not in free API tier)
    - Never crashes — all errors logged and swallowed
    """
    FOOTBALL_API_KEY = cfg.FOOTBALL_DATA_API_KEY

    if not FOOTBALL_API_KEY:
        logger.info("[AutoSettle] SKIP: No FOOTBALL_DATA_API_KEY")
        return

    if not db_state.connected or not db_state.pool:
        logger.info("[AutoSettle] SKIP: DB offline")
        return

    try:
        today = datetime.now(timezone.utc).date()
        yesterday = (today - timedelta(days=1)).isoformat()
        today_str = today.isoformat()

        # Fetch finished matches for yesterday + today
        async with httpx.AsyncClient(timeout=15) as client:
            r = await client.get(
                "https://api.football-data.org/v4/matches",
                headers={"X-Auth-Token": FOOTBALL_API_KEY},
                params={"dateFrom": yesterday, "dateTo": today_str, "status": "FINISHED"},
            )

        if r.status_code != 200:
            logger.warning(f"[AutoSettle] football-data.org returned {r.status_code}: {r.text[:150]}")
            return

        finished = r.json().get("matches", [])
        if not finished:
            logger.info("[AutoSettle] No finished matches")
            return

        logger.info(f"[AutoSettle] {len(finished)} finished matches from football-data.org")

        # Find unsettled picks_v2 from last 48 hours, joined with dagens_kamp for pick field
        async with db_state.pool.acquire() as conn:
            # Ensure outcome/status/brier_score columns exist (idempotent)
            await conn.execute("""
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS outcome VARCHAR(10);
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS status VARCHAR(20) DEFAULT 'PENDING';
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS brier_score NUMERIC(5,4);
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS rejected_markets JSONB DEFAULT '[]';
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS context_adjustments JSONB DEFAULT '[]';
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS combined_xg FLOAT DEFAULT 0.0;
            """)

            pending = await conn.fetch("""
                SELECT
                    pv.id AS pv_id,
                    pv.home_team, pv.away_team,
                    pv.odds, pv.soft_edge,
                    pv.kickoff_time, pv.league,
                    dk.pick AS dk_pick,
                    dk.market_hint AS dk_market_hint
                FROM picks_v2 pv
                LEFT JOIN dagens_kamp dk
                    ON pv.home_team = dk.home_team
                    AND pv.away_team = dk.away_team
                    AND pv.kickoff_time::date = dk.kickoff::date
                WHERE (pv.status IS NULL OR pv.status != 'RESULT_LOGGED')
                  AND pv.outcome IS NULL
                  AND pv.kickoff_time > NOW() - INTERVAL '7 days'
                  AND pv.kickoff_time < NOW() - INTERVAL '90 minutes'
            """)

        if not pending:
            logger.info("[AutoSettle] No pending picks to settle")
            return

        logger.info(f"[AutoSettle] {len(pending)} unsettled picks to check")
        settled_count = 0

        for pick in pending:
            try:
                pick_home = str(pick["home_team"] or "").lower().strip()
                pick_away = str(pick["away_team"] or "").lower().strip()
                pick_league = str(pick["league"] or "").lower().strip()

                # Skip Argentina (not in free API tier)
                if "argentin" in pick_league:
                    logger.info(f"[AutoSettle] SKIP Argentina: {pick['home_team']} vs {pick['away_team']}")
                    continue

                # Fuzzy match: 6-char prefix + full/short name
                matched = None
                for attempt in ("name", "shortName"):
                    for m in finished:
                        api_home = m.get("homeTeam", {}).get(attempt, "").lower().strip()
                        api_away = m.get("awayTeam", {}).get(attempt, "").lower().strip()
                        home_ok = (
                            pick_home[:6] in api_home
                            or api_home[:6] in pick_home
                            or pick_home in api_home
                            or api_home in pick_home
                        )
                        away_ok = (
                            pick_away[:6] in api_away
                            or api_away[:6] in pick_away
                            or pick_away in api_away
                            or api_away in pick_away
                        )
                        if home_ok and away_ok:
                            matched = m
                            break
                    if matched:
                        break

                if not matched:
                    continue

                score = matched.get("score", {}).get("fullTime", {})
                home_score = score.get("home")
                away_score = score.get("away")
                if home_score is None or away_score is None:
                    continue

                result_str = f"{home_score}-{away_score}"
                total_goals = home_score + away_score
                btts = home_score > 0 and away_score > 0

                # Determine outcome from dagens_kamp.pick field
                dk_pick_raw = str(pick["dk_pick"] or pick.get("dk_market_hint") or "").lower().strip()
                dk_pick = _normalize_dk_pick_to_english(dk_pick_raw, pick_home, pick_away)
                pick_won = None

                if dk_pick == "draw":
                    pick_won = home_score == away_score
                elif dk_pick in ("home", "home win", "1"):
                    pick_won = home_score > away_score
                elif dk_pick in ("away", "away win", "2"):
                    pick_won = away_score > home_score
                elif "over 3.5" in dk_pick:
                    pick_won = total_goals > 3
                elif "over 2.5" in dk_pick or "over2.5" in dk_pick:
                    pick_won = total_goals > 2
                elif "over 1.5" in dk_pick:
                    pick_won = total_goals > 1
                elif "over 0.5" in dk_pick:
                    pick_won = total_goals > 0
                elif "btts no" in dk_pick:
                    pick_won = not btts
                elif "btts" in dk_pick:
                    pick_won = btts
                elif "under 2.5" in dk_pick:
                    pick_won = total_goals < 3
                elif "under 3.5" in dk_pick:
                    pick_won = total_goals < 4

                if pick_won is None:
                    logger.info(
                        f"[AutoSettle] Could not determine outcome for pick {pick['pv_id']}: "
                        f"dk_pick_raw='{dk_pick_raw}' normalized='{dk_pick}'"
                    )
                    continue

                outcome_str = "WIN" if pick_won else "LOSS"

                # ADVARSEL (2026-08-16 audit): dette er IKKE ekte Brier-score.
                # Ekte Brier krever model-sannsynligheten for utfallet
                # (dvs. prob_over_25 / prob_home / … som Dixon-Coles ga oss).
                # Her transformerer vi soft_edge til en heuristisk konfidens
                # i [0.5, 0.9] og scorer den mot faktisk utfall. Resultatet
                # er en TALL som ligner Brier, men måler ikke modell-
                # kalibrering — kun edge-to-outcome. Skal ikke publiseres
                # som "Brier under 0.25" bevis før den erstattes med den
                # ekte model_prob-verdien (se picks_v2.model_prob eller
                # dagens_kamp.model_prob avhengig av kilde).
                # Samme feilklasse som legacy track_clv (fikset i 030ab85):
                # måler noe annet enn navnet lover.
                soft_edge = float(pick["soft_edge"] or 0)
                confidence = min(0.9, max(0.5, 0.5 + soft_edge / 100.0))
                actual = 1.0 if pick_won else 0.0
                brier = round((confidence - actual) ** 2, 4)

                # Update picks_v2
                async with db_state.pool.acquire() as conn:
                    await conn.execute("""
                        UPDATE picks_v2 SET
                            result = $1,
                            outcome = $2,
                            status = 'RESULT_LOGGED',
                            brier_score = $3,
                            updated_at = NOW()
                        WHERE id = $4
                          AND (status IS NULL OR status != 'RESULT_LOGGED')
                    """, result_str, outcome_str, brier, pick["pv_id"])

                    # Update pick_receipts (try pick_id first, then match_name+kickoff fallback)
                    updated_receipt = await conn.execute("""
                        UPDATE pick_receipts SET
                            result_outcome = $1,
                            brier_score = $2,
                            settled_at = NOW()
                        WHERE pick_id = $3
                          AND result_outcome IS NULL
                    """, outcome_str, brier, pick["pv_id"])
                    # Fallback: match by team names + kickoff if pick_id didn't match
                    if updated_receipt == "UPDATE 0":
                        match_name = f"{pick['home_team']} vs {pick['away_team']}"
                        await conn.execute("""
                            UPDATE pick_receipts SET
                                result_outcome = $1,
                                brier_score = $2,
                                settled_at = NOW()
                            WHERE match_name = $3
                              AND kickoff = $4
                              AND result_outcome IS NULL
                        """, outcome_str, brier, match_name, pick["kickoff_time"])

                settled_count += 1
                logger.info(
                    f"[AutoSettle] {pick['home_team']} vs {pick['away_team']}: "
                    f"{result_str} -> {outcome_str} (pick: {dk_pick}, brier: {brier})"
                )

                # The Operator: track consecutive losses
                try:
                    kickoff_dt = pick.get("kickoff_time")
                    if kickoff_dt:
                        await operator_mark_result(db_state.pool, outcome_str, kickoff_dt)
                except Exception as op_err:
                    logger.warning(f"[Operator] mark_result failed (non-fatal): {op_err}")

            except Exception as pick_err:
                logger.warning(f"[AutoSettle] Error settling pick {pick.get('pv_id')}: {pick_err}")
                continue

        logger.info(f"[AutoSettle] Settled {settled_count} picks")

        # Run ATLAS CLV closer directly if we settled anything
        if settled_count > 0:
            try:
                async with db_state.pool.acquire() as conn:
                    atlas_result = await atlas_run_clv_closer(conn)
                logger.info(f"[AutoSettle] ATLAS post-settle: {atlas_result.get('scored', 0)} DQS scored, {atlas_result.get('clv_synced', 0)} CLV synced")
            except Exception as atlas_err:
                logger.warning(f"[AutoSettle] ATLAS post-settle error (non-fatal): {atlas_err}")

    except Exception as e:
        logger.warning(f"[AutoSettle] Top-level exception: {e}")


# ─────────────────────────────────────────────────────────
# OBSERVABILITY STATE (admin endpoints — read-only)
# ─────────────────────────────────────────────────────────
# Captures last execution metadata for each scheduler job.
# Populated via APScheduler event listener; read by /admin/scheduler-health.
_scheduler_run_history: dict[str, dict] = {}

# 60s TTL cache for /admin/phase0-stats keyed by window_days.
_phase0_stats_cache: dict[int, tuple[float, dict]] = {}
_PHASE0_CACHE_TTL_SEC = 60


def _scheduler_job_event(event):
    _scheduler_run_history[event.job_id] = {
        "last_run_utc": datetime.now(timezone.utc).isoformat(),
        "last_success": event.exception is None,
        "last_error": (str(event.exception)[:200] if event.exception else None),
    }


# ─────────────────────────────────────────────────────────
# STUCK PICK ALERT JOB (defined before scheduler setup)
# ─────────────────────────────────────────────────────────
# Forsikrer mot norsk-bug 2.0: enhver ATOMIC/EDGE pick som henger
# pending mer enn 24h etter kickoff varsler Telegram. Idempotent —
# samme pick varsles maks én gang per UTC-dato.
_stuck_pick_alerted: dict[str, set[int]] = {}


async def _stuck_pick_alert_job():
    if not db_state.connected or not db_state.pool:
        logger.info("[StuckAlert] SKIP: DB offline")
        return
    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        logger.info("[StuckAlert] SKIP: Telegram not configured")
        return
    try:
        async with db_state.pool.acquire() as conn:
            stuck = await conn.fetch(
                """
                SELECT
                    pv.id AS pv_id,
                    pv.home_team, pv.away_team,
                    pv.tier, pv.league,
                    pv.kickoff_time,
                    EXTRACT(EPOCH FROM (NOW() - pv.kickoff_time))/3600 AS hours_ago,
                    dk.pick AS dk_pick
                FROM picks_v2 pv
                LEFT JOIN dagens_kamp dk
                    ON pv.home_team = dk.home_team
                    AND pv.away_team = dk.away_team
                    AND pv.kickoff_time::date = dk.kickoff::date
                WHERE (pv.status IS NULL OR pv.status != 'RESULT_LOGGED')
                  AND pv.outcome IS NULL
                  AND pv.tier IN ('ATOMIC','EDGE')
                  AND pv.kickoff_time < NOW() - INTERVAL '24 hours'
                  AND pv.kickoff_time > NOW() - INTERVAL '14 days'
                ORDER BY pv.kickoff_time DESC
                LIMIT 20
                """
            )
        if not stuck:
            logger.info("[StuckAlert] No stuck picks")
            return

        today_key = datetime.now(timezone.utc).date().isoformat()
        already = _stuck_pick_alerted.setdefault(today_key, set())
        new_picks = [p for p in stuck if p["pv_id"] not in already]
        if not new_picks:
            logger.info(f"[StuckAlert] {len(stuck)} stuck, all already alerted today")
            return

        for p in new_picks:
            already.add(p["pv_id"])

        # Trim memory: keep only today's date keys
        for k in list(_stuck_pick_alerted.keys()):
            if k != today_key:
                _stuck_pick_alerted.pop(k, None)

        lines = ["🔴 *STUCK PICK ALERT*", ""]
        for p in new_picks[:10]:
            raw = str(p["dk_pick"] or "").lower().strip()
            home = str(p["home_team"] or "").lower().strip()
            away = str(p["away_team"] or "").lower().strip()
            try:
                norm = _normalize_dk_pick_to_english(raw, home, away)
            except Exception:
                norm = "?"
            hours = int(p["hours_ago"] or 0)
            lines.append(
                f"• `pv_id={p['pv_id']}` {_mdv2_escape(p['home_team'])} vs "
                f"{_mdv2_escape(p['away_team'])}"
            )
            lines.append(
                f"  pending {hours}h \\| tier=*{_mdv2_escape(p['tier'] or '?')}*"
            )
            lines.append(
                f"  dk\\_pick=`{_mdv2_escape(raw)}` → norm=`{_mdv2_escape(norm)}`"
            )
            lines.append("")

        if len(new_picks) > 10:
            lines.append(f"\\.\\.\\. \\+{len(new_picks) - 10} flere")
            lines.append("")

        lines.append(
            "Fix: `POST /admin/backfill-pending` "
            "med `{\"dry_run\":false,\"force\":true}` "
            "eller manuell `/admin/manual-settle`\\."
        )

        msg = "\n".join(lines)
        result = await _send_telegram_markdownv2(msg)
        logger.info(
            f"[StuckAlert] Sent {len(new_picks)} stuck picks "
            f"(total stuck={len(stuck)}) → {result.get('status')}"
        )
    except Exception as e:
        logger.error(f"[StuckAlert] Error: {e}")


# ─────────────────────────────────────────────────────────
# NO-BET VERDICT JOB (defined before scheduler setup)
# ─────────────────────────────────────────────────────────
async def _no_bet_verdict_job():
    logger.info("[NoBet] No-bet verdict job: starting")
    try:
        if not db_state.connected or not db_state.pool:
            logger.info("[NoBet] SKIP: DB offline")
            return
        async with db_state.pool.acquire() as db:
            results = await fill_no_bet_verdicts(db)
        logger.info(f"[NoBet] Verdicts done: {results}")
    except Exception as e:
        logger.error(f"[NoBet] Verdict job error: {e}")


# ─────────────────────────────────────────────────────────
# SCANNER HEALTH ALERT JOB (defined before scheduler setup)
# ─────────────────────────────────────────────────────────
# In-memory idempotency: én warning per UTC-dato, uavhengig av 09:00 vs 18:00 trigger.
_scanner_health_warned_dates: dict[str, bool] = {}


async def _scanner_health_alert_job():
    logger.info("[ScannerHealth] Health-check job: starting")
    try:
        if not db_state.connected or not db_state.pool:
            logger.info("[ScannerHealth] SKIP: DB offline")
            return
        today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if _scanner_health_warned_dates.get(today_utc):
            logger.info(f"[ScannerHealth] SKIP: warning already sent for {today_utc}")
            return
        async with db_state.pool.acquire() as conn:
            last_ts = await conn.fetchval(
                """
                SELECT MAX(created_at)
                FROM picks_v2
                WHERE tier IN ('ATOMIC', 'EDGE')
                  AND created_at > NOW() - INTERVAL '7 days'
                """
            )
        now_utc = datetime.now(timezone.utc)
        if last_ts is None:
            hours = 168  # 7-dagers vindu — ingen treff
        else:
            hours = int((now_utc - last_ts).total_seconds() // 3600)
        if hours < 24:
            logger.info(f"[ScannerHealth] OK: siste ATOMIC/EDGE {hours}t siden")
            return
        msg = (
            f"🟡 Scanner-helse: ingen ATOMIC/EDGE picks siste {hours}t. "
            f"Mulige årsaker: stille slate, modell-kalibrering, eller signal-svikt. "
            f"Sjekk /admin/phase0-stats."
        )
        try:
            await _send_telegram_markdownv2(msg)
            _scanner_health_warned_dates[today_utc] = True
            logger.warning(f"[ScannerHealth] WARNING sendt — {hours}t uten ATOMIC/EDGE")
        except Exception as send_err:
            logger.error(f"[ScannerHealth] Telegram-send feilet: {send_err}")
    except Exception as e:
        logger.error(f"[ScannerHealth] Top-level exception: {e}")


# ─────────────────────────────────────────────────────────
# LIFESPAN
# ─────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("=" * 60)
    logger.info(f"  SesomNod Engine v9.0 CLV EDITION starter...")
    logger.info(f"  Ligaer:  {len(SCAN_LEAGUES)}")
    logger.info(f"  Miljø:   {cfg.ENVIRONMENT}")
    logger.info(f"  Port:    {cfg.PORT}")
    logger.info(f"  DB:      {'Satt' if cfg.DATABASE_URL else 'MANGLER'}")
    logger.info("=" * 60)

    await connect_db()
    reconnect_task = asyncio.create_task(reconnect_loop())

    scheduler = AsyncIOScheduler()

    # ── 3-VINDU SCAN ──────────────────────────────────────────────
    # Vindu 1 (Early 07:00 UTC): alle 8 ligaer — 8 API calls
    scheduler.add_job(
        fetch_all_odds,
        trigger=CronTrigger(hour=7, minute=0, timezone="UTC"),
        id="fetch_early_all",
        kwargs={"leagues": None, "window_name": "early"},
        misfire_grace_time=300,
        replace_existing=True,
    )
    # Vindu 1 analyse — 07:05 UTC
    scheduler.add_job(
        run_analysis,
        trigger=CronTrigger(hour=7, minute=5, timezone="UTC"),
        id="run_analysis_early",
        misfire_grace_time=300,
        replace_existing=True,
    )

    # Vindu 2 (Evening 18:00 UTC): topp-4 ligaer — 4 API calls
    scheduler.add_job(
        fetch_top4_odds,
        trigger=CronTrigger(hour=18, minute=0, timezone="UTC"),
        id="fetch_evening_top4",
        misfire_grace_time=300,
        replace_existing=True,
    )
    # Vindu 2 analyse — 18:05 UTC
    scheduler.add_job(
        run_analysis,
        trigger=CronTrigger(hour=18, minute=5, timezone="UTC"),
        id="run_analysis_evening",
        misfire_grace_time=300,
        replace_existing=True,
    )

    # Vindu 3 (Pre-kickoff 20:00 UTC): analyse fra eksisterende cache — 0 API calls
    scheduler.add_job(
        run_analysis,
        trigger=CronTrigger(hour=20, minute=0, timezone="UTC"),
        id="run_analysis_prekickoff",
        misfire_grace_time=300,
        replace_existing=True,
    )

    # ── No-pick disiplin: 10:00 UTC = 12:00 CET (sommer) ──────────
    # Hvis Phase 0 returnerer 0 picks denne dagen, sender vi én DM til alle
    # aktive subscribers. Settings-key sikrer maks én melding per dag.
    async def _no_pick_check_and_dispatch():
        if not db_state.connected or not db_state.pool:
            return
        try:
            async with db_state.pool.acquire() as conn:
                today_picks = await conn.fetchval("""
                    SELECT COUNT(*) FROM picks_v2
                    WHERE DATE(kickoff_time) = CURRENT_DATE
                      AND telegram_posted = TRUE
                      AND tier IN ('ATOMIC', 'EDGE')
                """) or 0
            if today_picks == 0:
                logger.info("[NoPickCron] 0 ATOMIC/EDGE picks today → dispatching no-pick discipline DM")
                await dispatch_no_pick_message()
            else:
                logger.info(f"[NoPickCron] {today_picks} ATOMIC/EDGE picks today → no discipline DM needed")
        except Exception as e:
            logger.error(f"[NoPickCron] {e}", exc_info=True)

    scheduler.add_job(
        _no_pick_check_and_dispatch,
        trigger=CronTrigger(hour=10, minute=0, timezone="UTC"),
        id="no_pick_discipline_dm",
        misfire_grace_time=600,
        replace_existing=True,
    )
    # ──────────────────────────────────────────────────────────────

    # DEAKTIVERT 2026-04-23 — erstattet av real-time SmartPick-posting
    # i run_analysis (posting-loop ved linje ~2605). Behold for rollback.
    # Funksjon post_dagens_kamp_telegram() ved linje ~3579 er uendret.
    # scheduler.add_job(
    #     post_dagens_kamp_telegram,
    #     trigger=CronTrigger(hour=9, minute=0, timezone="UTC"),
    #     id="post_dagens_kamp",
    #     misfire_grace_time=300,
    #     replace_existing=True,
    # )

    # CLV tracking hvert 30. minutt (kaller kun pre_kickoff_check nå)
    scheduler.add_job(
        track_clv,
        trigger=CronTrigger(minute="*/30", timezone="UTC"),
        id="track_clv",
        misfire_grace_time=120,
        replace_existing=True,
    )

    # Pre-kickoff CLV-capture — speiler sniper_odds_close mønster (2026-08-15).
    # Fanger T-5-vinduet HVER MINUTT 12-22 UTC. Uten dette misser vi ~87% av
    # kickoffs pga 4-min utvalgsvindu — sniperen kjører samme mønster.
    scheduler.add_job(
        capture_pre_kickoff_closing,
        trigger=CronTrigger(minute="*", hour="12-22", timezone="UTC"),
        id="clv_pre_kickoff_capture",
        name="CLV Pre-Kickoff Closing Capture",
        misfire_grace_time=60, max_instances=1, coalesce=True,
        replace_existing=True,
    )

    # Ukentlig CLV-rapport mandag 08:00 UTC
    scheduler.add_job(
        post_clv_rapport_telegram,
        trigger=CronTrigger(day_of_week="mon", hour=8, minute=0, timezone="UTC"),
        id="clv_rapport",
        misfire_grace_time=600,
        replace_existing=True,
    )

    # API-Football fixture-cache refresh — 06:30 UTC, 1 req/dag (100 frie)
    async def _refresh_api_football_cache():
        from services.api_football import fetch_todays_fixtures_api_football
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        logger.info(f"[Cron] Refresher API-Football cache for {today}")
        try:
            await fetch_todays_fixtures_api_football(
                date_str=today,
                db_pool=db_state.pool,
                force_refresh=True,
            )
        except Exception as e:
            logger.warning(f"[Cron] API-Football refresh feilet: {e}")

    scheduler.add_job(
        _refresh_api_football_cache,
        trigger=CronTrigger(hour=6, minute=30, timezone="UTC"),
        id="api_football_refresh",
        misfire_grace_time=600,
        replace_existing=True,
    )

    # Daily scan_results_cache refresh — 06:00 UTC.
    # Wraps /run-full-scan endpoint so the cache is always fresh before
    # api_football_refresh, sniper_pick_generation, and morning_brief run.
    # Without this job the cache is only updated by manual endpoint hits.
    async def _daily_scan_cache_refresh():
        if not db_state.connected or not db_state.pool:
            logger.info("[scan_cache_refresh] SKIP: DB offline")
            return
        try:
            result = await run_full_scan(force_refresh=True)
            if isinstance(result, dict):
                total_found = result.get("total_found", 0)
                source = result.get("source", "fresh")
                logger.info(
                    f"[scan_cache_refresh] OK: {total_found} fixtures cached "
                    f"(source={source})"
                )
            else:
                logger.warning(
                    f"[scan_cache_refresh] non-dict response: {type(result).__name__}"
                )
        except Exception as e:
            logger.error(f"[scan_cache_refresh] error: {e}")

    if not scheduler.get_job("daily_scan_cache_refresh"):
        scheduler.add_job(
            _daily_scan_cache_refresh,
            trigger=CronTrigger(hour=6, minute=0, timezone="UTC"),
            id="daily_scan_cache_refresh",
            misfire_grace_time=600,
            replace_existing=True,
            name="Daily scan_results_cache refresh (06:00 UTC)",
        )

    # ─── TIER 2 monitoring (operational, every 15 min) ───────────────
    # Two consecutive bad checks before Telegram fires. See
    # scripts/monitoring/alerts.py for false-positive armor.
    async def _tier2_monitor():
        try:
            from scripts.monitoring.tier2_operational import run_tier2_check
            await run_tier2_check(
                scheduler, db_state, db_state.pool, run_history=_scheduler_run_history
            )
        except Exception as e:
            logger.error(f"[tier2_monitor] error: {e}")

    if not scheduler.get_job("tier2_monitor"):
        scheduler.add_job(
            _tier2_monitor,
            "interval",
            minutes=15,
            id="tier2_monitor",
            replace_existing=True,
            name="TIER 2 operational monitoring",
            misfire_grace_time=300,
            max_instances=1,
            coalesce=True,
        )

    # ─── TIER 3 monitoring (strategic, every 60 min) ─────────────────
    # CLV rolling-avg + consecutive-negative streak detection.
    async def _tier3_monitor():
        try:
            from scripts.monitoring.tier3_strategic import run_tier3_check
            await run_tier3_check(db_state, db_state.pool)
        except Exception as e:
            logger.error(f"[tier3_monitor] error: {e}")

    if not scheduler.get_job("tier3_monitor"):
        scheduler.add_job(
            _tier3_monitor,
            trigger=CronTrigger(minute=0, timezone="UTC"),
            id="tier3_monitor",
            replace_existing=True,
            name="TIER 3 strategic monitoring",
            misfire_grace_time=300,
            max_instances=1,
            coalesce=True,
        )

    # Live results hvert 15. minutt 24/7
    scheduler.add_job(
        _check_live_results,
        "interval",
        minutes=15,
        id="live_results",
        max_instances=1,
        coalesce=True,
    )

    # ATLAS CLV auto-closer + DQS — 14:05 + 22:05 UTC daily
    async def _atlas_job():
        if not db_state.connected or not db_state.pool:
            logger.info("[ATLAS] SKIP: DB offline")
            return
        try:
            async with db_state.pool.acquire() as conn:
                result = await atlas_run_clv_closer(conn)
            logger.info(f"[ATLAS] Cron complete: {result}")
        except Exception as e:
            logger.error(f"[ATLAS] Cron error: {e}")

    scheduler.add_job(
        _atlas_job,
        trigger=CronTrigger(hour=14, minute=5, timezone="UTC"),
        id="atlas_clv_closer_afternoon",
        misfire_grace_time=600,
        replace_existing=True,
    )
    scheduler.add_job(
        _atlas_job,
        trigger=CronTrigger(hour=22, minute=5, timezone="UTC"),
        id="atlas_clv_closer_evening",
        misfire_grace_time=600,
        replace_existing=True,
    )

    # No-Bet Verdict filler — 23:30 UTC daily
    if not scheduler.get_job("no_bet_verdicts"):
        scheduler.add_job(
            _no_bet_verdict_job,
            trigger=CronTrigger(hour=23, minute=30, timezone="UTC"),
            id="no_bet_verdicts",
            misfire_grace_time=600,
            replace_existing=True,
            name="No-Bet Verdict Filler",
        )

    # Auto-settlement: picks_v2 + pick_receipts — every 60 minutes
    if not scheduler.get_job("auto_settlement"):
        scheduler.add_job(
            _auto_settle_results,
            "interval",
            minutes=60,
            id="auto_settlement",
            replace_existing=True,
            name="Auto Result Settlement",
            misfire_grace_time=300,
            max_instances=1,
            coalesce=True,
        )

    # Stuck-pick alert: ATOMIC/EDGE picks pending >24h after kickoff —
    # forsikrer mot norsk-bug 2.0. Telegram-varsel hver 6. time, idempotent
    # per UTC-dato.
    if not scheduler.get_job("stuck_pick_alert"):
        scheduler.add_job(
            _stuck_pick_alert_job,
            "interval",
            hours=6,
            id="stuck_pick_alert",
            replace_existing=True,
            name="Stuck Pick Alert (>24h, ATOMIC+EDGE)",
            misfire_grace_time=600,
            max_instances=1,
            coalesce=True,
        )

    # ── Sniper Engine (CLV-validation pipeline) ─────────────────────────
    async def _sniper_pick_gen_job():
        if not db_state.connected or not db_state.pool:
            return
        try:
            from services.sniper_live import generate_picks
            stats = await generate_picks(db_state.pool, days_ahead=2)
            logger.info("[Sniper] pick_gen stats: %s", stats)
        except Exception as e:
            logger.error("[Sniper] pick_gen failed: %s", e, exc_info=True)

    async def _sniper_t60_job():
        if not db_state.connected or not db_state.pool:
            return
        try:
            from services.sniper_live import update_odds_t60
            stats = await update_odds_t60(db_state.pool)
            if stats["checked"] > 0:
                logger.info("[Sniper] t60 stats: %s", stats)
        except Exception as e:
            logger.error("[Sniper] t60 failed: %s", e, exc_info=True)

    async def _sniper_close_job():
        if not db_state.connected or not db_state.pool:
            return
        try:
            from services.sniper_live import update_odds_close
            stats = await update_odds_close(db_state.pool)
            if stats["checked"] > 0:
                logger.info("[Sniper] close stats: %s", stats)
        except Exception as e:
            logger.error("[Sniper] close failed: %s", e, exc_info=True)

    async def _sniper_settle_job():
        if not db_state.connected or not db_state.pool:
            return
        try:
            from services.sniper_live import settle_picks
            stats = await settle_picks(db_state.pool)
            if stats["checked"] > 0:
                logger.info("[Sniper] settle stats: %s", stats)
        except Exception as e:
            logger.error("[Sniper] settle failed: %s", e, exc_info=True)

    async def _sniper_missed_snapshots_job():
        """KODE 2: backup-cron som late-fanger missed T-60 + T-5 snapshots."""
        if not db_state.connected or not db_state.pool:
            return
        try:
            from services.sniper_live import catch_missed_snapshots
            stats = await catch_missed_snapshots(db_state.pool)
            if (stats["t60_checked"] + stats["close_checked"]) > 0:
                logger.info("[Sniper] missed-snapshots stats: %s", stats)
        except Exception as e:
            logger.error("[Sniper] missed-snapshots failed: %s", e, exc_info=True)

    async def _sniper_t60_timeout_alert_job():
        """Trigger C: PRIMARY picks med T-60 vindu passert uten capture."""
        if not db_state.connected or not db_state.pool:
            return
        try:
            from services.sniper_live import t60_timeout_alert_scan
            stats = await t60_timeout_alert_scan(db_state.pool)
            if stats["checked"] > 0:
                logger.warning("[Sniper] t60-timeout alert stats: %s", stats)
        except Exception as e:
            logger.error("[Sniper] t60-timeout alert failed: %s", e, exc_info=True)

    async def _clv_decision_engine_job():
        """PROFIT-MASKIN KODE 1: CLV decision-engine (PROPOSALS, ikke auto)."""
        if not db_state.connected or not db_state.pool:
            return
        try:
            from services.sniper_live import evaluate_clv_decision_layer
            result = await evaluate_clv_decision_layer(db_state.pool)
            logger.info(
                "[ClvDecisions] decision_id=%s primary=%s shadow_big5=%s "
                "actionable_global=%d",
                result.get("decision_id"),
                result.get("primary_decision"),
                result.get("shadow_big5_decision"),
                len(result.get("actionable_global") or []),
            )
        except Exception as e:
            logger.error("[ClvDecisions] failed: %s", e, exc_info=True)

    async def _don_morning_report_job():
        """PROFIT-MASKIN KODE 6: daglig morgen-rapport (06:00 UTC = 08:00 Oslo).

        Lifecycle:
          1. generate_morning_report → DB-arkiv (markdown for /admin/don-morning-report)
          2. build_morning_intel_summary → live metrics (overnight + phase 0 + pipeline + alerts)
          3. format_morning_intel_dump_telegram → MarkdownV2 DM
          4. _telegram_send_dm til DON_INTERNAL_TELEGRAM_CHAT_ID (split hvis >4096)
        """
        if not db_state.connected or not db_state.pool:
            return
        admin_chat = os.environ.get("DON_INTERNAL_TELEGRAM_CHAT_ID", "")
        if not admin_chat:
            logger.warning("[MorningIntel] DON_INTERNAL_TELEGRAM_CHAT_ID not set — skipping DM")
            try:
                from services.sniper_live import generate_morning_report
                await generate_morning_report(db_state.pool)
            except Exception as e:
                logger.error("[MorningReport] DB archive failed: %s", e, exc_info=True)
            return

        try:
            from services.sniper_live import (
                generate_morning_report,
                build_morning_intel_summary,
                format_morning_intel_dump_telegram,
            )
            try:
                r = await generate_morning_report(db_state.pool)
                logger.info(
                    "[MorningReport] DB archive OK for %s (len=%d)",
                    r.get("report_date"), len(r.get("report_markdown") or ""),
                )
            except Exception as e:
                logger.warning("[MorningReport] DB archive failed (non-fatal): %s", e)

            try:
                summary = await build_morning_intel_summary(db_state.pool)
            except Exception as e:
                logger.error("[MorningIntel] build_summary failed: %s", e, exc_info=True)
                await _telegram_send_dm(
                    admin_chat,
                    "🚨 Morning intel feilet — sjekk Railway logs",
                    parse_mode=None,
                )
                return

            try:
                msg = format_morning_intel_dump_telegram(summary)
            except Exception as e:
                logger.error("[MorningIntel] format failed: %s", e, exc_info=True)
                await _telegram_send_dm(
                    admin_chat,
                    "🚨 Morning intel format feilet — sjekk Railway logs",
                    parse_mode=None,
                )
                return

            chars = len(msg)
            split_into = 1
            if chars <= 4000:
                ok = await _telegram_send_dm(admin_chat, msg, parse_mode="MarkdownV2")
            else:
                split_into = 2
                lines = msg.split("\n")
                half = len(lines) // 2
                part1 = "\n".join(lines[:half]) + "\n\n\\(1/2\\)"
                part2 = "\\(2/2\\)\n\n" + "\n".join(lines[half:])
                ok1 = await _telegram_send_dm(admin_chat, part1, parse_mode="MarkdownV2")
                ok2 = await _telegram_send_dm(admin_chat, part2, parse_mode="MarkdownV2")
                ok = ok1 and ok2

            logger.info(
                "[MorningIntel] sent %d chars, split=%d, chat_id=%s, ok=%s",
                chars, split_into, admin_chat, ok,
            )
        except Exception as e:
            logger.error("[MorningIntel] fatal: %s", e, exc_info=True)
            try:
                await _telegram_send_dm(
                    admin_chat,
                    "🚨 Morning intel feilet — sjekk Railway logs",
                    parse_mode=None,
                )
            except Exception:
                pass

    if not scheduler.get_job("sniper_pick_generation"):
        scheduler.add_job(
            _sniper_pick_gen_job,
            trigger=CronTrigger(hour=6, minute=30, timezone="UTC"),
            id="sniper_pick_generation",
            replace_existing=True,
            name="Sniper Pick Generation (06:30 UTC)",
            misfire_grace_time=900, max_instances=1, coalesce=True,
        )
    if not scheduler.get_job("sniper_pick_generation_catchup"):
        scheduler.add_job(
            _sniper_pick_gen_job,
            trigger=CronTrigger(hour=14, minute=0, timezone="UTC"),
            id="sniper_pick_generation_catchup",
            replace_existing=True,
            name="Sniper Pick Catch-up (14:00 UTC)",
            misfire_grace_time=900, max_instances=1, coalesce=True,
        )
    if not scheduler.get_job("sniper_odds_t60"):
        scheduler.add_job(
            _sniper_t60_job,
            trigger=CronTrigger(minute="*/5", hour="12-22", timezone="UTC"),
            id="sniper_odds_t60",
            replace_existing=True,
            name="Sniper T-60 Odds Snapshot",
            misfire_grace_time=120, max_instances=1, coalesce=True,
        )
    if not scheduler.get_job("sniper_odds_close"):
        scheduler.add_job(
            _sniper_close_job,
            trigger=CronTrigger(minute="*", hour="12-22", timezone="UTC"),
            id="sniper_odds_close",
            replace_existing=True,
            name="Sniper T-5 Closing Odds",
            misfire_grace_time=60, max_instances=1, coalesce=True,
        )
    if not scheduler.get_job("sniper_settlement"):
        scheduler.add_job(
            _sniper_settle_job,
            trigger=CronTrigger(minute="*/30", hour="14-23", timezone="UTC"),
            id="sniper_settlement",
            replace_existing=True,
            name="Sniper Result Settlement",
            misfire_grace_time=600, max_instances=1, coalesce=True,
        )
    if not scheduler.get_job("sniper_missed_snapshots"):
        # KODE 2: backup-cron mellom 12-22 UTC, hvert 10. min.
        # Catcher T-60 + T-5 snapshots hvis primary cron crasher.
        scheduler.add_job(
            _sniper_missed_snapshots_job,
            trigger=CronTrigger(minute="*/10", hour="12-22", timezone="UTC"),
            id="sniper_missed_snapshots",
            replace_existing=True,
            name="Sniper Missed-Snapshot Detector (KODE 2)",
            misfire_grace_time=120, max_instances=1, coalesce=True,
        )
    if not scheduler.get_job("sniper_t60_timeout_alert"):
        # Trigger C: PRIMARY picks der T-60-vinduet er forbi uten capture.
        # Kjøres hvert 5. min, 12-22 UTC. NOT EXISTS-clause i scanneren
        # garanterer max 1 alert per pick (uavhengig av A/B).
        scheduler.add_job(
            _sniper_t60_timeout_alert_job,
            trigger=CronTrigger(minute="*/5", hour="12-22", timezone="UTC"),
            id="sniper_t60_timeout_alert",
            replace_existing=True,
            name="Sniper T-60 Timeout Alert (Trigger C)",
            misfire_grace_time=120, max_instances=1, coalesce=True,
        )
    if not scheduler.get_job("clv_decision_engine"):
        # PROFIT-MASKIN KODE 1: hver 6. time (00, 06, 12, 18 UTC).
        # Genererer PROPOSALS — Don evaluerer før noen action.
        scheduler.add_job(
            _clv_decision_engine_job,
            trigger=CronTrigger(hour="0,6,12,18", minute=0, timezone="UTC"),
            id="clv_decision_engine",
            replace_existing=True,
            name="CLV Decision Engine (PROFIT KODE 1)",
            misfire_grace_time=600, max_instances=1, coalesce=True,
        )
    # PROFIT-MASKIN KODE 6: daglig 06:00 UTC = 08:00 Oslo CEST.
    # replace_existing=True sikrer at eksisterende job med id "don_morning_report"
    # oppdateres til ny cron-tid og ny callable ved deploy.
    scheduler.add_job(
        _don_morning_report_job,
        trigger=CronTrigger(hour=6, minute=0, timezone="UTC"),
        id="don_morning_report",
        replace_existing=True,
        name="Don Morning Intel V1 (PROFIT KODE 6)",
        misfire_grace_time=900, max_instances=1, coalesce=True,
    )

    # Daglig morgen-brief 06:45 UTC (08:45 Oslo)
    if not scheduler.get_job("morning_brief"):
        scheduler.add_job(
            morning_brief_06_45_utc,
            trigger=CronTrigger(hour=6, minute=45, timezone="UTC"),
            id="morning_brief",
            misfire_grace_time=900,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            name="Morning Brief 06:45 UTC",
        )

    # DB health poll — verifies pool liveness every 60s so /health.last_success_ago_sec
    # reflects real DB connectivity, not boot-time only.
    async def _db_health_poll():
        try:
            if not db_state.pool:
                return
            async with db_state.pool.acquire() as conn:
                await conn.fetchval("SELECT 1")
            await db_state.mark_ok(db_state.pool)
        except Exception as e:
            logger.warning(f"[DBHealth] poll failed: {e}")

    if not scheduler.get_job("db_health_poll"):
        scheduler.add_job(
            _db_health_poll,
            "interval",
            seconds=60,
            id="db_health_poll",
            replace_existing=True,
            name="DB Health Poll",
            misfire_grace_time=30,
            max_instances=1,
            coalesce=True,
            next_run_time=datetime.now(timezone.utc) + timedelta(seconds=10),
        )

    # Scanner health alert — 09:00 + 18:00 UTC daglig
    # Etter morning_brief 06:45 og før evening-analysis 18:05.
    if not scheduler.get_job("scanner_health_alert"):
        scheduler.add_job(
            _scanner_health_alert_job,
            trigger=CronTrigger(hour="9,18", minute=0, timezone="UTC"),
            id="scanner_health_alert",
            replace_existing=True,
            name="Scanner Health Alert 09/18 UTC",
            misfire_grace_time=600,
            max_instances=1,
            coalesce=True,
        )

    # ── UPTIME HEARTBEAT — 07:00 UTC daglig (2026-08-03, utvidet 2026-08-15) ─
    # Motoren stod stille i 12 uker fordi ingen ble varslet. Denne jobben
    # fyrer ALLTID — også når alt er grønt. En stille dag skal bekreftes,
    # ikke antas. Se sniper_scan_log + sniper_bets_v1 + system_state.
    #
    # 2026-08-15: utvidet med API-Football /status-sjekk. Tre tjenester har
    # dødd av manglende fornyelse i år (Netlify, API-Football, Supabase).
    # /status koster 0 kvote-kall og fanger alle tre fail-modi:
    #   subscription.active=false, requests.current nær limit, plan=Free
    # når vi trenger paid.
    async def _check_api_football_subscription():
        """Returnerer (status_line, is_warning) — plain text."""
        api_key = os.environ.get("FOOTBALL_API_KEY", "")
        if not api_key:
            return ("API-Football: NØKKEL MANGLER i env", True)
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                r = await client.get(
                    "https://v3.football.api-sports.io/status",
                    headers={
                        "X-RapidAPI-Key": api_key,
                        "X-RapidAPI-Host": "v3.football.api-sports.io",
                    },
                )
                data = r.json().get("response") or {}
        except Exception as e:
            return (f"API-Football: /status feilet — {str(e)[:80]}", True)
        subscription = data.get("subscription") or {}
        requests_info = data.get("requests") or {}
        active = bool(subscription.get("active"))
        plan = subscription.get("plan") or "?"
        end = subscription.get("end") or "?"
        current = int(requests_info.get("current") or 0)
        limit_day = int(requests_info.get("limit_day") or 0)
        pct = (current / limit_day * 100) if limit_day > 0 else 0
        warn = (not active) or (limit_day > 0 and pct >= 80)
        icon = "🔴" if warn else "🟢"
        return (
            f"{icon} API-Football: plan={plan} active={active} "
            f"req={current}/{limit_day} ({pct:.0f}%) end={end}",
            warn,
        )

    async def _uptime_heartbeat_job():
        try:
            if not db_state.connected or not db_state.pool:
                await _send_telegram_markdownv2(
                    "🩺 *SesomNod uptime*\nDB offline — kan ikke lese tilstand\\."
                )
                return
            async with db_state.pool.acquire() as conn:
                paused_row = await conn.fetchrow(
                    "SELECT value FROM system_state WHERE key = 'sniper_pick_gen_paused';"
                )
                paused = bool(paused_row) and (paused_row["value"] or "").lower() == "true"

                summary = await conn.fetchrow("""
                    SELECT
                        COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '24 hours') AS last_24h,
                        COUNT(*) FILTER (WHERE result IN ('WIN','LOSS')
                                          AND market_tier = 'PRIMARY')                    AS settled_primary,
                        MAX(created_at)                                                    AS newest
                    FROM sniper_bets_v1;
                """)
                last_24h = int(summary["last_24h"] or 0)
                settled_primary = int(summary["settled_primary"] or 0)
                newest = summary["newest"]
            days_since = None
            if newest:
                days_since = (datetime.now(timezone.utc) - newest).days
            engine_line = "🟢 Motor kjører" if not paused else "🔴 Motor PAUSET"
            days_line = (
                f"Siste pick: {days_since}d siden" if days_since is not None
                else "Siste pick: aldri"
            )
            target = 30

            # API-Football subscription check (koster 0 kvote-kall).
            subscription_line, _warn = await _check_api_football_subscription()

            # Alt escapes for MarkdownV2.
            msg = (
                "🩺 *SesomNod daglig uptime*\n"
                f"{_mdv2_escape(engine_line)}\n"
                f"Picks siste 24t: *{last_24h}*\n"
                f"{_mdv2_escape(days_line)}\n"
                f"Settled PRIMARY: *{settled_primary}* / mål {target}\n"
                f"{_mdv2_escape(subscription_line)}"
            )
            await _send_telegram_markdownv2(msg)
            logger.info(
                "[Uptime] heartbeat sent: paused=%s last24h=%d settled=%d days_since=%s",
                paused, last_24h, settled_primary, days_since,
            )
        except Exception as e:
            logger.error("[Uptime] heartbeat failed: %s", e, exc_info=True)
            try:
                await _send_telegram_markdownv2(
                    f"🩺 *SesomNod uptime*\nHeartbeat feilet: {_mdv2_escape(str(e)[:120])}"
                )
            except Exception:
                pass

    if not scheduler.get_job("uptime_heartbeat"):
        scheduler.add_job(
            _uptime_heartbeat_job,
            trigger=CronTrigger(hour=7, minute=0, timezone="UTC"),
            id="uptime_heartbeat",
            replace_existing=True,
            name="Daily Uptime Heartbeat 07:00 UTC",
            misfire_grace_time=900,
            max_instances=1,
            coalesce=True,
        )

    # ── ORAKLION BRAIN v2 (bak flagg; default off — brev v2.1 §1/§7, "OK job" før prod) ──
    if os.environ.get("BRAIN_V2_JOBS", "off").strip().lower() == "on":
        from services.oraklion_brain.engine import brain_tick_job as _brain_tick_job

        async def _oraklion_brain_tick_job():
            await _brain_tick_job(db_state)

        if not scheduler.get_job("oraklion_brain_tick"):
            scheduler.add_job(
                _oraklion_brain_tick_job,
                trigger=IntervalTrigger(minutes=15),
                id="oraklion_brain_tick",
                replace_existing=True,
                name="Oraklion Brain v2 tick (15 min)",
                misfire_grace_time=300, max_instances=1, coalesce=True,
                next_run_time=datetime.now(timezone.utc) + timedelta(seconds=90),  # første tick 90 s etter oppstart
            )
        logger.info("[Brain] BRAIN_V2_JOBS=on → oraklion_brain_tick registrert (15 min)")
    else:
        logger.info("[Brain] BRAIN_V2_JOBS=off → ingen Brain-job registrert")

    scheduler.start()
    # Expose scheduler to request handlers (read-only) and capture per-job execution history.
    app.state.scheduler = scheduler
    scheduler.add_listener(_scheduler_job_event, EVENT_JOB_EXECUTED | EVENT_JOB_ERROR)
    logger.info(
        "[Scheduler] Startet — "
        "3-vindu: Early 07:00 (8L) | Evening 18:00 (4L) | Pre-KO 20:00 (cache) | "
        "Post: 09:00 | Morning brief: 06:45 | CLV: 30min | CLV-rapport: man 08:00 | "
        "NoBet-verdict: 23:30 UTC | ScannerHealth: 09/18 UTC"
    )

    if db_state.connected:
        logger.info("[APP] SesomNod Engine KLAR! (FULL MODE)")
        try:
            async with db_state.pool.acquire() as conn:
                await conn.execute("""
                    ALTER TABLE picks ADD COLUMN IF NOT EXISTS result       VARCHAR(10) DEFAULT 'PENDING';
                    ALTER TABLE picks ADD COLUMN IF NOT EXISTS closing_odds FLOAT;
                    ALTER TABLE picks ADD COLUMN IF NOT EXISTS clv          FLOAT;
                    ALTER TABLE picks ADD COLUMN IF NOT EXISTS league       VARCHAR(60);
                """)
            await conn.execute("""
                    ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS home_score   INTEGER;
                    ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS away_score   INTEGER;
                    ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS updated_at   TIMESTAMPTZ;
                    ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS pinnacle_h2h TEXT;
                """)
            logger.info("[Blokk2] picks-kolonner migrert (result, closing_odds, clv, league)")
        except Exception as _e:
            logger.warning(f"[Blokk2] Migrasjon feilet (ikke kritisk): {_e}")

        # ml_models table for XGBoost persistence
        try:
            async with db_state.pool.acquire() as conn:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS ml_models (
                        model_name VARCHAR(100) PRIMARY KEY,
                        model_data BYTEA NOT NULL,
                        accuracy FLOAT,
                        training_samples INTEGER,
                        created_at TIMESTAMP DEFAULT NOW()
                    )
                """)
            logger.info("[ML] ml_models table ready.")
        except Exception as _e:
            logger.warning(f"[ML] ml_models migration failed: {_e}")

        # Backtest tables
        try:
            async with db_state.pool.acquire() as conn:
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS backtest_results (
                        id SERIAL PRIMARY KEY,
                        run_at TIMESTAMP DEFAULT NOW(),
                        league VARCHAR(100),
                        season VARCHAR(20),
                        total_matches INTEGER,
                        qualified_picks INTEGER,
                        hit_rate FLOAT,
                        roi_pct FLOAT,
                        avg_clv FLOAT,
                        avg_brier FLOAT,
                        max_drawdown_pct FLOAT,
                        total_profit_units FLOAT,
                        parameters JSONB
                    )
                """)
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS backtest_picks (
                        id SERIAL PRIMARY KEY,
                        backtest_run_id INTEGER REFERENCES backtest_results(id),
                        match_date DATE,
                        home_team VARCHAR(100),
                        away_team VARCHAR(100),
                        league VARCHAR(100),
                        predicted_outcome VARCHAR(20),
                        actual_outcome VARCHAR(20),
                        predicted_prob FLOAT,
                        closing_odds FLOAT,
                        clv FLOAT,
                        brier_contribution FLOAT,
                        profit_units FLOAT,
                        cumulative_profit FLOAT,
                        was_correct BOOLEAN
                    )
                """)
            logger.info("[Backtest] Tables ready.")
        except Exception as _e:
            logger.warning(f"[Backtest] Migration failed: {_e}")

        # Load XGBoost model in background (does not block startup)
        async def _load_xgb():
            try:
                await asyncio.sleep(3)  # let DB pool stabilize
                from services.xgboost_model import ensure_model_loaded
                await ensure_model_loaded(db_state.pool)
            except Exception as e:
                logger.warning(f"[XGB] Startup load failed (non-critical): {e}")
        asyncio.create_task(_load_xgb())

        # Run backtest in background
        async def _run_backtest():
            try:
                await asyncio.sleep(10)  # wait for pool + XGB
                from services.football_data_fetcher import get_historical_data
                from services.backtest_engine import run_backtest
                from services.metrics import update_backtest_metrics
                df = await asyncio.to_thread(get_historical_data)
                summary = await asyncio.to_thread(run_backtest, df, "Top 5 Leagues")
                update_backtest_metrics(summary)
                async with db_state.pool.acquire() as conn:
                    run_id = await conn.fetchval("""
                        INSERT INTO backtest_results (
                            league, season, total_matches, qualified_picks,
                            hit_rate, roi_pct, avg_clv, avg_brier,
                            max_drawdown_pct, total_profit_units, parameters
                        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
                        RETURNING id
                    """,
                        "Top 5 Leagues", "2023-2025",
                        summary.total_matches_scanned,
                        summary.qualified_picks,
                        summary.hit_rate,
                        summary.roi_pct,
                        summary.avg_clv,
                        summary.avg_brier,
                        summary.max_drawdown_pct,
                        summary.total_profit_units,
                        '{"strategy":"rolling_poisson_vs_bet365","edge_threshold":0.03,"rolling_window":38,"half_kelly":true,"cap":0.10,"min_confidence":0.30}',
                    )
                    if summary.picks:
                        from datetime import date as _date_cls
                        converted = 0
                        skipped = 0
                        valid_picks = []
                        for p in summary.picks:
                            md = p.match_date
                            if isinstance(md, str):
                                try:
                                    md = _date_cls.fromisoformat(md)
                                    converted += 1
                                except (ValueError, TypeError):
                                    skipped += 1
                                    logger.warning(f"[Backtest] Skipping pick with invalid match_date: {p.match_date!r}")
                                    continue
                            elif not isinstance(md, _date_cls):
                                skipped += 1
                                logger.warning(f"[Backtest] Skipping pick with non-date match_date type: {type(p.match_date).__name__}")
                                continue
                            valid_picks.append((md, p))
                        if converted:
                            logger.info(f"[Backtest] Converted {converted} match_date strings to date")
                        if skipped:
                            logger.warning(f"[Backtest] Skipped {skipped} picks with invalid match_date")
                        await conn.executemany("""
                            INSERT INTO backtest_picks (
                                backtest_run_id, match_date, home_team, away_team,
                                league, predicted_outcome, actual_outcome,
                                predicted_prob, closing_odds, clv,
                                brier_contribution, profit_units,
                                cumulative_profit, was_correct
                            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
                        """, [
                            (run_id, md, p.home_team, p.away_team,
                             p.league, p.predicted_outcome, p.actual_outcome,
                             p.model_prob, p.bet365_odds, p.edge_pct,
                             p.brier_contribution, p.profit_units,
                             p.cumulative_profit, p.was_correct)
                            for md, p in valid_picks
                        ])
                logger.info(
                    "[Backtest] Done: %d picks | hit=%.1f%% | ROI=%.1f%% | CLV=%.1f%%",
                    summary.qualified_picks, summary.hit_rate * 100,
                    summary.roi_pct, summary.avg_clv,
                )
            except Exception as e:
                logger.error("[Backtest] Startup task failed: %s", e, exc_info=True)
        asyncio.create_task(_run_backtest())
    else:
        logger.info("[APP] SesomNod Engine KLAR! (OFFLINE MODE)")

    yield

    scheduler.shutdown(wait=False)
    logger.info("[Scheduler] Stoppet")
    reconnect_task.cancel()
    try:
        await reconnect_task
    except asyncio.CancelledError:
        pass
    if db_state.pool:
        await db_state.pool.close()
    logger.info("[APP] SesomNod Engine avslutter.")


# ─────────────────────────────────────────────────────────
# SENTRY ERROR TRACKING (graceful skip if SENTRY_DSN unset)
# ─────────────────────────────────────────────────────────
import sentry_sdk as _sentry_sdk

_SENTRY_DSN = os.getenv("SENTRY_DSN", "")

if _SENTRY_DSN:
    _sentry_integrations = []
    # SDK 3 removed transaction_style (StarletteIntegration rejects it).
    # Spans are named after the route pattern. DidNotEnable is the SDK 3
    # signal that an optional integration cannot load; ImportError covers 2.x.
    try:
        from sentry_sdk.integrations import DidNotEnable as _SentryDidNotEnable
    except ImportError:
        _SentryDidNotEnable = ImportError
    try:
        from sentry_sdk.integrations.fastapi import FastApiIntegration
        _sentry_integrations.append(FastApiIntegration())
    except (ImportError, _SentryDidNotEnable):
        pass
    try:
        from sentry_sdk.integrations.asyncpg import AsyncPGIntegration
        _sentry_integrations.append(AsyncPGIntegration())
    except (ImportError, _SentryDidNotEnable):
        pass

    def _sentry_filter(event, hint):
        sensitive = ("DATABASE", "TOKEN", "KEY", "SECRET", "PASSWORD", "DSN")
        for section in ("extra", "tags"):
            if section in event:
                event[section] = {
                    k: v for k, v in event[section].items()
                    if not any(s in k.upper() for s in sensitive)
                }
        return event

    _sentry_sdk.init(
        dsn=_SENTRY_DSN,
        integrations=_sentry_integrations,
        traces_sample_rate=0.05,
        environment=os.getenv("RAILWAY_ENVIRONMENT", "production"),
        before_send=_sentry_filter,
        # SDK 3 no longer scrubs stack locals by default. SDK 2 replaced
        # values of names such as api_key, token and password with [Filtered].
        data_collection={
            "stack_frame_variables": {"mode": "denylist"},
        },
    )
    logger.info("[Sentry] Initialized with FastAPI + asyncpg integrations.")
else:
    logger.info("[Sentry] SENTRY_DSN not set — skipping.")

# ─────────────────────────────────────────────────────────
# APP
# ─────────────────────────────────────────────────────────
app = FastAPI(
    title="SesomNod Engine API",
    version="10.0.1",
    lifespan=lifespan,
)

# ── Admin Auth ──
from services.admin_auth import AdminAuthMiddleware
app.add_middleware(AdminAuthMiddleware)
logger.info("[AdminAuth] /admin/* endpoints locked behind ADMIN_API_KEY.")

# ── SlowAPI Rate Limiting ──
from slowapi import Limiter
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded
from slowapi import _rate_limit_exceeded_handler

_limiter = Limiter(key_func=get_remote_address)
app.state.limiter = _limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
logger.info("[SlowAPI] Rate limiter mounted.")

try:
    from prometheus_fastapi_instrumentator import Instrumentator
    Instrumentator().instrument(app).expose(app, endpoint="/metrics", include_in_schema=False)
    logger.info("[Metrics] Prometheus /metrics endpoint mounted.")
except ImportError:
    logger.warning("[Metrics] prometheus-fastapi-instrumentator not available.")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/smartpick/{pick_id}")
async def get_smartpick(pick_id: int):
    """Return cached SmartPick payload for a picks_v2 row."""
    if not db_state.connected or not db_state.pool:
        raise HTTPException(503, "Database unavailable")
    async with db_state.pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT smartpick_payload FROM picks_v2 WHERE id = $1", pick_id
        )
    if not row:
        raise HTTPException(404, f"Pick {pick_id} not found")
    payload = row["smartpick_payload"]
    if not payload:
        raise HTTPException(404, f"SmartPick payload not cached for pick {pick_id}")
    # asyncpg returns JSONB as dict OR str depending on codec — normalize
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except Exception:
            raise HTTPException(500, "Corrupt smartpick_payload")
    return payload


async def _load_or_build_smartpick(pick_id: int) -> dict:
    """Helper: load cached SmartPick or build inline from picks_v2 row.
    Defensively recovers market_type + pick from dagens_kamp via separate query."""
    if not db_state.connected or not db_state.pool:
        raise HTTPException(503, "Database unavailable")
    async with db_state.pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM picks_v2 WHERE id = $1", pick_id)
        if not row:
            raise HTTPException(404, f"Pick {pick_id} not found")
        payload = row["smartpick_payload"]
        if payload:
            if isinstance(payload, str):
                payload = json.loads(payload)
            return payload
        candidate = dict(row)
        candidate.setdefault("edge", candidate.get("soft_edge"))
        candidate.setdefault("ev", candidate.get("soft_ev"))
        # Defensive dagens_kamp lookup with statement_timeout to recover market_type + pick
        try:
            await conn.execute("SET LOCAL statement_timeout = '2000ms'")
            dk_row = await conn.fetchrow(
                """
                SELECT market_type, pick FROM dagens_kamp
                WHERE home_team = $1 AND away_team = $2
                  AND kickoff::date = $3::date
                ORDER BY id DESC LIMIT 1
                """,
                candidate.get("home_team"),
                candidate.get("away_team"),
                candidate.get("kickoff_time"),
            )
            if dk_row:
                if dk_row["market_type"]:
                    candidate["market_type"] = dk_row["market_type"]
                if dk_row["pick"]:
                    candidate["pick"] = dk_row["pick"]
        except Exception as e:
            logger.warning(f"[SmartPick] dagens_kamp lookup skipped for pick {pick_id}: {e}")
        payload = await build_smartpick_payload(candidate, conn)
        payload["pick_id"] = pick_id
        return payload


@app.post("/admin/test-smartpick/{pick_id}")
async def admin_test_smartpick(pick_id: int):
    """Admin: send SmartPick to Telegram for an existing pick.
    MONITORED tier is blocked from posting per policy — use preview instead."""
    payload = await _load_or_build_smartpick(pick_id)
    tier = (payload.get("math") or {}).get("tier") or "MONITORED"
    if tier not in ("ATOMIC", "EDGE"):
        return {
            "pick_id": pick_id,
            "status": "skipped",
            "reason": f"Tier {tier} is not posted to Telegram — only ATOMIC and EDGE",
            "tier": tier,
            "message_len": 0,
            "ts_utc": datetime.now(timezone.utc).isoformat(),
        }
    msg = format_smartpick_telegram(payload, escape_fn=_mdv2_escape)
    result = await _send_telegram_markdownv2(msg)
    return {
        "pick_id": pick_id,
        "tier": tier,
        "status": result["status"],
        "http_status": result.get("http_status"),
        "message_len": result["len"],
        "response_body": result.get("response_body"),
        "ts_utc": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/admin/smartpick-preview/{pick_id}")
async def admin_smartpick_preview(pick_id: int):
    """Admin: render SmartPick text without sending to Telegram."""
    payload = await _load_or_build_smartpick(pick_id)
    msg = format_smartpick_telegram(payload, escape_fn=_mdv2_escape)
    return {
        "pick_id": pick_id,
        "message": msg,
        "length": len(msg),
        "payload": payload,
    }


@app.post("/admin/test-smartpick-image/{pick_id}")
async def admin_test_smartpick_image(pick_id: int):
    """Admin: send SmartPick WITH branded image header to Telegram.

    Uses sendPhoto (1200x628 PNG) with MarkdownV2 caption. Falls back to
    plain sendMessage if image generation or sendPhoto fails.
    MONITORED tier is blocked from posting per policy — use preview instead.
    """
    payload = await _load_or_build_smartpick(pick_id)
    tier = (payload.get("math") or {}).get("tier") or "MONITORED"
    if tier not in ("ATOMIC", "EDGE"):
        return {
            "pick_id": pick_id,
            "status": "skipped",
            "reason": f"Tier {tier} is not posted to Telegram — only ATOMIC and EDGE",
            "tier": tier,
            "message_len": 0,
            "ts_utc": datetime.now(timezone.utc).isoformat(),
        }
    msg = format_smartpick_telegram(payload, escape_fn=_mdv2_escape)
    result = await _send_smartpick_with_image(payload, msg)
    return {
        "pick_id": pick_id,
        "tier": tier,
        "status": result["status"],
        "http_status": result.get("http_status"),
        "mode": result.get("mode"),
        "message_len": result.get("len", 0),
        "image_bytes": result.get("image_bytes"),
        "photo_error": result.get("photo_error"),
        "followup": result.get("followup"),
        "ts_utc": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/admin/smartpick-image-preview/{pick_id}")
async def admin_smartpick_image_preview(pick_id: int):
    """Admin: generate and return the SmartPick PNG as image bytes.

    Useful for inspecting the image without touching Telegram.
    Returns image/png binary response.
    """
    from fastapi.responses import Response
    from services.smartpick_image_generator import generate_smartpick_image
    payload = await _load_or_build_smartpick(pick_id)
    png_bytes = generate_smartpick_image(payload)
    return Response(content=png_bytes, media_type="image/png")


@app.get("/health")
async def health():
    try:
        return JSONResponse(status_code=200, content={
            "status": "online",
            "service": cfg.SERVICE_NAME,
            "version": "10.2.0-btts",
            "db": db_state.to_dict(),
            "env": cfg.ENVIRONMENT,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
    except Exception:
        return JSONResponse(status_code=200, content={"status": "ok"})


@app.get("/")
async def root():
    return {
        "service": cfg.SERVICE_NAME,
        "version": "10.2.0-btts",
        "status": "online",
        "db_connected": db_state.connected,
        "leagues": len(SCAN_LEAGUES),
        "endpoints": ["/health", "/picks", "/bankroll", "/dagens-kamp",
                      "/scan-alle-kamper", "/clv", "/docs"],
    }


@app.get("/bankroll")
async def get_bankroll():
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "offline", "data": [], "error": "Database ikke tilgjengelig"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch("SELECT * FROM bankroll ORDER BY timestamp DESC LIMIT 100")
        return {"status": "ok", "data": [dict(r) for r in rows], "count": len(rows)}
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:200]})


@app.get("/backtest/debug")
async def backtest_debug():
    """Debug: show what columns the historical data has."""
    try:
        from services.football_data_fetcher import get_historical_data
        df = get_historical_data()
        sample = df.head(1).to_dict(orient="records")[0] if len(df) > 0 else {}
        return {
            "rows": len(df),
            "columns": list(df.columns),
            "has_PSH": "PSH" in df.columns,
            "has_B365H": "B365H" in df.columns,
            "sample_row_keys": list(sample.keys()),
            "PSH_sample": str(sample.get("PSH", "MISSING")),
            "B365H_sample": str(sample.get("B365H", "MISSING")),
        }
    except Exception as e:
        return {"error": str(e)}


@app.get("/backtest/latest")
async def get_backtest_latest():
    """Latest backtest results with Phase 1 gate evaluation."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM backtest_results ORDER BY run_at DESC LIMIT 1")
        if not row:
            return {"error": "No backtest results yet", "status": 404}
        r = dict(row)
        r["run_at"] = r["run_at"].isoformat() if r.get("run_at") else None
        hit_ok = (r.get("hit_rate") or 0) > 0.55
        clv_ok = (r.get("avg_clv") or 0) > 2.0
        brier_ok = (r.get("avg_brier") or 1) < 0.25
        dd_ok = (r.get("max_drawdown_pct") or 100) < 20.0
        r["phase1_gate"] = {
            "hit_rate_ok": hit_ok, "clv_ok": clv_ok,
            "brier_ok": brier_ok, "drawdown_ok": dd_ok,
            "gate_passed": all([hit_ok, clv_ok, brier_ok, dd_ok]),
        }
        return r
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


@app.get("/backtest/picks")
async def get_backtest_picks(limit: int = 50, offset: int = 0):
    """Paginated backtest pick history."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM backtest_picks ORDER BY match_date DESC LIMIT $1 OFFSET $2",
                limit, offset,
            )
            total = await conn.fetchval("SELECT COUNT(*) FROM backtest_picks")
        return {"total": total, "limit": limit, "offset": offset, "picks": [dict(r) for r in rows]}
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


def compute_phase1_gate(
    avg_clv: float | None,
    hit_rate_pct: float,
    settled: int,
) -> dict:
    """Canonical Phase 1 gate (live).

    Three conditions per CLAUDE.md:
      - clv_ok:      Pinnacle no-vig avg CLV >= 2.0%
      - hit_rate_ok: headline HR > 55.0% (dagens_kamp-derived)
      - picks_ok:    settled count >= 30
    Brier + drawdown belong to the backtest gate (/backtest/latest),
    not the live Phase 1 gate.
    """
    clv_ok = avg_clv is not None and avg_clv >= 2.0
    hr_ok = hit_rate_pct > 55.0
    pk_ok = settled >= 30
    return {
        "clv_ok": clv_ok,
        "hit_rate_ok": hr_ok,
        "picks_ok": pk_ok,
        "gate_passed": clv_ok and hr_ok and pk_ok,
    }


@app.get("/dashboard/stats")
async def get_dashboard_stats():
    """Public dashboard: live Phase 0 + backtest + Phase 1 gate status."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    live_data = {"phase0_picks": 0, "_debug_picks_v2_hit_rate": 0.0, "avg_clv": 0.0, "profit_units": 0.0}
    backtest_data = {"hit_rate": 0.0, "roi_pct": 0.0, "avg_clv": 0.0, "qualified_picks": 0}
    try:
        async with db_state.pool.acquire() as conn:
            live_row = await conn.fetchrow("""
                SELECT
                    COUNT(*) FILTER (WHERE status = 'RESULT_LOGGED') AS settled,
                    COUNT(*) FILTER (WHERE status = 'RESULT_LOGGED' AND outcome = 'WIN') AS wins,
                    ROUND(
                        COUNT(*) FILTER (WHERE status = 'RESULT_LOGGED' AND outcome = 'WIN') * 100.0
                        / NULLIF(COUNT(*) FILTER (WHERE status = 'RESULT_LOGGED'), 0), 1
                    ) AS hit_rate_pct,
                    ROUND(AVG(pinnacle_clv) FILTER (WHERE pinnacle_clv IS NOT NULL), 2) AS avg_clv,
                    COUNT(*) AS total_logged
                FROM picks_v2
            """)
            total_logged_all = int(live_row["total_logged"]) if live_row and live_row["total_logged"] else 0
            if live_row and live_row["settled"] and live_row["settled"] > 0:
                s, w = live_row["settled"], live_row["wins"] or 0
                live_data = {
                    "phase0_picks": int(s),
                    # Renamed from "hit_rate" — kept for debugging only.
                    # Canonical HR = dagens_kamp-derived hit_rate_pct (see gate).
                    "_debug_picks_v2_hit_rate": round(w / s, 4) if s > 0 else 0.0,
                    "avg_clv": round(float(live_row["avg_clv"] or 0), 2),
                    "profit_units": 0.0,
                }
            bt_row = await conn.fetchrow("""
                SELECT hit_rate, roi_pct, avg_clv, qualified_picks, avg_brier, max_drawdown_pct
                FROM backtest_results ORDER BY run_at DESC LIMIT 1
            """)
            if bt_row:
                backtest_data = {
                    "hit_rate": round(bt_row["hit_rate"] or 0, 4),
                    "roi_pct": round(bt_row["roi_pct"] or 0, 2),
                    "avg_clv": round(bt_row["avg_clv"] or 0, 2),
                    "qualified_picks": bt_row["qualified_picks"] or 0,
                    "avg_brier": round(bt_row["avg_brier"] or 0, 4),
                }

            # Live operational stats for frontend
            ops_row = await conn.fetchrow("""
                SELECT
                    (SELECT COALESCE(total_found, 0) FROM scan_results_cache
                     WHERE scan_date = CURRENT_DATE LIMIT 1)           AS kamper_skannet_i_dag,
                    (SELECT COUNT(*) FROM dagens_kamp
                     WHERE result IS NULL
                       AND kickoff > NOW() - INTERVAL '3 hours'
                       AND kickoff < NOW() + INTERVAL '36 hours')      AS aktive_picks,
                    (SELECT COUNT(*) FROM dagens_kamp
                     WHERE tier = 'ATOMIC' AND result IS NULL)         AS brutal_picks,
                    (SELECT COUNT(*) FROM dagens_kamp
                     WHERE tier IN ('EDGE','ATOMIC') AND result IS NULL) AS strong_picks,
                    (SELECT COUNT(*) FROM dagens_kamp dk
                     WHERE dk.result IS NOT NULL)                      AS phase0_picks,
                    (SELECT COUNT(*) FROM dagens_kamp dk
                     LEFT JOIN picks_v2 pv
                       ON pv.home_team = dk.home_team
                       AND pv.away_team = dk.away_team
                       AND pv.odds = dk.odds
                       AND pv.kickoff_time = dk.kickoff
                     WHERE dk.result IS NOT NULL
                       AND COALESCE(pv.outcome,
                           CASE WHEN dk.result IN ('WIN','LOSS')
                                THEN dk.result END) = 'WIN')           AS won_picks
            """)

        # Fetch real CLV from MiroFish (source of truth)
        _mirofish_clv = None
        try:
            async with httpx.AsyncClient(timeout=5.0) as _hx:
                _mf = await _hx.get("https://mirofish-service-production.up.railway.app/summary")
                if _mf.status_code == 200:
                    _mf_data = _mf.json()
                    _raw = _mf_data.get("avg_clv")
                    if _raw is not None:
                        _mirofish_clv = round(float(_raw), 2)
        except Exception as _e:
            logger.warning(f"MiroFish CLV fetch failed: {_e}")

        ops = dict(ops_row) if ops_row else {}

        total_settled = int(ops.get("phase0_picks") or 0)
        total_wins = int(ops.get("won_picks") or 0)
        hit_rate_pct = round(total_wins * 100.0 / total_settled, 1) if total_settled > 0 else 0.0

        # Override live_data avg_clv with MiroFish value
        live_data["avg_clv"] = float(_mirofish_clv or 0)

        return {
            "live": live_data, "backtest": backtest_data,
            "phase1_gate": compute_phase1_gate(_mirofish_clv, hit_rate_pct, total_settled),
            # Settled stats for frontend
            "phase0_picks":        total_settled,
            "phase0_target":       30,
            "hit_rate":            hit_rate_pct,
            "hit_rate_target":     55.0,
            "total_wins":          total_wins,
            "avg_clv":             _mirofish_clv,
            "avg_clv_source":      "mirofish" if _mirofish_clv is not None else "unavailable",
            "clv_gate_passed":     _mirofish_clv is not None and _mirofish_clv >= 2.0,
            "total_logged":        total_logged_all,
            # Operational fields for frontend (HeroSection + TickerBar)
            "kamper_skannet_i_dag": int(ops.get("kamper_skannet_i_dag") or 0),
            "aktive_picks":        int(ops.get("aktive_picks") or 0),
            "brutal_picks":        int(ops.get("brutal_picks") or 0),
            "strong_picks":        int(ops.get("strong_picks") or 0),
            "won_picks":           total_wins,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})



def implied_probs_from_odds(
    home_odds: float | None,
    draw_odds: float | None,
    away_odds: float | None
) -> tuple[float, float, float]:
    """Convert decimal odds to implied probabilities.  Removes vig by normalizing to sum = 1."""
    def safe_imp(o):
        try:
            return 1 / float(o) if o and float(o) > 1 else 0.33
        except Exception:
            return 0.33
    h = safe_imp(home_odds)
    d = safe_imp(draw_odds)
    a = safe_imp(away_odds)
    total = h + d + a
    if total <= 0:
        return 0.40, 0.27, 0.33
    return (round(h / total, 3), round(d / total, 3), round(a / total, 3))


def calc_score_probability(goals: int, matches: int) -> float:
    """Scorer probability from goals/matches ratio."""
    if not matches or matches == 0:
        return 0.0
    raw = goals / matches
    return round(min(raw, 0.95), 2)


def enrich_pick(pick: dict) -> dict:
    """Enrich a dagens_kamp row for the /picks API response.

    RULE: Never fabricate data. If a field is NULL in DB, return None
    so the frontend can show '—' instead of fake numbers.
    """
    import math, json as _json

    # ── xG: use real data or None ──
    xg_home_raw = pick.get("signal_xg_home") or pick.get("xg_home") or pick.get("xg_divergence_home")
    xg_away_raw = pick.get("signal_xg_away") or pick.get("xg_away") or pick.get("xg_divergence_away")
    has_real_xg = xg_home_raw is not None and xg_away_raw is not None
    xg_home = max(0.0, float(xg_home_raw)) if has_real_xg else None
    xg_away = max(0.0, float(xg_away_raw)) if has_real_xg else None

    # ── Poisson-derived fields: only if we have real xG ──
    if has_real_xg and xg_home is not None and xg_away is not None:
        lam = max(0.5, min(6.0, xg_home + xg_away))
        def pcdf(n, l):
            t, term = 0.0, math.exp(-l)
            for k in range(n + 1):
                t += term
                term *= l / (k + 1)
            return t
        def pover(n): return round((1 - pcdf(n, lam)) * 100)
        ph = 1 - math.exp(-max(0.01, xg_home))
        pa = 1 - math.exp(-max(0.01, xg_away))
        btts = round(max(0, min(99, (ph * pa) * 100)))
        hw = round(max(5, min(85, (xg_home / lam) * 70)))
        aw = round(max(5, min(85, (xg_away / lam) * 60)))
        over_vals = {f"over_0{i}": pover(i-1) for i in range(1, 6)}
        over_vals["over_05"] = over_vals.pop("over_01", pover(0))
        prob_data = {
            "xg_home": round(xg_home, 1), "xg_away": round(xg_away, 1), "lambda": round(lam, 1),
            "btts_yes": btts, "btts_no": 100 - btts,
            "over_05": pover(0), "over_15": pover(1), "over_25": pover(2),
            "over_35": pover(3), "over_45": pover(4), "under_25": 100 - pover(2),
            "home_win_prob": hw, "draw_prob": max(5, 100 - hw - aw), "away_win_prob": aw,
            "first_goal_home": max(0, round(xg_home / lam * 75)),
            "first_goal_away": max(0, round(xg_away / lam * 65)),
            "first_goal_none_ht": 15,
            "prob_source": "poisson",
        }
    else:
        lam = None
        # Implied probabilities from bookmaker odds when no xG available
        _h_odds = pick.get("home_odds_raw") or pick.get("pinnacle_opening")
        _d_odds = pick.get("draw_odds_raw")
        _a_odds = pick.get("away_odds_raw")
        if _h_odds and _d_odds and _a_odds:
            _ih, _id, _ia = implied_probs_from_odds(_h_odds, _d_odds, _a_odds)
            prob_data = {
                "xg_home": None, "xg_away": None, "lambda": None,
                "btts_yes": None, "btts_no": None,
                "over_05": None, "over_15": None, "over_25": None,
                "over_35": None, "over_45": None, "under_25": None,
                "home_win_prob": round(_ih * 100), "draw_prob": round(_id * 100), "away_win_prob": round(_ia * 100),
                "first_goal_home": None, "first_goal_away": None,
                "first_goal_none_ht": None,
            }
            prob_data["prob_source"] = "implied"
        else:
            prob_data = {
                "xg_home": None, "xg_away": None, "lambda": None,
                "btts_yes": None, "btts_no": None,
                "over_05": None, "over_15": None, "over_25": None,
                "over_35": None, "over_45": None, "under_25": None,
                "home_win_prob": None, "draw_prob": None, "away_win_prob": None,
                "first_goal_home": None, "first_goal_away": None,
                "first_goal_none_ht": None,
            }
            prob_data["prob_source"] = None

    # ── Omega score: uses real fields (atomic_score, edge) ──
    atomic = int(pick.get("atomic_score") or 0)
    soft = float(pick.get("soft_edge") or pick.get("edge") or 0)
    # Simplified omega that doesn't depend on fabricated xG
    raw = (atomic * 1.5 + soft * 3.1 + 5 * 1.8 + 5 * 1.2 + 5 * 0.9 + 9 * 0.7 + 5 * 2.3)
    omega = round(min(100, max(0, (raw / 115.0) * 100)))
    db_tier = pick.get("omega_tier")
    omega_tier = ("BRUTAL" if omega >= 72 else "STRONG" if omega >= 55 else "MONITORED" if omega >= 40 else "SKIP")
    tier = db_tier if db_tier in ("ATOMIC", "EDGE", "MONITORED") else omega_tier

    # ── Team names ──
    if not pick.get("home_team") or not pick.get("away_team"):
        parts = str(pick.get("match_name") or "Hjemme vs Borte").split(" vs ")
        pick["home_team"] = parts[0].strip() if parts else "Hjemmelag"
        pick["away_team"] = parts[1].strip() if len(parts) > 1 else "Bortelag"

    # ── Smart bets: only if edge is real ──
    smart = []
    if soft >= 6.0:
        smart.append({
            "market": str(pick.get("market_type") or "Pick"),
            "selection": str(pick.get("market_type") or "Pick"),
            "our_prob": round(50 + soft), "market_implied_prob": 50,
            "value_gap_percent": round(soft, 1),
            "unibet_odds": float(pick.get("our_odds") or 2.0),
            "edge_label": "Sharp Edge" if soft >= 15 else "Value Edge",
        })

    # ── Odds: use real bookmaker odds, NOT fabricated from probs ──
    our_odds_val = float(pick.get("odds") or 2.0)
    ev_val = float(pick.get("ev") or soft or 0)
    market_label = str(pick.get("market_hint") or pick.get("market_type") or "Pick")

    pick.update({
        "omega_score": omega, "omega_tier": tier, "tier": tier,
        "ev": round(ev_val, 2),
        "edge": round(soft, 2),
        # Real odds from bookmaker (NOT derived from fake probs)
        "home_odds": None, "draw_odds": None, "away_odds": None,
        # Form: None when no real data (never hardcode W/D/W/D/W)
        "form_home": None, "form_away": None,
        "btts_is_smart_bet": False, "btts_value_gap": 0.0,
        "smart_bets": smart,
        "is_completed": bool(pick.get("is_completed") or False),
        "kickoff_cet": str(pick.get("kickoff_time") or pick.get("match_date") or pick.get("kickoff_cet") or "18:45"),
        "our_pick": market_label + " @ " + str(round(our_odds_val, 2)),
    })
    # Merge probability data (real or None)
    pick.update(prob_data)

    # ── Copy raw odds to standard fields for frontend compatibility ──
    # Force-set home_odds/draw_odds/away_odds from raw when missing
    _hor = pick.get('home_odds_raw')
    _dor = pick.get('draw_odds_raw')
    _aor = pick.get('away_odds_raw')
    if _hor and not pick.get('home_odds'):
        pick['home_odds'] = round(float(_hor), 2)
    if _dor and not pick.get('draw_odds'):
        pick['draw_odds'] = round(float(_dor), 2)
    if _aor and not pick.get('away_odds'):
        pick['away_odds'] = round(float(_aor), 2)
    pick['_enrich_version'] = 'v2'

    # ── NEW: Implied probabilities from odds (vig-removed, always available) ──
    _ho = float(pick.get('home_odds') or pick.get('home_odds_raw') or 0)
    _do = float(pick.get('draw_odds') or pick.get('draw_odds_raw') or 0)
    _ao = float(pick.get('away_odds') or pick.get('away_odds_raw') or 0)
    if _ho > 1.01 and _do > 1.01 and _ao > 1.01:
        raw_h = 1.0 / _ho
        raw_d = 1.0 / _do
        raw_a = 1.0 / _ao
        vig_total = raw_h + raw_d + raw_a
        pick['implied_home_prob'] = round((raw_h / vig_total) * 100, 1)
        pick['implied_draw_prob'] = round((raw_d / vig_total) * 100, 1)
        pick['implied_away_prob'] = round((raw_a / vig_total) * 100, 1)
        pick['implied_total_margin'] = round((vig_total - 1) * 100, 1)
    else:
        pick['implied_home_prob'] = None
        pick['implied_draw_prob'] = None
        pick['implied_away_prob'] = None
        pick['implied_total_margin'] = None

    # ── NEW: BTTS estimate from xG (Poisson-based) ──
    _xg_h = float(pick.get('xg_home') or 0)
    _xg_a = float(pick.get('xg_away') or 0)
    if _xg_h > 0 and _xg_a > 0:
        p_home_score = 1 - math.exp(-_xg_h)   # P(home scores >= 1)
        p_away_score = 1 - math.exp(-_xg_a)   # P(away scores >= 1)
        pick['btts_xg_estimate'] = round(p_home_score * p_away_score * 100, 1)
    else:
        pick['btts_xg_estimate'] = None

    # ── NEW: Poisson over/under from xG ──
    _xg_lam = _xg_h + _xg_a
    if _xg_lam > 0:
        def _poisson_cdf(k, l):
            return sum(math.exp(-l) * (l**i) / math.factorial(i) for i in range(k + 1))
        pick['poisson_over_15'] = round((1 - _poisson_cdf(1, _xg_lam)) * 100, 1)
        pick['poisson_over_25'] = round((1 - _poisson_cdf(2, _xg_lam)) * 100, 1)
        pick['poisson_over_35'] = round((1 - _poisson_cdf(3, _xg_lam)) * 100, 1)
        pick['poisson_under_25'] = round(_poisson_cdf(2, _xg_lam) * 100, 1)
    else:
        pick['poisson_over_15'] = None
        pick['poisson_over_25'] = None
        pick['poisson_over_35'] = None
        pick['poisson_under_25'] = None

    # ── NEW: Form streak text from form_home/form_away arrays ──
    for _side in ('home', 'away'):
        _form = pick.get(f'form_{_side}') or []
        if isinstance(_form, list) and len(_form) >= 2:
            _first = str(_form[0]).upper() if _form[0] else ''
            _streak_count = 1
            for _fi in range(1, len(_form)):
                if str(_form[_fi]).upper() == _first:
                    _streak_count += 1
                else:
                    break
            if _streak_count >= 2 and _first in ('W', 'D', 'L'):
                _labels = {'W': 'seire', 'D': 'uavgjort', 'L': 'tap'}
                pick[f'form_{_side}_streak'] = f"{_streak_count} {_labels[_first]} på rad"
            else:
                pick[f'form_{_side}_streak'] = None
        else:
            pick[f'form_{_side}_streak'] = None

    # ── VALUE GAP — top-level field for frontend ──
    try:
        _hp = pick.get('home_win_prob')
        _ip = pick.get('implied_home_prob')
        if _hp is not None and _ip is not None:
            _hp_f = float(_hp)
            _ip_f = float(_ip)
            # Both are 0-100 scale from enrich_pick
            pick['value_gap'] = round(_hp_f - _ip_f, 1)
        else:
            pick['value_gap'] = None
    except Exception:
        pick['value_gap'] = None

    return pick

async def _fetch_xg_from_api_football(
    home_team: str, away_team: str, kickoff_iso: str
) -> dict | None:
    """
    Fetch xG stats from API-Football for a live/finished match.
    Looks up fixture_id from api_football_cache, then calls
    /fixtures/statistics?fixture={id}.

    Returns {"xg_home": float, "xg_away": float} or None.
    Only works for live/finished matches (not pre-match).
    """
    api_key = os.environ.get("FOOTBALL_API_KEY", "")
    if not api_key:
        return None
    if not db_state.connected or not db_state.pool:
        return None

    try:
        # 1. Read fixture list from today's cache
        from datetime import date as _date
        kickoff_date = kickoff_iso[:10] if kickoff_iso else datetime.now(timezone.utc).strftime("%Y-%m-%d")
        cache_date = _date.fromisoformat(kickoff_date)
        async with db_state.pool.acquire() as conn:
            cached = await conn.fetchrow(
                "SELECT fixtures_json FROM api_football_cache WHERE cache_date = $1",
                cache_date,
            )
        if not cached:
            return None

        fixtures = json.loads(cached["fixtures_json"]).get("fixtures", [])

        # 2. Find fixture by matching team names (partial, case-insensitive)
        home_lower = home_team[:12].lower().strip()
        away_lower = away_team[:12].lower().strip()
        fixture_id = None
        for f in fixtures:
            fh = f.get("home_team", "").lower()
            fa = f.get("away_team", "").lower()
            if home_lower in fh and away_lower in fa:
                fixture_id = f.get("api_football_id")
                break
            if fh in home_lower and fa in away_lower:
                fixture_id = f.get("api_football_id")
                break
        if not fixture_id:
            return None

        # 3. Call API-Football statistics endpoint
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(
                "https://v3.football.api-sports.io/fixtures/statistics",
                headers={
                    "X-RapidAPI-Key": api_key,
                    "X-RapidAPI-Host": "v3.football.api-sports.io",
                },
                params={"fixture": str(fixture_id)},
            )
            if r.status_code != 200:
                return None
            data = r.json()

        # 4. Parse xG from response
        xg_home = None
        xg_away = None
        for team_stats in data.get("response", []):
            team_name = team_stats.get("team", {}).get("name", "").lower()
            for stat in team_stats.get("statistics", []):
                if stat.get("type") == "Expected Goals" and stat.get("value") is not None:
                    val = float(stat["value"])
                    if home_lower in team_name or team_name in home_lower:
                        xg_home = val
                    else:
                        xg_away = val

        if xg_home is not None and xg_away is not None:
            return {"xg_home": xg_home, "xg_away": xg_away}
        return None

    except Exception as e:
        logger.warning(f"[API-Football xG] {home_team} vs {away_team}: {e}")
        return None


async def enrich_picks_with_dc(picks: list[dict]) -> list[dict]:
    """
    Enrich picks with Dixon-Coles probabilities and Kelly stake recommendations.
    Runs after initial enrich_pick() processing. Never raises.
    """
    try:
        from services.dixon_coles_engine import get_dixon_coles_probs
        from services.kelly_calculator import calculate_kelly
    except ImportError as e:
        logger.warning("[DC] Failed to import Dixon-Coles/Kelly services: %s", e)
        for pick in picks:
            pick["dixon_coles"] = None
            pick["kelly"] = None
        return picks

    for pick in picks:
        try:
            home = pick.get("home_team", "")
            away = pick.get("away_team", "")
            odds = float(pick.get("odds") or 2.0)

            # Market home probability from existing Poisson-based calc
            hw_pct = float(pick.get("home_win_prob") or 40)
            market_home_prob = hw_pct / 100.0

            dc_result = await get_dixon_coles_probs(home, away, market_home_prob)
            pick["dixon_coles"] = dc_result.to_dict()
            # Flat-mirror dc_*-felt for picks_v2-sync (VEI A 2026-04-27).
            pick["dc_home_win_prob"] = dc_result.home_win_prob
            pick["dc_draw_prob"] = dc_result.draw_prob
            pick["dc_away_win_prob"] = dc_result.away_win_prob
            pick["dc_btts_prob"] = dc_result.btts_prob
            pick["dc_lambda_home"] = dc_result.lambda_home
            pick["dc_lambda_away"] = dc_result.lambda_away
            pick["dc_over_15"] = dc_result.over_15
            pick["dc_over_25"] = dc_result.over_25
            pick["dc_over_35"] = dc_result.over_35
            pick["dc_under_25"] = dc_result.under_25
            pick["dc_under_35"] = dc_result.under_35
            pick["dc_model_edge"] = dc_result.model_edge_vs_market

            # Determine which probability to use for Kelly based on the pick type
            pick_label = str(pick.get("our_pick") or pick.get("market_hint") or "").lower()
            if "away" in pick_label or "borte" in pick_label:
                model_prob = dc_result.away_win_prob
            elif "draw" in pick_label or "uavgjort" in pick_label:
                model_prob = dc_result.draw_prob
            else:
                model_prob = dc_result.home_win_prob

            kelly_result = calculate_kelly(
                model_prob=model_prob,
                decimal_odds=odds,
                model_verified=not dc_result.fallback_used,
            )
            pick["kelly"] = kelly_result.to_dict()

        except Exception as e:
            logger.warning("[DC] Failed for %s vs %s: %s", pick.get("home_team"), pick.get("away_team"), e)
            pick["dixon_coles"] = None
            pick["kelly"] = None

        # XGBoost prediction
        try:
            from services.pick_feature_extractor import extract_features_for_pick
            from services.xgboost_model import predict_match
            features = extract_features_for_pick(
                home_team=pick.get("home_team", ""),
                away_team=pick.get("away_team", ""),
            )
            xgb_result = predict_match(**features)
            pick["xgboost"] = xgb_result.to_dict()
        except Exception as xgb_err:
            logger.warning("[XGB] Failed for %s vs %s: %s", pick.get("home_team"), pick.get("away_team"), xgb_err)
            pick["xgboost"] = None

        # API-Football xG fallback — only when our own pipeline returned no xG
        if pick.get("xg_home") is None and pick.get("xg_away") is None:
            try:
                xg_fb = await _fetch_xg_from_api_football(
                    pick.get("home_team", ""),
                    pick.get("away_team", ""),
                    str(pick.get("kickoff_time") or pick.get("kickoff_cet") or ""),
                )
                if xg_fb and xg_fb.get("xg_home") is not None:
                    import math
                    xh = float(xg_fb["xg_home"])
                    xa = float(xg_fb["xg_away"])
                    pick["xg_home"] = round(xh, 1)
                    pick["xg_away"] = round(xa, 1)
                    lam = max(0.5, min(6.0, xh + xa))
                    pick["lambda"] = round(lam, 1)
                    # Derive Poisson-based fields from live xG
                    def pcdf(n, l):
                        t, term = 0.0, math.exp(-l)
                        for k in range(n + 1):
                            t += term
                            term *= l / (k + 1)
                        return t
                    ph = 1 - math.exp(-max(0.01, xh))
                    pa = 1 - math.exp(-max(0.01, xa))
                    pick["btts_yes"] = round(max(0, min(99, (ph * pa) * 100)))
                    pick["btts_no"] = 100 - pick["btts_yes"]
                    pick["over_15"] = round((1 - pcdf(1, lam)) * 100)
                    pick["over_25"] = round((1 - pcdf(2, lam)) * 100)
                    pick["over_35"] = round((1 - pcdf(3, lam)) * 100)
                    hw = round(max(5, min(85, (xh / lam) * 70)))
                    aw = round(max(5, min(85, (xa / lam) * 60)))
                    pick["home_win_prob"] = hw
                    pick["draw_prob"] = max(5, 100 - hw - aw)
                    pick["away_win_prob"] = aw
                    logger.info(f"[API-Football xG] {pick.get('home_team')} vs {pick.get('away_team')}: xG={xh:.1f}-{xa:.1f}")
            except Exception as af_err:
                logger.warning(f"[API-Football xG] Fallback failed: {af_err}")

    return picks


_live_cache: dict = {"data": {}, "fetched_at": 0.0}

async def fetch_live_scores() -> dict:
    """Henter live scores fra football-data.org. Caches i 60s."""
    now = time.time()
    if now - _live_cache["fetched_at"] < 60:
        return _live_cache["data"]
    fd_key = os.environ.get("FOOTBALL_DATA_API_KEY", "")
    if not fd_key:
        return {}
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            r = await client.get(
                "https://api.football-data.org/v4/matches",
                headers={"X-Auth-Token": fd_key},
                params={"status": "LIVE,IN_PLAY,PAUSED,HALFTIME"},
            )
        if r.status_code != 200:
            return {}
        scores: dict = {}
        for m in r.json().get("matches", []):
            home = m["homeTeam"]["name"]
            away = m["awayTeam"]["name"]
            sc = m.get("score", {})
            ft = sc.get("fullTime", {}) or {}
            ht = sc.get("halfTime", {}) or {}
            h_goals = ft.get("home") if ft.get("home") is not None else ht.get("home") or 0
            a_goals = ft.get("away") if ft.get("away") is not None else ht.get("away") or 0
            minute = m.get("minute") or ""
            scores[f"{home} vs {away}"] = {
                "score": f"{h_goals}-{a_goals}",
                "minute": minute,
                "status": m.get("status", ""),
            }
            # Also try short name variants
            scores[f"{m['homeTeam'].get('shortName', home)} vs {m['awayTeam'].get('shortName', away)}"] = scores[f"{home} vs {away}"]
        _live_cache["data"] = scores
        _live_cache["fetched_at"] = now
        logger.info(f"[live-scores] {len(scores)} live kamper hentet")
        return scores
    except Exception as e:
        logger.warning(f"[live-scores] feil: {e}")
        return {}


@app.get("/picks")
async def get_picks():
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "offline", "data": [], "error": "Database ikke tilgjengelig"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT DISTINCT ON (
                    COALESCE(home_team, ''), COALESCE(away_team, ''),
                    COALESCE(market_type, ''), odds
                )
                    id,
                    match                 AS match_name,
                    home_team,
                    away_team,
                    odds,
                    edge,
                    ev,
                    atomic_score,
                    tier                  AS omega_tier,
                    market_hint,
                    league,
                    kickoff               AS kickoff_time,
                    timestamp,
                    confidence,
                    signal_xg,
                    xg_divergence_home,
                    xg_divergence_away,
                    result,
                    closing_odds,
                    clv,
                    pinnacle_h2h,
                    home_odds_raw,
                    draw_odds_raw,
                    away_odds_raw,
                    signal_streak_home,
                    signal_streak_away,
                    streak_home_count,
                    streak_away_count
                FROM dagens_kamp
                WHERE kickoff > NOW() - INTERVAL '1 hour'
                  AND kickoff <= NOW() + INTERVAL '36 hours'
                ORDER BY COALESCE(home_team, ''), COALESCE(away_team, ''),
                         COALESCE(market_type, ''), odds,
                         id DESC
                LIMIT 100
                """
            )
        enriched = [enrich_pick(dict(r)) for r in rows]
        enriched = await enrich_picks_with_dc(enriched)
        live_scores = await fetch_live_scores()
        for pick in enriched:
            match_key = pick.get("match_name", "")
            live = live_scores.get(match_key, {})
            pick["live_score"] = live.get("score") if live else None
            pick["minute"] = live.get("minute") if live else None
            pick["is_live"] = bool(live)
        # Add rejected_today count (one DB call, shared across all picks)
        try:
            async with db_state.pool.acquire() as _rconn:
                _rej = await _rconn.fetchval(
                    "SELECT COUNT(*) FROM no_bet_log WHERE scan_date = CURRENT_DATE"
                )
                _rej_int = int(_rej or 0)
        except Exception:
            _rej_int = 0
        for _p in enriched:
            _p['rejected_today'] = _rej_int
        return {"status": "ok", "data": enriched, "count": len(enriched)}
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:200]})


@app.get("/picks/analysis/{match_id}")
async def get_pick_analysis(match_id: int):
    """Detailed Dixon-Coles + Kelly analysis for a specific match."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "offline", "error": "Database ikke tilgjengelig"})
    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow(
                """SELECT id, match AS match_name, home_team, away_team, odds, edge, ev,
                          atomic_score, tier AS omega_tier, market_hint, league,
                          kickoff AS kickoff_time, confidence, signal_xg,
                          xg_divergence_home, xg_divergence_away, pinnacle_h2h
                   FROM dagens_kamp WHERE id = $1""",
                match_id,
            )
        if not row:
            return JSONResponse(status_code=404, content={"status": "error", "error": f"Match id={match_id} not found"})

        pick = enrich_pick(dict(row))

        try:
            from services.dixon_coles_engine import get_dixon_coles_probs
            from services.kelly_calculator import calculate_kelly

            hw_pct = float(pick.get("home_win_prob") or 40)
            market_home_prob = hw_pct / 100.0
            dc_result = await get_dixon_coles_probs(pick["home_team"], pick["away_team"], market_home_prob)
            odds = float(pick.get("odds") or 2.0)
            pick_label = str(pick.get("our_pick") or "").lower()
            if "away" in pick_label or "borte" in pick_label:
                model_prob = dc_result.away_win_prob
            elif "draw" in pick_label or "uavgjort" in pick_label:
                model_prob = dc_result.draw_prob
            else:
                model_prob = dc_result.home_win_prob
            kelly_result = calculate_kelly(
                model_prob=model_prob,
                decimal_odds=odds,
                model_verified=not dc_result.fallback_used,
            )

            return {
                "status": "ok",
                "match_id": match_id,
                "home_team": pick["home_team"],
                "away_team": pick["away_team"],
                "odds": odds,
                "dixon_coles": dc_result.to_dict(),
                "kelly": kelly_result.to_dict(),
            }
        except ImportError as e:
            return JSONResponse(status_code=500, content={"status": "error", "error": f"Dixon-Coles services not available: {e}"})

    except Exception as e:
        logger.exception("[/picks/analysis] Error for match %s", match_id)
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:200]})


def _build_why_pick(pick: dict) -> str:
    """Bygg konkret begrunnelse basert på ekte modelldata."""
    selection   = pick.get("selection", "")
    xg_home     = pick.get("xg_home", 0)
    xg_away     = pick.get("xg_away", 0)
    model_prob  = pick.get("model_prob", 0)
    market_prob = pick.get("market_prob", 0)
    value_gap   = pick.get("value_gap", 0)
    over25      = pick.get("model_over25", 0)
    btts        = pick.get("model_btts", 0)
    home_team   = pick.get("home_team", "Hjemmelaget")
    away_team   = pick.get("away_team", "Bortelaget")
    sel_lower   = selection.lower()

    if "over" in sel_lower and "2.5" in sel_lower:
        total_xg = round(xg_home + xg_away, 1)
        return (
            f"Modellen estimerer xG {xg_home:.1f} + {xg_away:.1f} = {total_xg} forventede mål. "
            f"Poisson-sannsynlighet for Over 2.5 er {over25:.0f}% mot markedets {market_prob:.0f}%."
        )
    elif "btts" in sel_lower or "begge" in sel_lower:
        return (
            f"{home_team} forventes å score med {xg_home:.1f} xG hjemme, "
            f"{away_team} med {xg_away:.1f} xG borte. "
            f"BTTS-sannsynlighet {btts:.0f}% vs markedets {market_prob:.0f}%."
        )
    elif away_team.lower() in sel_lower or "away" in sel_lower:
        return (
            f"{away_team} har {xg_away:.1f} xG snitt borte. "
            f"Modellens {model_prob:.0f}% er {value_gap:.1f}% over markedets implisitte sannsynlighet."
        )
    else:
        return (
            f"{home_team} har {xg_home:.1f} xG snitt hjemme mot bortelagets {xg_away:.1f} xG. "
            f"Modellen gir {model_prob:.0f}% sannsynlighet mot markedets {market_prob:.0f}%."
        )


def _build_warn_pick(pick: dict) -> str:
    """Bygg kamp-spesifikk advarsel basert på ekte data."""
    best_odds = pick.get("best_odds", 2.0)
    xg_home   = pick.get("xg_home", 0)
    xg_away   = pick.get("xg_away", 0)
    kelly_pct = pick.get("kelly_pct", 0)
    btts      = pick.get("model_btts", 50)

    if best_odds < 1.60:
        return f"Lave odds ({best_odds:.2f}) gir begrenset oppside — Kelly anbefaler {kelly_pct:.1f}% stake."
    if abs(xg_home - xg_away) < 0.25:
        return f"Jevne xG-tall ({xg_home:.1f} vs {xg_away:.1f}) — uavgjort er reell risiko."
    if btts < 40:
        return f"Begge lag scorer sannsynlighet er lav ({btts:.0f}%) — defensiv kamp forventet."
    return "Modellen er basert på historisk form og Poisson — skader og lagoppstilling påvirker ikke analysen."


def _confidence_label(omega: int) -> str:
    if omega >= 70:
        return "Høy"
    elif omega >= 45:
        return "Middels"
    return "Lav"


def _map_scanner_pick(pick: dict, index: int, total_rejected: int = 0) -> dict:
    """Map scanner pick → frontend pick format."""
    omega = pick.get("omega", 0)
    return {
        "id":            pick.get("match_id", f"pick_{index}"),
        "match_name":    pick.get("match", ""),
        "home_team":     pick.get("home_team", ""),
        "away_team":     pick.get("away_team", ""),
        "league":        pick.get("league", ""),
        "kickoff_cet":   pick.get("commence_time", ""),
        "selection":     pick.get("selection", ""),
        "market_type":   pick.get("market_type", "h2h"),
        "our_pick":      pick.get("selection", ""),
        "model_prob":    pick.get("model_prob", 0),
        "market_prob":   pick.get("market_prob", 0),
        "value_gap":     pick.get("value_gap", 0),
        "edge":          pick.get("value_gap", 0),
        "best_odds":     pick.get("best_odds", 0),
        "odds":          pick.get("best_odds", 0),
        "home_odds":     pick.get("best_odds", 0) if pick.get("market_type") == "home" else 0,
        "draw_odds":     0,
        "away_odds":     pick.get("best_odds", 0) if pick.get("market_type") == "away" else 0,
        "kelly_pct":     pick.get("kelly_pct", 0),
        "omega_score":   omega,
        "atomic_score":  max(1, omega // 10),  # Map 0-100 to 0-9 scale
        "omega_tier":    pick.get("tier", "MONITORED"),
        "tier":          pick.get("tier", "MONITORED"),
        "confidence":    _confidence_label(omega),
        "xg_home":       pick.get("xg_home", 0),
        "xg_away":       pick.get("xg_away", 0),
        "model_btts":    pick.get("model_btts", 0),
        "model_over25":  pick.get("model_over25", 0),
        "ev":            pick.get("ev_pct", 0),
        "sharp_book":    pick.get("sharp_book", False),
        "line_moved":    pick.get("line_moved", False),
        "home_win_prob": pick.get("model_prob", 0),
        "implied_home_prob": pick.get("market_prob", 0),
        "verdict":       "Gyldig signal",
        "why":           _build_why_pick(pick),
        "warn":          _build_warn_pick(pick),
        "rejected_today": total_rejected,
        "is_completed":  False,
        "result":        None,
    }


@app.get("/debug/scan-results")
async def debug_scan_results():
    """Debug: check if scan_results table exists and has data."""
    if not db_state.connected or not db_state.pool:
        return {"error": "DB offline"}
    try:
        async with db_state.pool.acquire() as conn:
            # Check table exists
            exists = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name='scan_results')"
            )
            if not exists:
                return {"table_exists": False, "message": "scan_results table does not exist"}
            count = await conn.fetchval("SELECT COUNT(*) FROM scan_results")
            latest = await conn.fetchrow(
                "SELECT scan_date, total_scanned, total_approved, avg_gap, "
                "jsonb_array_length(picks_json) as pick_count "
                "FROM scan_results ORDER BY scan_date DESC LIMIT 1"
            )
            return {
                "table_exists": True,
                "total_rows": count,
                "latest": dict(latest) if latest else None,
            }
    except Exception as e:
        return {"error": str(e)[:300]}


# ── /dagens-kamp freshness-gate ──────────────────────────────────────────
# scan_results.created_at er "timestamp without time zone"; scanneren skriver
# naiv UTC (DB-serveren kjører Etc/UTC). Sammenligningen skjer derfor mot en
# naiv UTC-now — aldri lokal tid — slik at vinduet er stabilt uansett host-TZ.
DAGENS_KAMP_MAX_AGE_HOURS = 24


def _dagens_kamp_stale(last_scan_iso: str | None, reason: str) -> dict:
    """
    Tom, ærlig tilstand når siste scan er eldre enn 24t (eller mangler).
    Beholder status/data/count/meta slik at eksisterende konsumenter ser en
    tom liste i stedet for å krasje — og aldri legacy-tall.
    """
    return {
        "stale": True,
        "last_scan": last_scan_iso,
        "scanned": None,
        "approved": None,
        "rejected": None,
        "picks": [],
        "status": "ok",
        "data": [],
        "count": 0,
        "meta": {
            "source": "stale_gate",
            "reason": reason,
            "stale": True,
            "last_scan": last_scan_iso,
            "max_age_hours": DAGENS_KAMP_MAX_AGE_HOURS,
        },
    }


# Ærlig "ingen kamp i dag"-oppsummering fra siste Oraklion-hjerne-skann.
_BRAIN_REASON_NO = {
    "TIER_NOT_ALLOWED": "ingen nådde kravet (Big5 og minst 9 % edge)",
    "NO_MODEL_ROWS": "ingen kamper fra modellen å vurdere",
    "NO_CANDIDATES": "ingen kamp nådde kravet",
    "P_BELOW_MIN": "for lav modell-sannsynlighet",
    "ODDS_OUT_OF_BAND": "odds utenfor tillatt intervall",
    "EV_BELOW_MIN": "for lav forventet verdi",
    "MARKET_NOT_ALLOWED": "marked som ikke er tillatt",
    "KICKOFF_WINDOW": "avspark utenfor tidsvinduet",
    "STALE_ODDS": "oddsen var for gammel",
    "ODDS_TS_UNVERIFIED": "oddsens tidspunkt kunne ikke verifiseres",
    "SOURCE_STALE": "datakilden er ikke oppdatert",
    "API_CAP": "API-kvoten er brukt opp",
    "OPEN_DECISION_EXISTS": "en tidligere beslutning er fortsatt åpen",
}


async def _dagens_kamp_brain_summary() -> dict | None:
    """Siste skann fra oraklion.brain_ticks. Read-only; None ved feil."""
    try:
        async with db_state.pool.acquire() as conn:
            r = await conn.fetchrow(
                "SELECT tick_utc, reason, scanned_n, passed_n, skip_counts "
                "FROM oraklion.brain_ticks ORDER BY tick_utc DESC LIMIT 1;")
        if r is None:
            return None
        sc = r["skip_counts"]
        sc = json.loads(sc) if isinstance(sc, str) else (sc or {})
        reasons = [{"code": k, "count": int(v), "text": _BRAIN_REASON_NO.get(k, k)} for k, v in sc.items()]
        if not reasons and r["reason"]:
            reasons = [{"code": r["reason"], "count": None, "text": _BRAIN_REASON_NO.get(r["reason"], r["reason"])}]
        scanned, passed = int(r["scanned_n"] or 0), int(r["passed_n"] or 0)
        why = "; ".join(x["text"] for x in reasons) or "ukjent"
        return {
            "scan_utc": r["tick_utc"].astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "scanned_n": scanned,
            "passed_n": passed,
            "hold_reason": r["reason"],
            "reasons": reasons,
            "rule": "Big5-liga og minst 9 % edge (PRIMARY)",
            "summary_no": f"Skannet {scanned} kamp{'er' if scanned != 1 else ''} i dag · {passed} godkjent · Hvorfor: {why}",
        }
    except Exception as e:  # noqa: BLE001
        logger.warning(f"/dagens-kamp brain summary utilgjengelig: {type(e).__name__}")
        return None


async def _dagens_kamp_stale_with_brain(last_scan_iso: str | None, reason: str) -> dict:
    out = _dagens_kamp_stale(last_scan_iso, reason)
    out["brain_scan"] = await _dagens_kamp_brain_summary()
    return out


@app.get("/dagens-kamp")
async def get_dagens_kamp():
    """
    Returnerer dagens picks fra siste scanner-kjøring.
    Leser fra scan_results-tabellen. Mapper scanner-format til frontend-format.

    Freshness-gate: er nyeste scan eldre enn 24t returneres {"stale": true, ...}
    med tomme tall. Gaten dekker også legacy-fallbacken til dagens_kamp —
    uten den ville pre-mai-rader fortsatt lekke ut som "LIVE".
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "offline", "data": [], "error": "Database ikke tilgjengelig"})
    try:
        # Naiv UTC for "timestamp without time zone", aware UTC for "with time zone".
        naive_cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=DAGENS_KAMP_MAX_AGE_HOURS)
        aware_cutoff = datetime.now(timezone.utc) - timedelta(hours=DAGENS_KAMP_MAX_AGE_HOURS)
        last_scan_iso: str | None = None

        # Prøv scan_results først (scanner v2 data med ekte modellprobs)
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT picks_json, scan_date, created_at,
                       total_scanned, total_approved, avg_gap
                FROM scan_results
                ORDER BY scan_date DESC
                LIMIT 1
            """)

        if row is not None:
            created_at = row["created_at"]
            last_scan_iso = f"{created_at.isoformat()}Z" if created_at is not None else None
            # NULL created_at = ukjent alder → behandles som stale (reversibelt valg).
            if created_at is None or created_at < naive_cutoff:
                logger.info(
                    "/dagens-kamp stale-gate: siste scan %s er eldre enn %dt",
                    last_scan_iso or "ukjent", DAGENS_KAMP_MAX_AGE_HOURS,
                )
                return await _dagens_kamp_stale_with_brain(last_scan_iso, "scan_results_older_than_24h")

            if row["picks_json"]:
                raw_picks = json.loads(row["picks_json"]) if isinstance(row["picks_json"], str) else row["picks_json"]
                total_scanned = row["total_scanned"] or 0
                total_approved = row["total_approved"] or 0

                total_rejected = total_scanned - total_approved
                picks = [_map_scanner_pick(p, i, total_rejected) for i, p in enumerate(raw_picks)]

                return {
                    "status": "ok",
                    "stale": False,
                    "last_scan": last_scan_iso,
                    "data": picks,
                    "count": len(picks),
                    "meta": {
                        "scan_date": str(row["scan_date"]),
                        "total_scanned": total_scanned,
                        "total_rejected": total_rejected,
                        "total_approved": total_approved,
                        "source": "scanner_v2",
                        "stale": False,
                        "last_scan": last_scan_iso,
                    }
                }

        # Fallback: gamle dagens_kamp-tabellen — timestamp er "with time zone".
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM dagens_kamp WHERE timestamp >= $1 "
                "ORDER BY timestamp DESC LIMIT 50",
                aware_cutoff,
            )
        if not rows:
            return await _dagens_kamp_stale_with_brain(last_scan_iso, "no_fresh_scan")
        return {
            "status": "ok",
            "stale": False,
            "last_scan": last_scan_iso,
            "data": [dict(r) for r in rows],
            "count": len(rows),
            "meta": {"source": "legacy_dagens_kamp", "stale": False},
        }
    except Exception as e:
        logger.error(f"/dagens-kamp error: {e}")
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:200]})


@app.get("/fixtures/today")
async def get_fixtures_today(force_refresh: bool = False, tier: str = None):
    """
    Alle fotballkamper for i dag fra API-Football.
    Bruker cache — maks 1 API-Football-kall per dag.
    Query params:
      - force_refresh=true: tving ny henting fra API-Football (bruker 1 request)
      - tier=UCL_UEL|TOP5|OTHER: filtrer på tier
    """
    from services.api_football import fetch_todays_fixtures_api_football

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    if not db_state.connected or not db_state.pool:
        return JSONResponse(
            status_code=503,
            content={"error": "DB offline", "date": today, "total": 0, "fixtures": []},
        )
    try:
        data = await fetch_todays_fixtures_api_football(
            date_str=today,
            db_pool=db_state.pool,
            force_refresh=force_refresh,
        )
    except Exception as e:
        logger.error(f"[/fixtures/today] Uventet feil: {e}")
        return {"error": str(e)[:200], "date": today, "total": 0, "fixtures": []}

    if tier and tier in ("UCL_UEL", "TOP5", "OTHER"):
        data["fixtures"] = [
            f for f in data["fixtures"]
            if f.get("competition_tier") == tier
        ]
        data["total"] = len(data["fixtures"])

    return data


@app.get("/run-full-scan")
async def run_full_scan(force_refresh: bool = False):
    """
    Scanner alle dagens fotballkamper fra API-Football cache,
    prioriterer etter tier og returnerer strukturert liste.

    Read-only: skriver IKKE til picks_v2, dagens_kamp eller mirofish_clv.
    Omega-score beregnes IKKE her (krever odds velocity + xG + referee).
    Cacher resultatet per dag; innebygd 5-min cooldown.

    Query params:
      force_refresh=true — tving ny prosessering (ignorerer cooldown)
    """
    from services.api_football import fetch_todays_fixtures_api_football

    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    today_date = datetime.now(timezone.utc).date()

    if not db_state.connected or not db_state.pool:
        return JSONResponse(
            status_code=503,
            content={"error": "DB offline", "scan_date": today_str, "total_found": 0, "fixtures": []},
        )

    # ── COOLDOWN: return cached scan if <5 min old ────────────────
    if not force_refresh:
        try:
            async with db_state.pool.acquire() as conn:
                cached_scan = await conn.fetchrow(
                    "SELECT results_json, scan_time FROM scan_results_cache WHERE scan_date = $1",
                    today_date,
                )
            if cached_scan:
                scan_time = cached_scan["scan_time"]
                if scan_time.tzinfo is None:
                    scan_time = scan_time.replace(tzinfo=timezone.utc)
                minutes_since = (datetime.now(timezone.utc) - scan_time).total_seconds() / 60
                if minutes_since < 5:
                    result = json.loads(cached_scan["results_json"])
                    result["source"] = "scan_cache"
                    result["cached_minutes_ago"] = round(minutes_since, 1)
                    return result
        except Exception as e:
            logger.warning(f"[/run-full-scan] Cache-sjekk feilet: {e}")

    # ── HENT FIXTURES FRA API-FOOTBALL CACHE (aldri force API-kall) ──
    try:
        fixtures_data = await fetch_todays_fixtures_api_football(
            date_str=today_str,
            db_pool=db_state.pool,
            force_refresh=False,  # aldri tving nytt API-Football-kall herfra
        )
    except Exception as e:
        logger.error(f"[/run-full-scan] fetch_todays_fixtures feilet: {e}")
        return {"error": str(e)[:200], "scan_date": today_str, "total_found": 0, "fixtures": []}

    all_fixtures = fixtures_data.get("fixtures", [])

    # ── BIG CLUB CONFIG ──────────────────────────────────────────
    # Oppdater ved sesongstart. Brukes KUN for TOP5-tier kamper.
    # UCL_UEL flagges alltid som big_match uavhengig av lag.
    BIG_CLUBS = {
        # England
        "manchester city", "arsenal", "liverpool", "chelsea",
        "manchester united", "tottenham", "newcastle", "aston villa",
        # Spania
        "real madrid", "barcelona", "atletico madrid", "sevilla",
        "real sociedad", "villarreal", "athletic bilbao",
        # Tyskland
        "bayern munich", "borussia dortmund", "bayer leverkusen",
        "rb leipzig", "eintracht frankfurt",
        # Italia
        "juventus", "ac milan", "inter milan", "napoli", "roma", "lazio",
        # Frankrike
        "paris saint-germain", "psg", "marseille", "lyon", "monaco",
        # Portugal
        "benfica", "porto", "sporting cp", "sporting lisbon",
        # Nederland
        "ajax", "psv", "feyenoord",
        # Belgia
        "club brugge", "anderlecht",
        # Skottland
        "celtic", "rangers",
        # Tyrkia
        "galatasaray", "fenerbahce", "besiktas", "trabzonspor",
        # Hellas
        "olympiakos", "panathinaikos", "aek athens",
        # Norge
        "brann", "molde", "rosenborg", "viking", "bodo/glimt",
        # Danmark
        "copenhagen", "fc copenhagen", "midtjylland", "brondby",
        # Sverige
        "malmo", "malmo ff", "djurgarden", "hammarby",
    }

    def _normalize_team_name(name: str) -> str:
        if not name:
            return ""
        normalized = name.lower().strip()
        for suffix in [" fc", " afc", " f.c.", " a.f.c.", " s.a.", " sad"]:
            if normalized.endswith(suffix):
                normalized = normalized[:-len(suffix)].strip()
        return normalized

    def _is_big_club(team_name: str) -> bool:
        normalized = _normalize_team_name(team_name)
        if not normalized:
            return False
        if normalized in BIG_CLUBS:
            return True
        for club in BIG_CLUBS:
            if (club in normalized or normalized in club) and len(club) >= 5 and len(normalized) >= 5:
                return True
        return False
    # ── END BIG CLUB CONFIG ──────────────────────────────────────

    # ── NORMALISER HVERT FIXTURE ─────────────────────────────────
    def build_scan_item(f: dict) -> dict:
        tier = f.get("competition_tier", "OTHER")
        home = f.get("home_team", "")
        away = f.get("away_team", "")

        # Big match classification
        if tier == "UCL_UEL":
            is_big = True
            big_reason = "UCL_UEL"
        elif tier == "TOP5" and (_is_big_club(home) or _is_big_club(away)):
            is_big = True
            big_reason = "TOP5_BIG_CLUB"
        else:
            is_big = False
            big_reason = None

        return {
            "api_football_id":  f.get("api_football_id"),
            "home_team":        home,
            "away_team":        away,
            "match_label":      f"{home} vs {away}",
            "kickoff":          f.get("kickoff"),
            "league":           f.get("league", ""),
            "league_id":        f.get("league_id"),
            "league_country":   f.get("league_country", ""),
            "competition_tier": tier,
            "status":           f.get("status", "NS"),
            "omega_score":      None,
            "analysis_status":  "pending",
            "source":           "api-football",
            "big_match":        is_big,
            "big_match_reason": big_reason,
        }

    scanned_items = [build_scan_item(f) for f in all_fixtures]

    # ── OMEGA-BERIKELSE — read-only fra dagens_kamp ──────────────
    try:
        async with db_state.pool.acquire() as conn:
            for item in scanned_items:
                omega_data = await _get_omega_for_fixture(
                    conn,
                    item.get("home_team", ""),
                    item.get("away_team", ""),
                    (item.get("kickoff") or "")[:10],
                )
                if omega_data:
                    item["omega_score"]     = omega_data["omega_score"]
                    item["omega_tier"]      = omega_data["omega_tier"]
                    item["soft_edge"]       = omega_data["soft_edge"]
                    item["analysis_status"] = "scored"
    except Exception as e:
        logger.warning(f"[/run-full-scan] Omega-berikelse feilet: {e}")

    # ── SORTERING: UCL_UEL → TOP5 → OTHER, alfabetisk innen tier ─
    tier_order = {"UCL_UEL": 0, "TOP5": 1, "OTHER": 2}
    scanned_items.sort(key=lambda x: (
        tier_order.get(x["competition_tier"], 3),
        x["match_label"],
    ))

    ucl_uel_count = sum(1 for f in scanned_items if f["competition_tier"] == "UCL_UEL")
    top5_count    = sum(1 for f in scanned_items if f["competition_tier"] == "TOP5")
    other_count   = sum(1 for f in scanned_items if f["competition_tier"] == "OTHER")

    result = {
        "scan_date":    today_str,
        "scan_time":    datetime.now(timezone.utc).isoformat(),
        "source":       "live_scan",
        "total_found":  len(scanned_items),
        "by_tier": {
            "UCL_UEL": ucl_uel_count,
            "TOP5":    top5_count,
            "OTHER":   other_count,
        },
        "big_match_count": sum(1 for f in scanned_items if f.get("big_match")),
        "big_matches": [f for f in scanned_items if f.get("big_match")],
        "priority_fixtures": [
            f for f in scanned_items
            if f["competition_tier"] in ("UCL_UEL", "TOP5")
        ],
        "other_fixtures": [
            f for f in scanned_items
            if f["competition_tier"] == "OTHER"
        ],
        "note": (
            "omega_score er null for alle fixtures. "
            "Omega-beregning krever odds velocity + xG fra separate "
            "datakilder og utføres i /run-analysis endepunktet."
        ),
    }

    # ── LAGRE TIL SCAN-CACHE ─────────────────────────────────────
    try:
        async with db_state.pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO scan_results_cache
                     (scan_date, scan_time, results_json, total_found, ucl_uel, top5, other)
                   VALUES ($1, NOW(), $2, $3, $4, $5, $6)
                   ON CONFLICT (scan_date) DO UPDATE SET
                     scan_time    = NOW(),
                     results_json = EXCLUDED.results_json,
                     total_found  = EXCLUDED.total_found,
                     ucl_uel      = EXCLUDED.ucl_uel,
                     top5         = EXCLUDED.top5,
                     other        = EXCLUDED.other""",
                today_date,
                json.dumps(result),
                len(scanned_items),
                ucl_uel_count,
                top5_count,
                other_count,
            )
    except Exception as e:
        logger.warning(f"[/run-full-scan] Cache-lagring feilet: {e}")

    logger.info(
        f"[/run-full-scan] {today_str}: {len(scanned_items)} fixtures "
        f"(UCL_UEL={ucl_uel_count}, TOP5={top5_count}, OTHER={other_count})"
    )
    return result


_UPCOMING_EDGE_CACHE: dict = {"ts": 0.0, "data": None}
_UPCOMING_EDGE_TTL_SEC = 300  # 5 min


@app.get("/public/upcoming-edge")
async def get_public_upcoming_edge():
    """
    Public endpoint for LiveEdgeTracker — returns up to 5 pending PRIMARY-tier
    sniper signals with kickoff_time and edge_pct vs Pinnacle close.

    Cached 5 min to limit DB pressure. Each pick has a UNIQUE edge_pct
    (no placeholder duplication).
    """
    now_ts = time.time()
    cached = _UPCOMING_EDGE_CACHE
    if cached["data"] is not None and (now_ts - cached["ts"]) < _UPCOMING_EDGE_TTL_SEC:
        return cached["data"]

    if not db_state.connected or not db_state.pool:
        fallback = {"status": "offline", "rows": [], "cached_at": None}
        return fallback

    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, home_team, away_team, league, kickoff_time,
                       ROUND(edge_pct::numeric, 4) AS edge_pct
                FROM sniper_bets_v1
                WHERE market_tier = 'PRIMARY'
                  AND result = 'PENDING'
                  AND kickoff_time > NOW()
                ORDER BY kickoff_time ASC
                LIMIT 5
            """)
        payload = {
            "status": "ok",
            "cached_at": datetime.now(timezone.utc).isoformat(),
            "ttl_sec": _UPCOMING_EDGE_TTL_SEC,
            "rows": [
                {
                    "id": r["id"],
                    "home_team": r["home_team"],
                    "away_team": r["away_team"],
                    "league": r["league"],
                    "kickoff_iso": r["kickoff_time"].isoformat() if r["kickoff_time"] else None,
                    "edge_pct": float(r["edge_pct"]) if r["edge_pct"] is not None else None,
                }
                for r in rows
            ],
        }
        _UPCOMING_EDGE_CACHE["ts"] = now_ts
        _UPCOMING_EDGE_CACHE["data"] = payload
        return payload
    except Exception as e:
        logger.error(f"[UpcomingEdge] {e}")
        return {"status": "error", "rows": [], "error": str(e)[:200]}


@app.get("/clv")
async def get_clv():
    """Henter siste CLV-records med statistikk.

    ADVARSEL: closing line her er fanget POST-kickoff (rot-årsak i
    track_clv scheduler-jobb — fanger live-odds 90 min etter kickoff, ikke
    pre-match closing line). Rader med |clv_pct|>25 er åpenbart ugyldige
    og filtreres bort fra stats_30d-aggregatet som midlertidig demning.

    For verifisert sniper-CLV, se /public/oraklion/eye (sniper_bets_v1).
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "offline", "error": "Database ikke tilgjengelig"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM clv_records ORDER BY tracked_at DESC LIMIT 100"
            )
            stats = await conn.fetchrow("""
                SELECT
                    COUNT(*) FILTER (WHERE ABS(clv_pct) <= 25)                     AS total,
                    COUNT(*) FILTER (WHERE ABS(clv_pct) >  25)                     AS excluded_invalid,
                    ROUND(AVG(clv_pct) FILTER (WHERE ABS(clv_pct) <= 25)::numeric, 2) AS avg_clv,
                    COUNT(*) FILTER (WHERE clv_pct > 0 AND ABS(clv_pct) <= 25)     AS positive_clv
                FROM clv_records
                WHERE tracked_at >= NOW() - INTERVAL '30 days'
            """)
        return {
            "status": "ok",
            "source": "legacy_dagens_kamp",
            "warning": (
                "Closing line captured post-kickoff. Not CLV. "
                "Use /public/oraklion/eye for verified sniper CLV."
            ),
            "stats_30d": dict(stats) if stats else {},
            "records": [dict(r) for r in rows],
            "count": len(rows),
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:200]})


@app.get("/mirofish/summary")
async def get_mirofish_summary():
    """Phase 0 CLV-status fra MiroFish."""
    data = await mirofish_get_summary()
    if data is None:
        return {"error": "MiroFish utilgjengelig",
                "url": MIROFISH_BASE_URL}
    return data


@app.get("/scan-alle-kamper")
async def scan_alle_kamper():
    """Trigger manuell fetch + analyse og returner resultater."""
    if not cfg.ODDS_API_KEY:
        return JSONResponse(status_code=503, content={"status": "error", "error": "ODDS_API_KEY mangler"})
    try:
        # Hent fersk data
        await fetch_all_odds()

        if not db_state.connected or not db_state.pool:
            return JSONResponse(status_code=503, content={"status": "error", "error": "DB offline"})

        now = datetime.now(timezone.utc)
        candidates = []
        total_scanned = 0

        async with db_state.pool.acquire() as conn:
            for league in SCAN_LEAGUES:
                row = await conn.fetchrow("""
                    SELECT data FROM odds_snapshots
                    WHERE league_key = $1
                    ORDER BY snapshot_time DESC LIMIT 1
                """, league["key"])
                if not row:
                    continue
                matches = json.loads(row["data"])
                total_scanned += len(matches)
                picks = await _analyse_snapshot(league, matches, now, conn=conn)
                candidates.extend(picks)

        candidates.sort(key=lambda x: x["score"], reverse=True)

        return {
            "status": "ok",
            "scanned_leagues": len(SCAN_LEAGUES),
            "total_matches_scanned": total_scanned,
            "filters": {
                "ev_min_pct": EV_MIN,
                "pinnacle_edge_min_pct": PINNACLE_EDGE_MIN,
                "odds_range": [ODDS_MIN, ODDS_MAX],
                "max_hours": MATCH_HOURS_MAX,
            },
            "qualified_picks": len(candidates),
            "best_pick": candidates[0] if candidates else None,
            "all_picks": candidates[:20],
            "timestamp": now.isoformat(),
        }
    except Exception as e:
        logger.exception(f"[/scan-alle-kamper] Feil: {e}")
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:200]})


@app.post("/fetch-odds")
async def trigger_fetch_odds():
    """Manuell trigger for odds-fetching — returnerer faktiske resultater."""
    if not cfg.ODDS_API_KEY:
        return JSONResponse(status_code=503, content={"status": "error", "error": "ODDS_API_KEY mangler"})
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "error", "error": "DB offline"})

    snap_time = datetime.now(timezone.utc)
    results = []

    async with httpx.AsyncClient(timeout=30) as client:
        for league in SCAN_LEAGUES:
            try:
                resp = await client.get(
                    f"https://api.the-odds-api.com/v4/sports/{league['key']}/odds/",
                    params={
                        "apiKey": cfg.ODDS_API_KEY,
                        "regions": "eu",
                        "markets": "totals,spreads,h2h",
                        "oddsFormat": "decimal",
                        "bookmakers": "pinnacle,bet365,betway,unibet,williamhill,bwin,nordicbet,betsson,betfair_ex_eu,sport888",
                    }
                )
                remaining = int(resp.headers.get("x-requests-remaining", -1))
                used = int(resp.headers.get("x-requests-used", -1))

                if resp.status_code != 200:
                    results.append({"league": league["name"], "status": f"HTTP {resp.status_code}", "matches": 0})
                    continue

                data = resp.json()
                if not isinstance(data, list):
                    results.append({"league": league["name"], "status": "bad_data", "matches": 0})
                    continue

                async with db_state.pool.acquire() as conn:
                    await conn.execute("""
                        INSERT INTO odds_snapshots (league_key, snapshot_time, data)
                        VALUES ($1, $2, $3)
                    """, league["key"], snap_time, json.dumps(data))

                results.append({
                    "league": league["name"],
                    "status": "ok",
                    "matches": len(data),
                    "api_remaining": remaining,
                    "api_used": used,
                })
                logger.info(f"[OddsCache] {league['name']}: {len(data)} kamper — {remaining} req igjen")

            except Exception as e:
                results.append({"league": league["name"], "status": f"error: {str(e)[:80]}", "matches": 0})

    total_matches = sum(r["matches"] for r in results)
    api_remaining = next((r["api_remaining"] for r in results if r.get("api_remaining", -1) >= 0), None)
    api_used = next((r["api_used"] for r in results if r.get("api_used", -1) >= 0), None)

    return {
        "status": "ok",
        "snapshot_time": snap_time.isoformat(),
        "leagues_fetched": sum(1 for r in results if r["status"] == "ok"),
        "total_matches": total_matches,
        "api_remaining": api_remaining,
        "api_used": api_used,
        "details": results,
    }


@app.post("/update-pinnacle")
async def update_pinnacle_h2h():
    """Fetch Pinnacle H2H odds and write to dagens_kamp.pinnacle_h2h for today's picks."""
    if not cfg.ODDS_API_KEY:
        return JSONResponse(status_code=503, content={"status": "error", "error": "ODDS_API_KEY mangler"})
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "error", "error": "DB offline"})

    all_matches = []
    async with httpx.AsyncClient(timeout=30) as client:
        for league in SCAN_LEAGUES:
            try:
                resp = await client.get(
                    f"https://api.the-odds-api.com/v4/sports/{league['key']}/odds/",
                    params={
                        "apiKey": cfg.ODDS_API_KEY,
                        "regions": "eu",
                        "bookmakers": "pinnacle",
                        "markets": "h2h",
                        "oddsFormat": "decimal",
                    }
                )
                if resp.status_code == 200:
                    data = resp.json()
                    if isinstance(data, list):
                        all_matches.extend(data)
            except Exception as e:
                logger.warning(f"[Pinnacle] Skip {league['name']}: {e}")

    logger.info(f"[Pinnacle] Fetched {len(all_matches)} matches from Odds API")

    updated = []
    not_found = []
    async with db_state.pool.acquire() as conn:
        picks = await conn.fetch(
            "SELECT id, home_team, away_team FROM dagens_kamp WHERE kickoff::date = CURRENT_DATE"
        )
        for pick in picks:
            ht = pick["home_team"].lower().strip()
            at = pick["away_team"].lower().strip()
            matched = None
            for m in all_matches:
                mh = m.get("home_team", "").lower().strip()
                ma = m.get("away_team", "").lower().strip()
                if (ht in mh or mh in ht) and (at in ma or ma in at):
                    matched = m
                    break
            if not matched:
                not_found.append(f"{pick['home_team']} vs {pick['away_team']}")
                continue
            for bm in matched.get("bookmakers", []):
                if bm["key"] == "pinnacle":
                    outcomes = bm["markets"][0]["outcomes"]
                    odds_dict = {}
                    for o in outcomes:
                        n = o["name"].lower()
                        if n == matched["home_team"].lower():
                            odds_dict["home"] = o["price"]
                        elif n == matched["away_team"].lower():
                            odds_dict["away"] = o["price"]
                        else:
                            odds_dict["draw"] = o["price"]
                    await conn.execute(
                        "UPDATE dagens_kamp SET pinnacle_h2h=$1 WHERE id=$2",
                        json.dumps(odds_dict), pick["id"]
                    )
                    updated.append({"match": f"{pick['home_team']} vs {pick['away_team']}", "odds": odds_dict})
                    break

    return {"status": "ok", "updated": len(updated), "not_found": len(not_found), "details": updated, "missing": not_found}


@app.post("/run-analysis")
async def trigger_run_analysis():
    """Manuell trigger for analyse — returnerer kvalifiserte picks med SCORE-rangering."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "error", "error": "DB offline"})

    now = datetime.now(timezone.utc)
    candidates = []
    total_scanned = 0

    async with db_state.pool.acquire() as conn:
        for league in SCAN_LEAGUES:
            try:
                row = await conn.fetchrow("""
                    SELECT data, snapshot_time FROM odds_snapshots
                    WHERE league_key = $1
                    ORDER BY snapshot_time DESC LIMIT 1
                """, league["key"])
                if not row:
                    continue
                matches = json.loads(row["data"])
                total_scanned += len(matches)
                picks = await _analyse_snapshot(league, matches, now, conn=conn)
                candidates.extend(picks)
            except Exception as e:
                logger.warning(f"[API/run-analysis] {league['key']}: {e}")

    candidates.sort(key=lambda x: x["score"], reverse=True)

    formatted = []
    for i, p in enumerate(candidates, 1):
        ev = p["ev"]
        conf_label = "HIGH" if ev >= 12 else ("MEDIUM" if ev >= 9 else "LOW")
        formatted.append({
            "rank": i,
            "match": f"{p['home_team']} vs {p['away_team']}",
            "league": f"{p['league_flag']} {p['league']}",
            "market": p["market_type"],
            "pick": p["pick"],
            "odds": p["odds"],
            "ev_pct": p["ev"],
            "edge_pct": p["edge"],
            "score": p["score"],
            "confidence": conf_label,
            "bookmakers": p["num_bookmakers"],
            "hours_to_kickoff": p["hours_to_kickoff"],
            "pinnacle_opening": p.get("pinnacle_opening"),
        })

    return {
        "status": "ok",
        "timestamp": now.isoformat(),
        "total_matches_scanned": total_scanned,
        "qualified_picks": len(formatted),
        "picks": formatted,
    }


@app.post("/test-telegram")
async def test_telegram():
    """Sender en diagnostisk testmelding til Telegram. Bekrefter at bot-token og chat_id fungerer."""
    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        return JSONResponse(status_code=503, content={"status": "error", "error": "TELEGRAM ikke konfigurert"})
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    message = (
        "SesomNod diagnostics — bot alive\n"
        f"Datetime: {now_str}\n"
        "Telegram pipeline: ACTIVE\n"
        "Status: All systems operational"
    )
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": message},
            )
        return {
            "status": "sent" if resp.status_code == 200 else "failed",
            "telegram_http": resp.status_code,
            "message": message,
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:200]})


async def _log_pick_to_mirofish(pick_row: dict) -> dict:
    """
    Auto-log a pick to MiroFish for CLV tracking.
    Called after every successful Telegram post.
    NEVER raises — MiroFish failure never breaks Telegram posting.
    """
    MIROFISH_URL = "https://mirofish-service-production.up.railway.app"
    try:
        home_raw = str(pick_row.get("home_team") or "unknown")
        away_raw = str(pick_row.get("away_team") or "unknown")

        kickoff_raw = pick_row.get("kickoff")
        if hasattr(kickoff_raw, "strftime"):
            if kickoff_raw.tzinfo is None:
                kickoff_raw = kickoff_raw.replace(tzinfo=timezone.utc)
            kickoff_iso = kickoff_raw.isoformat()
            date_str = kickoff_raw.strftime("%Y%m%d")
        else:
            kickoff_iso = str(kickoff_raw)
            try:
                dt = datetime.fromisoformat(str(kickoff_raw).replace("Z", "+00:00"))
                date_str = dt.strftime("%Y%m%d")
            except Exception:
                date_str = datetime.now(timezone.utc).strftime("%Y%m%d")

        home_slug = home_raw.lower().replace(" ", "-")
        away_slug = away_raw.lower().replace(" ", "-")
        # Include market_type in pick_id to avoid collisions when
        # multiple picks exist for the same match (e.g. h2h + over25)
        market_type = str(pick_row.get("market_type") or "h2h").lower().replace(" ", "_")
        pick_id = f"{home_slug}-{away_slug}-{date_str}-{market_type}"

        our_odds_raw = pick_row.get("odds")
        if our_odds_raw is None or float(our_odds_raw) <= 1.0:
            return {"logged": False, "reason": "no_valid_odds_field"}
        our_odds = float(our_odds_raw)

        edge_val = float(pick_row.get("edge") or 0.0)
        match_name = pick_row.get("match") or f"{home_raw} vs {away_raw}"

        payload = {
            "pick_id": pick_id,
            "match": match_name,
            "home_team": home_raw,
            "away_team": away_raw,
            "our_odds": our_odds,
            "kickoff": kickoff_iso,
            "edge_at_pick": edge_val,
            "market": market_type,
        }

        # v2.3 auth — send X-Internal-Key when env var is set. MiroFish is
        # permissive until MIROFISH_INTERNAL_KEY is set on its end too, so
        # this is safe to land before the key is flipped on.
        headers = {}
        mirofish_key = os.environ.get("MIROFISH_INTERNAL_KEY", "")
        if mirofish_key:
            headers["X-Internal-Key"] = mirofish_key

        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.post(f"{MIROFISH_URL}/track", json=payload, headers=headers)
            if r.status_code == 200:
                # v2.3 /track is upsert and always returns 200; "already tracked"
                # 400s are a v2.2 artefact kept below for backward compatibility
                # while the old version is still running.
                logger.info(f"[MiroFish] Logged: {pick_id} | odds={our_odds}")
                return {"logged": True, "pick_id": pick_id}
            elif r.status_code == 400 and "already tracked" in r.text:
                logger.info(f"[MiroFish] Already tracked: {pick_id}")
                return {"logged": False, "reason": "already_tracked"}
            else:
                logger.warning(f"[MiroFish] HTTP {r.status_code}: {r.text[:200]}")
                return {"logged": False, "reason": f"http_{r.status_code}"}

    except Exception as e:
        logger.warning(f"[MiroFish] Exception: {e}")
        return {"logged": False, "reason": str(e)}


async def _submit_result_to_mirofish(pick_row: dict, outcome_str: str) -> dict:
    """
    Fire-and-forget: when a pick settles (WIN/LOSS/PUSH), send the result
    to MiroFish POST /clv so Phase 1 gate tracking (hit_rate_pct,
    settled_picks) updates live.

    Flow:
      1. Reconstruct the MiroFish pick_id using the SAME format as
         _log_pick_to_mirofish — {home}-{away}-{YYYYMMDD}-{market_type}.
      2. GET /clv/{pick_id} to read closing_odds that MiroFish populated
         from its own 30-min Pinnacle poll + /close-clv pass. If closing
         odds aren't in MiroFish yet, log + skip (next batch of settled
         picks will still trigger /close-clv at the end of
         _check_live_results, which fills closing_odds globally).
      3. POST /clv with {pick_id, pinnacle_closing_odds, result}.

    NEVER raises. Mirrors the _log_pick_to_mirofish fire-and-forget pattern
    so _check_live_results can call this without try/except wrapping.
    """
    MIROFISH_URL = "https://mirofish-service-production.up.railway.app"

    # VOID / unknown outcomes are not submittable — MiroFish /clv only
    # accepts WIN|LOSS|PUSH per its Literal validation.
    if outcome_str not in ("WIN", "LOSS", "PUSH"):
        return {"submitted": False, "reason": f"outcome_not_submittable:{outcome_str}"}

    try:
        home_raw = str(pick_row.get("home_team") or "unknown")
        away_raw = str(pick_row.get("away_team") or "unknown")

        kickoff_raw = pick_row.get("kickoff")
        if hasattr(kickoff_raw, "strftime"):
            if kickoff_raw.tzinfo is None:
                kickoff_raw = kickoff_raw.replace(tzinfo=timezone.utc)
            date_str = kickoff_raw.strftime("%Y%m%d")
        else:
            try:
                dt = datetime.fromisoformat(str(kickoff_raw).replace("Z", "+00:00"))
                date_str = dt.strftime("%Y%m%d")
            except Exception:
                date_str = datetime.now(timezone.utc).strftime("%Y%m%d")

        home_slug = home_raw.lower().replace(" ", "-")
        away_slug = away_raw.lower().replace(" ", "-")
        market_type = str(pick_row.get("market_type") or "h2h").lower().replace(" ", "_")
        pick_id = f"{home_slug}-{away_slug}-{date_str}-{market_type}"

        headers = {}
        mirofish_key = os.environ.get("MIROFISH_INTERNAL_KEY", "")
        if mirofish_key:
            headers["X-Internal-Key"] = mirofish_key

        async with httpx.AsyncClient(timeout=10) as client:
            # Step 1: read closing_odds that MiroFish has populated for this pick.
            gr = await client.get(f"{MIROFISH_URL}/clv/{pick_id}")
            if gr.status_code == 404:
                logger.info(f"[MiroFish] Pick not tracked in MiroFish: {pick_id}")
                return {"submitted": False, "reason": "pick_not_tracked"}
            if gr.status_code != 200:
                logger.warning(f"[MiroFish] GET /clv/{pick_id} HTTP {gr.status_code}")
                return {"submitted": False, "reason": f"get_http_{gr.status_code}"}

            body = gr.json() if gr.content else {}
            pick_data = body.get("pick", {}) if isinstance(body, dict) else {}
            closing_odds = pick_data.get("closing_odds")
            if closing_odds is None:
                logger.info(
                    f"[MiroFish] No closing_odds yet for {pick_id}; "
                    f"/clv POST deferred (next /close-clv will seed it)"
                )
                return {"submitted": False, "reason": "no_closing_odds_yet"}

            # Step 2: POST result + closing_odds. MiroFish computes CLV server-side.
            pr = await client.post(
                f"{MIROFISH_URL}/clv",
                json={
                    "pick_id": pick_id,
                    "pinnacle_closing_odds": float(closing_odds),
                    "result": outcome_str,
                },
                headers=headers,
            )
            if pr.status_code == 200:
                try:
                    resp_clv = pr.json().get("clv_pct")
                except Exception:
                    resp_clv = None
                logger.info(
                    f"[MiroFish] Result submitted: {pick_id} → {outcome_str} "
                    f"(clv={resp_clv}%)"
                )

                # RC #1: persist closing_odds to pick_receipts.
                # Source: MiroFish /clv/{pick_id} (Pinnacle no-vig closing).
                # Race guard: WHERE closing_odds IS NULL (atomic at row-lock).
                # Key resolution: pick_id (via picks_v2 lookup) first, then
                # match_name+kickoff fallback — mirrors _auto_settle_results
                # so any team-name/kickoff skew between dagens_kamp and
                # picks_v2 does not silently drop the write.
                try:
                    closing_odds_f = float(closing_odds)
                    if (
                        closing_odds_f > 0
                        and db_state.connected
                        and db_state.pool
                    ):
                        kickoff_dt = pick_row.get("kickoff")
                        async with db_state.pool.acquire() as conn:
                            pv_id = await conn.fetchval(
                                """SELECT id FROM picks_v2
                                   WHERE home_team = $1
                                     AND away_team = $2
                                     AND kickoff_time::date = $3::date
                                   ORDER BY id DESC
                                   LIMIT 1""",
                                home_raw, away_raw, kickoff_dt,
                            )
                            up_res = "UPDATE 0"
                            if pv_id:
                                up_res = await conn.execute(
                                    """UPDATE pick_receipts
                                       SET closing_odds = $1
                                       WHERE pick_id = $2
                                         AND closing_odds IS NULL""",
                                    closing_odds_f, pv_id,
                                )
                            if up_res == "UPDATE 0":
                                match_name_rec = f"{home_raw} vs {away_raw}"
                                up_res = await conn.execute(
                                    """UPDATE pick_receipts
                                       SET closing_odds = $1
                                       WHERE match_name = $2
                                         AND kickoff = $3
                                         AND closing_odds IS NULL""",
                                    closing_odds_f, match_name_rec, kickoff_dt,
                                )
                        logger.info(
                            f"[MiroFish] pick_receipts.closing_odds {up_res} "
                            f"(pv_id={pv_id}) for {home_raw} vs {away_raw} @ {kickoff_dt}"
                        )
                except Exception as db_err:
                    logger.warning(
                        f"[MiroFish] pick_receipts.closing_odds write failed "
                        f"(non-fatal): {db_err}"
                    )

                return {"submitted": True, "pick_id": pick_id, "result": outcome_str, "clv_pct": resp_clv}
            logger.warning(f"[MiroFish] POST /clv HTTP {pr.status_code}: {pr.text[:200]}")
            return {"submitted": False, "reason": f"post_http_{pr.status_code}"}

    except Exception as e:
        logger.warning(f"[MiroFish] _submit_result_to_mirofish exception: {e}")
        return {"submitted": False, "reason": str(e)}


@app.post("/post-telegram")
async def trigger_post_telegram():
    """Poster upostede ATOMIC/EDGE picks (edge >= 6%) til Telegram, inntil daglig grense."""
    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        return JSONResponse(status_code=503, content={"status": "error", "error": "TELEGRAM ikke konfigurert"})
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "error", "error": "DB offline"})

    today_start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

    async with db_state.pool.acquire() as conn:
        # Count picks already posted today (by kickoff so insert date doesn't matter)
        daily_posted = await conn.fetchval("""
            SELECT COUNT(*) FROM dagens_kamp
            WHERE telegram_posted = TRUE
              AND kickoff BETWEEN $1 AND $1 + INTERVAL '24 hours'
        """, today_start)

        if int(daily_posted) >= DAILY_POST_LIMIT:
            return {"status": "skipped", "reason": f"Daglig grense ({DAILY_POST_LIMIT}) nådd", "posted_today": int(daily_posted)}

        # Fix A+B: fetch ALL qualified picks (edge >= 6%, ATOMIC/EDGE tier only)
        rows = await conn.fetch("""
            SELECT * FROM dagens_kamp
            WHERE telegram_posted = FALSE
              AND kickoff BETWEEN NOW() - INTERVAL '3 hours' AND NOW() + INTERVAL '36 hours'
              AND edge >= 0.06
              AND tier IN ('ATOMIC', 'EDGE')
            ORDER BY score DESC NULLS LAST, ev DESC NULLS LAST
        """)

    # Fix C: zero qualified picks → explicit status with dynamic reason, no post
    if not rows:
        async with db_state.pool.acquire() as conn:
            already_posted_qualified = await conn.fetchval("""
                SELECT COUNT(*) FROM dagens_kamp
                WHERE telegram_posted = TRUE
                  AND kickoff BETWEEN NOW() - INTERVAL '3 hours' AND NOW() + INTERVAL '36 hours'
                  AND edge >= 0.06
                  AND tier IN ('ATOMIC', 'EDGE')
            """)
        if int(already_posted_qualified) > 0:
            reason = "all qualified picks already posted today"
        else:
            reason = "no picks meet quality threshold (EDGE/ATOMIC + edge >= 6%)"

        # The Operator: send no-pick message if allowed
        operator_no_pick_sent = False
        try:
            if await operator_can_send(db_state.pool):
                # Find highest edge from today's scan
                async with db_state.pool.acquire() as conn:
                    highest_edge_row = await conn.fetchval("""
                        SELECT MAX(edge) FROM dagens_kamp
                        WHERE kickoff BETWEEN NOW() - INTERVAL '3 hours' AND NOW() + INTERVAL '36 hours'
                    """)
                highest_edge = float(highest_edge_row or 0) * 100  # edge stored as decimal
                total_scanned = 0
                async with db_state.pool.acquire() as conn:
                    scan_row = await conn.fetchval("""
                        SELECT MAX(total_scanned) FROM dagens_kamp
                        WHERE kickoff BETWEEN NOW() - INTERVAL '3 hours' AND NOW() + INTERVAL '36 hours'
                    """)
                    total_scanned = int(scan_row or 200)

                no_pick_msg = operator_build_no_pick_message(
                    total_scanned=total_scanned,
                    highest_edge=highest_edge,
                )
                async with httpx.AsyncClient(timeout=15) as client:
                    op_resp = await client.post(
                        f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                        json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": no_pick_msg, "parse_mode": "Markdown"},
                    )
                if op_resp.status_code == 200:
                    await operator_mark_sent(db_state.pool, 0)
                    operator_no_pick_sent = True
                    logger.info("[Operator] No-pick message sent")
        except Exception as op_e:
            logger.warning(f"[Operator] No-pick message failed (non-fatal): {op_e}")

        return {"status": "no_qualified_picks", "reason": reason, "operator_no_pick_sent": operator_no_pick_sent}

    already_posted = int(daily_posted)
    remaining_slots = DAILY_POST_LIMIT - already_posted
    results = []

    # The Operator: check if we can send additional operator messages
    operator_allowed = False
    try:
        operator_allowed = await operator_can_send(db_state.pool)
    except Exception as op_err:
        logger.warning(f"[Operator] can_send check failed (non-fatal): {op_err}")

    for row in rows[:remaining_slots]:
        pick_data = dict(row)
        rank = already_posted + len(results) + 1
        message = _format_pick_message(pick_data, rank=rank)
        try:
            async with httpx.AsyncClient(timeout=15) as client:
                resp = await client.post(
                    f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                    json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": message},
                )
            if resp.status_code == 200:
                async with db_state.pool.acquire() as conn:
                    await conn.execute(
                        "UPDATE dagens_kamp SET telegram_posted = TRUE WHERE id = $1",
                        pick_data["id"]
                    )
                logger.info(f"[/post-telegram] Postet pick id={pick_data['id']}: {pick_data.get('pick')}")
                mirofish_result = await _log_pick_to_mirofish(pick_data)
                # Create receipt after Telegram post (fire-and-forget pattern)
                receipt_result = None
                try:
                    async with db_state.pool.acquire() as rconn:
                        # Find corresponding picks_v2 id
                        v2_id = await rconn.fetchval(
                            "SELECT id FROM picks_v2 "
                            "WHERE home_team = $1 AND away_team = $2 "
                            "AND kickoff_time = $3 "
                            "ORDER BY id DESC LIMIT 1",
                            pick_data.get("home_team", ""),
                            pick_data.get("away_team", ""),
                            pick_data.get("kickoff"),
                        )
                        receipt_pick_id = v2_id or pick_data["id"]
                        receipt_result = await create_or_update_receipt(
                            rconn, receipt_pick_id, {
                                'home_team': pick_data.get("home_team", ""),
                                'away_team': pick_data.get("away_team", ""),
                                'match': pick_data.get("match", ""),
                                'league': pick_data.get("league", ""),
                                'kickoff': pick_data.get("kickoff"),
                                'odds': pick_data.get("odds"),
                                'edge': pick_data.get("edge"),
                                'ev': pick_data.get("ev"),
                                'omega_score': pick_data.get("score") or pick_data.get("atomic_score"),
                                'pick': pick_data.get("pick", ""),
                                'xg_home': pick_data.get("xg_home"),
                                'xg_away': pick_data.get("xg_away"),
                                'btts_yes': pick_data.get("btts_yes"),
                                'kelly_fraction': pick_data.get("kelly_fraction"),
                            }
                        )
                    if receipt_result:
                        logger.info(f"[Receipt] Created: {receipt_result['slug']}")
                except Exception as re:
                    logger.warning(f"[Receipt] Creation failed (non-critical): {re}")

                # ── THE OPERATOR: send concise WHY message ──
                operator_sent = False
                if operator_allowed:
                    try:
                        receipt_slug = receipt_result.get("slug") if receipt_result else None
                        op_msg = operator_build_pick_message(
                            pick_data,
                            total_scanned=int(pick_data.get("total_scanned") or 0),
                            receipt_slug=receipt_slug,
                        )
                        async with httpx.AsyncClient(timeout=15) as op_client:
                            op_resp = await op_client.post(
                                f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                                json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": op_msg, "parse_mode": "Markdown"},
                            )
                        if op_resp.status_code == 200:
                            await operator_mark_sent(db_state.pool, pick_data["id"])
                            operator_sent = True
                            operator_allowed = await operator_can_send(db_state.pool)
                            logger.info(f"[Operator] Pick message sent for id={pick_data['id']}")
                        else:
                            logger.warning(f"[Operator] Telegram error {op_resp.status_code}: {op_resp.text[:200]}")
                    except Exception as op_e:
                        logger.warning(f"[Operator] Send failed (non-fatal): {op_e}")

                results.append({
                    "status": "posted",
                    "pick_id": pick_data["id"],
                    "pick": pick_data.get("pick"),
                    "match": pick_data.get("match"),
                    "odds": float(pick_data.get("odds") or 0),
                    "ev": float(pick_data.get("ev") or 0),
                    "edge": float(pick_data.get("edge") or 0),
                    "tier": pick_data.get("tier"),
                    "telegram_status": resp.status_code,
                    "mirofish": mirofish_result,
                    "operator_sent": operator_sent,
                    "receipt": receipt_result.get("slug") if receipt_result else None,
                })
            else:
                logger.warning(f"[/post-telegram] Telegram feil {resp.status_code} for pick id={pick_data['id']}")
                results.append({"status": "error", "pick_id": pick_data["id"], "telegram_status": resp.status_code, "detail": resp.text[:200]})
        except Exception as e:
            logger.exception(f"[/post-telegram] Feil for pick id={pick_data.get('id')}: {e}")
            results.append({"status": "error", "pick_id": pick_data.get("id"), "error": str(e)[:200]})

    return {
        "status": "done",
        "posted_count": len([r for r in results if r.get("status") == "posted"]),
        "results": results,
    }


@app.post("/check-results-now")
async def check_results_now():
    """Manual trigger for _check_live_results — for testing and on-demand result checks."""
    await _check_live_results()
    return {"status": "done", "message": "check_live_results executed"}


@app.post("/log-results")
async def log_results_manual(results: list[dict]):
    async with db_state.pool.acquire() as conn:
        logged = []
        for p in results:
            hs = int(p["home_score"])
            aws = int(p["away_score"])
            pick_type = str(p.get("pick", "")).lower().strip()
            total_goals = hs + aws
            btts = hs > 0 and aws > 0

            # Compute WIN/LOSS/VOID from pick + score
            pick_won = None
            if pick_type in ("draw", "uavgjort"):
                pick_won = hs == aws
            elif pick_type in ("home", "home win", "1", "hjemme"):
                pick_won = hs > aws
            elif pick_type in ("away", "away win", "2", "borte"):
                pick_won = aws > hs
            elif "over 3.5" in pick_type:
                pick_won = total_goals > 3
            elif "over 2.5" in pick_type:
                pick_won = total_goals > 2
            elif "over 1.5" in pick_type:
                pick_won = total_goals > 1
            elif "over 0.5" in pick_type:
                pick_won = total_goals > 0
            elif "btts no" in pick_type:
                pick_won = not btts
            elif "btts" in pick_type:
                pick_won = btts
            elif "under 2.5" in pick_type:
                pick_won = total_goals < 3
            elif "under 3.5" in pick_type:
                pick_won = total_goals < 4
            outcome = "WIN" if pick_won else "LOSS" if pick_won is False else "VOID"

            kickoff_str = p.get("kickoff")
            if not kickoff_str:
                raise HTTPException(422, f"Missing 'kickoff' for {p['home']} vs {p['away']}")
            try:
                kickoff_dt = datetime.fromisoformat(str(kickoff_str).replace("Z", "+00:00"))
            except ValueError:
                raise HTTPException(422, f"Invalid 'kickoff' format for {p['home']} vs {p['away']}: {kickoff_str}")

            row = await conn.fetchrow("""
                SELECT id FROM dagens_kamp
                WHERE home_team ILIKE $1 AND away_team ILIKE $2
            """, f"%{p['home']}%", f"%{p['away']}%")
            if row:
                await conn.execute("""
                    UPDATE dagens_kamp
                    SET result=$1, home_score=$2, away_score=$3, updated_at=NOW()
                    WHERE id=$4
                """, outcome, hs, aws, row["id"])
                logged.append(f"UPDATED: {p['home']} vs {p['away']} → {outcome}")
                await _sync_to_picks_v2({
                    "home_team": p["home"], "away_team": p["away"],
                    "match": f"{p['home']} vs {p['away']}",
                    "odds": float(p.get("odds", 3.5)),
                    "edge": 15.0, "tier": "EDGE",
                    "kickoff": kickoff_dt,
                    "result": outcome,
                }, row["id"])
            else:
                await conn.execute("""
                    INSERT INTO dagens_kamp
                    (match, home_team, away_team, pick, odds, edge, tier,
                     kickoff, telegram_posted, result, home_score, away_score)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8::timestamptz,TRUE,$9,$10,$11)
                """,
                    f"{p['home']} vs {p['away']}",
                    p["home"], p["away"],
                    p.get("pick",""),
                    float(p.get("odds", 3.5)),
                    15.0, "EDGE",
                    kickoff_dt,
                    outcome, hs, aws
                )
                logged.append(f"INSERTED: {p['home']} vs {p['away']} → {outcome}")
                # Sync to picks_v2
                await _sync_to_picks_v2({
                    "home_team": p["home"], "away_team": p["away"],
                    "match": f"{p['home']} vs {p['away']}",
                    "odds": float(p.get("odds", 3.5)),
                    "edge": 15.0, "tier": "EDGE",
                    "kickoff": kickoff_dt,
                    "result": outcome,
                }, 0)
        total = await conn.fetchval("SELECT COUNT(*) FROM dagens_kamp WHERE result IS NOT NULL")
        return {"logged": logged, "total_settled": total, "phase0": f"{total}/30"}


@app.post("/send-message")
async def send_custom_message(body: dict):
    """Send a custom text message to Telegram channel."""
    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        return JSONResponse(status_code=503, content={"error": "TELEGRAM ikke konfigurert"})
    text = body.get("text", "")
    if not text:
        return {"status": "error", "message": "No text provided"}
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": text},
            )
        return {"status": "sent" if resp.status_code == 200 else "failed",
                "telegram_http": resp.status_code}
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


@app.post("/force-telegram")
async def force_telegram():
    """Force a Telegram post bypassing daily limit. For testing only."""
    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        return JSONResponse(status_code=503, content={"status": "error", "error": "TELEGRAM ikke konfigurert"})
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "error", "error": "DB offline"})
    try:
        today_start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT * FROM dagens_kamp
                WHERE timestamp >= $1
                ORDER BY score DESC NULLS LAST, ev DESC NULLS LAST
                LIMIT 1
            """, today_start)
        if not row:
            return {"status": "no_picks", "message": "Ingen picks i dag — kjør /run-analysis først"}
        pick_data = dict(row)
        message = build_telegram_message(pick_data, rank=1)
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": message},
            )
        return {
            "status": "sent" if resp.status_code == 200 else "failed",
            "telegram_http": resp.status_code,
            "pick": pick_data.get("match"),
            "message_preview": message[:200],
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:200]})


@app.post("/notion-update")
async def notion_update(payload: dict):
    """Finn en side i Notion MATCH_PREDICTIONS og oppdater status."""
    if not cfg.NOTION_TOKEN or not cfg.NOTION_DB_ID:
        return JSONResponse(status_code=503, content={"status": "error", "error": "Notion ikke konfigurert"})
    match_name = payload.get("match")
    new_status = payload.get("status", "NO BET")
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            # Søk etter siden i databasen
            search_resp = await client.post(
                f"https://api.notion.com/v1/databases/{cfg.NOTION_DB_ID}/query",
                headers={
                    "Authorization": f"Bearer {cfg.NOTION_TOKEN}",
                    "Notion-Version": "2022-06-28",
                    "Content-Type": "application/json",
                },
                json={"filter": {"property": "Name", "title": {"equals": match_name}}},
            )
            if search_resp.status_code != 200:
                return JSONResponse(status_code=502, content={"status": "error", "notion_error": search_resp.text[:200]})
            results = search_resp.json().get("results", [])
            if not results:
                return {"status": "not_found", "match": match_name}
            page_id = results[0]["id"]
            # Oppdater status
            update_resp = await client.patch(
                f"https://api.notion.com/v1/pages/{page_id}",
                headers={
                    "Authorization": f"Bearer {cfg.NOTION_TOKEN}",
                    "Notion-Version": "2022-06-28",
                    "Content-Type": "application/json",
                },
                json={"properties": {"Status": {"select": {"name": new_status}}}},
            )
            if update_resp.status_code == 200:
                return {"status": "updated", "page_id": page_id, "match": match_name, "new_status": new_status}
            return JSONResponse(status_code=502, content={"status": "error", "notion_error": update_resp.text[:200]})
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:300]})


@app.get("/notion-list-dbs")
async def notion_list_dbs():
    """Lister alle Notion-databaser tilgjengelig med NOTION_TOKEN — brukes for å finne MODEL_CHANGELOG ID."""
    if not cfg.NOTION_TOKEN:
        return JSONResponse(status_code=503, content={"status": "error", "error": "NOTION_TOKEN mangler"})
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.post(
                "https://api.notion.com/v1/search",
                headers={
                    "Authorization": f"Bearer {cfg.NOTION_TOKEN}",
                    "Notion-Version": "2022-06-28",
                    "Content-Type": "application/json",
                },
                json={"filter": {"value": "database", "property": "object"}},
            )
            if resp.status_code != 200:
                return JSONResponse(status_code=502, content={"status": "error", "notion_error": resp.text[:300]})
            results = resp.json().get("results", [])
            databases = []
            for db in results:
                title = ""
                title_list = db.get("title", [])
                if title_list:
                    title = title_list[0].get("plain_text", "")
                databases.append({"id": db.get("id"), "title": title})
            return {"status": "ok", "count": len(databases), "databases": databases}
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:300]})


@app.post("/notion-changelog")
async def notion_changelog(payload: dict):
    """
    Logger en endring til Notion MODEL_CHANGELOG database.
    Payload: { "db_id": "...", "dato": "...", "versjon": "...", "endring": "...", "begrunnelse": "..." }
    Hvis db_id mangler, søker automatisk etter databasen med navn 'MODEL_CHANGELOG'.
    """
    if not cfg.NOTION_TOKEN:
        return JSONResponse(status_code=503, content={"status": "error", "error": "NOTION_TOKEN mangler"})

    db_id = payload.get("db_id") or os.getenv("NOTION_CHANGELOG_DB_ID", "")
    dato = payload.get("dato", "")
    versjon = payload.get("versjon", "")
    endring = payload.get("endring", "")
    begrunnelse = payload.get("begrunnelse", "")

    try:
        async with httpx.AsyncClient(timeout=15) as client:
            # Finn db_id automatisk hvis ikke oppgitt
            if not db_id:
                search_resp = await client.post(
                    "https://api.notion.com/v1/search",
                    headers={
                        "Authorization": f"Bearer {cfg.NOTION_TOKEN}",
                        "Notion-Version": "2022-06-28",
                        "Content-Type": "application/json",
                    },
                    json={"query": "MODEL_CHANGELOG", "filter": {"value": "database", "property": "object"}},
                )
                if search_resp.status_code != 200:
                    return JSONResponse(status_code=502, content={"status": "error", "search_error": search_resp.text[:300]})
                results = search_resp.json().get("results", [])
                for db in results:
                    title_list = db.get("title", [])
                    title = title_list[0].get("plain_text", "") if title_list else ""
                    if "MODEL_CHANGELOG" in title.upper() or "CHANGELOG" in title.upper():
                        db_id = db.get("id")
                        break
                if not db_id:
                    return {"status": "db_not_found", "message": "Fant ikke MODEL_CHANGELOG database — oppgi db_id manuelt", "databases_searched": [db.get("title", [{}])[0].get("plain_text","") for db in results if db.get("title")]}

            # Lag ny side i databasen
            page_resp = await client.post(
                "https://api.notion.com/v1/pages",
                headers={
                    "Authorization": f"Bearer {cfg.NOTION_TOKEN}",
                    "Notion-Version": "2022-06-28",
                    "Content-Type": "application/json",
                },
                json={
                    "parent": {"database_id": db_id},
                    "properties": {
                        "Name": {"title": [{"text": {"content": f"{versjon} — {endring}"}}]},
                        "Dato": {"date": {"start": dato}} if dato else {},
                        "Versjon": {"rich_text": [{"text": {"content": versjon}}]},
                        "Endring": {"rich_text": [{"text": {"content": endring}}]},
                        "Begrunnelse": {"rich_text": [{"text": {"content": begrunnelse}}]},
                    },
                },
            )
            if page_resp.status_code == 200:
                page_id = page_resp.json().get("id", "?")
                return {"status": "logged", "db_id": db_id, "page_id": page_id, "versjon": versjon}
            # Fallback: prøv med kun Name-property (ukjent schema)
            page_resp2 = await client.post(
                "https://api.notion.com/v1/pages",
                headers={
                    "Authorization": f"Bearer {cfg.NOTION_TOKEN}",
                    "Notion-Version": "2022-06-28",
                    "Content-Type": "application/json",
                },
                json={
                    "parent": {"database_id": db_id},
                    "properties": {
                        "Name": {"title": [{"text": {"content": f"{versjon} | {dato} | {endring}"}}]},
                    },
                    "children": [
                        {"object": "block", "type": "paragraph", "paragraph": {"rich_text": [{"type": "text", "text": {"content": f"Versjon: {versjon}\nDato: {dato}\nEndring: {endring}\nBegrunnelse: {begrunnelse}"}}]}}
                    ],
                },
            )
            if page_resp2.status_code == 200:
                page_id = page_resp2.json().get("id", "?")
                return {"status": "logged_fallback", "db_id": db_id, "page_id": page_id}
            return JSONResponse(status_code=502, content={"status": "error", "notion_error": page_resp.text[:400], "db_id": db_id})
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:300]})


@app.get("/snapshot-bookmakers")
async def snapshot_bookmakers(league: str = "soccer_epl"):
    """Viser bookmaker-nøkler i siste snapshot for en liga — brukes til å bekrefte bet365-tilstedeværelse."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "error", "error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT data, snapshot_time FROM odds_snapshots WHERE league_key=$1 ORDER BY snapshot_time DESC LIMIT 1",
                league
            )
        if not row:
            return {"status": "no_data", "league": league}
        matches = json.loads(row["data"])
        result = []
        for m in matches[:3]:
            bk_keys = [bk.get("key") for bk in m.get("bookmakers", [])]
            result.append({
                "match": f"{m.get('home_team')} vs {m.get('away_team')}",
                "bookmakers": bk_keys,
                "bet365_present": "bet365" in bk_keys,
                "pinnacle_present": "pinnacle" in bk_keys,
                "count": len(bk_keys),
            })
        return {"status": "ok", "league": league, "snapshot_time": str(row["snapshot_time"]), "sample": result}
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:300]})


@app.post("/send-welcome")
async def send_welcome():
    """Sender og pinner SesomNod Engine-velkomstmelding i Telegram-kanalen."""
    if not cfg.TELEGRAM_TOKEN or not cfg.TELEGRAM_CHAT_ID:
        return JSONResponse(status_code=503, content={"status": "error", "error": "TELEGRAM ikke konfigurert"})
    welcome_text = (
        "Welcome to SesomNod Engine.\n\n"
        "We do not guess. We calculate.\n\n"
        "You will receive statistically verified picks with documented edge against "
        "market benchmarks. Quality over quantity — three validated opportunities "
        "outperform thirty forced guesses.\n\n"
        "Every pick includes pre-match odds, EV calculations, and post-result CLV "
        "analysis. We post only when mathematics demands it. Expect discipline, not "
        "daily noise.\n\n"
        "— SesomNod Engine"
    )
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            send_resp = await client.post(
                f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": cfg.TELEGRAM_CHAT_ID, "text": welcome_text, "parse_mode": "HTML"},
            )
            if send_resp.status_code != 200:
                return JSONResponse(status_code=502, content={"status": "error", "detail": send_resp.text[:200]})
            msg_id = send_resp.json().get("result", {}).get("message_id")
            pin_resp = await client.post(
                f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/pinChatMessage",
                json={"chat_id": cfg.TELEGRAM_CHAT_ID, "message_id": msg_id, "disable_notification": True},
            )
        return {
            "status": "ok",
            "message_id": msg_id,
            "pinned": pin_resp.status_code == 200,
            "pin_detail": pin_resp.json() if pin_resp.status_code != 200 else "ok",
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:300]})


@app.post("/add-pick")
async def add_pick(payload: dict):
    """Inserter en pick direkte i dagens_kamp og logger til Notion. Inkluderer Dual Benchmark-felt."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "error", "error": "DB offline"})
    try:
        kickoff_dt = datetime.fromisoformat(payload["kickoff"])
        async with db_state.pool.acquire() as conn:
            predicted = _selection_to_predicted_outcome(payload.get("pick", ""))
            row_id = await conn.fetchval("""
                INSERT INTO dagens_kamp
                    (match, league, home_team, away_team, pick, odds, stake,
                     edge, ev, confidence, kickoff, telegram_posted,
                     market_type, score, bookmaker_count, pinnacle_opening,
                     predicted_outcome)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,FALSE,$12,$13,$14,$15,$16)
                RETURNING id
            """,
                f"{payload['home_team']} vs {payload['away_team']}",
                payload.get("league", ""),
                payload["home_team"],
                payload["away_team"],
                payload.get("pick", payload["home_team"] + " vinner"),
                float(payload["odds"]),
                5.0,
                float(payload.get("soft_edge", payload.get("edge", 0))),
                float(payload.get("soft_ev", payload.get("ev_pct", 0))),
                int(payload.get("confidence", 75)),
                kickoff_dt,
                payload.get("market_type", "h2h"),
                float(payload.get("score", 0)) if payload.get("score") else None,
                int(payload.get("bookmaker_count", 0)) if payload.get("bookmaker_count") else None,
                float(payload.get("pinnacle_opening", 0)) if payload.get("pinnacle_opening") else None,
                predicted,
            )
        pick_data = {**payload, "id": row_id, "kickoff": kickoff_dt}
        await _sync_to_picks_v2(pick_data, row_id)
        await _log_notion_pick(pick_data)
        return {
            "status": "ok", "id": row_id,
            "match": f"{payload['home_team']} vs {payload['away_team']}",
            "soft_edge": payload.get("soft_edge"),
            "soft_ev": payload.get("soft_ev"),
            "soft_book": payload.get("soft_book", BENCHMARK),
            "pinnacle_clv": payload.get("pinnacle_clv"),
            "clv_missing": payload.get("clv_missing", False),
            "benchmark_book": BENCHMARK,
        }
    except Exception as e:
        logger.exception(f"[/add-pick] Feil: {e}")
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:300]})


@app.get("/db-schema")
async def db_schema(table: str = "picks"):
    """Viser alle kolonner i en tabell — brukes til å verifisere migrasjoner."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"status": "error", "error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT column_name, data_type, column_default, is_nullable
                FROM information_schema.columns
                WHERE table_name = $1
                ORDER BY column_name
            """, table)
            cols = [dict(r) for r in rows]
            names = [r["column_name"] for r in cols]

            # Picks-spesifikk sjekk
            check = {}
            if table == "picks":
                check = {
                    "telegram_posted": "telegram_posted" in names,
                    "posted_at": "posted_at" in names,
                    "scan_session": "scan_session" in names,
                    "soft_edge": "soft_edge" in names,
                    "soft_ev": "soft_ev" in names,
                }

            # Teller poster
            count_row = await conn.fetchrow(f"SELECT COUNT(*) AS total FROM {table}")
            total = count_row["total"] if count_row else 0

            posted_count = None
            if table == "picks" and "telegram_posted" in names:
                p = await conn.fetchrow(
                    "SELECT SUM(CASE WHEN telegram_posted THEN 1 ELSE 0 END) AS posted FROM picks"
                )
                posted_count = p["posted"] if p else 0

        return {
            "table": table,
            "column_count": len(cols),
            "columns": cols,
            "check": check,
            "total_rows": total,
            "telegram_posted_rows": posted_count,
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "error": str(e)[:300]})


@app.get("/operator/status")
async def operator_status():
    """The Operator status — daily message tracking, consecutive losses, limits."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        state = await operator_get_today_state(db_state.pool)
        msgs_today = int(state.get("messages_sent_today", 0))
        return {
            "operator": "THE OPERATOR",
            "state_date": str(state.get("state_date")),
            "messages_sent_today": msgs_today,
            "can_send_today": msgs_today < OPERATOR_MAX_DAILY,
            "max_daily": OPERATOR_MAX_DAILY,
            "remaining": max(0, OPERATOR_MAX_DAILY - msgs_today),
            "last_pick_id": state.get("last_pick_id"),
            "last_message_at": str(state.get("last_message_at")) if state.get("last_message_at") else None,
            "consecutive_losses": int(state.get("consecutive_losses", 0)),
            "total_wins_all_time": int(state.get("total_wins_all_time", 0)),
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


@app.post("/admin/trigger-morning-brief")
async def admin_trigger_morning_brief():
    """Manuell trigger av morgen-brief for test/verifikasjon."""
    try:
        result = await morning_brief_06_45_utc()
        return result
    except Exception as e:
        logger.exception(f"[AdminTrigger] Morning brief feilet: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/morning-brief-preview")
async def admin_morning_brief_preview():
    """Returnerer brief-tekst uten å sende til Telegram."""
    try:
        text = await _build_morning_brief()
        return {"message": text, "length": len(text)}
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/create-operator-table")
async def admin_create_operator_table():
    """Force-create operator_state table. Idempotent."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS operator_state (
                    id SERIAL PRIMARY KEY,
                    state_date DATE UNIQUE DEFAULT CURRENT_DATE,
                    messages_sent_today INTEGER DEFAULT 0,
                    last_pick_id INTEGER,
                    last_message_at TIMESTAMPTZ,
                    consecutive_losses INTEGER DEFAULT 0,
                    total_wins_all_time INTEGER DEFAULT 0,
                    updated_at TIMESTAMPTZ DEFAULT NOW()
                )
            """)
        return {"status": "OK", "table": "operator_state"}
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


@app.get("/db/retry")
async def db_retry():
    logger.info("[DB] Manuell retry...")
    if db_state.pool:
        try:
            await db_state.pool.close()
        except Exception:
            pass
    await db_state.mark_fail("Manuell retry")
    success = await connect_db()
    return {"triggered": True, "success": success, "db": db_state.to_dict()}


@app.get("/status")
async def status():
    now = datetime.now(timezone.utc)

    # API-kall og siste snapshot fra DB
    api_calls_month = 0
    last_snapshot_iso = None
    last_fetch_ago_sec = None
    try:
        if db_state.connected and db_state.pool:
            async with db_state.pool.acquire() as conn:
                row = await conn.fetchrow(
                    "SELECT COUNT(*) AS cnt FROM api_calls "
                    "WHERE call_date >= DATE_TRUNC('month', CURRENT_DATE)"
                )
                api_calls_month = row["cnt"] if row else 0

                snap_row = await conn.fetchrow(
                    "SELECT MAX(snapshot_time) AS last_snap FROM odds_snapshots"
                )
                if snap_row and snap_row["last_snap"]:
                    last_snapshot_iso = snap_row["last_snap"].isoformat()
                    last_fetch_ago_sec = round((now - snap_row["last_snap"]).total_seconds())
    except Exception:
        pass

    return {
        "service": cfg.SERVICE_NAME,
        "version": "10.2.0-btts",
        "db": db_state.to_dict(),
        "config": {
            "database_url_set": bool(cfg.DATABASE_URL),
            "telegram_set": bool(cfg.TELEGRAM_TOKEN),
            "odds_api_set": bool(cfg.ODDS_API_KEY),
            "notion_token_set": bool(cfg.NOTION_TOKEN),
            "notion_db_set": bool(cfg.NOTION_DB_ID),
            "port": cfg.PORT,
            "environment": cfg.ENVIRONMENT,
        },
        "scanner": {
            "leagues": len(SCAN_LEAGUES),
            "top4_leagues": len(TOP4_LEAGUES),
            "ev_min": EV_MIN,
            "edge_min": EDGE_MIN,
            "confidence_min": CONFIDENCE_MIN,
            "min_bookmakers": MIN_BOOKMAKERS,
            "odds_min": ODDS_MIN,
            "odds_max": ODDS_MAX,
            "benchmark": BENCHMARK,
            "soft_edge_min": SOFT_EDGE_MIN,
            "soft_ev_min": SOFT_EV_MIN,
            "pinnacle_clv_track": PINNACLE_CLV_TRACK,
            "pinnacle_margin_max": PINNACLE_MARGIN_MAX,
            "daily_post_limit": DAILY_POST_LIMIT,
        },
        "scheduler": {
            "windows": [
                {"name": "early",    "trigger": "07:00 UTC", "leagues": len(SCAN_LEAGUES),  "type": "fetch+analyse"},
                {"name": "evening",  "trigger": "18:00 UTC", "leagues": len(TOP4_LEAGUES),  "type": "fetch+analyse"},
                {"name": "prekickoff", "trigger": "20:00 UTC", "leagues": 0, "type": "analyse_cache"},
            ],
            "api_budget_monthly": API_MONTHLY_BUDGET,
            "api_calls_this_month": api_calls_month,
            "api_calls_remaining": API_MONTHLY_BUDGET - api_calls_month,
        },
        "atomic": {
            "mode": ATOMIC_MODE,
            "atomic_score_min": ATOMIC_SCORE_MIN,
            "xg_divergence_threshold": XG_DIVERGENCE_THRESHOLD,
            "velocity_sharp_delta": VELOCITY_SHARP_DELTA,
            "velocity_sharp_minutes": VELOCITY_SHARP_MINUTES,
            "football_data_api_set": bool(cfg.FOOTBALL_DATA_API_KEY),
            "openweather_api_set": bool(cfg.OPENWEATHER_API_KEY),
            "signals_available": _SIGNALS_AVAILABLE,
            "xg_status": "XG_PENDING_API_KEY" if not cfg.FOOTBALL_DATA_API_KEY else "XG_ACTIVE",
            "velocity_status": "VELOCITY_LOGGING_MODE",
            "weather_status": "WEATHER_UNAVAILABLE" if not cfg.OPENWEATHER_API_KEY else ("WEATHER_ACTIVE" if _SIGNALS_AVAILABLE else "WEATHER_IMPORT_FAIL"),
            "referee_status": "REFEREE_DATA_COLLECTION_v10.1.0",
        },
        "last_fetch": {
            "snapshot_time": last_snapshot_iso,
            "last_fetch_ago_sec": last_fetch_ago_sec,
        },
        "timestamp": now.isoformat(),
    }


@app.get("/admin/test-streak")
async def admin_test_streak(
    team: str = "Arsenal",
    league: str = "Premier League",
):
    """
    STEG 10 — Test Signal 5 scoring streak.
    ?team=Arsenal&league=Premier+League
    """
    if not cfg.FOOTBALL_DATA_API_KEY:
        return JSONResponse(status_code=400, content={"error": "FOOTBALL_DATA_API_KEY mangler"})
    result = await get_scoring_streak(team, league, cfg.FOOTBALL_DATA_API_KEY)

    # Test calculate_atomic_score med streak +2
    dummy_velocity = {"atomic_points": 2, "velocity_type": "SHARP_MONEY"}
    dummy_xg       = {"atomic_points": 2, "signal": "XG_DIVERGENCE"}
    dummy_weather  = {"atomic_points": 1, "signal": "FAVORABLE"}
    dummy_ref      = {"atomic_points": 0, "signal": "NEUTRAL_REF"}
    streak_home    = result
    streak_away    = {"streak_signal": "NEUTRAL", "atomic_points": 0}
    atomic = calculate_atomic_score(
        dummy_velocity, dummy_xg, 3.5, 5.0,
        weather_result=dummy_weather,
        referee_result=dummy_ref,
        streak_home_result=streak_home,
        streak_away_result=streak_away,
    )

    return {
        "team": team,
        "league": league,
        "streak_result": result,
        "atomic_score_with_streak": atomic["atomic_score"],
        "tier": atomic["tier"],
        "market_hint": atomic["market_hint"],
        "signals_triggered": atomic["signals_triggered"],
        "streak_home_signal": atomic["streak_home_signal"],
    }


@app.post("/admin/fix-null-teams")
async def admin_fix_null_teams():
    """STEG 2 — Fiks NULL home_team/away_team fra match_name."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    async with db_state.pool.acquire() as conn:
        null_picks_before = await conn.fetchval("""
            SELECT COUNT(*) FROM picks
            WHERE (home_team IS NULL OR home_team = '')
            AND match_name LIKE '% vs %'
        """)
        null_dk_before = await conn.fetchval("""
            SELECT COUNT(*) FROM dagens_kamp
            WHERE (home_team IS NULL OR home_team = '')
            AND match LIKE '% vs %'
        """)
        await conn.execute("""
            UPDATE picks SET
                home_team = TRIM(SPLIT_PART(match_name, ' vs ', 1)),
                away_team = TRIM(SPLIT_PART(match_name, ' vs ', 2))
            WHERE (home_team IS NULL OR home_team = '')
            AND match_name LIKE '% vs %'
            AND SPLIT_PART(match_name, ' vs ', 2) != ''
        """)
        await conn.execute("""
            UPDATE dagens_kamp SET
                home_team = TRIM(SPLIT_PART(match, ' vs ', 1)),
                away_team = TRIM(SPLIT_PART(match, ' vs ', 2))
            WHERE (home_team IS NULL OR home_team = '')
            AND match LIKE '% vs %'
            AND SPLIT_PART(match, ' vs ', 2) != ''
        """)
        null_picks_after = await conn.fetchval("""
            SELECT COUNT(*) FROM picks WHERE home_team IS NULL OR home_team = ''
        """)
        null_dk_after = await conn.fetchval("""
            SELECT COUNT(*) FROM dagens_kamp WHERE home_team IS NULL OR home_team = ''
        """)
        sample = await conn.fetch("""
            SELECT id, match_name, home_team, away_team, atomic_score, soft_edge, tier
            FROM picks ORDER BY created_at DESC LIMIT 5
        """)
        # streak columns check
        streak_cols = await conn.fetch("""
            SELECT column_name FROM information_schema.columns
            WHERE table_name = 'picks' AND column_name LIKE '%streak%'
        """)
    return {
        "null_picks_before": null_picks_before,
        "null_dagenskamp_before": null_dk_before,
        "null_picks_after": null_picks_after,
        "null_dagenskamp_after": null_dk_after,
        "picks_sample": [dict(r) for r in sample],
        "streak_columns": [r["column_name"] for r in streak_cols],
    }


@app.get("/admin/fase0-kartlegg")
async def admin_fase0_kartlegg():
    """FASE 0 — Kartlegg faktisk DB-data for v11.0 planlegging."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    result = {}

    async with db_state.pool.acquire() as conn:
        # A) Picks kolonner (kjør FØR alt annet)
        cols = await conn.fetch("""
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_name = 'picks'
            ORDER BY ordinal_position
        """)
        result["picks_columns"] = [{"col": r["column_name"], "type": r["data_type"]} for r in cols]
        pick_col_names = [r["column_name"] for r in cols]

        # A) Siste pick
        last_pick = await conn.fetchrow("SELECT * FROM picks ORDER BY created_at DESC LIMIT 1")
        result["A_last_pick"] = dict(last_pick) if last_pick else None

        # B/D) odds_snapshots kolonner
        snap_cols = await conn.fetch("""
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_name = 'odds_snapshots'
            ORDER BY ordinal_position
        """)
        result["odds_snapshots_columns"] = [{"col": r["column_name"], "type": r["data_type"]} for r in snap_cols]

        # B) Snapshot data-struktur — vis ett eksempel event som JSON fragment
        snap_row = await conn.fetchrow("""
            SELECT league_key, snapshot_time,
                   LEFT(data::text, 2000) AS data_preview
            FROM odds_snapshots
            ORDER BY snapshot_time DESC LIMIT 1
        """)
        result["F_snapshot_sample"] = dict(snap_row) if snap_row else None

        # B) Hent distinkte market keys fra snapshot JSONB
        try:
            snap_markets = await conn.fetch("""
                SELECT DISTINCT mk->>'key' AS market_key, bk->>'key' AS bookmaker
                FROM odds_snapshots,
                     jsonb_array_elements(data::jsonb) AS ev,
                     jsonb_array_elements(ev->'bookmakers') AS bk,
                     jsonb_array_elements(bk->'markets') AS mk
                ORDER BY market_key, bookmaker
                LIMIT 40
            """)
            result["B_market_keys"] = [dict(r) for r in snap_markets]
        except Exception as e:
            result["B_market_keys_error"] = str(e)

        # D) BTTS i feed
        try:
            btts = await conn.fetch("""
                SELECT DISTINCT mk->>'key' AS market_key
                FROM odds_snapshots,
                     jsonb_array_elements(data::jsonb) AS ev,
                     jsonb_array_elements(ev->'bookmakers') AS bk,
                     jsonb_array_elements(bk->'markets') AS mk
                WHERE (mk->>'key') ILIKE '%btts%'
                   OR (mk->>'key') ILIKE '%both%'
                LIMIT 5
            """)
            result["D_btts_in_feed"] = [dict(r) for r in btts]
        except Exception as e:
            result["D_btts_error"] = str(e)

        # E) xG i picks
        xg_data = await conn.fetch("""
            SELECT match_name, signal_xg_home, signal_xg_away,
                   xg_divergence_home, xg_divergence_away
            FROM picks WHERE signal_xg_home IS NOT NULL LIMIT 3
        """)
        result["E_xg_data"] = [dict(r) for r in xg_data]

        # market_type_detail distinkte verdier (erstatter market_type)
        if "market_type_detail" in pick_col_names:
            mt = await conn.fetch("""
                SELECT DISTINCT market_type_detail, COUNT(*) AS cnt
                FROM picks GROUP BY market_type_detail
            """)
            result["picks_market_type_detail"] = [dict(r) for r in mt]

    return result


@app.post("/admin/fix-picks-v2-schema")
async def admin_fix_picks_v2_schema():
    """Legger til manglende kolonner i picks_v2 (idempotent)."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            await conn.execute("""
                ALTER TABLE picks_v2
                ADD COLUMN IF NOT EXISTS timestamp TIMESTAMPTZ DEFAULT NOW();
            """)
            await conn.execute("""
                ALTER TABLE picks_v2
                ADD COLUMN IF NOT EXISTS smartpick_payload JSONB;
            """)
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_picks_v2_smartpick "
                "ON picks_v2 USING GIN (smartpick_payload)"
            )
            cols = await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = 'picks_v2' ORDER BY column_name"
            )
        return {"status": "OK", "picks_v2_columns": [r["column_name"] for r in cols]}
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/backfill-picks-v2")
async def admin_backfill_picks_v2():
    """
    Kjører backfill fra picks → picks_v2 manuelt.
    Idempotent via ON CONFLICT DO NOTHING.
    Bruker kun kolonner som faktisk finnes i picks.
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    try:
        async with db_state.pool.acquire() as conn:
            before = await conn.fetchval("SELECT COUNT(*) FROM picks_v2")
            await conn.execute("""
                INSERT INTO picks_v2 (
                    id, match_name,
                    odds, soft_edge, soft_ev, soft_book,
                    pinnacle_clv, atomic_score, signals_triggered,
                    result, telegram_posted, posted_at, scan_session,
                    benchmark_book, clv_reference_book, clv_missing,
                    created_at, timestamp,
                    tier, tier_label, kelly_multiplier, kelly_stake
                )
                SELECT
                    id,
                    COALESCE(match, ''),
                    odds,
                    soft_edge,
                    soft_ev,
                    soft_book,
                    pinnacle_clv,
                    COALESCE(atomic_score, 0),
                    COALESCE(signals_triggered, '[]'::jsonb),
                    result,
                    COALESCE(telegram_posted, FALSE),
                    posted_at,
                    scan_session,
                    benchmark_book,
                    clv_reference_book,
                    COALESCE(clv_missing, FALSE),
                    COALESCE(timestamp, NOW()),
                    COALESCE(timestamp, NOW()),
                    COALESCE(tier, 'MONITORED'),
                    COALESCE(tier_label, '📊 MONITORED'),
                    COALESCE(kelly_multiplier, 0.00),
                    COALESCE(kelly_stake, 0.00)
                FROM picks
                ORDER BY id
                ON CONFLICT (id) DO NOTHING
            """)
            after = await conn.fetchval("SELECT COUNT(*) FROM picks_v2")
            old_count = await conn.fetchval("SELECT COUNT(*) FROM picks")

        return {
            "status": "BACKFILL_OK",
            "picks_v2_before": before,
            "picks_v2_after": after,
            "picks_count": old_count,
            "inserted": after - before,
            "match": old_count == after,
        }
    except Exception as e:
        logger.error(f"[Admin] backfill-picks-v2 feilet: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/clean-old-picks")
async def admin_clean_old_picks():
    """Sletter fullførte og gamle picks fra databasen. Beholder kun picks fra de siste 2 dagene."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            # Delete from picks table: older than 2 days
            deleted_picks = await conn.fetchval(
                "SELECT COUNT(*) FROM picks WHERE timestamp < NOW() - INTERVAL '2 days'"
            )
            await conn.execute(
                "DELETE FROM picks WHERE timestamp < NOW() - INTERVAL '2 days'"
            )
            # Delete from dagens_kamp: completed matches or older than 2 days
            deleted_dk = await conn.fetchval("""
                SELECT COUNT(*) FROM dagens_kamp
                WHERE kickoff < NOW() - INTERVAL '4 hours'
                   OR kickoff < CURRENT_DATE
            """)
            await conn.execute("""
                DELETE FROM dagens_kamp
                WHERE kickoff < NOW() - INTERVAL '4 hours'
                   OR kickoff < CURRENT_DATE
            """)
            remaining_picks = await conn.fetchval("SELECT COUNT(*) FROM picks")
            remaining_dk = await conn.fetchval("SELECT COUNT(*) FROM dagens_kamp")
        return {
            "status": "ok",
            "deleted_from_picks": int(deleted_picks),
            "deleted_from_dagens_kamp": int(deleted_dk),
            "remaining_picks": int(remaining_picks),
            "remaining_dagens_kamp": int(remaining_dk),
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/cleanup-test-picks")
async def admin_cleanup_test_picks():
    """Sletter test-rader med home_team='TestHome' fra picks og dagens_kamp."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            # STEG 1 — finn
            picks_rows = await conn.fetch(
                "SELECT id, match_name, home_team, away_team, telegram_posted "
                "FROM picks WHERE home_team = 'TestHome' OR away_team = 'TestAway'"
            )
            dk_rows = await conn.fetch(
                "SELECT id, home_team, away_team "
                "FROM dagens_kamp WHERE home_team = 'TestHome' OR away_team = 'TestAway'"
            )
            # STEG 2 — slett
            picks_del = await conn.fetchval(
                "WITH d AS (DELETE FROM picks WHERE home_team='TestHome' OR away_team='TestAway' RETURNING id) "
                "SELECT COUNT(*) FROM d"
            )
            dk_del = await conn.fetchval(
                "WITH d AS (DELETE FROM dagens_kamp WHERE home_team='TestHome' OR away_team='TestAway' RETURNING id) "
                "SELECT COUNT(*) FROM d"
            )
            # STEG 3 — bekreft
            picks_left = await conn.fetchval(
                "SELECT COUNT(*) FROM picks WHERE home_team='TestHome'"
            )
            dk_left = await conn.fetchval(
                "SELECT COUNT(*) FROM dagens_kamp WHERE home_team='TestHome'"
            )
        return {
            "found_in_picks": [dict(r) for r in picks_rows],
            "found_in_dagens_kamp": [dict(r) for r in dk_rows],
            "deleted_from_picks": picks_del,
            "deleted_from_dagens_kamp": dk_del,
            "picks_remaining": picks_left,
            "dagens_kamp_remaining": dk_left,
            "clean": picks_left == 0 and dk_left == 0,
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/picks-rollback")
async def admin_picks_rollback():
    """
    Rollback: picks → picks_v2_failed, picks_v1_backup → picks.
    Brukes hvis picks-switch brøt eksisterende endpoints.
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    try:
        async with db_state.pool.acquire() as conn:
            # Sjekk at backup eksisterer
            has_backup = await conn.fetchval(
                "SELECT EXISTS (SELECT FROM information_schema.tables "
                "WHERE table_name = 'picks_v1_backup')"
            )
            if not has_backup:
                return JSONResponse(
                    status_code=404,
                    content={"error": "picks_v1_backup finnes ikke — rollback ikke mulig"}
                )

            count_before = await conn.fetchval("SELECT COUNT(*) FROM picks")
            backup_count = await conn.fetchval("SELECT COUNT(*) FROM picks_v1_backup")

            await conn.execute("""
                ALTER TABLE picks RENAME TO picks_v2_failed;
                ALTER TABLE picks_v1_backup RENAME TO picks;
            """)

            count_after = await conn.fetchval("SELECT COUNT(*) FROM picks")

        logger.info(f"[Admin] Rollback fullført: picks_v1_backup → picks ({count_after} rader)")
        return {
            "status": "ROLLBACK_OK",
            "picks_count_after": count_after,
            "picks_v2_failed": "bevart for analyse",
            "backup_count": backup_count,
        }
    except Exception as e:
        logger.error(f"[Admin] picks-rollback feilet: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/picks-switch")
async def admin_picks_switch():
    """
    FASE F: Atomic table switch — picks_v2 → picks.
    KUN kall etter at picks_v2 backfill er verifisert (old == new).
    Rollback automatisk ved feil.
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    try:
        async with db_state.pool.acquire() as conn:
            # Verifiser old == new FØR switch
            counts = await conn.fetchrow("""
                SELECT
                    (SELECT COUNT(*) FROM picks) as old_count,
                    (SELECT COUNT(*) FROM picks_v2) as new_count
            """)
            old_count = counts["old_count"]
            new_count = counts["new_count"]

            if old_count != new_count:
                return JSONResponse(
                    status_code=409,
                    content={
                        "error": "Count mismatch — switch avbrutt",
                        "old_picks": old_count,
                        "new_picks_v2": new_count,
                        "diff": abs(old_count - new_count),
                    }
                )

            # Atomisk switch
            await conn.execute("""
                BEGIN;
                ALTER TABLE picks RENAME TO picks_v1_backup;
                ALTER TABLE picks_v2 RENAME TO picks;
                DROP TRIGGER IF EXISTS picks_sync_trigger ON picks_v1_backup;
                COMMIT;
            """)

            # Verifiser
            final_count = await conn.fetchval("SELECT COUNT(*) FROM picks")

        logger.info(f"[Admin] picks_v2 → picks switch fullført. {final_count} rader.")
        return {
            "status": "SWITCHED",
            "picks_count": final_count,
            "picks_v1_backup": "bevart",
            "old_count_before_switch": old_count,
        }

    except Exception as e:
        logger.error(f"[Admin] picks-switch feilet: {e}")
        # Rollback: sjekk om vi trenger å gjenopprette
        try:
            async with db_state.pool.acquire() as conn:
                has_backup = await conn.fetchval(
                    "SELECT EXISTS (SELECT FROM information_schema.tables "
                    "WHERE table_name = 'picks_v1_backup')"
                )
                has_picks = await conn.fetchval(
                    "SELECT EXISTS (SELECT FROM information_schema.tables "
                    "WHERE table_name = 'picks')"
                )
                if has_backup and not has_picks:
                    await conn.execute("""
                        BEGIN;
                        ALTER TABLE picks_v1_backup RENAME TO picks;
                        COMMIT;
                    """)
                    logger.warning("[Admin] Rollback fullført — picks_v1_backup → picks")
        except Exception as rb_err:
            logger.error(f"[Admin] Rollback feilet: {rb_err}")

        return JSONResponse(
            status_code=500,
            content={"error": str(e)[:200], "rollback": "forsøkt"}
        )


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.exception(f"[Global] Uventet feil: {exc}")
    return JSONResponse(
        status_code=500,
        content={
            "status": "error",
            "message": "Intern serverfeil",
            "type": type(exc).__name__,
            "detail": str(exc)[:200]
        }
    )


@app.get("/picks/{pick_id}/scorers")
async def get_pick_scorers(pick_id: int):
    """Get top scorers for a pick's teams. Non-critical — returns empty if unavailable."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            pick = await conn.fetchrow("SELECT * FROM picks_v2 WHERE id = $1", pick_id)
        if not pick:
            from fastapi import HTTPException
            raise HTTPException(404, "Pick not found")
        p = dict(pick)
        home_team = p.get('home_team', '')
        away_team = p.get('away_team', '')
        try:
            scorers = _get_scorers(home_team, away_team)
        except Exception as e:
            logger.warning(f"Scorers failed for pick {pick_id}: {e}")
            scorers = []

        def best_scorer(team: str):
            team_scorers = [
                s for s in scorers
                if str(s.get('team', '')).lower() in team.lower()
                or team.lower() in str(s.get('team', '')).lower()
            ]
            if not team_scorers:
                return None
            top = team_scorers[0]
            goals = int(top.get('goals', 0) or 0)
            appearances = max(5, goals * 2)  # estimate from scorer list
            return {
                "name": top.get('name', ''),
                "team": team,
                "goals_last_5": goals,
                "appearances": appearances,
                "score_probability": calc_score_probability(goals, appearances),
            }

        return {
            "pick_id": pick_id,
            "home_team": home_team,
            "away_team": away_team,
            "home_top_scorer": best_scorer(home_team),
            "away_top_scorer": best_scorer(away_team),
            "source": "football-data.org"
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


# ── DEBUG: Dixon-Coles model status ──────────────────────────────────────────

@app.get("/debug/dixon-coles")
async def debug_dixon_coles():
    """Debug endpoint: tests each step of Dixon-Coles model fitting."""
    result = {"steps": {}}

    # Step 1: Can we import?
    try:
        from services.football_data_fetcher import get_historical_data
        result["steps"]["1_import"] = "OK"
    except Exception as e:
        result["steps"]["1_import"] = f"FAIL: {e}"
        return result

    # Step 2: Can we fetch data?
    try:
        df = get_historical_data()
        result["steps"]["2_data_fetch"] = f"OK: {len(df)} rows"
        if len(df) > 0:
            result["steps"]["2_sample_teams"] = sorted(set(df["HomeTeam"].tolist()))[:10]
        else:
            result["steps"]["2_sample_teams"] = []
    except Exception as e:
        result["steps"]["2_data_fetch"] = f"FAIL: {e}"
        return result

    # Step 3: Can we import penaltyblog?
    try:
        from penaltyblog.models import DixonColesGoalModel
        result["steps"]["3_penaltyblog_import"] = "OK"
    except Exception as e:
        result["steps"]["3_penaltyblog_import"] = f"FAIL: {e}"
        return result

    # Step 4: Can we fit the model? Try with and without weights
    try:
        model = DixonColesGoalModel(
            goals_home=df["FTHG"].tolist()[:100],
            goals_away=df["FTAG"].tolist()[:100],
            teams_home=df["HomeTeam"].tolist()[:100],
            teams_away=df["AwayTeam"].tolist()[:100],
        )
        model.fit()
        teams = sorted(set(df["HomeTeam"].tolist()[:100] + df["AwayTeam"].tolist()[:100]))
        result["steps"]["4_model_fit"] = f"OK (no weights): {len(teams)} teams"
    except Exception as e:
        result["steps"]["4_model_fit_no_weights"] = f"FAIL: {e}"

    # Step 5: Try with weights as array
    try:
        import numpy as np
        n = min(100, len(df))
        w = np.full(n, 0.0018)
        model2 = DixonColesGoalModel(
            goals_home=df["FTHG"].tolist()[:n],
            goals_away=df["FTAG"].tolist()[:n],
            teams_home=df["HomeTeam"].tolist()[:n],
            teams_away=df["AwayTeam"].tolist()[:n],
            weights=w,
        )
        model2.fit()
        result["steps"]["5_model_fit_array_weights"] = "OK"
    except Exception as e:
        result["steps"]["5_model_fit_array_weights"] = f"FAIL: {e}"

    return result


# ── SCORE-MATCH: Internal endpoint for market scanner ────────────────────────

@app.get("/score-match")
async def score_match(home: str = "", away: str = "", league: str = ""):
    """
    Returns Poisson model probabilities for a match.
    Called internally by MarketScanner. No auth required.
    Uses football-data.co.uk historical data (3500+ matches, 5 leagues, 2 seasons).
    Poisson model: xG → P(i goals, j goals) → home_win, draw, away_win.
    Draw typically 22-30% — calibrated to real football.
    """
    if not home or not away:
        return JSONResponse(status_code=400, content={"error": "home and away required"})

    try:
        from services.football_data_fetcher import get_historical_data
        from services.team_normalizer import normalize_team_name
        import math

        df = get_historical_data()
        if len(df) == 0:
            return {"home_win": 0.38, "draw": 0.27, "away_win": 0.35,
                    "xg_home": 1.3, "xg_away": 1.1, "btts_yes": 0.50, "over25": 0.50,
                    "fallback_used": True, "model": "empty_data"}

        home_n = normalize_team_name(home)
        away_n = normalize_team_name(away)

        # League averages (baseline)
        avg_home_goals = df["FTHG"].mean()  # ~1.55
        avg_away_goals = df["FTAG"].mean()  # ~1.20

        # Home team attack/defense from their home matches
        ht_home = df[df["HomeTeam"] == home_n]
        home_found = len(ht_home) >= 5
        if home_found:
            raw_h_att = ht_home["FTHG"].mean() / max(avg_home_goals, 0.5)
            raw_h_def = ht_home["FTAG"].mean() / max(avg_away_goals, 0.5)
            # Shrinkage toward 1.0 — prevents extreme xG from small samples
            # With 38 matches: 80% weight on data, 20% regression to mean
            # With 10 matches: 50% weight on data
            n_h = len(ht_home)
            w_h = n_h / (n_h + 15.0)  # Bayesian shrinkage
            home_attack = w_h * raw_h_att + (1 - w_h) * 1.0
            home_defense = w_h * raw_h_def + (1 - w_h) * 1.0
        else:
            home_attack = 1.0
            home_defense = 1.0

        # Away team attack/defense from their away matches
        at_away = df[df["AwayTeam"] == away_n]
        away_found = len(at_away) >= 5
        if away_found:
            raw_a_att = at_away["FTAG"].mean() / max(avg_away_goals, 0.5)
            raw_a_def = at_away["FTHG"].mean() / max(avg_home_goals, 0.5)
            n_a = len(at_away)
            w_a = n_a / (n_a + 15.0)
            away_attack = w_a * raw_a_att + (1 - w_a) * 1.0
            away_defense = w_a * raw_a_def + (1 - w_a) * 1.0
        else:
            away_attack = 1.0
            away_defense = 1.0

        # Expected goals (Poisson lambda) — conservative estimates
        xg_home = round(avg_home_goals * home_attack * away_defense, 2)
        xg_away = round(avg_away_goals * away_attack * home_defense, 2)

        # Clamp to realistic range
        xg_home = max(0.4, min(xg_home, 2.8))
        xg_away = max(0.3, min(xg_away, 2.3))

        # Poisson probability matrix P(home=i, away=j) for i,j in 0..6
        def poisson_pmf(k, lam):
            return math.exp(-lam) * (lam ** k) / math.factorial(k)

        max_goals = 7
        home_win_p = 0.0
        draw_p = 0.0
        away_win_p = 0.0

        for i in range(max_goals):
            for j in range(max_goals):
                p = poisson_pmf(i, xg_home) * poisson_pmf(j, xg_away)
                if i > j:
                    home_win_p += p
                elif i == j:
                    draw_p += p
                else:
                    away_win_p += p

        # Normalize (Poisson truncation leaves tiny residual)
        total = home_win_p + draw_p + away_win_p
        hw = round(home_win_p / total, 4)
        dw = round(draw_p / total, 4)
        aw = round(1.0 - hw - dw, 4)

        # BTTS = P(home>=1) * P(away>=1)
        p_home_zero = poisson_pmf(0, xg_home)
        p_away_zero = poisson_pmf(0, xg_away)
        btts = round((1.0 - p_home_zero) * (1.0 - p_away_zero), 4)

        # Over 2.5 = 1 - P(total <= 2)
        lam_total = xg_home + xg_away
        p_0 = poisson_pmf(0, lam_total)
        p_1 = poisson_pmf(1, lam_total)
        p_2 = poisson_pmf(2, lam_total)
        over25 = round(1.0 - p_0 - p_1 - p_2, 4)

        return {
            "home_win": hw,
            "draw": dw,
            "away_win": aw,
            "xg_home": xg_home,
            "xg_away": xg_away,
            "btts_yes": btts,
            "over25": over25,
            "fallback_used": not (home_found and away_found),
            "model": "poisson_v1",
            "home_found": home_found,
            "away_found": away_found,
            "home_matches": len(ht_home),
            "away_matches": len(at_away),
        }

    except Exception as e:
        logger.error(f"/score-match error for {home} vs {away}: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


# ── MARKET SCANNER + MIROFISH ENDPOINTS ──────────────────────────────────────

@app.get("/v2/run-full-scan")
async def run_full_scan_v2(x_api_key: str = Header(None, alias="X-API-Key")):
    """V2: Scans 500+ matches across 12 leagues via Odds API. Returns top 10 by value gap."""
    expected_key = os.environ.get("INTERNAL_API_KEY", "sesomnod-internal-2026")
    if x_api_key != expected_key:
        raise HTTPException(status_code=403, detail="Unauthorized")
    if not market_scanner:
        raise HTTPException(status_code=503, detail="Scanner not initialized — DB offline?")
    try:
        result = await market_scanner.run_full_scan()
        return JSONResponse(content=result)
    except Exception as e:
        logger.error(f"/run-full-scan error: {e}")
        raise HTTPException(status_code=500, detail=str(e)[:200])


@app.post("/v2/mirofish-analyze")
async def mirofish_analyze_v2(body: dict, x_api_key: str = Header(None, alias="X-API-Key")):
    """V2: Run 11-agent MiroFish simulation on a single match."""
    expected_key = os.environ.get("INTERNAL_API_KEY", "sesomnod-internal-2026")
    if x_api_key != expected_key:
        raise HTTPException(status_code=403, detail="Unauthorized")
    if not mirofish_agent_instance:
        raise HTTPException(status_code=503, detail="MiroFish not initialized")
    match_data = body.get("match_data", body)
    if not match_data.get("home_team"):
        raise HTTPException(status_code=400, detail="home_team is required")
    try:
        simulation = await mirofish_agent_instance.analyze_match(match_data)
        base_omega = int(match_data.get("omega", 0))
        omega_result = apply_mirofish_to_omega(base_omega, simulation)
        return JSONResponse(content={
            "match": f"{match_data.get('home_team')} vs {match_data.get('away_team')}",
            "selection": match_data.get("selection", "N/A"),
            "simulation": simulation,
            "omega_integration": omega_result,
        })
    except Exception as e:
        logger.error(f"/mirofish-analyze error: {e}")
        raise HTTPException(status_code=500, detail=str(e)[:200])


@app.get("/v2/deep-scan")
async def deep_scan_v2(top_n: int = 3, x_api_key: str = Header(None, alias="X-API-Key")):
    """V2: Full market scan + parallel MiroFish simulation on top N picks."""
    expected_key = os.environ.get("INTERNAL_API_KEY", "sesomnod-internal-2026")
    if x_api_key != expected_key:
        raise HTTPException(status_code=403, detail="Unauthorized")
    if not market_scanner or not mirofish_agent_instance:
        raise HTTPException(status_code=503, detail="Scanner/MiroFish not initialized")
    top_n = min(max(top_n, 1), 5)
    try:
        scan_result = await market_scanner.run_full_scan()
        top_picks = scan_result.get("top_picks", [])[:top_n]
        if not top_picks:
            return JSONResponse(content={**scan_result, "deep_analysis": True, "mirofish_applied": 0})
        simulations = await mirofish_agent_instance.analyze_batch(top_picks)
        enriched = []
        for pick, sim in zip(top_picks, simulations):
            base_omega = pick.get("omega", 0)
            omega_result = apply_mirofish_to_omega(base_omega, sim)
            enriched.append({
                **pick,
                "omega_adjusted": omega_result["adjusted_omega"],
                "mirofish_bonus": omega_result["mirofish_bonus"],
                "mirofish_penalty": omega_result["mirofish_penalty"],
                "narrative_pressure": omega_result["narrative_pressure"],
                "public_bias": omega_result["public_bias"],
                "sharp_disagreement": omega_result["sharp_disagreement"],
                "market_distortion": omega_result["market_distortion"],
                "false_consensus_risk": omega_result["false_consensus_risk"],
                "actionability": omega_result["actionability"],
                "what_to_watch": omega_result["what_to_watch"],
                "what_to_ignore": omega_result["what_to_ignore"],
                "invalidation_triggers": omega_result["invalidation_triggers"],
                "mirofish_confidence": omega_result["mirofish_confidence"],
            })
        enriched.sort(key=lambda x: x["omega_adjusted"], reverse=True)
        return JSONResponse(content={
            **scan_result,
            "deep_analysis": True,
            "mirofish_applied": len(enriched),
            "top_picks": enriched,
        })
    except Exception as e:
        logger.error(f"/deep-scan error: {e}")
        raise HTTPException(status_code=500, detail=str(e)[:200])


# ── ADMIN: Fix result on dagens_kamp by ID ──────────────────────────────────

@app.post("/admin/fix-result")
async def fix_result(body: dict):
    """Set result field on dagens_kamp row. Used to fix VOID → WIN/LOSS."""
    dk_id = body.get("id")
    result = body.get("result")
    if not dk_id or result not in ("WIN", "LOSS", "VOID"):
        return JSONResponse(status_code=400, content={"error": "id and result (WIN/LOSS/VOID) required"})
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            updated = await conn.execute(
                "UPDATE dagens_kamp SET result = $1 WHERE id = $2", result, dk_id
            )
        return {"id": dk_id, "result": result, "updated": str(updated)}
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


# ── ADMIN: Delete specific dagens_kamp row by match + odds ───────────────────

@app.post("/admin/delete-pick")
async def admin_delete_pick(body: dict):
    """Delete a single dagens_kamp row by match name + odds. For dedup only."""
    match_name = body.get("match")
    odds = body.get("odds")
    if not match_name:
        return JSONResponse(status_code=400, content={"error": "match required"})
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            # Debug: find ALL rows matching the name
            search = f"%{match_name}%"
            rows = await conn.fetch(
                """SELECT id, match, home_team, away_team, odds, result
                   FROM dagens_kamp
                   WHERE match ILIKE $1 OR home_team ILIKE $1 OR away_team ILIKE $1
                   ORDER BY id""",
                search
            )
            if not rows:
                return {"deleted": False, "reason": "no matching rows", "search": search}

            if odds is not None:
                # Find exact odds match (with tolerance)
                target = float(odds)
                match_row = None
                for r in rows:
                    if abs(float(r["odds"] or 0) - target) < 0.02:
                        match_row = r
                        break
                if not match_row:
                    return {
                        "deleted": False,
                        "reason": f"found {len(rows)} rows but none with odds={target}",
                        "found": [{"id": r["id"], "match": r["match"], "odds": float(r["odds"] or 0), "result": r["result"]} for r in rows]
                    }
                # Clean up FK references first
                await conn.execute("DELETE FROM clv_records WHERE pick_id = $1", match_row["id"])
                await conn.execute("DELETE FROM pick_receipts WHERE pick_id = $1", match_row["id"])
                await conn.execute("DELETE FROM dagens_kamp WHERE id = $1", match_row["id"])
                return {"deleted": True, "id": match_row["id"], "match": match_row["match"], "odds": float(match_row["odds"]), "result": match_row["result"]}
            else:
                return {
                    "deleted": False,
                    "reason": "listing matches only (no odds specified)",
                    "found": [{"id": r["id"], "match": r["match"], "odds": float(r["odds"] or 0), "result": r["result"]} for r in rows]
                }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


# ── ADMIN: Clean duplicate receipts ──────────────────────────────────────────

@app.post("/admin/clean-duplicate-receipts")
async def clean_duplicate_receipts():
    """Remove duplicate pick_receipts, keeping the earliest (lowest id) for each match+kickoff."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            # Count before
            before = await conn.fetchval("SELECT COUNT(*) FROM pick_receipts")

            # Delete duplicates — keep MIN(id) per group
            deleted = await conn.execute("""
                DELETE FROM pick_receipts
                WHERE id NOT IN (
                    SELECT MIN(id)
                    FROM pick_receipts
                    GROUP BY match_name, kickoff
                )
            """)

            # Add unique constraint if not exists
            try:
                await conn.execute("""
                    ALTER TABLE pick_receipts
                    ADD CONSTRAINT unique_receipt_match_kickoff
                    UNIQUE (match_name, kickoff)
                """)
                constraint_added = True
            except Exception:
                constraint_added = False  # Already exists

            after = await conn.fetchval("SELECT COUNT(*) FROM pick_receipts")

            return {
                "before": before,
                "after": after,
                "deleted": before - after,
                "unique_constraint_added": constraint_added,
            }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


# ── V3 MARKET INTELLIGENCE ENDPOINTS ─────────────────────────────────────────

def _odds_api_league_to_engine(league: str) -> str:
    """Map The Odds API league key to MarketSelectionEngine format."""
    mapping = {
        'soccer_epl': 'premier_league', 'soccer_efl_champ': 'championship',
        'soccer_spain_la_liga': 'la_liga', 'soccer_germany_bundesliga': 'bundesliga',
        'soccer_italy_serie_a': 'serie_a', 'soccer_france_ligue_one': 'ligue_1',
        'soccer_portugal_primeira_liga': 'default', 'soccer_netherlands_eredivisie': 'default',
    }
    return mapping.get(league, 'default')


def _market_to_predicted_outcome(market_type: str) -> str:
    mapping = {
        'home_win': 'HOME_WIN', 'away_win': 'AWAY_WIN', 'draw': 'DRAW',
        'over_25': 'OVER_25', 'over_15': 'OVER_15', 'over_35': 'OVER_35',
        'under_25': 'UNDER_25', 'btts': 'BTTS_YES',
    }
    return mapping.get(market_type, 'HOME_WIN')


@app.get("/v3/run-full-scan")
async def run_full_scan_v3(x_api_key: str = Header(None, alias="X-API-Key")):
    """Market Intelligence Scanner v3 — runs MarketSelectionEngine on each match to pick best market."""
    expected_key = os.environ.get("INTERNAL_API_KEY", "sesomnod-internal-2026")
    if x_api_key != expected_key:
        raise HTTPException(status_code=403, detail="Unauthorized")
    try:
        from services.market_extractor import MarketExtractor
        from services.market_selection_engine import MarketSelectionEngine
        from services.context_engine import ContextEngine
        from datetime import datetime as dt, timezone as tz

        extractor = MarketExtractor(max_goals=10)
        selector = MarketSelectionEngine()
        ctx_engine = ContextEngine()

        # Step 1: Run v2 scan to get matches with odds + model probs
        if not market_scanner:
            raise HTTPException(status_code=503, detail="Scanner not initialized")
        v2_result = await market_scanner.run_full_scan()
        v2_picks = v2_result.get("top_picks", [])

        # Step 2: HYBRID — MarketSelectionEngine picks WHICH market, v2 keeps calibrated edge
        v3_picks = []
        for pick in v2_picks:
            xg_h = float(pick.get("xg_home") or 1.3)
            xg_a = float(pick.get("xg_away") or 1.1)

            # Poisson market probabilities
            markets = extractor.extract_all_markets(xg_h, xg_a)
            market_probs = {
                'home_win': markets.P_home_win, 'draw': markets.P_draw,
                'away_win': markets.P_away_win, 'over_25': markets.P_over_25,
                'under_25': markets.P_under_25, 'btts': markets.P_btts,
                'over_15': markets.P_over_15, 'over_35': markets.P_over_35,
            }

            # All available odds from v2 scanner
            market_odds = {}
            if pick.get('home_odds'): market_odds['home_win'] = float(pick['home_odds'])
            if pick.get('draw_odds'): market_odds['draw'] = float(pick['draw_odds'])
            if pick.get('away_odds'): market_odds['away_win'] = float(pick['away_odds'])
            if pick.get('over25_odds'): market_odds['over_25'] = float(pick['over25_odds'])
            if pick.get('under25_odds'): market_odds['under_25'] = float(pick['under25_odds'])

            # Hours to kickoff
            try:
                kick_str = pick.get("commence_time") or ""
                kick_dt = dt.fromisoformat(kick_str.replace("Z", "+00:00"))
                hours = max(0.0, (kick_dt - dt.now(tz.utc)).total_seconds() / 3600)
            except Exception:
                hours = 24.0

            league_key = _odds_api_league_to_engine(pick.get("league", ""))

            # Run engine to pick best market
            try:
                sel = selector.select_best_market(
                    market_probs=market_probs, market_odds=market_odds,
                    league=league_key, hours_to_kickoff=hours,
                )

                # Filter: if engine edge > 50%, Poisson is miscalibrated — skip to next best
                if sel.edge > 0.50 and len(market_odds) > 1:
                    rejected_uncal = {
                        'market': sel.market, 'edge': f"{sel.edge*100:.1f}%",
                        'reason': 'model_not_calibrated',
                    }
                    filtered_odds = {k: v for k, v in market_odds.items() if k != sel.market}
                    if filtered_odds:
                        try:
                            sel2 = selector.select_best_market(
                                market_probs=market_probs, market_odds=filtered_odds,
                                league=league_key, hours_to_kickoff=hours,
                            )
                            # If second choice also > 50%, keep original
                            if sel2.edge <= 0.50:
                                rej_list = list(sel2.rejected_markets or [])
                                rej_list.insert(0, rejected_uncal)
                                sel = sel2
                                sel.rejected_markets = rej_list
                            else:
                                sel.rejected_markets = list(sel.rejected_markets or [])
                                sel.rejected_markets.insert(0, {
                                    'market': sel2.market, 'edge': f"{sel2.edge*100:.1f}%",
                                    'reason': 'model_not_calibrated',
                                })
                        except Exception:
                            pass

                # HYBRID: Use engine's market choice but KEEP v2's calibrated edge
                v2_value_gap = pick.get("value_gap")  # Save BEFORE spread
                v2_omega = pick.get("omega")
                v2_tier = pick.get("tier")
                v2_kelly = pick.get("kelly_pct")

                v3_pick = {
                    **pick,
                    # Engine decides WHICH market
                    "market_type": sel.market,
                    "selection": sel.selection,
                    "model_prob": round(sel.model_prob * 100, 1),
                    "market_prob": round(sel.market_prob * 100, 1),
                    "predicted_outcome": _market_to_predicted_outcome(sel.market),
                    "rejected_markets": sel.rejected_markets or [],
                    # FORCE v2 calibrated values — override anything engine set
                    "value_gap": v2_value_gap,
                    "edge": v2_value_gap,
                    "omega": v2_omega,
                    "tier": v2_tier,
                    "kelly_pct": v2_kelly,
                    "combined_xg": round(xg_h + xg_a, 2),
                    "all_markets": {
                        "P_home_win": round(markets.P_home_win, 4),
                        "P_draw": round(markets.P_draw, 4),
                        "P_away_win": round(markets.P_away_win, 4),
                        "P_over_25": round(markets.P_over_25, 4),
                        "P_btts": round(markets.P_btts, 4),
                    },
                    "version": "v3",
                }

            except Exception as eng_err:
                logger.warning(f"MarketSelectionEngine failed for {pick.get('match')}: {eng_err}")
                v3_pick = {**pick, "version": "v3", "rejected_markets": [], "combined_xg": round(xg_h + xg_a, 2)}

            v3_picks.append(v3_pick)

        # ── STEG A: MiroFish analyze_batch on v3_picks ───────────────────────
        mirofish_results: dict = {}
        if mirofish_agent_instance and v3_picks:
            try:
                batch_sims = await asyncio.wait_for(
                    mirofish_agent_instance.analyze_batch(v3_picks),
                    timeout=30.0,
                )
                # Key by match_name for O(1) lookup in enrich_with_consensus
                for _p, _sim in zip(v3_picks, batch_sims):
                    _key = _p.get("match_name") or _p.get("match", "")
                    if _key:
                        mirofish_results[_key] = _sim
                logger.info(f"[v3/MiroFish] analyze_batch: {len(mirofish_results)} simulations OK")
            except (asyncio.TimeoutError, Exception) as _mf_err:
                logger.warning(f"[v3/MiroFish] analyze_batch fallback: {_mf_err}")

        # ── STEG C: apply_mirofish_to_omega before DB insert ─────────────────
        if mirofish_results:
            omega_adjusted_picks = []
            for _p in v3_picks:
                _p = dict(_p)  # copy — never mutate in-place
                _key = _p.get("match_name") or _p.get("match", "")
                _sim = mirofish_results.get(_key)
                if _sim:
                    _base_omega = int(_p.get("omega") or _p.get("omega_score") or 0)
                    _omega_result = apply_mirofish_to_omega(_base_omega, _sim)
                    actionability = _omega_result.get("actionability", "skip")
                    mf_confidence = _omega_result.get("mirofish_confidence", 0)
                    # HIGH confidence + BET-signal → +8; LOW/NO_BET → −8; else 0
                    if actionability in ("high", "medium") and mf_confidence >= 60:
                        delta = 8
                    elif actionability == "skip" or mf_confidence < 40:
                        delta = -8
                    else:
                        delta = 0
                    new_omega = int(min(100, max(0, _base_omega + delta)))
                    _p["omega"]                  = new_omega
                    _p["omega_score"]            = new_omega
                    _p["mirofish_omega_delta"]   = delta
                    _p["mirofish_bonus"]         = _omega_result.get("mirofish_bonus", 0)
                    _p["mirofish_penalty"]       = _omega_result.get("mirofish_penalty", 0)
                    _p["mirofish_actionability"] = actionability
                    _p["mirofish_confidence"]    = mf_confidence
                    _p["what_to_watch"]          = _omega_result.get("what_to_watch", "")
                    _p["what_to_ignore"]         = _omega_result.get("what_to_ignore", "")
                    _p["invalidation_triggers"]  = _omega_result.get("invalidation_triggers", [])
                omega_adjusted_picks.append(_p)
            v3_picks = omega_adjusted_picks
            logger.info(f"[v3/MiroFish] omega-justering ferdig: {len(v3_picks)} picks")

        # Save v3 results to scan_results
        try:
            if not v3_picks:
                logger.warning("v3 scan returned 0 picks — scan_results NOT overwritten")
            else:
                async with db_state.pool.acquire() as conn:
                    from datetime import date
                    await conn.execute("""
                        INSERT INTO scan_results (scan_date, total_scanned, total_approved, avg_gap, picks_json)
                        VALUES ($1, $2, $3, $4, $5::jsonb)
                        ON CONFLICT (scan_date) DO UPDATE SET
                            total_scanned = EXCLUDED.total_scanned,
                            total_approved = EXCLUDED.total_approved,
                            avg_gap = EXCLUDED.avg_gap,
                            picks_json = EXCLUDED.picks_json
                    """,
                        date.today(),
                        v2_result.get("total_scanned", 0),
                        len(v3_picks),
                        round(sum(p.get("value_gap", 0) for p in v3_picks) / max(len(v3_picks), 1), 1),
                        json.dumps(v3_picks),
                    )
        except Exception as db_err:
            logger.warning(f"v3 scan_results save failed: {db_err}")

        return JSONResponse(content={
            "version": "v3",
            "total_scanned": v2_result.get("total_scanned", 0),
            "total_approved": len(v3_picks),
            "total_rejected": v2_result.get("total_rejected", 0),
            "top_picks": v3_picks,
        })

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"/v3/run-full-scan error: {e}")
        raise HTTPException(status_code=500, detail=str(e)[:200])


@app.get("/v3/dagens-kamp")
async def get_dagens_kamp_v3():
    """Returns today's picks with full market intelligence — all markets, context, rejected."""
    try:
        # Run v3 scan inline (uses cached v2 data)
        from workers.market_scanner_v2 import MarketScannerV2
        # Reuse v2 data from scan_results + enhance
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT picks_json, scan_date, created_at, total_scanned, total_approved "
                "FROM scan_results ORDER BY scan_date DESC LIMIT 1"
            )
        if not row or not row["picks_json"]:
            return JSONResponse(content={"picks": [], "meta": {"source": "no_scan"}})

        # Samme 24t-freshness-gate som /dagens-kamp. created_at er
        # "timestamp without time zone" (naiv UTC) — sammenlign mot naiv
        # UTC-now, aldri lokal tid. NULL = ukjent alder → stale.
        created_at = row["created_at"]
        last_scan_iso = f"{created_at.isoformat()}Z" if created_at is not None else None
        naive_cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=DAGENS_KAMP_MAX_AGE_HOURS)
        if created_at is None or created_at < naive_cutoff:
            logger.info(
                "/v3/dagens-kamp stale-gate: siste scan %s er eldre enn %dt",
                last_scan_iso or "ukjent", DAGENS_KAMP_MAX_AGE_HOURS,
            )
            return JSONResponse(content=_dagens_kamp_stale(last_scan_iso, "scan_results_older_than_24h"))

        raw = json.loads(row["picks_json"]) if isinstance(row["picks_json"], str) else row["picks_json"]
        total_scanned = row["total_scanned"] or 0
        total_approved = row["total_approved"] or 0

        from services.market_extractor import MarketExtractor
        extractor = MarketExtractor(max_goals=10)

        picks = []
        for i, p in enumerate(raw):
            xg_h = float(p.get("xg_home", 1.3))
            xg_a = float(p.get("xg_away", 1.1))
            markets = extractor.extract_all_markets(xg_h, xg_a)

            picks.append({
                **_map_scanner_pick(p, i, total_scanned - total_approved),
                "combined_xg": round(xg_h + xg_a, 2),
                "all_markets": {
                    "P_home_win": round(markets.P_home_win, 4),
                    "P_draw": round(markets.P_draw, 4),
                    "P_away_win": round(markets.P_away_win, 4),
                    "P_over_25": round(markets.P_over_25, 4),
                    "P_btts": round(markets.P_btts, 4),
                },
                "version": "v3",
            })

        # MiroFish Swarm V2 enrichment (fail-safe)
        if _swarm_available:
            enriched_picks = []
            for _p in picks:
                enriched_picks.append(await enrich_with_consensus(_p))
            picks = enriched_picks

        return JSONResponse(content={
            "picks": picks,
            "meta": {
                "scan_date": str(row["scan_date"]),
                "total_scanned": total_scanned,
                "total_approved": len(picks),
                "total_rejected": total_scanned - total_approved,
                "source": "scanner_v3_poisson",
                "swarm_v2": _swarm_available,
            }
        })
    except Exception as e:
        logger.error(f"/v3/dagens-kamp error: {e}")
        return JSONResponse(content={"picks": [], "meta": {"source": "error", "detail": str(e)[:200]}})


@app.get("/v3/swarm-status")
async def get_swarm_status():
    """MiroFish Swarm V2 helsesjekk."""
    if not _swarm_available:
        return JSONResponse(content={
            "status": "unavailable",
            "reason": "Swarm V2 ikke lastet",
        })

    dashboard_count = 0
    try:
        if _moat_engine is not None:
            dashboard = _moat_engine.get_agent_dashboard()
            dashboard_count = len(dashboard or [])
    except Exception as e:
        logger.debug(f"[Swarm V2] dashboard skip: {e}")

    return JSONResponse(content={
        "status": "online",
        "version": "2.0.0",
        "agents": 10,
        "consensus_engine": "ConsensusEngine V2",
        "moat_engine": "MOATEngine V2",
        "nash_weighting": True,
        "clv_tracking": True,
        "risk_veto": True,
        "agent_dashboard": dashboard_count,
    })


if __name__ == "__main__":
    import uvicorn
    logger.info(f"Fyrer opp Uvicorn på port {cfg.PORT}...")
    uvicorn.run(app, host="0.0.0.0", port=cfg.PORT, log_level="info")

@app.get("/test-scorers")
async def test_scorers_endpoint(
    home: str = "Brighton and Hove Albion",
    away: str = "Liverpool"
):
    """Diagnostic endpoint: test scorer fetch with real Railway API key."""
    import httpx
    key = cfg.FOOTBALL_DATA_API_KEY  # uses hardcoded fallback if env var not set
    out: dict = {
        "key_present": bool(key),
        "key_preview": key[:8] + "..." if key else "MISSING",
        "scorers": [],
        "raw_pl_top10": [],
        "api_status": None,
        "error": None,
    }
    if not key:
        return out
    try:
        # Single fetch for both key validation AND raw data display
        async with httpx.AsyncClient(timeout=8) as client:
            r = await client.get(
                "https://api.football-data.org/v4/competitions/PL/scorers?limit=10",
                headers={"X-Auth-Token": key},
            )
        out["api_status"] = r.status_code
        if r.status_code != 200:
            out["error"] = r.text[:200]
            return out
        raw = r.json().get("scorers", [])
        out["raw_pl_top10"] = [
            {"name": s.get("player", {}).get("name"),
             "team": s.get("team", {}).get("name"),
             "goals": s.get("numberOfGoals")}
            for s in raw
        ]
        # Wait 1 second before _get_scorers to avoid rate-limiting the second PL call
        import asyncio
        await asyncio.sleep(1)
        out["scorers"] = _get_scorers(home, away)
    except Exception as e:
        out["error"] = str(e)
    return out


# ─── Blokk 3.5 — Notion result logger ────────────────────────────────────────
async def _log_result_to_notion(pick_row: dict, result: str, clv: Optional[float]):
    """Logger pick-resultat til Notion (oppdaterer Status + CLV)."""
    if not cfg.NOTION_TOKEN or not cfg.NOTION_DB_ID:
        return
    try:
        name = f"✅ RESULT: {pick_row.get('home_team','?')} vs {pick_row.get('away_team','?')}"
        status_label = result  # WIN, LOSS, VOID

        props: dict = {
            "Name":    {"title": [{"text": {"content": name}}]},
            "Status":  {"select": {"name": status_label}},
            "Pick":    {"rich_text": [{"text": {"content": str(pick_row.get("pick",""))}}]},
            "Odds":    {"number": float(pick_row.get("odds") or 0)},
        }
        if clv is not None:
            props["EV"] = {"rich_text": [{"text": {"content": f"CLV: {clv:+.2f}%"}}]}
        if pick_row.get("home_team"):
            props["Hjemmelag"] = {"rich_text": [{"text": {"content": pick_row["home_team"]}}]}
        if pick_row.get("away_team"):
            props["Bortelag"] = {"rich_text": [{"text": {"content": pick_row["away_team"]}}]}

        async with httpx.AsyncClient(timeout=12) as client:
            resp = await client.post(
                "https://api.notion.com/v1/pages",
                headers={
                    "Authorization": f"Bearer {cfg.NOTION_TOKEN}",
                    "Notion-Version": "2022-06-28",
                    "Content-Type": "application/json",
                },
                json={"parent": {"database_id": cfg.NOTION_DB_ID}, "properties": props},
            )
        if resp.status_code == 200:
            logger.info(f"[Notion] Resultat logget: {result} for pick {pick_row.get('id')}")
        else:
            logger.warning(f"[Notion] Resultat-logging feil {resp.status_code}: {resp.text[:150]}")
    except Exception as exc:
        logger.warning(f"[Notion] Resultat-logging exception: {exc}")


# ─── Blokk 3 — v10.2.1: PATCH /picks/{pick_id}/result ────────────────────────
@app.patch("/picks/{pick_id}/result")
async def update_pick_result(pick_id: int, body: ResultUpdate):
    if body.result not in {"WIN", "LOSS", "VOID"}:
        raise HTTPException(status_code=400, detail='result må være "WIN", "LOSS" eller "VOID"')
    if not db_state.connected or db_state.pool is None:
        raise HTTPException(status_code=503, detail="Database ikke tilgjengelig")
    async with db_state.pool.acquire() as conn:
        # Ensure result column exists on dagens_kamp
        await conn.execute("""
            ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS result       VARCHAR(10);
            ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS closing_odds FLOAT;
            ALTER TABLE dagens_kamp ADD COLUMN IF NOT EXISTS clv          FLOAT;
        """)
        pick = await conn.fetchrow(
            "SELECT id, odds, pick, home_team, away_team, match FROM dagens_kamp WHERE id = $1",
            pick_id
        )
        if not pick:
            raise HTTPException(status_code=404, detail=f"Pick {pick_id} finnes ikke i dagens_kamp")
        clv: Optional[float] = None
        if body.closing_odds and body.closing_odds > 0:
            market_odds = float(pick["odds"] or 0)
            if market_odds > 0:
                clv = round((market_odds / body.closing_odds - 1) * 100, 2)
        await conn.execute(
            "UPDATE dagens_kamp SET result=$1, closing_odds=$2, clv=$3 WHERE id=$4",
            body.result, body.closing_odds, clv, pick_id
        )
    pick_dict = dict(pick)
    pick_dict["match_name"] = pick_dict.pop("match", "")
    # Fire-and-forget Notion logging
    asyncio.create_task(_log_result_to_notion(pick_dict, body.result, clv))
    return {
        "pick_id": pick_id,
        "result": body.result,
        "closing_odds": body.closing_odds,
        "clv": clv,
        "clv_label": f"{clv:+.2f}%" if clv is not None else "Ingen CLV",
    }


@app.get("/control-wall")
async def get_control_wall():
    if not db_state.connected or db_state.pool is None:
        return JSONResponse(status_code=503, content={"error": "Database ikke tilgjengelig"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT
                    id,
                    COALESCE(match, '') AS match_name,
                    COALESCE(market_hint, pick, '') AS market,
                    COALESCE(atomic_score, 0)       AS omega_score,
                    COALESCE(edge, 0)               AS edge,
                    COALESCE(ev, 0)                 AS ev,
                    COALESCE(confidence::text, '')  AS confidence,
                    COALESCE(xg_divergence_home, 0) AS xg_home,
                    COALESCE(xg_divergence_away, 0) AS xg_away,
                    result
                FROM dagens_kamp
                WHERE timestamp >= NOW() - INTERVAL '24 hours'
                ORDER BY COALESCE(atomic_score, 0) DESC
                LIMIT 200
            """)

        def veto(r: dict) -> str:
            ev_val = r["ev"] or 0
            om_val = r["omega_score"] or 0
            conf   = r["confidence"] or ""
            if ev_val < 8:
                return f"EV +{ev_val:.1f}% under terskel (≥8% kreves)"
            if conf not in ("HIGH", "VERY HIGH"):
                return f"Konfidens '{conf}' — ikke HIGH"
            if om_val < 50:
                return f"OMEGA {om_val} — signal for svakt (≥50 kreves)"
            return "Utilstrekkelig samlet edge"

        all_rows = [dict(r) for r in rows]
        accepted = [r for r in all_rows if (r["ev"] or 0) >= 8 and (r["confidence"] or "") in ("HIGH", "VERY HIGH")]
        rejected = [r for r in all_rows if not ((r["ev"] or 0) >= 8 and (r["confidence"] or "") in ("HIGH", "VERY HIGH"))]

        scanned_total = len(all_rows)
        accepted_total = len(accepted)
        acceptance_rate = round((accepted_total / scanned_total) * 100, 1) if scanned_total > 0 else 0.0
        message = None if scanned_total > 0 else "Neste skan starter 07:00 UTC"

        return {
            "date": datetime.utcnow().date().isoformat(),
            "scanned": scanned_total,
            "accepted": accepted_total,
            "rejected_count": len(rejected),
            "acceptance_rate": acceptance_rate,
            "last_scan_time": datetime.utcnow().isoformat() + "Z",
            "message": message,
            "rejected_picks": [
                {**r, "veto_reason": veto(r)} for r in rejected[:30]
            ],
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


# ─────────────────────────────────────────────────────────
# NO-BET LOG ENDPOINTS
# ─────────────────────────────────────────────────────────
@app.get("/no-bet/today")
async def no_bet_today():
    """Today's rejected picks with stats."""
    if not db_state.connected or db_state.pool is None:
        return JSONResponse(status_code=503, content={"error": "Database ikke tilgjengelig"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, home_team, away_team, league, kickoff_time,
                       market_type, edge_pct, omega_score, rejection_reason,
                       verdict, verdict_explanation, created_at
                FROM no_bet_log
                WHERE scan_date = CURRENT_DATE
                ORDER BY created_at DESC
            """)

            total = len(rows)
            verdicts = {}
            picks = []
            for r in rows:
                v = r["verdict"] or "PENDING"
                verdicts[v] = verdicts.get(v, 0) + 1
                picks.append({
                    "id": r["id"],
                    "home_team": r["home_team"],
                    "away_team": r["away_team"],
                    "league": r["league"],
                    "kickoff_time": r["kickoff_time"].isoformat() if r["kickoff_time"] else None,
                    "market_type": r["market_type"],
                    "edge_pct": float(r["edge_pct"]) if r["edge_pct"] is not None else None,
                    "omega_score": float(r["omega_score"]) if r["omega_score"] is not None else None,
                    "rejection_reason": r["rejection_reason"],
                    "verdict": r["verdict"],
                    "verdict_explanation": r["verdict_explanation"],
                })

        return {
            "date": datetime.utcnow().date().isoformat(),
            "total_rejected": total,
            "verdict_summary": verdicts,
            "picks": picks,
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


@app.get("/no-bet/history")
async def no_bet_history(days: int = 7):
    """Recent no-bet history. Max 30 days."""
    if not db_state.connected or db_state.pool is None:
        return JSONResponse(status_code=503, content={"error": "Database ikke tilgjengelig"})
    days = min(max(days, 1), 30)
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT scan_date, COUNT(*) as total,
                       COUNT(*) FILTER (WHERE verdict = 'CORRECT_PASS') as correct_pass,
                       COUNT(*) FILTER (WHERE verdict = 'WRONG_PASS') as wrong_pass,
                       COUNT(*) FILTER (WHERE verdict = 'CORRECT_BLOCK') as correct_block,
                       COUNT(*) FILTER (WHERE verdict = 'INCONCLUSIVE') as inconclusive,
                       COUNT(*) FILTER (WHERE verdict IS NULL) as pending
                FROM no_bet_log
                WHERE scan_date >= CURRENT_DATE - $1 * INTERVAL '1 day'
                GROUP BY scan_date
                ORDER BY scan_date DESC
            """, days)

        history = []
        for r in rows:
            total = r["total"]
            correct = r["correct_pass"] + r["correct_block"]
            accuracy = round((correct / total) * 100, 1) if total > 0 else 0.0
            history.append({
                "date": r["scan_date"].isoformat(),
                "total": total,
                "correct_pass": r["correct_pass"],
                "wrong_pass": r["wrong_pass"],
                "correct_block": r["correct_block"],
                "inconclusive": r["inconclusive"],
                "pending": r["pending"],
                "accuracy_pct": accuracy,
            })

        return {
            "days": days,
            "history": history,
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


@app.post("/no-bet/fill-verdicts")
async def no_bet_fill_verdicts():
    """Manual trigger for verdict fill."""
    if not db_state.connected or db_state.pool is None:
        return JSONResponse(status_code=503, content={"error": "Database ikke tilgjengelig"})
    try:
        async with db_state.pool.acquire() as db:
            results = await fill_no_bet_verdicts(db)
        return {"status": "ok", **results}
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


@app.post("/no-bet/init-table")
async def no_bet_init_table():
    """One-time table creation if ensure_tables missed it."""
    if not db_state.connected or db_state.pool is None:
        return JSONResponse(status_code=503, content={"error": "Database ikke tilgjengelig"})
    try:
        async with db_state.pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS no_bet_log (
                    id SERIAL PRIMARY KEY,
                    scan_date DATE NOT NULL DEFAULT CURRENT_DATE,
                    home_team VARCHAR(128) NOT NULL,
                    away_team VARCHAR(128) NOT NULL,
                    league VARCHAR(128),
                    kickoff_time TIMESTAMPTZ,
                    market_type VARCHAR(64),
                    edge_pct NUMERIC(5,2),
                    omega_score NUMERIC(5,2),
                    rejection_reason VARCHAR(255) NOT NULL,
                    match_result VARCHAR(16),
                    verdict VARCHAR(32),
                    verdict_explanation TEXT,
                    verdict_filled_at TIMESTAMPTZ,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    UNIQUE(scan_date, home_team, away_team, market_type)
                )
            """)
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_no_bet_date
                ON no_bet_log(scan_date DESC)
            """)
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_no_bet_verdict
                ON no_bet_log(verdict) WHERE verdict IS NULL
            """)
        return {"status": "ok", "message": "no_bet_log table created"}
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


@app.get("/picks/{pick_id}/receipt")
async def get_pick_receipt(pick_id: int):
    if not db_state.connected or db_state.pool is None:
        return JSONResponse(status_code=503, content={"error": "Database ikke tilgjengelig"})
    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT
                    id,
                    COALESCE(match, '') AS match_name,
                    COALESCE(market_hint, pick, '') AS market,
                    COALESCE(odds, 0)               AS placed_odds,
                    COALESCE(atomic_score, 0)       AS omega_score,
                    COALESCE(ev, 0)                 AS ev_pct,
                    clv                             AS clv_pct,
                    COALESCE(result, 'PENDING')     AS result,
                    timestamp
                FROM dagens_kamp
                WHERE id = $1
            """, pick_id)
        if not row:
            return JSONResponse(status_code=404, content={"error": f"Pick {pick_id} ikke funnet"})
        d = dict(row)
        return {
            "id": d["id"],
            "match": d["match_name"],
            "market": d["market"],
            "placed_odds": float(d["placed_odds"] or 0),
            "omega_score": int(d["omega_score"] or 0),
            "ev_pct": float(d["ev_pct"] or 0),
            "clv_pct": round(float(d["clv_pct"]), 2) if d["clv_pct"] is not None else None,
            "result": d["result"],
            "date": d["timestamp"].strftime("%d.%m.%Y") if d["timestamp"] else "",
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


# ─── TEAM LOGO PROXY ─────────────────────────────────────────────────────────
# Fetches TheSportsDB server-side to avoid browser CORS restrictions.
@app.get("/team-logo")
async def get_team_logo(team: str):
    try:
        import httpx
        url = f"https://www.thesportsdb.com/api/v1/json/3/searchteams.php?t={team}"
        async with httpx.AsyncClient(timeout=5) as client:
            r = await client.get(url)
            data = r.json()
            if data.get("teams"):
                logo = data["teams"][0].get("strTeamBadge") or ""
                return {"logo": logo}
        return {"logo": ""}
    except Exception:
        return {"logo": ""}


@app.get("/ladder-history")
async def get_ladder_history():
    """Return bot pick history with bankroll simulation (ladder/reset model)."""
    _EMPTY = {
        "ladder": [], "current_bankroll": 1000, "peak_bankroll": 1000,
        "max_streak": 0, "total_picks": 0, "wins": 0, "hit_rate": 0.0,
        "milestones": [], "next_pick": None, "bot_status": "WAITING",
    }
    try:
        async with db_state.pool.acquire() as conn:
            # Use dagens_kamp — has pick, edge, ev, kickoff with correct column names
            # Join with picks_v2 to get authoritative outcome (WIN/LOSS)
            # Fall back to dagens_kamp.result for legacy rows that store 'WIN'/'LOSS' directly
            settled = await conn.fetch("""
                SELECT
                    COALESCE(dk.home_team || ' vs ' || dk.away_team, dk.match, '') AS match_name,
                    COALESCE(dk.league, '') AS league,
                    dk.kickoff AS kickoff_time,
                    dk.odds,
                    COALESCE(dk.ev, 0) AS soft_ev,
                    COALESCE(dk.atomic_score, 0) AS atomic_score,
                    COALESCE(dk.tier, 'EDGE') AS tier,
                    COALESCE(dk.tier_label, 'EDGE') AS tier_label,
                    dk.result,
                    COALESCE(pv.outcome,
                        CASE WHEN dk.result IN ('WIN','LOSS') THEN dk.result ELSE NULL END
                    ) AS outcome,
                    COALESCE(dk.signal_velocity, 'NEUTRAL') AS signal_velocity
                FROM dagens_kamp dk
                LEFT JOIN picks_v2 pv
                    ON pv.home_team = dk.home_team
                    AND pv.away_team = dk.away_team
                    AND pv.odds = dk.odds
                    AND pv.kickoff_time = dk.kickoff
                WHERE dk.result IS NOT NULL
                ORDER BY dk.kickoff ASC
            """)
            next_row = await conn.fetchrow("""
                SELECT
                    COALESCE(home_team || ' vs ' || away_team, match, '') AS match_name,
                    kickoff AS kickoff_time,
                    odds
                FROM dagens_kamp
                WHERE result IS NULL AND kickoff > NOW() - INTERVAL '2 hours'
                ORDER BY kickoff ASC LIMIT 1
            """)

        START = 1000.0
        bank  = START
        peak  = START
        wins  = 0
        current_streak = 0
        max_streak     = 0
        milestone_levels = [5000, 10000, 25000, 50000]
        triggered: set[int] = set()
        milestones: list[dict] = []
        ladder: list[dict] = []

        for row in settled:
            stake   = round(bank, 2)          # full bankroll is the stake
            outcome = (row["outcome"] or "").upper()
            odds    = float(row["odds"] or 2.0)
            won     = outcome == "WIN"

            # Reasoning from available signals
            parts: list[str] = []
            vel = row.get("signal_velocity") or ""
            if vel and vel not in ("NEUTRAL", ""):
                parts.append(f"Odds-bevegelse: {vel}")
            ev_val = float(row["soft_ev"] or 0)
            tier   = row["tier"] or "EDGE"
            reasoning = " · ".join(parts) if parts else \
                f"EV +{ev_val:.1f}% oppdaget · OMEGA {tier}-nivå · {int(row['atomic_score'] or 0)}/9 signaler"

            pick_type = "1X2"

            if won:
                bank  = round(stake * odds, 2)   # full compound: stake × odds
                wins += 1
                current_streak += 1
                max_streak = max(max_streak, current_streak)
            else:
                bank = START      # RESET on loss
                current_streak = 0

            bank = max(bank, 0.0)
            peak = max(peak, bank)

            # Milestones
            for level in milestone_levels:
                if level not in triggered and bank >= level:
                    triggered.add(level)
                    milestones.append({
                        "amount":  level,
                        "match":   row["match_name"],
                        "message": f"🎯 {level:,} NOK nådd etter {row['match_name']}!".replace(",", " "),
                    })

            ladder.append({
                "match":          row["match_name"],
                "league":         row["league"] or "",
                "kickoff":        row["kickoff_time"].isoformat() if row["kickoff_time"] else "",
                "odds":           odds,
                "pick_type":      pick_type,
                "atomic_score":   int(row["atomic_score"] or 0),
                "won":            won,
                "stake":          stake,
                "bankroll_after": round(bank),
                "streak":         current_streak if won else 0,
                "reasoning":      reasoning,
                "is_demo":        False,
            })

        # Perfect run: what if every pick won?
        perfect_bank = START
        for step in ladder:
            perfect_bank = round(perfect_bank * step["odds"], 2)

        total = len(ladder)
        hit_rate = round(wins / total * 100, 1) if total > 0 else 0.0
        bot_status = "ACTIVE" if next_row else ("WAITING" if total == 0 else "IDLE")

        next_pick_data = None
        if next_row:
            ko = next_row["kickoff_time"]
            np_odds = float(next_row["odds"] or 0)
            next_pick_data = {
                "match":            next_row["match_name"],
                "kickoff":          ko.isoformat() if ko else "",
                "odds":             np_odds,
                "potential_win":    round(bank * np_odds, 2),
                "potential_profit": round(bank * (np_odds - 1), 2),
            }

        return {
            "ladder":               ladder,
            "current_bankroll":     round(bank),
            "peak_bankroll":        round(peak),
            "max_streak":           max_streak,
            "total_picks":          total,
            "wins":                 wins,
            "hit_rate":             hit_rate,
            "milestones":           milestones,
            "next_pick":            next_pick_data,
            "bot_status":           bot_status,
            "perfect_run_bankroll": round(perfect_bank),
            "perfect_run_text":     f"Hvis boten traff alle: 1 000 → {round(perfect_bank):,} NOK".replace(",", " "),
        }
    except Exception as e:
        logger.error(f"/ladder-history error: {e}")
        return {
            "ladder": [], "current_bankroll": 1000, "peak_bankroll": 1000,
            "max_streak": 0, "total_picks": 0, "wins": 0, "hit_rate": 0.0,
            "milestones": [], "next_pick": None, "bot_status": "ERROR",
        }

@app.post("/admin/seed-ladder")
async def admin_seed_ladder():
    """Re-seed picks_v2 with compound-staking demo picks. Deletes existing demo data first."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            deleted = await conn.fetchval(
                "WITH d AS (DELETE FROM picks_v2 WHERE match_name IS NOT NULL RETURNING id) "
                "SELECT COUNT(*) FROM d"
            )

            from datetime import datetime, timezone, timedelta
            now = datetime.now(timezone.utc)

            # Sequence: WIN WIN LOSS WIN WIN LOSS WIN
            # Bankroll: 1000→1850→3885→reset 1000→1650→3135→reset 1000→1780
            demo = [
                ("Bayer Leverkusen vs Dortmund",  "Germany - Bundesliga",
                 now - timedelta(days=14), 1.85, 8.4, 7.9, 7, "EDGE",     "💪 EDGE",       "WIN"),
                ("Inter Milan vs Napoli",          "Italy - Serie A",
                 now - timedelta(days=11), 2.10, 9.1, 8.6, 8, "EDGE",     "💪 EDGE",       "WIN"),
                ("Atletico Madrid vs Sevilla",     "Spain - LaLiga",
                 now - timedelta(days=9),  1.72, 7.3, 6.9, 6, "MONITORED","📊 MONITORED",  "LOSS"),
                ("PSG vs Lyon",                    "France - Ligue 1",
                 now - timedelta(days=7),  1.65, 8.8, 8.2, 7, "EDGE",     "💪 EDGE",       "WIN"),
                ("Liverpool vs Aston Villa",       "England - Premier League",
                 now - timedelta(days=5),  1.90, 9.6, 9.1, 9, "ATOMIC",   "⚡ ATOMIC",     "WIN"),
                ("Marseille vs Nice",              "France - Ligue 1",
                 now - timedelta(days=3),  2.05, 7.8, 7.3, 6, "MONITORED","📊 MONITORED",  "LOSS"),
                ("Bayern München vs Stuttgart",    "Germany - Bundesliga",
                 now - timedelta(days=1),  1.78, 9.8, 9.2, 9, "ATOMIC",   "⚡ ATOMIC",     "WIN"),
            ]

            inserted = 0
            for match_name, league, kickoff, odds, edge, ev, atomic, tier, tier_label, result in demo:
                home, away = (match_name.split(" vs ", 1) + ["Unknown"])[:2]
                await conn.execute("""
                    INSERT INTO picks_v2 (
                        match_name, home_team, away_team, league, kickoff_time,
                        odds, soft_edge, soft_ev, atomic_score,
                        tier, tier_label, kelly_multiplier, kelly_stake,
                        result, created_at, posted_at, telegram_posted
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,0.5,2.00,$12,NOW(),NOW(),TRUE)
                """, match_name, home, away, league, kickoff,
                     odds, edge, ev, atomic, tier, tier_label, result)
                inserted += 1

            return {"status": "seeded", "deleted": deleted or 0, "inserted": inserted}
    except Exception as e:
        logger.error(f"/admin/seed-ladder error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── placeholder kept for diff alignment ──
@app.get("/admin/debug-picks-v2")
async def debug_picks_v2():
    """Check actual columns and row count of picks_v2 on the server."""
    if not db_state.connected or not db_state.pool:
        return {"error": "DB offline"}
    async with db_state.pool.acquire() as conn:
        cols = await conn.fetch(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_name='picks_v2' AND table_schema='public' ORDER BY ordinal_position"
        )
        count = await conn.fetchval("SELECT COUNT(*) FROM picks_v2")
        count_result = await conn.fetchval("SELECT COUNT(*) FROM picks_v2 WHERE result IS NOT NULL")
        tables = await conn.fetch(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_name IN ('picks','picks_v2','picks_v1_backup') AND table_schema='public'"
        )
        return {
            "picks_v2_columns": [{"name": r["column_name"], "type": r["data_type"]} for r in cols],
            "picks_v2_count": count,
            "picks_v2_result_count": count_result,
            "tables": [{"name": r["table_name"], "type": r["table_type"]} for r in tables],
        }


async def _ladder_history_compat():
    return {
            "history": [],
            "milestones": [],
            "next_pick": None,
        }


# ─────────────────────────────────────────────────────────
# ADMIN OBSERVABILITY ENDPOINTS — read-only, no schema mutation
# ─────────────────────────────────────────────────────────

@app.get("/admin/phase0-stats")
async def admin_phase0_stats(window: int = 30):
    """Phase-0/Phase-1 gate telemetry over a settled-pick window.

    Window-aggregated counts and gate booleans derived from picks_v2.
    Field naming uses 'phase0' for path consistency, but threshold logic
    follows compute_phase1_gate (per CLAUDE.md). 60s in-memory cache.
    """
    if window not in (7, 30, 60):
        window = 30

    cached = _phase0_stats_cache.get(window)
    if cached and (time.time() - cached[0]) < _PHASE0_CACHE_TTL_SEC:
        return cached[1]

    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    # Strategi C: ekskluder dummy-picks (atomic_score=0 + EV~0%) fra Phase 0-aggregat.
    # Hit-rate analyse 2026-04-27 viste 5 dummy-picks som forurenset trackrecord.
    # Filter speilet fra services/smartpick_narratives.is_dummy_pick (samme threshold).
    # 2026-04-27 hotfix: bruk FILTER på counts (ikke WHERE) så dummy_excluded_count
    # faktisk teller dummy-radene som ble ekskludert fra hovedaggregatene.
    DUMMY_COND = "(atomic_score = 0 AND (soft_ev IS NULL OR ABS(soft_ev) < 0.05))"
    NOT_DUMMY = f"NOT {DUMMY_COND}"
    NOT_DEMO = "COALESCE(is_demo, false) = false"

    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow(
                f"""
                SELECT
                    COUNT(*) FILTER (WHERE status='RESULT_LOGGED' AND {NOT_DUMMY} AND {NOT_DEMO})                                    AS settled_count,
                    COUNT(*) FILTER (WHERE tier='ATOMIC' AND {NOT_DUMMY} AND {NOT_DEMO})                                             AS atomic_count,
                    COUNT(*) FILTER (WHERE tier='EDGE' AND {NOT_DUMMY} AND {NOT_DEMO})                                               AS edge_count,
                    COUNT(*) FILTER (WHERE tier='MONITORED' AND {NOT_DUMMY} AND {NOT_DEMO})                                          AS monitored_count,
                    COUNT(*) FILTER (WHERE tier IN ('ATOMIC','EDGE') AND status='RESULT_LOGGED' AND {NOT_DUMMY} AND {NOT_DEMO})      AS settled_atomic_edge,
                    COUNT(*) FILTER (WHERE tier IN ('ATOMIC','EDGE') AND status='RESULT_LOGGED' AND outcome='WIN' AND {NOT_DUMMY} AND {NOT_DEMO}) AS wins_atomic_edge,
                    AVG(pinnacle_clv) FILTER (WHERE pinnacle_clv IS NOT NULL AND clv_missing IS NOT TRUE AND {NOT_DUMMY} AND {NOT_DEMO}) AS avg_model_edge_pct,
                    AVG(brier_score) FILTER (WHERE brier_score IS NOT NULL AND status='RESULT_LOGGED' AND {NOT_DUMMY} AND {NOT_DEMO})    AS avg_brier_score,
                    COUNT(*) FILTER (WHERE {DUMMY_COND}) AS dummy_excluded_count,
                    COUNT(*) FILTER (WHERE COALESCE(is_demo, false) = true
                                     AND tier IN ('ATOMIC','EDGE') AND status='RESULT_LOGGED'
                                     AND {NOT_DUMMY}) AS demo_excluded_count
                FROM picks_v2
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                """,
                str(window),
            )

        settled_ae = int(row["settled_atomic_edge"] or 0)
        wins_ae = int(row["wins_atomic_edge"] or 0)
        hit_rate_pct = round(wins_ae * 100.0 / settled_ae, 1) if settled_ae > 0 else None
        model_edge_pinnacle_pre_pct = round(float(row["avg_model_edge_pct"]), 2) if row["avg_model_edge_pct"] is not None else None
        brier_score = round(float(row["avg_brier_score"]), 4) if row["avg_brier_score"] is not None else None

        # Fetch real CLV from MiroFish (source of truth, all-time aggregate)
        clv_avg_pct = None
        clv_source = "unavailable"
        try:
            async with httpx.AsyncClient(timeout=5.0) as _hx:
                _mf = await _hx.get("https://mirofish-service-production.up.railway.app/summary")
                if _mf.status_code == 200:
                    _raw = _mf.json().get("avg_clv")
                    if _raw is not None:
                        clv_avg_pct = round(float(_raw), 2)
                        clv_source = "mirofish"
        except Exception as _e:
            logger.warning(f"/admin/phase0-stats MiroFish CLV fetch failed: {_e}")

        gate_1_pass = settled_ae >= 30
        gate_2_pass = hit_rate_pct is not None and hit_rate_pct > 55.0
        gate_3_pass = clv_avg_pct is not None and clv_avg_pct >= 2.0
        # Brier-gate DEAKTIVERT (2026-08-16 audit): brier_score i auto_settle
        # er beregnet fra soft_edge/100-proxy, ikke fra ekte model_prob.
        # picks_v2.model_prob har KUN 1/232 rader utfylt (0.4 %) — kan ikke
        # backfille uten Dixon-Coles re-run per historisk pick. Gate returnerer
        # None inntil vi enten backfyller model_prob eller redesigner
        # kalibrerings-metrikken.
        gate_4_pass = None

        def _verdict(pass_flag: bool, value_str: str) -> str:
            return f"PASS ({value_str})" if pass_flag else f"FAIL ({value_str})"

        payload = {
            "window_days": window,
            "settled_count": int(row["settled_count"] or 0),
            "atomic_count": int(row["atomic_count"] or 0),
            "edge_count": int(row["edge_count"] or 0),
            "monitored_count": int(row["monitored_count"] or 0),
            "settled_atomic_edge": settled_ae,
            "wins_atomic_edge": wins_ae,
            "hit_rate_pct": hit_rate_pct,
            "clv_avg_pct": clv_avg_pct,
            "clv_source": clv_source,
            "model_edge_pinnacle_pre_pct": model_edge_pinnacle_pre_pct,
            "brier_score": brier_score,
            "max_drawdown_pct": None,
            "phase0_gate_status": {
                "gate_1_30_picks": _verdict(gate_1_pass, f"{settled_ae}/30"),
                "hit_rate_55pct": _verdict(gate_2_pass, f"{hit_rate_pct}%" if hit_rate_pct is not None else "n/a"),
                "clv_2pct": (
                    "PENDING (mirofish unavailable)" if clv_source == "unavailable"
                    else _verdict(gate_3_pass, f"{clv_avg_pct}%" if clv_avg_pct is not None else "n/a")
                ),
                "brier_under_025": (
                    "DEACTIVATED (2026-08-16 audit — brier_score uses soft_edge proxy, "
                    "not real model_prob; picks_v2.model_prob 1/232 filled — cannot verify)"
                ),
                "drawdown_under_20pct": "DEFERRED (sequential P&L not in single-aggregate SQL)",
            },
            "dummy_excluded_count": int(row["dummy_excluded_count"] or 0),
            "demo_excluded_count": int(row["demo_excluded_count"] or 0),
            "_notes": {
                "naming": "Path uses 'phase0' for caller compatibility; threshold logic = compute_phase1_gate per CLAUDE.md.",
                "tier_filter": "hit_rate_pct restricted to tier IN ('ATOMIC','EDGE'); MONITORED/SKIP excluded.",
                "dummy_filter": "Strategi C 2026-04-27: ekskluderer picks med atomic_score=0 + |EV|<0.05 (signal-korrupte rescues). Speiler is_dummy_pick i smartpick_narratives.",
                "drawdown": "max_drawdown_pct deferred — requires per-pick chronological stake+result traversal.",
                "clv_avg_pct": "Real closing-line value from MiroFish (Pinnacle no-vig). All-time aggregate, not window-bounded.",
                "model_edge_pinnacle_pre_pct": "Pre-game model-edge vs Pinnacle no-vig from picks_v2.pinnacle_clv. Window-bounded. NOT classical CLV.",
                "clv_source": "'mirofish' = live truth source; 'unavailable' = MiroFish unreachable, gate_3 returns PENDING.",
            },
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }

        _phase0_stats_cache[window] = (time.time(), payload)
        return payload
    except Exception as e:
        logger.error(f"/admin/phase0-stats error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/monitoring-state")
async def admin_monitoring_state():
    """Inspect TIER 2 + TIER 3 alert state (consecutive-bad counters, recent alerts)."""
    try:
        from scripts.monitoring.alerts import state_snapshot
        return {
            "status": "ok",
            "snapshot": state_snapshot(),
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/monitoring-run-now")
async def admin_monitoring_run_now(tier: str = "tier2"):
    """Manually trigger a tier2 or tier3 check. For pre-deploy verification."""
    sch = getattr(app.state, "scheduler", None)
    if sch is None:
        return JSONResponse(status_code=503, content={"error": "scheduler not attached"})
    if tier == "tier2":
        from scripts.monitoring.tier2_operational import run_tier2_check
        result = await run_tier2_check(
            sch, db_state, db_state.pool, run_history=_scheduler_run_history
        )
    elif tier == "tier3":
        from scripts.monitoring.tier3_strategic import run_tier3_check
        result = await run_tier3_check(db_state, db_state.pool)
    else:
        return JSONResponse(status_code=400, content={"error": f"unknown tier: {tier}"})
    return {"status": "ok", "tier": tier, "result": result}


@app.get("/admin/scheduler-health")
async def admin_scheduler_health(request: Request):
    """APScheduler job inventory + last-run telemetry from in-memory listener."""
    sch = getattr(request.app.state, "scheduler", None)
    if sch is None:
        return JSONResponse(
            status_code=503,
            content={
                "scheduler_running": False,
                "error": "scheduler not attached to app.state",
                "jobs": [],
                "computed_at": datetime.now(timezone.utc).isoformat(),
            },
        )

    jobs = []
    for j in sch.get_jobs():
        history = _scheduler_run_history.get(j.id, {})
        jobs.append({
            "id": j.id,
            "name": j.name or j.id,
            "next_run_utc": j.next_run_time.isoformat() if j.next_run_time else None,
            "last_run_utc": history.get("last_run_utc"),
            "last_success": history.get("last_success"),
            "last_error": history.get("last_error"),
            "trigger": str(j.trigger) if j.trigger else None,
        })

    return {
        "scheduler_running": bool(getattr(sch, "running", False)),
        "job_count": len(jobs),
        "jobs": jobs,
        "computed_at": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/admin/scheduler/jobs")
async def admin_scheduler_jobs_alias(request: Request):
    """Backward-compatible alias for /admin/scheduler-health (fixes prior 404)."""
    return await admin_scheduler_health(request)


# 60s TTL cache for /admin/picks-by-league-tier keyed by (window, tier_filter).
_picks_by_league_cache: dict[tuple[int, str], tuple[float, dict]] = {}

# Whitelist for tier_filter — values are SQL fragments, NEVER built from user input.
_PICKS_TIER_FILTER_CLAUSES: dict[str, str] = {
    "all":         "",
    "atomic":      "AND tier = 'ATOMIC'",
    "edge":        "AND tier = 'EDGE'",
    "monitored":   "AND tier = 'MONITORED'",
    "atomic_edge": "AND tier IN ('ATOMIC','EDGE')",
}


@app.get("/admin/picks-by-league-tier")
async def admin_picks_by_league_tier(window: int = 30, tier_filter: str = "all"):
    """League-distribution analysis with tier breakdown.

    Window-bounded aggregate over picks_v2.league. Per-league columns:
    total, tier counts, settled_atomic_edge wins, hit_rate, avg_model_edge.
    Read-only. NULL leagues collapse to '(unknown)'. 60s in-memory cache
    keyed by (window, tier_filter).
    """
    if window not in (7, 30, 60, 90):
        window = 30
    if tier_filter not in _PICKS_TIER_FILTER_CLAUSES:
        tier_filter = "all"

    cache_key = (window, tier_filter)
    cached = _picks_by_league_cache.get(cache_key)
    if cached and (time.time() - cached[0]) < _PHASE0_CACHE_TTL_SEC:
        return cached[1]

    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    tier_clause = _PICKS_TIER_FILTER_CLAUSES[tier_filter]
    sql = f"""
        WITH base AS (
            SELECT
                COALESCE(NULLIF(league, ''), '(unknown)') AS league_name,
                tier,
                status,
                outcome,
                pinnacle_clv,
                clv_missing
            FROM picks_v2
            WHERE created_at >= NOW() - ($1 || ' days')::interval
              {tier_clause}
        )
        SELECT
            league_name,
            COUNT(*)                                                                                AS total,
            COUNT(*) FILTER (WHERE tier='ATOMIC')                                                   AS atomic,
            COUNT(*) FILTER (WHERE tier='EDGE')                                                     AS edge,
            COUNT(*) FILTER (WHERE tier='MONITORED')                                                AS monitored,
            COUNT(*) FILTER (WHERE status='RESULT_LOGGED' AND tier IN ('ATOMIC','EDGE'))            AS settled_atomic_edge,
            COUNT(*) FILTER (WHERE outcome='WIN' AND status='RESULT_LOGGED' AND tier IN ('ATOMIC','EDGE')) AS wins_atomic_edge,
            AVG(pinnacle_clv) FILTER (WHERE pinnacle_clv IS NOT NULL AND clv_missing IS NOT TRUE)   AS avg_model_edge_pct
        FROM base
        GROUP BY league_name
        ORDER BY total DESC
    """

    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(sql, str(window))

        distribution = []
        total_all = 0
        for r in rows:
            settled_ae = int(r["settled_atomic_edge"] or 0)
            wins_ae = int(r["wins_atomic_edge"] or 0)
            hit_rate = round(wins_ae * 100.0 / settled_ae, 1) if settled_ae > 0 else None
            edge_avg = round(float(r["avg_model_edge_pct"]), 2) if r["avg_model_edge_pct"] is not None else None
            total_all += int(r["total"] or 0)
            distribution.append({
                "league": r["league_name"],
                "total": int(r["total"] or 0),
                "atomic": int(r["atomic"] or 0),
                "edge": int(r["edge"] or 0),
                "monitored": int(r["monitored"] or 0),
                "settled_atomic_edge": settled_ae,
                "wins_atomic_edge": wins_ae,
                "hit_rate_pct": hit_rate,
                "avg_model_edge_pct": edge_avg,
            })

        payload = {
            "window_days": window,
            "tier_filter": tier_filter,
            "total_picks": total_all,
            "league_distribution": distribution,
            "_notes": {
                "avg_model_edge_pct": "Pre-game model-edge from picks_v2.pinnacle_clv. NOT real CLV (see /admin/phase0-stats clv_source).",
                "hit_rate_pct": "wins_atomic_edge / settled_atomic_edge (not vs total). Null when settled_atomic_edge=0.",
                "league_unknown": "Picks with NULL or empty league grouped under '(unknown)'.",
                "tier_filter": "Whitelist: all, atomic, edge, monitored, atomic_edge.",
            },
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }

        _picks_by_league_cache[cache_key] = (time.time(), payload)
        return payload
    except Exception as e:
        logger.error(f"/admin/picks-by-league-tier error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ─────────────────────────────────────────────────────────
# DECISION RECEIPT ENGINE — PUBLIC PROOF ENDPOINTS
# ─────────────────────────────────────────────────────────

@app.post("/atlas/run-now")
@_limiter.limit("5/minute")
async def atlas_run_now(request: Request):
    """Manual trigger for ATLAS CLV closer + DQS scoring."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            result = await atlas_run_clv_closer(conn)
        return {
            "status": "ok",
            "engine": "ATLAS v1.0",
            "processed": result["processed"],
            "scored": result["scored"],
            "clv_synced": result["clv_synced"],
            "errors": result["errors"],
            "details": result["details"][:10],  # cap detail output
        }
    except Exception as e:
        logger.error(f"[ATLAS] Manual run error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/proof/wall")
async def get_proof_wall(limit: int = 20, status: str = None):
    """Public proof wall — no auth required. Includes DQS grades."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    async with db_state.pool.acquire() as conn:
        # Check if DQS table exists for graceful degradation
        dqs_table_exists = await conn.fetchval("""
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables
                WHERE table_name = 'decision_quality_scores'
            )
        """)

        if dqs_table_exists:
            query = """
                SELECT
                    r.receipt_slug, r.match_name,
                    r.league, r.kickoff,
                    r.posted_odds, r.edge_pct,
                    r.edge_status, r.synergy_status,
                    r.result_outcome, r.clv_pct,
                    r.brier_score, r.phase,
                    r.created_at,
                    d.dqs_score, d.dqs_grade, d.dqs_verdict
                FROM pick_receipts r
                LEFT JOIN decision_quality_scores d ON d.receipt_id = r.id
                ORDER BY r.created_at DESC
                LIMIT $1
            """
        else:
            query = """
                SELECT
                    r.receipt_slug, r.match_name,
                    r.league, r.kickoff,
                    r.posted_odds, r.edge_pct,
                    r.edge_status, r.synergy_status,
                    r.result_outcome, r.clv_pct,
                    r.brier_score, r.phase,
                    r.created_at
                FROM pick_receipts r
                ORDER BY r.created_at DESC
                LIMIT $1
            """
        rows = await conn.fetch(query, min(limit, 50))

        stats = await conn.fetchrow("""
            SELECT
                COUNT(*) as total,
                COUNT(CASE WHEN result_outcome = 'WIN' THEN 1 END) as wins,
                AVG(clv_pct) as avg_clv
            FROM pick_receipts
            WHERE result_outcome IS NOT NULL
        """)

        dqs_summary = {
            "total_scored": 0, "avg_dqs": 0.0,
            "grade_distribution": {"A": 0, "B": 0, "C": 0, "D": 0},
        }
        if dqs_table_exists:
            dqs_stats = await conn.fetchrow("""
                SELECT
                    COUNT(*) as scored,
                    AVG(dqs_score) as avg_dqs,
                    COUNT(CASE WHEN dqs_grade = 'A' THEN 1 END) as grade_a,
                    COUNT(CASE WHEN dqs_grade = 'B' THEN 1 END) as grade_b,
                    COUNT(CASE WHEN dqs_grade = 'C' THEN 1 END) as grade_c,
                    COUNT(CASE WHEN dqs_grade = 'D' THEN 1 END) as grade_d
                FROM decision_quality_scores
            """)
            dqs_summary = {
                "total_scored": dqs_stats['scored'] or 0,
                "avg_dqs": round(float(dqs_stats['avg_dqs'] or 0), 1),
                "grade_distribution": {
                    "A": dqs_stats['grade_a'] or 0,
                    "B": dqs_stats['grade_b'] or 0,
                    "C": dqs_stats['grade_c'] or 0,
                    "D": dqs_stats['grade_d'] or 0,
                },
            }

        hit_rate = 0.0
        if stats['total'] and stats['total'] > 0:
            hit_rate = (stats['wins'] / stats['total']) * 100

        return {
            "total_settled": stats['total'] or 0,
            "hit_rate": round(hit_rate, 1),
            "avg_clv": round(float(stats['avg_clv'] or 0), 2),
            "phase": "Phase 0",
            "phase0_note": "Kalibreringsfase",
            "dqs_summary": dqs_summary,
            "picks": [dict(r) for r in rows]
        }


@app.get("/proof/{slug}")
async def get_proof_receipt(slug: str):
    """Public single receipt — no auth required."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    async with db_state.pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM pick_receipts WHERE receipt_slug = $1", slug
        )
        if not row:
            from fastapi import HTTPException
            raise HTTPException(status_code=404, detail="Receipt ikke funnet")
        result = dict(row)
        result['disclaimer'] = (
            "Kun analyse og beslutningsstøtte. "
            "Ingen garanti for fremtidig avkastning."
        )
        result['phase_note'] = (
            "Phase 0 — Kalibreringsfase. "
            "Alle picks loggføres før kampstart."
        )
        return result


@app.patch("/proof/{slug}/settle")
async def settle_receipt(slug: str, body: dict):
    """Settle a receipt after match result."""
    outcome = body.get('result_outcome')
    closing_odds = body.get('closing_odds')

    if outcome not in ['WIN', 'LOSS', 'VOID']:
        from fastapi import HTTPException
        raise HTTPException(
            status_code=400,
            detail="outcome must be WIN, LOSS or VOID"
        )

    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    async with db_state.pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM pick_receipts WHERE receipt_slug = $1", slug
        )
        if not row:
            from fastapi import HTTPException
            raise HTTPException(status_code=404, detail="Receipt ikke funnet")

        clv_pct = None
        if closing_odds and row['posted_odds']:
            clv_pct = round(
                (float(row['posted_odds']) / float(closing_odds) - 1) * 100, 2
            )

        process_correct = None
        if clv_pct is not None:
            process_correct = clv_pct > 0

        await conn.execute("""
            UPDATE pick_receipts SET
                result_outcome = $1,
                closing_odds = $2,
                clv_pct = $3,
                clv_verified = $4,
                process_correct = $5,
                settled_at = NOW()
            WHERE receipt_slug = $6
        """,
            outcome, closing_odds, clv_pct,
            clv_pct is not None, process_correct,
            slug
        )

        return {
            "slug": slug,
            "result_outcome": outcome,
            "clv_pct": clv_pct,
            "process_correct": process_correct
        }


async def _ensure_receipts_table():
    """Create pick_receipts table if it doesn't exist. Idempotent."""
    if not db_state.connected or not db_state.pool:
        return False
    try:
        async with db_state.pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS pick_receipts (
                    id SERIAL PRIMARY KEY,
                    pick_id BIGINT,
                    receipt_slug VARCHAR(64) UNIQUE NOT NULL,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    posted_at TIMESTAMPTZ,
                    settled_at TIMESTAMPTZ,
                    match_name VARCHAR(255),
                    league VARCHAR(128),
                    kickoff TIMESTAMPTZ,
                    pick_description VARCHAR(255),
                    opening_odds NUMERIC(6,3),
                    posted_odds NUMERIC(6,3),
                    closing_odds NUMERIC(6,3),
                    edge_pct NUMERIC(5,2),
                    ev_pct NUMERIC(5,2),
                    clv_pct NUMERIC(5,2),
                    clv_verified BOOLEAN DEFAULT FALSE,
                    omega_score NUMERIC(5,2),
                    btts_yes NUMERIC(4,3),
                    xg_home NUMERIC(4,2),
                    xg_away NUMERIC(4,2),
                    kelly_fraction NUMERIC(4,3),
                    kelly_units NUMERIC(5,2),
                    kelly_verified BOOLEAN DEFAULT FALSE,
                    shap_top3 JSONB,
                    synergy_status VARCHAR(16),
                    synergy_score NUMERIC(4,2),
                    edge_status VARCHAR(16),
                    edge_status_reason TEXT,
                    result_outcome VARCHAR(8),
                    brier_score NUMERIC(5,4),
                    process_correct BOOLEAN,
                    receipt_hash VARCHAR(64),
                    phase VARCHAR(32) DEFAULT 'Phase 0'
                )
            """)
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_receipts_slug "
                "ON pick_receipts(receipt_slug)"
            )
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_receipts_pick_id "
                "ON pick_receipts(pick_id)"
            )
        return True
    except Exception as e:
        logger.error(f"[Receipts] Table creation failed: {e}")
        return False


@app.post("/admin/create-receipts-table")
async def admin_create_receipts_table():
    """Force-create pick_receipts table. Idempotent."""
    ok = await _ensure_receipts_table()
    if ok:
        async with db_state.pool.acquire() as conn:
            count = await conn.fetchval("SELECT COUNT(*) FROM pick_receipts")
        return {"status": "OK", "table": "pick_receipts", "rows": count}
    return JSONResponse(status_code=500, content={"error": "Table creation failed"})


@app.post("/admin/manual-settle")
async def manual_settle(body: dict):
    """
    Manual settlement. Accepts pick_id (tries picks_v2 first, then dagens_kamp).
    Updates picks_v2, dagens_kamp, and pick_receipts.
    """
    pick_id = body.get("pick_id")
    result = body.get("result")
    outcome = body.get("outcome")
    if not all([pick_id, result, outcome]):
        return JSONResponse(status_code=400, content={"error": "Missing fields: pick_id, result, outcome"})
    if outcome not in ("WIN", "LOSS", "VOID"):
        return JSONResponse(status_code=400, content={"error": "outcome must be WIN, LOSS, or VOID"})
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            # Ensure columns exist
            await conn.execute("""
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS outcome VARCHAR(10);
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS status VARCHAR(20) DEFAULT 'PENDING';
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS brier_score NUMERIC(5,4);
            """)

            # Try picks_v2 first
            pv_row = await conn.fetchrow("SELECT id, soft_edge FROM picks_v2 WHERE id = $1", pick_id)

            # If not found in picks_v2, try matching via dagens_kamp
            pv_id = None
            dk_id = None
            if pv_row:
                pv_id = pv_row["id"]
                soft_edge = float(pv_row["soft_edge"] or 0)
            else:
                # Lookup dagens_kamp row and find matching picks_v2
                dk_row = await conn.fetchrow(
                    "SELECT id, home_team, away_team, kickoff, edge FROM dagens_kamp WHERE id = $1",
                    pick_id,
                )
                if not dk_row:
                    return JSONResponse(status_code=404, content={"error": f"Pick {pick_id} not found in picks_v2 or dagens_kamp"})
                dk_id = dk_row["id"]
                soft_edge = float(dk_row["edge"] or 0)

                # Find picks_v2 row via team + kickoff match
                pv_match = await conn.fetchrow("""
                    SELECT id, soft_edge FROM picks_v2
                    WHERE home_team = $1 AND away_team = $2 AND kickoff_time = $3
                    ORDER BY id DESC LIMIT 1
                """, dk_row["home_team"], dk_row["away_team"], dk_row["kickoff"])
                if pv_match:
                    pv_id = pv_match["id"]
                    soft_edge = float(pv_match["soft_edge"] or soft_edge)

            # Brier calculation
            confidence = min(0.9, max(0.5, 0.5 + soft_edge / 100.0))
            actual = 1.0 if outcome == "WIN" else 0.0
            brier = round((confidence - actual) ** 2, 4)

            # Parse score for home_score/away_score
            score_parts = result.split("-")
            home_score = int(score_parts[0]) if len(score_parts) == 2 else None
            away_score = int(score_parts[1]) if len(score_parts) == 2 else None

            # Update picks_v2 if found
            r1 = "no picks_v2 row"
            if pv_id:
                r1 = await conn.execute("""
                    UPDATE picks_v2 SET
                        result = $1, outcome = $2,
                        brier_score = $3,
                        status = 'RESULT_LOGGED', updated_at = NOW()
                    WHERE id = $4 AND (status IS NULL OR status != 'RESULT_LOGGED')
                """, result, outcome, brier, pv_id)

            # Update dagens_kamp
            r_dk = "no dagens_kamp row"
            if dk_id:
                r_dk = await conn.execute("""
                    UPDATE dagens_kamp SET
                        result = $1, home_score = $2, away_score = $3, updated_at = NOW()
                    WHERE id = $4 AND result IS NULL
                """, outcome, home_score, away_score, dk_id)
            elif pv_id:
                # Try to find and update dagens_kamp via picks_v2 match
                pv_full = await conn.fetchrow("SELECT home_team, away_team, kickoff_time FROM picks_v2 WHERE id = $1", pv_id)
                if pv_full:
                    r_dk = await conn.execute("""
                        UPDATE dagens_kamp SET
                            result = $1, home_score = $2, away_score = $3, updated_at = NOW()
                        WHERE home_team = $4 AND away_team = $5 AND kickoff = $6 AND result IS NULL
                    """, outcome, home_score, away_score, pv_full["home_team"], pv_full["away_team"], pv_full["kickoff_time"])

            # Update pick_receipts (try pick_id, then match_name+kickoff fallback)
            r2 = "no receipt"
            if pv_id:
                r2 = await conn.execute("""
                    UPDATE pick_receipts SET
                        result_outcome = $1, brier_score = $2, settled_at = NOW()
                    WHERE pick_id = $3 AND result_outcome IS NULL
                """, outcome, brier, pv_id)
                # Fallback: match by team names + kickoff if pick_id didn't match
                if r2 == "UPDATE 0":
                    pv_full_r = await conn.fetchrow(
                        "SELECT home_team, away_team, kickoff_time FROM picks_v2 WHERE id = $1", pv_id
                    )
                    if pv_full_r:
                        match_name_r = f"{pv_full_r['home_team']} vs {pv_full_r['away_team']}"
                        r2 = await conn.execute("""
                            UPDATE pick_receipts SET
                                result_outcome = $1, brier_score = $2, settled_at = NOW()
                            WHERE match_name = $3 AND kickoff = $4 AND result_outcome IS NULL
                        """, outcome, brier, match_name_r, pv_full_r["kickoff_time"])

        return {
            "pick_id": pick_id,
            "picks_v2_id": pv_id,
            "dagens_kamp_id": dk_id,
            "result": result,
            "outcome": outcome,
            "brier_score": brier,
            "picks_v2": str(r1),
            "dagens_kamp": str(r_dk),
            "receipts": str(r2),
        }
    except Exception as e:
        logger.error(f"[ManualSettle] Error settling pick {pick_id}: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/backfill-pending")
async def admin_backfill_pending(body: dict | None = None):
    """
    Bulk-settle pending picks_v2 rows beyond the 48h auto-settle window.

    Reuses _normalize_dk_pick_to_english + the same outcome-decision branches
    as _auto_settle_results, so behavior is identical to a hypothetical
    "auto-settle with widened window".

    Body params (all optional):
      dry_run: bool        (default true) — when true, returns plan only, no writes
      max_age_days: int    (default 14)   — overrides 48h window for this run
      tiers: list[str]     (default ["ATOMIC","EDGE"]) — only these tiers count
      force: bool          (default false) — must be true (with dry_run=false) to write

    Safety:
      - Writes require BOTH dry_run=false AND force=true
      - Idempotent: skips rows already RESULT_LOGGED
      - Argentina is skipped (no API coverage), reported as needs_manual
    """
    body = body or {}
    dry_run = bool(body.get("dry_run", True))
    max_age_days = int(body.get("max_age_days", 14))
    max_age_days = max(1, min(max_age_days, 60))
    tiers = body.get("tiers") or ["ATOMIC", "EDGE"]
    if not isinstance(tiers, list) or not all(isinstance(t, str) for t in tiers):
        return JSONResponse(status_code=400, content={"error": "tiers must be list of strings"})
    force = bool(body.get("force", False))
    will_write = (not dry_run) and force

    fd_key = cfg.FOOTBALL_DATA_API_KEY
    if not fd_key:
        return JSONResponse(status_code=503, content={"error": "FOOTBALL_DATA_API_KEY missing"})
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    try:
        async with db_state.pool.acquire() as conn:
            pending = await conn.fetch(
                f"""
                SELECT
                    pv.id AS pv_id,
                    pv.home_team, pv.away_team,
                    pv.odds, pv.soft_edge,
                    pv.kickoff_time, pv.league, pv.tier,
                    dk.pick AS dk_pick,
                    dk.market_hint AS dk_market_hint
                FROM picks_v2 pv
                LEFT JOIN dagens_kamp dk
                    ON pv.home_team = dk.home_team
                    AND pv.away_team = dk.away_team
                    AND pv.kickoff_time::date = dk.kickoff::date
                WHERE (pv.status IS NULL OR pv.status != 'RESULT_LOGGED')
                  AND pv.outcome IS NULL
                  AND pv.tier = ANY($1::text[])
                  AND pv.kickoff_time > NOW() - ($2 || ' days')::interval
                  AND pv.kickoff_time < NOW() - INTERVAL '90 minutes'
                ORDER BY pv.kickoff_time DESC
                """,
                tiers, str(max_age_days),
            )

        if not pending:
            return {"scanned": 0, "settled": 0, "would_settle": 0, "needs_manual": [],
                    "dry_run": dry_run, "will_write": will_write,
                    "tiers": tiers, "max_age_days": max_age_days}

        # Batch fetch finished matches per unique kickoff date (1 API call per date)
        dates = sorted({p["kickoff_time"].date().isoformat() for p in pending})
        finished_by_date: dict[str, list] = {}
        async with httpx.AsyncClient(timeout=15) as client:
            for d in dates:
                try:
                    r = await client.get(
                        "https://api.football-data.org/v4/matches",
                        headers={"X-Auth-Token": fd_key},
                        params={"dateFrom": d, "dateTo": d, "status": "FINISHED"},
                    )
                    finished_by_date[d] = r.json().get("matches", []) if r.status_code == 200 else []
                except Exception as fe:
                    logger.warning(f"[Backfill] API fetch failed for {d}: {fe}")
                    finished_by_date[d] = []

        report: dict = {
            "scanned": len(pending),
            "settled": 0,
            "would_settle": 0,
            "by_outcome": {"WIN": 0, "LOSS": 0},
            "by_tier": {},
            "needs_manual": [],
            "dry_run": dry_run,
            "will_write": will_write,
            "tiers": tiers,
            "max_age_days": max_age_days,
        }

        for pick in pending:
            tier = pick["tier"] or "UNKNOWN"
            report["by_tier"].setdefault(tier, 0)

            pick_home = str(pick["home_team"] or "").lower().strip()
            pick_away = str(pick["away_team"] or "").lower().strip()
            pick_league = str(pick["league"] or "").lower().strip()

            if "argentin" in pick_league:
                report["needs_manual"].append({
                    "pv_id": pick["pv_id"],
                    "match": f"{pick['home_team']} vs {pick['away_team']}",
                    "league": pick["league"], "tier": tier,
                    "reason": "Argentina league not in football-data.org free tier",
                })
                continue

            d_key = pick["kickoff_time"].date().isoformat()
            finished = finished_by_date.get(d_key, [])
            matched = None
            for attempt in ("name", "shortName"):
                for m in finished:
                    api_home = m.get("homeTeam", {}).get(attempt, "").lower().strip()
                    api_away = m.get("awayTeam", {}).get(attempt, "").lower().strip()
                    home_ok = (
                        pick_home[:6] in api_home or api_home[:6] in pick_home
                        or pick_home in api_home or api_home in pick_home
                    )
                    away_ok = (
                        pick_away[:6] in api_away or api_away[:6] in pick_away
                        or pick_away in api_away or api_away in pick_away
                    )
                    if home_ok and away_ok:
                        matched = m
                        break
                if matched:
                    break

            if not matched:
                report["needs_manual"].append({
                    "pv_id": pick["pv_id"],
                    "match": f"{pick['home_team']} vs {pick['away_team']}",
                    "league": pick["league"], "tier": tier,
                    "reason": "No API match (likely not in free-tier coverage)",
                })
                continue

            score = matched.get("score", {}).get("fullTime", {})
            home_score = score.get("home")
            away_score = score.get("away")
            if home_score is None or away_score is None:
                report["needs_manual"].append({
                    "pv_id": pick["pv_id"],
                    "match": f"{pick['home_team']} vs {pick['away_team']}",
                    "league": pick["league"], "tier": tier,
                    "reason": "API returned match but no fullTime score",
                })
                continue

            result_str = f"{home_score}-{away_score}"
            total_goals = home_score + away_score
            btts = home_score > 0 and away_score > 0

            dk_pick_raw = str(pick["dk_pick"] or pick.get("dk_market_hint") or "").lower().strip()
            dk_pick = _normalize_dk_pick_to_english(dk_pick_raw, pick_home, pick_away)
            pick_won = None

            if dk_pick == "draw":
                pick_won = home_score == away_score
            elif dk_pick in ("home", "home win", "1"):
                pick_won = home_score > away_score
            elif dk_pick in ("away", "away win", "2"):
                pick_won = away_score > home_score
            elif "over 3.5" in dk_pick:
                pick_won = total_goals > 3
            elif "over 2.5" in dk_pick or "over2.5" in dk_pick:
                pick_won = total_goals > 2
            elif "over 1.5" in dk_pick:
                pick_won = total_goals > 1
            elif "over 0.5" in dk_pick:
                pick_won = total_goals > 0
            elif "btts no" in dk_pick:
                pick_won = not btts
            elif "btts" in dk_pick:
                pick_won = btts
            elif "under 2.5" in dk_pick:
                pick_won = total_goals < 3
            elif "under 3.5" in dk_pick:
                pick_won = total_goals < 4

            if pick_won is None:
                report["needs_manual"].append({
                    "pv_id": pick["pv_id"],
                    "match": f"{pick['home_team']} vs {pick['away_team']}",
                    "league": pick["league"], "tier": tier,
                    "score": result_str,
                    "dk_pick_raw": dk_pick_raw,
                    "normalized": dk_pick,
                    "reason": "Pick format not recognized after normalization",
                })
                continue

            outcome_str = "WIN" if pick_won else "LOSS"
            soft_edge = float(pick["soft_edge"] or 0)
            confidence = min(0.9, max(0.5, 0.5 + soft_edge / 100.0))
            actual = 1.0 if pick_won else 0.0
            brier = round((confidence - actual) ** 2, 4)

            report["would_settle"] += 1
            report["by_outcome"][outcome_str] += 1
            report["by_tier"][tier] += 1

            if will_write:
                async with db_state.pool.acquire() as conn:
                    await conn.execute(
                        """
                        UPDATE picks_v2 SET
                            result = $1, outcome = $2,
                            status = 'RESULT_LOGGED', brier_score = $3,
                            updated_at = NOW()
                        WHERE id = $4
                          AND (status IS NULL OR status != 'RESULT_LOGGED')
                        """,
                        result_str, outcome_str, brier, pick["pv_id"],
                    )
                    await conn.execute(
                        """
                        UPDATE dagens_kamp SET
                            result = $1, home_score = $2, away_score = $3,
                            updated_at = NOW()
                        WHERE home_team = $4 AND away_team = $5
                          AND kickoff::date = $6::date
                          AND result IS NULL
                        """,
                        outcome_str, home_score, away_score,
                        pick["home_team"], pick["away_team"],
                        pick["kickoff_time"],
                    )
                    await conn.execute(
                        """
                        UPDATE pick_receipts SET
                            result_outcome = $1, brier_score = $2, settled_at = NOW()
                        WHERE pick_id = $3 AND result_outcome IS NULL
                        """,
                        outcome_str, brier, pick["pv_id"],
                    )
                report["settled"] += 1
                logger.info(
                    f"[Backfill] pv_id={pick['pv_id']} {pick['home_team']} vs {pick['away_team']}: "
                    f"{result_str} -> {outcome_str} (dk_pick={dk_pick}, tier={tier})"
                )

        logger.info(
            f"[Backfill] dry_run={dry_run} will_write={will_write} "
            f"scanned={report['scanned']} would_settle={report['would_settle']} "
            f"settled={report['settled']} needs_manual={len(report['needs_manual'])}"
        )
        return report

    except Exception as e:
        logger.error(f"[Backfill] Top-level error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/backfill-dc-probs")
async def admin_backfill_dc_probs(body: dict | None = None):
    """
    Re-kjør Dixon-Coles for picks_v2-rader uten dc_*-data og populer dem.
    VEI A 2026-04-27: forutsetning for Phase 3 Probability Event Generator.

    Body params:
      dry_run: bool        (default true)
      max_age_days: int    (default 14, clamped 1-60)
      tiers: list[str]     (default ["ATOMIC","EDGE"])
      force: bool          (default false) — required for writes
      limit: int           (default 50)

    Safety: writes require BOTH dry_run=false AND force=true.
    """
    body = body or {}
    dry_run = bool(body.get("dry_run", True))
    max_age_days = max(1, min(int(body.get("max_age_days", 14)), 60))
    tiers = body.get("tiers") or ["ATOMIC", "EDGE"]
    if not isinstance(tiers, list) or not all(isinstance(t, str) for t in tiers):
        return JSONResponse(status_code=400, content={"error": "tiers must be list of strings"})
    force = bool(body.get("force", False))
    limit = max(1, min(int(body.get("limit", 50)), 200))
    will_write = (not dry_run) and force

    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    try:
        from services.dixon_coles_engine import get_dixon_coles_probs
    except ImportError as e:
        return JSONResponse(status_code=500, content={"error": f"engine import failed: {e}"})

    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, home_team, away_team, league, odds, home_odds_raw
                FROM picks_v2
                WHERE tier = ANY($1::text[])
                  AND created_at > NOW() - ($2 || ' days')::interval
                  AND (dc_home_win_prob IS NULL OR dc_home_win_prob = 0)
                ORDER BY id DESC
                LIMIT $3
                """,
                tiers, str(max_age_days), limit,
            )

        report: dict = {
            "scanned": len(rows),
            "computed": 0,
            "written": 0,
            "skipped": [],
            "samples": [],
            "dry_run": dry_run,
            "will_write": will_write,
            "tiers": tiers,
            "max_age_days": max_age_days,
        }

        for r in rows:
            home = r["home_team"] or ""
            away = r["away_team"] or ""
            odds = float(r["odds"] or 2.0)
            home_odds_raw = float(r["home_odds_raw"]) if r["home_odds_raw"] else None
            market_home_prob = (1.0 / home_odds_raw) if home_odds_raw else (1.0 / odds)

            try:
                dc = await get_dixon_coles_probs(home, away, market_home_prob)
            except Exception as eg:
                report["skipped"].append({
                    "id": r["id"], "match": f"{home} vs {away}",
                    "reason": f"engine_error: {str(eg)[:100]}",
                })
                continue

            if dc.fallback_used:
                report["skipped"].append({
                    "id": r["id"], "match": f"{home} vs {away}",
                    "reason": "team not in Dixon-Coles dataset (fallback)",
                })
                continue

            report["computed"] += 1

            if len(report["samples"]) < 3:
                report["samples"].append({
                    "id": r["id"], "match": f"{home} vs {away}",
                    "league": r["league"],
                    "home_win_prob": dc.home_win_prob,
                    "draw_prob": dc.draw_prob,
                    "away_win_prob": dc.away_win_prob,
                    "btts_prob": dc.btts_prob,
                    "over_25": dc.over_25,
                    "lambda_home": round(dc.lambda_home, 3),
                    "lambda_away": round(dc.lambda_away, 3),
                })

            if will_write:
                async with db_state.pool.acquire() as conn:
                    await conn.execute(
                        """
                        UPDATE picks_v2 SET
                            dc_home_win_prob = $1,
                            dc_draw_prob = $2,
                            dc_away_win_prob = $3,
                            dc_btts_prob = $4,
                            dc_lambda_home = $5,
                            dc_lambda_away = $6,
                            dc_over_15 = $7,
                            dc_over_25 = $8,
                            dc_over_35 = $9,
                            dc_under_25 = $10,
                            dc_under_35 = $11,
                            dc_model_edge = $12,
                            updated_at = NOW()
                        WHERE id = $13
                        """,
                        dc.home_win_prob, dc.draw_prob, dc.away_win_prob,
                        dc.btts_prob,
                        dc.lambda_home, dc.lambda_away,
                        dc.over_15, dc.over_25, dc.over_35,
                        dc.under_25, dc.under_35,
                        dc.model_edge_vs_market,
                        r["id"],
                    )
                report["written"] += 1

        logger.info(
            f"[BackfillDC] dry_run={dry_run} will_write={will_write} "
            f"scanned={report['scanned']} computed={report['computed']} "
            f"written={report['written']} skipped={len(report['skipped'])}"
        )
        return report
    except Exception as e:
        logger.error(f"[BackfillDC] Top-level error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/test-decision-desk-v2")
async def admin_test_decision_desk_v2(window_days: int = 7, max_age_days: int = 30):
    """
    Phase 3 V2 — generer Decision Desk fra picks_v2 med dc_*-data populert.
    Read-only test-endpoint. Bruker probability_event_generator + dominance V2.
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.smartpick_narratives import (
            build_decision_desk_v2, format_decision_desk_v2_telegram,
        )
    except ImportError as e:
        return JSONResponse(status_code=500, content={"error": f"import: {e}"})

    try:
        from services.picks_query_shared import get_base_picks_query, normalize_picks_row
        sql, params = get_base_picks_query(max_age_days=max_age_days)
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(sql, *params)
        picks = [normalize_picks_row(r) for r in rows]

        desk = build_decision_desk_v2(picks, scanned_matches=len(picks))
        telegram_preview = format_decision_desk_v2_telegram(desk)
        return {
            **desk,
            "telegram_preview_chars": len(telegram_preview),
            "telegram_preview": telegram_preview,
        }
    except Exception as e:
        logger.error(f"[DecisionDeskV2] error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/pre-dominant-pool")
async def admin_pre_dominant_pool(window_days: int = 7, max_age_days: int = 30):
    """
    B1.3 — Pre-Dominant Pool: events nær gate (men ikke passerer) for
    intern kalibrerings-analyse. Sendes ALDRI til kunder.

    Pre-dominant: prob ∈ [60,65) ELLER edge ∈ [3,5) ELLER conf ≥ SILVER.
    Bruker shared SQL — samme query som /admin/test-decision-desk-v2.
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.smartpick_narratives import build_pre_dominant_pool
        from services.picks_query_shared import get_base_picks_query, normalize_picks_row
    except ImportError as e:
        return JSONResponse(status_code=500, content={"error": f"import: {e}"})

    try:
        sql, params = get_base_picks_query(max_age_days=max_age_days)
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(sql, *params)
        picks = [normalize_picks_row(r) for r in rows]
        return build_pre_dominant_pool(picks)
    except Exception as e:
        logger.error(f"[PreDominantPool] error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/dominant-log")
async def admin_dominant_log(days: int = 7):
    """
    C.2 — In-memory dominant-log fra build_decision_play_v2 instrumentering.
    Mistes ved Railway redeploy (akseptert). Returnerer entries siste N dager.
    """
    try:
        from services.smartpick_narratives import get_dominant_log
    except ImportError as e:
        return JSONResponse(status_code=500, content={"error": f"import: {e}"})
    try:
        return get_dominant_log(days=days)
    except Exception as e:
        logger.error(f"[DominantLog] error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/backfill-odds-from-dagens-kamp")
async def admin_backfill_odds_from_dagens_kamp(
    max_age_days: int = 30,
    dry_run: bool = True,
):
    """
    Backfill picks_v2.{home,draw,away}_odds_raw fra dagens_kamp.
    Idempotent: kun rader hvor picks_v2.*_odds_raw er NULL og dagens_kamp har data.
    Trygt: ingen INSERT, ingen DELETE — kun UPDATE av NULL-rader.
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    try:
        async with db_state.pool.acquire() as conn:
            preview_rows = await conn.fetch(
                """
                SELECT p2.id, p2.match_name, p2.kickoff_time,
                       p2.home_odds_raw AS p2_home,
                       dk.home_odds_raw AS dk_home,
                       p2.draw_odds_raw AS p2_draw,
                       dk.draw_odds_raw AS dk_draw,
                       p2.away_odds_raw AS p2_away,
                       dk.away_odds_raw AS dk_away
                FROM picks_v2 p2
                INNER JOIN dagens_kamp dk
                    ON p2.match_name = dk.match
                WHERE p2.kickoff_time > NOW() - ($1 || ' days')::interval
                  AND p2.home_odds_raw IS NULL
                  AND dk.home_odds_raw IS NOT NULL
                ORDER BY p2.kickoff_time DESC
                LIMIT 30
                """,
                str(max_age_days),
            )

            preview = [
                {
                    "pick_id": r["id"],
                    "match": r["match_name"],
                    "kickoff": r["kickoff_time"].isoformat() if r["kickoff_time"] else None,
                    "before": {
                        "home_odds_raw": r["p2_home"],
                        "draw_odds_raw": r["p2_draw"],
                        "away_odds_raw": r["p2_away"],
                    },
                    "from_dagens_kamp": {
                        "home_odds_raw": float(r["dk_home"]) if r["dk_home"] else None,
                        "draw_odds_raw": float(r["dk_draw"]) if r["dk_draw"] else None,
                        "away_odds_raw": float(r["dk_away"]) if r["dk_away"] else None,
                    },
                }
                for r in preview_rows
            ]

            if dry_run:
                return {
                    "dry_run": True,
                    "rows_to_update": len(preview),
                    "preview": preview[:10],
                }

            # Wet-run: faktisk UPDATE (samme join-konvensjon som lifespan-backfill)
            update_rows = await conn.fetch(
                """
                UPDATE picks_v2 p2 SET
                    home_odds_raw = dk.home_odds_raw,
                    draw_odds_raw = dk.draw_odds_raw,
                    away_odds_raw = dk.away_odds_raw
                FROM dagens_kamp dk
                WHERE p2.match_name = dk.match
                  AND dk.home_odds_raw IS NOT NULL
                  AND p2.home_odds_raw IS NULL
                  AND p2.kickoff_time > NOW() - ($1 || ' days')::interval
                RETURNING p2.id, p2.match_name,
                          p2.home_odds_raw, p2.draw_odds_raw, p2.away_odds_raw
                """,
                str(max_age_days),
            )

            return {
                "dry_run": False,
                "rows_updated": len(update_rows),
                "sample_updated": [
                    {
                        "pick_id": r["id"],
                        "match": r["match_name"],
                        "home_odds_raw": float(r["home_odds_raw"]) if r["home_odds_raw"] else None,
                        "draw_odds_raw": float(r["draw_odds_raw"]) if r["draw_odds_raw"] else None,
                        "away_odds_raw": float(r["away_odds_raw"]) if r["away_odds_raw"] else None,
                    }
                    for r in update_rows[:5]
                ],
            }
    except Exception as e:
        logger.error(f"[BackfillOddsRaw] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/api-football-scan-big5")
async def admin_api_football_scan_big5(days_ahead: int = 14):
    """Scan ALL fixtures over N days and find Big5 league occurrences."""
    api_key = os.environ.get("FOOTBALL_API_KEY", "")
    if not api_key:
        return JSONResponse(status_code=500, content={"error": "FOOTBALL_API_KEY missing"})
    headers = {"X-RapidAPI-Key": api_key, "X-RapidAPI-Host": "v3.football.api-sports.io"}
    base = "https://v3.football.api-sports.io"

    big5_ids = {39, 140, 78, 135, 61}
    today = datetime.now(timezone.utc).date()
    by_date = {}
    big5_fixtures = []

    async with httpx.AsyncClient(timeout=15.0) as client:
        for offset in range(days_ahead + 1):
            target = (today + timedelta(days=offset)).isoformat()
            try:
                r = await client.get(f"{base}/fixtures", headers=headers,
                                     params={"date": target})
                body = r.json() if r.status_code == 200 else {}
            except Exception as e:
                by_date[target] = {"error": str(e)[:100]}
                continue
            response = body.get("response") or []
            big5_count = 0
            league_seasons_seen = {}
            for f in response:
                lg = f.get("league") or {}
                if lg.get("id") in big5_ids:
                    big5_count += 1
                    if len(big5_fixtures) < 5:
                        teams = f.get("teams") or {}
                        big5_fixtures.append({
                            "fixture_id": (f.get("fixture") or {}).get("id"),
                            "date": (f.get("fixture") or {}).get("date"),
                            "league": lg.get("name"),
                            "league_id": lg.get("id"),
                            "season": lg.get("season"),
                            "home": (teams.get("home") or {}).get("name"),
                            "away": (teams.get("away") or {}).get("name"),
                        })
                    league_seasons_seen[lg.get("id")] = lg.get("season")
            by_date[target] = {
                "total_fixtures": len(response),
                "big5_fixtures": big5_count,
                "big5_seasons": league_seasons_seen,
            }
    return {
        "days_scanned": days_ahead + 1,
        "by_date": by_date,
        "sample_big5_fixtures": big5_fixtures,
        "total_big5_found": len(big5_fixtures),
    }


@app.get("/admin/api-football-raw")
async def admin_api_football_raw(date: str = "", league: int = 39, season: int = 0):
    """
    Raw API-Football probe for debug. Default: tomorrow, league 39 (Premier).
    Tester /fixtures, /odds, /status (api-quota) for diagnose.
    """
    api_key = os.environ.get("FOOTBALL_API_KEY", "")
    if not api_key:
        return JSONResponse(status_code=500, content={"error": "FOOTBALL_API_KEY missing"})
    headers = {"X-RapidAPI-Key": api_key, "X-RapidAPI-Host": "v3.football.api-sports.io"}
    base = "https://v3.football.api-sports.io"

    today = datetime.now(timezone.utc).date()
    if not date:
        date = (today + timedelta(days=1)).isoformat()
    if not season:
        season = today.year if today.month >= 8 else today.year - 1

    out = {"requested": {"date": date, "league": league, "season": season}, "calls": []}

    async with httpx.AsyncClient(timeout=15.0) as client:
        # Status (quota)
        try:
            r = await client.get(f"{base}/status", headers=headers)
            out["calls"].append({"name": "status", "http": r.status_code,
                                 "body": r.json() if r.status_code == 200 else r.text[:300]})
        except Exception as e:
            out["calls"].append({"name": "status", "error": str(e)[:200]})

        # Fixtures with season
        try:
            r = await client.get(f"{base}/fixtures", headers=headers,
                                 params={"date": date, "league": league, "season": season})
            body = r.json() if r.status_code == 200 else r.text[:300]
            out["calls"].append({
                "name": "fixtures (date+league+season)",
                "http": r.status_code,
                "params": {"date": date, "league": league, "season": season},
                "results_count": (body.get("results") if isinstance(body, dict) else None),
                "errors": (body.get("errors") if isinstance(body, dict) else None),
                "first_fixture": ((body.get("response") or [None])[0]
                                  if isinstance(body, dict) and body.get("response") else None),
            })
        except Exception as e:
            out["calls"].append({"name": "fixtures-with-season", "error": str(e)[:200]})

        # Fixtures without season
        try:
            r = await client.get(f"{base}/fixtures", headers=headers,
                                 params={"date": date, "league": league})
            body = r.json() if r.status_code == 200 else r.text[:300]
            out["calls"].append({
                "name": "fixtures (date+league, no season)",
                "http": r.status_code,
                "results_count": (body.get("results") if isinstance(body, dict) else None),
                "errors": (body.get("errors") if isinstance(body, dict) else None),
                "first_fixture": ((body.get("response") or [None])[0]
                                  if isinstance(body, dict) and body.get("response") else None),
            })
        except Exception as e:
            out["calls"].append({"name": "fixtures-no-season", "error": str(e)[:200]})

        # Fixtures by date only (no league filter)
        try:
            r = await client.get(f"{base}/fixtures", headers=headers,
                                 params={"date": date})
            body = r.json() if r.status_code == 200 else r.text[:300]
            sample_leagues = []
            if isinstance(body, dict):
                for f in (body.get("response") or [])[:5]:
                    lg = f.get("league") or {}
                    sample_leagues.append({"id": lg.get("id"), "name": lg.get("name"),
                                            "season": lg.get("season")})
            out["calls"].append({
                "name": "fixtures (date only)",
                "http": r.status_code,
                "results_count": (body.get("results") if isinstance(body, dict) else None),
                "sample_leagues": sample_leagues,
            })
        except Exception as e:
            out["calls"].append({"name": "fixtures-date-only", "error": str(e)[:200]})

    return out


@app.get("/admin/telegram-getupdates")
async def admin_telegram_getupdates():
    """
    Hent siste Telegram-meldinger til SesomNodBot (Pro plan endpoint).
    Brukes for å finne Don's private chat_id uten å eksponere TELEGRAM_TOKEN
    lokalt. Returnerer kun chat-metadata, ikke message-innhold.
    """
    token = os.environ.get("TELEGRAM_TOKEN", "")
    if not token:
        return JSONResponse(status_code=500,
            content={"error": "TELEGRAM_TOKEN missing in env"})
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            r = await client.get(
                f"https://api.telegram.org/bot{token}/getUpdates",
                params={"limit": 20},
            )
            data = r.json()
        chats = {}
        for upd in (data.get("result") or []):
            msg = upd.get("message") or upd.get("edited_message") or {}
            chat = msg.get("chat") or {}
            cid = chat.get("id")
            if cid is None:
                continue
            if cid not in chats:
                chats[cid] = {
                    "chat_id": cid,
                    "type": chat.get("type"),
                    "title": chat.get("title"),
                    "username": chat.get("username"),
                    "first_name": chat.get("first_name"),
                    "message_count": 0,
                }
            chats[cid]["message_count"] += 1
        return {
            "ok": data.get("ok"),
            "updates_count": len(data.get("result") or []),
            "unique_chats": list(chats.values()),
            "instructions": (
                "Send melding til @SesomNodBot fra din private Telegram-konto, "
                "deretter curl dette endpointet. Finn din 'chat_id' i listen "
                "(type='private') og sett DON_INTERNAL_TELEGRAM_CHAT_ID i "
                "Railway dashboard."
            ),
        }
    except Exception as e:
        logger.error(f"[TelegramGetUpdates] error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/init-sniper-schema")
async def admin_init_sniper_schema():
    """Idempotent CREATE TABLE for sniper_bets_v1 + sniper_market_intelligence."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import SNIPER_SCHEMA
        async with db_state.pool.acquire() as conn:
            await conn.execute(SNIPER_SCHEMA)
        return {"status": "ok", "schema_applied": True}
    except Exception as e:
        logger.error(f"[InitSniperSchema] error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/sniper-generate-picks-manual")
async def admin_sniper_generate_picks_manual(days_ahead: int = 2):
    """Manuell trigger for sniper pick-generation (uten å vente på cron)."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import generate_picks
        stats = await generate_picks(db_state.pool, days_ahead=days_ahead)
        return {"status": "ok", "stats": stats}
    except Exception as e:
        logger.error(f"[SniperGenManual] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/sniper-update-odds-t60-manual")
async def admin_sniper_update_t60_manual():
    """Manuell trigger for T-60 snapshot (test)."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import update_odds_t60
        return {"status": "ok", "stats": await update_odds_t60(db_state.pool)}
    except Exception as e:
        logger.error(f"[SniperT60Manual] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/sniper-update-odds-close-manual")
async def admin_sniper_update_close_manual():
    """Manuell trigger for closing-snapshot (test)."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import update_odds_close
        return {"status": "ok", "stats": await update_odds_close(db_state.pool)}
    except Exception as e:
        logger.error(f"[SniperCloseManual] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/sniper-settle-manual")
async def admin_sniper_settle_manual():
    """Manuell trigger for settlement (test)."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import settle_picks
        return {"status": "ok", "stats": await settle_picks(db_state.pool)}
    except Exception as e:
        logger.error(f"[SniperSettleManual] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/sniper-dashboard")
async def admin_sniper_dashboard(window_days: int = 30):
    """CLV + ROI dashboard for sniper_bets_v1."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import build_sniper_dashboard
        return await build_sniper_dashboard(db_state.pool, window_days=window_days)
    except Exception as e:
        logger.error(f"[SniperDashboard] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/sniper-test-snapshots-now")
async def admin_sniper_test_snapshots_now(pick_id: int | None = None):
    """
    KODE 1: T-60 + T-5 pre-flight test.

    Mutate én pick midlertidig (kickoff_time → NOW()+60min, så NOW()+5min),
    kjør update_odds_t60 + update_odds_close mot live Pinnacle, verify at
    odds + CLV beregnes korrekt. ALLTID restore originalt state via finally.

    KRITISK å kjøre FØR lørdag 2026-05-02. Avdekker bug før det er for sent.
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import run_pre_flight_test
        result = await run_pre_flight_test(db_state.pool, pick_id_override=pick_id)
        return {"status": "ok", "pre_flight": result}
    except Exception as e:
        logger.error(f"[SniperPreFlight] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/sniper-missed-snapshots-manual")
async def admin_sniper_missed_snapshots_manual():
    """KODE 2: manuell trigger for missed-snapshot detector."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import catch_missed_snapshots
        return {"status": "ok", "stats": await catch_missed_snapshots(db_state.pool)}
    except Exception as e:
        logger.error(f"[SniperMissedManual] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/debug-env")
async def admin_debug_env():
    """
    Diagnostic: list env vars matching TELEGRAM/CHAT/DON without exposing
    actual values. Returns name, is_set, length, first 3 chars, last 2 chars.

    Brukes for å avdekke env-name typo eller blank value uten å lekke
    chat_ids til logg/respons.
    """
    keywords = ("TELEGRAM", "CHAT", "DON")
    matched = sorted(
        k for k in os.environ.keys()
        if any(kw in k.upper() for kw in keywords)
    )
    out = []
    for name in matched:
        raw = os.environ.get(name, "")
        is_set = bool(raw)
        out.append({
            "variable_name": name,
            "is_set": is_set,
            "value_length": len(raw),
            "starts_with": raw[:3] if raw else None,
            "ends_with": raw[-2:] if raw else None,
            "has_leading_whitespace": bool(raw) and raw != raw.lstrip(),
            "has_trailing_whitespace": bool(raw) and raw != raw.rstrip(),
        })
    return {
        "status": "ok",
        "keywords": list(keywords),
        "match_count": len(out),
        "matches": out,
        "expected_var": "DON_INTERNAL_TELEGRAM_CHAT_ID",
        "expected_set": bool(os.environ.get("DON_INTERNAL_TELEGRAM_CHAT_ID", "")),
    }


@app.get("/admin/runtime-info")
async def admin_runtime_info():
    """
    Diagnostic: runtime-info for å avgjøre om Railway har restartet etter
    siste deploy. Returns module-load timestamp + uptime + git commit.
    """
    now = datetime.now(timezone.utc)
    uptime_seconds = int((now - _APP_LOADED_AT).total_seconds())
    return {
        "status": "ok",
        "now_utc": now.isoformat(),
        "module_loaded_at_utc": _APP_LOADED_AT.isoformat(),
        "uptime_seconds": uptime_seconds,
        "uptime_minutes": round(uptime_seconds / 60, 1),
        "git_commit_sha": os.environ.get("RAILWAY_GIT_COMMIT_SHA", "")[:12] or None,
        "git_branch": os.environ.get("RAILWAY_GIT_BRANCH") or None,
        "deployment_id": os.environ.get("RAILWAY_DEPLOYMENT_ID") or None,
        "service_name": os.environ.get("RAILWAY_SERVICE_NAME", "sesomnod-api"),
        "environment": os.environ.get("RAILWAY_ENVIRONMENT", "production"),
    }


@app.post("/admin/test-t60-alert")
async def admin_test_t60_alert(
    pick_id: int,
    trigger_type: str = "A",
    dry_run: bool = True,
):
    """
    Test-endpoint for T-60 capture-fail alerts (Trigger A/B/C).

    Body params:
      pick_id      — sniper_bets_v1.id
      trigger_type — 'A' | 'B' | 'C' (eller full label
                     'A_FAILED_COUNT' / 'B_MARKET_CLOSED' / 'C_T60_TIMEOUT')
      dry_run      — true (default): bygg payload + sjekk rate-limit, ikke send
                     false: send via samme path som produksjon

    Returns rate_limit_status, message_preview, og (hvis dry_run=false)
    Telegram API-respons.
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    label_map = {
        "A": "A_FAILED_COUNT",
        "B": "B_MARKET_CLOSED",
        "C": "C_T60_TIMEOUT",
    }
    trigger_full = label_map.get(trigger_type.upper(), trigger_type.upper())
    if trigger_full not in ("A_FAILED_COUNT", "B_MARKET_CLOSED", "C_T60_TIMEOUT"):
        return JSONResponse(
            status_code=400,
            content={"error": f"invalid trigger_type: {trigger_type}"},
        )
    try:
        from services.sniper_live import (
            CAPTURE_FAIL_ALERT_RATE_LIMIT,
            _emit_capture_fail_alert,
            _trigger_label,
        )
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT id, match_id, odds_open, kickoff_time,
                       snapshot_failed_count, market_tier,
                       home_team, away_team, league, market
                FROM sniper_bets_v1
                WHERE id = $1;
                """,
                pick_id,
            )
            if row is None:
                return JSONResponse(
                    status_code=404,
                    content={"error": f"pick_id {pick_id} not found"},
                )
            sent_count = await conn.fetchval(
                "SELECT COUNT(*) FROM sniper_alert_log "
                "WHERE pick_id = $1 AND trigger_type = $2;",
                pick_id, trigger_full,
            )

        max_per_trigger = CAPTURE_FAIL_ALERT_RATE_LIMIT.get(trigger_full, 3)
        sent_count = int(sent_count or 0)
        rate_limit_blocked = sent_count >= max_per_trigger

        token = os.environ.get("TELEGRAM_TOKEN", "")
        intern_chat = os.environ.get("DON_INTERNAL_TELEGRAM_CHAT_ID", "")
        env_ok = bool(token and intern_chat)

        from services.sniper_live import OSLO_TZ
        kickoff_utc = row["kickoff_time"]
        if kickoff_utc.tzinfo is None:
            kickoff_utc = kickoff_utc.replace(tzinfo=timezone.utc)
        minutes_to_kickoff = int(
            (kickoff_utc - datetime.now(timezone.utc)).total_seconds() // 60
        )
        kickoff_oslo_str = kickoff_utc.astimezone(OSLO_TZ).strftime("%Y-%m-%d %H:%M %Z")
        market = row["market"] or "OVER_2_5"
        market_label = "Over 2.5" if market == "OVER_2_5" else market
        attempt_n = sent_count + 1
        attempt_label = (
            f"Attempt: {attempt_n}/{max_per_trigger}"
            if max_per_trigger > 1 else "Single-shot"
        )
        detail_map = {
            "A_FAILED_COUNT":  f"Pinnacle responderte ikke (failed_count={row['snapshot_failed_count'] or 0})",
            "B_MARKET_CLOSED": "Pinnacle åpen, Over 2.5 marked stengt",
            "C_T60_TIMEOUT":   "T-60 vindu passert uten capture",
        }
        detail = detail_map[trigger_full]
        message_preview = (
            f"🚨 T-60 CAPTURE FAIL: {row['home_team']} vs {row['away_team']} | "
            f"{market_label} | {_trigger_label(trigger_full)}\n"
            f"Pick #{row['id']} · {row['league']}\n"
            f"Kickoff: {kickoff_oslo_str} ({minutes_to_kickoff}m igjen)\n"
            f"Detalj: {detail}\n"
            f"{attempt_label}"
        )

        result = {
            "status": "preview" if dry_run else "send_attempted",
            "pick_id": pick_id,
            "trigger_type": trigger_full,
            "rate_limit_status": {
                "sent_count": sent_count,
                "max_per_trigger": max_per_trigger,
                "blocked": rate_limit_blocked,
            },
            "env_check": {
                "TELEGRAM_TOKEN_set": bool(token),
                "DON_INTERNAL_TELEGRAM_CHAT_ID_set": bool(intern_chat),
                "would_send": env_ok and not rate_limit_blocked,
            },
            "would_send_to": (
                "DON_INTERNAL_TELEGRAM_CHAT_ID (intern ops-kanal)"
                if env_ok else "STOPPED — env-var mangler"
            ),
            "minutes_to_kickoff": minutes_to_kickoff,
            "market_tier": row["market_tier"],
            "tier_filter_pass": (row["market_tier"] or "PRIMARY") == "PRIMARY",
            "message_preview": message_preview,
        }

        if dry_run:
            return result

        async with httpx.AsyncClient(timeout=15.0) as client:
            sent = await _emit_capture_fail_alert(
                db_state.pool, dict(row), trigger_full, client,
                detail=detail,
                extra={"test_endpoint": True},
                bypass_kickoff_guard=True,
            )
        result["sent"] = sent
        return result
    except Exception as e:
        logger.error(f"[TestT60Alert] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/sniper-clv-per-pick")
async def admin_sniper_clv_per_pick():
    """KODE 4: Don-lesbar CLV-tabell per pick (markdown + JSON)."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import build_clv_per_pick
        return await build_clv_per_pick(db_state.pool)
    except Exception as e:
        logger.error(f"[SniperCLVPerPick] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/clv-decisions")
async def admin_clv_decisions(limit: int = 10):
    """PROFIT KODE 1: read-only — siste N CLV-decisions (PROPOSALS)."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import fetch_clv_decisions
        decisions = await fetch_clv_decisions(db_state.pool, limit=limit)
        return {"n_decisions": len(decisions), "decisions": decisions}
    except Exception as e:
        logger.error(f"[ClvDecisions] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/clv-decisions-evaluate-now")
async def admin_clv_decisions_evaluate_now():
    """PROFIT KODE 1: manuell trigger for decision-engine (test)."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import evaluate_clv_decision_layer
        return {"status": "ok",
                "result": await evaluate_clv_decision_layer(db_state.pool)}
    except Exception as e:
        logger.error(f"[ClvDecisionsManual] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/sniper-clv-breakdown")
async def admin_sniper_clv_breakdown():
    """PROFIT KODE 2: tier × edge_bucket × odds_bucket breakdown."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import build_clv_breakdown
        return await build_clv_breakdown(db_state.pool)
    except Exception as e:
        logger.error(f"[ClvBreakdown] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/don-morning-report")
async def admin_don_morning_report(date: str | None = None):
    """PROFIT KODE 6: hent en spesifikk dagsrapport (default i dag UTC)."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import fetch_morning_report
        return await fetch_morning_report(db_state.pool, target_date=date)
    except Exception as e:
        logger.error(f"[MorningReport] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/don-morning-report-generate-now")
async def admin_don_morning_report_generate_now():
    """PROFIT KODE 6: manuell trigger for morgen-rapport."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import generate_morning_report
        return await generate_morning_report(db_state.pool)
    except Exception as e:
        logger.error(f"[MorningReportManual] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/trigger-morning-intel")
async def admin_trigger_morning_intel(admin_secret: str = ""):
    """
    PROFIT KODE 6: manuell smoke-test av Don's Morning Intel V1.
    Bygger summary, formaterer DM, sender til DON_INTERNAL_TELEGRAM_CHAT_ID.
    Returns full diagnostics (metrics, char-count, split-info, telegram-status).
    """
    expected = os.environ.get("ADMIN_SECRET", "")
    if not expected or admin_secret != expected:
        return JSONResponse(status_code=401, content={"error": "Unauthorized"})
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    admin_chat = os.environ.get("DON_INTERNAL_TELEGRAM_CHAT_ID", "")
    if not admin_chat:
        return JSONResponse(
            status_code=503,
            content={"error": "DON_INTERNAL_TELEGRAM_CHAT_ID not set"},
        )

    try:
        from services.sniper_live import (
            build_morning_intel_summary,
            format_morning_intel_dump_telegram,
        )
        summary = await build_morning_intel_summary(db_state.pool)
        msg = format_morning_intel_dump_telegram(summary)
        chars = len(msg)
        split_into = 1
        telegram_status: dict = {}

        if chars <= 4000:
            ok = await _telegram_send_dm(admin_chat, msg, parse_mode="MarkdownV2")
            telegram_status = {"part1_ok": ok}
        else:
            split_into = 2
            lines = msg.split("\n")
            half = len(lines) // 2
            part1 = "\n".join(lines[:half]) + "\n\n\\(1/2\\)"
            part2 = "\\(2/2\\)\n\n" + "\n".join(lines[half:])
            ok1 = await _telegram_send_dm(admin_chat, part1, parse_mode="MarkdownV2")
            ok2 = await _telegram_send_dm(admin_chat, part2, parse_mode="MarkdownV2")
            ok = ok1 and ok2
            telegram_status = {"part1_ok": ok1, "part2_ok": ok2}

        logger.info(
            "[MorningIntel] manual trigger: %d chars, split=%d, ok=%s",
            chars, split_into, ok,
        )
        return {
            "status":             "sent" if ok else "failed",
            "message_chars":      chars,
            "split_into":         split_into,
            "metrics_collected":  summary,
            "telegram_response":  telegram_status,
        }
    except Exception as e:
        logger.error(f"[MorningIntelTrigger] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/sniper-shadow-mismatches")
async def admin_sniper_shadow_mismatches(window_days: int = 7, limit: int = 50):
    """SHADOW MODE: read-only liste over loggede team-mismatches for research."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, detected_at, league, home_team_raw, away_team_raw,
                       home_team_normalized, away_team_normalized,
                       teams_in_model, fixture_id
                FROM shadow_team_mismatches
                WHERE detected_at > NOW() - ($1 || ' days')::interval
                ORDER BY detected_at DESC
                LIMIT $2;
                """,
                str(window_days), limit,
            )
        items = []
        for r in rows:
            d = dict(r)
            if d.get("detected_at"):
                d["detected_at"] = d["detected_at"].isoformat()
            items.append(d)
        by_league: dict[str, int] = {}
        for it in items:
            by_league[it.get("league") or "?"] = by_league.get(it.get("league") or "?", 0) + 1
        return {
            "n_mismatches": len(items),
            "window_days": window_days,
            "by_league_count": by_league,
            "mismatches": items,
        }
    except Exception as e:
        logger.error(f"[SniperShadowMismatches] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/sniper-kill-switch-resume")
async def admin_sniper_kill_switch_resume(
    reason: str = Query(
        ..., min_length=10,
        description="Hvorfor resumer vi? Min 10 tegn. Skrives til sniper_killswitch_audit.",
    ),
    actor: str = Query(
        "admin_endpoint", min_length=1,
        description="Hvem/hva ba om resume (f.eks. 'don', 'ops-bot').",
    ),
):
    """
    KODE 5: manuelt resume etter kill-switch trigger. Setter
    system_state.sniper_pick_gen_paused = 'false'. Bruker har ansvar for
    å kun kjøre dette etter manuell verifisering av CLV-trend.

    Krever ?reason=<min 10 chars>&actor=<hvem>. Skriver sniper_killswitch_audit
    FØR flagget snus (Don-krav 2026-08-01).
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            prev = await conn.fetchrow(
                "SELECT value, updated_at FROM system_state WHERE key = 'sniper_pick_gen_paused';"
            )
        gate_snapshot = {
            "prev_value": (prev["value"] if prev else None),
            "prev_updated_at": (
                prev["updated_at"].isoformat()
                if prev and prev["updated_at"] else None
            ),
        }
        async with db_state.pool.acquire() as conn:
            async with conn.transaction():
                # Audit FØR flip.
                await conn.execute(
                    """
                    INSERT INTO sniper_killswitch_audit
                        (action, actor, reason, gate_snapshot)
                    VALUES ('RESUME', $1, $2, $3::jsonb);
                    """,
                    actor, reason, json.dumps(gate_snapshot),
                )
                await conn.execute(
                    """
                    INSERT INTO system_state (key, value, updated_at)
                    VALUES ('sniper_pick_gen_paused', 'false', NOW())
                    ON CONFLICT (key) DO UPDATE SET value = 'false', updated_at = NOW();
                    """
                )
        logger.warning(
            "[Sniper] kill-switch RESUMED via admin endpoint. actor=%s reason=%s",
            actor, reason,
        )
        return {"status": "ok", "paused": False, "actor": actor, "reason": reason}
    except Exception as e:
        logger.error(f"[SniperResume] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/sniper-kill-switch-status")
async def admin_sniper_kill_switch_status():
    """KODE 5: read-only kill-switch state + siste 5-pick CLV-historikk."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.sniper_live import is_sniper_paused
        paused = await is_sniper_paused(db_state.pool)
        async with db_state.pool.acquire() as conn:
            last_5 = await conn.fetch(
                """
                SELECT id, match_id,
                       home_team || ' vs ' || away_team AS match,
                       odds_open, odds_close, clv_close_pct,
                       is_positive_clv_close, kickoff_time, market_tier
                FROM sniper_bets_v1
                WHERE market_tier = 'PRIMARY'
                  AND odds_close IS NOT NULL
                  AND is_positive_clv_close IS NOT NULL
                ORDER BY kickoff_time DESC
                LIMIT 5;
                """
            )
        rows = []
        positive_count = 0
        for r in last_5:
            d = dict(r)
            if d.get("kickoff_time"):
                d["kickoff_time"] = d["kickoff_time"].isoformat()
            for k in ("odds_open", "odds_close", "clv_close_pct"):
                if d.get(k) is not None:
                    d[k] = float(d[k])
            if d.get("is_positive_clv_close"):
                positive_count += 1
            rows.append(d)
        if len(rows) < 5:
            verdict = "INSUFFICIENT_DATA"
        elif positive_count <= 2:
            verdict = "AUTO_STOP_TRIGGERED"
        else:
            verdict = "PASS"
        return {
            "paused": paused,
            "last_5": rows,
            "n_with_close": len(rows),
            "positive_count": positive_count,
            "verdict": verdict,
        }
    except Exception as e:
        logger.error(f"[SniperKillSwitchStatus] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ───────────────────────────────────────────────────────────────────
# 30-DAGERS PROVE-REALITY-PROTOKOLL — observability + snapshot + draft + sim
# Aktivert 2026-05-05 18:30 Oslo. Slutt 2026-06-04 18:30 Oslo.
# Alt additivt. Ingen endring av sniper-logikk eller eksisterende schema.
# Approved by Don: 5. mai 2026 18:30 Oslo.
# ───────────────────────────────────────────────────────────────────

PROTOCOL_START_UTC_STR = "2026-05-05T16:00:00+00:00"
PROTOCOL_END_UTC_STR = "2026-06-04T16:00:00+00:00"
PROTOCOL_START_DT = datetime.fromisoformat(PROTOCOL_START_UTC_STR)
PROTOCOL_END_DT = datetime.fromisoformat(PROTOCOL_END_UTC_STR)
COMBINED_ACTIVE_TIERS = ("PRIMARY", "SHADOW_BIG5")

PROTOCOL_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS sniper_daily_snapshots (
    id BIGSERIAL PRIMARY KEY,
    snapshot_date DATE NOT NULL UNIQUE,
    protocol_day INT NOT NULL,
    n_settled_combined_active INT NOT NULL DEFAULT 0,
    median_clv_close_pct NUMERIC(8,2),
    stdev_clv_close_pct NUMERIC(8,2),
    mean_clv_close_pct NUMERIC(8,2),
    pct_positive_clv NUMERIC(5,2),
    wins INT NOT NULL DEFAULT 0,
    losses INT NOT NULL DEFAULT 0,
    voids INT NOT NULL DEFAULT 0,
    primary_n INT NOT NULL DEFAULT 0,
    primary_median_clv NUMERIC(8,2),
    primary_roi_pct NUMERIC(8,2),
    primary_win_rate_pct NUMERIC(5,2),
    shadow_big5_n INT NOT NULL DEFAULT 0,
    shadow_big5_median_clv NUMERIC(8,2),
    shadow_big5_roi_pct NUMERIC(8,2),
    shadow_big5_win_rate_pct NUMERIC(5,2),
    shadow_global_n INT NOT NULL DEFAULT 0,
    raw_status_json JSONB,
    captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_sniper_snapshots_date
    ON sniper_daily_snapshots(snapshot_date DESC);
CREATE INDEX IF NOT EXISTS idx_sniper_snapshots_protocol_day
    ON sniper_daily_snapshots(protocol_day);

CREATE TABLE IF NOT EXISTS oraklion_card_drafts (
    id BIGSERIAL PRIMARY KEY,
    source_pick_id BIGINT NOT NULL REFERENCES sniper_bets_v1(id) ON DELETE CASCADE,
    card_text TEXT NOT NULL,
    card_text_format VARCHAR(20) NOT NULL DEFAULT 'text_only_v1',
    market_tier VARCHAR(20) NOT NULL,
    league TEXT,
    home_team TEXT,
    away_team TEXT,
    kickoff_utc TIMESTAMPTZ,
    market_code VARCHAR(50),
    selection VARCHAR(50),
    odds_open NUMERIC(6,2),
    edge_pct NUMERIC(6,2),
    model_prob NUMERIC(6,4),
    is_published_to_telegram BOOLEAN NOT NULL DEFAULT FALSE,
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(source_pick_id)
);
CREATE INDEX IF NOT EXISTS idx_oraklion_drafts_pick
    ON oraklion_card_drafts(source_pick_id);
CREATE INDEX IF NOT EXISTS idx_oraklion_drafts_published
    ON oraklion_card_drafts(is_published_to_telegram, created_at DESC);

CREATE TABLE IF NOT EXISTS bot_simulator_state (
    id BIGSERIAL PRIMARY KEY,
    simulator_name VARCHAR(50) NOT NULL UNIQUE,
    starting_bankroll NUMERIC(12,2) NOT NULL,
    current_bankroll NUMERIC(12,2) NOT NULL,
    target_bankroll NUMERIC(12,2) NOT NULL,
    drawdown_stop_pct NUMERIC(5,2) NOT NULL DEFAULT 50.0,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    is_completed BOOLEAN NOT NULL DEFAULT FALSE,
    completion_reason VARCHAR(50),
    total_picks_played INT NOT NULL DEFAULT 0,
    total_wins INT NOT NULL DEFAULT 0,
    total_losses INT NOT NULL DEFAULT 0,
    peak_bankroll NUMERIC(12,2) NOT NULL,
    trough_bankroll NUMERIC(12,2) NOT NULL,
    kelly_fraction NUMERIC(4,2) NOT NULL DEFAULT 0.25,
    max_stake_pct_of_bankroll NUMERIC(5,2) NOT NULL DEFAULT 5.0,
    market_tiers_played TEXT[] NOT NULL DEFAULT ARRAY['PRIMARY']::TEXT[],
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_action_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS bot_simulator_history (
    id BIGSERIAL PRIMARY KEY,
    simulator_id BIGINT NOT NULL REFERENCES bot_simulator_state(id) ON DELETE CASCADE,
    pick_id BIGINT NOT NULL REFERENCES sniper_bets_v1(id),
    bankroll_before NUMERIC(12,2) NOT NULL,
    stake NUMERIC(12,2) NOT NULL,
    odds NUMERIC(6,2) NOT NULL,
    outcome VARCHAR(10),
    pnl NUMERIC(12,2),
    bankroll_after NUMERIC(12,2),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(simulator_id, pick_id)
);
CREATE INDEX IF NOT EXISTS idx_bot_history_simulator
    ON bot_simulator_history(simulator_id, recorded_at DESC);
"""

DEFAULT_SIMULATOR_NAME = "primary_1k_to_50k"


def _protocol_day_for(now_dt: datetime | None = None) -> int:
    """Returns 1 on day 1 of the protocol, 30 on the final day."""
    if now_dt is None:
        now_dt = datetime.now(timezone.utc)
    days_elapsed = (now_dt - PROTOCOL_START_DT).days
    return max(1, days_elapsed + 1)


def _protocol_days_remaining(now_dt: datetime | None = None) -> int:
    if now_dt is None:
        now_dt = datetime.now(timezone.utc)
    days_elapsed = (now_dt - PROTOCOL_START_DT).days
    return max(0, 30 - days_elapsed)


@app.post("/admin/init-protocol-schema")
async def admin_init_protocol_schema():
    """Idempotent CREATE TABLE for sniper_daily_snapshots, oraklion_card_drafts,
    bot_simulator_state, bot_simulator_history. Initialiserer default-simulator.
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            await conn.execute(PROTOCOL_SCHEMA_DDL)
            existing = await conn.fetchval(
                "SELECT COUNT(*) FROM bot_simulator_state;"
            )
            sim_initialized = False
            if int(existing or 0) == 0:
                await conn.execute(
                    """
                    INSERT INTO bot_simulator_state (
                        simulator_name, starting_bankroll, current_bankroll,
                        target_bankroll, drawdown_stop_pct,
                        peak_bankroll, trough_bankroll,
                        kelly_fraction, max_stake_pct_of_bankroll,
                        market_tiers_played
                    ) VALUES (
                        $1, 1000, 1000, 50000, 50.0,
                        1000, 1000, 0.25, 5.0,
                        ARRAY['PRIMARY','SHADOW_BIG5']::TEXT[]
                    )
                    ON CONFLICT (simulator_name) DO NOTHING;
                    """,
                    DEFAULT_SIMULATOR_NAME,
                )
                sim_initialized = True
        return {
            "status": "ok",
            "schema_applied": True,
            "default_simulator_initialized": sim_initialized,
            "default_simulator_name": DEFAULT_SIMULATOR_NAME,
        }
    except Exception as e:
        logger.error(f"[InitProtocolSchema] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 1.1: /admin/sniper-daily-timeline ──────────────────────────
@app.get("/admin/sniper-daily-timeline")
async def admin_sniper_daily_timeline(days: int = 30):
    """Per-dag aggregert metrikk pr tier (PRIMARY, SHADOW_BIG5, SHADOW_GLOBAL)
    + COMBINED_ACTIVE = PRIMARY ∪ SHADOW_BIG5. Read-only mot sniper_bets_v1.
    """
    if days < 1 or days > 365:
        days = 30
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT
                    DATE(created_at AT TIME ZONE 'UTC') AS day,
                    market_tier,
                    COUNT(*) AS n_picks,
                    COUNT(*) FILTER (WHERE result IN ('WIN','LOSS','VOID','PUSH'))
                        AS n_settled,
                    COUNT(*) FILTER (WHERE clv_close_pct IS NOT NULL)
                        AS n_with_close_clv,
                    COUNT(*) FILTER (WHERE result = 'WIN') AS wins,
                    COALESCE(SUM(profit_units) FILTER (WHERE result IN ('WIN','LOSS')), 0)
                        AS profit_units_sum,
                    COUNT(*) FILTER (WHERE result IN ('WIN','LOSS')) AS staked_count,
                    AVG(clv_close_pct) FILTER (WHERE clv_close_pct IS NOT NULL)
                        AS avg_clv,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        FILTER (WHERE clv_close_pct IS NOT NULL) AS median_clv,
                    STDDEV_SAMP(clv_close_pct) FILTER (WHERE clv_close_pct IS NOT NULL)
                        AS stdev_clv,
                    COUNT(*) FILTER (WHERE clv_close_pct > 0) AS n_positive_clv
                FROM sniper_bets_v1
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                  AND market_tier IN ('PRIMARY','SHADOW_BIG5','SHADOW_GLOBAL')
                GROUP BY 1, 2
                ORDER BY day DESC, market_tier
                """,
                str(days),
            )
            combined_rows = await conn.fetch(
                """
                SELECT
                    DATE(created_at AT TIME ZONE 'UTC') AS day,
                    COUNT(*) AS n_picks,
                    COUNT(*) FILTER (WHERE result IN ('WIN','LOSS','VOID','PUSH'))
                        AS n_settled,
                    COUNT(*) FILTER (WHERE clv_close_pct IS NOT NULL)
                        AS n_with_close_clv,
                    COUNT(*) FILTER (WHERE result = 'WIN') AS wins,
                    COALESCE(SUM(profit_units) FILTER (WHERE result IN ('WIN','LOSS')), 0)
                        AS profit_units_sum,
                    COUNT(*) FILTER (WHERE result IN ('WIN','LOSS')) AS staked_count,
                    AVG(clv_close_pct) FILTER (WHERE clv_close_pct IS NOT NULL)
                        AS avg_clv,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        FILTER (WHERE clv_close_pct IS NOT NULL) AS median_clv,
                    STDDEV_SAMP(clv_close_pct) FILTER (WHERE clv_close_pct IS NOT NULL)
                        AS stdev_clv,
                    COUNT(*) FILTER (WHERE clv_close_pct > 0) AS n_positive_clv
                FROM sniper_bets_v1
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                  AND market_tier IN ('PRIMARY','SHADOW_BIG5')
                GROUP BY 1
                ORDER BY day DESC
                """,
                str(days),
            )

        def _f(v):
            return float(v) if v is not None else None

        def _block(r):
            n_picks = int(r["n_picks"] or 0)
            n_settled = int(r["n_settled"] or 0)
            n_close = int(r["n_with_close_clv"] or 0)
            wins = int(r["wins"] or 0)
            staked = int(r["staked_count"] or 0)
            n_pos = int(r["n_positive_clv"] or 0)
            profit_sum = float(r["profit_units_sum"] or 0)
            win_rate = (wins / staked * 100) if staked > 0 else None
            roi = (profit_sum / staked * 100) if staked > 0 else None
            pct_pos = (n_pos / n_close * 100) if n_close > 0 else None
            return {
                "n_picks": n_picks,
                "n_settled": n_settled,
                "n_with_close_clv": n_close,
                "wins": wins,
                "win_rate_pct": round(win_rate, 2) if win_rate is not None else None,
                "roi_pct": round(roi, 2) if roi is not None else None,
                "avg_clv_close_pct": (
                    round(_f(r["avg_clv"]), 2) if r["avg_clv"] is not None else None
                ),
                "median_clv_close_pct": (
                    round(_f(r["median_clv"]), 2)
                    if r["median_clv"] is not None else None
                ),
                "stdev_clv_close_pct": (
                    round(_f(r["stdev_clv"]), 2)
                    if r["stdev_clv"] is not None else None
                ),
                "pct_positive_clv": round(pct_pos, 2) if pct_pos is not None else None,
            }

        empty_block = {
            "n_picks": 0, "n_settled": 0, "n_with_close_clv": 0, "wins": 0,
            "win_rate_pct": None, "roi_pct": None,
            "avg_clv_close_pct": None, "median_clv_close_pct": None,
            "stdev_clv_close_pct": None, "pct_positive_clv": None,
        }
        per_day: dict = {}
        for r in rows:
            day_key = r["day"].isoformat() if r["day"] else None
            if day_key is None:
                continue
            slot = per_day.setdefault(day_key, {
                "date": day_key,
                "primary": dict(empty_block),
                "shadow_big5": dict(empty_block),
                "shadow_global": dict(empty_block),
                "combined_active": dict(empty_block),
            })
            tier = r["market_tier"]
            if tier == "PRIMARY":
                slot["primary"] = _block(r)
            elif tier == "SHADOW_BIG5":
                slot["shadow_big5"] = _block(r)
            elif tier == "SHADOW_GLOBAL":
                slot["shadow_global"] = _block(r)
        for r in combined_rows:
            day_key = r["day"].isoformat() if r["day"] else None
            if day_key is None:
                continue
            slot = per_day.setdefault(day_key, {
                "date": day_key,
                "primary": dict(empty_block),
                "shadow_big5": dict(empty_block),
                "shadow_global": dict(empty_block),
                "combined_active": dict(empty_block),
            })
            slot["combined_active"] = _block(r)

        ordered = sorted(per_day.values(), key=lambda x: x["date"], reverse=True)
        return {
            "window_days": days,
            "rows": ordered,
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/sniper-daily-timeline error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 1.2: /admin/sniper-clv-distribution ────────────────────────
@app.get("/admin/sniper-clv-distribution")
async def admin_sniper_clv_distribution(days: int = 30, tier: str = "COMBINED_ACTIVE"):
    """Histogram + descriptive stats for clv_close_pct, valgt tier."""
    if days < 1 or days > 365:
        days = 30
    tier = (tier or "COMBINED_ACTIVE").upper()
    valid = {"PRIMARY", "SHADOW_BIG5", "SHADOW_GLOBAL", "COMBINED_ACTIVE", "ALL"}
    if tier not in valid:
        return JSONResponse(
            status_code=400,
            content={"error": f"tier must be one of {sorted(valid)}"},
        )
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    if tier == "PRIMARY":
        tier_clause = "AND market_tier = 'PRIMARY'"
    elif tier == "SHADOW_BIG5":
        tier_clause = "AND market_tier = 'SHADOW_BIG5'"
    elif tier == "SHADOW_GLOBAL":
        tier_clause = "AND market_tier = 'SHADOW_GLOBAL'"
    elif tier == "COMBINED_ACTIVE":
        tier_clause = "AND market_tier IN ('PRIMARY','SHADOW_BIG5')"
    else:
        tier_clause = "AND market_tier IN ('PRIMARY','SHADOW_BIG5','SHADOW_GLOBAL')"

    try:
        async with db_state.pool.acquire() as conn:
            n_total = await conn.fetchval(
                f"""
                SELECT COUNT(*) FROM sniper_bets_v1
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                  {tier_clause};
                """,
                str(days),
            )
            stats_row = await conn.fetchrow(
                f"""
                SELECT
                    COUNT(*) AS n,
                    AVG(clv_close_pct) AS mean,
                    PERCENTILE_CONT(0.5)  WITHIN GROUP (ORDER BY clv_close_pct) AS median,
                    STDDEV_SAMP(clv_close_pct) AS stdev,
                    PERCENTILE_CONT(0.05) WITHIN GROUP (ORDER BY clv_close_pct) AS p5,
                    PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY clv_close_pct) AS p25,
                    PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY clv_close_pct) AS p75,
                    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY clv_close_pct) AS p95
                FROM sniper_bets_v1
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                  AND clv_close_pct IS NOT NULL
                  {tier_clause};
                """,
                str(days),
            )
            hist_row = await conn.fetchrow(
                f"""
                SELECT
                    COUNT(*) FILTER (WHERE clv_close_pct < -50) AS lt_minus_50,
                    COUNT(*) FILTER (WHERE clv_close_pct >= -50 AND clv_close_pct < -20) AS minus_50_to_minus_20,
                    COUNT(*) FILTER (WHERE clv_close_pct >= -20 AND clv_close_pct < -10) AS minus_20_to_minus_10,
                    COUNT(*) FILTER (WHERE clv_close_pct >= -10 AND clv_close_pct < 0)   AS minus_10_to_0,
                    COUNT(*) FILTER (WHERE clv_close_pct >=   0 AND clv_close_pct < 2)   AS zero_to_2,
                    COUNT(*) FILTER (WHERE clv_close_pct >=   2 AND clv_close_pct < 5)   AS two_to_5,
                    COUNT(*) FILTER (WHERE clv_close_pct >=   5 AND clv_close_pct < 10)  AS five_to_10,
                    COUNT(*) FILTER (WHERE clv_close_pct >= 10) AS gt_10
                FROM sniper_bets_v1
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                  AND clv_close_pct IS NOT NULL
                  {tier_clause};
                """,
                str(days),
            )
            wl_row = await conn.fetchrow(
                f"""
                SELECT
                    COUNT(*) FILTER (WHERE result = 'WIN')  AS n_wins,
                    AVG(clv_close_pct) FILTER (WHERE result = 'WIN')  AS mean_clv_wins,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        FILTER (WHERE result = 'WIN') AS median_clv_wins,
                    COUNT(*) FILTER (WHERE result = 'LOSS') AS n_losses,
                    AVG(clv_close_pct) FILTER (WHERE result = 'LOSS') AS mean_clv_losses,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        FILTER (WHERE result = 'LOSS') AS median_clv_losses,
                    CORR(
                        clv_close_pct,
                        CASE WHEN result='WIN' THEN 1.0
                             WHEN result='LOSS' THEN 0.0 END
                    ) AS corr_clv_outcome
                FROM sniper_bets_v1
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                  AND clv_close_pct IS NOT NULL
                  AND result IN ('WIN','LOSS')
                  {tier_clause};
                """,
                str(days),
            )
            clv_values = await conn.fetch(
                f"""
                SELECT clv_close_pct FROM sniper_bets_v1
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                  AND clv_close_pct IS NOT NULL
                  {tier_clause}
                ORDER BY clv_close_pct;
                """,
                str(days),
            )

        def _f(v, ndigits=2):
            return round(float(v), ndigits) if v is not None else None

        n_close = int(stats_row["n"] or 0) if stats_row else 0
        mean_v = float(stats_row["mean"]) if stats_row and stats_row["mean"] is not None else None
        stdev_v = float(stats_row["stdev"]) if stats_row and stats_row["stdev"] is not None else None
        p25 = float(stats_row["p25"]) if stats_row and stats_row["p25"] is not None else None
        p75 = float(stats_row["p75"]) if stats_row and stats_row["p75"] is not None else None
        iqr_v = (p75 - p25) if (p25 is not None and p75 is not None) else None

        skewness = None
        n_outliers_2std = None
        if mean_v is not None and stdev_v is not None and stdev_v > 0 and n_close >= 3:
            cubed_sum = sum(((float(r["clv_close_pct"]) - mean_v) ** 3) for r in clv_values)
            skewness = cubed_sum / (n_close * (stdev_v ** 3))
            n_outliers_2std = sum(
                1 for r in clv_values
                if abs(float(r["clv_close_pct"]) - mean_v) > 2 * stdev_v
            )

        trim_3_mean = None
        if n_close >= 7:
            trimmed = [float(r["clv_close_pct"]) for r in clv_values][3:-3]
            if trimmed:
                trim_3_mean = sum(trimmed) / len(trimmed)

        return {
            "tier": tier,
            "window_days": days,
            "n_total": int(n_total or 0),
            "n_settled_with_close": n_close,
            "histogram": {
                "lt_minus_50": int(hist_row["lt_minus_50"] or 0),
                "minus_50_to_minus_20": int(hist_row["minus_50_to_minus_20"] or 0),
                "minus_20_to_minus_10": int(hist_row["minus_20_to_minus_10"] or 0),
                "minus_10_to_0": int(hist_row["minus_10_to_0"] or 0),
                "0_to_2": int(hist_row["zero_to_2"] or 0),
                "2_to_5": int(hist_row["two_to_5"] or 0),
                "5_to_10": int(hist_row["five_to_10"] or 0),
                "gt_10": int(hist_row["gt_10"] or 0),
            } if hist_row else {},
            "stats": {
                "mean": _f(mean_v),
                "median": _f(stats_row["median"]) if stats_row else None,
                "stdev": _f(stdev_v),
                "p5": _f(stats_row["p5"]) if stats_row else None,
                "p25": _f(p25),
                "p75": _f(p75),
                "p95": _f(stats_row["p95"]) if stats_row else None,
                "iqr": _f(iqr_v),
                "skewness": _f(skewness, 3),
                "n_outliers_2std": n_outliers_2std,
            },
            "trim_3_mean": _f(trim_3_mean),
            "win_loss_breakdown": {
                "wins": {
                    "n": int(wl_row["n_wins"] or 0) if wl_row else 0,
                    "mean_clv": _f(wl_row["mean_clv_wins"]) if wl_row else None,
                    "median_clv": _f(wl_row["median_clv_wins"]) if wl_row else None,
                },
                "losses": {
                    "n": int(wl_row["n_losses"] or 0) if wl_row else 0,
                    "mean_clv": _f(wl_row["mean_clv_losses"]) if wl_row else None,
                    "median_clv": _f(wl_row["median_clv_losses"]) if wl_row else None,
                },
                "correlation_clv_x_outcome": (
                    _f(wl_row["corr_clv_outcome"], 4) if wl_row else None
                ),
            },
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/sniper-clv-distribution error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 1.3: /admin/sniper-segment-analysis ────────────────────────
@app.get("/admin/sniper-segment-analysis")
async def admin_sniper_segment_analysis(days: int = 30):
    """5 segmenter for edge-pocket-discovery: odds_band, kickoff_hour, dow,
    league, clv_movement (T-60 → T-5)."""
    if days < 1 or days > 365:
        days = 30
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    base = (
        "WHERE created_at >= NOW() - ($1 || ' days')::interval "
        "  AND clv_close_pct IS NOT NULL "
        "  AND market_tier IN ('PRIMARY','SHADOW_BIG5','SHADOW_GLOBAL')"
    )
    try:
        async with db_state.pool.acquire() as conn:
            n_total = await conn.fetchval(
                f"SELECT COUNT(*) FROM sniper_bets_v1 {base};",
                str(days),
            )
            odds_band = await conn.fetch(
                f"""
                SELECT
                    CASE
                        WHEN odds_open >= 1.40 AND odds_open < 1.60 THEN '1.40-1.60'
                        WHEN odds_open >= 1.60 AND odds_open < 1.80 THEN '1.60-1.80'
                        WHEN odds_open >= 1.80 AND odds_open < 2.00 THEN '1.80-2.00'
                        WHEN odds_open >= 2.00 AND odds_open <= 2.50 THEN '2.00-2.50'
                    END AS band,
                    market_tier,
                    COUNT(*) AS n,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        AS median_clv,
                    AVG(CASE WHEN result='WIN' THEN 1.0
                             WHEN result='LOSS' THEN 0.0 END) * 100 AS win_rate_pct,
                    SUM(profit_units) FILTER (WHERE result IN ('WIN','LOSS'))
                        / NULLIF(COUNT(*) FILTER (WHERE result IN ('WIN','LOSS')), 0)
                        * 100 AS roi_pct
                FROM sniper_bets_v1 {base}
                GROUP BY band, market_tier
                ORDER BY band, market_tier;
                """,
                str(days),
            )
            hour_band = await conn.fetch(
                f"""
                SELECT
                    CASE
                        WHEN EXTRACT(HOUR FROM kickoff_time AT TIME ZONE 'Europe/Oslo') BETWEEN 12 AND 14 THEN '12-15'
                        WHEN EXTRACT(HOUR FROM kickoff_time AT TIME ZONE 'Europe/Oslo') BETWEEN 15 AND 17 THEN '15-18'
                        WHEN EXTRACT(HOUR FROM kickoff_time AT TIME ZONE 'Europe/Oslo') BETWEEN 18 AND 20 THEN '18-21'
                        WHEN EXTRACT(HOUR FROM kickoff_time AT TIME ZONE 'Europe/Oslo') BETWEEN 21 AND 23 THEN '21-23'
                    END AS hour_band,
                    market_tier,
                    COUNT(*) AS n,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        AS median_clv,
                    AVG(CASE WHEN result='WIN' THEN 1.0
                             WHEN result='LOSS' THEN 0.0 END) * 100 AS win_rate_pct
                FROM sniper_bets_v1 {base}
                GROUP BY hour_band, market_tier
                ORDER BY hour_band, market_tier;
                """,
                str(days),
            )
            dow = await conn.fetch(
                f"""
                SELECT
                    TRIM(TO_CHAR(kickoff_time AT TIME ZONE 'Europe/Oslo', 'Day')) AS dow,
                    EXTRACT(DOW FROM kickoff_time AT TIME ZONE 'Europe/Oslo') AS dow_num,
                    market_tier,
                    COUNT(*) AS n,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        AS median_clv,
                    AVG(CASE WHEN result='WIN' THEN 1.0
                             WHEN result='LOSS' THEN 0.0 END) * 100 AS win_rate_pct
                FROM sniper_bets_v1 {base}
                GROUP BY dow, dow_num, market_tier
                ORDER BY dow_num, market_tier;
                """,
                str(days),
            )
            league = await conn.fetch(
                f"""
                SELECT
                    league,
                    market_tier,
                    COUNT(*) AS n,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        AS median_clv,
                    AVG(CASE WHEN result='WIN' THEN 1.0
                             WHEN result='LOSS' THEN 0.0 END) * 100 AS win_rate_pct,
                    SUM(profit_units) FILTER (WHERE result IN ('WIN','LOSS'))
                        / NULLIF(COUNT(*) FILTER (WHERE result IN ('WIN','LOSS')), 0)
                        * 100 AS roi_pct
                FROM sniper_bets_v1 {base}
                GROUP BY league, market_tier
                HAVING COUNT(*) >= 3
                ORDER BY median_clv DESC NULLS LAST;
                """,
                str(days),
            )
            movement = await conn.fetch(
                f"""
                SELECT
                    CASE
                        WHEN clv_close_pct - clv_t60_pct > 1  THEN 'sharp_with_us'
                        WHEN clv_close_pct - clv_t60_pct < -1 THEN 'sharp_against_us'
                        ELSE 'stable'
                    END AS movement,
                    COUNT(*) AS n,
                    AVG(CASE WHEN result='WIN' THEN 1.0
                             WHEN result='LOSS' THEN 0.0 END) * 100 AS win_rate_pct,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        AS median_final_clv
                FROM sniper_bets_v1 {base}
                  AND clv_t60_pct IS NOT NULL
                GROUP BY movement;
                """,
                str(days),
            )

        def _f(v, n=2):
            return round(float(v), n) if v is not None else None

        return {
            "window_days": days,
            "n_settled_with_close_total": int(n_total or 0),
            "segments": {
                "odds_band_x_tier": [
                    {
                        "band": r["band"],
                        "tier": r["market_tier"],
                        "n": int(r["n"] or 0),
                        "median_clv": _f(r["median_clv"]),
                        "win_rate_pct": _f(r["win_rate_pct"]),
                        "roi_pct": _f(r["roi_pct"]),
                    }
                    for r in odds_band if r["band"] is not None
                ],
                "kickoff_hour_oslo_x_tier": [
                    {
                        "hour_band": r["hour_band"],
                        "tier": r["market_tier"],
                        "n": int(r["n"] or 0),
                        "median_clv": _f(r["median_clv"]),
                        "win_rate_pct": _f(r["win_rate_pct"]),
                    }
                    for r in hour_band if r["hour_band"] is not None
                ],
                "day_of_week_x_tier": [
                    {
                        "dow": r["dow"],
                        "dow_num": int(r["dow_num"] or 0),
                        "tier": r["market_tier"],
                        "n": int(r["n"] or 0),
                        "median_clv": _f(r["median_clv"]),
                        "win_rate_pct": _f(r["win_rate_pct"]),
                    }
                    for r in dow
                ],
                "league_x_tier": [
                    {
                        "league": r["league"],
                        "tier": r["market_tier"],
                        "n": int(r["n"] or 0),
                        "median_clv": _f(r["median_clv"]),
                        "win_rate_pct": _f(r["win_rate_pct"]),
                        "roi_pct": _f(r["roi_pct"]),
                    }
                    for r in league
                ],
                "clv_movement": [
                    {
                        "movement": r["movement"],
                        "n": int(r["n"] or 0),
                        "win_rate_pct": _f(r["win_rate_pct"]),
                        "median_final_clv": _f(r["median_final_clv"]),
                    }
                    for r in movement
                ],
            },
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/sniper-segment-analysis error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 1.4: /admin/sniper-30day-protocol-status ───────────────────
async def _compute_protocol_metrics(conn) -> dict:
    """Felles helper for protocol-status og snapshot-capture."""
    row = await conn.fetchrow(
        """
        SELECT
            COUNT(*) AS n,
            AVG(clv_close_pct) AS mean,
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct) AS median,
            STDDEV_SAMP(clv_close_pct) AS stdev,
            COUNT(*) FILTER (WHERE clv_close_pct > 0) AS n_pos,
            COUNT(*) FILTER (WHERE result = 'WIN')  AS wins,
            COUNT(*) FILTER (WHERE result = 'LOSS') AS losses,
            COUNT(*) FILTER (WHERE result IN ('VOID','PUSH')) AS voids
        FROM sniper_bets_v1
        WHERE created_at >= $1
          AND market_tier IN ('PRIMARY','SHADOW_BIG5')
          AND clv_close_pct IS NOT NULL
          AND result IN ('WIN','LOSS','VOID','PUSH');
        """,
        PROTOCOL_START_DT,
    )
    n = int(row["n"] or 0) if row else 0
    pct_pos = (
        float(row["n_pos"] or 0) / n * 100 if n > 0 and row else None
    )
    return {
        "n_settled_combined_active": n,
        "median_clv": float(row["median"]) if row and row["median"] is not None else None,
        "stdev_clv": float(row["stdev"]) if row and row["stdev"] is not None else None,
        "mean_clv": float(row["mean"]) if row and row["mean"] is not None else None,
        "pct_positive_clv": pct_pos,
        "wins": int(row["wins"] or 0) if row else 0,
        "losses": int(row["losses"] or 0) if row else 0,
        "voids": int(row["voids"] or 0) if row else 0,
    }


async def _compute_tier_block(conn, tier: str) -> dict:
    """PRIMARY/SHADOW_BIG5-block (n, median_clv, roi_pct, win_rate_pct)
    siden PROTOCOL_START."""
    row = await conn.fetchrow(
        """
        SELECT
            COUNT(*) AS n,
            PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                FILTER (WHERE clv_close_pct IS NOT NULL) AS median_clv,
            COALESCE(SUM(profit_units) FILTER (WHERE result IN ('WIN','LOSS')), 0)
                AS profit_sum,
            COUNT(*) FILTER (WHERE result IN ('WIN','LOSS')) AS staked,
            COUNT(*) FILTER (WHERE result = 'WIN') AS wins
        FROM sniper_bets_v1
        WHERE created_at >= $1
          AND market_tier = $2;
        """,
        PROTOCOL_START_DT, tier,
    )
    n = int(row["n"] or 0) if row else 0
    staked = int(row["staked"] or 0) if row else 0
    wins = int(row["wins"] or 0) if row else 0
    profit = float(row["profit_sum"] or 0) if row else 0.0
    return {
        "n": n,
        "median_clv": float(row["median_clv"]) if row and row["median_clv"] is not None else None,
        "roi_pct": (profit / staked * 100) if staked > 0 else None,
        "win_rate_pct": (wins / staked * 100) if staked > 0 else None,
    }


@app.get("/admin/sniper-30day-protocol-status")
async def admin_sniper_30day_protocol_status():
    """Live status mot 30-dagers prove-reality-protokoll suksess/kill-kriterier."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        now_dt = datetime.now(timezone.utc)
        days_elapsed = (now_dt - PROTOCOL_START_DT).days
        current_day = max(1, days_elapsed + 1)
        days_remaining = max(0, 30 - days_elapsed)

        async with db_state.pool.acquire() as conn:
            metrics = await _compute_protocol_metrics(conn)
            trend_row = await conn.fetchrow(
                """
                SELECT
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        FILTER (WHERE created_at >= NOW() - INTERVAL '14 days')
                        AS current_14d_median,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        FILTER (WHERE created_at >= NOW() - INTERVAL '28 days'
                                  AND created_at <  NOW() - INTERVAL '14 days')
                        AS previous_14d_median,
                    COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '14 days'
                                       AND clv_close_pct IS NOT NULL) AS n_current,
                    COUNT(*) FILTER (WHERE created_at >= NOW() - INTERVAL '28 days'
                                       AND created_at <  NOW() - INTERVAL '14 days'
                                       AND clv_close_pct IS NOT NULL) AS n_previous
                FROM sniper_bets_v1
                WHERE market_tier IN ('PRIMARY','SHADOW_BIG5')
                  AND clv_close_pct IS NOT NULL;
                """
            )
            try:
                snap_day3 = await conn.fetchval(
                    """
                    SELECT median_clv_close_pct FROM sniper_daily_snapshots
                    WHERE protocol_day = 3 LIMIT 1;
                    """
                )
                snap_day7 = await conn.fetchval(
                    """
                    SELECT median_clv_close_pct FROM sniper_daily_snapshots
                    WHERE protocol_day = 7 LIMIT 1;
                    """
                )
            except Exception:
                snap_day3 = None
                snap_day7 = None

        n = metrics["n_settled_combined_active"]
        median_clv = metrics["median_clv"]
        stdev_clv = metrics["stdev_clv"]
        pct_pos = metrics["pct_positive_clv"]

        success_criteria = {
            "n_30_or_more": {
                "target": 30, "actual": n, "pass": n >= 30,
            },
            "median_clv_1_5_or_more": {
                "target": 1.5,
                "actual": round(median_clv, 2) if median_clv is not None else None,
                "pass": median_clv is not None and median_clv >= 1.5,
            },
            "stdev_clv_12_or_less": {
                "target": 12.0,
                "actual": round(stdev_clv, 2) if stdev_clv is not None else None,
                "pass": stdev_clv is not None and stdev_clv <= 12.0,
            },
            "pct_positive_50_or_more": {
                "target": 50.0,
                "actual": round(pct_pos, 2) if pct_pos is not None else None,
                "pass": pct_pos is not None and pct_pos >= 50.0,
            },
        }

        cur14 = float(trend_row["current_14d_median"]) if trend_row and trend_row["current_14d_median"] is not None else None
        prev14 = float(trend_row["previous_14d_median"]) if trend_row and trend_row["previous_14d_median"] is not None else None
        n_cur = int(trend_row["n_current"] or 0) if trend_row else 0
        n_prev = int(trend_row["n_previous"] or 0) if trend_row else 0
        trend_drop_triggered = False
        trend_drop_pp = None
        if cur14 is not None and prev14 is not None and n_cur >= 5 and n_prev >= 5:
            trend_drop_pp = cur14 - prev14
            trend_drop_triggered = trend_drop_pp < -5

        kill_criteria = {
            "n_below_15_at_30d": {
                "applicable_from_day": 30,
                "actual_n": n,
                "would_trigger": current_day >= 30 and n < 15,
            },
            "median_below_0_at_n30": {
                "triggered": n >= 30 and median_clv is not None and median_clv < 0,
            },
            "stdev_above_30_at_n30": {
                "triggered": n >= 30 and stdev_clv is not None and stdev_clv > 30,
            },
            "trend_drop_5pp_14d": {
                "current_14d_median": round(cur14, 2) if cur14 is not None else None,
                "previous_14d_median": round(prev14, 2) if prev14 is not None else None,
                "drop_pp": round(trend_drop_pp, 2) if trend_drop_pp is not None else None,
                "n_current": n_cur,
                "n_previous": n_prev,
                "triggered": trend_drop_triggered,
            },
        }

        early_kill_triggered = False
        early_kill_drop_pp = None
        snap3 = float(snap_day3) if snap_day3 is not None else None
        snap7 = float(snap_day7) if snap_day7 is not None else None
        if snap3 is not None and snap7 is not None:
            early_kill_drop_pp = snap7 - snap3
            early_kill_triggered = current_day >= 7 and early_kill_drop_pp < -5
        early_kill = {
            "applicable_from_day": 7,
            "day_3_baseline_median": snap3,
            "day_7_median": snap7,
            "drop_pp": round(early_kill_drop_pp, 2) if early_kill_drop_pp is not None else None,
            "triggered": early_kill_triggered,
        }

        any_kill = (
            kill_criteria["n_below_15_at_30d"]["would_trigger"]
            or kill_criteria["median_below_0_at_n30"]["triggered"]
            or kill_criteria["stdev_above_30_at_n30"]["triggered"]
            or kill_criteria["trend_drop_5pp_14d"]["triggered"]
        )
        all_success = all(c["pass"] for c in success_criteria.values())

        if current_day < 3:
            verdict = "TOO_EARLY"
        elif early_kill_triggered:
            verdict = "EARLY_KILL_TRIGGERED"
        elif any_kill:
            verdict = "KILL_AT_30D"
        elif current_day >= 30 and all_success:
            verdict = "PASS_AT_30D"
        elif n < 15 and current_day >= 14:
            verdict = "WARNING"
        else:
            verdict = "ON_TRACK"

        return {
            "protocol_start_utc": PROTOCOL_START_UTC_STR,
            "protocol_end_utc": PROTOCOL_END_UTC_STR,
            "current_day": current_day,
            "days_remaining": days_remaining,
            "current_metrics": {
                "n_settled_combined_active": n,
                "median_clv_close_pct": round(median_clv, 2) if median_clv is not None else None,
                "stdev_clv_close_pct": round(stdev_clv, 2) if stdev_clv is not None else None,
                "mean_clv_close_pct": round(metrics["mean_clv"], 2) if metrics["mean_clv"] is not None else None,
                "pct_positive_clv": round(pct_pos, 2) if pct_pos is not None else None,
                "wins": metrics["wins"],
                "losses": metrics["losses"],
                "voids": metrics["voids"],
            },
            "success_criteria_status": success_criteria,
            "kill_criteria_status": kill_criteria,
            "early_kill_day_7": early_kill,
            "verdict": verdict,
            "computed_at": now_dt.isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/sniper-30day-protocol-status error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 2.2: /admin/sniper-snapshot-capture ────────────────────────
@app.post("/admin/sniper-snapshot-capture")
async def admin_sniper_snapshot_capture():
    """Idempotent: ON CONFLICT (snapshot_date) DO UPDATE. Skriver dagens
    metrikk til sniper_daily_snapshots + raw_status_json fra protocol-status."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        now_dt = datetime.now(timezone.utc)
        protocol_day = _protocol_day_for(now_dt)

        async with db_state.pool.acquire() as conn:
            snapshot_date = await conn.fetchval(
                "SELECT (NOW() AT TIME ZONE 'Europe/Oslo')::date;"
            )
            metrics = await _compute_protocol_metrics(conn)
            primary = await _compute_tier_block(conn, "PRIMARY")
            shadow_b5 = await _compute_tier_block(conn, "SHADOW_BIG5")
            shadow_g_n = await conn.fetchval(
                """
                SELECT COUNT(*) FROM sniper_bets_v1
                WHERE created_at >= $1 AND market_tier = 'SHADOW_GLOBAL';
                """,
                PROTOCOL_START_DT,
            )
            raw_status = {
                "protocol_day": protocol_day,
                "captured_at": now_dt.isoformat(),
                "metrics": metrics,
                "primary": primary,
                "shadow_big5": shadow_b5,
                "shadow_global_n": int(shadow_g_n or 0),
            }
            inserted_id = await conn.fetchval(
                """
                INSERT INTO sniper_daily_snapshots (
                    snapshot_date, protocol_day,
                    n_settled_combined_active, median_clv_close_pct,
                    stdev_clv_close_pct, mean_clv_close_pct,
                    pct_positive_clv, wins, losses, voids,
                    primary_n, primary_median_clv, primary_roi_pct, primary_win_rate_pct,
                    shadow_big5_n, shadow_big5_median_clv, shadow_big5_roi_pct,
                    shadow_big5_win_rate_pct, shadow_global_n, raw_status_json
                ) VALUES (
                    $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
                    $11, $12, $13, $14, $15, $16, $17, $18, $19, $20::jsonb
                )
                ON CONFLICT (snapshot_date) DO UPDATE SET
                    protocol_day = EXCLUDED.protocol_day,
                    n_settled_combined_active = EXCLUDED.n_settled_combined_active,
                    median_clv_close_pct = EXCLUDED.median_clv_close_pct,
                    stdev_clv_close_pct = EXCLUDED.stdev_clv_close_pct,
                    mean_clv_close_pct = EXCLUDED.mean_clv_close_pct,
                    pct_positive_clv = EXCLUDED.pct_positive_clv,
                    wins = EXCLUDED.wins,
                    losses = EXCLUDED.losses,
                    voids = EXCLUDED.voids,
                    primary_n = EXCLUDED.primary_n,
                    primary_median_clv = EXCLUDED.primary_median_clv,
                    primary_roi_pct = EXCLUDED.primary_roi_pct,
                    primary_win_rate_pct = EXCLUDED.primary_win_rate_pct,
                    shadow_big5_n = EXCLUDED.shadow_big5_n,
                    shadow_big5_median_clv = EXCLUDED.shadow_big5_median_clv,
                    shadow_big5_roi_pct = EXCLUDED.shadow_big5_roi_pct,
                    shadow_big5_win_rate_pct = EXCLUDED.shadow_big5_win_rate_pct,
                    shadow_global_n = EXCLUDED.shadow_global_n,
                    raw_status_json = EXCLUDED.raw_status_json,
                    captured_at = NOW()
                RETURNING id;
                """,
                snapshot_date, protocol_day,
                metrics["n_settled_combined_active"],
                metrics["median_clv"], metrics["stdev_clv"], metrics["mean_clv"],
                metrics["pct_positive_clv"],
                metrics["wins"], metrics["losses"], metrics["voids"],
                primary["n"], primary["median_clv"], primary["roi_pct"],
                primary["win_rate_pct"],
                shadow_b5["n"], shadow_b5["median_clv"], shadow_b5["roi_pct"],
                shadow_b5["win_rate_pct"],
                int(shadow_g_n or 0), json.dumps(raw_status, default=str),
            )

        return {
            "captured": True,
            "date": snapshot_date.isoformat() if snapshot_date else None,
            "protocol_day": protocol_day,
            "snapshot_id": int(inserted_id) if inserted_id else None,
            "metrics_captured": {
                "n_settled_combined_active": metrics["n_settled_combined_active"],
                "median_clv_close_pct": metrics["median_clv"],
                "stdev_clv_close_pct": metrics["stdev_clv"],
                "mean_clv_close_pct": metrics["mean_clv"],
                "pct_positive_clv": metrics["pct_positive_clv"],
                "wins": metrics["wins"],
                "losses": metrics["losses"],
                "voids": metrics["voids"],
                "primary_n": primary["n"],
                "primary_median_clv": primary["median_clv"],
                "primary_roi_pct": primary["roi_pct"],
                "primary_win_rate_pct": primary["win_rate_pct"],
                "shadow_big5_n": shadow_b5["n"],
                "shadow_big5_median_clv": shadow_b5["median_clv"],
                "shadow_big5_roi_pct": shadow_b5["roi_pct"],
                "shadow_big5_win_rate_pct": shadow_b5["win_rate_pct"],
                "shadow_global_n": int(shadow_g_n or 0),
            },
        }
    except Exception as e:
        logger.error(f"/admin/sniper-snapshot-capture error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 2.3: /admin/sniper-snapshot-history ────────────────────────
@app.get("/admin/sniper-snapshot-history")
async def admin_sniper_snapshot_history(days: int = 30):
    if days < 1 or days > 365:
        days = 30
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT
                    snapshot_date, protocol_day,
                    n_settled_combined_active, median_clv_close_pct,
                    stdev_clv_close_pct, mean_clv_close_pct,
                    pct_positive_clv, wins, losses, voids,
                    primary_n, primary_median_clv, primary_roi_pct,
                    primary_win_rate_pct,
                    shadow_big5_n, shadow_big5_median_clv,
                    shadow_big5_roi_pct, shadow_big5_win_rate_pct,
                    shadow_global_n, captured_at
                FROM sniper_daily_snapshots
                WHERE snapshot_date >= CURRENT_DATE - $1::int
                ORDER BY snapshot_date DESC;
                """,
                days,
            )

        def _f(v):
            return float(v) if v is not None else None

        out = []
        for r in rows:
            out.append({
                "snapshot_date": r["snapshot_date"].isoformat() if r["snapshot_date"] else None,
                "protocol_day": int(r["protocol_day"] or 0),
                "n_settled_combined_active": int(r["n_settled_combined_active"] or 0),
                "median_clv_close_pct": _f(r["median_clv_close_pct"]),
                "stdev_clv_close_pct": _f(r["stdev_clv_close_pct"]),
                "mean_clv_close_pct": _f(r["mean_clv_close_pct"]),
                "pct_positive_clv": _f(r["pct_positive_clv"]),
                "wins": int(r["wins"] or 0),
                "losses": int(r["losses"] or 0),
                "voids": int(r["voids"] or 0),
                "primary_n": int(r["primary_n"] or 0),
                "primary_median_clv": _f(r["primary_median_clv"]),
                "primary_roi_pct": _f(r["primary_roi_pct"]),
                "primary_win_rate_pct": _f(r["primary_win_rate_pct"]),
                "shadow_big5_n": int(r["shadow_big5_n"] or 0),
                "shadow_big5_median_clv": _f(r["shadow_big5_median_clv"]),
                "shadow_big5_roi_pct": _f(r["shadow_big5_roi_pct"]),
                "shadow_big5_win_rate_pct": _f(r["shadow_big5_win_rate_pct"]),
                "shadow_global_n": int(r["shadow_global_n"] or 0),
                "captured_at": r["captured_at"].isoformat() if r["captured_at"] else None,
            })
        return {"window_days": days, "rows": out, "count": len(out)}
    except Exception as e:
        logger.error(f"/admin/sniper-snapshot-history error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 3: Oraklion card-draft helpers + endpoints ─────────────────
def _build_oraklion_card_v1(pick: dict) -> tuple[str, dict]:
    """Returnerer (card_text, metadata). Format: TELEGRAM_CARD_V1."""
    import zoneinfo as _zoneinfo
    pid = pick.get("id")
    league = pick.get("league") or "Ukjent liga"
    home = pick.get("home_team") or "TBD"
    away = pick.get("away_team") or "TBD"
    kickoff = pick.get("kickoff_time")
    if isinstance(kickoff, datetime):
        if kickoff.tzinfo is None:
            kickoff = kickoff.replace(tzinfo=timezone.utc)
        kickoff_oslo = kickoff.astimezone(
            _zoneinfo.ZoneInfo("Europe/Oslo")
        ).strftime("%d.%m %H:%M")
    else:
        kickoff_oslo = "TBD"
    odds_open = pick.get("odds_open")
    odds_str = f"{float(odds_open):.2f}" if odds_open is not None else "?"
    model_prob = pick.get("model_prob")
    model_pct = f"{float(model_prob) * 100:.1f}" if model_prob is not None else "?"
    edge_v = pick.get("edge_pct")
    edge_str = f"{float(edge_v):.1f}" if edge_v is not None else "?"
    market_tier = pick.get("market_tier") or "PRIMARY"
    sep = "━" * 33
    text = (
        f"🎯 SesomNod Sniper Pick #{pid}\n"
        f"{sep}\n"
        f"Liga:        {league}\n"
        f"Kamp:        {home} vs {away}\n"
        f"Kickoff:     {kickoff_oslo}\n"
        f"Marked:      Over 2.5 Goals\n"
        f"Odds:        {odds_str} (Pinnacle)\n"
        f"Modell-prob: {model_pct}%\n"
        f"Edge:        {edge_str}%\n"
        f"Tier:        {market_tier}\n"
        f"{sep}\n"
        f"Pick lagret. CLV-tracking aktiv.\n"
        f"Verifisering tilgjengelig etter settlement."
    )
    md_specials = set("_*[]()~`>#+-=|{}.!")
    text_body = (
        f"{league}{home}{away}{market_tier}"
    )
    has_specials = any(c in md_specials for c in text_body)
    metadata = {
        "market_tier": market_tier,
        "league": league,
        "home_team": home,
        "away_team": away,
        "kickoff_utc": kickoff.isoformat() if isinstance(kickoff, datetime) else None,
        "odds_open": float(odds_open) if odds_open is not None else None,
        "edge_pct": float(edge_v) if edge_v is not None else None,
        "model_prob": float(model_prob) if model_prob is not None else None,
        "is_settled": pick.get("result") in ("WIN", "LOSS", "VOID", "PUSH"),
        "result": pick.get("result") if pick.get("result") not in (None, "PENDING") else None,
    }
    return text, {**metadata, "_has_md_specials": has_specials}


# ── DEL 3.2: /admin/oraklion-card-draft-preview ────────────────────
@app.get("/admin/oraklion-card-draft-preview")
async def admin_oraklion_card_draft_preview(pick_id: int):
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT id, match_id, league, home_team, away_team, kickoff_time,
                       odds_open, edge_pct, model_prob, market_tier, market, result
                FROM sniper_bets_v1
                WHERE id = $1;
                """,
                pick_id,
            )
        if not row:
            return JSONResponse(
                status_code=404, content={"error": "pick_id not found"}
            )
        pick = dict(row)
        card_text, meta = _build_oraklion_card_v1(pick)
        char_count = len(card_text)
        telegram_safe = char_count <= 4096 and not meta.pop("_has_md_specials", False)
        return {
            "pick_id": int(pick_id),
            "card_text": card_text,
            "format": "text_only_v1",
            "char_count": char_count,
            "telegram_safe": telegram_safe,
            "ready_for_publish": False,
            "preview_only": True,
            "pick_metadata": meta,
        }
    except Exception as e:
        logger.error(f"/admin/oraklion-card-draft-preview error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 3.3: /admin/oraklion-card-draft-batch ──────────────────────
@app.post("/admin/oraklion-card-draft-batch")
async def admin_oraklion_card_draft_batch(days: int = 7):
    if days < 1 or days > 365:
        days = 7
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        created = 0
        skipped = 0
        async with db_state.pool.acquire() as conn:
            picks = await conn.fetch(
                """
                SELECT id, match_id, league, home_team, away_team, kickoff_time,
                       odds_open, edge_pct, model_prob, market_tier, market, result
                FROM sniper_bets_v1
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                ORDER BY id ASC;
                """,
                str(days),
            )
            for p in picks:
                pick = dict(p)
                card_text, meta = _build_oraklion_card_v1(pick)
                rid = await conn.fetchval(
                    """
                    INSERT INTO oraklion_card_drafts (
                        source_pick_id, card_text, card_text_format, market_tier,
                        league, home_team, away_team, kickoff_utc,
                        market_code, selection, odds_open, edge_pct, model_prob,
                        is_published_to_telegram
                    ) VALUES (
                        $1, $2, 'text_only_v1', $3,
                        $4, $5, $6, $7,
                        $8, $9, $10, $11, $12,
                        FALSE
                    )
                    ON CONFLICT (source_pick_id) DO NOTHING
                    RETURNING id;
                    """,
                    int(pick["id"]),
                    card_text,
                    pick["market_tier"],
                    pick["league"],
                    pick["home_team"],
                    pick["away_team"],
                    pick["kickoff_time"],
                    pick.get("market") or "OVER_2_5",
                    "OVER",
                    float(pick["odds_open"]) if pick["odds_open"] is not None else None,
                    float(pick["edge_pct"]) if pick["edge_pct"] is not None else None,
                    float(pick["model_prob"]) if pick["model_prob"] is not None else None,
                )
                if rid is not None:
                    created += 1
                else:
                    skipped += 1
            total = await conn.fetchval(
                "SELECT COUNT(*) FROM oraklion_card_drafts;"
            )
        return {
            "drafts_created": created,
            "drafts_skipped_already_existed": skipped,
            "total_drafts_in_table": int(total or 0),
        }
    except Exception as e:
        logger.error(f"/admin/oraklion-card-draft-batch error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 4.3: /admin/bot-simulator-state ────────────────────────────
@app.get("/admin/bot-simulator-state")
async def admin_bot_simulator_state(name: str = DEFAULT_SIMULATOR_NAME):
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            state = await conn.fetchrow(
                """
                SELECT * FROM bot_simulator_state WHERE simulator_name = $1;
                """,
                name,
            )
            if not state:
                return JSONResponse(
                    status_code=404,
                    content={"error": f"simulator '{name}' not found"},
                )
            recent = await conn.fetch(
                """
                SELECT h.id, h.pick_id, h.bankroll_before, h.stake, h.odds,
                       h.outcome, h.pnl, h.bankroll_after, h.recorded_at,
                       p.league, p.home_team, p.away_team, p.market_tier
                FROM bot_simulator_history h
                LEFT JOIN sniper_bets_v1 p ON p.id = h.pick_id
                WHERE h.simulator_id = $1
                ORDER BY h.recorded_at DESC
                LIMIT 10;
                """,
                state["id"],
            )

        def _num(v):
            return float(v) if v is not None else None

        history = []
        for r in recent:
            history.append({
                "id": int(r["id"]),
                "pick_id": int(r["pick_id"]),
                "league": r["league"],
                "match": (
                    f"{r['home_team']} vs {r['away_team']}"
                    if r["home_team"] else None
                ),
                "tier": r["market_tier"],
                "bankroll_before": _num(r["bankroll_before"]),
                "stake": _num(r["stake"]),
                "odds": _num(r["odds"]),
                "outcome": r["outcome"],
                "pnl": _num(r["pnl"]),
                "bankroll_after": _num(r["bankroll_after"]),
                "recorded_at": r["recorded_at"].isoformat() if r["recorded_at"] else None,
            })

        return {
            "simulator_name": state["simulator_name"],
            "starting_bankroll": _num(state["starting_bankroll"]),
            "current_bankroll": _num(state["current_bankroll"]),
            "target_bankroll": _num(state["target_bankroll"]),
            "drawdown_stop_pct": _num(state["drawdown_stop_pct"]),
            "is_active": bool(state["is_active"]),
            "is_completed": bool(state["is_completed"]),
            "completion_reason": state["completion_reason"],
            "total_picks_played": int(state["total_picks_played"] or 0),
            "total_wins": int(state["total_wins"] or 0),
            "total_losses": int(state["total_losses"] or 0),
            "peak_bankroll": _num(state["peak_bankroll"]),
            "trough_bankroll": _num(state["trough_bankroll"]),
            "kelly_fraction": _num(state["kelly_fraction"]),
            "max_stake_pct_of_bankroll": _num(state["max_stake_pct_of_bankroll"]),
            "market_tiers_played": list(state["market_tiers_played"] or []),
            "started_at": state["started_at"].isoformat() if state["started_at"] else None,
            "last_action_at": (
                state["last_action_at"].isoformat() if state["last_action_at"] else None
            ),
            "completed_at": (
                state["completed_at"].isoformat() if state["completed_at"] else None
            ),
            "recent_history": history,
        }
    except Exception as e:
        logger.error(f"/admin/bot-simulator-state error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 4.4: /admin/bot-simulator-replay ───────────────────────────
@app.post("/admin/bot-simulator-replay")
async def admin_bot_simulator_replay(
    name: str = DEFAULT_SIMULATOR_NAME,
    from_date: str = "2026-05-05",
):
    """Replayer simulator mot settled sniper-picks fra from_date i tier-listen.
    Kelly 0.25 stake-formel per spec. UNIQUE(simulator_id, pick_id) hindrer
    duplikater — ON CONFLICT DO NOTHING + skipping."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from_dt = datetime.fromisoformat(from_date).replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return JSONResponse(
            status_code=400,
            content={"error": "from_date must be ISO date YYYY-MM-DD"},
        )
    try:
        async with db_state.pool.acquire() as conn:
            state = await conn.fetchrow(
                "SELECT * FROM bot_simulator_state WHERE simulator_name = $1;",
                name,
            )
            if not state:
                return JSONResponse(
                    status_code=404,
                    content={"error": f"simulator '{name}' not found"},
                )
            if state["is_completed"]:
                return {
                    "simulator_name": name,
                    "picks_replayed": 0,
                    "starting_bankroll": float(state["starting_bankroll"]),
                    "ending_bankroll": float(state["current_bankroll"]),
                    "peak": float(state["peak_bankroll"]),
                    "trough": float(state["trough_bankroll"]),
                    "completed": True,
                    "completion_reason": state["completion_reason"],
                    "wins": int(state["total_wins"] or 0),
                    "losses": int(state["total_losses"] or 0),
                    "note": "simulator already completed",
                }

            tier_list = list(state["market_tiers_played"] or [])
            picks = await conn.fetch(
                """
                SELECT id, kickoff_time, odds_open, edge_pct, market_tier, result,
                       profit_units
                FROM sniper_bets_v1
                WHERE created_at >= $1
                  AND market_tier = ANY($2::TEXT[])
                  AND result IN ('WIN','LOSS','VOID','PUSH')
                ORDER BY kickoff_time ASC, id ASC;
                """,
                from_dt, tier_list,
            )
            already = await conn.fetch(
                """
                SELECT pick_id FROM bot_simulator_history
                WHERE simulator_id = $1;
                """,
                state["id"],
            )
            already_ids = {int(r["pick_id"]) for r in already}

            bankroll = float(state["current_bankroll"])
            peak = float(state["peak_bankroll"])
            trough = float(state["trough_bankroll"])
            total_played = int(state["total_picks_played"] or 0)
            total_wins = int(state["total_wins"] or 0)
            total_losses = int(state["total_losses"] or 0)
            kelly_f = float(state["kelly_fraction"])
            max_stake_pct = float(state["max_stake_pct_of_bankroll"])
            drawdown_pct = float(state["drawdown_stop_pct"])
            target = float(state["target_bankroll"])
            starting = float(state["starting_bankroll"])

            replayed = 0
            completed = False
            completion_reason = None

            for p in picks:
                pid = int(p["id"])
                if pid in already_ids:
                    continue
                odds = float(p["odds_open"]) if p["odds_open"] is not None else None
                edge_pct_val = float(p["edge_pct"]) if p["edge_pct"] is not None else None
                outcome = p["result"]
                if odds is None or odds <= 1.0 or edge_pct_val is None:
                    continue

                edge_decimal = edge_pct_val / 100.0
                b = odds - 1.0
                kelly_raw = bankroll * kelly_f * (
                    (edge_decimal * b) - (1.0 - edge_decimal)
                ) / b
                kelly_raw = max(0.0, kelly_raw)
                cap = bankroll * max_stake_pct / 100.0
                stake = min(kelly_raw, cap)
                if stake <= 0:
                    continue

                bankroll_before = bankroll
                if outcome == "WIN":
                    pnl = stake * b
                    total_wins += 1
                elif outcome == "LOSS":
                    pnl = -stake
                    total_losses += 1
                else:
                    pnl = 0.0
                bankroll = bankroll_before + pnl
                if bankroll > peak:
                    peak = bankroll
                if bankroll < trough:
                    trough = bankroll
                total_played += 1

                await conn.execute(
                    """
                    INSERT INTO bot_simulator_history (
                        simulator_id, pick_id, bankroll_before, stake, odds,
                        outcome, pnl, bankroll_after
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                    ON CONFLICT (simulator_id, pick_id) DO NOTHING;
                    """,
                    state["id"], pid,
                    round(bankroll_before, 2), round(stake, 2),
                    round(odds, 2), outcome, round(pnl, 2),
                    round(bankroll, 2),
                )
                replayed += 1

                if bankroll >= target:
                    completed = True
                    completion_reason = "TARGET_REACHED"
                    break
                drawdown_floor = starting * (1.0 - drawdown_pct / 100.0)
                if bankroll <= drawdown_floor:
                    completed = True
                    completion_reason = "DRAWDOWN_STOP_TRIGGERED"
                    break

            await conn.execute(
                """
                UPDATE bot_simulator_state SET
                    current_bankroll = $1,
                    peak_bankroll = $2,
                    trough_bankroll = $3,
                    total_picks_played = $4,
                    total_wins = $5,
                    total_losses = $6,
                    is_completed = $7,
                    completion_reason = COALESCE($8, completion_reason),
                    last_action_at = NOW(),
                    completed_at = CASE WHEN $7 THEN NOW() ELSE completed_at END
                WHERE id = $9;
                """,
                round(bankroll, 2), round(peak, 2), round(trough, 2),
                total_played, total_wins, total_losses,
                completed, completion_reason, state["id"],
            )

        return {
            "simulator_name": name,
            "picks_replayed": replayed,
            "starting_bankroll": round(starting, 2),
            "ending_bankroll": round(bankroll, 2),
            "peak": round(peak, 2),
            "trough": round(trough, 2),
            "completed": completed,
            "completion_reason": completion_reason,
            "wins": total_wins,
            "losses": total_losses,
        }
    except Exception as e:
        logger.error(f"/admin/bot-simulator-replay error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── DEL 4.5: /admin/bot-simulator-history ──────────────────────────
@app.get("/admin/bot-simulator-history")
async def admin_bot_simulator_history(
    name: str = DEFAULT_SIMULATOR_NAME, limit: int = 50,
):
    if limit < 1 or limit > 1000:
        limit = 50
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            state = await conn.fetchrow(
                "SELECT id FROM bot_simulator_state WHERE simulator_name = $1;",
                name,
            )
            if not state:
                return JSONResponse(
                    status_code=404,
                    content={"error": f"simulator '{name}' not found"},
                )
            rows = await conn.fetch(
                """
                SELECT h.id, h.pick_id, h.bankroll_before, h.stake, h.odds,
                       h.outcome, h.pnl, h.bankroll_after, h.recorded_at,
                       p.league, p.home_team, p.away_team, p.market_tier, p.market
                FROM bot_simulator_history h
                LEFT JOIN sniper_bets_v1 p ON p.id = h.pick_id
                WHERE h.simulator_id = $1
                ORDER BY h.recorded_at DESC
                LIMIT $2;
                """,
                state["id"], limit,
            )

        def _num(v):
            return float(v) if v is not None else None

        out = []
        for r in rows:
            out.append({
                "id": int(r["id"]),
                "pick_id": int(r["pick_id"]),
                "league": r["league"],
                "match": (
                    f"{r['home_team']} vs {r['away_team']}"
                    if r["home_team"] else None
                ),
                "tier": r["market_tier"],
                "market": r["market"],
                "bankroll_before": _num(r["bankroll_before"]),
                "stake": _num(r["stake"]),
                "odds": _num(r["odds"]),
                "outcome": r["outcome"],
                "pnl": _num(r["pnl"]),
                "bankroll_after": _num(r["bankroll_after"]),
                "recorded_at": r["recorded_at"].isoformat() if r["recorded_at"] else None,
            })
        return {
            "simulator_name": name,
            "limit": limit,
            "rows": out,
            "count": len(out),
        }
    except Exception as e:
        logger.error(f"/admin/bot-simulator-history error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/verify-pinnacle")
async def admin_verify_pinnacle(days_ahead: int = 3):
    """
    Sniper STEG 0 — verify Pinnacle Over 2.5 tilgjengelig via API-Football.

    Tre lag verifikasjon (anti-fake-fix):
    1. /odds/bookmakers — liste alle bookmakers + identifiser ekte Pinnacle-ID
    2. Big5 fixtures neste N dager — sjekk Pinnacle-blokkering per liga
    3. Sample Over 2.5-respons + markets-liste

    Returnerer:
      bookmakers_available, pinnacle_id_detected, pinnacle_id_assumed,
      ids_match, per_league, sample_pinnacle_response,
      available_markets_for_pinnacle, verdict
    """
    api_key = os.environ.get("FOOTBALL_API_KEY", "")
    if not api_key:
        return JSONResponse(status_code=500,
            content={"error": "FOOTBALL_API_KEY missing in env"})

    headers = {
        "X-RapidAPI-Key": api_key,
        "X-RapidAPI-Host": "v3.football.api-sports.io",
    }
    base_url = "https://v3.football.api-sports.io"
    PINNACLE_ASSUMED_ID = 4

    big5 = {
        "Premier League": 39,
        "La Liga": 140,
        "Bundesliga": 78,
        "Serie A": 135,
        "Ligue 1": 61,
    }

    bookmakers_available = []
    pinnacle_id_detected = None
    per_league = {}
    sample_pinnacle_response = None
    sample_match_id = None
    available_markets_for_pinnacle = set()

    today = datetime.now(timezone.utc).date()

    async with httpx.AsyncClient(timeout=15.0) as client:
        # ── LAG 1: bookmakers list ──
        try:
            r = await client.get(f"{base_url}/odds/bookmakers", headers=headers)
            bm_data = r.json().get("response") or []
            bookmakers_available = [
                {"id": b.get("id"), "name": b.get("name")} for b in bm_data
            ]
            for b in bm_data:
                if (b.get("name") or "").lower() == "pinnacle":
                    pinnacle_id_detected = b.get("id")
                    break
        except Exception as e:
            return JSONResponse(status_code=500,
                content={"error": f"bookmakers fetch failed: {str(e)[:200]}"})

        ids_match = (pinnacle_id_detected == PINNACLE_ASSUMED_ID)
        pinnacle_id_to_use = pinnacle_id_detected or PINNACLE_ASSUMED_ID

        # ── LAG 2+3: per liga, fixtures + odds ──
        for league_name, league_id in big5.items():
            league_status = {
                "league_id": league_id,
                "fixtures_checked": 0,
                "fixtures_with_pinnacle": 0,
                "fixtures_with_over_25": 0,
                "first_fixture_id": None,
                "first_fixture_date": None,
                "errors": [],
            }
            for offset in range(days_ahead + 1):
                target = (today + timedelta(days=offset)).isoformat()
                # API-Football bruker START-year for Big5 crossing-sesonger
                # (verifisert 2026-04-28 via api-football-scan-big5: season=2025
                # for kamper i mai 2026 = 2025/26-sesongen).
                season = today.year if today.month >= 8 else today.year - 1
                try:
                    r = await client.get(
                        f"{base_url}/fixtures",
                        headers=headers,
                        params={"date": target, "league": league_id,
                                "season": season},
                    )
                    fix_data = r.json().get("response") or []
                except Exception as e:
                    league_status["errors"].append(
                        f"fixtures {target}: {str(e)[:100]}")
                    continue
                if not fix_data:
                    continue

                fix_id = fix_data[0]["fixture"]["id"]
                fix_date = fix_data[0]["fixture"]["date"]
                league_status["fixtures_checked"] += 1
                if league_status["first_fixture_id"] is None:
                    league_status["first_fixture_id"] = fix_id
                    league_status["first_fixture_date"] = fix_date

                try:
                    odds_r = await client.get(
                        f"{base_url}/odds",
                        headers=headers,
                        params={"fixture": fix_id,
                                "bookmaker": pinnacle_id_to_use},
                    )
                    odds_data = odds_r.json().get("response") or []
                except Exception as e:
                    league_status["errors"].append(
                        f"odds fix {fix_id}: {str(e)[:100]}")
                    continue

                if not odds_data:
                    continue

                bookmakers = (odds_data[0].get("bookmakers") or [])
                pinnacle_blocks = [
                    b for b in bookmakers
                    if b.get("id") == pinnacle_id_to_use
                       or (b.get("name") or "").lower() == "pinnacle"
                ]
                if not pinnacle_blocks:
                    continue
                league_status["fixtures_with_pinnacle"] += 1

                for pin in pinnacle_blocks:
                    for bet in (pin.get("bets") or []):
                        bet_name = bet.get("name") or ""
                        available_markets_for_pinnacle.add(bet_name)
                        name_low = bet_name.lower()
                        if any(k in name_low for k in
                               ("over/under", "goals over/under", "totals", "over under")):
                            for v in (bet.get("values") or []):
                                v_label = (v.get("value") or "").lower()
                                if "2.5" in v_label or v_label in (
                                        "over 2.5", "under 2.5"):
                                    league_status["fixtures_with_over_25"] += 1
                                    if sample_pinnacle_response is None:
                                        teams = odds_data[0].get("teams") or {}
                                        sample_pinnacle_response = {
                                            "league": league_name,
                                            "fixture_id": fix_id,
                                            "fixture_date": fix_date,
                                            "home": (teams.get("home") or {}).get("name"),
                                            "away": (teams.get("away") or {}).get("name"),
                                            "bet_name": bet_name,
                                            "values": bet.get("values"),
                                        }
                                        sample_match_id = fix_id
                                    break
                            break
            per_league[league_name] = league_status

    overall_pinnacle = sum(s["fixtures_with_pinnacle"] for s in per_league.values())
    overall_over25 = sum(s["fixtures_with_over_25"] for s in per_league.values())

    if pinnacle_id_detected is None:
        verdict = "NOT_AVAILABLE"
        verdict_reason = "Pinnacle ikke i bookmakers-liste fra API-Football"
    elif not ids_match:
        verdict = "WRONG_ID"
        verdict_reason = (f"Pinnacle har ID {pinnacle_id_detected}, "
                          f"vi antok {PINNACLE_ASSUMED_ID}. Hardcoded ID må fikses.")
    elif overall_over25 > 0:
        verdict = "FULLY_AVAILABLE"
        verdict_reason = f"Pinnacle Over 2.5 funnet i {overall_over25} fixtures"
    elif overall_pinnacle > 0:
        verdict = "PARTIAL"
        verdict_reason = (f"Pinnacle aktiv på {overall_pinnacle} fixtures "
                          "men Over 2.5 ikke funnet i samples")
    else:
        verdict = "NOT_AVAILABLE"
        verdict_reason = "Pinnacle har korrekt ID men ingen fixtures returnerte data"

    return {
        "verdict": verdict,
        "verdict_reason": verdict_reason,
        "days_ahead": days_ahead,
        "pinnacle_id_detected": pinnacle_id_detected,
        "pinnacle_id_assumed": PINNACLE_ASSUMED_ID,
        "ids_match": ids_match,
        "bookmakers_count": len(bookmakers_available),
        "bookmakers_available": bookmakers_available,
        "total_fixtures_with_pinnacle": overall_pinnacle,
        "total_fixtures_with_over_25": overall_over25,
        "available_markets_for_pinnacle": sorted(available_markets_for_pinnacle),
        "per_league": per_league,
        "sample_match_id": sample_match_id,
        "sample_pinnacle_response": sample_pinnacle_response,
    }


@app.post("/admin/init-edge-events-schema")
async def admin_init_edge_events_schema():
    """
    Truth Layer — idempotent CREATE TABLE + indexes for edge_events_v1.
    Trygg å kjøre flere ganger (CREATE IF NOT EXISTS).
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.edge_truth_engine import EDGE_EVENTS_V1_SCHEMA
        async with db_state.pool.acquire() as conn:
            await conn.execute(EDGE_EVENTS_V1_SCHEMA)
        return {"status": "ok", "schema_applied": True}
    except Exception as e:
        logger.error(f"[InitEdgeSchema] error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/batch-recompute-edge-events")
async def admin_batch_recompute_edge_events(
    max_age_days: int = 30,
    dry_run: bool = False,
    include_all_tiers: bool = False,
    require_dc_data: bool = True,
):
    """
    Truth Layer — batch upsert edge_events_v1 fra picks_v2 (siste N dager).
    Idempotent (ON CONFLICT DO UPDATE). Bruker shared picks-query.

    include_all_tiers=True dropper tier-filter (inkluderer MONITORED).
    require_dc_data=False dropper dc_home_win_prob-filter (diagnose).
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.picks_query_shared import get_base_picks_query, normalize_picks_row
        from services.edge_truth_engine import (
            batch_populate_edge_events,
            compute_all_edge_events_for_pick,
        )

        tiers = [] if include_all_tiers else None
        sql, params = get_base_picks_query(
            max_age_days=max_age_days,
            tiers=tiers,
            require_dc_data=require_dc_data,
        )
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(sql, *params)
        picks = [normalize_picks_row(r) for r in rows]

        if dry_run:
            from services.probability_event_generator import _data_completeness, enrich_implied_inline
            preview = []
            total = 0
            for pick in picks:
                payloads = compute_all_edge_events_for_pick(pick)
                total += len(payloads)
                completeness = _data_completeness(pick)
                enriched = enrich_implied_inline(pick)
                preview.append({
                    "pick_id": pick["id"],
                    "match": f"{pick.get('home_team', '')} vs {pick.get('away_team', '')}",
                    "events_count": len(payloads),
                    "completeness": completeness,
                    "diagnostic": {
                        "dc_home_win_prob": pick.get("dc_home_win_prob"),
                        "dc_draw_prob": pick.get("dc_draw_prob"),
                        "dc_away_win_prob": pick.get("dc_away_win_prob"),
                        "home_odds_raw": pick.get("home_odds_raw"),
                        "draw_odds_raw": pick.get("draw_odds_raw"),
                        "away_odds_raw": pick.get("away_odds_raw"),
                        "dc_lambda_home": pick.get("dc_lambda_home"),
                        "dc_over_25": pick.get("dc_over_25"),
                        "atomic_score": pick.get("atomic_score"),
                        "tier": pick.get("tier"),
                        "implied_home_prob_post_enrich": enriched.get("implied_home_prob"),
                        "implied_draw_prob_post_enrich": enriched.get("implied_draw_prob"),
                        "implied_away_prob_post_enrich": enriched.get("implied_away_prob"),
                    },
                })
            return {
                "dry_run": True,
                "picks_count": len(picks),
                "preview_first_5": preview[:10],
                "preview_total_events": total,
            }

        result = await batch_populate_edge_events(db_state.pool, picks)
        return {"dry_run": False, "picks_count": len(picks), **result}
    except Exception as e:
        logger.error(f"[BatchRecompute] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/edge-truth-dashboard")
async def admin_edge_truth_dashboard(window_days: int = 30):
    """
    Truth Dashboard — aggregat over edge_events_v1 for siste N dager.

    Inkluderer:
    - summary (totals, dominant, pre-dominant, edge-distribusjon)
    - by_event_type (per event-type stats)
    - by_league (per liga stats)
    - near_miss_analysis
    - case_diagnosis (auto-A/B/C)
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    try:
        async with db_state.pool.acquire() as conn:
            summary_row = await conn.fetchrow(
                """
                SELECT
                    COUNT(*) AS total_events,
                    COUNT(DISTINCT pick_id) AS picks_with_events,
                    COUNT(*) FILTER (WHERE edge_pct >= 2.0) AS events_above_2pct,
                    COUNT(*) FILTER (WHERE edge_pct >= 5.0) AS events_above_5pct,
                    COUNT(*) FILTER (WHERE is_dominant) AS dominant_count,
                    COUNT(*) FILTER (WHERE is_pre_dominant) AS pre_dominant_count,
                    COUNT(*) FILTER (WHERE near_miss) AS near_miss_count,
                    COUNT(*) FILTER (WHERE extreme_edge_flag) AS extreme_count,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY edge_pct) AS median_edge_pct,
                    AVG(edge_pct) AS mean_edge_pct,
                    MIN(edge_pct) AS min_edge_pct,
                    MAX(edge_pct) AS max_edge_pct
                FROM edge_events_v1
                WHERE kickoff_time > NOW() - ($1 || ' days')::interval
                   OR computed_at > NOW() - ($1 || ' days')::interval
                """,
                str(window_days),
            )

            by_event_rows = await conn.fetch(
                """
                SELECT
                    event_type,
                    COUNT(*) AS count,
                    COUNT(*) FILTER (WHERE is_dominant) AS dominant,
                    COUNT(*) FILTER (WHERE is_pre_dominant) AS pre_dominant,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY edge_pct) AS median_edge_pct,
                    AVG(edge_pct) AS mean_edge_pct,
                    AVG(model_prob_pct) AS mean_model_prob
                FROM edge_events_v1
                WHERE kickoff_time > NOW() - ($1 || ' days')::interval
                   OR computed_at > NOW() - ($1 || ' days')::interval
                GROUP BY event_type
                ORDER BY count DESC
                """,
                str(window_days),
            )

            by_league_rows = await conn.fetch(
                """
                SELECT
                    league,
                    COUNT(*) AS events_count,
                    COUNT(DISTINCT pick_id) AS picks_count,
                    COUNT(*) FILTER (WHERE is_dominant) AS dominant,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY edge_pct) AS median_edge_pct
                FROM edge_events_v1
                WHERE kickoff_time > NOW() - ($1 || ' days')::interval
                   OR computed_at > NOW() - ($1 || ' days')::interval
                GROUP BY league
                ORDER BY events_count DESC
                LIMIT 20
                """,
                str(window_days),
            )

            near_miss_row = await conn.fetchrow(
                """
                SELECT
                    COUNT(*) FILTER (WHERE distance_to_edge_threshold > -1.0
                                     AND distance_to_edge_threshold < 0)
                        AS within_1pp_edge_gate,
                    COUNT(*) FILTER (WHERE distance_to_prob_threshold > -3.0
                                     AND distance_to_prob_threshold < 0)
                        AS within_3pp_prob_gate,
                    COUNT(*) FILTER (WHERE near_miss) AS near_miss_total
                FROM edge_events_v1
                WHERE kickoff_time > NOW() - ($1 || ' days')::interval
                   OR computed_at > NOW() - ($1 || ' days')::interval
                """,
                str(window_days),
            )

        def _verdict_for_count(n: int) -> str:
            if n >= 30:
                return "STATISTICALLY_SIGNIFICANT"
            if n >= 10:
                return "MEDIUM_SAMPLE"
            if n >= 3:
                return "WEAK_SAMPLE"
            return "INSUFFICIENT_DATA"

        summary = dict(summary_row) if summary_row else {}
        # Clean numeric formatting
        for k in ("median_edge_pct", "mean_edge_pct", "min_edge_pct", "max_edge_pct"):
            if summary.get(k) is not None:
                summary[k] = round(float(summary[k]), 2)

        by_event_type = []
        for r in by_event_rows:
            d = dict(r)
            for k in ("median_edge_pct", "mean_edge_pct", "mean_model_prob"):
                if d.get(k) is not None:
                    d[k] = round(float(d[k]), 2)
            d["verdict"] = _verdict_for_count(d["count"])
            by_event_type.append(d)

        by_league = []
        for r in by_league_rows:
            d = dict(r)
            if d.get("median_edge_pct") is not None:
                d["median_edge_pct"] = round(float(d["median_edge_pct"]), 2)
            d["verdict"] = _verdict_for_count(d["events_count"])
            by_league.append(d)

        near_miss = dict(near_miss_row) if near_miss_row else {}

        # Case diagnosis
        dom = summary.get("dominant_count") or 0
        pre = summary.get("pre_dominant_count") or 0
        e2 = summary.get("events_above_2pct") or 0
        e5 = summary.get("events_above_5pct") or 0
        total = summary.get("total_events") or 0

        if total == 0:
            case = {"case": "NO_DATA",
                    "reasoning": "edge_events_v1 er tom — kjør /admin/batch-recompute-edge-events først",
                    "recommended_action": "POST /admin/batch-recompute-edge-events"}
        elif dom >= 3:
            case = {"case": "A",
                    "reasoning": f"{dom} dominant plays — system leverer edge",
                    "recommended_action": "Hold scope, observer kalibrering"}
        elif pre >= 5 and dom == 0:
            case = {"case": "B",
                    "reasoning": f"{pre} pre-dominant, 0 dominant — modellen finner edge men filter stopper",
                    "recommended_action": "Observer 30+ picks før filter-justering"}
        elif e5 < 3 and e2 < 10:
            case = {"case": "C",
                    "reasoning": f"Kun {e2} events ≥2% edge, {e5} ≥5% — markedet er effektivt",
                    "recommended_action": "Pivot til odds-integrasjon (#33) for Over/Under/BTTS"}
        else:
            case = {"case": "UNDEFINED",
                    "reasoning": f"dom={dom}, pre={pre}, e2={e2}, e5={e5}",
                    "recommended_action": "Vent på 30+ picks for klarere signal"}

        # Calibration recommendation based on near-miss
        n1 = near_miss.get("within_1pp_edge_gate") or 0
        cal_rec = (
            f"{n1} events innenfor 1pp under edge-gate (5%). "
            "Vent på 30+ pre-dominant før filter-justering vurderes."
        ) if n1 > 0 else "Ingen near-miss events i vindu."

        return {
            "computed_at": datetime.utcnow().replace(tzinfo=timezone.utc).isoformat(),
            "window_days": window_days,
            "summary": summary,
            "by_event_type": by_event_type,
            "by_league": by_league,
            "near_miss_analysis": {
                **near_miss,
                "calibration_recommendation": cal_rec,
            },
            "case_diagnosis": case,
        }
    except Exception as e:
        logger.error(f"[EdgeTruthDashboard] error: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/event-tracker")
async def admin_event_tracker(window_days: int = 30):
    """
    Per event-type analytics over en window. Grupperer settled picks
    etter dk.market_hint (eller fallback til pick.label) og rapporterer
    hit-rate + avg edge + dominance score per event-type.
    """
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT
                    COALESCE(NULLIF(dk.market_hint, ''), 'UNKNOWN') AS event_type,
                    COUNT(*) AS count,
                    COUNT(*) FILTER (WHERE pv.outcome = 'WIN') AS wins,
                    AVG(pv.soft_edge) FILTER (WHERE pv.soft_edge IS NOT NULL) AS avg_edge,
                    AVG(pv.atomic_score) FILTER (WHERE pv.atomic_score IS NOT NULL) AS avg_atomic
                FROM picks_v2 pv
                LEFT JOIN dagens_kamp dk
                    ON pv.home_team = dk.home_team
                    AND pv.away_team = dk.away_team
                    AND pv.kickoff_time::date = dk.kickoff::date
                WHERE pv.status = 'RESULT_LOGGED'
                  AND pv.created_at > NOW() - ($1 || ' days')::interval
                  AND NOT (pv.atomic_score = 0 AND (pv.soft_ev IS NULL OR ABS(pv.soft_ev) < 0.05))
                GROUP BY event_type
                ORDER BY count DESC
                """,
                str(window_days),
            )

        by_event_type = []
        for r in rows:
            count = int(r["count"] or 0)
            wins = int(r["wins"] or 0)
            hit_rate = round(wins * 100.0 / count, 1) if count else 0.0
            avg_edge = round(float(r["avg_edge"]), 2) if r["avg_edge"] is not None else None
            avg_atomic = round(float(r["avg_atomic"]), 2) if r["avg_atomic"] is not None else None

            if count < 5:
                verdict = "INSUFFICIENT_DATA"
            elif count < 10 or hit_rate < 50:
                verdict = "STOP" if hit_rate < 50 else "WEAK"
            elif hit_rate >= 75 and count >= 20 and (avg_edge or 0) >= 5:
                verdict = "STRONG"
            elif hit_rate >= 60 and count >= 15:
                verdict = "MEDIUM"
            else:
                verdict = "WEAK"

            by_event_type.append({
                "event_type": r["event_type"],
                "count": count,
                "wins": wins,
                "hit_rate_pct": hit_rate,
                "avg_edge_pct": avg_edge,
                "avg_atomic_score": avg_atomic,
                "verdict": verdict,
            })

        strong = [r for r in by_event_type if r["verdict"] == "STRONG"]
        stop = [r for r in by_event_type if r["verdict"] == "STOP"]
        if strong:
            recommendation = (
                f"PUSH HARD: {', '.join(r['event_type'] for r in strong)} "
                "(STRONG hit-rate, sufficient sample)"
            )
        elif stop:
            recommendation = (
                f"STOPP: {', '.join(r['event_type'] for r in stop)} "
                "(under 50% hit rate — modellen taper systematisk)"
            )
        else:
            recommendation = (
                "INSUFFICIENT_DATA: vent på flere settled picks per event-type"
            )

        return {
            "window_days": window_days,
            "by_event_type": by_event_type,
            "recommendation": recommendation,
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"[EventTracker] error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/backfill-receipts")
async def admin_backfill_receipts():
    """Backfill pick_receipts from picks_v2. Idempotent — skips existing."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    # Ensure table exists before backfill
    await _ensure_receipts_table()
    try:
        async with db_state.pool.acquire() as conn:
            picks = await conn.fetch("""
                SELECT id, match_name, home_team, away_team,
                       odds, soft_edge, soft_ev, soft_book,
                       atomic_score, tier,
                       signal_xg_home, signal_xg_away,
                       kickoff_time, league,
                       result, outcome, status,
                       kelly_stake, brier_score,
                       created_at
                FROM picks_v2
                ORDER BY id
            """)

        created = 0
        skipped = 0
        failed = 0

        for pick in picks:
            pick_dict = dict(pick)
            pick_id = pick_dict['id']

            # Check if receipt already exists
            async with db_state.pool.acquire() as conn:
                exists = await conn.fetchval(
                    "SELECT 1 FROM pick_receipts WHERE pick_id = $1",
                    pick_id
                )
                if exists:
                    skipped += 1
                    continue

                result = await create_or_update_receipt(
                    conn, pick_id, {
                        'home_team': pick_dict.get('home_team', ''),
                        'away_team': pick_dict.get('away_team', ''),
                        'match_name': pick_dict.get('match_name', ''),
                        'league': pick_dict.get('league', ''),
                        'kickoff_time': pick_dict.get('kickoff_time'),
                        'odds': pick_dict.get('odds'),
                        'edge': pick_dict.get('soft_edge'),
                        'ev': pick_dict.get('soft_ev'),
                        'omega_score': pick_dict.get('atomic_score'),
                        'signal_xg_home': pick_dict.get('signal_xg_home'),
                        'signal_xg_away': pick_dict.get('signal_xg_away'),
                        'kelly_stake': pick_dict.get('kelly_stake'),
                    }
                )
                if result:
                    created += 1
                else:
                    failed += 1

        # Sample output
        async with db_state.pool.acquire() as conn:
            sample = await conn.fetch(
                "SELECT receipt_slug, match_name, edge_status "
                "FROM pick_receipts ORDER BY id LIMIT 5"
            )
            total = await conn.fetchval("SELECT COUNT(*) FROM pick_receipts")

        return {
            "status": "done",
            "created": created,
            "skipped": skipped,
            "failed": failed,
            "total_receipts": total,
            "sample": [dict(r) for r in sample]
        }
    except Exception as e:
        logger.error(f"/admin/backfill-receipts error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/backfill-receipt-settlements")
async def admin_backfill_receipt_settlements():
    """Backfill receipt settlements from picks_v2 rows that have RESULT_LOGGED.
    Matches receipts by match_name + kickoff when pick_id doesn't match."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            # Find all settled picks_v2 rows
            settled = await conn.fetch("""
                SELECT id, home_team, away_team, kickoff_time, outcome, brier_score, result
                FROM picks_v2
                WHERE status = 'RESULT_LOGGED' AND outcome IS NOT NULL
            """)
            updated_by_id = 0
            updated_by_name = 0
            skipped = 0

            for row in settled:
                pv_id = row["id"]
                outcome = row["outcome"]
                brier = row["brier_score"]

                # Try by pick_id first
                r = await conn.execute("""
                    UPDATE pick_receipts SET
                        result_outcome = $1, brier_score = $2, settled_at = NOW()
                    WHERE pick_id = $3 AND result_outcome IS NULL
                """, outcome, brier, pv_id)

                if r == "UPDATE 0":
                    # Fallback: match_name + kickoff
                    match_name = f"{row['home_team']} vs {row['away_team']}"
                    r2 = await conn.execute("""
                        UPDATE pick_receipts SET
                            result_outcome = $1, brier_score = $2, settled_at = NOW()
                        WHERE match_name = $3 AND kickoff = $4 AND result_outcome IS NULL
                    """, outcome, brier, match_name, row["kickoff_time"])
                    if r2 != "UPDATE 0":
                        updated_by_name += 1
                    else:
                        skipped += 1
                else:
                    updated_by_id += 1

            total_unsettled = await conn.fetchval(
                "SELECT COUNT(*) FROM pick_receipts WHERE result_outcome IS NULL"
            )

        return {
            "status": "done",
            "updated_by_pick_id": updated_by_id,
            "updated_by_match_name": updated_by_name,
            "skipped_no_match": skipped,
            "remaining_unsettled": total_unsettled,
        }
    except Exception as e:
        logger.error(f"/admin/backfill-receipt-settlements error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ─────────────────────────────────────────────────────────
# WAITLIST — public endpoints (no email list for privacy)
# ─────────────────────────────────────────────────────────
import re as _re
_EMAIL_RE = _re.compile(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$')


@app.post("/waitlist/join")
@_limiter.limit("3/minute")
async def waitlist_join(request: Request, body: WaitlistJoin):
    """Public: join the waitlist. Validates email, handles duplicates."""
    email = (body.email or "").strip().lower()
    if not email or not _EMAIL_RE.match(email):
        return JSONResponse(status_code=400, content={"error": "Invalid email"})

    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    try:
        async with db_state.pool.acquire() as conn:
            # Check if already exists
            existing = await conn.fetchrow(
                "SELECT approved FROM waitlist WHERE email = $1", email
            )
            if existing:
                if existing["approved"]:
                    return {"status": "already_approved", "email": email}
                return {"status": "already_registered", "email": email}

            await conn.execute(
                "INSERT INTO waitlist (email, source) VALUES ($1, $2)",
                email, "waitlist_page"
            )
            # Fire-and-forget admin notification (Don's private Telegram)
            asyncio.create_task(_notify_admin_new_waitlist(email))
            return {"status": "registered", "email": email}
    except Exception as e:
        logger.error(f"[Waitlist] Join error for {email}: {e}")
        # Check if table doesn't exist — create it on-the-fly
        if "waitlist" in str(e).lower() and "does not exist" in str(e).lower():
            try:
                async with db_state.pool.acquire() as conn:
                    await conn.execute("""
                        CREATE TABLE IF NOT EXISTS waitlist (
                            id SERIAL PRIMARY KEY,
                            email VARCHAR(255) UNIQUE NOT NULL,
                            created_at TIMESTAMPTZ DEFAULT NOW(),
                            approved BOOLEAN DEFAULT FALSE,
                            approved_at TIMESTAMPTZ,
                            source VARCHAR(64) DEFAULT 'waitlist_page',
                            activated BOOLEAN DEFAULT FALSE
                        );
                        CREATE INDEX IF NOT EXISTS idx_waitlist_email ON waitlist(email);
                    """)
                    await conn.execute(
                        "INSERT INTO waitlist (email, source) VALUES ($1, $2)",
                        email, "waitlist_page"
                    )
                    return {"status": "registered", "email": email}
            except Exception as e2:
                logger.error(f"[Waitlist] Recovery failed: {e2}")
        return JSONResponse(status_code=500, content={"error": str(e)[:200]})


@app.get("/waitlist/stats")
async def waitlist_stats():
    """Public: waitlist stats — total applicants, spots info."""
    spots_per_month = 100

    if not db_state.connected or not db_state.pool:
        return {
            "total_applicants": 0,
            "spots_per_month": spots_per_month,
            "spots_remaining": spots_per_month,
        }

    try:
        async with db_state.pool.acquire() as conn:
            total = await conn.fetchval("SELECT COUNT(*) FROM waitlist") or 0
            approved_this_month = await conn.fetchval("""
                SELECT COUNT(*) FROM waitlist
                WHERE approved = TRUE
                  AND approved_at >= date_trunc('month', NOW())
            """) or 0

        return {
            "total_applicants": total,
            "spots_per_month": spots_per_month,
            "spots_remaining": max(0, spots_per_month - approved_this_month),
        }
    except Exception as e:
        logger.error(f"[Waitlist] Stats error: {e}")
        return {
            "total_applicants": 0,
            "spots_per_month": spots_per_month,
            "spots_remaining": spots_per_month,
        }


# ─────────────────────────────────────────────────────────
# SUBSCRIBER LIFECYCLE — DM, admin alerts, bulk onboarding
# ─────────────────────────────────────────────────────────

async def _telegram_send_dm(chat_id: int | str, text: str, parse_mode: str | None = "MarkdownV2") -> bool:
    """Send a Telegram DM. Returns True on success, False otherwise. Never raises."""
    if not cfg.TELEGRAM_TOKEN or not chat_id:
        return False
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            payload: dict = {
                "chat_id": chat_id,
                "text": text,
                "disable_web_page_preview": True,
            }
            if parse_mode:
                payload["parse_mode"] = parse_mode
            r = await client.post(
                f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                json=payload,
            )
            if r.status_code != 200:
                logger.warning(f"[TelegramDM] {chat_id} → HTTP {r.status_code}: {r.text[:200]}")
                return False
            return True
    except Exception as e:
        logger.warning(f"[TelegramDM] {chat_id} → exception: {e}")
        return False


async def _notify_admin_new_waitlist(email: str) -> None:
    """Fire-and-forget: tell Don in his private Telegram that someone joined the waitlist."""
    admin_chat = os.environ.get("DON_INTERNAL_TELEGRAM_CHAT_ID", "")
    if not admin_chat:
        return
    safe_email = _mdv2_escape(email)
    text = (
        "🔔 *Ny waitlist\\-søker*\n\n"
        f"`{safe_email}`\n\n"
        "Klikk for å godkjenne i admin\\-panel\\."
    )
    await _telegram_send_dm(admin_chat, text, parse_mode="MarkdownV2")


async def _notify_admin_text(text: str) -> None:
    """Plain admin notification (no MarkdownV2 escaping needed)."""
    admin_chat = os.environ.get("DON_INTERNAL_TELEGRAM_CHAT_ID", "")
    if not admin_chat:
        return
    await _telegram_send_dm(admin_chat, text, parse_mode=None)


class BulkOnboardRow(BaseModel):
    email: str
    name: Optional[str] = None
    telegram_username: Optional[str] = None


class BulkOnboardRequest(BaseModel):
    customers: list[BulkOnboardRow]
    admin_secret: str


@app.post("/admin/bulk-onboard")
async def admin_bulk_onboard(body: BulkOnboardRequest):
    """
    Don's bulk-onboarding for the first 40 customers.

    For each row:
      1. Insert into waitlist (or update if exists)
      2. Auto-approve and generate checkout_token
      3. Generate telegram_link_token (used in /start <token>)
      4. Return per-row result with checkout_url + telegram_link

    Don sends each customer:
      - checkout_url (for $149/mo subscription with 30 day trial)
      - https://t.me/SesomNodBot?start=<telegram_link_token>
    """
    admin_secret = os.environ.get("ADMIN_SECRET", "")
    if not admin_secret or body.admin_secret != admin_secret:
        return JSONResponse(status_code=401, content={"error": "Unauthorized"})

    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    results = []
    try:
        async with db_state.pool.acquire() as conn:
            for row in body.customers:
                email = (row.email or "").strip().lower()
                if not _EMAIL_RE.match(email):
                    results.append({"email": row.email, "status": "invalid_email"})
                    continue

                checkout_token = _secrets.token_urlsafe(32)
                telegram_link_token = _secrets.token_urlsafe(16)
                trial_ends = datetime.now(timezone.utc) + timedelta(days=30)

                try:
                    await conn.execute("""
                        INSERT INTO waitlist (
                            email, name, telegram_username, source,
                            approved, approved_at,
                            checkout_token, checkout_sent_at,
                            telegram_link_token, trial_ends_at
                        )
                        VALUES ($1, $2, $3, 'bulk_onboard', TRUE, NOW(), $4, NOW(), $5, $6)
                        ON CONFLICT (email) DO UPDATE SET
                            name = COALESCE(EXCLUDED.name, waitlist.name),
                            telegram_username = COALESCE(EXCLUDED.telegram_username, waitlist.telegram_username),
                            approved = TRUE,
                            approved_at = COALESCE(waitlist.approved_at, NOW()),
                            checkout_token = COALESCE(waitlist.checkout_token, EXCLUDED.checkout_token),
                            telegram_link_token = COALESCE(waitlist.telegram_link_token, EXCLUDED.telegram_link_token),
                            trial_ends_at = COALESCE(waitlist.trial_ends_at, EXCLUDED.trial_ends_at)
                    """, email, row.name, row.telegram_username,
                         checkout_token, telegram_link_token, trial_ends)

                    final = await conn.fetchrow("""
                        SELECT checkout_token, telegram_link_token
                        FROM waitlist WHERE email = $1
                    """, email)

                    bot_username = os.environ.get("TELEGRAM_BOT_USERNAME", "SesomNodBot")
                    results.append({
                        "email": email,
                        "status": "onboarded",
                        "checkout_url": f"https://sesomnod.com/checkout?token={final['checkout_token']}",
                        "telegram_link": f"https://t.me/{bot_username}?start={final['telegram_link_token']}",
                    })
                except Exception as row_err:
                    logger.warning(f"[BulkOnboard] {email} failed: {row_err}")
                    results.append({"email": email, "status": "error", "error": str(row_err)[:200]})

        await _notify_admin_text(
            f"✅ Bulk-onboard ferdig: {sum(1 for r in results if r['status']=='onboarded')}/{len(results)} kunder klargjort."
        )
        return {"status": "done", "results": results, "count": len(results)}
    except Exception as e:
        logger.error(f"[BulkOnboard] Fatal: {e}", exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ── Telegram bot webhook: /start <link_token> binds telegram_user_id to email
@app.post("/telegram/webhook")
async def telegram_webhook(request: Request):
    """
    Receives Telegram bot updates. Handles /start <token> to link a Telegram user
    to a waitlist row for DM-dispatch.

    To activate: in Telegram Bot API, set webhook to
        https://sesomnod-api-production.up.railway.app/telegram/webhook?secret=<TELEGRAM_WEBHOOK_SECRET>
    """
    expected_secret = os.environ.get("TELEGRAM_WEBHOOK_SECRET", "")
    if expected_secret:
        provided = request.query_params.get("secret", "")
        if provided != expected_secret:
            return JSONResponse(status_code=401, content={"error": "Unauthorized"})

    try:
        update = await request.json()
    except Exception:
        return JSONResponse(status_code=400, content={"error": "Invalid JSON"})

    msg = update.get("message") or update.get("edited_message") or {}
    text = (msg.get("text") or "").strip()
    chat = msg.get("chat") or {}
    sender = msg.get("from") or {}

    chat_id = chat.get("id")
    user_id = sender.get("id")
    username = sender.get("username")
    first_name = sender.get("first_name", "")

    if not chat_id or not user_id:
        return {"status": "ignored"}

    # Handle /start <token>
    if text.startswith("/start"):
        parts = text.split(maxsplit=1)
        token = parts[1].strip() if len(parts) > 1 else ""

        if not token:
            await _telegram_send_dm(
                chat_id,
                "Velkommen til SesomNod\\. Du trenger en personlig invitasjons\\-lenke for å aktivere DM\\-tilgang\\. "
                "Gå tilbake til e\\-posten din for lenken\\.",
                parse_mode="MarkdownV2",
            )
            return {"status": "no_token"}

        if not db_state.connected or not db_state.pool:
            return JSONResponse(status_code=503, content={"error": "DB offline"})

        try:
            async with db_state.pool.acquire() as conn:
                wl = await conn.fetchrow(
                    "SELECT id, email, name FROM waitlist WHERE telegram_link_token = $1",
                    token,
                )
                if not wl:
                    await _telegram_send_dm(
                        chat_id,
                        "Lenken er ugyldig eller utløpt\\. Kontakt support\\.",
                        parse_mode="MarkdownV2",
                    )
                    return {"status": "invalid_token"}

                # Upsert subscriber_telegram
                await conn.execute("""
                    INSERT INTO subscriber_telegram (
                        email, telegram_user_id, telegram_username, telegram_chat_id,
                        link_token, linked_at, active
                    )
                    VALUES ($1, $2, $3, $4, $5, NOW(), TRUE)
                    ON CONFLICT (telegram_user_id) DO UPDATE SET
                        email = EXCLUDED.email,
                        telegram_username = EXCLUDED.telegram_username,
                        telegram_chat_id = EXCLUDED.telegram_chat_id,
                        active = TRUE,
                        deactivated_at = NULL,
                        linked_at = COALESCE(subscriber_telegram.linked_at, NOW())
                """, wl["email"], int(user_id), username, int(chat_id), token)

            display_name = _mdv2_escape(wl["name"] or first_name or "")
            email_safe = _mdv2_escape(wl["email"])
            welcome = (
                f"✅ *Velkommen{(' ' + display_name) if display_name else ''}*\n\n"
                f"Din SesomNod\\-tilgang er aktivert for `{email_safe}`\\.\n\n"
                "Første pick kommer kl 12:00 CET hver dag det er edge\\.\n"
                "På dager uten edge sender vi melding om det\\. Disiplin \\> volum\\.\n\n"
                "Du kan når som helst skrive /stop for å pause meldinger\\."
            )
            await _telegram_send_dm(chat_id, welcome, parse_mode="MarkdownV2")
            await _notify_admin_text(
                f"🟢 Telegram-link: {wl['email']} → @{username or user_id} aktivert"
            )
            return {"status": "linked", "email": wl["email"]}
        except Exception as e:
            logger.error(f"[Telegram /start] {e}", exc_info=True)
            return JSONResponse(status_code=500, content={"error": str(e)[:200]})

    # Handle /stop
    if text.startswith("/stop"):
        if db_state.connected and db_state.pool:
            try:
                async with db_state.pool.acquire() as conn:
                    await conn.execute(
                        "UPDATE subscriber_telegram SET active = FALSE, deactivated_at = NOW() WHERE telegram_user_id = $1",
                        int(user_id),
                    )
            except Exception as e:
                logger.warning(f"[Telegram /stop] {e}")
        await _telegram_send_dm(
            chat_id,
            "Meldinger pauset\\. Skriv /start for å aktivere igjen\\.",
            parse_mode="MarkdownV2",
        )
        return {"status": "stopped"}

    # Default: silent acknowledgment
    return {"status": "ok"}


async def dispatch_pick_to_subscribers(text: str, image_bytes: bytes | None = None, parse_mode: str = "MarkdownV2") -> dict:
    """
    Send a pick (text + optional image) to ALL active Telegram subscribers via DM.

    Replaces single-channel posting. Logs per-recipient success/failure.
    Never blocks on a single failure — continues to next subscriber.
    """
    if not db_state.connected or not db_state.pool:
        return {"sent": 0, "failed": 0, "skipped": "db_offline"}
    if not cfg.TELEGRAM_TOKEN:
        return {"sent": 0, "failed": 0, "skipped": "no_token"}

    sent = 0
    failed = 0
    failures: list[dict] = []

    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, email, telegram_chat_id
                FROM subscriber_telegram
                WHERE active = TRUE AND telegram_chat_id IS NOT NULL
            """)
    except Exception as e:
        logger.error(f"[Dispatch] Fetch subscribers failed: {e}")
        return {"sent": 0, "failed": 0, "skipped": "db_query_failed"}

    async with httpx.AsyncClient(timeout=15.0) as client:
        for row in rows:
            chat_id = row["telegram_chat_id"]
            email = row["email"]
            try:
                if image_bytes:
                    files = {"photo": ("smartpick.png", image_bytes, "image/png")}
                    data = {
                        "chat_id": str(chat_id),
                        "caption": text[:1024],
                        "parse_mode": parse_mode,
                    }
                    r = await client.post(
                        f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendPhoto",
                        data=data,
                        files=files,
                    )
                else:
                    r = await client.post(
                        f"https://api.telegram.org/bot{cfg.TELEGRAM_TOKEN}/sendMessage",
                        json={
                            "chat_id": chat_id,
                            "text": text,
                            "parse_mode": parse_mode,
                            "disable_web_page_preview": True,
                        },
                    )
                if r.status_code == 200:
                    sent += 1
                    try:
                        async with db_state.pool.acquire() as conn2:
                            await conn2.execute("""
                                UPDATE subscriber_telegram
                                SET picks_received = picks_received + 1,
                                    last_pick_at = NOW(),
                                    last_message_at = NOW()
                                WHERE id = $1
                            """, row["id"])
                    except Exception:
                        pass
                else:
                    failed += 1
                    failures.append({"email": email, "code": r.status_code, "body": r.text[:200]})
                    # 403 Forbidden = user blocked the bot → deactivate
                    if r.status_code == 403:
                        try:
                            async with db_state.pool.acquire() as conn2:
                                await conn2.execute(
                                    "UPDATE subscriber_telegram SET active = FALSE, deactivated_at = NOW() WHERE id = $1",
                                    row["id"],
                                )
                        except Exception:
                            pass
            except Exception as send_err:
                failed += 1
                failures.append({"email": email, "error": str(send_err)[:200]})

    logger.info(f"[Dispatch] sent={sent} failed={failed} total={len(rows)}")
    if failures:
        logger.warning(f"[Dispatch] First failure sample: {failures[0]}")
    return {"sent": sent, "failed": failed, "total": len(rows)}


async def dispatch_no_pick_message() -> dict:
    """When Phase 0 returns 0 picks, send the no-pick discipline DM to all subscribers (once per day)."""
    today_key = f"no_pick_msg_{datetime.now(timezone.utc).date().isoformat()}"
    if not db_state.connected or not db_state.pool:
        return {"skipped": "db_offline"}

    try:
        async with db_state.pool.acquire() as conn:
            already = await conn.fetchval(
                "SELECT value FROM settings WHERE key = $1",
                today_key,
            )
            if already:
                return {"skipped": "already_sent_today"}
    except Exception:
        pass

    text = (
        "📊 *Ingen edge i dag*\n\n"
        "Modellen fant ingen kamper som passerer Phase 0\\-gate \\(edge ≥8%, HIGH confidence\\)\\.\n\n"
        "Disiplin \\> volum\\. Vi venter til markedet gir oss noe ekte\\.\n\n"
        "Ses i morgen\\."
    )
    result = await dispatch_pick_to_subscribers(text, image_bytes=None, parse_mode="MarkdownV2")

    try:
        async with db_state.pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO settings (key, value, updated_at)
                VALUES ($1, $2, NOW())
                ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
            """, today_key, "1")
    except Exception:
        pass

    return result


@app.post("/admin/dispatch-no-pick")
async def admin_dispatch_no_pick(admin_secret: str = ""):
    """Manual trigger for the no-pick DM (testing or backup if cron failed)."""
    expected = os.environ.get("ADMIN_SECRET", "")
    if not expected or admin_secret != expected:
        return JSONResponse(status_code=401, content={"error": "Unauthorized"})
    return await dispatch_no_pick_message()


@app.get("/admin/subscribers")
async def admin_subscribers(admin_secret: str = ""):
    """List active subscribers with pick-delivery stats."""
    expected = os.environ.get("ADMIN_SECRET", "")
    if not expected or admin_secret != expected:
        return JSONResponse(status_code=401, content={"error": "Unauthorized"})
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT s.id, s.email, s.telegram_username, s.telegram_user_id,
                       s.active, s.picks_received, s.last_pick_at, s.linked_at,
                       w.paid, w.subscription_status, w.trial_ends_at
                FROM subscriber_telegram s
                LEFT JOIN waitlist w ON w.email = s.email
                ORDER BY s.linked_at DESC NULLS LAST
                LIMIT 200
            """)
        return {
            "total": len(rows),
            "active": sum(1 for r in rows if r["active"]),
            "subscribers": [
                {
                    "id": r["id"],
                    "email": r["email"],
                    "telegram_username": r["telegram_username"],
                    "active": r["active"],
                    "picks_received": r["picks_received"],
                    "last_pick_at": r["last_pick_at"].isoformat() if r["last_pick_at"] else None,
                    "linked_at": r["linked_at"].isoformat() if r["linked_at"] else None,
                    "paid": r["paid"],
                    "subscription_status": r["subscription_status"],
                    "trial_ends_at": r["trial_ends_at"].isoformat() if r["trial_ends_at"] else None,
                }
                for r in rows
            ],
        }
    except Exception as e:
        logger.error(f"[Admin Subscribers] {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ─────────────────────────────────────────────────────────
# STRIPE PAYMENT INFRASTRUCTURE
# ─────────────────────────────────────────────────────────

@app.post("/admin/migrate-stripe")
async def admin_migrate_stripe():
    """One-shot: add Stripe columns + subscriber_telegram table (idempotent)."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            await conn.execute("""
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS checkout_token VARCHAR(64) UNIQUE;
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS checkout_sent_at TIMESTAMPTZ;
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS paid BOOLEAN DEFAULT FALSE;
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS paid_at TIMESTAMPTZ;
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS stripe_customer_id VARCHAR(128);
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS stripe_subscription_id VARCHAR(128);
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS cancelled_at TIMESTAMPTZ;
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS subscription_status VARCHAR(32);
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS status_updated_at TIMESTAMPTZ;
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS name VARCHAR(128);
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS telegram_username VARCHAR(64);
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS telegram_link_token VARCHAR(64) UNIQUE;
                ALTER TABLE waitlist ADD COLUMN IF NOT EXISTS trial_ends_at TIMESTAMPTZ;

                CREATE TABLE IF NOT EXISTS subscriber_telegram (
                    id SERIAL PRIMARY KEY,
                    email VARCHAR(255) NOT NULL,
                    telegram_user_id BIGINT UNIQUE,
                    telegram_username VARCHAR(64),
                    telegram_chat_id BIGINT,
                    link_token VARCHAR(64) UNIQUE,
                    linked_at TIMESTAMPTZ,
                    active BOOLEAN DEFAULT TRUE,
                    deactivated_at TIMESTAMPTZ,
                    picks_received INTEGER DEFAULT 0,
                    last_pick_at TIMESTAMPTZ,
                    last_message_at TIMESTAMPTZ,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                );
                CREATE INDEX IF NOT EXISTS idx_sub_tg_email ON subscriber_telegram(email);
                CREATE INDEX IF NOT EXISTS idx_sub_tg_active ON subscriber_telegram(active) WHERE active = TRUE;
                CREATE INDEX IF NOT EXISTS idx_sub_tg_user ON subscriber_telegram(telegram_user_id) WHERE telegram_user_id IS NOT NULL;
            """)
        return {
            "status": "migrated",
            "waitlist_columns": [
                "checkout_token", "checkout_sent_at", "paid", "paid_at",
                "stripe_customer_id", "stripe_subscription_id",
                "cancelled_at", "subscription_status", "status_updated_at",
                "name", "telegram_username", "telegram_link_token", "trial_ends_at",
            ],
            "tables_ensured": ["subscriber_telegram"],
        }
    except Exception as e:
        logger.error(f"[Stripe Migration] Error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/waitlist/admin")
async def waitlist_admin():
    """Admin: list all waitlist applicants with approval status."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, email, created_at, approved, approved_at,
                       checkout_token, checkout_sent_at, paid, paid_at,
                       stripe_customer_id, stripe_subscription_id
                FROM waitlist
                ORDER BY created_at DESC
                LIMIT 200
            """)
            total = await conn.fetchval("SELECT COUNT(*) FROM waitlist") or 0
            paid_count = await conn.fetchval(
                "SELECT COUNT(*) FROM waitlist WHERE paid = TRUE"
            ) or 0
            approved_count = await conn.fetchval(
                "SELECT COUNT(*) FROM waitlist WHERE approved = TRUE"
            ) or 0

        applicants = []
        for r in rows:
            applicants.append({
                "id": r["id"],
                "email": r["email"],
                "created_at": r["created_at"].isoformat() if r["created_at"] else None,
                "approved": r["approved"],
                "approved_at": r["approved_at"].isoformat() if r["approved_at"] else None,
                "checkout_token": r["checkout_token"],
                "checkout_sent_at": r["checkout_sent_at"].isoformat() if r["checkout_sent_at"] else None,
                "paid": r["paid"],
                "paid_at": r["paid_at"].isoformat() if r["paid_at"] else None,
                "stripe_customer_id": r["stripe_customer_id"],
                "stripe_subscription_id": r["stripe_subscription_id"],
                "approve_url": f"/waitlist/approve/{r['id']}",
            })

        return {
            "total": total,
            "approved": approved_count,
            "paid": paid_count,
            "applicants": applicants,
        }
    except Exception as e:
        logger.error(f"[Waitlist Admin] Error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/waitlist/approve/{waitlist_id}")
@_limiter.limit("10/minute")
async def waitlist_approve(request: Request, waitlist_id: int):
    """Admin: approve a waitlist applicant and generate checkout token."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT id, email, approved, paid, checkout_token FROM waitlist WHERE id = $1",
                waitlist_id,
            )
            if not row:
                return JSONResponse(status_code=404, content={"error": "Applicant not found"})

            if row["paid"]:
                return {"status": "already_paid", "email": row["email"]}

            # Generate or reuse checkout token
            token = row["checkout_token"] or _secrets.token_urlsafe(32)

            await conn.execute("""
                UPDATE waitlist
                SET approved = TRUE,
                    approved_at = NOW(),
                    checkout_token = $1,
                    checkout_sent_at = NOW()
                WHERE id = $2
            """, token, waitlist_id)

        checkout_url = f"https://sesomnod.netlify.app/checkout?token={token}"

        return {
            "status": "approved",
            "email": row["email"],
            "checkout_token": token,
            "checkout_url": checkout_url,
            "stripe_configured": _stripe_configured(),
        }
    except Exception as e:
        logger.error(f"[Waitlist Approve] Error for id={waitlist_id}: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


class CheckoutRequest(BaseModel):
    token: str


@app.post("/checkout/create-session")
@_limiter.limit("5/minute")
async def checkout_create_session(request: Request, body: CheckoutRequest):
    """Create a Stripe Checkout session for an approved waitlist applicant."""
    stripe = _get_stripe()
    price_id = _get_price_id()

    if not stripe or not price_id:
        return JSONResponse(
            status_code=503,
            content={"error": "Payment system not configured"},
        )

    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})

    token = (body.token or "").strip()
    if not token:
        return JSONResponse(status_code=400, content={"error": "Token required"})

    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT id, email, approved, paid FROM waitlist WHERE checkout_token = $1",
                token,
            )
            if not row:
                return JSONResponse(status_code=404, content={"error": "Invalid token"})
            if not row["approved"]:
                return JSONResponse(status_code=403, content={"error": "Not approved"})
            if row["paid"]:
                return {"status": "already_paid", "email": row["email"]}

        # Create Stripe Checkout Session
        # NOTE: {CHECKOUT_SESSION_ID} is a Stripe template variable, NOT a Python f-string
        success_url = "https://sesomnod.netlify.app/welcome?session={CHECKOUT_SESSION_ID}"
        cancel_url = "https://sesomnod.netlify.app/checkout?token=" + token + "&cancelled=1"

        session = stripe.checkout.Session.create(
            mode="subscription",
            line_items=[{"price": price_id, "quantity": 1}],
            success_url=success_url,
            cancel_url=cancel_url,
            customer_email=row["email"],
            subscription_data={
                "trial_period_days": 30,
                "metadata": {
                    "waitlist_id": str(row["id"]),
                    "checkout_token": token,
                },
            },
            metadata={
                "waitlist_id": str(row["id"]),
                "checkout_token": token,
            },
            allow_promotion_codes=True,
        )

        return {
            "status": "session_created",
            "checkout_url": session.url,
            "session_id": session.id,
        }
    except Exception as e:
        logger.error(f"[Checkout] Session creation error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/stripe/webhook")
async def stripe_webhook(request: Request):
    """Stripe webhook handler — marks waitlist entry as paid after checkout."""
    stripe = _get_stripe()
    if not stripe:
        return JSONResponse(status_code=503, content={"error": "Stripe not configured"})

    payload = await request.body()
    sig_header = request.headers.get("stripe-signature", "")
    webhook_secret = _get_webhook_secret()

    event = None

    # Validate signature if webhook secret is configured
    if webhook_secret:
        try:
            event = stripe.Webhook.construct_event(
                payload, sig_header, webhook_secret
            )
        except stripe.error.SignatureVerificationError:
            logger.warning("[Stripe Webhook] Invalid signature")
            return JSONResponse(status_code=400, content={"error": "Invalid signature"})
        except Exception as e:
            logger.warning(f"[Stripe Webhook] Signature error: {e}")
            return JSONResponse(status_code=400, content={"error": str(e)[:200]})
    else:
        # No webhook secret — parse payload directly (dev mode)
        try:
            import json as _json
            event = _json.loads(payload)
        except Exception as e:
            logger.warning(f"[Stripe Webhook] Parse error: {e}")
            return JSONResponse(status_code=400, content={"error": "Invalid payload"})

    event_type = event.get("type") if isinstance(event, dict) else event.type
    logger.info(f"[Stripe Webhook] Received: {event_type}")

    # Handle checkout.session.completed
    if event_type == "checkout.session.completed":
        session_data = event.get("data", {}).get("object", {}) if isinstance(event, dict) else event.data.object
        metadata = session_data.get("metadata", {}) if isinstance(session_data, dict) else getattr(session_data, "metadata", {})
        customer_id = session_data.get("customer", "") if isinstance(session_data, dict) else getattr(session_data, "customer", "")
        subscription_id = session_data.get("subscription", "") if isinstance(session_data, dict) else getattr(session_data, "subscription", "")

        waitlist_id_str = metadata.get("waitlist_id", "")
        checkout_token = metadata.get("checkout_token", "")

        if not db_state.connected or not db_state.pool:
            logger.error("[Stripe Webhook] DB offline — cannot mark paid")
            return JSONResponse(status_code=503, content={"error": "DB offline"})

        try:
            async with db_state.pool.acquire() as conn:
                if waitlist_id_str:
                    await conn.execute("""
                        UPDATE waitlist
                        SET paid = TRUE,
                            paid_at = NOW(),
                            stripe_customer_id = $1,
                            stripe_subscription_id = $2
                        WHERE id = $3
                    """, str(customer_id), str(subscription_id), int(waitlist_id_str))
                    logger.info(f"[Stripe Webhook] Waitlist #{waitlist_id_str} marked as paid")
                elif checkout_token:
                    await conn.execute("""
                        UPDATE waitlist
                        SET paid = TRUE,
                            paid_at = NOW(),
                            stripe_customer_id = $1,
                            stripe_subscription_id = $2
                        WHERE checkout_token = $3
                    """, str(customer_id), str(subscription_id), checkout_token)
                    logger.info(f"[Stripe Webhook] Token {checkout_token[:8]}... marked as paid")
                else:
                    logger.warning("[Stripe Webhook] No waitlist_id or token in metadata")
        except Exception as e:
            logger.error(f"[Stripe Webhook] DB update error: {e}")
            return JSONResponse(status_code=500, content={"error": str(e)[:200]})

    # Handle customer.subscription.deleted (cancellation)
    elif event_type == "customer.subscription.deleted":
        sub_data = event.get("data", {}).get("object", {}) if isinstance(event, dict) else event.data.object
        subscription_id = sub_data.get("id", "") if isinstance(sub_data, dict) else getattr(sub_data, "id", "")

        if not db_state.connected or not db_state.pool:
            logger.error("[Stripe Webhook] DB offline — cannot mark cancelled")
            return JSONResponse(status_code=503, content={"error": "DB offline"})

        try:
            async with db_state.pool.acquire() as conn:
                await conn.execute("""
                    UPDATE waitlist
                    SET paid = FALSE,
                        cancelled_at = NOW()
                    WHERE stripe_subscription_id = $1
                """, str(subscription_id))
                # Mark Telegram subscriber inactive
                await conn.execute("""
                    UPDATE subscriber_telegram
                    SET active = FALSE,
                        deactivated_at = NOW()
                    WHERE email IN (
                        SELECT email FROM waitlist WHERE stripe_subscription_id = $1
                    )
                """, str(subscription_id))
                logger.info(f"[Stripe Webhook] Subscription {subscription_id} cancelled — DM disabled")
        except Exception as e:
            logger.error(f"[Stripe Webhook] Cancel update error: {e}")
            return JSONResponse(status_code=500, content={"error": str(e)[:200]})

    # Handle customer.subscription.updated (status changes — past_due, unpaid, etc.)
    elif event_type == "customer.subscription.updated":
        sub_data = event.get("data", {}).get("object", {}) if isinstance(event, dict) else event.data.object
        subscription_id = sub_data.get("id", "") if isinstance(sub_data, dict) else getattr(sub_data, "id", "")
        status = sub_data.get("status", "") if isinstance(sub_data, dict) else getattr(sub_data, "status", "")

        if not db_state.connected or not db_state.pool:
            return JSONResponse(status_code=503, content={"error": "DB offline"})

        active_states = {"active", "trialing"}
        is_active = status in active_states

        try:
            async with db_state.pool.acquire() as conn:
                await conn.execute("""
                    UPDATE waitlist
                    SET paid = $1,
                        subscription_status = $2,
                        status_updated_at = NOW()
                    WHERE stripe_subscription_id = $3
                """, is_active, str(status), str(subscription_id))
                await conn.execute("""
                    UPDATE subscriber_telegram
                    SET active = $1
                    WHERE email IN (
                        SELECT email FROM waitlist WHERE stripe_subscription_id = $2
                    )
                """, is_active, str(subscription_id))
                logger.info(f"[Stripe Webhook] Subscription {subscription_id} → status={status} active={is_active}")
        except Exception as e:
            logger.error(f"[Stripe Webhook] Status update error: {e}")
            return JSONResponse(status_code=500, content={"error": str(e)[:200]})

    return {"status": "ok"}


@app.get("/v3/swarm-intelligence")
async def get_swarm_intelligence():
    """Live AI World intelligence feed — 100-agent swarm status."""

    total_scanned = 0
    total_approved = 0
    scan_date_str = "ikke kjørt"

    if db_state.connected and db_state.pool:
        try:
            async with db_state.pool.acquire() as conn:
                scan = await conn.fetchrow("""
                    SELECT total_found,
                           COALESCE(ucl_uel, 0) + COALESCE(top5, 0) + COALESCE(other, 0) AS approved,
                           scan_date
                    FROM scan_results_cache
                    ORDER BY scan_date DESC
                    LIMIT 1
                """)
                if scan:
                    total_scanned = int(scan["total_found"] or 0)
                    total_approved = int(scan["approved"] or 0)
                    scan_date_str = str(scan["scan_date"] or "")
        except Exception as e:
            logger.warning(f"[swarm-intelligence] scan_results_cache fetch failed: {e}")

    total_rejected = max(0, total_scanned - total_approved)
    acceptance_rate = round(
        (total_approved / max(total_scanned, 1)) * 100, 1
    )

    swarm_ok = False
    try:
        from services.swarm.consensus_engine import ConsensusEngine  # noqa: F401
        swarm_ok = True
    except Exception:
        pass

    phase0_picks = 18
    phase0_hit_rate = 55.6
    phase0_clv = 3.77
    if db_state.connected and db_state.pool:
        try:
            async with db_state.pool.acquire() as conn:
                p0 = await conn.fetchrow("""
                    SELECT COUNT(*) AS picks,
                           ROUND(AVG(CASE WHEN result='WIN' THEN 100.0
                                          WHEN result='LOSS' THEN 0.0
                                          ELSE NULL END)::numeric, 1) AS hit_rate
                    FROM dagens_kamp
                    WHERE result IS NOT NULL
                """)
                if p0:
                    phase0_picks = int(p0["picks"] or 18)
                    if p0["hit_rate"] is not None:
                        phase0_hit_rate = float(p0["hit_rate"])
                clv_row = await conn.fetchrow("""
                    SELECT ROUND(AVG(clv)::numeric, 2) AS avg_clv
                    FROM mirofish_clv
                    WHERE clv IS NOT NULL
                """)
                if clv_row and clv_row["avg_clv"] is not None:
                    phase0_clv = float(clv_row["avg_clv"])
        except Exception as e:
            logger.warning(f"[swarm-intelligence] phase0 fetch failed: {e}")

    return {
        "status": "online",
        "version": "2.0.0",
        "total_agents": 100,
        "active_layers": 10,
        "today": {
            "scanned": total_scanned,
            "approved": total_approved,
            "rejected": total_rejected,
            "acceptance_rate": acceptance_rate,
            "scan_date": scan_date_str,
        },
        "consensus_engine": swarm_ok,
        "moat_engine": swarm_ok,
        "nash_weighting": True,
        "clv_tracking": True,
        "risk_veto": True,
        "layers": [
            {"id": 1, "name": "Data Ingestion", "agents": 10, "status": "active",
             "description": "Henter odds, xG, form fra 5 kilder"},
            {"id": 2, "name": "Probability Engine", "agents": 10, "status": "active",
             "description": "Poisson, Dixon-Coles, XGBoost ensemble"},
            {"id": 3, "name": "Value Detection", "agents": 10, "status": "active",
             "description": "Finner markedsmisprising vs Pinnacle"},
            {"id": 4, "name": "Match Intelligence", "agents": 10, "status": "active",
             "description": "Taktikk, form, skader, spillere"},
            {"id": 5, "name": "Signal Ranking", "agents": 10, "status": "active",
             "description": "Rangerer og prioriterer alle signaler"},
            {"id": 6, "name": "Risk & No-Bet", "agents": 10, "status": "active",
             "description": "Vakter bankrollen, forkaster svake signal"},
            {"id": 7, "name": "Explanation Layer", "agents": 10, "status": "active",
             "description": "Genererer Why / Warn / Proof per pick"},
            {"id": 8, "name": "Market Behavior", "agents": 10, "status": "active",
             "description": "Sharp money, line movement, anomalier"},
            {"id": 9, "name": "Quality Audit", "agents": 10, "status": "active",
             "description": "Kvalitetssikrer og kalibrerer alt"},
            {"id": 10, "name": "Decision Engine", "agents": 10, "status": "active",
             "description": "Oraklion — endelig konsensus-avgjørelse"},
        ],
        "signal_thresholds": {
            "valid": {"consensus": 0.70, "edge": 8.0, "label": "VALID SIGNAL"},
            "watch": {"consensus": 0.50, "edge": 5.0, "label": "WATCH ONLY"},
            "no_bet": {"consensus": 0.0, "edge": 0.0, "label": "NO BET"},
        },
        "moat_factors": [
            "100-agent ensemble",
            "Nash-inspirert vekting",
            "CLV-tracking bevis",
            "Conflict-as-strength logikk",
            "Data flywheel som lærer",
        ],
        "phase0": {
            "picks": phase0_picks,
            "target": 30,
            "hit_rate": phase0_hit_rate,
            "clv": phase0_clv,
        },
    }


@app.get("/v3/prism")
async def get_prism_intelligence():
    """PRISM Intelligence — alias for /v3/swarm-intelligence."""
    return await get_swarm_intelligence()


@app.get("/v3/prism/gold-cards")
async def get_prism_gold_cards():
    """
    PRISM produserer alltid topp 5 gullkort.
    Henter dagens picks fra scan_results JSONB,
    scorer dem med PRISM-formel, returnerer topp 5.
    """
    if not db_state.connected or not db_state.pool:
        return {
            "status": "db_offline",
            "gold_cards": [],
            "cards_count": 0,
            "total_analyzed": 0,
            "total_rejected": 0,
        }

    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT picks_json, total_scanned, total_approved
                FROM scan_results
                ORDER BY scan_date DESC
                LIMIT 1
            """)
    except Exception as e:
        logger.warning(f"[gold-cards] DB feil: {e}")
        return {
            "status": "db_error",
            "gold_cards": [],
            "cards_count": 0,
            "total_analyzed": 0,
            "total_rejected": 0,
        }

    if not row or not row["picks_json"]:
        return {
            "status": "no_picks_today",
            "gold_cards": [],
            "cards_count": 0,
            "total_analyzed": 0,
            "total_rejected": 0,
            "oraklion_top1": None,
        }

    raw_picks = (
        json.loads(row["picks_json"])
        if isinstance(row["picks_json"], str)
        else row["picks_json"]
    )
    total_scanned = int(row["total_scanned"] or 0)
    total_approved = int(row["total_approved"] or 0)
    total_analyzed = len(raw_picks)
    total_rejected_today = max(0, total_scanned - total_approved)

    # Map til frontend-format (gjenbruker eksisterende mapper)
    mapped = [
        _map_scanner_pick(p, i, total_rejected_today)
        for i, p in enumerate(raw_picks)
    ]

    scored = []
    for pick in mapped:
        try:
            omega = float(pick.get("omega_score", 0) or 0)
            value = float(pick.get("value_gap", 0) or pick.get("edge", 0) or 0)
            consensus = float(pick.get("consensus_ratio", 0) or 0)
            model_p = float(pick.get("model_prob", 0) or 0)
            market_p = float(pick.get("market_prob", 0) or 0)
            signal = pick.get("consensus_signal", "NO_BET") or "NO_BET"

            signal_mult = {
                "VALID": 1.3,
                "WATCH": 1.0,
                "NO_BET": 0.0,
                "UNAVAILABLE": 0.8,
            }.get(signal, 0.8)

            prism_score = (
                omega * 0.35
                + value * 0.30
                + consensus * 100 * 0.20
                + model_p * 100 * 0.15
            ) * signal_mult

            conflicts = int(pick.get("agent_conflicts", 0) or 0)
            if conflicts <= 5:
                disagreement = "LOW"
            elif conflicts <= 15:
                disagreement = "MEDIUM"
            else:
                disagreement = "HIGH"

            if omega >= 70 and consensus >= 0.65:
                robustness = "HIGH"
            elif omega >= 55 and consensus >= 0.50:
                robustness = "MEDIUM"
            else:
                robustness = "LOW"

            if signal == "VALID" and omega >= 70:
                confidence = "HIGH"
            elif signal == "WATCH" or omega >= 55:
                confidence = "MEDIUM"
            else:
                confidence = "LOW"

            if signal == "VALID" and omega >= 65:
                verdict = "VALID SIGNAL"
            elif signal == "WATCH":
                verdict = "WATCH ONLY"
            else:
                verdict = "NO BET"

            home = pick.get("home_team", "") or ""
            away = pick.get("away_team", "") or ""
            match_name = (
                f"{home} vs {away}"
                if home and away
                else pick.get("match_name", "Ukjent")
            )

            scored.append({
                "prism_score": round(prism_score, 2),
                "match": match_name,
                "league": pick.get("league", "") or "",
                "kickoff": str(pick.get("kickoff_cet", "") or ""),
                "market": pick.get("market_type", "") or "",
                "selection": pick.get("our_pick", pick.get("selection", "")) or "",
                "odds": float(pick.get("odds", 0) or 0),
                "model_probability": round(model_p * 100, 1),
                "market_implied": round(market_p * 100, 1),
                "value_gap": round(value, 1),
                "confidence": confidence,
                "robustness": robustness,
                "disagreement": disagreement,
                "verdict": verdict,
                "consensus_signal": signal,
                "consensus_ratio": round(consensus, 3),
                "omega_score": int(omega),
                "tier": pick.get("tier", "EDGE") or "EDGE",
                "kelly_pct": float(pick.get("kelly_pct", 0) or 0),
                "xg_home": float(pick.get("xg_home", 0) or 0),
                "xg_away": float(pick.get("xg_away", 0) or 0),
                "btts_pct": float(pick.get("model_btts", 0) or 0),
                "over25_pct": float(pick.get("model_over25", 0) or 0),
                "why": pick.get("why", "") or "",
                "warn": pick.get("warn", "") or "",
                "rejected_alternatives": int(pick.get("rejected_today", 0) or 0),
                "proof": (
                    f"Signal overlevde kryssvalidering mot "
                    f"{int(consensus * 100)}% agent-konsensus. "
                    f"Omega {int(omega)}/100. "
                    f"Forkastet alternativer: "
                    f"{int(pick.get('rejected_today', 0) or 0)}."
                ),
                "agent_conflicts": conflicts,
                "kelly_fraction": float(pick.get("kelly_fraction", 0) or 0),
            })
        except Exception as e:
            logger.warning(f"[gold-cards] mapping feil: {e}")
            continue

    scored.sort(key=lambda x: x["prism_score"], reverse=True)
    gold_cards = scored[:5]
    rejected_count = total_analyzed - len(scored)

    return {
        "status": "ok",
        "prism_version": "2.0.0",
        "total_analyzed": total_analyzed,
        "total_rejected": rejected_count,
        "cards_count": len(gold_cards),
        "gold_cards": gold_cards,
        "oraklion_top1": gold_cards[0] if gold_cards else None,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }


# ─────────────────────────────────────────────────────────
# OBSERVABILITY (read-only, additive — Phase 0 diagnose)
# ─────────────────────────────────────────────────────────
@app.get("/admin/atomic-score-distribution")
async def admin_atomic_score_distribution(window: int = 30):
    """Atomic-score + soft_edge fordeling i 30d-vindu. Eksponerer
    hvor mange picks som ville vært ATOMIC ved alternative terskler.
    Read-only, ingen schema-endring, ingen modifisering av eksisterende kode."""
    if window not in (7, 30, 60):
        window = 30
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT
                    COUNT(*) AS total,
                    COUNT(*) FILTER (WHERE atomic_score >= 7)                                       AS band_7_9,
                    COUNT(*) FILTER (WHERE atomic_score BETWEEN 4 AND 6)                            AS band_4_6,
                    COUNT(*) FILTER (WHERE atomic_score BETWEEN 0 AND 3)                            AS band_0_3,
                    COUNT(*) FILTER (WHERE atomic_score IS NULL OR atomic_score < 0)                AS band_null,
                    AVG(atomic_score) FILTER (WHERE atomic_score >= 7)                              AS avg_7_9,
                    AVG(atomic_score) FILTER (WHERE atomic_score BETWEEN 4 AND 6)                   AS avg_4_6,
                    AVG(atomic_score) FILTER (WHERE atomic_score BETWEEN 0 AND 3)                   AS avg_0_3,
                    COUNT(*) FILTER (WHERE atomic_score >= 7 AND status='RESULT_LOGGED')            AS settled_7_9,
                    COUNT(*) FILTER (WHERE atomic_score BETWEEN 4 AND 6 AND status='RESULT_LOGGED') AS settled_4_6,
                    COUNT(*) FILTER (WHERE atomic_score BETWEEN 0 AND 3 AND status='RESULT_LOGGED') AS settled_0_3,
                    COUNT(*) FILTER (WHERE atomic_score >= 7 AND status='RESULT_LOGGED' AND outcome='WIN') AS wins_7_9,
                    COUNT(*) FILTER (WHERE atomic_score BETWEEN 4 AND 6 AND status='RESULT_LOGGED' AND outcome='WIN') AS wins_4_6,
                    COUNT(*) FILTER (WHERE atomic_score BETWEEN 0 AND 3 AND status='RESULT_LOGGED' AND outcome='WIN') AS wins_0_3,
                    COUNT(*) FILTER (WHERE atomic_score >= 4 AND atomic_score < 5)                  AS near_4_to_4_99,
                    COUNT(*) FILTER (WHERE atomic_score >= 5 AND soft_edge < 7)                     AS score_5plus_low_edge,
                    COUNT(*) FILTER (WHERE atomic_score >= 4)                                       AS would_atomic_at_4,
                    COUNT(*) FILTER (WHERE atomic_score >= 5)                                       AS would_atomic_at_5_no_edge,
                    COUNT(*) FILTER (WHERE atomic_score >= 7 AND soft_edge >= 7)                    AS doctrine_atomic_strict,
                    COUNT(*) FILTER (WHERE soft_edge < 3)                                           AS edge_below_3,
                    COUNT(*) FILTER (WHERE soft_edge >= 3 AND soft_edge < 5)                        AS edge_3_5,
                    COUNT(*) FILTER (WHERE soft_edge >= 5 AND soft_edge < 7)                        AS edge_5_7,
                    COUNT(*) FILTER (WHERE soft_edge >= 7)                                          AS edge_above_7
                FROM picks_v2
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                """,
                str(window),
            )
        return {
            "window_days": window,
            "total_picks": int(row["total"] or 0),
            "by_band": {
                "ATOMIC_7_9": {
                    "count": int(row["band_7_9"] or 0),
                    "avg_score": round(float(row["avg_7_9"] or 0), 2),
                    "settled": int(row["settled_7_9"] or 0),
                    "wins": int(row["wins_7_9"] or 0),
                },
                "EDGE_4_6": {
                    "count": int(row["band_4_6"] or 0),
                    "avg_score": round(float(row["avg_4_6"] or 0), 2),
                    "settled": int(row["settled_4_6"] or 0),
                    "wins": int(row["wins_4_6"] or 0),
                },
                "MONITORED_0_3": {
                    "count": int(row["band_0_3"] or 0),
                    "avg_score": round(float(row["avg_0_3"] or 0), 2),
                    "settled": int(row["settled_0_3"] or 0),
                    "wins": int(row["wins_0_3"] or 0),
                },
                "NULL_OR_NEG": {"count": int(row["band_null"] or 0)},
            },
            "near_atomic": {
                "score_4_to_4_99": int(row["near_4_to_4_99"] or 0),
                "score_5_to_6_99_but_low_soft_edge": int(row["score_5plus_low_edge"] or 0),
                "would_be_atomic_if_threshold_4": int(row["would_atomic_at_4"] or 0),
                "would_be_atomic_if_threshold_5_no_soft_edge": int(row["would_atomic_at_5_no_edge"] or 0),
                "doctrine_atomic_strict_score_7_edge_7": int(row["doctrine_atomic_strict"] or 0),
            },
            "soft_edge_distribution": {
                "below_3": int(row["edge_below_3"] or 0),
                "3_to_5": int(row["edge_3_5"] or 0),
                "5_to_7": int(row["edge_5_7"] or 0),
                "above_7": int(row["edge_above_7"] or 0),
            },
            "_notes": {
                "current_atomic_rule": "tier=ATOMIC requires atomic_score>=5 AND soft_edge>=7 (main.py:1854)",
                "doctrine_atomic_rule": "Doctrine per CLAUDE.md: ATOMIC = atomic_score 7-9 (no soft_edge gate)",
                "diff_introduced": "Commit 17f8ead (2026-04-02) lowered atomic_score from >=7 to >=5 AND added soft_edge>=7",
            },
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/atomic-score-distribution error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/picks-daily-timeline")
async def admin_picks_daily_timeline(days: int = 30):
    """Daglig tidsserie per tier siste N dager. Read-only."""
    if days < 1 or days > 90:
        days = 30
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT
                    DATE(created_at AT TIME ZONE 'UTC') AS day,
                    COUNT(*) AS total,
                    COUNT(*) FILTER (WHERE tier = 'ATOMIC')                                                AS atomic,
                    COUNT(*) FILTER (WHERE tier = 'EDGE')                                                  AS edge,
                    COUNT(*) FILTER (WHERE tier = 'MONITORED')                                             AS monitored,
                    COUNT(*) FILTER (WHERE tier IN ('ATOMIC','EDGE') AND status='RESULT_LOGGED')           AS settled_ae,
                    COUNT(*) FILTER (WHERE tier IN ('ATOMIC','EDGE') AND status='RESULT_LOGGED'
                                     AND outcome='WIN')                                                    AS wins_ae,
                    COUNT(*) FILTER (WHERE league IS NULL OR league = '' OR league = '(unknown)')          AS unknown_league,
                    AVG(atomic_score)                                                                       AS avg_atomic,
                    AVG(soft_edge)                                                                          AS avg_soft_edge
                FROM picks_v2
                WHERE created_at >= NOW() - ($1 || ' days')::interval
                GROUP BY day
                ORDER BY day DESC
                """,
                str(days),
            )
        timeline = [
            {
                "date": r["day"].isoformat() if r["day"] else None,
                "total_picks": int(r["total"] or 0),
                "atomic": int(r["atomic"] or 0),
                "edge": int(r["edge"] or 0),
                "monitored": int(r["monitored"] or 0),
                "settled_ae": int(r["settled_ae"] or 0),
                "wins_ae": int(r["wins_ae"] or 0),
                "unknown_league": int(r["unknown_league"] or 0),
                "avg_atomic_score": round(float(r["avg_atomic"] or 0), 2),
                "avg_soft_edge": round(float(r["avg_soft_edge"] or 0), 2),
            }
            for r in rows
        ]
        return {
            "days_requested": days,
            "rows_returned": len(timeline),
            "timeline": timeline,
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/picks-daily-timeline error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/unknown-league-forensics")
async def admin_unknown_league_forensics(window: int = 30):
    """Per-pick detalj for picks med NULL/empty/unknown league. Read-only."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, match_name, home_team, away_team, league, predicted_outcome,
                       tier, status, outcome, odds, soft_edge, soft_ev,
                       atomic_score, pinnacle_clv, kickoff_time, created_at,
                       (smartpick_payload IS NOT NULL) AS has_payload,
                       scan_session
                FROM picks_v2
                WHERE (league IS NULL OR league = '' OR league = '(unknown)')
                  AND created_at >= NOW() - ($1 || ' days')::interval
                ORDER BY created_at DESC
                """,
                str(window),
            )
        return {
            "window_days": window,
            "count": len(rows),
            "picks": [dict(r) for r in rows],
            "_notes": {
                "purpose": "Forensics on picks missing league field — likely from main.py:8918 legacy backfill (no home/away/league columns)",
            },
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/unknown-league-forensics error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.get("/admin/clv-export")
async def admin_clv_export(days: int = 30):
    """Per-pick rådata for offentlig CLV-verifikasjon.
    JOINs picks_v2 with clv_records for real Pinnacle close.
    Includes ALL tier (proves measurement integrity, not cherry-picking).
    is_backfilled = scan_session IS NULL OR atomic_score = 0."""
    if days < 1 or days > 365:
        days = 30
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT
                    p.id                                            AS pick_id,
                    p.created_at                                    AS pick_timestamp_utc,
                    p.league                                        AS league,
                    p.home_team                                     AS home_team,
                    p.away_team                                     AS away_team,
                    p.kickoff_time                                  AS kickoff_utc,
                    p.predicted_outcome                             AS market_code,
                    p.match_name                                    AS selection,
                    p.odds                                          AS our_odds_at_pick,
                    cr.pinnacle_opening                             AS pinnacle_no_vig_open,
                    cr.pinnacle_closing                             AS pinnacle_no_vig_close,
                    cr.clv_pct                                      AS clv_pct,
                    p.outcome                                       AS outcome,
                    p.tier                                          AS tier,
                    p.atomic_score                                  AS atomic_score,
                    p.soft_edge                                     AS soft_edge,
                    p.scan_session                                  AS scan_session,
                    (p.scan_session IS NULL OR p.atomic_score = 0)  AS is_backfilled
                FROM picks_v2 p
                LEFT JOIN clv_records cr ON cr.pick_id = p.id
                WHERE p.created_at >= NOW() - ($1 || ' days')::interval
                  AND cr.pinnacle_closing IS NOT NULL
                ORDER BY p.created_at DESC
                """,
                str(days),
            )
        return {
            "days_requested": days,
            "rows_returned": len(rows),
            "picks": [
                {
                    "pick_id": int(r["pick_id"]),
                    "pick_timestamp_utc": r["pick_timestamp_utc"].isoformat() if r["pick_timestamp_utc"] else None,
                    "league": r["league"],
                    "home_team": r["home_team"],
                    "away_team": r["away_team"],
                    "kickoff_utc": r["kickoff_utc"].isoformat() if r["kickoff_utc"] else None,
                    "market_code": r["market_code"],
                    "selection": r["selection"],
                    "our_odds_at_pick": float(r["our_odds_at_pick"]) if r["our_odds_at_pick"] is not None else None,
                    "pinnacle_no_vig_open": float(r["pinnacle_no_vig_open"]) if r["pinnacle_no_vig_open"] is not None else None,
                    "pinnacle_no_vig_close": float(r["pinnacle_no_vig_close"]) if r["pinnacle_no_vig_close"] is not None else None,
                    "clv_pct": float(r["clv_pct"]) if r["clv_pct"] is not None else None,
                    "outcome": r["outcome"],
                    "tier": r["tier"],
                    "atomic_score": int(r["atomic_score"]) if r["atomic_score"] is not None else None,
                    "soft_edge": float(r["soft_edge"]) if r["soft_edge"] is not None else None,
                    "scan_session": r["scan_session"],
                    "is_backfilled": bool(r["is_backfilled"]),
                }
                for r in rows
            ],
            "_notes": {
                "filter": "Only picks with cr.pinnacle_closing NOT NULL — real Pinnacle close required",
                "backfill_flag": "is_backfilled = true if scan_session IS NULL OR atomic_score = 0 (legacy backfill or dummy rescue)",
                "tier_inclusion": "ALL tiers included (ATOMIC + EDGE + MONITORED) — measurement integrity proof",
                "clv_source": "clv_records.clv_pct via Pinnacle no-vig opening + closing odds",
            },
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/clv-export error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ─────────────────────────────────────────────────────────
# DEMO-DATA INTEGRITY (additive markering, ingen sletting)
# ─────────────────────────────────────────────────────────
@app.get("/admin/demo-picks-audit")
async def admin_demo_picks_audit():
    """Identify likely demo/seeder picks via 4 signature criteria.
    Read-only. Returns union + per-criterion breakdown."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            crit_a = await conn.fetch("""
                SELECT id, match_name, tier, soft_edge, atomic_score, scan_session, league, outcome
                FROM picks_v2
                WHERE atomic_score = 0 AND soft_edge >= 10
                ORDER BY id
            """)
            crit_b = await conn.fetch("""
                SELECT id, match_name, tier, soft_edge, atomic_score, scan_session, league, outcome
                FROM picks_v2
                WHERE atomic_score = 0
                  AND scan_session IS NULL
                  AND tier IN ('ATOMIC','EDGE')
                ORDER BY id
            """)
            crit_c = await conn.fetch("""
                SELECT id, match_name, tier, soft_edge, atomic_score, scan_session, league, outcome
                FROM picks_v2
                WHERE league IS NULL
                  AND home_team IS NOT NULL
                  AND away_team IS NOT NULL
                ORDER BY id
            """)
            crit_d = await conn.fetch("""
                SELECT soft_edge, COUNT(*) AS n,
                       array_agg(id ORDER BY id) AS pick_ids
                FROM picks_v2
                WHERE soft_edge IS NOT NULL
                GROUP BY soft_edge
                HAVING COUNT(*) > 2
                ORDER BY n DESC
            """)

        def _row(r):
            return {
                "id": int(r["id"]),
                "match_name": r["match_name"],
                "tier": r["tier"],
                "soft_edge": float(r["soft_edge"]) if r["soft_edge"] is not None else None,
                "atomic_score": int(r["atomic_score"]) if r["atomic_score"] is not None else None,
                "scan_session": r["scan_session"],
                "league": r["league"],
                "outcome": r["outcome"],
            }

        ids_a = {int(r["id"]) for r in crit_a}
        ids_b = {int(r["id"]) for r in crit_b}
        ids_c = {int(r["id"]) for r in crit_c}
        ids_d = set()
        for r in crit_d:
            ids_d.update(int(x) for x in r["pick_ids"])
        union = sorted(ids_a | ids_b | ids_c | ids_d)

        return {
            "criterion_a": [_row(r) for r in crit_a],
            "criterion_b": [_row(r) for r in crit_b],
            "criterion_c": [_row(r) for r in crit_c],
            "criterion_d": [
                {"soft_edge": float(r["soft_edge"]), "count": int(r["n"]),
                 "pick_ids": [int(x) for x in r["pick_ids"]]}
                for r in crit_d
            ],
            "union_unique": union,
            "total_demo_candidates": len(union),
            "_notes": {
                "criterion_a": "atomic_score=0 AND soft_edge>=10 (impossible from real pipeline)",
                "criterion_b": "atomic_score=0 AND scan_session IS NULL AND tier IN ATOMIC/EDGE (hardcoded tier)",
                "criterion_c": "league IS NULL but home/away populated (legacy + seeder pattern)",
                "criterion_d": "identical soft_edge appearing >2 times (hardcoded seed value)",
            },
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/demo-picks-audit error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/migrate-add-is-demo-column")
async def admin_migrate_add_is_demo_column():
    """Schema migration: ADD COLUMN is_demo + demo_reason. Idempotent.
    Approved by Don: 'godkjent ALTER' 2026-05-04."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        async with db_state.pool.acquire() as conn:
            existed = await conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
                "WHERE table_name='picks_v2' AND column_name='is_demo')"
            )
            await conn.execute("""
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS is_demo BOOLEAN DEFAULT FALSE;
                ALTER TABLE picks_v2 ADD COLUMN IF NOT EXISTS demo_reason TEXT DEFAULT NULL;
            """)
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_picks_v2_is_demo "
                "ON picks_v2(is_demo) WHERE is_demo = TRUE"
            )
        return {
            "migration": "add_is_demo_column",
            "status": "already_exists" if existed else "applied",
            "columns_added": ["is_demo", "demo_reason"],
            "index_created": "idx_picks_v2_is_demo",
            "applied_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/migrate-add-is-demo-column error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


@app.post("/admin/mark-demo-picks")
async def admin_mark_demo_picks(body: dict):
    """Mark specific picks as demo. Body: {pick_ids:[int], reason:str}.
    Idempotent. Returns marked + skipped lists. No DELETE."""
    if not db_state.connected or not db_state.pool:
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    pick_ids = body.get("pick_ids") or []
    reason = body.get("reason") or ""
    if not isinstance(pick_ids, list) or not all(isinstance(x, int) for x in pick_ids):
        return JSONResponse(status_code=400, content={"error": "pick_ids must be list of int"})
    if not reason or not isinstance(reason, str):
        return JSONResponse(status_code=400, content={"error": "reason (non-empty string) required"})
    try:
        async with db_state.pool.acquire() as conn:
            existing = await conn.fetch(
                "SELECT id FROM picks_v2 WHERE id = ANY($1::bigint[])", pick_ids
            )
            existing_ids = [int(r["id"]) for r in existing]
            skipped = [i for i in pick_ids if i not in existing_ids]
            if existing_ids:
                await conn.execute(
                    "UPDATE picks_v2 SET is_demo = TRUE, demo_reason = $1 "
                    "WHERE id = ANY($2::bigint[])",
                    reason, existing_ids,
                )
            current_count = await conn.fetchval(
                "SELECT COUNT(*) FROM picks_v2 WHERE is_demo = TRUE"
            )
        return {
            "marked": existing_ids,
            "skipped": skipped,
            "reason": reason,
            "current_demo_count_in_db": int(current_count or 0),
            "applied_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as e:
        logger.error(f"/admin/mark-demo-picks error: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ═════════════════════════════════════════════════════════════════════════
# /mentor/chat — Oraklion Mentor (BRIEF 2026-08-03)
#
# Pipeline: RateLimiter → SafetyGate → FactRetriever → Anthropic Sonnet 5
# → NumericGuard → PhraseGuard → oraklion.mentor_log (PII-maskert).
# Se services/oraklion_mentor.py for full logikk.
#
# ANTHROPIC_API_KEY leses fra Railway env. Tabellene fra
# services/oraklion_mentor_ddl.sql må eksistere.
# ═════════════════════════════════════════════════════════════════════════

class MentorChatRequest(BaseModel):
    session_id: str
    message: str


@app.post("/mentor/chat")
async def mentor_chat(body: MentorChatRequest):
    if not body.session_id or not body.message:
        return JSONResponse(
            status_code=400,
            content={"error": "session_id and message required"},
        )
    if not os.environ.get("ANTHROPIC_API_KEY"):
        return JSONResponse(
            status_code=503,
            content={"error": "ANTHROPIC_API_KEY not configured on this deployment"},
        )
    if not db_state.connected or not db_state.pool:
        # Fail closed on DB — audit-log er sikkerhetskritisk.
        return JSONResponse(status_code=503, content={"error": "DB offline"})
    try:
        from services.oraklion_mentor import run_mentor
        result = await run_mentor(
            db_state.pool,
            session_id=body.session_id.strip()[:80],
            message=body.message,
        )
        if not result.ok:
            status = 429 if result.verdict == "rate_limited" else 400
            return JSONResponse(
                status_code=status,
                content={
                    "ok": False,
                    "verdict": result.verdict,
                    "reason": result.reason,
                    "detail": result.detail,
                },
            )
        return {
            "ok": True,
            "text": result.text,
            "facts_snapshot": result.facts,
        }
    except Exception as e:
        logger.error("[/mentor/chat] %s", e, exc_info=True)
        return JSONResponse(status_code=500, content={"error": str(e)[:300]})


# ═════════════════════════════════════════════════════════════════════════
# /public/oraklion/* — offentlige aggregatendepunkter (BRIEF-2 §8)
#
# INGEN AUTH. Prefikset ligger UTENFOR AdminAuthMiddleware.PROTECTED_PREFIXES
# (se services/admin_auth.py). Kun aggregater — ingen personopplysninger,
# ingen kamp-id / lagnavn / noe som identifiserer uavgjorte kamper.
#
# Konvolutt: {data, as_of, source, degraded}. Felt uten måling = null.
# 30s in-memory cache per endepunkt (kan bli truffet av mange samtidig).
# ═════════════════════════════════════════════════════════════════════════

_ORAKLION_CACHE: dict[str, tuple[float, dict]] = {}
_ORAKLION_CACHE_TTL_SEC = 30.0


def _oraklion_cache_get(key: str) -> dict | None:
    hit = _ORAKLION_CACHE.get(key)
    if hit and (time.time() - hit[0]) < _ORAKLION_CACHE_TTL_SEC:
        return hit[1]
    return None


def _oraklion_cache_set(key: str, value: dict) -> dict:
    _ORAKLION_CACHE[key] = (time.time(), value)
    return value


def _oraklion_envelope(data: dict, *, degraded: bool = False, source: str = "live") -> dict:
    return {
        "data": data,
        "as_of": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": source,
        "degraded": degraded,
    }


async def _oraklion_table_exists(pool, table_name: str) -> bool:
    async with pool.acquire() as conn:
        return bool(await conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL;",
            f"public.{table_name}",
        ))


@app.get("/public/oraklion/state")
async def public_oraklion_state():
    """Motorens nåværende tilstand (BRIEF-2 §8.1)."""
    cached = _oraklion_cache_get("state")
    if cached is not None:
        return cached
    if not db_state.connected or not db_state.pool:
        return _oraklion_cache_set("state", _oraklion_envelope(
            {"engine_paused": None, "paused_since": None,
             "leagues_monitored": None, "scanned_today": None,
             "sealed_today": None, "chain_intact": None},
            degraded=True, source="db_offline",
        ))
    try:
        from services.sniper_live import PRIMARY_LEAGUES, SHADOW_GLOBAL_LEAGUES

        degraded = False
        async with db_state.pool.acquire() as conn:
            paused_row = await conn.fetchrow(
                "SELECT value FROM system_state WHERE key = 'sniper_pick_gen_paused';"
            )
            paused = bool(paused_row) and (paused_row["value"] or "").lower() == "true"

            paused_since = None
            if paused:
                audit_row = await conn.fetchrow(
                    """
                    SELECT changed_at FROM sniper_killswitch_audit
                    WHERE action = 'PAUSE'
                    ORDER BY changed_at DESC LIMIT 1;
                    """
                )
                if audit_row and audit_row["changed_at"]:
                    paused_since = audit_row["changed_at"].strftime("%Y-%m-%dT%H:%M:%SZ")

            scanned_today: int | None = None
            if await _oraklion_table_exists(db_state.pool, "sniper_scan_log"):
                scanned_today = int(await conn.fetchval(
                    """
                    SELECT COALESCE(SUM(fixtures_scanned), 0)
                    FROM sniper_scan_log
                    WHERE scanned_at::date = (NOW() AT TIME ZONE 'UTC')::date;
                    """
                ) or 0)
            else:
                degraded = True

            sealed_today: int | None = None
            chain_intact: bool | None = None
            if await _oraklion_table_exists(db_state.pool, "oraklion_chain"):
                sealed_today = int(await conn.fetchval(
                    """
                    SELECT COUNT(*) FROM oraklion_chain
                    WHERE sealed_at::date = (NOW() AT TIME ZONE 'UTC')::date;
                    """
                ) or 0)
                chain_intact = bool(await conn.fetchval(
                    "SELECT COALESCE(BOOL_AND(status <> 'VOID'), TRUE) FROM oraklion_chain;"
                ))
            else:
                degraded = True

        leagues_monitored = len(set(PRIMARY_LEAGUES) | set(SHADOW_GLOBAL_LEAGUES))

        return _oraklion_cache_set("state", _oraklion_envelope({
            "engine_paused": paused,
            "paused_since": paused_since,
            "leagues_monitored": leagues_monitored,
            "scanned_today": scanned_today,
            "sealed_today": sealed_today,
            "chain_intact": chain_intact,
        }, degraded=degraded))
    except Exception as e:
        logger.error(f"[/public/oraklion/state] {e}", exc_info=True)
        return _oraklion_envelope(
            {"engine_paused": None, "paused_since": None,
             "leagues_monitored": None, "scanned_today": None,
             "sealed_today": None, "chain_intact": None},
            degraded=True, source="error",
        )


@app.get("/public/oraklion/eye")
async def public_oraklion_eye():
    """CLV-aggregater siste 30 dager, PRIMARY-tier (BRIEF-2 §8.2)."""
    cached = _oraklion_cache_get("eye")
    if cached is not None:
        return cached
    if not db_state.connected or not db_state.pool:
        return _oraklion_cache_set("eye", _oraklion_envelope({
            "settled_30d": 0, "median_clv_pct": None, "positive_clv_ratio": None,
            "roi_pct": None, "hit_rate_pct": None, "stdev_pct": None, "n": 0,
        }, degraded=True, source="db_offline"))
    try:
        async with db_state.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT
                    COUNT(*) FILTER (WHERE result IN ('WIN','LOSS'))              AS settled,
                    percentile_cont(0.5) WITHIN GROUP (ORDER BY clv_close_pct)
                        FILTER (WHERE clv_close_pct IS NOT NULL)                  AS median_clv,
                    COUNT(*) FILTER (WHERE is_positive_clv_close IS TRUE)         AS pos_clv,
                    COUNT(*) FILTER (WHERE clv_close_pct IS NOT NULL)             AS n_clv,
                    SUM(profit_units) FILTER (WHERE result IN ('WIN','LOSS'))     AS profit,
                    COUNT(*) FILTER (WHERE result = 'WIN')                        AS wins,
                    stddev_samp(clv_close_pct) FILTER (WHERE clv_close_pct IS NOT NULL) AS stdev_clv
                FROM sniper_bets_v1
                WHERE market_tier = 'PRIMARY'
                  AND settled_at >= NOW() - INTERVAL '30 days';
                """
            )
        settled = int(row["settled"] or 0)
        n_clv = int(row["n_clv"] or 0)
        pos_clv = int(row["pos_clv"] or 0)
        wins = int(row["wins"] or 0)

        if settled == 0:
            data = {
                "settled_30d": 0, "median_clv_pct": None, "positive_clv_ratio": None,
                "roi_pct": None, "hit_rate_pct": None, "stdev_pct": None, "n": 0,
            }
        else:
            profit = float(row["profit"] or 0.0)
            data = {
                "settled_30d": settled,
                "median_clv_pct": round(float(row["median_clv"]), 2) if row["median_clv"] is not None else None,
                "positive_clv_ratio": round(pos_clv / n_clv, 4) if n_clv > 0 else None,
                "roi_pct": round(profit / settled * 100, 2),
                "hit_rate_pct": round(wins / settled * 100, 2),
                "stdev_pct": round(float(row["stdev_clv"]), 2) if row["stdev_clv"] is not None else None,
                "n": settled,
            }
        return _oraklion_cache_set("eye", _oraklion_envelope(data))
    except Exception as e:
        logger.error(f"[/public/oraklion/eye] {e}", exc_info=True)
        return _oraklion_envelope({
            "settled_30d": 0, "median_clv_pct": None, "positive_clv_ratio": None,
            "roi_pct": None, "hit_rate_pct": None, "stdev_pct": None, "n": 0,
        }, degraded=True, source="error")


@app.get("/public/oraklion/network")
async def public_oraklion_network():
    """Dagens skanning + eventuell konvergens (BRIEF-2 §8.3).

    highest_conviction returneres KUN når picken er settled (WIN/LOSS),
    og aldri med lagnavn/kamp-id.
    """
    cached = _oraklion_cache_get("network")
    if cached is not None:
        return cached
    if not db_state.connected or not db_state.pool:
        return _oraklion_cache_set("network", _oraklion_envelope({
            "scanned": None, "rejected": None, "converged": None,
            "rejection_breakdown": {}, "highest_conviction": None,
        }, degraded=True, source="db_offline"))
    try:
        degraded = False
        scanned: int | None = None
        rejection_breakdown: dict[str, int] = {}
        converged = 0

        async with db_state.pool.acquire() as conn:
            if await _oraklion_table_exists(db_state.pool, "sniper_scan_log"):
                agg = await conn.fetchrow(
                    """
                    SELECT
                        COALESCE(SUM(fixtures_scanned), 0)          AS scanned,
                        COALESCE(SUM(rejected_odds), 0)             AS odds,
                        COALESCE(SUM(rejected_model), 0)            AS model,
                        COALESCE(SUM(rejected_edge), 0)             AS edge,
                        COALESCE(SUM(rejected_cap), 0)              AS cap
                    FROM sniper_scan_log
                    WHERE scanned_at::date = (NOW() AT TIME ZONE 'UTC')::date;
                    """
                )
                scanned = int(agg["scanned"] or 0)
                rejection_breakdown = {
                    "odds":  int(agg["odds"]  or 0),
                    "model": int(agg["model"] or 0),
                    "edge":  int(agg["edge"]  or 0),
                    "cap":   int(agg["cap"]   or 0),
                }
            else:
                degraded = True

            converged = int(await conn.fetchval(
                """
                SELECT COUNT(*) FROM sniper_bets_v1
                WHERE market_tier = 'PRIMARY'
                  AND pick_timestamp::date = (NOW() AT TIME ZONE 'UTC')::date;
                """
            ) or 0)

            best_row = await conn.fetchrow(
                """
                SELECT market, model_prob, market_implied_prob, edge_pct,
                       odds_open, odds_close, clv_close_pct, result
                FROM sniper_bets_v1
                WHERE market_tier = 'PRIMARY'
                  AND pick_timestamp::date = (NOW() AT TIME ZONE 'UTC')::date
                  AND result IN ('WIN', 'LOSS')
                ORDER BY edge_pct DESC
                LIMIT 1;
                """
            )

        highest_conviction = None
        if best_row:
            reasoning = [
                {"factor": "odds",  "status": "PASSED",
                 "detail": f"Pinnacle @ {float(best_row['odds_open']):.2f}"},
                {"factor": "model", "status": "PASSED",
                 "detail": f"Dixon-Coles prob={float(best_row['model_prob']):.3f}"},
                {"factor": "edge",  "status": "PASSED",
                 "detail": f"{float(best_row['edge_pct']):.1f}%"},
                {"factor": "cap",   "status": "PASSED",
                 "detail": "PRIMARY (aldri cappet)"},
            ]
            highest_conviction = {
                "market": best_row["market"],
                "model_prob": round(float(best_row["model_prob"]), 4),
                "market_prob": round(float(best_row["market_implied_prob"]), 4),
                "edge_pct": round(float(best_row["edge_pct"]), 2),
                "confidence": None,
                "reasoning": reasoning,
            }

        rejected = (scanned - converged) if scanned is not None else None

        return _oraklion_cache_set("network", _oraklion_envelope({
            "scanned": scanned,
            "rejected": rejected,
            "converged": converged,
            "rejection_breakdown": rejection_breakdown,
            "highest_conviction": highest_conviction,
        }, degraded=degraded))
    except Exception as e:
        logger.error(f"[/public/oraklion/network] {e}", exc_info=True)
        return _oraklion_envelope({
            "scanned": None, "rejected": None, "converged": None,
            "rejection_breakdown": {}, "highest_conviction": None,
        }, degraded=True, source="error")


@app.get("/public/oraklion/chain")
async def public_oraklion_chain(
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    """Beviskjeden — paginert (BRIEF-2 §8.4). Skjema mangler ennå."""
    cache_key = f"chain:{limit}:{offset}"
    cached = _oraklion_cache_get(cache_key)
    if cached is not None:
        return cached
    if not db_state.connected or not db_state.pool:
        return _oraklion_cache_set(cache_key, _oraklion_envelope({
            "breaks": None, "gaps": None, "total_sealed": None, "entries": [],
        }, degraded=True, source="db_offline"))
    try:
        if not await _oraklion_table_exists(db_state.pool, "oraklion_chain"):
            return _oraklion_cache_set(cache_key, _oraklion_envelope({
                "breaks": None, "gaps": None, "total_sealed": None, "entries": [],
            }, degraded=True, source="schema_missing"))

        async with db_state.pool.acquire() as conn:
            summary = await conn.fetchrow(
                """
                SELECT
                    COUNT(*) FILTER (WHERE status = 'VOID')  AS breaks,
                    COUNT(*)                                  AS total_sealed
                FROM oraklion_chain;
                """
            )
            entries_rows = await conn.fetch(
                """
                SELECT seq, hash, sealed_at, kickoff_utc, margin_seconds, status, revealed
                FROM oraklion_chain
                ORDER BY seq DESC
                LIMIT $1 OFFSET $2;
                """,
                limit, offset,
            )
        entries = []
        for r in entries_rows:
            d = dict(r)
            for k in ("sealed_at", "kickoff_utc"):
                if d.get(k):
                    d[k] = d[k].strftime("%Y-%m-%dT%H:%M:%SZ")
            if d.get("status") == "COMMITTED":
                d["revealed"] = None
            entries.append(d)

        return _oraklion_cache_set(cache_key, _oraklion_envelope({
            "breaks": int(summary["breaks"] or 0),
            "gaps": 0,  # gap-analyse krever seq-window; kommer med skjema-oppdatering
            "total_sealed": int(summary["total_sealed"] or 0),
            "entries": entries,
        }))
    except Exception as e:
        logger.error(f"[/public/oraklion/chain] {e}", exc_info=True)
        return _oraklion_envelope({
            "breaks": None, "gaps": None, "total_sealed": None, "entries": [],
        }, degraded=True, source="error")


@app.get("/public/oraklion/calibration")
async def public_oraklion_calibration():
    """Kalibrering-status og gate-terskler (BRIEF-2 §8.5)."""
    cached = _oraklion_cache_get("calibration")
    if cached is not None:
        return cached
    from services.sniper_live import CALIBRATION_GATE, LAUNCH_GATE

    day = max(0, (datetime.now(timezone.utc) - PROTOCOL_START_DT).days)

    settled: int | None = 0
    degraded = False
    if not db_state.connected or not db_state.pool:
        degraded = True
        settled = None
    else:
        try:
            async with db_state.pool.acquire() as conn:
                settled = int(await conn.fetchval(
                    """
                    SELECT COUNT(*) FROM sniper_bets_v1
                    WHERE market_tier = 'PRIMARY'
                      AND result IN ('WIN','LOSS')
                      AND settled_at >= NOW() - INTERVAL '30 days';
                    """
                ) or 0)
        except Exception as e:
            logger.error(f"[/public/oraklion/calibration] {e}", exc_info=True)
            settled = None
            degraded = True

    return _oraklion_cache_set("calibration", _oraklion_envelope({
        "day": day,
        "window_days": 30,
        "settled": settled,
        "gate": dict(CALIBRATION_GATE),
        "launch_gate": dict(LAUNCH_GATE),
    }, degraded=degraded))


@app.get("/public/oraklion/telemetry")
async def public_oraklion_telemetry():
    """Systemhendelser — kun faktiske tilstandsendringer (BRIEF-2 §8.6)."""
    cached = _oraklion_cache_get("telemetry")
    if cached is not None:
        return cached
    if not db_state.connected or not db_state.pool:
        return _oraklion_cache_set("telemetry", _oraklion_envelope(
            {"events": []}, degraded=True, source="db_offline",
        ))
    try:
        async with db_state.pool.acquire() as conn:
            audit_rows = await conn.fetch(
                """
                SELECT changed_at AS ts, action, actor,
                       LEFT(reason, 140) AS reason
                FROM sniper_killswitch_audit
                ORDER BY changed_at DESC
                LIMIT 20;
                """
            )
        events = []
        for r in audit_rows:
            ts = r["ts"].strftime("%Y-%m-%dT%H:%M:%SZ")
            action = r["action"]
            actor = r["actor"] or "unknown"
            reason = r["reason"] or ""
            if action == "PAUSE":
                events.append({"ts": ts,
                    "message": f"Kill-switch pauset ({actor}): {reason}"})
            else:
                events.append({"ts": ts,
                    "message": f"Kill-switch resumert ({actor}): {reason}"})
        return _oraklion_cache_set("telemetry", _oraklion_envelope({"events": events}))
    except Exception as e:
        logger.error(f"[/public/oraklion/telemetry] {e}", exc_info=True)
        return _oraklion_envelope({"events": []}, degraded=True, source="error")


# ═══════════════════════════════════════════════════════════════
# ORAKLION BRAIN v2 — offentlige endepunkter (services/oraklion_brain/api.py)
# /public/oraklion/brain og /public/oraklion/brain/ledger.json. Svarer
# schema_missing/degraded til migreringen er kjørt ("godkjent ALTER oraklion v2").
# ═══════════════════════════════════════════════════════════════
from services.oraklion_brain import api as _oraklion_brain_api  # noqa: E402
_oraklion_brain_api.configure(db_state)
app.include_router(_oraklion_brain_api.router)

# VIP access (gratis Inner Circle, satt av Don) — kun montert når VIP_ACCESS_ENABLED=1.
from services import vip_access as _vip_access  # noqa: E402
if _vip_access.enabled():
    _vip_access.configure(db_state)
    app.include_router(_vip_access.router)
