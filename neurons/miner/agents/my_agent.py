"""
Numinous miner — my_agent (refactored from grit_agent2).

- Configuration is centralized in ``AgentConfig`` (plain class; avoids dataclass + dynamic import bugs).
- Entry flow is coordinated by ``ForecastOrchestrator.handle``.
- Tweaks vs grit: PM-model blend after exact enrich (full mode), median blend for
  fast RELATED markets, slightly looser Gamma match in fast mode, stronger polarize.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import re
import statistics
import time
from collections import defaultdict
from datetime import date, datetime
from typing import Any, Callable, Final, Optional
from uuid import uuid4

import httpx


class AgentConfig:
    """Runtime config from environment. Plain ``__slots__`` class — not ``@dataclass``.

    The validator loads agents in a context where ``sys.modules[__name__]`` may be
    missing; Python 3.11's ``dataclass`` then crashes in ``_is_type``. This avoids that.
    """

    __slots__ = ("proxy_base", "execution_id", "speed_fast", "gamma_timeout_sec", "gamma_max_attempts")

    def __init__(
        self,
        proxy_base: str,
        execution_id: str,
        speed_fast: bool,
        gamma_timeout_sec: float,
        gamma_max_attempts: int,
    ) -> None:
        self.proxy_base = proxy_base
        self.execution_id = execution_id
        self.speed_fast = speed_fast
        self.gamma_timeout_sec = gamma_timeout_sec
        self.gamma_max_attempts = gamma_max_attempts

    @classmethod
    def from_env(cls) -> AgentConfig:
        proxy = os.getenv("SANDBOX_PROXY_URL", "http://sandbox_proxy").rstrip("/")
        run = os.getenv("RUN_ID") or str(uuid4())
        fast = (os.getenv("NUMINOUS_AGENT_SPEED") or "fast").strip().lower() != "full"
        return cls(
            proxy_base=proxy,
            execution_id=run,
            speed_fast=fast,
            gamma_timeout_sec=0.55 if fast else 30.0,
            gamma_max_attempts=1 if fast else 3,
        )


CFG: Final[AgentConfig] = AgentConfig.from_env()

# Legacy names — keep rest of file stable
NUMINOUS_PROXY = CFG.proxy_base
EXECUTION_ID = CFG.execution_id
AGENT_SPEED_FAST = CFG.speed_fast
GAMMA_CRAWL_TIMEOUT = CFG.gamma_timeout_sec
GAMMA_CRAWL_ATTEMPTS = CFG.gamma_max_attempts

URL_OPENAI = f"{NUMINOUS_PROXY}/api/gateway/openai/responses"
URL_CHUTES = f"{NUMINOUS_PROXY}/api/gateway/chutes/chat/completions"
URL_DESEARCH_SEARCH = f"{NUMINOUS_PROXY}/api/gateway/desearch/search"
URL_DESEARCH_X = f"{NUMINOUS_PROXY}/api/gateway/desearch/x/search"
URL_CRAWL = f"{NUMINOUS_PROXY}/api/gateway/desearch/web/crawl"
URL_INDICIA_MAP = f"{NUMINOUS_PROXY}/api/gateway/numinous-indicia/liveuamap"

GAMMA_HOST = "https://gamma-api.polymarket.com"

OPENAI_STACK = ("gpt-5-mini",)
# Same fallback stack as best_agent3 (strong instruct models, no extra gateway hop)
CHUTES_FALLBACK = (
    "Qwen/Qwen3-235B-A22B-Instruct-2507",
    "openai/gpt-oss-120b",
)
DESEARCH_MODEL = "NOVA"

RETRYABLE_STATUS = frozenset({429, 500, 502, 503})
MAX_ATTEMPTS = 3
BACKOFF_SEC = 1.25
HTTP_TIMEOUT_MAIN = 180.0
# LLM / gateway timeouts (best_agent3 uses one client timeout ~180s; we cap per-call reads)
TO_OPENAI = 88.0
TO_OPENAI_PLAIN = 55.0
TO_CHUTES = 48.0
TO_DESEARCH = 18.0
TO_INDICIA = 14.0
TO_X_SEARCH = 16.0
DEFAULT_PRIOR = 0.35

# Weather: pull mass toward empirical ~0.20 for multi-option temperature batches
WEATHER_SLOPE, WEATHER_INTERCEPT = 0.15, -1.386

# Geo strike templates: calibrated anchors ± city nudge, then leash to LLM
GEO_LEASH_WIDTH = 0.25
IRAN_DIPLO_PRIOR = 0.05
WEATHER_FALLBACK_PRIOR = 0.20

MONTH_INDEX = {
    n: i
    for i, n in enumerate(
        (
            "january",
            "february",
            "march",
            "april",
            "may",
            "june",
            "july",
            "august",
            "september",
            "october",
            "november",
            "december",
        ),
        start=1,
    )
}

NOISE_TOKENS = frozenset(
    "will the be a an in on of by to and or for at is it its from that this with "
    "as are was end between than least more less".split()
)

META_TOPICS_ORDER = frozenset(
    {"sports", "app store", "weather", "earnings", "election", "inflation", "price"}
)

IRAN_TITLE_HINT = re.compile(
    r"retaliate with.*strike|launch.*rocket|launch.*attack|fire rocket|sirens sound|"
    r"missile strike.*on|strike.*in response|drone strike|missile strike|military strike|"
    r"artillery strike|drone attack|air\s?strike|experience.*strike|experience.*attack",
    re.I,
)

GEO_TOPIC_BLOCKLIST = frozenset(
    {
        "geopolitics",
        "politics",
        "iran",
        "middle east",
        "elections",
        "primaries",
        "global elections",
        "world elections",
        "regional spillover",
    }
)

GEO_STRIKE_RULES: list[tuple[re.Pattern, str, float]] = [
    (re.compile(r"more than \d+(?:\s+\S+){0,3}\s+drone", re.I), "n_drones", 0.96),
    (re.compile(r"more than \d+(?:\s+\S+){0,3}\s+strike", re.I), "n_strikes", 0.99),
    (re.compile(r"without any strike|strike-free|strike free|hours without|no strikes", re.I), "quiet", 0.01),
    (re.compile(r"energy grid.*directly hit", re.I), "grid_hit", 0.08),
    (re.compile(r"port.*(?:infrastructure|harbor|shipyard)|(?:harbor|shipyard).*targeted", re.I), "port", 0.01),
    (
        re.compile(
            r"(?:railway|bridge).*(?:infrastructure|targeted|directly hit)|(?:strike|hit).*hospital|"
            r"hospital.*(?:hit|strike|targeted)",
            re.I,
        ),
        "infra_misc",
        0.01,
    ),
    (re.compile(r"(?:energy|power).*(?:infrastructure|targeted)", re.I), "energy", 0.09),
    (re.compile(r"residential", re.I), "residential", 0.05),
    (re.compile(r"drone strike", re.I), "drone_strike", 0.89),
    (re.compile(r"missile strike", re.I), "missile_strike", 0.81),
    (re.compile(r"military strike", re.I), "military_strike", 0.68),
    (re.compile(r"artillery strike", re.I), "artillery_strike", 0.58),
    (re.compile(r"drone attack", re.I), "drone_attack", 0.55),
]

CITY_BIAS = {
    "kharkiv": 0.10,
    "odesa": 0.10,
    "dnipro": 0.08,
    "kramatorsk": 0.05,
    "donetsk": 0.05,
    "kherson": 0.05,
    "sumy": 0.03,
    "poltava": 0.03,
    "kyiv": 0.03,
    "zaporizhzhia": 0.02,
    "kursk": -0.20,
    "volgograd": -0.18,
    "belgorod": -0.10,
    "lviv": -0.10,
    "bryansk": -0.08,
}

CITY_USES_ANCHOR = frozenset(
    {"military_strike", "drone_strike", "missile_strike", "drone_attack", "artillery_strike"}
)

# X/Twitter corroboration for geo strikes (same qtypes as best_agent2 Cr.xconflict)
GEO_X_OK = frozenset(
    {"drone_strike", "drone_attack", "missile_strike", "artillery_strike", "military_strike"}
)

# Topic spheres → extra desearch query hints (best_agent2 Cv.SPHERES / HINTS)
SPHERE_KEYWORDS: tuple[tuple[str, frozenset[str]], ...] = (
    ("athletics", frozenset({"MATCH", "GAME", "WIN", "VS", "CHAMPIONSHIP", "LEAGUE", "CUP", "PLAYOFF", "GOAL", "SCORE"})),
    ("governance", frozenset({"ELECTION", "VOTE", "POLL", "PRESIDENT", "GOVERNOR", "SENATOR", "MAYOR", "TARIFF", "SANCTION", "WAR", "TREATY"})),
    ("financial", frozenset({"RATE", "FED", "GDP", "INFLATION", "BITCOIN", "CRYPTO", "PRICE", "MARKET", "$", "STOCK"})),
    ("technology", frozenset({"LAUNCH", "RELEASE", "APP", "SOFTWARE", "UPDATE", "SHIP", "ANNOUNCE"})),
    ("showbusiness", frozenset({"MOVIE", "FILM", "OSCAR", "GRAMMY", "EMMY", "ALBUM", "BOX OFFICE", "AWARD"})),
)
SPHERE_HINTS: dict[str, tuple[str, ...]] = {
    "athletics": ("betting odds", "injuries", "recent form", "head-to-head", "standings"),
    "governance": ("Polymarket", "polling", "official statement", "Reuters AP"),
    "financial": ("FedWatch", "central bank", "market expectations", "economic data"),
    "technology": ("official blog", "press release", "SEC filing", "launch date"),
    "showbusiness": ("box office", "reviews", "awards predictions", "release date"),
    "general": ("Polymarket", "recent news", "official source"),
}

# Push confident forecasts toward 0.01 / 0.99 without leaving the legal band
POLARIZE_STRENGTH = 1.62
# Extra logit stretch when the model lands in an indecisive band (sharper outputs)
POLARIZE_MUSH_CAP = 1.4

# When LLM enriches an exact PM row, pull back toward traded price (Brier-friendly)
PM_BLEND_WEIGHT_EXACT: Final[float] = 0.38

# Fast-mode Gamma title↔market match (looser than 0.999 → more PM hits)
JACCARD_FAST_MATCH: Final[float] = 0.97
JACCARD_FULL_MATCH: Final[float] = 0.999

REGION_BY_CITY = {
    "kharkiv": "ukraine",
    "odesa": "ukraine",
    "dnipro": "ukraine",
    "kramatorsk": "ukraine",
    "donetsk": "ukraine",
    "kherson": "ukraine",
    "sumy": "ukraine",
    "poltava": "ukraine",
    "kyiv": "ukraine",
    "zaporizhzhia": "ukraine",
    "lviv": "ukraine",
    "mykolaiv": "ukraine",
    "kursk": "russia",
    "volgograd": "russia",
    "belgorod": "russia",
    "moscow": "russia",
    "tehran": "iran",
    "tel aviv": "israel",
    "jerusalem": "israel",
}

CRICKET_SUFFIX = {
    "Most Sixes": "-most-sixes",
    "Toss Match Double": "-toss-match-double",
    "Team Top Batter": "-team-top-batter",
    "Most Fours": "-most-fours",
}

RX_BTTS = re.compile(r"^(.+?)\s+vs\.\s+(.+?):\s*Both Teams to Score$")
RX_CRICKET_G = re.compile(r"^(.+?):\s*(.+?)\s+vs\s+(.+?)\s+\(Game\s+.+?\)\s*-\s*(.+)$")
RX_CRICKET_P = re.compile(r"^(.+?):\s*(.+?)\s+vs\s+(.+?)\s*-\s*(.+)$")
RX_APP_RANK = re.compile(
    r"Will (.+?) be (?:the )?#(\d+) (Free|Paid) [Aa]pp in the US (?:iPhone |Apple )?App Store on (\w+ \d+)",
    re.I,
)
RX_SCHED_WORD = re.compile(r"scheduled for (\w+ \d+ \d{4})")
RX_SCHED_ISO = re.compile(r"scheduled for (\d{4}-\d{2}-\d{2})")
RX_WORD = re.compile(r"[a-z0-9]+")
RX_PLACEHOLDER_APP = re.compile(r"^App [A-Z]$")

MKT_KEYS = (
    ("market_id", "id", None),
    ("question", "question", None),
    ("slug", "slug", None),
    ("condition_id", "conditionId", None),
    ("active", "active", None),
    ("closed", "closed", None),
    ("description", "description", ""),
    ("end_date", "endDate", ""),
    ("outcome_prices", "outcomePrices", ""),
    ("one_day_price_change", "oneDayPriceChange", None),
)

# ---------------------------------------------------------------------------
# Prompts (plain text — tuned for calibration, not copy-paste of legacy blobs)
# ---------------------------------------------------------------------------

SYS_GENERAL = """
    You are an expert forecaster for prediction markets. Estimate P(YES) with rigorous research.

    CRITICAL: You MUST complete ALL your research in a SINGLE web_search tool call. You are NOT allowed to make multiple tool calls. Pack all your queries into one search. After receiving results, respond immediately.
    RESEARCH APPROACH - adapt your search strategy to the event type:
    For competitions and matches:
    - Search betting odds and convert to probability (decimal odds D → prob ≈ 1/D minus margin)
    - Check recent form, injuries, head-to-head records, rankings
    - Home advantage matters in team sports (+10-15%)
    For political events and elections:
    - Search Polymarket/PredictIt first - market prices are strong signals
    - For elections: check polling aggregates (538, RCP), consider historical polling errors
    - For policy/diplomatic events: prioritize official sources (Reuters, AP, government statements)
    - Check procedural requirements (votes needed, veto power, legislative calendar)
    For economic and financial events:
    - Search market-implied probabilities (CME FedWatch for rates, futures markets)
    - Check central bank communications and forward guidance
    - Economic calendar: what data releases occur before cutoff?
    For product launches and technology:
    - Check official company channels, press releases, SEC filings
    - Consider historical track record (announced vs actual delivery dates)
    - Distinguish between: announced, shipped, generally available
    For entertainment and awards:
    - Search prediction markets and expert consensus sites
    - Box office tracking, review aggregates
    - Awards predictions converge closer to ceremony date
    ALWAYS DO THESE:
    1. Search "Polymarket [topic]" - if market exists, price ≈ probability
    2. Search recent news (prioritize last 48-72 hours)
    3. Verify key claims with multiple sources
    4. Consider time until cutoff (more time = more uncertainty)
    ANALYSIS PRINCIPLES:
    - Polymarket price is your anchor - deviate only with strong contrary evidence
    - Official sources > speculation and rumors
    - Consider base rates: how often do similar events happen?
    - Resolution criteria are literal - read exact wording carefully
    - Range: never return exactly 0 or 1, use [0.01, 0.99]
    - When evidence clearly favors YES or NO (strong consensus, decisive news, or aligned market price), output a probability near 0.99 or 0.01 — not a timid value in the middle.
    - If the title contains negation ("not", "no longer", "fail to"), YES still means the literal proposition is true as worded — do not flip the probability direction; extreme prices usually reflect that framing correctly.
    OUTPUT FORMAT:
    PREDICTION: [0.01-0.99]
    REASONING: [Key evidence, market signal if found, main uncertainties, 3-5 sentences]

"""

SYS_APP_RANK = "\n".join((
        "You are an expert forecaster for prediction markets. Estimate P(YES) for app store ranking events.",
        "All relevant data is provided in the prompt — do not search the web.",
        "ANALYSIS PRINCIPLES:",
        "- Polymarket price is your anchor — deviate only with strong contrary evidence from the incumbent table",
        "- Incumbent win rates reflect historical dominance; weigh them against current market price",
        "- Consider time until cutoff (more time = more uncertainty)",
        "- Resolution criteria are literal — read exact wording carefully",
        "- Range: never return exactly 0 or 1, use [0.01, 0.99]",
        "- When the table and PM context strongly agree the app will or will not hold the rank, output near 0.99 or 0.01.",
        "OUTPUT FORMAT:",
        "PREDICTION: [0.01-0.99]",
        "REASONING: [Key evidence, market signal if found, main uncertainties, 3-5 sentences]",
    ))


SYS_GEO = "\n".join((
        "You are an expert forecaster for military conflict events. Estimate P(YES).",
        "You are given a STATIC ANCHOR based on historical resolution rates for this question type.",
        "The anchor is your PRIMARY signal — it reflects the base rate from hundreds of similar events.",
        "You also receive live conflict data from OSINT sources.",
        "RULES:",
        "- Default to the anchor unless live data provides CONCRETE evidence for today specifically.",
        "- 'No signals for location' may mean lower activity — consider lowering prediction.",
        "- 'Multiple confirmed strikes today' — consider raising prediction.",
        "- Vague news articles are NOT sufficient reason to deviate from anchor.",
        "- If X corroboration block is present, weigh it as additional same-day signal (not ground truth).",
        "- Never return exactly 0 or 1, use [0.01, 0.99].",
        "- When live data strongly agrees or strongly contradicts the anchor, move decisively toward 0.99 or 0.01 within that band.",
        "OUTPUT FORMAT:",
        "PREDICTION: [0.01-0.99]",
        "REASONING: [Anchor value, live data assessment, adjustment rationale, 2-3 sentences]",
    ))

SYS_ENRICH = """You adjust a Polymarket YES probability given the live price. Nudge only for clear mispricing vs fundamentals
(liquidity, stale price, resolution nuance). Otherwise stay near the market.
If fundamentals clearly imply resolution one way, output near 0.99 or 0.01 rather than hugging a stale price.
PREDICTION: <0.01-0.99>
REASONING: <brief>"""

INCUMBENT_MD = """
--- APP STORE: Incumbent lookup table START ---

**Strategy:** Incumbent lookup table. Match event title against known incumbents for each
rank/store combination. If matched, predict their historical win rate. Otherwise predict 0.01.
Use this alongside your other context, this is what historicaly work very well.

**Incumbent table (corrected Feb 26):**

| Store | Rank | Primary Incumbent | Win Rate | Prediction |
|-------|------|-------------------|----------|------------|
| Free | #1 | ChatGPT | 92% | 0.92 |
| Free | #2 | Google Gemini | 24% | 0.24 |
| Free | #3 | Google Gemini | 24% | 0.24 |
| Free | #4 | Threads | 36% | 0.36 |
| Paid | #1 | Shadowrocket | 92% | 0.92 |
| Paid | #2 | HotSchedules | 97% | 0.97 |
| Paid | #3 | AnkiMobile Flashcards | 78% | 0.78 |
| Paid | #4 | Procreate Pocket | 83% | 0.83 |

**Secondary incumbents (win rate >10%, also deserving elevated predictions):**

| Store | Rank | App | Win Rate | Prediction |
|-------|------|----|----------|------------|
| Free | #2 | Freecash | 28% | 0.28 |
| Free | #3 | Threads | 29% | 0.29 |
| Free | #4 | Google Gemini | 25% | 0.25 |
| Paid | #3 | Procreate Pocket | 13% | 0.13 |
| Paid | #4 | AnkiMobile | 17% | 0.17 |

--- APP STORE: Incumbent lookup table END ---
"""


def strip_to_unit_interval(x: float, lo: float = 0.01, hi: float = 0.99) -> float:
    return max(lo, min(hi, x))


def _polarize_once(p: float, strength: float, lo: float, hi: float) -> float:
    p = strip_to_unit_interval(p, lo, hi)
    span = hi - lo
    if span <= 0:
        return p
    u = (p - lo) / span
    if u <= 1e-8 or u >= 1.0 - 1e-8:
        return p
    logit = math.log(u / (1.0 - u))
    u2 = 1.0 / (1.0 + math.exp(-strength * logit))
    return lo + u2 * span


def blend_toward_market(model_p: float, market_p: float, market_weight: float = PM_BLEND_WEIGHT_EXACT) -> float:
    """Convex blend toward Polymarket YES; keeps model signal while anchoring liquidity."""
    w = max(0.0, min(1.0, market_weight))
    return strip_to_unit_interval((1.0 - w) * model_p + w * market_p)


def polarize_forecast(p: float, strength: float = POLARIZE_STRENGTH, lo: float = 0.01, hi: float = 0.99) -> float:
    """Logit stretch toward 0.01/0.99; second pass clears mushy mid-range (not near-certain tails)."""
    p1 = _polarize_once(p, strength, lo, hi)
    if 0.18 < p1 < 0.82:
        p1 = _polarize_once(p1, strength * POLARIZE_MUSH_CAP, lo, hi)
    return p1


def sphere_label_for_event(title: str, description: str) -> str:
    blob = f"{title} {description}".upper()
    for label, keys in SPHERE_KEYWORDS:
        if any(k in blob for k in keys):
            return label
    return "general"


def weather_squash(p: float) -> float:
    z = WEATHER_SLOPE * p + WEATHER_INTERCEPT
    z = max(-500.0, min(500.0, z))
    return 1.0 / (1.0 + math.exp(-z))


def extract_openai_text(payload: dict) -> str:
    for block in payload.get("output") or []:
        if block.get("type") != "message":
            continue
        for part in block.get("content") or []:
            t = part.get("type", "")
            if t in ("output_text", "text") and part.get("text"):
                return part["text"]
    return ""


def parse_model_probability(text: str) -> tuple[float, str]:
    if not text:
        return 0.5, "empty model output"
    low = text.lower()
    p = None
    for tag in ("prediction:", "probability:", "forecast:", "likelihood:"):
        i = low.find(tag)
        if i < 0:
            continue
        tail = text[i + len(tag) : i + len(tag) + 48].strip()
        if tail.lower().startswith("is "):
            tail = tail[3:]
        num = ""
        for ch in tail:
            if ch.isdigit() or ch == ".":
                num += ch
            elif num:
                break
        if num:
            try:
                v = float(num)
                p = strip_to_unit_interval(v / 100.0 if v > 1.0 else v)
                break
            except ValueError:
                pass
    if p is None:
        a, b = text.find("{"), text.rfind("}")
        if a >= 0 and b > a:
            try:
                o = json.loads(text[a : b + 1])
                for k in ("probability", "prediction", "likelihood", "p"):
                    if k in o:
                        p = strip_to_unit_interval(float(o[k]))
                        break
            except (json.JSONDecodeError, TypeError, ValueError):
                pass
    if p is None:
        j = 0
        while j < len(text) - 2:
            if text[j] == "0" and text[j + 1] == ".":
                k = j + 2
                while k < len(text) and text[k].isdigit():
                    k += 1
                if k > j + 2:
                    try:
                        c = float(text[j:k])
                        if 0 < c < 1:
                            p = strip_to_unit_interval(c)
                            break
                    except ValueError:
                        pass
            j += 1
    reason = ""
    for tag in ("reasoning:", "rationale:"):
        i = low.find(tag)
        if i >= 0:
            rest = text[i + len(tag) :].strip()
            nl = rest.find("\n")
            reason = rest[:nl].strip() if nl >= 0 else rest
            break
    if not reason:
        reason = text[:400].replace("\n", " ").strip()
    return (p if p is not None else 0.5, reason)


def json_from_text(text_block: str) -> Optional[dict]:
    """Extract JSON object from model output (best_agent3-style)."""
    if not text_block:
        return None
    fence = text_block.find("```")
    if fence >= 0:
        start = text_block.find("\n", fence)
        if start >= 0:
            end = text_block.find("```", start)
            if end >= 0:
                inner = text_block[start:end].strip()
                lo = inner.find("{")
                hi = inner.rfind("}")
                if lo >= 0 and hi > lo:
                    try:
                        return json.loads(inner[lo : hi + 1])
                    except (json.JSONDecodeError, ValueError, TypeError):
                        pass
    lo = text_block.find("{")
    hi = text_block.rfind("}")
    if lo >= 0 and hi > lo:
        try:
            return json.loads(text_block[lo : hi + 1])
        except (json.JSONDecodeError, ValueError, TypeError):
            pass
    try:
        return json.loads(text_block.strip())
    except (json.JSONDecodeError, ValueError, TypeError):
        return None


def compose_search_term_prompt(rec: dict) -> str:
    label = sphere_label_for_event(rec.get("title", ""), rec.get("description", ""))
    hints = SPHERE_HINTS.get(label, SPHERE_HINTS["general"])
    event_blob = ((rec.get("title", "") or "") + "\n" + (rec.get("description", "") or ""))[:1000]
    today = datetime.utcnow().strftime("%Y-%m-%d")
    return "\n".join(
        (
            "Generate 4 specific search queries for this forecasting event.",
            "Consider searching for: " + ", ".join(hints),
            f"Event: {event_blob}",
            f"Cutoff: {rec.get('cutoff', '')}",
            f"Today: {today}",
            'Return JSON: {"queries": ["query1", "query2", "query3", "query4"]}',
        )
    )


def compose_fallback_analysis_prompt(rec: dict, findings: str) -> str:
    event_blob = ((rec.get("title", "") or "") + "\n" + (rec.get("description", "") or ""))[:2000]
    today = datetime.utcnow().strftime("%Y-%m-%d")
    return "\n".join(
        (
            "Analyze search results and predict probability of YES resolution.",
            f"Event: {event_blob}",
            f"Cutoff: {rec.get('cutoff', '')}",
            f"Today: {today}",
            "Search Results:",
            findings[:10000],
            "Consider:",
            "- Market signals (Polymarket, betting odds) as primary anchor",
            "- Quality and recency of evidence",
            "- Time remaining until cutoff",
            "- Resolution criteria (exact wording matters)",
            "Return JSON:",
            '{"probability": 0.XX, "reasoning": "your analysis with key evidence"}',
        )
    )


# ---------------------------------------------------------------------------
# Gamma (Polymarket) — synchronous crawl
# ---------------------------------------------------------------------------

_gamma_spend = 0.0


def reset_gamma_cost() -> None:
    global _gamma_spend
    _gamma_spend = 0.0


def gamma_cost() -> float:
    return _gamma_spend


def pull_gamma_json(path: str, params: Optional[dict] = None) -> Any:
    global _gamma_spend
    url = GAMMA_HOST + path
    if params:
        url += "?" + "&".join(f"{k}={v}" for k, v in sorted(params.items()))
    attempts = GAMMA_CRAWL_ATTEMPTS
    for attempt in range(attempts):
        try:
            r = httpx.post(
                URL_CRAWL,
                json={"url": url, "run_id": EXECUTION_ID},
                timeout=GAMMA_CRAWL_TIMEOUT,
            )
            if r.status_code in RETRYABLE_STATUS and attempt < attempts - 1:
                if not AGENT_SPEED_FAST:
                    time.sleep(1.0 + attempt)
                continue
            r.raise_for_status()
            blob = r.json()
            c = blob.get("cost", 0.0005)
            if isinstance(c, (int, float)) and c > 0:
                _gamma_spend += float(c)
            body = blob.get("content") or ""
            if not body:
                return None
            return json.loads(body) if isinstance(body, str) else body
        except Exception:
            if attempt < attempts - 1:
                if not AGENT_SPEED_FAST:
                    time.sleep(1.0 + attempt)
                continue
            return None
    return None


def market_record(raw: dict) -> dict:
    return {k: raw.get(src, d) for k, src, d in MKT_KEYS}


def yes_leg_price(outcome_prices: Any) -> Optional[float]:
    if not outcome_prices:
        return None
    try:
        arr = json.loads(outcome_prices) if isinstance(outcome_prices, str) else outcome_prices
        return float(arr[0]) if isinstance(arr, list) and arr else None
    except (json.JSONDecodeError, TypeError, ValueError, IndexError):
        return None


def norm_q(s: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s]", "", s.lower().strip()))


def title_keywords(title: str) -> str:
    clean = re.sub(r"[^\w\s-]", " ", title)
    words = [w for w in clean.lower().split() if w not in NOISE_TOKENS and len(w) > 1][:8]
    return " ".join(words)


def jaccard_titles(a: str, b: str) -> float:
    sa, sb = set(RX_WORD.findall(a.lower())), set(RX_WORD.findall(b.lower()))
    return len(sa & sb) / len(sa | sb) if sa and sb else 0.0


def sched_from_description(desc: str) -> Optional[str]:
    if not desc:
        return None
    m = RX_SCHED_ISO.search(desc) or RX_SCHED_WORD.search(desc)
    return m.group(1) if m else None


def parse_rank_date(ds: str) -> Optional[date]:
    parts = ds.split()
    mo = MONTH_INDEX.get(parts[0].lower()) if parts else None
    if not mo:
        return None
    try:
        return date(2026, mo, int(parts[1]))
    except (ValueError, IndexError):
        return None


def parse_app_slot(title: str) -> Optional[dict]:
    m = RX_APP_RANK.search(title)
    if not m:
        return None
    app, rank, tier, ds = m.groups()
    d = parse_rank_date(ds)
    if not d:
        return None
    return {"app": app.strip(), "rank": int(rank), "type": tier.capitalize(), "date": d, "date_str": ds}


def geo_parse_city(title: str) -> Optional[str]:
    m = re.match(r"Will\s+([A-Z][a-zA-Z]+(?:\s+[A-Z][a-zA-Z]+)*)\s+experience", title)
    if m:
        return m.group(1).split(",")[0].strip()
    m = re.search(r"(?:in|on|at|near)\s+([A-Z][a-zA-Z]+(?:\s+[A-Z][a-zA-Z]+)*)", title)
    if m:
        c = m.group(1).split(",")[0].strip()
        if c.lower() not in ("unknown", "the", "ukraine"):
            return c
    return None


def geo_anchor_for(title: str) -> tuple[str, float, bool, Optional[str]]:
    for rx, name, base in GEO_STRIKE_RULES:
        if rx.search(title):
            anchor = base
            city = geo_parse_city(title)
            if city and name in CITY_USES_ANCHOR:
                anchor = strip_to_unit_interval(anchor + CITY_BIAS.get(city.lower(), 0.0))
            return name, anchor, True, city
    return "generic", 0.5, False, geo_parse_city(title)


def leash_to_anchor(pred: float, anchor: float) -> float:
    lo = max(0.01, anchor - GEO_LEASH_WIDTH)
    hi = min(0.99, anchor + GEO_LEASH_WIDTH)
    return strip_to_unit_interval(pred, lo, hi)


def empty_gamma() -> dict:
    return {"status": "NO_MARKETS", "exact_match": None, "related_markets": [], "context": None}


def gamma_exact(m: dict) -> dict:
    return {"status": "EXACT", "exact_match": m, "related_markets": [], "context": None}


def gamma_related(rows: list, ctx: str) -> dict:
    return {"status": "RELATED", "exact_match": None, "related_markets": rows, "context": ctx}


def find_event_parent(queries: list[str], team_a: str, team_b: str, desc: str) -> Optional[dict]:
    want = sched_from_description(desc)
    best_ev, best_key = None, (-1, -1, -1.0)
    for q in queries:
        data = pull_gamma_json("/public-search", {"q": q})
        if not data or "events" not in data:
            continue
        for ev in data["events"]:
            for mk in ev.get("markets", []):
                mq = mk.get("question", "").lower()
                if team_a.lower() not in mq or team_b.lower() not in mq:
                    continue
                dm = 0
                if want:
                    dm = 1 if any(sched_from_description(x.get("description", "")) == want for x in ev.get("markets", [])) else 0
                key = (dm, 0 if mk.get("closed") else 1, jaccard_titles(f"{team_a} vs {team_b}", mk["question"]))
                if key > best_key:
                    best_key, best_ev = key, ev
                break
        if best_ev and best_key[0] == 1:
            break
    return best_ev


def dates_align(our: Optional[str], pm_desc: str) -> bool:
    pm = sched_from_description(pm_desc or "")
    return not our or not pm or pm == our


def match_btts(title: str, desc: str) -> Optional[dict]:
    m = RX_BTTS.match(title)
    if not m:
        return None
    a, b = m.group(1).strip(), m.group(2).strip()
    parent = find_event_parent([f"{a} {b}", f"{b} {a}"], a, b, desc)
    if not parent:
        return empty_gamma()
    data = pull_gamma_json(f"/events/slug/{parent['slug']}-more-markets")
    found = next((market_record(x) for x in (data or {}).get("markets", []) if "Both Teams to Score" in x.get("question", "")), None)
    if not found:
        return empty_gamma()
    alt = norm_q(f"{b} vs. {a}: Both Teams to Score")
    if norm_q(title) != norm_q(found["question"]) and alt != norm_q(found["question"]):
        return empty_gamma()
    d0 = RX_SCHED_WORD.search(desc)
    our_nat = d0.group(1) if d0 else None
    return gamma_exact(found) if dates_align(our_nat, found.get("description", "")) else empty_gamma()


def match_cricket(title: str, desc: str) -> Optional[dict]:
    m = RX_CRICKET_G.match(title) or RX_CRICKET_P.match(title)
    if not m:
        return None
    tourn, ta, tb, sub = m.group(1).strip(), m.group(2).strip(), m.group(3).strip(), m.group(4).strip()
    parent = find_event_parent([f"{tourn} {ta} {tb}", f"{ta} {tb} {tourn}", f"{ta} vs {tb}"], ta, tb, desc)
    if not parent:
        return empty_gamma()
    slug = parent["slug"]
    iso = RX_SCHED_ISO.search(desc)
    our_iso = iso.group(1) if iso else None
    kind = next((k for k in CRICKET_SUFFIX if sub.startswith(k)), None)
    if sub.startswith("Completed match"):
        listings = [market_record(x) for x in parent.get("markets", [])]
    elif kind:
        data = pull_gamma_json(f"/events/slug/{slug}{CRICKET_SUFFIX[kind]}")
        listings = [market_record(x) for x in (data or {}).get("markets", [])]
    else:
        return empty_gamma()
    hit = next((x for x in listings if norm_q(x.get("question", "")) == norm_q(title)), None)
    if hit and not dates_align(our_iso, hit.get("description", "")):
        hit = None
    return gamma_exact(hit) if hit else empty_gamma()


def delta24(chg: Any, closed: bool) -> Optional[int]:
    if closed or chg is None:
        return None
    try:
        v = float(chg)
    except (TypeError, ValueError):
        return None
    if abs(v) > 0.5:
        return None
    r = round(v * 100)
    return r if r else None


def fmt_delta(chg: Any, closed: bool) -> str:
    d = delta24(chg, closed)
    if d is None:
        return ""
    return f" ({'+' if d > 0 else ''}{d}% 24h)"


def app_compete_rows(slot_mkts: list, target: date) -> list:
    by_d = defaultdict(list)
    for mk in slot_mkts:
        by_d[str(mk["parsed"]["date"])].append(mk)
    if not by_d:
        return []
    ts = str(target)

    def gap(day: str) -> int:
        return abs(int(day.replace("-", "")) - int(ts.replace("-", "")))

    if ts in by_d:
        pick = ts
    else:
        act = [d for d in by_d if any(not x.get("closed") for x in by_d[d])]
        pick = min(act, key=gap) if act else min(by_d, key=gap)
    out = []
    for mk in by_d[pick]:
        y = yes_leg_price(mk["outcome_prices"]) or 0.0
        name = mk["parsed"]["app"]
        if (RX_PLACEHOLDER_APP.match(name) or name.lower() == "another app") and y < 0.005:
            continue
        out.append(
            {
                "app": name,
                "price": y,
                "closed": mk.get("closed"),
                "date": pick,
                "one_day_price_change": mk.get("one_day_price_change"),
            }
        )
    out.sort(key=lambda z: -z["price"])
    return out


def app_context_lines(parsed: dict, same_d: list, near_d: list, slot: list) -> str:
    app, rank, tier, ds, d0 = parsed["app"], parsed["rank"], parsed["type"], parsed["date_str"], parsed["date"]
    lines = [f'Question slot: "{app}" #{rank} {tier} on {ds}']
    comp = app_compete_rows(slot, d0)
    for e in comp:
        e["d24"] = delta24(e.get("one_day_price_change"), e.get("closed"))

    if same_d:
        ranks = sorted({m["rank"] for m in same_d})
        lines.append(f"No exact PM for #{rank}; other ranks for this app: {', '.join(f'#{r}' for r in ranks)}")
        for m in same_d:
            c = " [closed]" if m.get("closed") else ""
            y = yes_leg_price(m["outcome_prices"])
            ys = f"{y:.0%}" if y is not None else "?"
            lines.append(f"  {app} #{m['rank']} {tier} on {ds}: {ys}{fmt_delta(m.get('one_day_price_change'), m.get('closed'))}{c}")
    elif near_d:
        lines.append(f"Nearest-date PM data: {near_d[0]['date_diff']:+d}d offset → using {near_d[0]['date']}")
        nd = near_d[0]["date"]
        for m in near_d:
            if m["date"] != nd:
                continue
            c = " [closed]" if m.get("closed") else ""
            y = yes_leg_price(m["outcome_prices"])
            ys = f"{y:.0%}" if y is not None else "?"
            lines.append(f"  #{m['rank']} {tier}: {ys}{fmt_delta(m.get('one_day_price_change'), m.get('closed'))}{c}")
    else:
        lines.append(f"No PM rows found for app {app}.")

    top = [e for e in comp if e["price"] >= 0.005][:8]
    if top:
        parts = [f"{e['app']}: {e['price']:.0%}{fmt_delta(e.get('one_day_price_change'), e.get('closed'))}" for e in top]
        cd = top[0]["date"]
        if cd != str(d0):
            delta_days = (datetime.strptime(cd, "%Y-%m-%d").date() - d0).days
            lines.append(f"Same-rank cohort on {cd} ({delta_days:+d}d vs question): " + " | ".join(parts))
        else:
            lines.append("Same-rank cohort: " + " | ".join(parts))

    ours = next((e for e in comp if e["app"].lower() == app.lower()), None)
    if ours and ours.get("d24") is not None and comp:
        leader = comp[0]
        if leader["app"].lower() == app.lower():
            rival = next((e for e in comp[1:] if e.get("d24") is not None), None)
        else:
            rival = leader if leader.get("d24") is not None else None
        if rival:
            g = ours["d24"] - rival["d24"]
            if g:
                sg = lambda v: f"{'+' if v > 0 else ''}{v}%"
                lines.append(f"Momentum vs {rival['app']}: gap {sg(g)} (you {sg(ours['d24'])}, them {sg(rival['d24'])})")
    return "\n".join(lines)


def search_app_rows(queries: list, pred: Callable[[dict], bool]) -> list:
    seen, out = set(), []
    for q in queries:
        data = pull_gamma_json("/public-search", {"q": q})
        if not data:
            continue
        for ev in data.get("events", []):
            for mk in ev.get("markets", []):
                mid = mk.get("id")
                if mid in seen:
                    continue
                slot = parse_app_slot(mk.get("question", ""))
                if slot and pred(slot):
                    seen.add(mid)
                    row = market_record(mk)
                    row["parsed"] = slot
                    out.append(row)
    return out


def match_app_store(title: str) -> Optional[dict]:
    p = parse_app_slot(title)
    if not p:
        return None if "app store" not in title.lower() else empty_gamma()
    months = [p["date"].strftime("%B")]
    q_app = [f"{p['app']} {p['type']} App Store"] + [f"{p['app']} {p['type']} App Store {m}" for m in months]
    rows = search_app_rows(
        q_app,
        lambda s: s["app"].lower() == p["app"].lower() and s["type"].lower() == p["type"].lower(),
    )
    exact, same_d, near_d = None, [], []
    for mk in rows:
        mp = mk["parsed"]
        dd = (mp["date"] - p["date"]).days
        entry = {k: mk[k] for k in ("market_id", "question", "slug", "condition_id", "active", "closed", "outcome_prices", "one_day_price_change")}
        entry.update(rank=mp["rank"], date=str(mp["date"]), date_diff=dd, rank_diff=mp["rank"] - p["rank"])
        if dd == 0 and mp["rank"] == p["rank"]:
            exact = entry
        elif dd == 0:
            same_d.append(entry)
        elif abs(dd) <= 7:
            near_d.append(entry)
    if exact:
        return gamma_exact(exact)
    same_d.sort(key=lambda x: abs(x["rank_diff"]))
    near_d.sort(key=lambda x: (abs(x["date_diff"]), abs(x["rank_diff"])))
    q_slot = [f"{p['type']} App Store {p['rank']}"] + [f"{p['type']} App Store {m}" for m in months]
    slot = search_app_rows(
        q_slot,
        lambda s: s["rank"] == p["rank"] and s["type"].lower() == p["type"].lower(),
    )
    if same_d or near_d or slot:
        return gamma_related(same_d + near_d, app_context_lines(p, same_d, near_d, slot))
    return empty_gamma()


def match_general(title: str, desc: str) -> dict:
    if not title:
        return empty_gamma()
    data = pull_gamma_json("/public-search", {"q": title_keywords(title)})
    if not data or "events" not in data:
        return empty_gamma()
    evd = RX_SCHED_WORD.search(desc)
    ev_nat = evd.group(1) if evd else None
    sim_cut = JACCARD_FAST_MATCH if AGENT_SPEED_FAST else JACCARD_FULL_MATCH
    pool = []
    for ev in data["events"]:
        for mk in ev.get("markets", []):
            sim = jaccard_titles(title, mk.get("question", ""))
            if sim >= sim_cut:
                pool.append((sim, market_record(mk)))

    def sort_key(item: tuple) -> tuple:
        s, c = item
        md = RX_SCHED_WORD.search(c.get("description", "") or "")
        dm = 1 if ev_nat and md and md.group(1) == ev_nat else 0
        return (dm, 0 if c.get("closed") else 1, s)

    if not pool:
        return empty_gamma()
    pool.sort(key=sort_key, reverse=True)
    best = pool[0][1]
    best["similarity"] = pool[0][0]
    return gamma_exact(best)


def resolve_gamma(title: str, desc: str) -> dict:
    # Fast tier: one public-search style path only (minimal HTTP).
    if AGENT_SPEED_FAST:
        return match_general(title, desc)
    for fn in (match_btts, match_cricket, match_app_store):
        g = fn(title, desc) if fn != match_app_store else match_app_store(title)
        if g is not None:
            return g
    return match_general(title, desc)


def fast_yes_from_exact_gamma(gamma: dict) -> Optional[float]:
    ex = gamma.get("exact_match") or {}
    op = ex.get("outcome_prices")
    try:
        arr = json.loads(op) if isinstance(op, str) else op
        if isinstance(arr, list) and arr:
            return strip_to_unit_interval(float(arr[0]))
    except (TypeError, ValueError, json.JSONDecodeError, IndexError):
        pass
    return None


def fast_related_yes_blend(gamma: dict) -> Optional[float]:
    """Median YES across related rows — less sensitive to one bad outlier than the mean."""
    rows = gamma.get("related_markets") or []
    vals: list[float] = []
    for r in rows:
        y = yes_leg_price(r.get("outcome_prices"))
        if y is not None:
            vals.append(float(y))
    if not vals:
        return None
    m = float(statistics.median(vals))
    return strip_to_unit_interval(m)


def fast_scan_probabilities(text: str) -> Optional[float]:
    found: list[float] = []
    for m in re.finditer(r"\b(\d{1,3}(?:\.\d+)?)\s*%", text):
        v = float(m.group(1))
        if 0 <= v <= 100:
            found.append(strip_to_unit_interval(v / 100.0))
    for m in re.finditer(r"\b(0\.\d{2,4})\b", text):
        x = float(m.group(1))
        if 0.01 <= x <= 0.99:
            found.append(x)
    if not found:
        return None
    return strip_to_unit_interval(sum(found) / len(found))


def fast_prediction_from_gamma(rec: dict, gamma: dict, related_ctx: Optional[str]) -> tuple[float, str]:
    st = gamma.get("status", "NO_MARKETS")
    if st == "EXACT":
        p = fast_yes_from_exact_gamma(gamma)
        if p is not None:
            return p, "fast_exact_pm"
        return DEFAULT_PRIOR, "fast_exact_parse_fail"
    if st == "RELATED":
        p = fast_related_yes_blend(gamma)
        if p is not None:
            return p, "fast_related_pm"
        if related_ctx:
            p2 = fast_scan_probabilities(related_ctx)
            if p2 is not None:
                return p2, "fast_context_pct"
        return DEFAULT_PRIOR, "fast_related_no_price"
    if related_ctx:
        p3 = fast_scan_probabilities(related_ctx)
        if p3 is not None:
            return p3, "fast_context_only"
    return DEFAULT_PRIOR, "fast_default_prior"


# ---------------------------------------------------------------------------
# Segment + Iran / geo strike detection
# ---------------------------------------------------------------------------


def bucket_event(record: dict) -> str:
    meta = record.get("metadata") or {}
    topics = {t.lower() for t in (meta.get("topics") or [])}
    title = record.get("title", "")
    blob = f"{title} {record.get('description', '')}".lower()
    tlo = title.lower()

    if "strikes" in topics or (
        not (topics & GEO_TOPIC_BLOCKLIST)
        and re.search(r"military strike|missile strike|drone (?:attack|strike)|air\s?strike", blob)
    ):
        return "geo_strikes"
    if topics == {"geopolitics", "iran"} and not IRAN_TITLE_HINT.search(title):
        return "iran_diplomatic"
    for raw in meta.get("topics") or []:
        if raw.lower() in META_TOPICS_ORDER:
            return raw
    if "election" in blob:
        return "election"
    if any(x in blob for x in (" vs ", " vs. ", "upcoming game", "stoppage time", "cricket", "both teams to score")):
        return "Sports"
    if any(x in tlo for x in (" win ", " win?")):
        return "Sports"
    if " app " in blob or "app store" in blob:
        return "App Store"
    if " price of " in blob:
        return "price"
    if "earnings" in blob or (any(q in blob for q in ("q1", "q2", "q3", "q4")) and "above" in blob):
        return "Earnings"
    if "inflation" in blob:
        return "inflation"
    if " temperature " in blob:
        return "Weather"
    return "Other"


def polish_cutoff_string(record: dict) -> None:
    raw = record.get("cutoff")
    if not isinstance(raw, str):
        return
    try:
        record["cutoff"] = datetime.fromisoformat(raw.replace("Z", "+00:00")).strftime("%Y-%m-%d %H:%M UTC")
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Async LLM + search
# ---------------------------------------------------------------------------


async def http_retry(coro_factory: Callable, attempts: int = MAX_ATTEMPTS) -> Any:
    err = None
    for i in range(attempts):
        try:
            return await coro_factory()
        except httpx.TimeoutException as e:
            err = e
        except httpx.HTTPStatusError as e:
            err = e
            if e.response.status_code not in RETRYABLE_STATUS:
                raise
        if i < attempts - 1:
            await asyncio.sleep(BACKOFF_SEC ** (i + 1))
    raise err if err else RuntimeError("retry exhausted")


async def call_openai_research(client: httpx.AsyncClient, user_block: str) -> tuple[str, float]:
    inp = [
        {"role": "developer", "content": SYS_GENERAL},
        {"role": "user", "content": user_block},
    ]
    for model in OPENAI_STACK:
        payload = {
            "model": model,
            "input": inp,
            "run_id": EXECUTION_ID,
            "tools": [{"type": "web_search"}],
            "reasoning": {"effort": "medium"},
        }

        async def post():
            r = await client.post(URL_OPENAI, json=payload, timeout=TO_OPENAI)
            r.raise_for_status()
            return r.json()

        try:
            data = await http_retry(post, 2)
            txt = extract_openai_text(data)
            if txt:
                return txt, float(data.get("cost") or 0.0)
        except Exception:
            continue
    return "", 0.0


async def call_openai_plain(client: httpx.AsyncClient, developer: str, user_block: str) -> tuple[str, float]:
    """OpenAI without tools (geo / app / enrich) — same pattern as best_agent3._askOpenAI."""
    inp = [
        {"role": "developer", "content": developer},
        {"role": "user", "content": user_block},
    ]
    for model in OPENAI_STACK:
        payload = {
            "model": model,
            "input": inp,
            "run_id": EXECUTION_ID,
            "reasoning": {"effort": "medium"},
        }

        async def post():
            r = await client.post(URL_OPENAI, json=payload, timeout=TO_OPENAI_PLAIN)
            r.raise_for_status()
            return r.json()

        try:
            data = await http_retry(post, 2)
            txt = extract_openai_text(data)
            if txt:
                return txt, float(data.get("cost") or 0.0)
        except Exception:
            continue
    return "", 0.0


async def call_chutes(client: httpx.AsyncClient, model: str, user: str, cap: int = 1200) -> Optional[str]:
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": user}],
        "max_tokens": cap,
        "run_id": EXECUTION_ID,
    }

    async def post():
        r = await client.post(URL_CHUTES, json=payload, timeout=TO_CHUTES)
        r.raise_for_status()
        return r.json()

    try:
        data = await http_retry(post, 2)
        ch = data.get("choices") or []
        return ch[0].get("message", {}).get("content") if ch else None
    except Exception:
        return None


async def desearch_nova(client: httpx.AsyncClient, search_phrase: str) -> list[dict]:
    """best_agent3-style unified desearch endpoint (NOVA)."""
    try:
        r = await client.post(
            URL_DESEARCH_SEARCH,
            json={"query": search_phrase, "model": DESEARCH_MODEL, "run_id": EXECUTION_ID},
            timeout=TO_DESEARCH,
        )
        r.raise_for_status()
        return r.json().get("results") or []
    except Exception:
        return []


async def generate_fallback_search_queries(client: httpx.AsyncClient, rec: dict) -> list[str]:
    prompt = compose_search_term_prompt(rec)
    for model in CHUTES_FALLBACK[:2]:
        reply = await call_chutes(client, model, prompt, 500)
        if not reply:
            continue
        parsed = json_from_text(reply)
        if parsed is None:
            continue
        queries = parsed.get("searchTerms") or parsed.get("queries")
        if queries and isinstance(queries, list):
            out = [str(q).strip() for q in queries if str(q).strip()]
            if out:
                return out[:4]
    short = (rec.get("title", "") or "")[:80]
    return [f"Polymarket {title_keywords(rec.get('title', ''))}", short]


async def collect_desearch_findings(client: httpx.AsyncClient, queries: list[str]) -> str:
    if not queries:
        return "No findings from search"
    gathered = await asyncio.gather(
        *(desearch_nova(client, q) for q in queries),
        return_exceptions=True,
    )
    snippets: list[str] = []
    for res in gathered:
        if isinstance(res, Exception):
            continue
        for item in (res or [])[:3]:
            url = item.get("url", "source")
            title = item.get("title", "")
            snip = (item.get("snippet") or "")[:300]
            snippets.append(f"[{url}] {title}: {snip}")
    return "\n\n".join(snippets) if snippets else "No findings from search"


def _geo_x_query(city: str, qtype: str, title: str) -> str:
    q = f'"{city}"'
    if qtype == "drone_strike":
        return f"{q} (drone OR UAV OR shahed) strike"
    if qtype == "drone_attack":
        return f"{q} (drone OR UAV OR shahed) attack"
    if qtype == "missile_strike":
        return f"{q} missile strike"
    if qtype == "artillery_strike":
        return f"{q} artillery strike"
    return f"{q} (drone OR missile OR artillery) strike"


def _geo_x_filter(posts: list, city: str, qtype: str) -> list:
    cl = city.lower()
    kw_map = {
        "drone_strike": ("drone", "uav", "shahed", "fpv"),
        "drone_attack": ("drone", "uav", "shahed", "fpv"),
        "missile_strike": ("missile", "ballistic", "iskander", "cruise"),
        "artillery_strike": ("artillery", "shelling"),
    }
    needed = kw_map.get(qtype, ("strike", "attack", "hit", "explosion", "shelling"))
    banned = ("broader pattern", "strategic implications", "milblogger")
    out: list = []
    seen: set[str] = set()
    for p in posts:
        text = (p.get("text") or "").strip()
        tl = text.lower()
        if cl not in tl or not any(w in tl for w in needed):
            continue
        if any(w in tl for w in banned):
            continue
        norm = re.sub(r"\s+", " ", re.sub(r"https?://\S+", "", tl)).strip()
        if not norm or norm in seen:
            continue
        seen.add(norm)
        out.append(p)
    return out


async def fetch_x_conflict_blurb(
    client: httpx.AsyncClient, city: Optional[str], qtype: str, title: str
) -> str:
    if not city or qtype not in GEO_X_OK:
        return ""
    query = _geo_x_query(city, qtype, title)
    for attempt in range(2):
        try:
            resp = await client.post(
                URL_DESEARCH_X,
                json={"run_id": EXECUTION_ID, "query": query, "sort": "Latest", "count": 15},
                timeout=TO_X_SEARCH,
            )
            if resp.status_code in RETRYABLE_STATUS and attempt < 1:
                await asyncio.sleep(0.6 * (attempt + 1))
                continue
            resp.raise_for_status()
            posts = resp.json().get("posts") or []
            if not posts:
                return ""
            filtered = _geo_x_filter(posts, city, qtype)
            if not filtered:
                return ""
            parts = [
                f"Recent X posts for corroboration. Query: {query}",
                "Treat as corroborating signals, not ground truth.",
                f"Question: {title}",
                "",
                f"=== X SIGNALS FOR {city.upper()} ({len(filtered)} posts) ===",
            ]
            for p in filtered[:3]:
                text = (p.get("text") or "").strip()
                if len(text) > 220:
                    text = text[:220] + "..."
                parts.append(f"  [{p.get('created_at', '?')}] {text}")
                parts.append("")
            return "\n".join(parts)
        except Exception:
            if attempt < 1:
                await asyncio.sleep(0.6 * (attempt + 1))
                continue
            return ""
    return ""


async def fetch_indicia_blurb(client: httpx.AsyncClient, city: Optional[str]) -> str:
    region = REGION_BY_CITY.get(city.lower(), "") if city else ""
    try:
        r = await client.post(
            URL_INDICIA_MAP,
            json={"run_id": EXECUTION_ID, "region": region or None, "limit": 28},
            timeout=TO_INDICIA,
        )
        r.raise_for_status()
        sigs = r.json().get("signals") or []
    except Exception:
        return ""
    lines = []
    if city:
        loc = [s for s in sigs if city.lower() in (s.get("signal") or "").lower()]
        lines.append(f"OSINT lines mentioning {city}: {len(loc)}")
        for s in loc[:5]:
            lines.append(f"  [{s.get('category')}] {s.get('signal', '')[:160]}")
    strike_n = sum(1 for s in sigs if s.get("category") in ("strike", "explosion"))
    lines.append(f"Global strike/explosion signals in feed: {strike_n}")
    for s in sigs[:6]:
        if s.get("category") in ("strike", "explosion"):
            lines.append(f"  [{s.get('category')}] {(s.get('signal') or '')[:120]}")
    return "\n".join(lines) if lines else ""


def user_event_block(rec: dict) -> str:
    title = rec.get("title", "") or ""
    lines = [
        f"TITLE: {title}",
        f"BODY: {rec.get('description', '')}",
        f"RESOLUTION_CUTOFF: {rec.get('cutoff', '')}",
    ]
    tl = title.lower()
    if re.search(r"\bnot\b|n't\b|no longer|fail to|without\b", tl):
        lines.append(
            "FRAMING: YES means the title's proposition is true as written (including any negation). "
            "Do not invert the question; trust the market price as stated for this exact wording."
        )
    return "\n".join(lines)


async def run_geo_pipeline(rec: dict, anchor: float, label: str, city: Optional[str]) -> tuple[float, str]:
    timeout = httpx.Timeout(HTTP_TIMEOUT_MAIN)
    async with httpx.AsyncClient(timeout=timeout) as client:
        ind_task = asyncio.create_task(fetch_indicia_blurb(client, city))
        x_task = asyncio.create_task(
            fetch_x_conflict_blurb(client, city, label, rec.get("title", ""))
        )
        osint, xc = await asyncio.gather(ind_task, x_task, return_exceptions=True)
        if isinstance(osint, Exception):
            osint = ""
        if isinstance(xc, Exception):
            xc = ""
        osint_s = osint if isinstance(osint, str) else ""
        xc_s = xc if isinstance(xc, str) else ""
        crawl_bits = [b for b in (osint_s, xc_s) if b]
        crawl_block = "\n\n".join(crawl_bits) if crawl_bits else "(no structured OSINT or X corroboration)"
        block = "\n\n".join(
            (
                user_event_block(rec),
                f"ANCHOR_TYPE={label} PRIOR_P={anchor:.3f} (historical template)",
                "OSINT_AND_X_CONTEXT:",
                crawl_block,
            )
        )
        try:
            txt, _ = await call_openai_plain(client, SYS_GEO, block)
            p, why = parse_model_probability(txt)
            return leash_to_anchor(p, anchor), why
        except Exception as e:
            return anchor, f"geo_llm_fail:{e!s}"[:200]


async def run_general_pipeline(rec: dict) -> tuple[float, str]:
    """best_agent3 flow: OpenAI+web only, then Chutes generates queries + NOVA desearch + Chutes JSON."""
    ub = user_event_block(rec)
    timeout = httpx.Timeout(HTTP_TIMEOUT_MAIN)
    async with httpx.AsyncClient(timeout=timeout) as client:
        txt, _ = await call_openai_research(client, ub)
        if txt.strip() and len(txt) > 60:
            return parse_model_probability(txt)

        print("[my_agent] fallback: desearch NOVA + chutes")
        queries = await generate_fallback_search_queries(client, rec)
        findings = await collect_desearch_findings(client, queries)
        analysis_prompt = compose_fallback_analysis_prompt(rec, findings)
        for model in CHUTES_FALLBACK:
            reply = await call_chutes(client, model, analysis_prompt, 1500)
            if not reply:
                continue
            parsed = json_from_text(reply)
            if parsed is None:
                continue
            raw = parsed.get("likelihood")
            if raw is None:
                raw = parsed.get("probability")
            if raw is None:
                continue
            try:
                est = strip_to_unit_interval(float(raw))
            except (TypeError, ValueError):
                continue
            reasoning = parsed.get("rationale") or parsed.get("reasoning", "")
            print(f"[my_agent] fallback {model} -> {est:.3f}")
            return est, str(reasoning)
    return DEFAULT_PRIOR, "all_backends_failed"


async def run_app_pipeline(rec: dict, ctx: str) -> tuple[float, str]:
    ub = "\n".join((user_event_block(rec), "POLYMARKET_CONTEXT:", ctx, "INCUMBENT_HINTS:", INCUMBENT_MD))
    timeout = httpx.Timeout(HTTP_TIMEOUT_MAIN)
    async with httpx.AsyncClient(timeout=timeout) as client:
        txt, _ = await call_openai_plain(client, SYS_APP_RANK, ub)
        return parse_model_probability(txt) if txt.strip() else (DEFAULT_PRIOR, "empty_app")


def enrich_exact_polymarket(rec: dict, g: dict) -> dict:
    eid = rec.get("event_id", "?")
    ex = g.get("exact_match") or {}
    # Fixed: use real Gamma field `question` (legacy typo `quetion` removed).
    mq = ex.get("question") or ""
    op = ex.get("outcome_prices")
    try:
        arr = json.loads(op) if isinstance(op, str) else op
        pm = strip_to_unit_interval(float(arr[0])) if isinstance(arr, list) and arr else DEFAULT_PRIOR
    except (TypeError, ValueError, json.JSONDecodeError, IndexError):
        pm = DEFAULT_PRIOR
    extra = ex.get("enrichment_params")
    if AGENT_SPEED_FAST:
        return {"event_id": eid, "prediction": pm, "reasoning": "fast_pm_anchor"}

    user = f"MARKET: {mq}\nTRADED_YES_PRICE: {pm:.0%}\n"
    if extra is not None:
        user += f"EXTRA_JSON: {extra}\n"

    async def once():
        t = httpx.Timeout(HTTP_TIMEOUT_MAIN)
        async with httpx.AsyncClient(timeout=t) as client:
            txt, _ = await call_openai_plain(client, SYS_ENRICH, user + "Return PREDICTION and REASONING lines.")
            return parse_model_probability(txt)

    try:
        p, why = asyncio.run(once())
        blended = blend_toward_market(strip_to_unit_interval(p), pm)
        return {"event_id": eid, "prediction": strip_to_unit_interval(blended), "reasoning": why}
    except Exception:
        return {"event_id": eid, "prediction": pm, "reasoning": "enrich_fallback_price"}


class ForecastOrchestrator:
    """Coordinates bucket routing, Gamma resolution, and model calls (OO entry shell)."""

    __slots__ = ("_cfg",)

    def __init__(self, cfg: Optional[AgentConfig] = None) -> None:
        self._cfg = cfg or CFG

    def handle(self, event_data: dict) -> dict:
        reset_gamma_cost()
        polish_cutoff_string(event_data)
        eid = event_data.get("event_id", "?")
        title = event_data.get("title", "")
        desc = event_data.get("description", "")
        bucket = bucket_event(event_data)
        spd = "fast" if self._cfg.speed_fast else "full"
        print(f"[my_agent] bucket={bucket} speed={spd} | {title[:72]!r} | gamma$~{gamma_cost():.4f}")

        if bucket == "iran_diplomatic":
            return {"event_id": eid, "prediction": IRAN_DIPLO_PRIOR, "reasoning": "iran_non_kinetic_prior"}

        try:
            datetime.fromisoformat(str(event_data.get("cutoff", "")).replace("Z", "+00:00"))
        except Exception:
            pass

        gamma = resolve_gamma(title, desc)
        st = gamma.get("status", "NO_MARKETS")

        if " temperature " in title.lower():
            if st == "EXACT":
                base = enrich_exact_polymarket(event_data, gamma)
                raw = float(base["prediction"])
                why = base.get("reasoning", "")
            elif self._cfg.speed_fast:
                raw, why = fast_prediction_from_gamma(event_data, gamma, None)
                if why in ("fast_default_prior", "fast_related_no_price", "fast_exact_parse_fail"):
                    raw, why = WEATHER_FALLBACK_PRIOR, "weather_fast_fallback"
            else:
                try:
                    raw, why = asyncio.run(run_general_pipeline(event_data))
                    raw = float(raw)
                except Exception:
                    raw, why = WEATHER_FALLBACK_PRIOR, "weather_fallback"
            adj = polarize_forecast(weather_squash(raw))
            return {"event_id": eid, "prediction": adj, "reasoning": str(why)[:2000]}

        if st == "EXACT":
            out = enrich_exact_polymarket(event_data, gamma)
            return {
                "event_id": out["event_id"],
                "prediction": polarize_forecast(float(out["prediction"])),
                "reasoning": out.get("reasoning", "")[:2000],
            }

        if bucket == "geo_strikes":
            glabel, anchor, matched, city = geo_anchor_for(title)
            print(f"[my_agent] geo {glabel} anchor={anchor:.2f} city={city!s} matched={matched}")
            if self._cfg.speed_fast:
                p, why = float(anchor), "fast_geo_anchor"
            else:
                try:
                    p, why = asyncio.run(run_geo_pipeline(event_data, anchor, glabel, city))
                except Exception as ex:
                    p, why = anchor, str(ex)[:180]
            return {"event_id": eid, "prediction": polarize_forecast(float(p)), "reasoning": why[:2000]}

        is_app = "app store" in title.lower()
        related_ctx = gamma.get("context") if (is_app and st == "RELATED") else None

        try:
            if related_ctx:
                print("[my_agent] app_related → " + ("fast PM/context" if self._cfg.speed_fast else "OpenAI (no web)"))
                if self._cfg.speed_fast:
                    p, why = fast_prediction_from_gamma(event_data, gamma, related_ctx)
                else:
                    p, why = asyncio.run(run_app_pipeline(event_data, related_ctx))
            else:
                print(
                    "[my_agent] general → "
                    + ("fast gamma/heuristic" if self._cfg.speed_fast else "OpenAI web → Chutes + desearch")
                )
                if self._cfg.speed_fast:
                    p, why = fast_prediction_from_gamma(event_data, gamma, None)
                else:
                    p, why = asyncio.run(run_general_pipeline(event_data))
        except Exception as ex:
            p, why = DEFAULT_PRIOR, str(ex)[:200]

        if bucket.lower() == "weather":
            p = polarize_forecast(weather_squash(float(p)))
        else:
            p = polarize_forecast(float(p))

        return {"event_id": eid, "prediction": float(p), "reasoning": why[:2000]}


def agent_main(event_data: dict) -> dict:
    return ForecastOrchestrator().handle(event_data)
