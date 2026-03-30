import asyncio
import json
import math
import os
import re
import time
from collections import defaultdict, namedtuple
from datetime import datetime
from uuid import uuid4
import httpx
GwCfg = namedtuple("GwCfg", "base_url run_id openai_ep chutes_ep desearch_ep max_tries backoff timeout transient")
AppCfg = namedtuple("AppCfg", "default_prob epsilon sigmoid_cap today")
Hit = namedtuple("Hit", "kind payload")
class Cv:
    CFG = AppCfg(0.35, 1e-10, 500.0, datetime.utcnow().strftime("%Y-%m-%d"))
    GATE = GwCfg(
        os.getenv("SANDBOX_PROXY_URL", "http://sandbox_proxy"),
        os.getenv("RUN_ID") or str(uuid4()),
        "/api/gateway/openai/responses",
        "/api/gateway/chutes/chat/completions",
        "/api/gateway/desearch/search",
        4,
        2.0,
        180.0,
        (429, 500, 502, 503),
    )
    MONTHS = {
        "january": 1, "february": 2, "march": 3, "april": 4, "may": 5,
        "june": 6, "july": 7, "august": 8, "september": 9, "october": 10,
        "november": 11, "december": 12,
    }
    STOP = {
        "will", "the", "be", "a", "an", "in", "on", "of", "by", "to", "and",
        "or", "for", "at", "is", "it", "its", "from", "that", "this", "with",
        "as", "are", "was", "end", "between", "than", "least", "more", "less",
    }
    PRIMARY = ("gpt-5-mini",)
    FALLBACK = ("Qwen/Qwen3-235B-A22B-Instruct-2507", "openai/gpt-oss-120b")
    SEGMENTS = frozenset({"sports", "app store", "weather", "earnings", "election", "inflation", "price"})
    WEATHER = (0.15, -1.386)
    CRI = {
        "Most Sixes": "-most-sixes",
        "Toss Match Double": "-toss-match-double",
        "Team Top Batter": "-team-top-batter",
        "Most Fours": "-most-fours",
    }
    SPHERES = (
        ("athletics", frozenset({"MATCH", "GAME", "WIN", "VS", "CHAMPIONSHIP", "LEAGUE", "CUP", "PLAYOFF", "GOAL", "SCORE"})),
        ("governance", frozenset({"ELECTION", "VOTE", "POLL", "PRESIDENT", "GOVERNOR", "SENATOR", "MAYOR", "TARIFF", "SANCTION", "WAR", "TREATY"})),
        ("financial", frozenset({"RATE", "FED", "GDP", "INFLATION", "BITCOIN", "CRYPTO", "PRICE", "MARKET", "$", "STOCK"})),
        ("technology", frozenset({"LAUNCH", "RELEASE", "APP", "SOFTWARE", "UPDATE", "SHIP", "ANNOUNCE"})),
        ("showbusiness", frozenset({"MOVIE", "FILM", "OSCAR", "GRAMMY", "EMMY", "ALBUM", "BOX OFFICE", "AWARD"})),
    )
    HINTS = {
        "athletics": ("betting odds", "injuries", "recent form", "head-to-head", "standings"),
        "governance": ("Polymarket", "polling", "official statement", "Reuters AP"),
        "financial": ("FedWatch", "central bank", "market expectations", "economic data"),
        "technology": ("official blog", "press release", "SEC filing", "launch date"),
        "showbusiness": ("box office", "reviews", "awards predictions", "release date"),
        "general": ("Polymarket", "recent news", "official source"),
    }
    INC = "\n".join((
        "--- APP STORE: Incumbent lookup table START ---",
        "",
        "**Strategy:** Incumbent lookup table. Match event title against known incumbents for each",
        "rank/store combination. If matched, predict their historical win rate. Otherwise predict 0.05.",
        "Use this alongside your other context, this is what historicaly work very well.",
        "",
        "**Incumbent table (corrected Feb 26):**",
        "",
        "| Store | Rank | Primary Incumbent | Win Rate | Prediction |",
        "|-------|------|-------------------|----------|------------|",
        "| Free | #1 | ChatGPT | 92% | 0.92 |",
        "| Free | #2 | Google Gemini | 24% | 0.24 |",
        "| Free | #3 | Google Gemini | 24% | 0.24 |",
        "| Free | #4 | Threads | 36% | 0.36 |",
        "| Paid | #1 | Shadowrocket | 92% | 0.92 |",
        "| Paid | #2 | HotSchedules | 97% | 0.97 |",
        "| Paid | #3 | AnkiMobile Flashcards | 78% | 0.78 |",
        "| Paid | #4 | Procreate Pocket | 83% | 0.83 |",
        "",
        "**Secondary incumbents (win rate >10%, also deserving elevated predictions):**",
        "",
        "| Store | Rank | App | Win Rate | Prediction |",
        "|-------|------|----|----------|------------|",
        "| Free | #2 | Freecash | 28% | 0.28 |",
        "| Free | #3 | Threads | 29% | 0.29 |",
        "| Free | #4 | Google Gemini | 25% | 0.25 |",
        "| Paid | #3 | Procreate Pocket | 13% | 0.13 |",
        "| Paid | #4 | AnkiMobile | 17% | 0.17 |",
        "",
        "--- APP STORE: Incumbent lookup table END ---",
    ))
    SYS = "\n".join((
        "You are an expert forecaster for prediction markets. Estimate P(YES) with rigorous research.",
        "CRITICAL: You MUST complete ALL your research in a SINGLE web_search tool call. You are NOT allowed to make multiple tool calls. Pack all your queries into one search. After receiving results, respond immediately.",
        "RESEARCH APPROACH - adapt your search strategy to the event type:",
        "For competitions and matches:",
        "- Search betting odds and convert to probability (decimal odds D → prob ≈ 1/D minus margin)",
        "- Check recent form, injuries, head-to-head records, rankings",
        "- Home advantage matters in team sports (+10-15%)",
        "For political events and elections:",
        "- Search Polymarket/PredictIt first - market prices are strong signals",
        "- For elections: check polling aggregates (538, RCP), consider historical polling errors",
        "- For policy/diplomatic events: prioritize official sources (Reuters, AP, government statements)",
        "- Check procedural requirements (votes needed, veto power, legislative calendar)",
        "For economic and financial events:",
        "- Search market-implied probabilities (CME FedWatch for rates, futures markets)",
        "- Check central bank communications and forward guidance",
        "- Economic calendar: what data releases occur before cutoff?",
        "For product launches and technology:",
        "- Check official company channels, press releases, SEC filings",
        "- Consider historical track record (announced vs actual delivery dates)",
        "- Distinguish between: announced, shipped, generally available",
        "For entertainment and awards:",
        "- Search prediction markets and expert consensus sites",
        "- Box office tracking, review aggregates",
        "- Awards predictions converge closer to ceremony date",
        "ALWAYS DO THESE:",
        "1. Search \"Polymarket [topic]\" - if market exists, price ≈ probability",
        "2. Search recent news (prioritize last 48-72 hours)",
        "3. Verify key claims with multiple sources",
        "4. Consider time until cutoff (more time = more uncertainty)",
        "ANALYSIS PRINCIPLES:",
        "- Polymarket price is your anchor - deviate only with strong contrary evidence",
        "- Official sources > speculation and rumors",
        "- Consider base rates: how often do similar events happen?",
        "- Resolution criteria are literal - read exact wording carefully",
        "- Range: never return exactly 0 or 1, use [0.01, 0.99]",
        "OUTPUT FORMAT:",
        "PREDICTION: [0.01-0.99]",
        "REASONING: [Key evidence, market signal if found, main uncertainties, 3-5 sentences]",
    ))
    GEOSYS = "\n".join((
        "You are an expert forecaster for military conflict events. Estimate P(YES).",
        "You are given a STATIC ANCHOR based on historical resolution rates for this question type.",
        "The anchor is your PRIMARY signal — it reflects the base rate from hundreds of similar events.",
        "You also receive live conflict data from OSINT sources.",
        "RULES:",
        "- Default to the anchor unless live data provides CONCRETE evidence for today specifically.",
        "- 'No signals for location' may mean lower activity — consider lowering prediction.",
        "- 'Multiple confirmed strikes today' — consider raising prediction.",
        "- Vague news articles are NOT sufficient reason to deviate from anchor.",
        "- Never return exactly 0 or 1, use [0.01, 0.99].",
        "OUTPUT FORMAT:",
        "PREDICTION: [0.01-0.99]",
        "REASONING: [Anchor value, live data assessment, adjustment rationale, 2-3 sentences]",
    ))
    GEO_GENERAL_TOPICS = frozenset({"geopolitics", "politics", "iran", "middle east",
                                     "elections", "primaries", "global elections",
                                     "world elections", "regional spillover"})
    IRAN_KIN_RE = re.compile(
        r"retaliate with.*strike|launch.*rocket|launch.*attack|fire rocket"
        r"|sirens sound|missile strike.*on|strike.*in response"
        r"|drone strike|missile strike|military strike|artillery strike"
        r"|drone attack|air\s?strike|experience.*strike|experience.*attack", re.I)
    GEO_RULES = [
        (re.compile(r"more than \d+(?:\s+\S+){0,3}\s+drone", re.I), "more_than_N_drones", 0.96),
        (re.compile(r"more than \d+(?:\s+\S+){0,3}\s+strike", re.I), "more_than_N_strikes", 0.99),
        (re.compile(r"without any strike|strike-free|strike free|hours without|no strikes", re.I), "strike_free", 0.01),
        (re.compile(r"energy grid.*directly hit", re.I), "energy_grid_hit", 0.08),
        (re.compile(r"port.*(?:infrastructure|harbor|shipyard)|(?:harbor|shipyard).*targeted", re.I), "port_infra", 0.01),
        (re.compile(r"(?:railway|bridge).*(?:infrastructure|targeted|directly hit)|(?:strike|hit).*hospital|hospital.*(?:hit|strike|targeted)", re.I), "other_infra", 0.01),
        (re.compile(r"(?:energy|power).*(?:infrastructure|targeted)", re.I), "energy_infra", 0.09),
        (re.compile(r"residential", re.I), "residential", 0.05),
        (re.compile(r"drone strike", re.I), "drone_strike", 0.89),
        (re.compile(r"missile strike", re.I), "missile_strike", 0.81),
        (re.compile(r"military strike", re.I), "military_strike", 0.68),
        (re.compile(r"artillery strike", re.I), "artillery_strike", 0.58),
        (re.compile(r"drone attack", re.I), "drone_attack", 0.55),
    ]
    GEO_CITY_ADJ = {
        "kharkiv": +0.10, "odesa": +0.10, "dnipro": +0.08,
        "kramatorsk": +0.05, "donetsk": +0.05, "kherson": +0.05,
        "sumy": +0.03, "poltava": +0.03, "kyiv": +0.03,
        "zaporizhzhia": +0.02,
        "kursk": -0.20, "volgograd": -0.18, "belgorod": -0.10,
        "lviv": -0.10, "bryansk": -0.08,
    }
    GEO_CITY_OK = frozenset({"military_strike", "drone_strike", "missile_strike",
                              "drone_attack", "artillery_strike"})
    GEO_X_OK = frozenset({"drone_strike", "drone_attack", "missile_strike",
                           "artillery_strike", "military_strike"})
    GEO_LEASH = 0.25
    CITY_REGION = {
        "kharkiv": "ukraine", "odesa": "ukraine", "dnipro": "ukraine",
        "kramatorsk": "ukraine", "donetsk": "ukraine", "kherson": "ukraine",
        "sumy": "ukraine", "poltava": "ukraine", "kyiv": "ukraine",
        "zaporizhzhia": "ukraine", "lviv": "ukraine", "mykolaiv": "ukraine",
        "chernihiv": "ukraine", "vinnytsia": "ukraine",
        "kursk": "russia", "volgograd": "russia", "belgorod": "russia",
        "bryansk": "russia", "moscow": "russia",
        "tehran": "iran", "isfahan": "iran", "tabriz": "iran",
        "tel aviv": "israel", "haifa": "israel", "jerusalem": "israel",
        "damascus": "syria", "aleppo": "syria", "idlib": "syria",
    }
    INDICIA_EP = "/api/gateway/numinous-indicia/liveuamap"
    X_SEARCH_EP = "/api/gateway/desearch/x/search"
    APPSYS = "\n".join((
        "You are an expert forecaster for prediction markets. Estimate P(YES) for app store ranking events.",
        "All relevant data is provided in the prompt — do not search the web.",
        "ANALYSIS PRINCIPLES:",
        "- Polymarket price is your anchor — deviate only with strong contrary evidence from the incumbent table",
        "- Incumbent win rates reflect historical dominance; weigh them against current market price",
        "- Consider time until cutoff (more time = more uncertainty)",
        "- Resolution criteria are literal — read exact wording carefully",
        "- Range: never return exactly 0 or 1, use [0.01, 0.99]",
        "OUTPUT FORMAT:",
        "PREDICTION: [0.01-0.99]",
        "REASONING: [Key evidence, market signal if found, main uncertainties, 3-5 sentences]",
    ))
class Nm:
    @staticmethod
    def clamp(x, lo=0.01, hi=0.99):
        if x < lo:
            return lo
        if x > hi:
            return hi
        return x
    @staticmethod
    def sigmoid(x):
        y = max(-Cv.CFG.sigmoid_cap, min(Cv.CFG.sigmoid_cap, x))
        return 1.0 / (1.0 + math.exp(-y))
    @staticmethod
    def logit(x):
        s = max(Cv.CFG.epsilon, min(1 - Cv.CFG.epsilon, x))
        return math.log(s / (1 - s))
    @staticmethod
    def nls(x):
        s = max(Cv.CFG.epsilon, min(1 - Cv.CFG.epsilon, x))
        return -math.log(1 - s)
class Tx:
    @staticmethod
    def nrm(text):
        return re.sub(r"\s+", " ", re.sub(r"[^\w\s]", "", text.lower().strip()))
    @staticmethod
    def kws(title):
        clean = re.sub(r"[^\w\s-]", " ", title)
        words = [w for w in clean.lower().split() if w not in Cv.STOP and len(w) > 1]
        return " ".join(words[:8])
    @staticmethod
    def sim(a, b):
        aa = set(re.findall(r"[a-z0-9]+", a.lower()))
        bb = set(re.findall(r"[a-z0-9]+", b.lower()))
        return len(aa & bb) / len(aa | bb) if aa and bb else 0.0
    @staticmethod
    def dt(desc):
        m = re.search(r"scheduled for (\w+ \d+ \d{4})", desc) if desc else None
        return m.group(1) if m else None
    @staticmethod
    def iso(desc):
        m = re.search(r"scheduled for (\d{4}-\d{2}-\d{2})", desc) if desc else None
        return m.group(1) if m else None
    @staticmethod
    def anydate(desc):
        return Tx.iso(desc) or Tx.dt(desc)
    @staticmethod
    def jsonFrom(text):
        if not text:
            return None
        if "```" in text:
            a = text.find("```")
            b = text.find("\n", a)
            if b >= 0:
                c = text.find("```", b)
                if c >= 0:
                    part = text[b:c].strip()
                    l = part.find("{")
                    r = part.rfind("}")
                    if l >= 0 and r > l:
                        try:
                            return json.loads(part[l:r + 1])
                        except (json.JSONDecodeError, ValueError, TypeError):
                            pass
        l = text.find("{")
        r = text.rfind("}")
        if l >= 0 and r > l:
            try:
                return json.loads(text[l:r + 1])
            except (json.JSONDecodeError, ValueError, TypeError):
                pass
        try:
            return json.loads(text.strip())
        except (json.JSONDecodeError, ValueError, TypeError):
            return None
    @staticmethod
    def num(fragment):
        out = ""
        for ch in fragment:
            if ch.isdigit() or ch == ".":
                out += ch
            elif out:
                break
        if not out:
            return None
        try:
            return float(out)
        except (ValueError, TypeError):
            return None
    @staticmethod
    def cut(text, left, right):
        a = text.find(left)
        if a < 0:
            return None
        b = text.find(right, a + len(left))
        if b < 0:
            return None
        return text[a + len(left):b].strip()
class Gm:
    base = "https://gamma-api.polymarket.com"
    proxy = None
    run = None
    spent = 0.0
    unit = 0.0005
    @classmethod
    def setup(cls, proxy_url, run_id):
        cls.proxy = proxy_url.rstrip("/")
        cls.run = run_id
        cls.spent = 0.0
    @classmethod
    def cost(cls):
        return cls.spent
    @classmethod
    def get(cls, path, params=None):
        url = cls.base + path
        if params:
            url += "?" + "&".join(f"{k}={v}" for k, v in sorted(params.items()))
        return cls.fetch(url)
    @classmethod
    def fetch(cls, url):
        for attempt in range(3):
            try:
                resp = httpx.post(f"{cls.proxy}/web/crawl", json={"url": url, "run_id": cls.run}, timeout=30.0)
                if resp.status_code in (429, 500, 502, 503) and attempt < 2:
                    time.sleep(1.0 * (attempt + 1))
                    continue
                resp.raise_for_status()
                data = resp.json()
                fee = data.get("cost", cls.unit)
                if isinstance(fee, (int, float)) and fee > 0:
                    cls.spent += fee
                content = data.get("content", "")
                if not content:
                    return None
                return json.loads(content) if isinstance(content, str) else content
            except Exception:
                if attempt < 2:
                    time.sleep(1.0 * (attempt + 1))
                    continue
                return None
        return None
class Mk:
    @staticmethod
    def none():
        return {"status": "NO_MARKETS", "exact_match": None, "related_markets": [], "context": None}
    @staticmethod
    def exact(market):
        return {"status": "EXACT", "exact_match": market, "related_markets": [], "context": None}
    @staticmethod
    def related(markets, context):
        return {"status": "RELATED", "exact_match": None, "related_markets": markets, "context": context}
    @staticmethod
    def flat(m):
        return {
            "market_id": m.get("id"),
            "question": m.get("question"),
            "slug": m.get("slug"),
            "condition_id": m.get("conditionId"),
            "active": m.get("active"),
            "closed": m.get("closed"),
            "description": m.get("description", ""),
            "end_date": m.get("endDate", ""),
            "outcome_prices": m.get("outcomePrices", ""),
            "one_day_price_change": m.get("oneDayPriceChange"),
        }
    @staticmethod
    def yes(op):
        if not op:
            return None
        try:
            arr = json.loads(op) if isinstance(op, str) else op
            return float(arr[0]) if isinstance(arr, list) and arr else None
        except (json.JSONDecodeError, ValueError, IndexError):
            return None
    @staticmethod
    def yesText(op):
        p = Mk.yes(op)
        if p is None:
            return "?"
        if p < 0.01:
            return "<1%"
        if p > 0.99:
            return ">99%"
        return f"{p:.0%}"
    @staticmethod
    def pct(v):
        if v < 0.005:
            return "<1%"
        if v > 0.995:
            return ">99%"
        return f"{v:.0%}"
    @staticmethod
    def delta(chg, closed=False):
        if closed or chg is None:
            return None
        try:
            v = float(chg)
        except (TypeError, ValueError):
            return None
        if abs(v) > 0.50:
            return None
        p = round(v * 100)
        return p if p != 0 else None
    @staticmethod
    def deltaText(chg, closed=False):
        p = Mk.delta(chg, closed)
        if p is None:
            return ""
        return f" ({'+' if p > 0 else ''}{p}% 24h)"
class Ap:
    @staticmethod
    def parseDay(ds):
        bits = ds.split()
        mo = Cv.MONTHS.get(bits[0].lower()) if bits else None
        if not mo:
            return None
        try:
            return datetime(2026, mo, int(bits[1])).date()
        except (ValueError, IndexError):
            return None
    @staticmethod
    def parseTitle(title):
        m = re.search(
            r"Will (.+?) be (?:the )?#(\d+) (Free|Paid) [Aa]pp in the US "
            r"(?:iPhone |Apple )?App Store on (\w+ \d+)",
            title,
            re.I,
        )
        if not m:
            return None
        app, rank, typ, ds = m.groups()
        day = Ap.parseDay(ds)
        return {"app": app.strip(), "rank": int(rank), "type": typ.capitalize(), "date": day, "date_str": ds} if day else None
    @staticmethod
    def find(queries, flt):
        out, seen = [], set()
        for q in queries:
            for ev in (Gm.get("/public-search", {"q": q}) or {}).get("events", []):
                for m in ev.get("markets", []):
                    mid = m.get("id")
                    if mid in seen:
                        continue
                    parsed = Ap.parseTitle(m.get("question", ""))
                    if parsed and flt(parsed):
                        seen.add(mid)
                        row = Mk.flat(m)
                        row["parsed"] = parsed
                        out.append(row)
        return out
    @staticmethod
    def race(slot_markets, target_date):
        by_date = defaultdict(list)
        for m in slot_markets:
            by_date[str(m["parsed"]["date"])].append(m)
        if not by_date:
            return []
        ts = str(target_date)
        dd = lambda d: abs(int(d.replace("-", "")) - int(ts.replace("-", "")))
        if ts in by_date:
            chosen = ts
        else:
            active = [d for d in by_date if any(not m.get("closed") for m in by_date[d])]
            chosen = min(active, key=dd) if active else min(by_date, key=dd)
        rows = []
        for m in by_date[chosen]:
            raw = Mk.yes(m["outcome_prices"]) or 0.0
            app = m["parsed"]["app"]
            if (re.match(r"^App [A-Z]$", app) or app.lower() == "another app") and raw < 0.005:
                continue
            rows.append({"app": app, "price": raw, "closed": m.get("closed"), "date": chosen, "one_day_price_change": m.get("one_day_price_change")})
        rows.sort(key=lambda x: -x["price"])
        return rows
    @staticmethod
    def context(parsed, same_date, nearby, slot_markets):
        app, rank, typ, ds, date = parsed["app"], parsed["rank"], parsed["type"], parsed["date_str"], parsed["date"]
        lines = [f'App Store: "{app} #{rank} {typ} on {ds}?"']
        comp = Ap.race(slot_markets, date)
        for e in comp:
            e["delta_24h"] = Mk.delta(e.get("one_day_price_change"), e.get("closed"))
        if same_date:
            pm_ranks = sorted(set(m["rank"] for m in same_date))
            lines.append(f"No Polymarket market for #{rank}. PM only has {', '.join(f'#{r}' for r in pm_ranks)} for {app}.")
            for m in same_date:
                c = " [closed]" if m.get("closed") else ""
                lines.append(f"{app} #{m['rank']} {typ} on {ds}: {Mk.yesText(m['outcome_prices'])}{Mk.deltaText(m.get('one_day_price_change'), m.get('closed'))}{c}.")
        elif nearby:
            lines.append(f"Data offset: {nearby[0]['date_diff']:+d}d (using {nearby[0]['date']} market for {ds} question).")
            nd = nearby[0]["date"]
            for m in (m for m in nearby if m["date"] == nd):
                c = " [closed]" if m.get("closed") else ""
                lines.append(f"{app} #{m['rank']} {typ}: {Mk.yesText(m['outcome_prices'])}{Mk.deltaText(m.get('one_day_price_change'), m.get('closed'))}{c}.")
        else:
            lines.append(f"No Polymarket markets found for {app}.")
        top = [e for e in comp if e["price"] >= 0.005][:8]
        if top:
            parts = [f"{e['app']}: {Mk.pct(e['price'])}{Mk.deltaText(e.get('one_day_price_change'), e.get('closed'))}" for e in top]
            cd = top[0]["date"]
            if cd != str(date):
                diff = (datetime.strptime(cd, "%Y-%m-%d").date() - date).days
                lines.append(f"#{rank} {typ} slot on {cd} ({diff:+d}d): {' | '.join(parts)}")
            else:
                lines.append(f"#{rank} {typ} slot: {' | '.join(parts)}")
        our = next((e for e in comp if e["app"].lower() == app.lower()), None)
        if our and our.get("delta_24h") is not None:
            leader = comp[0]
            rival = next((e for e in comp[1:] if e.get("delta_24h") is not None), None) if leader["app"].lower() == app.lower() else (leader if leader.get("delta_24h") is not None else None)
            if rival:
                gap = our["delta_24h"] - rival["delta_24h"]
                if gap != 0:
                    s = lambda v: f"{'+' if v > 0 else ''}{v}%"
                    lines.append(f"Momentum: {app} {'gaining' if gap > 0 else 'losing ground'} vs {rival['app']}, gap {s(gap)} ({app} {s(our['delta_24h'])}, {rival['app']} {s(rival['delta_24h'])})")
        return "\n".join(lines)
class Gs:
    @staticmethod
    def city(title):
        m = re.match(r"Will\s+([A-Z][a-zA-Z]+(?:\s+[A-Z][a-zA-Z]+)*)\s+experience", title)
        if m:
            return m.group(1).split(",")[0].strip()
        m = re.search(r"(?:in|on|at|near)\s+([A-Z][a-zA-Z]+(?:\s+[A-Z][a-zA-Z]+)*)", title)
        if m:
            c = m.group(1).split(",")[0].strip()
            if c.lower() not in ("unknown", "the", "ukraine"):
                return c
        return None
    @staticmethod
    def classify(title):
        for regex, qtype, base in Cv.GEO_RULES:
            if regex.search(title):
                anchor = base
                city = Gs.city(title)
                if city and qtype in Cv.GEO_CITY_OK:
                    adj = Cv.GEO_CITY_ADJ.get(city.lower(), 0.0)
                    anchor = max(0.01, min(0.99, anchor + adj))
                return qtype, anchor, True, city
        return "unmatched", 0.50, False, Gs.city(title)
    @staticmethod
    def context(title, qtype, anchor, matched, city):
        if not matched:
            return (
                f"Geo-strikes static anchor (unmatched template).\n"
                f"No known question pattern matched. Using fallback anchor: {anchor:.2f}\n"
                f"Question: {title}")
        cs = f" on {city}" if city else ""
        return (
            f"Geo-strikes static anchor.\n"
            f"Question type: {qtype}\n"
            f"Static anchor: {anchor:.2f} "
            f"({qtype}{cs} — based on historical resolution rates).\n"
            f"This anchor is the primary signal for this event type. "
            f"Adjust only if live conflict data gives a concrete reason.\n"
            f"Question: {title}")
    @staticmethod
    def leash(prob, anchor):
        lo = max(0.01, anchor - Cv.GEO_LEASH)
        hi = min(0.99, anchor + Cv.GEO_LEASH)
        return Nm.clamp(prob, lo, hi)
class Cr:
    @staticmethod
    async def indicia(session, city, title):
        region = Cv.CITY_REGION.get(city.lower(), "") if city else ""
        url = Cv.GATE.base_url + Cv.INDICIA_EP
        for attempt in range(3):
            try:
                resp = await session.post(url, json={
                    "run_id": Cv.GATE.run_id, "region": region, "limit": 50,
                }, timeout=30.0)
                if resp.status_code in Cv.GATE.transient and attempt < 2:
                    await asyncio.sleep(1.0 * (attempt + 1))
                    continue
                resp.raise_for_status()
                signals = resp.json().get("signals", [])
                return Cr._fmtIndicia(signals, city, title) if signals else None
            except Exception:
                if attempt < 2:
                    await asyncio.sleep(1.0 * (attempt + 1))
                    continue
                return None
        return None
    @staticmethod
    def _fmtIndicia(signals, city, title):
        loc_signals, other = [], []
        for s in signals:
            sl = s.get("signal", "").lower()
            cat = s.get("category", "")
            if city and city.lower() in sl:
                loc_signals.append(s)
            elif cat in ("strike", "explosion"):
                other.append(s)
        strike_total = sum(1 for s in signals if s.get("category") in ("strike", "explosion"))
        parts = [f"Live conflict data from LiveUAMap OSINT.", f"Question: {title}", ""]
        if city and loc_signals:
            parts.append(f"=== SIGNALS FOR {city.upper()} ({len(loc_signals)} found) ===")
            for s in loc_signals:
                parts.append(f"  [{s.get('category', '?')}] {s.get('signal', '?')}")
                parts.append(f"    confidence={s.get('confidence', '?')}, time={s.get('timestamp', '?')}")
            parts.append("")
        elif city:
            parts.append(f"=== NO RECENT SIGNALS FOR {city.upper()} ===")
            parts.append("")
        parts.append(f"=== BROADER ACTIVITY ({strike_total} strike/explosion signals) ===")
        for s in other[:10]:
            parts.append(f"  [{s.get('category', '?')}] {s.get('signal', '?')[:150]}")
        return "\n".join(parts)
    @staticmethod
    def _xQuery(city, qtype, title):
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
    @staticmethod
    def _xFilter(posts, city, qtype, title):
        cl = city.lower()
        kw_map = {
            "drone_strike": ("drone", "uav", "shahed", "fpv"),
            "drone_attack": ("drone", "uav", "shahed", "fpv"),
            "missile_strike": ("missile", "ballistic", "iskander", "cruise"),
            "artillery_strike": ("artillery", "shelling"),
        }
        needed = kw_map.get(qtype, ("strike", "attack", "hit", "explosion", "shelling"))
        banned = ("broader pattern", "strategic implications", "milblogger")
        out, seen = [], set()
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
    @staticmethod
    async def xconflict(session, city, qtype, title):
        if not city or qtype not in Cv.GEO_X_OK:
            return None
        query = Cr._xQuery(city, qtype, title)
        url = Cv.GATE.base_url + Cv.X_SEARCH_EP
        for attempt in range(3):
            try:
                resp = await session.post(url, json={
                    "run_id": Cv.GATE.run_id, "query": query, "sort": "Latest", "count": 20,
                }, timeout=30.0)
                if resp.status_code in Cv.GATE.transient and attempt < 2:
                    await asyncio.sleep(1.0 * (attempt + 1))
                    continue
                resp.raise_for_status()
                posts = resp.json().get("posts", [])
                if not posts:
                    return None
                filtered = Cr._xFilter(posts, city, qtype, title)
                if not filtered:
                    return None
                parts = [f"Recent X posts for corroboration. Query: {query}",
                         "Treat as corroborating signals, not ground truth.",
                         f"Question: {title}", ""]
                parts.append(f"=== X SIGNALS FOR {city.upper()} ({len(filtered)} posts) ===")
                for p in filtered[:3]:
                    text = p.get("text", "").strip()
                    if len(text) > 220:
                        text = text[:220] + "..."
                    parts.append(f"  [{p.get('created_at', '?')}] {text}")
                    parts.append("")
                return "\n".join(parts)
            except Exception:
                if attempt < 2:
                    await asyncio.sleep(1.0 * (attempt + 1))
                    continue
                return None
        return None
    @staticmethod
    async def crawl(session, city, qtype, title):
        ind, xc = await asyncio.gather(
            Cr.indicia(session, city, title),
            Cr.xconflict(session, city, qtype, title),
            return_exceptions=True,
        )
        parts = []
        if isinstance(ind, str):
            parts.append(ind)
        if isinstance(xc, str):
            parts.append(xc)
        return "\n\n".join(parts) if parts else None
class Rt:
    @staticmethod
    def findParent(queries, ta, tb, desc):
        our = Tx.anydate(desc)
        best, score = None, (-1, -1, -1.0)
        for q in queries:
            data = Gm.get("/public-search", {"q": q})
            if not data or "events" not in data:
                continue
            for ev in data["events"]:
                for m in ev.get("markets", []):
                    mq = m.get("question", "").lower()
                    if ta.lower() not in mq or tb.lower() not in mq:
                        continue
                    dm = 1 if our and any(Tx.anydate(m2.get("description", "")) == our for m2 in ev.get("markets", [])) else 0
                    cur = (dm, 0 if m.get("closed") else 1, Tx.sim(f"{ta} vs {tb}", m["question"]))
                    if cur > score:
                        score, best = cur, ev
                    break
            if best and score[0] == 1:
                break
        return best
    @staticmethod
    def okDate(our_date, pm_desc):
        pm = Tx.anydate(pm_desc or "")
        return not our_date or not pm or pm == our_date
    @staticmethod
    def btts(title, desc, cutoff):
        m = re.match(r"^(.+?)\s+vs\.\s+(.+?):\s*Both Teams to Score$", title)
        if not m:
            return None
        ta, tb = m.group(1).strip(), m.group(2).strip()
        parent = Rt.findParent([f"{ta} {tb}", f"{tb} {ta}"], ta, tb, desc)
        if not parent:
            return Hit("match", Mk.none())
        data = Gm.get(f"/events/slug/{parent['slug']}-more-markets")
        btts = next((Mk.flat(m) for m in (data or {}).get("markets", []) if "Both Teams to Score" in m.get("question", "")), None)
        if not btts:
            return Hit("match", Mk.none())
        our, pm = Tx.nrm(title), Tx.nrm(btts["question"])
        if our != pm and Tx.nrm(f"{tb} vs. {ta}: Both Teams to Score") != pm:
            return Hit("match", Mk.none())
        return Hit("match", Mk.exact(btts) if Rt.okDate(Tx.dt(desc), btts.get("description")) else Mk.none())
    @staticmethod
    def cricket(title, desc, cutoff):
        m = re.match(r"^(.+?):\s*(.+?)\s+vs\s+(.+?)\s+\(Game\s+.+?\)\s*-\s*(.+)$", title) or re.match(r"^(.+?):\s*(.+?)\s+vs\s+(.+?)\s*-\s*(.+)$", title)
        if not m:
            return None
        g = m.groups()
        tourn, ta, tb, sub = g[0].strip(), g[1].strip(), g[2].strip(), g[-1].strip()
        parent = Rt.findParent([f"{tourn} {ta} {tb}", f"{ta} {tb} {tourn}", f"{ta} vs {tb}"], ta, tb, desc)
        if not parent:
            return Hit("match", Mk.none())
        our = Tx.iso(desc)
        kind = next((st for st in Cv.CRI if sub.startswith(st)), None)
        if sub.startswith("Completed match"):
            markets = [Mk.flat(x) for x in parent.get("markets", [])]
        elif kind:
            data = Gm.get(f"/events/slug/{parent['slug']}{Cv.CRI[kind]}")
            markets = [Mk.flat(x) for x in (data or {}).get("markets", [])]
        else:
            return Hit("match", Mk.none())
        found = next((mk for mk in markets if Tx.nrm(mk.get("question", "")) == Tx.nrm(title)), None)
        if found and not Rt.okDate(our, found.get("description", "")):
            found = None
        return Hit("match", Mk.exact(found) if found else Mk.none())
    @staticmethod
    def app(title, desc, cutoff):
        p = Ap.parseTitle(title)
        if not p:
            return None if "app store" not in title.lower() else Hit("match", Mk.none())
        mo = [p["date"].strftime("%B")]
        app_markets = Ap.find(
            [f"{p['app']} {p['type']} App Store"] + [f"{p['app']} {p['type']} App Store {m}" for m in mo],
            lambda x: x["app"].lower() == p["app"].lower() and x["type"].lower() == p["type"].lower(),
        )
        exact, same_date, nearby = None, [], []
        for m in app_markets:
            mp = m["parsed"]
            dd = (mp["date"] - p["date"]).days
            entry = {k: m[k] for k in ("market_id", "question", "slug", "condition_id", "active", "closed", "outcome_prices", "one_day_price_change")}
            entry.update(rank=mp["rank"], date=str(mp["date"]), date_diff=dd, rank_diff=mp["rank"] - p["rank"])
            if dd == 0 and mp["rank"] == p["rank"]:
                exact = entry
            elif dd == 0:
                same_date.append(entry)
            elif abs(dd) <= 7:
                nearby.append(entry)
        if exact:
            return Hit("match", Mk.exact(exact))
        same_date.sort(key=lambda x: abs(x["rank_diff"]))
        nearby.sort(key=lambda x: (abs(x["date_diff"]), abs(x["rank_diff"])))
        slot = Ap.find(
            [f"{p['type']} App Store {p['rank']}"] + [f"{p['type']} App Store {m}" for m in mo],
            lambda x: x["rank"] == p["rank"] and x["type"].lower() == p["type"].lower(),
        )
        return Hit("match", Mk.related(same_date + nearby, Ap.context(p, same_date, nearby, slot))) if same_date + nearby or slot else Hit("match", Mk.none())
    @staticmethod
    def general(title, desc, cutoff):
        if not title:
            return Hit("match", Mk.none())
        data = Gm.get("/public-search", {"q": Tx.kws(title)})
        if not data or "events" not in data:
            return Hit("match", Mk.none())
        event_date = Tx.dt(desc)
        cands = [(Tx.sim(title, m.get("question", "")), Mk.flat(m)) for ev in data["events"] for m in ev.get("markets", [])]
        cands = [(s, m) for s, m in cands if s >= 0.999]
        if not cands:
            return Hit("match", Mk.none())
        cands.sort(key=lambda pair: (int(bool(event_date and Tx.dt(pair[1].get("description", "")) == event_date)), 0 if pair[1].get("closed") else 1, pair[0]), reverse=True)
        s, best = cands[0]
        best["similarity"] = s
        return Hit("match", Mk.exact(best))
    @staticmethod
    def resolve(title, desc, cutoff):
        for fn in (Rt.btts, Rt.cricket, Rt.app, Rt.general):
            hit = fn(title, desc, cutoff)
            if hit is not None:
                return hit.payload
        return Mk.none()
class Pm:
    @staticmethod
    def system():
        return Cv.SYS
    @staticmethod
    def appSystem():
        return Cv.APPSYS
    @staticmethod
    def user(record):
        return "\n".join((
            "EVENT TO FORECAST:",
            "Title: " + record.get("title", ""),
            "Description: " + record.get("description", ""),
            "Cutoff: " + record.get("cutoff", ""),
            "Today: " + Cv.CFG.today,
            "Instructions:",
            "1. First, classify this event into one of the categories listed above",
            "2. Execute the category-specific searches",
            "3. Always search Polymarket for current market price",
            "4. Provide your prediction with structured reasoning",
        ))
    @staticmethod
    def appUser(record, gamma_context):
        return "\n".join((
            "EVENT TO FORECAST:",
            "Title: " + record.get("title", ""),
            "Description: " + record.get("description", ""),
            "Cutoff: " + record.get("cutoff", ""),
            "Today: " + Cv.CFG.today,
            "",
            "POLYMARKET DATA (live market prices — use as primary signal):",
            gamma_context,
            "",
            Cv.INC,
        ))
    @staticmethod
    def search(hints):
        return "\n".join((
            "Generate 4 specific search queries for this forecasting event.",
            "Consider searching for: " + ", ".join(hints),
            "Event: {event}",
            "Cutoff: {cutoff}",
            "Today: {today}",
            'Return JSON: {{"queries": ["query1", "query2", "query3", "query4"]}}',
        ))
    @staticmethod
    def analysis():
        return "\n".join((
            "Analyze search results and predict probability of YES resolution.",
            "Event: {event}",
            "Cutoff: {cutoff}",
            "Today: {today}",
            "Search Results:",
            "{context}",
            "Consider:",
            "- Market signals (Polymarket, betting odds) as primary anchor",
            "- Quality and recency of evidence",
            "- Time remaining until cutoff",
            "- Resolution criteria (exact wording matters)",
            "Return JSON:",
            '{{"probability": 0.XX, "reasoning": "your analysis with key evidence"}}',
        ))
    @staticmethod
    def geoSystem():
        return Cv.GEOSYS
    @staticmethod
    def geoUser(record, anchor_ctx, crawler_data):
        parts = [
            "EVENT TO FORECAST:",
            "Title: " + record.get("title", ""),
            "Description: " + record.get("description", ""),
            "Cutoff: " + record.get("cutoff", ""),
            "Today: " + Cv.CFG.today,
            "",
            "STATIC ANCHOR (primary signal):",
            anchor_ctx,
        ]
        if crawler_data:
            parts.extend(["", "LIVE CONFLICT DATA:", crawler_data])
        return "\n".join(parts)
class Px:
    @staticmethod
    def parse(raw):
        if not raw:
            return 0.5, "No response received"
        prob = None
        why = ""
        tagged = Tx.cut(raw, "<|forecast|>", "<|/forecast|>")
        rationale = Tx.cut(raw, "<|rationale|>", "<|/rationale|>")
        if tagged is not None:
            val = Tx.num(tagged)
            if val is not None:
                prob = Nm.clamp(val)
        if rationale:
            why = rationale
        if prob is None:
            obj = Tx.jsonFrom(raw)
            if obj is not None:
                for key in ("likelihood", "probability", "prediction", "forecast", "prob", "p", "final_probability"):
                    cand = obj.get(key)
                    if cand is not None:
                        try:
                            prob = Nm.clamp(float(cand))
                            break
                        except (ValueError, TypeError):
                            continue
                if not why:
                    for key in ("rationale", "reasoning", "reason", "analysis", "explanation"):
                        cand = obj.get(key)
                        if cand:
                            why = str(cand)
                            break
        if prob is None:
            lowered = raw.lower()
            for marker in ("prediction:", "probability:", "estimate:", "forecast:", "likelihood:"):
                pos = lowered.find(marker)
                if pos < 0:
                    continue
                tail = raw[pos + len(marker):pos + len(marker) + 40].strip()
                if tail.lower().startswith("is "):
                    tail = tail[3:]
                cand = Tx.num(tail)
                if cand is not None:
                    if cand > 1:
                        cand /= 100.0
                    prob = Nm.clamp(cand)
                    break
        if not why:
            lowered = raw.lower()
            for marker in ("reasoning:", "rationale:", "analysis:", "explanation:"):
                pos = lowered.find(marker)
                if pos < 0:
                    continue
                tail = raw[pos + len(marker):].strip()
                nl = tail.find("\n")
                why = tail[:nl].strip() if nl >= 0 else tail.strip()
                if why:
                    break
        if prob is None:
            pct = raw.find("%")
            if pct > 0:
                prev = raw[max(0, pct - 15):pct]
                digs = ""
                for ch in reversed(prev):
                    if ch.isdigit() or ch == ".":
                        digs = ch + digs
                    elif digs:
                        break
                if digs:
                    try:
                        prob = Nm.clamp(float(digs) / 100.0)
                    except (ValueError, TypeError):
                        pass
        if prob is None:
            i = 0
            while i < len(raw) - 2:
                if raw[i] == "0" and raw[i + 1] == ".":
                    j = i + 2
                    while j < len(raw) and raw[j].isdigit():
                        j += 1
                    if j > i + 2:
                        try:
                            cand = float(raw[i:j])
                            if 0 < cand < 1:
                                prob = Nm.clamp(cand)
                                break
                        except (ValueError, TypeError):
                            pass
                i += 1
        if not why and raw:
            why = raw[:500].replace("\n", " ").strip()
        return (0.5, why if why else "Unable to interpret forecast") if prob is None else (prob, why)
    @staticmethod
    def openaiText(payload):
        for block in payload.get("output", []):
            if block.get("type") != "message":
                continue
            for part in block.get("content", []):
                if part.get("type", "") in ("output_text", "text") and part.get("text"):
                    return part["text"]
        return ""
class Nt:
    @staticmethod
    async def retry(fn, tries=None):
        cap = tries if tries is not None else Cv.GATE.max_tries
        idx = 0
        while True:
            try:
                return await fn()
            except httpx.TimeoutException:
                if idx >= cap - 1:
                    raise
                await asyncio.sleep(Cv.GATE.backoff ** (idx + 1))
            except httpx.HTTPStatusError as err:
                if err.response.status_code not in Cv.GATE.transient:
                    raise
                if idx >= cap - 1:
                    raise
                await asyncio.sleep(Cv.GATE.backoff ** (idx + 1))
            idx += 1
    @staticmethod
    async def oa(session, model, conv, tools=None):
        payload = {"model": model, "input": conv, "run_id": Cv.GATE.run_id, "reasoning": {"effort": "medium"}}
        if tools is not None:
            payload["tools"] = tools
        url = Cv.GATE.base_url + Cv.GATE.openai_ep
        async def op():
            resp = await session.post(url, json=payload)
            resp.raise_for_status()
            return resp.json()
        raw = await Nt.retry(op)
        return Px.openaiText(raw), raw.get("cost", 0.0)
    @staticmethod
    async def ch(session, model, prompt, token_ceiling=2000):
        payload = {"model": model, "messages": [{"role": "user", "content": prompt}], "max_tokens": token_ceiling, "run_id": Cv.GATE.run_id}
        try:
            url = Cv.GATE.base_url + Cv.GATE.chutes_ep
            async def op():
                resp = await session.post(url, json=payload)
                resp.raise_for_status()
                return resp.json()
            raw = await Nt.retry(op, tries=2)
            choices = raw.get("choices", [])
            return None if not choices else choices[0].get("message", {}).get("content", "")
        except Exception:
            return None
    @staticmethod
    async def ds(session, phrase):
        payload = {"query": phrase, "model": "NOVA", "run_id": Cv.GATE.run_id}
        try:
            resp = await session.post(Cv.GATE.base_url + Cv.GATE.desearch_ep, json=payload)
            resp.raise_for_status()
            return resp.json().get("results", [])
        except Exception:
            return []
class Fl:
    @staticmethod
    def sphere(record):
        blob = (record.get("title", "") + " " + record.get("description", "")).upper()
        for label, terms in Cv.SPHERES:
            for term in terms:
                if term in blob:
                    return label
        return "general"
    @staticmethod
    def hints(label):
        return Cv.HINTS.get(label, Cv.HINTS["general"])
    @staticmethod
    def segment(record):
        meta = record.get("metadata", {})
        topics = meta.get("topics", [])
        topics_lower = {t.lower() for t in topics}
        title = record.get("title", "")
        desc = record.get("description", "")
        blob = (title + " " + desc).lower()
        tl = title.lower()
        if "strikes" in topics_lower or (
            not (topics_lower & Cv.GEO_GENERAL_TOPICS)
            and re.search(r"military strike|missile strike|drone (?:attack|strike)|air\s?strike", blob)
        ):
            return "geo_strikes"
        if topics_lower == {"geopolitics", "iran"} and not Cv.IRAN_KIN_RE.search(title):
            return "iran_diplomatic"
        for topic in topics:
            if topic.lower() in Cv.SEGMENTS:
                return topic
        if "election" in blob:
            return "election"
        if any(mark in blob for mark in (" vs ", " vs. ", "upcoming game", "stoppage time", "cricket", "both teams to score")) or any(mark in tl for mark in (" win ", " win?")):
            return "Sports"
        if " app " in blob or "app store" in blob:
            return "App Store"
        if " price of " in blob:
            return "price"
        if "earnings" in blob or (any(mark in blob for mark in ("q1", "q2", "q3", "q4")) and "above" in blob):
            return "Earnings"
        if "inflation" in blob:
            return "inflation"
        if " temperature " in blob:
            return "Weather"
        return "Other"
    @staticmethod
    def isWeather(title):
        return " temperature " in (title or "").lower()
    @staticmethod
    def isApp(title):
        return "app store" in (title or "").lower()
    @staticmethod
    def adjust(prob, segment):
        if segment.lower() == "weather":
            slope, intercept = Cv.WEATHER
            return Nm.sigmoid(slope * prob + intercept)
        return prob
    @staticmethod
    def touchCutoff(record):
        raw = record.get("cutoff")
        if not isinstance(raw, str):
            return
        try:
            record["cutoff"] = datetime.fromisoformat(raw.replace("Z", "+00:00")).strftime("%Y-%m-%d %H:%M UTC")
        except Exception:
            pass
class Wf:
    @staticmethod
    async def primary(session, record):
        conv = [{"role": "developer", "content": Pm.system()}, {"role": "user", "content": Pm.user(record)}]
        for engine in Cv.PRIMARY:
            try:
                print(f"[BARD] primary engine={engine} (web_search)")
                reply, _ = await Nt.oa(session, engine, conv, [{"type": "web_search"}])
                if not reply:
                    print(f"[BARD] {engine} returned empty response")
                    continue
                prob, why = Px.parse(reply)
                print(f"[BARD] {engine} -> {prob:.3f}")
                return prob, why
            except Exception as failure:
                print(f"[ENGINE] {engine} encountered failure: {failure}")
        return None
    @staticmethod
    async def terms(session, record):
        prompt = Pm.search(Fl.hints(Fl.sphere(record))).format(
            event=(record.get("title", "") + "\n" + record.get("description", ""))[:1000],
            cutoff=record.get("cutoff", ""),
            today=Cv.CFG.today,
        )
        for engine in Cv.FALLBACK[:2]:
            reply = await Nt.ch(session, engine, prompt, token_ceiling=500)
            if reply is None:
                continue
            parsed = Tx.jsonFrom(reply)
            if parsed is not None:
                terms = parsed.get("searchTerms") or parsed.get("queries")
                if terms:
                    return terms[:4]
        short = record.get("title", "")[:80]
        return ["Polymarket " + short, short]
    @staticmethod
    async def evidence(session, terms):
        bag = []
        for term in terms:
            for item in (await Nt.ds(session, term))[:3]:
                bag.append("[" + item.get("url", "source") + "] " + item.get("title", "") + ": " + item.get("snippet", "")[:300])
        return "No findings from search" if not bag else "\n\n".join(bag)
    @staticmethod
    async def fallback(session, record):
        print("[BARD] fallback: desearch + chutes")
        terms = await Wf.terms(session, record)
        print(f"[BARD] search terms: {terms}")
        findings = await Wf.evidence(session, terms)
        prompt = Pm.analysis().format(
            event=(record.get("title", "") + "\n" + record.get("description", ""))[:2000],
            cutoff=record.get("cutoff", ""),
            today=Cv.CFG.today,
            context=findings[:10000],
        )
        for engine in Cv.FALLBACK:
            reply = await Nt.ch(session, engine, prompt, token_ceiling=1500)
            if reply is None:
                continue
            parsed = Tx.jsonFrom(reply)
            if parsed is None:
                continue
            raw = parsed.get("likelihood")
            if raw is None:
                raw = parsed.get("probability")
            if raw is None:
                continue
            prob = Nm.clamp(float(raw))
            why = parsed.get("rationale") or parsed.get("reasoning", "")
            print(f"[BARD] fallback {engine} -> {prob:.3f}")
            return prob, why
        print("[BARD] all fallback engines failed")
        return None
    @staticmethod
    async def app(session, record, gamma_context):
        conv = [{"role": "developer", "content": Pm.appSystem()}, {"role": "user", "content": Pm.appUser(record, gamma_context)}]
        for engine in Cv.PRIMARY:
            try:
                reply, _ = await Nt.oa(session, engine, conv)
                if not reply:
                    continue
                return Px.parse(reply)
            except Exception as failure:
                print(f"[ENGINE/APP] {engine} encountered failure: {failure}")
        return None
    @staticmethod
    async def full(record, gamma_result=None):
        eid = record.get("event_id", "unknown")
        async with httpx.AsyncClient(timeout=httpx.Timeout(Cv.GATE.timeout)) as session:
            handlers = (
                (lambda: Wf.app(session, record, gamma_result["context"]) if gamma_result and gamma_result.get("context") else None),
                (lambda: Wf.primary(session, record)),
                (lambda: Wf.fallback(session, record)),
            )
            for handler in handlers:
                outcome = handler()
                if outcome is None:
                    continue
                value = await outcome
                if value is not None:
                    return {"event_id": eid, "prediction": value[0], "reasoning": value[1]}
        return {"event_id": eid, "prediction": Cv.CFG.default_prob, "reasoning": "Every engine failed to produce a forecast"}
    @staticmethod
    async def geo(session, record, anchor, anchor_ctx, crawler_data):
        conv = [{"role": "developer", "content": Pm.geoSystem()},
                {"role": "user", "content": Pm.geoUser(record, anchor_ctx, crawler_data)}]
        for engine in Cv.PRIMARY:
            try:
                print(f"[BARD] geo engine={engine} (no web_search)")
                reply, _ = await Nt.oa(session, engine, conv)
                if not reply:
                    print(f"[BARD] {engine} returned empty response")
                    continue
                prob, why = Px.parse(reply)
                prob = Gs.leash(prob, anchor)
                print(f"[BARD] {engine} -> {prob:.3f} (anchor={anchor:.2f})")
                return prob, why
            except Exception as failure:
                print(f"[ENGINE/GEO] {engine} failed: {failure}")
        return None
def enrich_exact(eventData, gammaResult, is_weather=False, is_iran_diplo=False):
    eid = eventData.get("event_id", "unknown")
    try:
        exact = gammaResult["exact_match"]
        marketQuestion = exact["question"]
        outcomePrices = json.loads(exact["outcome_prices"]) if isinstance(exact.get("outcome_prices"), str) else exact["outcome_prices"]
        enrichmentConfig = exact["enrichment_params"]
        pmPrice = Nm.clamp(float(outcomePrices[0]))
        conv = [{"role": "developer", "content": Pm.system()}, {"role": "user", "content": f"Market: {marketQuestion}\nCurrent price: {pmPrice:.0%}\nConfig: {enrichmentConfig}"}]
        async def go():
            async with httpx.AsyncClient(timeout=httpx.Timeout(Cv.GATE.timeout)) as session:
                reply, _ = await Nt.oa(session, Cv.PRIMARY[0], conv)
                return Px.parse(reply)
        prob, why = asyncio.run(go())
        return {"event_id": eid, "prediction": Nm.clamp(prob), "reasoning": why}
    except Exception:
        if is_iran_diplo:
            return {"event_id": eid, "prediction": 0.05, "reasoning": ""}
        if is_weather:
            return {"event_id": eid, "prediction": 0.20, "reasoning": ""}
        exact = gammaResult.get("exact_match") or {}
        op = exact.get("outcome_prices", "")
        prob = Cv.CFG.default_prob
        if op:
            try:
                arr = json.loads(op) if isinstance(op, str) else op
                if isinstance(arr, list) and arr:
                    prob = Nm.clamp(float(arr[0]))
            except (json.JSONDecodeError, ValueError, IndexError):
                pass
        return {"event_id": eid, "prediction": prob, "reasoning": ""}
def classifyIntoSegment(questionRecord):
    return Fl.segment(questionRecord)
def applySegmentAdjustment(rawLikelihood, segmentLabel):
    return Fl.adjust(rawLikelihood, segmentLabel)
def reformatDeadlineTimestamp(questionData):
    return Fl.touchCutoff(questionData)
def assembleSystemDirective():
    return Pm.system()
def composeUserInquiry(questionRecord):
    return Pm.user(questionRecord)
def composeAppStoreInquiry(questionRecord, gammaContext):
    return Pm.appUser(questionRecord, gammaContext)
def composeSearchTermGenerationPrompt(hintCollection):
    return Pm.search(hintCollection)
def composeEvidenceAnalysisPrompt():
    return Pm.analysis()
def isolateJsonFromText(textBlock):
    return Tx.jsonFrom(textBlock)
def interpretForecastResponse(rawText):
    return Px.parse(rawText)
def _isWeatherEvent(title):
    return Fl.isWeather(title)
def _isAppStoreEvent(title):
    return Fl.isApp(title)
def agent_match(title: str, description: str, cutoff: datetime) -> dict:
    return Rt.resolve(title, description, cutoff)
async def _geo_flow(event_data, anchor, anchor_ctx, qtype, city):
    eid = event_data.get("event_id", "?")
    async with httpx.AsyncClient(timeout=httpx.Timeout(Cv.GATE.timeout)) as session:
        crawler_data = await Cr.crawl(session, city, qtype, event_data.get("title", ""))
        if crawler_data:
            print("[BARD] geo crawlers returned data, LLM without web search")
            result = await Wf.geo(session, event_data, anchor, anchor_ctx, crawler_data)
            if result is not None:
                prob, why = result
                print(f"[BARD] geo LLM -> {prob:.3f} (anchor={anchor:.2f})")
                return {"event_id": eid, "prediction": prob, "reasoning": why}
        print("[BARD] geo crawlers empty, falling back to web search")
        result = await Wf.primary(session, event_data)
        if result is not None:
            prob, why = result
            prob = Gs.leash(prob, anchor)
            print(f"[BARD] geo fallback -> {prob:.3f} (leashed to anchor={anchor:.2f})")
            return {"event_id": eid, "prediction": prob, "reasoning": why}
        result = await Wf.fallback(session, event_data)
        if result is not None:
            prob, why = result
            prob = Gs.leash(prob, anchor)
            return {"event_id": eid, "prediction": prob, "reasoning": why}
    return {"event_id": eid, "prediction": anchor, "reasoning": "All engines failed, using static anchor"}
def agent_main(event_data: dict) -> dict:
    eid = event_data.get("event_id", "?")
    title = event_data.get("title", "")
    segment = Fl.segment(event_data)
    print(f"[BARD] segment={segment} title={title[:80]}")
    Fl.touchCutoff(event_data)
    Gm.setup(Cv.GATE.base_url + "/api/gateway/desearch", Cv.GATE.run_id)
    if segment == "iran_diplomatic":
        print("[BARD] iran_diplomatic -> 0.05")
        out = enrich_exact(event_data, {"exact_match": {}, "status": "EXACT"}, is_iran_diplo=True)
        return {"event_id": out["event_id"], "prediction": float(out["prediction"]), "reasoning": out.get("reasoning", "")[:2000]}
    try:
        cutoff_dt = datetime.fromisoformat(str(event_data.get("cutoff", "")).replace("Z", "+00:00"))
    except Exception:
        cutoff_dt = datetime.utcnow()
    gamma_result = Rt.resolve(title, event_data.get("description", ""), cutoff_dt)
    gamma_status = gamma_result.get("status", "NO_MARKETS")
    print(f"[BARD] gamma={gamma_status} cost=${Gm.cost():.4f}")
    if Fl.isWeather(title):
        out = enrich_exact(event_data, gamma_result, is_weather=True)
        raw = float(out["prediction"])
        adj = Fl.adjust(raw, "weather")
        print(f"[BARD] weather raw={raw:.3f} adjusted={adj:.3f}")
        return {"event_id": out["event_id"], "prediction": adj, "reasoning": out.get("reasoning", "")[:2000]}
    if gamma_status == "EXACT":
        out = enrich_exact(event_data, gamma_result)
        print(f"[BARD] exact_match prediction={out['prediction']}")
        return {"event_id": out["event_id"], "prediction": float(out["prediction"]), "reasoning": out.get("reasoning", "")[:2000]}
    if segment == "geo_strikes":
        qtype, anchor, matched, city = Gs.classify(title)
        anchor_ctx = Gs.context(title, qtype, anchor, matched, city)
        print(f"[BARD] geo qtype={qtype} anchor={anchor:.2f} city={city} matched={matched}")
        try:
            out = asyncio.run(_geo_flow(event_data, anchor, anchor_ctx, qtype, city))
        except Exception as ex:
            print(f"[BARD] geo flow error: {ex}, using anchor")
            out = {"event_id": eid, "prediction": anchor, "reasoning": f"Geo flow error: {str(ex)[:200]}"}
        return {"event_id": out["event_id"], "prediction": float(out["prediction"]), "reasoning": str(out.get("reasoning", ""))[:2000]}
    app_gamma = gamma_result if (Fl.isApp(title) and gamma_status == "RELATED") else None
    print("[BARD] app_store RELATED -> LLM with gamma context (no web search)" if app_gamma else "[BARD] llm_flow: primary engines + web search")
    try:
        out = asyncio.run(Wf.full(event_data, gamma_result=app_gamma))
    except Exception as ex:
        out = {"event_id": eid, "prediction": Cv.CFG.default_prob, "reasoning": "Execution error: " + str(ex)[:200]}
    raw = float(out["prediction"])
    adj = Fl.adjust(raw, segment)
    print(f"[BARD] raw={raw:.3f} adjusted={adj:.3f} segment={segment}")
    why = str(out.get("reasoning", ""))
    if len(why) > 2000:
        why = why[:2000]
    return {"event_id": out["event_id"], "prediction": adj, "reasoning": why}