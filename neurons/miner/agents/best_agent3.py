import os
import re
import math
import json
import time
import asyncio
import httpx
from uuid import uuid4
from collections import defaultdict
from datetime import datetime


WORLD = {
    "gamma": {
        "base": "https://gamma-api.polymarket.com",
        "gateway": None,
        "run": None,
        "unit_cost": 0.0005,
        "spent": 0.0,
    },
    "gateway": {
        "baseUrl": os.getenv("SANDBOX_PROXY_URL", "http://sandbox_proxy"),
        "executionId": os.getenv("RUN_ID") or str(uuid4()),
        "paths": (
            ("openai", "/api/gateway/openai/responses"),
            ("chutes", "/api/gateway/chutes/chat/completions"),
            ("desearch", "/api/gateway/desearch/search"),
        ),
        "retry": (4, 2.0, 180.0, (429, 500, 502, 503)),
    },
    "engines": (
        ("primary", ("gpt-5-mini",)),
        ("fallback", ("Qwen/Qwen3-235B-A22B-Instruct-2507", "openai/gpt-oss-120b")),
    ),
    "limits": (0.35, 1e-10, 500.0),
    "today": datetime.utcnow().strftime("%Y-%m-%d"),
    "months": (
        ("january", 1), ("february", 2), ("march", 3), ("april", 4),
        ("may", 5), ("june", 6), ("july", 7), ("august", 8),
        ("september", 9), ("october", 10), ("november", 11), ("december", 12),
    ),
    "stop": frozenset({
        "will", "the", "be", "a", "an", "in", "on", "of", "by", "to", "and",
        "or", "for", "at", "is", "it", "its", "from", "that", "this", "with",
        "as", "are", "was", "end", "between", "than", "least", "more", "less",
    }),
    "sphere": (
        ("athletics", frozenset({
            "MATCH", "GAME", "WIN", "VS",
            "CHAMPIONSHIP", "LEAGUE", "CUP",
            "PLAYOFF", "GOAL", "SCORE",
        })),
        ("governance", frozenset({
            "ELECTION", "VOTE", "POLL", "PRESIDENT",
            "GOVERNOR", "SENATOR", "MAYOR", "TARIFF",
            "SANCTION", "WAR", "TREATY",
        })),
        ("financial", frozenset({
            "RATE", "FED", "GDP", "INFLATION",
            "BITCOIN", "CRYPTO", "PRICE", "MARKET",
            "$", "STOCK",
        })),
        ("technology", frozenset({
            "LAUNCH", "RELEASE", "APP", "SOFTWARE",
            "UPDATE", "SHIP", "ANNOUNCE",
        })),
        ("showbusiness", frozenset({
            "MOVIE", "FILM", "OSCAR", "GRAMMY",
            "EMMY", "ALBUM", "BOX OFFICE", "AWARD",
        })),
    ),
    "hints": {
        "athletics": ("betting odds", "injuries", "recent form", "head-to-head", "standings"),
        "governance": ("Polymarket", "polling", "official statement", "Reuters AP"),
        "financial": ("FedWatch", "central bank", "market expectations", "economic data"),
        "technology": ("official blog", "press release", "SEC filing", "launch date"),
        "showbusiness": ("box office", "reviews", "awards predictions", "release date"),
        "general": ("Polymarket", "recent news", "official source"),
    },
    "segments": frozenset({"sports", "app store", "weather", "earnings", "election", "inflation", "price"}),
    "weather_adjust": (0.15, -1.386),
    "cricket_slugs": (
        ("Most Sixes", "-most-sixes"),
        ("Toss Match Double", "-toss-match-double"),
        ("Team Top Batter", "-team-top-batter"),
        ("Most Fours", "-most-fours"),
    ),
}


PROMPTS = {
    "incumbent": (
        "### App Store priors (updated Mar 16, 2026)",
        "Use live chart position as primary evidence.",
        "Use the table below only as a prior.",
        "If live data shows the app is NOT in top 100, treat that as strong evidence for NO.",
        "If an app is already at the target rank, that is strong evidence for YES.",
        'Use "Current prior" more than "Long-run support".',
        "Prior tier: primary = strongest prior for this rank, secondary = weaker but real contender, tertiary = low-confidence fallback.",
        "",
        "Free Apps:",
        "| Rank | App             | Prior tier | Current prior | Long-run support |",
        "|------|-----------------|------------|---------------|------------------|",
        "| #1   | ChatGPT         | primary    | 71%           | 77%              |",
        "| #1   | Claude          | secondary  | 45%           | 45%              |",
        "| #2   | Claude          | primary    | 50%           | 50%              |",
        "| #2   | ChatGPT         | secondary  | 28%           | 22%              |",
        "| #2   | Freecash        | tertiary   | 30%           | 40%              |",
        "| #3   | Google Gemini   | primary    | 54%           | 36%              |",
        "| #3   | Threads         | secondary  | 18%           | 33%              |",
        "| #4   | Threads         | primary    | 28%           | 38%              |",
        "| #4   | Google Gemini   | primary    | 24%           | 22%              |",
        "| #4   | Freecash        | tertiary   | 17%           | 21%              |",
        "",
        "Paid Apps:",
        "| Rank | App                     | Prior tier | Current prior | Long-run support |",
        "|------|-------------------------|------------|---------------|------------------|",
        "| #1   | Shadowrocket            | primary    | 91%           | 94%              |",
        "| #2   | HotSchedules            | primary    | 92%           | 96%              |",
        "| #3   | AnkiMobile Flashcards   | primary    | 69%           | 75%              |",
        "| #3   | Procreate Pocket        | secondary  | 13%           | 12%              |",
        "| #4   | Procreate Pocket        | primary    | 73%           | 78%              |",
        "| #4   | AnkiMobile Flashcards   | secondary  | 23%           | 17%              |",
        "",
        "Base rates for non-incumbents:",
        "Free: #1=20% | #2=15% | #3=14% | #4=17%",
        "Paid: #1=20% | #2=23% | #3=20% | #4=19%",
    ),
    "forecast_system": (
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
    ),
    "app_system": (
        "You are an expert forecaster for prediction markets. Estimate P(YES) for app store ranking events.",
        "All relevant data is provided in the prompt — do not search the web.",
        "ANALYSIS PRINCIPLES:",
        "- Live chart position is the strongest signal — if an app is already at target rank, P(YES) is very high",
        "- If an app is NOT in top 100, P(YES) is very low",
        "- Use incumbent win rates as base rate priors",
        "- Polymarket data (when available) provides additional market signal",
        "- Consider time until cutoff (more time = more uncertainty)",
        "- Resolution criteria are literal — read exact wording carefully",
        "- Range: never return exactly 0 or 1, use [0.01, 0.99]",
        "OUTPUT FORMAT:",
        "PREDICTION: [0.01-0.99]",
        "REASONING: [Key evidence, market signal if found, main uncertainties, 3-5 sentences]",
    ),
}


def _prompt(name):
    return "\n".join(PROMPTS[name])


INCUMBENT_CONTEXT = _prompt("incumbent")
FORECASTER_SYSTEM = _prompt("forecast_system")
APP_STORE_SYSTEM = _prompt("app_system")


def _path(which):
    for key, value in WORLD["gateway"]["paths"]:
        if key == which:
            return value
    return ""


def _primary_models():
    for key, value in WORLD["engines"]:
        if key == "primary":
            return value
    return ()


def _fallback_models():
    for key, value in WORLD["engines"]:
        if key == "fallback":
            return value
    return ()


def _default_probability():
    return WORLD["limits"][0]


def _safe_epsilon():
    return WORLD["limits"][1]


def _sigmoid_limit():
    return WORLD["limits"][2]


def _clamp(rawValue, floor=0.01, ceiling=0.99):
    if rawValue < floor:
        return floor
    if rawValue > ceiling:
        return ceiling
    return rawValue


def _sigmoid(rawValue):
    bounded = max(-_sigmoid_limit(), min(_sigmoid_limit(), rawValue))
    return 1.0 / (1.0 + math.exp(-bounded))


def computeLogOdds(likelihoodValue):
    safeVal = max(_safe_epsilon(), min(1 - _safe_epsilon(), likelihoodValue))
    return math.log(safeVal / (1 - safeVal))


def computeNegativeLogSurvival(likelihoodValue):
    safeVal = max(_safe_epsilon(), min(1 - _safe_epsilon(), likelihoodValue))
    return -math.log(1 - safeVal)


def _monthNumber(label):
    for name, index in WORLD["months"]:
        if name == label.lower():
            return index
    return None


def _normalizeWords(text):
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s]", "", text.lower().strip()))


def _keywordQuery(title):
    cleaned = re.sub(r"[^\w\s-]", " ", title)
    words = [part for part in cleaned.lower().split() if part not in WORLD["stop"] and len(part) > 1]
    return " ".join(words[:8])


def _wordScore(left, right):
    a = set(re.findall(r"[a-z0-9]+", left.lower()))
    b = set(re.findall(r"[a-z0-9]+", right.lower()))
    return len(a & b) / len(a | b) if a and b else 0.0


def _gammaSetup(gatewayUrl, runId):
    WORLD["gamma"]["gateway"] = gatewayUrl.rstrip("/")
    WORLD["gamma"]["run"] = runId
    WORLD["gamma"]["spent"] = 0.0


def _gammaCost():
    return WORLD["gamma"]["spent"]


def _gammaFetch(url):
    for attempt in range(3):
        try:
            resp = httpx.post(
                f"{WORLD['gamma']['gateway']}/web/crawl",
                json={"url": url, "run_id": WORLD["gamma"]["run"]},
                timeout=30.0,
            )
            if resp.status_code in (429, 500, 502, 503) and attempt < 2:
                time.sleep(1.0 * (attempt + 1))
                continue
            resp.raise_for_status()
            packet = resp.json()
            fee = packet.get("cost", WORLD["gamma"]["unit_cost"])
            if isinstance(fee, (int, float)) and fee > 0:
                WORLD["gamma"]["spent"] += fee
            payload = packet.get("content", "")
            if not payload:
                return None
            return json.loads(payload) if isinstance(payload, str) else payload
        except Exception:
            if attempt < 2:
                time.sleep(1.0 * (attempt + 1))
                continue
            return None
    return None


def _gamma(pathPart, params=None):
    url = WORLD["gamma"]["base"] + pathPart
    if params:
        url += "?" + "&".join(f"{k}={v}" for k, v in sorted(params.items()))
    return _gammaFetch(url)


def _marketShape(source):
    return {
        "market_id": source.get("id"),
        "question": source.get("question"),
        "slug": source.get("slug"),
        "condition_id": source.get("conditionId"),
        "active": source.get("active"),
        "closed": source.get("closed"),
        "description": source.get("description", ""),
        "end_date": source.get("endDate", ""),
        "outcome_prices": source.get("outcomePrices", ""),
        "one_day_price_change": source.get("oneDayPriceChange"),
    }


def _yesScore(outcomeBlob):
    if not outcomeBlob:
        return None
    try:
        parsed = json.loads(outcomeBlob) if isinstance(outcomeBlob, str) else outcomeBlob
        return float(parsed[0]) if isinstance(parsed, list) and parsed else None
    except (json.JSONDecodeError, ValueError, IndexError):
        return None


def _showYes(outcomeBlob):
    value = _yesScore(outcomeBlob)
    if value is None:
        return "?"
    if value < 0.01:
        return "<1%"
    if value > 0.99:
        return ">99%"
    return f"{value:.0%}"


def _showPct(value):
    if value < 0.005:
        return "<1%"
    if value > 0.995:
        return ">99%"
    return f"{value:.0%}"


def _descDate(description):
    if not description:
        return None
    hit = re.search(r"scheduled for (\w+ \d+ \d{4})", description)
    return hit.group(1) if hit else None


def _isoDate(description):
    if not description:
        return None
    hit = re.search(r"scheduled for (\d{4}-\d{2}-\d{2})", description)
    return hit.group(1) if hit else None


def _anyDate(description):
    return _isoDate(description) or _descDate(description)


def _parseMonthDay(label):
    parts = label.split()
    monthId = _monthNumber(parts[0]) if parts else None
    if not monthId:
        return None
    try:
        return datetime(2026, monthId, int(parts[1])).date()
    except (ValueError, IndexError):
        return None


def _sameDateOrUnknown(localDate, remoteDescription):
    remoteDate = _anyDate(remoteDescription or "")
    return not localDate or not remoteDate or localDate == remoteDate


def _nothing():
    return {"status": "NO_MARKETS", "exact_match": None, "related_markets": [], "context": None}


def _exact(item):
    return {"status": "EXACT", "exact_match": item, "related_markets": [], "context": None}


def _related(items, context):
    return {"status": "RELATED", "exact_match": None, "related_markets": items, "context": context}


def _findParent(searchTerms, leftTeam, rightTeam, description):
    ourDate = _anyDate(description)
    winner = None
    best = (-1, -1, -1.0)
    for searchTerm in searchTerms:
        payload = _gamma("/public-search", {"q": searchTerm})
        if not payload or "events" not in payload:
            continue
        for eventRow in payload["events"]:
            for marketRow in eventRow.get("markets", []):
                lowered = marketRow.get("question", "").lower()
                if leftTeam.lower() not in lowered or rightTeam.lower() not in lowered:
                    continue
                sameDay = 1 if ourDate and any(_anyDate(peer.get("description", "")) == ourDate for peer in eventRow.get("markets", [])) else 0
                score = (sameDay, 0 if marketRow.get("closed") else 1, _wordScore(f"{leftTeam} vs {rightTeam}", marketRow["question"]))
                if score > best:
                    best, winner = score, eventRow
                break
        if winner and best[0] == 1:
            break
    return winner


def _matchBtts(titleText, descriptionText, cutoffValue):
    hit = re.match(r"^(.+?)\s+vs\.\s+(.+?):\s*Both Teams to Score$", titleText)
    if not hit:
        return None
    leftTeam, rightTeam = hit.group(1).strip(), hit.group(2).strip()
    parent = _findParent([f"{leftTeam} {rightTeam}", f"{rightTeam} {leftTeam}"], leftTeam, rightTeam, descriptionText)
    if not parent:
        return _nothing()
    detail = _gamma(f"/events/slug/{parent['slug']}-more-markets")
    found = next((_marketShape(m) for m in (detail or {}).get("markets", []) if "Both Teams to Score" in m.get("question", "")), None)
    if not found:
        return _nothing()
    ourNorm = _normalizeWords(titleText)
    pmNorm = _normalizeWords(found["question"])
    if ourNorm != pmNorm and _normalizeWords(f"{rightTeam} vs. {leftTeam}: Both Teams to Score") != pmNorm:
        return _nothing()
    return _exact(found) if _sameDateOrUnknown(_descDate(descriptionText), found.get("description")) else _nothing()


def _cricketSubType(subTitle):
    for prefix, suffix in WORLD["cricket_slugs"]:
        if subTitle.startswith(prefix):
            return prefix, suffix
    return None, None


def _matchCricket(titleText, descriptionText, cutoffValue):
    hit = re.match(r"^(.+?):\s*(.+?)\s+vs\s+(.+?)\s+\(Game\s+.+?\)\s*-\s*(.+)$", titleText)
    if not hit:
        hit = re.match(r"^(.+?):\s*(.+?)\s+vs\s+(.+?)\s*-\s*(.+)$", titleText)
    if not hit:
        return None
    groups = hit.groups()
    tournament, leftTeam, rightTeam, subTitle = groups[0].strip(), groups[1].strip(), groups[2].strip(), groups[-1].strip()
    parent = _findParent([f"{tournament} {leftTeam} {rightTeam}", f"{leftTeam} {rightTeam} {tournament}", f"{leftTeam} vs {rightTeam}"], leftTeam, rightTeam, descriptionText)
    if not parent:
        return _nothing()
    ourDate = _isoDate(descriptionText)
    subtypeName, subtypeSlug = _cricketSubType(subTitle)
    if subTitle.startswith("Completed match"):
        options = [_marketShape(m) for m in parent.get("markets", [])]
    elif subtypeName:
        detail = _gamma(f"/events/slug/{parent['slug']}{subtypeSlug}")
        options = [_marketShape(m) for m in (detail or {}).get("markets", [])]
    else:
        return _nothing()
    wanted = _normalizeWords(titleText)
    found = next((m for m in options if _normalizeWords(m.get("question", "")) == wanted), None)
    if found and not _sameDateOrUnknown(ourDate, found.get("description", "")):
        found = None
    return _exact(found) if found else _nothing()


def _appBits(questionTitle):
    hit = re.search(
        r"Will (.+?) be (?:the )?#(\d+) (Free|Paid) [Aa]pp in the US (?:iPhone |Apple )?App Store on (\w+ \d+)",
        questionTitle,
        re.I,
    )
    if not hit:
        return None
    appName, rankText, bucketType, dateText = hit.groups()
    parsedDate = _parseMonthDay(dateText)
    if not parsedDate:
        return None
    return {"app": appName.strip(), "rank": int(rankText), "type": bucketType.capitalize(), "date": parsedDate, "date_str": dateText}


def _appSearch(searchTerms, picker):
    seen = set()
    carry = []
    for searchTerm in searchTerms:
        payload = _gamma("/public-search", {"q": searchTerm}) or {}
        for eventRow in payload.get("events", []):
            for marketRow in eventRow.get("markets", []):
                ident = marketRow.get("id")
                if ident in seen:
                    continue
                parsed = _appBits(marketRow.get("question", ""))
                if parsed and picker(parsed):
                    seen.add(ident)
                    shaped = _marketShape(marketRow)
                    shaped["parsed"] = parsed
                    carry.append(shaped)
    return carry


def _change24h(rawChange, closed=False):
    if closed or rawChange is None:
        return None
    try:
        value = float(rawChange)
    except (TypeError, ValueError):
        return None
    if abs(value) > 0.50:
        return None
    percent = round(value * 100)
    return percent if percent != 0 else None


def _show24h(rawChange, closed=False):
    percent = _change24h(rawChange, closed)
    if percent is None:
        return ""
    return f" ({'+' if percent > 0 else ''}{percent}% 24h)"


def _appCompetition(slotMarkets, targetDate):
    grouped = defaultdict(list)
    for row in slotMarkets:
        grouped[str(row["parsed"]["date"])].append(row)
    if not grouped:
        return []
    target = str(targetDate)
    distance = lambda day: abs(int(day.replace("-", "")) - int(target.replace("-", "")))
    if target in grouped:
        chosen = target
    else:
        activeDays = [day for day in grouped if any(not item.get("closed") for item in grouped[day])]
        chosen = min(activeDays, key=distance) if activeDays else min(grouped, key=distance)
    rows = []
    for item in grouped[chosen]:
        price = _yesScore(item["outcome_prices"]) or 0.0
        appName = item["parsed"]["app"]
        if (re.match(r"^App [A-Z]$", appName) or appName.lower() == "another app") and price < 0.005:
            continue
        rows.append({"app": appName, "price": price, "closed": item.get("closed"), "date": chosen, "one_day_price_change": item.get("one_day_price_change")})
    rows.sort(key=lambda row: -row["price"])
    return rows


def _appContext(parsed, sameDay, nearby, slotMarkets):
    appName, rankId, bucketType, dateText, targetDate = parsed["app"], parsed["rank"], parsed["type"], parsed["date_str"], parsed["date"]
    lines = [f'App Store: "{appName} #{rankId} {bucketType} on {dateText}?"']
    comp = _appCompetition(slotMarkets, targetDate)
    for row in comp:
        row["delta_24h"] = _change24h(row.get("one_day_price_change"), row.get("closed"))
    if sameDay:
        ranks = sorted(set(row["rank"] for row in sameDay))
        lines.append(f"No Polymarket market for #{rankId}. PM only has {', '.join(f'#{rank}' for rank in ranks)} for {appName}.")
        for row in sameDay:
            tag = " [closed]" if row.get("closed") else ""
            lines.append(f"{appName} #{row['rank']} {bucketType} on {dateText}: {_showYes(row['outcome_prices'])}{_show24h(row.get('one_day_price_change'), row.get('closed'))}{tag}.")
    elif nearby:
        lines.append(f"Data offset: {nearby[0]['date_diff']:+d}d (using {nearby[0]['date']} market for {dateText} question).")
        chosenDate = nearby[0]["date"]
        for row in (entry for entry in nearby if entry["date"] == chosenDate):
            tag = " [closed]" if row.get("closed") else ""
            lines.append(f"{appName} #{row['rank']} {bucketType}: {_showYes(row['outcome_prices'])}{_show24h(row.get('one_day_price_change'), row.get('closed'))}{tag}.")
    else:
        lines.append(f"No Polymarket markets found for {appName}.")
    top = [row for row in comp if row["price"] >= 0.005][:8]
    if top:
        pieces = [f"{row['app']}: {_showPct(row['price'])}{_show24h(row.get('one_day_price_change'), row.get('closed'))}" for row in top]
        chosenDate = top[0]["date"]
        if chosenDate != str(targetDate):
            diff = (datetime.strptime(chosenDate, "%Y-%m-%d").date() - targetDate).days
            lines.append(f"#{rankId} {bucketType} slot on {chosenDate} ({diff:+d}d): {' | '.join(pieces)}")
        else:
            lines.append(f"#{rankId} {bucketType} slot: {' | '.join(pieces)}")
    ours = next((row for row in comp if row["app"].lower() == appName.lower()), None)
    if ours and ours.get("delta_24h") is not None:
        leader = comp[0]
        rival = next((row for row in comp[1:] if row.get("delta_24h") is not None), None) if leader["app"].lower() == appName.lower() else (leader if leader.get("delta_24h") is not None else None)
        if rival:
            gap = ours["delta_24h"] - rival["delta_24h"]
            if gap != 0:
                show = lambda x: f"{'+' if x > 0 else ''}{x}%"
                lines.append(f"Momentum: {appName} {'gaining' if gap > 0 else 'losing ground'} vs {rival['app']}, gap {show(gap)} ({appName} {show(ours['delta_24h'])}, {rival['app']} {show(rival['delta_24h'])})")
    return "\n".join(lines)


def _matchAppStore(titleText, descriptionText, cutoffValue):
    parsed = _appBits(titleText)
    if not parsed:
        return None if "app store" not in titleText.lower() else _nothing()
    monthTags = [parsed["date"].strftime("%B")]
    appMarkets = _appSearch(
        [f"{parsed['app']} {parsed['type']} App Store"] + [f"{parsed['app']} {parsed['type']} App Store {month}" for month in monthTags],
        lambda row: row["app"].lower() == parsed["app"].lower() and row["type"].lower() == parsed["type"].lower(),
    )
    exact = None
    sameDay = []
    nearby = []
    for marketRow in appMarkets:
        parsedRow = marketRow["parsed"]
        dayGap = (parsedRow["date"] - parsed["date"]).days
        entry = {k: marketRow[k] for k in ("market_id", "question", "slug", "condition_id", "active", "closed", "outcome_prices", "one_day_price_change")}
        entry.update(rank=parsedRow["rank"], date=str(parsedRow["date"]), date_diff=dayGap, rank_diff=parsedRow["rank"] - parsed["rank"])
        if dayGap == 0 and parsedRow["rank"] == parsed["rank"]:
            exact = entry
        elif dayGap == 0:
            sameDay.append(entry)
        elif abs(dayGap) <= 7:
            nearby.append(entry)
    if exact:
        return _exact(exact)
    sameDay.sort(key=lambda row: abs(row["rank_diff"]))
    nearby.sort(key=lambda row: (abs(row["date_diff"]), abs(row["rank_diff"])))
    slots = _appSearch(
        [f"{parsed['type']} App Store {parsed['rank']}"] + [f"{parsed['type']} App Store {month}" for month in monthTags],
        lambda row: row["rank"] == parsed["rank"] and row["type"].lower() == parsed["type"].lower(),
    )
    if sameDay + nearby or slots:
        return _related(sameDay + nearby, _appContext(parsed, sameDay, nearby, slots))
    return _nothing()


def _matchGeneral(titleText, descriptionText, cutoffValue):
    if not titleText:
        return _nothing()
    payload = _gamma("/public-search", {"q": _keywordQuery(titleText)})
    if not payload or "events" not in payload:
        return _nothing()
    eventDate = _descDate(descriptionText)
    bucket = [(_wordScore(titleText, market.get("question", "")), _marketShape(market)) for eventRow in payload["events"] for market in eventRow.get("markets", [])]
    bucket = [(score, item) for score, item in bucket if score >= 0.999]
    if not bucket:
        return _nothing()
    def order(pair):
        score, item = pair
        sameDay = int(bool(eventDate and _descDate(item.get("description", "")) == eventDate))
        return (sameDay, 0 if item.get("closed") else 1, score)
    bucket.sort(key=order, reverse=True)
    bestScore, bestItem = bucket[0]
    bestItem["similarity"] = bestScore
    return _exact(bestItem)


def _agentMatch(titleText, descriptionText, cutoffValue):
    for matcher in (_matchBtts, _matchCricket, _matchAppStore):
        verdict = matcher(titleText, descriptionText, cutoffValue)
        if verdict is not None:
            return verdict
    return _matchGeneral(titleText, descriptionText, cutoffValue)


def _segment(questionRecord):
    meta = questionRecord.get("metadata", {})
    for topic in meta.get("topics", []):
        if topic.lower() in WORLD["segments"]:
            return topic
    titleText = questionRecord.get("title", "")
    descriptionText = questionRecord.get("description", "")
    merged = (titleText + " " + descriptionText).lower()
    titleLower = titleText.lower()
    if "election" in merged:
        return "election"
    if any(marker in merged for marker in (" vs ", " vs. ", "upcoming game", "stoppage time", "cricket", "both teams to score")) or any(marker in titleLower for marker in (" win ", " win?")):
        return "Sports"
    if " app " in merged or "app store" in merged:
        return "App Store"
    if " price of " in merged:
        return "price"
    hasQuarter = any(piece in merged for piece in ("q1", "q2", "q3", "q4"))
    if "earnings" in merged or (hasQuarter and "above" in merged):
        return "Earnings"
    if "inflation" in merged:
        return "inflation"
    if " temperature " in merged:
        return "Weather"
    return "Other"


def _sphere(questionRecord):
    merged = (questionRecord.get("title", "") + " " + questionRecord.get("description", "")).upper()
    for label, terms in WORLD["sphere"]:
        for term in terms:
            if term in merged:
                return label
    return "general"


def _hints(label):
    return WORLD["hints"].get(label, WORLD["hints"]["general"])


def _segmentAdjust(rawLikelihood, segmentLabel):
    if segmentLabel.lower() == "weather":
        slopeVal, interceptVal = WORLD["weather_adjust"]
        return _sigmoid(slopeVal * rawLikelihood + interceptVal)
    return rawLikelihood


def _isWeather(titleText):
    return " temperature " in (titleText or "").lower()


def _isAppStore(titleText):
    return "app store" in (titleText or "").lower()


_APP_FEEDS = {
    "free": "https://rss.marketingtools.apple.com/api/v2/us/apps/top-free/100/apps.json",
    "paid": "https://rss.marketingtools.apple.com/api/v2/us/apps/top-paid/100/apps.json",
}


def _appStoreParse(title):
    hit = re.search(
        r'(?:Will\s+)?["\']?(.+?)["\']?\s+be\s+(?:the\s+)?#(\d+)\s+(Free|Paid)\s+app',
        title, re.IGNORECASE,
    )
    if not hit:
        return None
    return {"app": hit.group(1).strip(), "rank": int(hit.group(2)), "category": hit.group(3).lower()}


def _appStoreNorm(name):
    return " ".join("".join(ch if ch.isalnum() else " " for ch in name.lower().strip()).split())


def _appStoreFetchChart(category):
    url = _APP_FEEDS.get(category, _APP_FEEDS["free"])
    hour_stamp = int(time.time() // 3600)
    return _gammaFetch(f"{url}?ts={hour_stamp}")


def _appStoreProcessChart(raw, query):
    if not raw:
        return None
    entries = raw.get("feed", {}).get("results", []) or raw.get("feed", {}).get("entry", [])
    if not entries:
        return None
    target_norm = _appStoreNorm(query["app"])
    if not target_norm:
        return None
    rank_list = []
    matches = []
    for pos, entry in enumerate(entries, 1):
        label = entry.get("name", "") or entry.get("im:name", {}).get("label", "")
        rank_list.append(label)
        if _appStoreNorm(label) == target_norm:
            matches.append(pos)
    target = query["rank"]
    neighborhood = [(i, rank_list[i - 1]) for i in range(max(1, target - 3), min(len(rank_list) + 1, target + 4))]
    occupant = rank_list[target - 1] if len(rank_list) >= target else None
    if len(matches) == 1:
        return {"app": query["app"], "rank": target, "category": query["category"],
                "current": matches[0], "distance": matches[0] - target,
                "occupant": occupant, "nearby": neighborhood, "in_top_100": True}
    if len(matches) > 1:
        return None
    return {"app": query["app"], "rank": target, "category": query["category"],
            "current": None, "distance": None,
            "occupant": occupant, "nearby": neighborhood, "in_top_100": False}


def _appStoreFormatLive(cd):
    lines = [
        "Live data from Apple App Store iPhone charts.",
        f'Question: Will "{cd["app"]}" be #{cd["rank"]} {cd["category"].title()} App?',
        "",
    ]
    if cd["in_top_100"]:
        lines.append(f'"{cd["app"]}" is currently #{cd["current"]}')
        if cd["distance"] == 0:
            lines.append("ALREADY at target rank!")
        elif cd["distance"] > 0:
            lines.append(f'Needs to move UP {cd["distance"]} position(s)')
        else:
            lines.append(f'Needs to move DOWN {abs(cd["distance"])} position(s)')
    else:
        lines.append(f'"{cd["app"]}" is NOT in top 100 — very unlikely to reach #{cd["rank"]}')
    lines.extend(["", f'Apps near #{cd["rank"]}:'])
    for pos, label in cd["nearby"]:
        tag = " <-- target" if pos == cd["rank"] else ""
        cur = " (TARGET APP)" if cd["current"] == pos else ""
        lines.append(f"  #{pos}: {label}{tag}{cur}")
    return "\n".join(lines)


def _appStoreBuildContext(query, chartData, gammaContext=None):
    parts = [
        "Live and historical App Store ranking data for iPhone (US).",
        "Use live rankings as strong evidence for current position.",
        "Use incumbent win rates as base rate priors.",
        "",
    ]
    if chartData:
        parts.extend([_appStoreFormatLive(chartData), ""])
    parts.append(INCUMBENT_CONTEXT)
    if gammaContext:
        parts.extend(["", "POLYMARKET DATA (nearby market prices):", gammaContext])
    return "\n".join(parts)


# =============================================================================
# Geo strikes
# =============================================================================

# Order matters: more specific patterns first to avoid false swallowing.
_GEO_QTYPE_RULES = (
    ("more_than_N_drones",  re.compile(r"more than \d+(?:\s+\S+){0,3}\s+drone", re.I),   0.96),
    ("more_than_N_strikes", re.compile(r"more than \d+(?:\s+\S+){0,3}\s+strike", re.I),   0.99),
    ("strike_free",         re.compile(r"without any strike|strike-free|strike free|hours without|no strikes", re.I), 0.01),
    ("energy_grid_hit",     re.compile(r"energy grid.*directly hit", re.I),                0.08),
    ("port_infra",          re.compile(r"port.*(?:infrastructure|harbor|shipyard)|(?:harbor|shipyard).*targeted", re.I), 0.01),
    ("other_infra",         re.compile(r"(?:railway|bridge).*(?:infrastructure|targeted|directly hit)|(?:strike|hit).*hospital|hospital.*(?:hit|strike|targeted)", re.I), 0.01),
    ("energy_infra",        re.compile(r"(?:energy|power).*(?:infrastructure|targeted)", re.I), 0.09),
    ("residential",         re.compile(r"residential", re.I),                              0.05),
    ("drone_strike",        re.compile(r"drone strike", re.I),                             0.89),
    ("missile_strike",      re.compile(r"missile strike", re.I),                           0.81),
    ("military_strike",     re.compile(r"military strike", re.I),                          0.68),
    ("artillery_strike",    re.compile(r"artillery strike", re.I),                         0.58),
    ("drone_attack",        re.compile(r"drone attack", re.I),                             0.55),
)

_GEO_CITY_ADJUST = {
    "kharkiv": 0.10, "odesa": 0.10, "dnipro": 0.08,
    "kramatorsk": 0.05, "donetsk": 0.05, "kherson": 0.05,
    "sumy": 0.03, "poltava": 0.03, "kyiv": 0.03, "zaporizhzhia": 0.02,
    "kursk": -0.20, "volgograd": -0.18, "belgorod": -0.10,
    "lviv": -0.10, "bryansk": -0.08,
}

_GEO_CITY_ADJUSTABLE = frozenset({
    "military_strike", "drone_strike", "missile_strike", "drone_attack", "artillery_strike",
})

# Tight fallback regex for events without topics — matches only structured strike templates.
_GEO_FALLBACK_RE = re.compile(
    r"strike|drone attack|infrastructure.*targeted"
    r"|energy grid.*(?:targeted|hit)|directly hit",
    re.IGNORECASE,
)

_CITY_TO_REGION = {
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

_GEO_SYSTEM = "\n".join((
    "You are a geopolitical event forecaster.",
    "Estimate the probability (0.01 to 0.99) that this event resolves YES.",
    "All relevant OSINT data is provided — do not search the web.",
    "ANALYSIS PRINCIPLES:",
    "- The historical anchor probability is your starting point — adjust based on OSINT evidence",
    "- Live OSINT signals and X corroboration are your primary evidence for adjustment",
    "- More recent signals carry more weight",
    "- Absence of signals for a specific location is meaningful (suggests lower probability)",
    "- City-specific context matters: active warzones have higher strike rates",
    "- Range: never return exactly 0 or 1, use [0.01, 0.99]",
    "OUTPUT FORMAT:",
    "PREDICTION: [0.01-0.99]",
    "REASONING: [Key evidence, main uncertainties, 2-3 sentences]",
))


def _geoClassify(title, topics=None):
    """Detect geo strike event and return (qtype, anchor, city) or None."""
    # Primary: topic-based detection
    is_strike = topics and "Strikes" in topics and "Multi Strikes" not in topics
    # Fallback: tight regex for events without topics
    if not is_strike:
        if not topics and _GEO_FALLBACK_RE.search(title):
            is_strike = True
        else:
            return None

    tl = title.lower()
    # Subtype classification — first match wins
    qtype, anchor = "unmatched", 0.50
    for name, pattern, base_anchor in _GEO_QTYPE_RULES:
        if pattern.search(tl):
            qtype, anchor = name, base_anchor
            break

    # City extraction
    city = _geoExtractCity(title)

    # City-specific adjustment (only for direct strike types)
    if city and qtype in _GEO_CITY_ADJUSTABLE:
        adj = _GEO_CITY_ADJUST.get(city.lower(), 0.0)
        anchor = max(0.01, min(0.99, anchor + adj))

    return qtype, anchor, city


def _geoExtractCity(title):
    m = re.match(r"Will\s+([A-Z][a-zA-Z]+(?:\s+[A-Z][a-zA-Z]+)*)\s+experience", title)
    if m:
        return m.group(1)
    m = re.search(r"(?:in|on|at|near)\s+([A-Z][a-zA-Z]+(?:[\s,]+[A-Z][a-zA-Z]+)*)", title)
    if m:
        loc = re.sub(r",?\s*Ukraine$", "", m.group(1)).strip()
        if loc.lower() not in ("unknown", "the"):
            return loc
    return None


def _geoPost(path, payload, timeout=20.0):
    url = WORLD["gateway"]["baseUrl"] + path
    for attempt in range(3):
        try:
            resp = httpx.post(
                url, json={**payload, "run_id": WORLD["gateway"]["executionId"]}, timeout=timeout)
            if resp.status_code in (429, 500, 502, 503) and attempt < 2:
                time.sleep(1.0 * (attempt + 1))
                continue
            if resp.status_code == 200:
                return resp.json()
            return None
        except Exception:
            if attempt < 2:
                time.sleep(1.0 * (attempt + 1))
    return None


def _geoFetchIndicia(region=""):
    data = _geoPost("/api/gateway/numinous-indicia/liveuamap", {"region": region, "limit": 50})
    return (data or {}).get("signals", [])


def _geoBuildXQuery(city, title):
    tl = title.lower()
    loc_q = f'"{city}"'
    if "drone" in tl or "uav" in tl or "shahed" in tl:
        return f"{loc_q} (drone OR UAV OR shahed) strike"
    if "missile" in tl:
        return f"{loc_q} missile strike"
    if "artillery" in tl:
        return f"{loc_q} artillery strike"
    if "energy" in tl or "power" in tl or "infrastructure" in tl:
        return f"{loc_q} (strike OR attack) (energy OR power OR infrastructure)"
    return f"{loc_q} (drone OR missile OR artillery) strike"


def _geoSearchX(city, title):
    query = _geoBuildXQuery(city, title)
    data = _geoPost("/api/gateway/desearch/x/search", {"query": query, "sort": "Latest", "count": 20})
    posts = (data or {}).get("posts", [])
    city_lower = city.lower()
    filtered = []
    seen = set()
    for post in posts:
        text = (post.get("text") or "").strip()
        if city_lower not in text.lower():
            continue
        norm = re.sub(r"https?://\S+", "", text.lower()).strip()[:80]
        if norm in seen:
            continue
        seen.add(norm)
        filtered.append(post)
    return filtered, query


def _geoFormatIndicia(signals, city):
    if not signals:
        return ""
    city_signals = []
    other_strikes = []
    for s in signals:
        sig_lower = s.get("signal", "").lower()
        cat = s.get("category", "")
        if city and city.lower() in sig_lower:
            city_signals.append(s)
        elif cat in ("strike", "explosion"):
            other_strikes.append(s)
    strike_total = sum(1 for s in signals if s.get("category") in ("strike", "explosion"))
    lines = ["Live conflict monitoring data from LiveUAMap (OSINT intelligence).", ""]
    if city and city_signals:
        lines.append(f"=== SIGNALS MENTIONING {city.upper()} ({len(city_signals)} found) ===")
        for s in city_signals:
            lines.append(f"  [{s.get('category', '?')}] {s.get('signal', '')}")
            lines.append(f"    time={s.get('timestamp', '?')}")
        lines.append("")
    elif city:
        lines.append(f"=== NO RECENT SIGNALS FOR {city.upper()} ===")
        lines.append("")
    lines.append(f"=== BROADER CONFLICT ACTIVITY ({strike_total} strike/explosion signals) ===")
    for s in other_strikes[:10]:
        lines.append(f"  [{s.get('category', '?')}] {s.get('signal', '')[:150]}")
        lines.append(f"    time={s.get('timestamp', '?')}")
    lines.append("")
    return "\n".join(lines)


def _geoFormatX(posts, city, query):
    if not posts:
        return ""
    lines = [
        f"Recent X (Twitter) posts for corroboration. Query: {query}",
        "Source credibility is NOT verified — treat as corroborating signals.",
        "",
        f"=== FILTERED X SIGNALS FOR {city.upper()} ({len(posts)} posts) ===",
    ]
    for p in posts[:3]:
        ts = p.get("created_at", "?")
        text = (p.get("text") or "").strip()
        if len(text) > 220:
            text = text[:220] + "..."
        lines.append(f"  [{ts}] {text}")
        lines.append("")
    return "\n".join(lines)


def _geoBuildContext(indiciaBlock, xBlock, qtype, anchor, city):
    parts = []
    if indiciaBlock:
        parts.append(indiciaBlock)
    if xBlock:
        parts.append(xBlock)
    if not parts:
        return ""
    adj_note = ""
    if city and qtype in _GEO_CITY_ADJUSTABLE:
        adj = _GEO_CITY_ADJUST.get(city.lower(), 0.0)
        if adj != 0.0:
            adj_note = f" (city-adjusted {'+' if adj > 0 else ''}{adj:.0%} for {city})"
    parts.append(f"Historical anchor for {qtype}: {anchor:.0%}{adj_note}")
    parts.append("Use this anchor as your starting point. Adjust based on the OSINT evidence above.")
    return "\n".join(parts)


def _rewriteCutoff(questionRecord):
    raw = questionRecord.get("cutoff")
    if not isinstance(raw, str):
        return
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        questionRecord["cutoff"] = parsed.strftime("%Y-%m-%d %H:%M UTC")
    except Exception:
        pass


def _composeInquiry(questionRecord):
    return "\n".join((
        "EVENT TO FORECAST:",
        "Title: " + questionRecord.get("title", ""),
        "Description: " + questionRecord.get("description", ""),
        "Cutoff: " + questionRecord.get("cutoff", ""),
        "Today: " + WORLD["today"],
        "Instructions:",
        "1. First, classify this event into one of the categories listed above",
        "2. Execute the category-specific searches",
        "3. Always search Polymarket for current market price",
        "4. Provide your prediction with structured reasoning",
    ))


def _composeAppInquiry(questionRecord, contextBlock):
    return "\n".join((
        "EVENT TO FORECAST:",
        "Title: " + questionRecord.get("title", ""),
        "Description: " + questionRecord.get("description", ""),
        "Cutoff: " + questionRecord.get("cutoff", ""),
        "Today: " + WORLD["today"],
        "",
        contextBlock,
    ))


def _composeSearchPrompt(hintCollection):
    return "\n".join((
        "Generate 4 specific search queries for this forecasting event.",
        "Consider searching for: " + ", ".join(hintCollection),
        "Event: {event}",
        "Cutoff: {cutoff}",
        "Today: {today}",
        'Return JSON: {{"queries": ["query1", "query2", "query3", "query4"]}}',
    ))


def _composeAnalysisPrompt():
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


def _jsonFromText(textBlock):
    if not textBlock:
        return None
    fence = textBlock.find("```")
    if fence >= 0:
        start = textBlock.find("\n", fence)
        if start >= 0:
            end = textBlock.find("```", start)
            if end >= 0:
                inner = textBlock[start:end].strip()
                lo = inner.find("{")
                hi = inner.rfind("}")
                if lo >= 0 and hi > lo:
                    try:
                        return json.loads(inner[lo:hi + 1])
                    except (json.JSONDecodeError, ValueError, TypeError):
                        pass
    lo = textBlock.find("{")
    hi = textBlock.rfind("}")
    if lo >= 0 and hi > lo:
        try:
            return json.loads(textBlock[lo:hi + 1])
        except (json.JSONDecodeError, ValueError, TypeError):
            pass
    try:
        return json.loads(textBlock.strip())
    except (json.JSONDecodeError, ValueError, TypeError):
        return None


def _leadNumber(fragment):
    bag = ""
    for char in fragment:
        if char.isdigit() or char == ".":
            bag += char
        elif bag:
            break
    if not bag:
        return None
    try:
        return float(bag)
    except (ValueError, TypeError):
        return None


def _sliceBetween(blob, opener, closer):
    left = blob.find(opener)
    if left < 0:
        return None
    right = blob.find(closer, left + len(opener))
    if right < 0:
        return None
    return blob[left + len(opener):right].strip()


def interpretForecastResponse(rawText):
    if not rawText:
        return 0.5, "No response received"

    carry = {"estimate": None, "reasoning": ""}

    def phase_tags(state):
        taggedForecast = _sliceBetween(rawText, "<|forecast|>", "<|/forecast|>")
        taggedReason = _sliceBetween(rawText, "<|rationale|>", "<|/rationale|>")
        if taggedForecast is not None:
            parsed = _leadNumber(taggedForecast)
            if parsed is not None:
                state["estimate"] = _clamp(parsed)
        if taggedReason:
            state["reasoning"] = taggedReason

    def phase_json(state):
        if state["estimate"] is not None and state["reasoning"]:
            return
        parsed = _jsonFromText(rawText)
        if parsed is None:
            return
        if state["estimate"] is None:
            for key in ("likelihood", "probability", "prediction", "forecast", "prob", "p", "final_probability"):
                value = parsed.get(key)
                if value is not None:
                    try:
                        state["estimate"] = _clamp(float(value))
                        break
                    except (ValueError, TypeError):
                        continue
        if not state["reasoning"]:
            for key in ("rationale", "reasoning", "reason", "analysis", "explanation"):
                value = parsed.get(key)
                if value:
                    state["reasoning"] = str(value)
                    break

    def phase_labels(state):
        if state["estimate"] is None:
            lowered = rawText.lower()
            for marker in ("prediction:", "probability:", "estimate:", "forecast:", "likelihood:"):
                spot = lowered.find(marker)
                if spot < 0:
                    continue
                tail = rawText[spot + len(marker):spot + len(marker) + 40].strip()
                if tail.lower().startswith("is "):
                    tail = tail[3:]
                parsed = _leadNumber(tail)
                if parsed is not None:
                    if parsed > 1:
                        parsed = parsed / 100.0
                    state["estimate"] = _clamp(parsed)
                    break
        if not state["reasoning"]:
            lowered = rawText.lower()
            for marker in ("reasoning:", "rationale:", "analysis:", "explanation:"):
                spot = lowered.find(marker)
                if spot < 0:
                    continue
                tail = rawText[spot + len(marker):].strip()
                nl = tail.find("\n")
                state["reasoning"] = tail[:nl].strip() if nl >= 0 else tail.strip()
                if state["reasoning"]:
                    break

    def phase_percent(state):
        if state["estimate"] is not None:
            return
        spot = rawText.find("%")
        if spot > 0:
            left = rawText[max(0, spot - 15):spot]
            digits = ""
            for char in reversed(left):
                if char.isdigit() or char == ".":
                    digits = char + digits
                elif digits:
                    break
            if digits:
                try:
                    state["estimate"] = _clamp(float(digits) / 100.0)
                except (ValueError, TypeError):
                    pass

    def phase_decimal_scan(state):
        if state["estimate"] is not None:
            return
        cursor = 0
        size = len(rawText)
        while cursor < size - 2:
            if rawText[cursor] == "0" and rawText[cursor + 1] == ".":
                end = cursor + 2
                while end < size and rawText[end].isdigit():
                    end += 1
                if end > cursor + 2:
                    try:
                        candidate = float(rawText[cursor:end])
                        if 0 < candidate < 1:
                            state["estimate"] = _clamp(candidate)
                            break
                    except (ValueError, TypeError):
                        pass
            cursor += 1

    def phase_reason_fallback(state):
        if not state["reasoning"] and rawText:
            state["reasoning"] = rawText[:500].replace("\n", " ").strip()

    for phase in (phase_tags, phase_json, phase_labels, phase_percent, phase_decimal_scan, phase_reason_fallback):
        phase(carry)

    if carry["estimate"] is None:
        return 0.5, carry["reasoning"] if carry["reasoning"] else "Unable to interpret forecast"
    return carry["estimate"], carry["reasoning"]


def _openaiText(apiPayload):
    for outputBlock in apiPayload.get("output", []):
        if outputBlock.get("type") != "message":
            continue
        for contentPart in outputBlock.get("content", []):
            if contentPart.get("type", "") in ("output_text", "text") and contentPart.get("text"):
                return contentPart["text"]
    return ""


async def _withRetry(asyncCallable, maxTries=None):
    defaultMax, backoff, _, transient = WORLD["gateway"]["retry"]
    ceiling = maxTries if maxTries is not None else defaultMax
    attempt = 0
    while True:
        try:
            return await asyncCallable()
        except httpx.TimeoutException:
            if attempt >= ceiling - 1:
                raise
            delay = backoff ** (attempt + 1)
            print(f"[BARD] attempt {attempt + 1}/{ceiling} timed out, retrying in {delay:.1f}s...")
            await asyncio.sleep(delay)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code not in transient:
                raise
            if attempt >= ceiling - 1:
                raise
            delay = backoff ** (attempt + 1)
            print(f"[BARD] attempt {attempt + 1}/{ceiling} got HTTP {exc.response.status_code}, retrying in {delay:.1f}s...")
            await asyncio.sleep(delay)
        attempt += 1


async def _askOpenAI(httpSession, engineName, conversationPayload, toolDefinitions=None):
    requestPayload = {
        "model": engineName,
        "input": conversationPayload,
        "run_id": WORLD["gateway"]["executionId"],
        "reasoning": {"effort": "medium"},
    }
    if toolDefinitions is not None:
        requestPayload["tools"] = toolDefinitions
    url = WORLD["gateway"]["baseUrl"] + _path("openai")

    async def perform():
        response = await httpSession.post(url, json=requestPayload)
        response.raise_for_status()
        return response.json()

    packet = await _withRetry(perform)
    return _openaiText(packet), packet.get("cost", 0.0)


async def _askChutes(httpSession, engineName, userPromptText, tokenCeiling=2000):
    requestPayload = {
        "model": engineName,
        "messages": [{"role": "user", "content": userPromptText}],
        "max_tokens": tokenCeiling,
        "run_id": WORLD["gateway"]["executionId"],
    }
    try:
        url = WORLD["gateway"]["baseUrl"] + _path("chutes")

        async def perform():
            response = await httpSession.post(url, json=requestPayload)
            response.raise_for_status()
            return response.json()

        packet = await _withRetry(perform, maxTries=2)
        choices = packet.get("choices", [])
        if not choices:
            return None
        return choices[0].get("message", {}).get("content", "")
    except Exception:
        return None


async def _askDesearch(httpSession, searchPhrase):
    requestPayload = {"query": searchPhrase, "model": "NOVA", "run_id": WORLD["gateway"]["executionId"]}
    try:
        url = WORLD["gateway"]["baseUrl"] + _path("desearch")
        response = await httpSession.post(url, json=requestPayload)
        response.raise_for_status()
        return response.json().get("results", [])
    except Exception:
        return []


async def _attemptPrimary(httpSession, questionRecord):
    conversationPayload = [
        {"role": "developer", "content": FORECASTER_SYSTEM},
        {"role": "user", "content": _composeInquiry(questionRecord)},
    ]
    for engineIdentifier in _primary_models():
        try:
            print(f"[BARD] primary engine={engineIdentifier} (web_search)")
            replyText, _ = await _askOpenAI(httpSession, engineIdentifier, conversationPayload, [{"type": "web_search"}])
            if not replyText:
                print(f"[BARD] {engineIdentifier} returned empty response")
                continue
            estimatedLikelihood, derivedRationale = interpretForecastResponse(replyText)
            print(f"[BARD] {engineIdentifier} -> {estimatedLikelihood:.3f}")
            return estimatedLikelihood, derivedRationale
        except Exception as engineFailure:
            print(f"[ENGINE] {engineIdentifier} encountered failure: {engineFailure}")
    return None


async def _generateSearchTerms(httpSession, questionRecord):
    detectedSphere = _sphere(questionRecord)
    eventBlob = questionRecord.get("title", "") + "\n" + questionRecord.get("description", "")
    prompt = _composeSearchPrompt(_hints(detectedSphere)).format(event=eventBlob[:1000], cutoff=questionRecord.get("cutoff", ""), today=WORLD["today"])
    for engineIdentifier in _fallback_models()[:2]:
        reply = await _askChutes(httpSession, engineIdentifier, prompt, tokenCeiling=500)
        if reply is None:
            continue
        parsed = _jsonFromText(reply)
        if parsed is not None:
            queries = parsed.get("searchTerms") or parsed.get("queries")
            if queries:
                return queries[:4]
    shortTitle = questionRecord.get("title", "")[:80]
    return ["Polymarket " + shortTitle, shortTitle]


async def _collectSearchFindings(httpSession, searchTerms):
    snippets = []
    for query in searchTerms:
        results = await _askDesearch(httpSession, query)
        for item in results[:3]:
            snippets.append("[" + item.get("url", "source") + "] " + item.get("title", "") + ": " + item.get("snippet", "")[:300])
    return "\n\n".join(snippets) if snippets else "No findings from search"


async def _attemptFallback(httpSession, questionRecord):
    print("[BARD] fallback: desearch + chutes")
    queries = await _generateSearchTerms(httpSession, questionRecord)
    print(f"[BARD] search terms: {queries}")
    findings = await _collectSearchFindings(httpSession, queries)
    eventBlob = questionRecord.get("title", "") + "\n" + questionRecord.get("description", "")
    prompt = _composeAnalysisPrompt().format(event=eventBlob[:2000], cutoff=questionRecord.get("cutoff", ""), today=WORLD["today"], context=findings[:10000])
    for engineIdentifier in _fallback_models():
        reply = await _askChutes(httpSession, engineIdentifier, prompt, tokenCeiling=1500)
        if reply is None:
            continue
        parsed = _jsonFromText(reply)
        if parsed is None:
            continue
        rawLikelihood = parsed.get("likelihood")
        if rawLikelihood is None:
            rawLikelihood = parsed.get("probability")
        if rawLikelihood is None:
            continue
        estimate = _clamp(float(rawLikelihood))
        reasoning = parsed.get("rationale") or parsed.get("reasoning", "")
        print(f"[BARD] fallback {engineIdentifier} -> {estimate:.3f}")
        return estimate, reasoning
    print("[BARD] all fallback engines failed")
    return None


async def _attemptAppWithContext(httpSession, questionRecord, gammaContext):
    conversationPayload = [
        {"role": "developer", "content": APP_STORE_SYSTEM},
        {"role": "user", "content": _composeAppInquiry(questionRecord, gammaContext)},
    ]
    for engineIdentifier in _primary_models():
        try:
            replyText, _ = await _askOpenAI(httpSession, engineIdentifier, conversationPayload)
            if not replyText:
                continue
            return interpretForecastResponse(replyText)
        except Exception as engineFailure:
            print(f"[ENGINE/APP] {engineIdentifier} encountered failure: {engineFailure}")
    return None


async def _runAppStoreFlow(eventData, contextBlock):
    timeoutConfig = httpx.Timeout(WORLD["gateway"]["retry"][2])
    async with httpx.AsyncClient(timeout=timeoutConfig) as session:
        return await _attemptAppWithContext(session, eventData, contextBlock)


async def _runGeoFlow(eventData, contextBlock):
    conversationPayload = [
        {"role": "developer", "content": _GEO_SYSTEM},
        {"role": "user", "content": "\n".join((
            "EVENT TO FORECAST:",
            "Title: " + eventData.get("title", ""),
            "Description: " + eventData.get("description", ""),
            "Cutoff: " + eventData.get("cutoff", ""),
            "Today: " + WORLD["today"],
            "",
            contextBlock,
        ))},
    ]
    timeoutConfig = httpx.Timeout(WORLD["gateway"]["retry"][2])
    async with httpx.AsyncClient(timeout=timeoutConfig) as session:
        for engineId in _primary_models():
            try:
                text, _ = await _askOpenAI(session, engineId, conversationPayload)
                if text:
                    return interpretForecastResponse(text)
            except Exception as e:
                print(f"[GEO] {engineId} failure: {e}")
    return None


async def _runWorkflow(questionRecord, gammaResult=None):
    eventId = questionRecord.get("event_id", "unknown")
    timeoutConfig = httpx.Timeout(WORLD["gateway"]["retry"][2])
    async with httpx.AsyncClient(timeout=timeoutConfig) as httpSession:
        if gammaResult and gammaResult.get("context"):
            appOutcome = await _attemptAppWithContext(httpSession, questionRecord, gammaResult["context"])
            if appOutcome is not None:
                return {"event_id": eventId, "prediction": appOutcome[0], "reasoning": appOutcome[1]}
        primaryOutcome = await _attemptPrimary(httpSession, questionRecord)
        if primaryOutcome is not None:
            return {"event_id": eventId, "prediction": primaryOutcome[0], "reasoning": primaryOutcome[1]}
        fallbackOutcome = await _attemptFallback(httpSession, questionRecord)
        if fallbackOutcome is not None:
            return {"event_id": eventId, "prediction": fallbackOutcome[0], "reasoning": fallbackOutcome[1]}
    return {"event_id": eventId, "prediction": _default_probability(), "reasoning": "Every engine failed to produce a forecast"}


def _enrichExact(eventData, gammaResult, isWeather=False):
    eventId = eventData.get("event_id", "unknown")
    try:
        exact = gammaResult["exact_match"]
        marketQuestion = exact["quetion"]
        outcomePrices = json.loads(exact["outcome_prices"]) if isinstance(exact.get("outcome_prices"), str) else exact["outcome_prices"]
        enrichmentConfig = exact["enrichment_params"]
        pmPrice = _clamp(float(outcomePrices[0]))
        conversationPayload = [
            {"role": "developer", "content": FORECASTER_SYSTEM},
            {"role": "user", "content": f"Market: {marketQuestion}\nCurrent price: {pmPrice:.0%}\nConfig: {enrichmentConfig}"},
        ]

        async def _go():
            timeoutConfig = httpx.Timeout(WORLD["gateway"]["retry"][2])
            async with httpx.AsyncClient(timeout=timeoutConfig) as httpSession:
                replyText, _ = await _askOpenAI(httpSession, _primary_models()[0], conversationPayload)
                return interpretForecastResponse(replyText)

        estimatedLikelihood, derivedRationale = asyncio.run(_go())
        return {"event_id": eventId, "prediction": _clamp(estimatedLikelihood), "reasoning": derivedRationale}
    except Exception:
        if isWeather:
            return {"event_id": eventId, "prediction": 0.20, "reasoning": ""}
        exact = gammaResult.get("exact_match") or {}
        op = exact.get("outcome_prices", "")
        price = _default_probability()
        if op:
            try:
                payload = json.loads(op) if isinstance(op, str) else op
                if isinstance(payload, list) and payload:
                    price = _clamp(float(payload[0]))
            except (json.JSONDecodeError, ValueError, IndexError):
                pass
        return {"event_id": eventId, "prediction": price, "reasoning": ""}


def agent_main(event_data: dict) -> dict:
    state = {
        "cursor": "prepare",
        "event": event_data,
        "id": event_data.get("event_id", "?"),
        "title": event_data.get("title", ""),
        "segment": None,
        "gamma": None,
        "response": None,
    }

    def step_prepare(bag):
        bag["segment"] = _segment(bag["event"])
        print(f"[BARD] segment={bag['segment']} title={bag['title'][:80]}")
        _rewriteCutoff(bag["event"])
        _gammaSetup(WORLD["gateway"]["baseUrl"] + "/api/gateway/desearch", WORLD["gateway"]["executionId"])
        rawCutoff = bag["event"].get("cutoff", "")
        try:
            cutoffValue = datetime.fromisoformat(str(rawCutoff).replace("Z", "+00:00"))
        except Exception:
            cutoffValue = datetime.utcnow()
        bag["gamma"] = _agentMatch(bag["title"], bag["event"].get("description", ""), cutoffValue)
        print(f"[BARD] gamma={bag['gamma'].get('status', 'NO_MARKETS')} cost=${_gammaCost():.4f}")
        return "special"

    def step_special(bag):
        if _isWeather(bag["title"]):
            outcome = _enrichExact(bag["event"], bag["gamma"], isWeather=True)
            rawLikelihood = float(outcome["prediction"])
            adjustedLikelihood = _segmentAdjust(rawLikelihood, "weather")
            print(f"[BARD] weather raw={rawLikelihood:.3f} adjusted={adjustedLikelihood:.3f}")
            bag["response"] = {"event_id": outcome["event_id"], "prediction": adjustedLikelihood, "reasoning": outcome.get("reasoning", "")[:2000]}
            return "done"
        if bag["gamma"].get("status") == "EXACT":
            outcome = _enrichExact(bag["event"], bag["gamma"])
            print(f"[BARD] exact_match prediction={outcome['prediction']}")
            bag["response"] = {"event_id": outcome["event_id"], "prediction": float(outcome["prediction"]), "reasoning": outcome.get("reasoning", "")[:2000]}
            return "done"
        topics = bag["event"].get("metadata", {}).get("topics", [])
        geoClass = _geoClassify(bag["title"], topics)
        if geoClass is not None:
            qtype, anchor, city = geoClass
            region = _CITY_TO_REGION.get(city.lower(), "") if city else ""
            print(f"[GEO] qtype={qtype} anchor={anchor:.2f} city={city} region={region}")
            signals = _geoFetchIndicia(region)
            xPosts, xQuery = _geoSearchX(city, bag["title"]) if city else ([], "")
            indiciaBlock = _geoFormatIndicia(signals, city)
            xBlock = _geoFormatX(xPosts, city, xQuery) if xPosts else ""
            fullContext = _geoBuildContext(indiciaBlock, xBlock, qtype, anchor, city)
            if not fullContext:
                print(f"[GEO] no OSINT context, returning anchor={anchor:.2f}")
                bag["response"] = {"event_id": bag["id"], "prediction": _clamp(anchor), "reasoning": ""}
                return "done"
            print(f"[GEO] context: {len(fullContext)} chars, indicia={len(signals)} x={len(xPosts)}")
            try:
                result = asyncio.run(_runGeoFlow(bag["event"], fullContext))
            except Exception as e:
                print(f"[GEO] LLM failed: {e}")
                result = None
            if result is not None:
                print(f"[GEO] prediction={result[0]:.3f}")
                bag["response"] = {"event_id": bag["id"], "prediction": result[0], "reasoning": str(result[1])[:2000]}
                return "done"
            print(f"[GEO] LLM failed, returning anchor={anchor:.2f}")
            bag["response"] = {"event_id": bag["id"], "prediction": _clamp(anchor), "reasoning": ""}
            return "done"
        if _isAppStore(bag["title"]):
            parsed = _appStoreParse(bag["title"])
            if parsed:
                raw = _appStoreFetchChart(parsed["category"])
                chartData = _appStoreProcessChart(raw, parsed) if raw else None
                gammaCtx = bag["gamma"].get("context") if bag["gamma"].get("status") == "RELATED" else None
                fullContext = _appStoreBuildContext(parsed, chartData, gammaCtx)
                print(f"[BARD] app_store: live={'yes' if chartData else 'no'} gamma={bag['gamma'].get('status')}")
                try:
                    result = asyncio.run(_runAppStoreFlow(bag["event"], fullContext))
                except Exception as e:
                    print(f"[BARD] app_store LLM failed: {e}")
                    result = None
                if result is not None:
                    bag["response"] = {"event_id": bag["id"], "prediction": result[0], "reasoning": str(result[1])[:2000]}
                    return "done"
        return "run"

    def step_run(bag):
        print("[BARD] llm_flow: primary engines + web search")
        try:
            outcome = asyncio.run(asyncio.wait_for(_runWorkflow(bag["event"]), timeout=230))
        except Exception as executionError:
            outcome = {"event_id": bag["id"], "prediction": _default_probability(), "reasoning": "Execution error: " + str(executionError)[:200]}
        rawLikelihood = float(outcome["prediction"])
        adjustedLikelihood = _segmentAdjust(rawLikelihood, bag["segment"])
        print(f"[BARD] raw={rawLikelihood:.3f} adjusted={adjustedLikelihood:.3f} segment={bag['segment']}")
        reasoning = str(outcome.get("reasoning", ""))
        if len(reasoning) > 2000:
            reasoning = reasoning[:2000]
        bag["response"] = {"event_id": outcome["event_id"], "prediction": adjustedLikelihood, "reasoning": reasoning}
        return "done"

    jumps = {"prepare": step_prepare, "special": step_special, "run": step_run}
    while state["cursor"] != "done":
        state["cursor"] = jumps[state["cursor"]](state)
    return state["response"]
