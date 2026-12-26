"""Hyperliquid live-chart + level-alert server.

One process does three things:
  1. serves the chart UI (index.html)
  2. proxies Hyperliquid candle history (avoids browser CORS)
  3. runs a background daemon that polls live prices and fires Telegram
     alerts when price crosses your drawn levels.

The daemon is independent of the browser, so once this is deployed to an
always-on host it alerts 24/7 whether or not the chart tab is open.

Run:  TELEGRAM_BOT_TOKEN=... TELEGRAM_CHAT_ID=... python3 server.py
Open: http://127.0.0.1:8000
"""
import asyncio, bisect, collections, gzip, hashlib, hmac, html, json, math, os, re, ssl, statistics, time
import datetime as dt
from pathlib import Path
from urllib.parse import quote
from aiohttp import web, ClientSession, TCPConnector, ClientTimeout, WSMsgType


def _ssl_context():
    """Python builds without a CA bundle can't verify TLS; prefer certifi."""
    try:
        import certifi
        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        try:
            return ssl.create_default_context()
        except Exception:
            return False  # last resort: disable verification

BASE = Path(__file__).parent
# STATE_DIR keeps alerts/settings on a persistent volume so they survive
# container redeploys (e.g. on Coolify). Defaults to the app folder locally.
STATE_DIR = Path(os.environ.get("STATE_DIR", BASE))
STATE_DIR.mkdir(parents=True, exist_ok=True)
LEVELS_FILE = STATE_DIR / "levels.json"
HL_INFO = "https://api.hyperliquid.xyz/info"


def _load_dotenv():
    """Read KEY=VALUE lines from chart-alerts/.env (gitignored) so secrets
    don't have to live in the shell command or anywhere committed."""
    f = BASE / ".env"
    if f.exists():
        for line in f.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


_load_dotenv()
TG_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "")
POLL_SECONDS = int(os.environ.get("ALERT_POLL_SECONDS", "5"))
PORT = int(os.environ.get("PORT", "8000"))
HOST = os.environ.get("HOST", "0.0.0.0")  # 0.0.0.0 = reachable from your phone on the same Wi-Fi
APP_PASSWORD = os.environ.get("APP_PASSWORD", "")  # if set, the UI requires this password

# Option data: MarketData.app (free plan = 100 credits a day, 1 credit per 1,000
# contracts). The key only ever comes from the environment.
MD_TOKEN = os.environ.get("MARKETDATA_TOKEN", "").strip()
MD_BASE = "https://api.marketdata.app/v1/options/chain"
# Only these load by themselves, once a day (S&P 500 and Nasdaq-100, ~46
# credits). Every other symbol loads only when 📌 is pressed.
OPT_DAILY = ("xyz:SP500", "xyz:XYZ100")

levels_lock = asyncio.Lock()

# ---------- safe state files ----------
# Every save goes to a temp file that then replaces the real one, so a crash
# mid-save can't leave half a file. The small, hard-to-recreate files are also
# copied once a day to STATE_DIR/backups (last 14 days). A file that can't be
# read is kept next to the original and the newest good backup is used.
BACKUP_DIR = STATE_DIR / "backups"
BACKUP_FILES = ("levels.json", "settings.json", "indicators.json",
                "journal.json", "option_history.json")
BACKUP_KEEP = 14


def write_text_safe(path, text):
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def read_state(path, kind, default):
    """Load a JSON state file; fall back to the newest readable backup."""
    if not path.exists():
        return default
    try:
        d = json.loads(path.read_text())
        if isinstance(d, kind):
            return d
        raise ValueError("unexpected content")
    except Exception as e:
        print("state file unreadable", path.name, e)
    try:
        os.replace(path, path.with_name(f"{path.name}.unreadable-{int(time.time())}"))
    except Exception as e:
        print("couldn't set aside", path.name, e)
    for b in sorted(BACKUP_DIR.glob(f"*/{path.name}"), reverse=True):
        try:
            d = json.loads(b.read_text())
            if isinstance(d, kind):
                print("restored", path.name, "from backup", b.parent.name)
                write_text_safe(path, json.dumps(d))
                return d
        except Exception:
            continue
    return default


def daily_backup():
    day = BACKUP_DIR / dt.datetime.now(dt.timezone.utc).date().isoformat()
    if day.exists():
        return
    day.mkdir(parents=True)
    for name in BACKUP_FILES:
        f = STATE_DIR / name
        if f.exists():
            write_text_safe(day / name, f.read_text())
    for old in sorted(p for p in BACKUP_DIR.iterdir() if p.is_dir())[:-BACKUP_KEEP]:
        for f in old.iterdir():
            f.unlink()
        old.rmdir()


# ---------- Hyperliquid requests ----------
# Hyperliquid allows 1200 "weight" a minute per IP address. Staying below it
# matters: refused requests are what used to cause false alerts.
HL_WEIGHT = {"l2Book": 2}
_hl_used = collections.deque()  # (time, weight) of the last minute


async def hl_info(session, body, background=False):
    """POST to the info API within the weight budget. Raises on any failure, so
    callers can tell "no data" from "request failed". background=True leaves
    room for alerts."""
    w = HL_WEIGHT.get(body.get("type"), 26)  # 20 + size surcharge on candles
    cap = 700 if background else 1100
    while True:
        now = time.monotonic()
        while _hl_used and now - _hl_used[0][0] > 60:
            _hl_used.popleft()
        if sum(x for _, x in _hl_used) + w <= cap:
            break
        await asyncio.sleep(0.5)
    _hl_used.append((now, w))
    async with session.post(HL_INFO, json=body) as r:
        if r.status != 200:
            raise RuntimeError(f"Hyperliquid answered {r.status}")
        return await r.json()


def _auth_token():
    return hashlib.sha256(("hlchart:" + APP_PASSWORD).encode()).hexdigest()[:32]


LOGIN_HTML = """<!doctype html><meta name=viewport content="width=device-width,initial-scale=1">
<title>Sign in</title><style>body{background:#0a0c10;color:#e6edf6;font-family:ui-monospace,monospace;
display:flex;height:100vh;align-items:center;justify-content:center;margin:0}form{background:#11151c;
border:1px solid #1b2230;border-radius:12px;padding:24px;width:260px}h3{margin:0 0 14px}input{width:100%;
box-sizing:border-box;background:#0a0c10;border:1px solid #1b2230;color:#e6edf6;border-radius:7px;padding:10px;
font:inherit}button{width:100%;margin-top:10px;background:#1f6feb;border:0;color:#fff;border-radius:7px;
padding:10px;cursor:pointer;font:inherit}.e{color:#ef5350;font-size:12px;margin-top:8px;min-height:14px}</style>
<form method=post action=/login><h3>⚡ HL Chart</h3>
<input name=password type=password placeholder=password autofocus>
<button>Sign in</button><div class=e>__ERR__</div></form>"""


@web.middleware
async def auth_mw(request, handler):
    if not APP_PASSWORD or request.path == "/login":
        return await handler(request)
    if hmac.compare_digest(request.cookies.get("auth", ""), _auth_token()):
        return await handler(request)
    if request.path.startswith("/api/"):  # the page sends you to /login on 401
        return web.json_response({"error": "signed out"}, status=401)
    raise web.HTTPFound("/login")


# Wrong passwords per visitor: 8 in 15 minutes, then wait.
LOGIN_TRIES, LOGIN_WINDOW = 8, 900
_login_fails = {}  # visitor address -> [times]


def _visitor(request):
    """The proxy (Coolify) adds the real address as the last X-Forwarded-For."""
    fwd = request.headers.get("X-Forwarded-For", "").split(",")[-1].strip()
    return fwd or request.remote or "?"


async def login_get(request):
    return web.Response(text=LOGIN_HTML.replace("__ERR__", ""), content_type="text/html")


async def login_post(request):
    now, who = time.time(), _visitor(request)
    for k in [k for k, v in _login_fails.items() if now - v[-1] > LOGIN_WINDOW]:
        del _login_fails[k]
    fails = [t for t in _login_fails.get(who, []) if now - t < LOGIN_WINDOW]
    if len(fails) >= LOGIN_TRIES:
        return web.Response(text=LOGIN_HTML.replace(
            "__ERR__", "Too many wrong passwords. Try again in 15 minutes."),
            content_type="text/html", status=429)
    data = await request.post()
    if hmac.compare_digest(str(data.get("password", "")).encode(), APP_PASSWORD.encode()):
        _login_fails.pop(who, None)
        r = web.HTTPFound("/")
        r.set_cookie("auth", _auth_token(), max_age=2592000, httponly=True, samesite="Lax")
        return r
    _login_fails[who] = fails + [now]
    return web.Response(text=LOGIN_HTML.replace("__ERR__", "Wrong password"),
                        content_type="text/html")


def load_levels():
    return read_state(LEVELS_FILE, list, [])


def save_levels(levels):
    write_text_safe(LEVELS_FILE, json.dumps(levels, indent=2))


def drop_long_setups(levels):
    """The one-tap "Long setup" alert was retired at the owner's request, so
    saved ones are deleted at startup. Other score alerts are kept."""
    kept = [l for l in levels
            if not (l.get("kind") == "score" and l.get("note") == "🟢 LONG setup")]
    if len(kept) != len(levels):
        print(f"removed {len(levels) - len(kept)} Long setup alert(s)")
        save_levels(kept)
    return kept


LEVELS = drop_long_setups(load_levels())

SETTINGS_FILE = STATE_DIR / "settings.json"


def load_settings():
    return read_state(SETTINGS_FILE, dict, {})


SETTINGS = load_settings()


def save_settings():
    write_text_safe(SETTINGS_FILE, json.dumps(SETTINGS))


def muted():
    return bool(SETTINGS.get("muted"))


# INDICATORS are the chart overlays (VWAP/EMA/etc). Stored server-side so the
# same setup shows on every device, instead of per-browser localStorage.
INDICATORS_FILE = STATE_DIR / "indicators.json"


def load_indicators():
    return read_state(INDICATORS_FILE, list, None)


def save_indicators(inds):
    write_text_safe(INDICATORS_FILE, json.dumps(inds, indent=2))


# OUTBOX is a durable queue of alert messages waiting for Telegram confirmation.
# Messages persist to disk, so a network blip, Telegram outage, or container
# restart can never silently drop an alert — it's retried every poll until
# Telegram replies ok:true.
OUTBOX_FILE = STATE_DIR / "outbox.json"
OUTBOX_OLD_FILE = STATE_DIR / "outbox_old.json"  # never sent, never deleted


def _set_aside(texts):
    kept = read_state(OUTBOX_OLD_FILE, list, [])
    write_text_safe(OUTBOX_OLD_FILE, json.dumps((kept + texts)[-500:]))


def load_outbox():
    """Entries are {"t": queued at, "text": html}. Plain strings come from the
    version that couldn't deliver messages containing "<": those are old, so
    they are set aside in outbox_old.json instead of arriving all at once."""
    data = read_state(OUTBOX_FILE, list, [])
    old = [m for m in data if isinstance(m, str)]
    if old:
        _set_aside(old)
        data = [m for m in data if not isinstance(m, str)]
        write_text_safe(OUTBOX_FILE, json.dumps(data))
    # unsent messages of the retired Long setup alert and daily LONG scan
    kept = [m for m in data
            if "🟢 LONG setup" not in m["text"] and "<b>LONG scan</b>" not in m["text"]]
    if len(kept) != len(data):
        write_text_safe(OUTBOX_FILE, json.dumps(kept))
    return kept


PENDING = load_outbox()


def queue_message(text):
    PENDING.append({"t": int(time.time()), "text": text})
    save_outbox()


def save_outbox():
    write_text_safe(OUTBOX_FILE, json.dumps(PENDING))


# OPTHIST records one option-level snapshot per coin per day so you can chart how
# max pain / walls / gamma flip drift over time. Builds forward from first use
# (historical OI isn't available for free). { coin: { "YYYY-MM-DD": {...} } }
OPTHIST_FILE = STATE_DIR / "option_history.json"


def load_opthist():
    return read_state(OPTHIST_FILE, dict, {})


OPTHIST = load_opthist()


def save_opthist():
    write_text_safe(OPTHIST_FILE, json.dumps(OPTHIST))


def record_opt_snapshot(coin, res):
    """Stored under the day the data describes, not the day it was fetched."""
    if not coin or not res or res.get("error"):
        return
    day = res["data_date"]
    if day in OPTHIST.get(coin, {}):
        return
    h = OPTHIST.setdefault(coin, {})
    h[day] = {k: res.get(k) for k in
              ("max_pain", "call_wall", "put_wall", "gamma_flip", "spot")}
    # keep the most recent ~180 days per coin
    if len(h) > 180:
        for d in sorted(h)[:-180]:
            h.pop(d, None)
    save_opthist()


# JOURNAL logs every fired alert with its entry price, then fills in where
# price actually went +1h/+4h/+1d later — so you can SEE which setups work
# on your coins instead of guessing. Feeds the 📒 view in the UI.
JOURNAL_FILE = STATE_DIR / "journal.json"
J_HORIZONS = {"1h": 3600, "4h": 14400, "1d": 86400}


def load_journal():
    return read_state(JOURNAL_FILE, list, [])


JOURNAL = load_journal()


def save_journal():
    write_text_safe(JOURNAL_FILE, json.dumps(JOURNAL))


def journal_add(coin, label, price, why=None):
    """why = list of '✔/✘ condition' strings — market state at fire time.
    dd/up = running max drawdown / max rise %, updated for 24h after entry."""
    if price is None:
        return
    JOURNAL.append({"id": str(int(time.time() * 1000)), "ts": int(time.time()),
                    "coin": coin, "label": (label or "alert").strip()[:80],
                    "price": float(price), "out": {}, "why": why or [],
                    "dd": 0.0, "up": 0.0})
    if len(JOURNAL) > 600:
        del JOURNAL[:len(JOURNAL) - 600]
    save_journal()


async def snapshot_why(session, coin, cx, background=False):
    """Evaluate the clean-core checklist right now — stored in the journal so
    you can later see WHAT the market looked like when a level was hit."""
    try:
        cm = {(coin, tf): await get_candles(session, coin, tf, live=False, background=background)
              for tf in ("4h", "1d")}
        if not all(cm.values()):
            return None  # no data is not "0 of 6"
        fake = {"coin": coin, "timeframe": "4h", "confirm": "close"}
        checks = [
            ({"type": "trend", "dir": "up", "emaLen": 50, "lookback": 50,
              "thresh": 70, "tf": "1d"}, "1d trend up"),
            ({"type": "ema", "op": ">", "period": 200}, "above EMA200"),
            ({"type": "vwap", "op": ">", "anchor": "week"}, "above wkVWAP"),
            ({"type": "volspike", "mult": 1.5, "period": 20, "green": "1"}, "vol≥1.5× green"),
            ({"type": "rsiband", "lo": 40, "hi": 65, "period": 14}, "RSI 40–65"),
            ({"type": "funding", "op": "<", "value": 0.0001}, "funding cool"),
        ]
        base = ctx_from(fake, cx, cm)
        out = []
        for c, lab in checks:
            cctx = ctx_from(fake, cx, cm, tf=c.get("tf")) if c.get("tf") else base
            out.append(("✔ " if eval_condition(c, cctx) else "✘ ") + lab)
        return out
    except Exception:
        return None


async def price_at(session, coin, ts):
    """Price at a past moment from the finest candles that still exist, or None."""
    for tf in ("1m", "1h"):
        sec = _TF_SEC[tf]
        data = await hl_info(session, {"type": "candleSnapshot", "req": {
            "coin": coin, "interval": tf, "startTime": int((ts - sec) * 1000),
            "endTime": int((ts + sec) * 1000)}}, background=True)
        rows = [c for c in data or [] if c["t"] / 1000 <= ts]
        if rows:
            return float(rows[-1]["c"] if tf == "1m" else rows[-1]["o"])
    return None


def journal_due():
    """(entry, horizon) pairs whose outcome is now measurable."""
    now = time.time()
    return [(e, h) for e in JOURNAL for h, s in J_HORIZONS.items()
            if h not in (e.get("out") or {}) and now >= e["ts"] + s]


# Short-lived caches so score/confluence conditions can use option levels and
# the live order book without hammering the feeds every 5s poll.
_book_cond_cache = {}


async def get_option_levels_cached(coin, mode="near"):
    """Option levels for alert conditions, from saved data only: alerts must
    never spend download credits. Data older than OPT_ALERT_MAX_DAYS returns an
    error dict, which conditions treat as "not met"."""
    chain = await load_chain(_opt_symbol(coin))
    if not chain:
        return {"error": "No saved option data."}
    age = (_utc_now().date() - dt.date.fromisoformat(chain["date"])).days
    if age > OPT_ALERT_MAX_DAYS:
        return {"error": "Saved option data is too old."}
    return await levels_from_chain(chain, mode)


async def get_book_cached(session, coin, ttl=60):
    """All zones of the medium grid, or {"error"}. Failures aren't cached."""
    ent = _book_cond_cache.get(coin)
    if ent and time.time() - ent[0] < ttl:
        return ent[1]
    try:
        bid, ask, book = await get_mid_and_book(session, coin, 3)
    except Exception as e:
        return {"error": str(e)}
    res = {"mid": (bid + ask) / 2,
           "bids": [{"px": z["hi"], "notional": z["ntl"]} for z in book["bids"]],
           "asks": [{"px": z["lo"], "notional": z["ntl"]} for z in book["asks"]]}
    _book_cond_cache[coin] = (time.time(), res)
    return res


# ---------- HTTP handlers ----------
async def index(request):
    # learn the app's own address for chart links in Telegram; only from a
    # signed-in visit, so a stranger can't change it
    host = request.headers.get("X-Forwarded-Host") or request.host
    if APP_PASSWORD and not re.match(r"(localhost|127\.|192\.168\.|10\.)", host):
        url = f"{request.headers.get('X-Forwarded-Proto', request.scheme).split(',')[0]}://{host}"
        if re.fullmatch(r"https?://[\w.:-]+", url) and SETTINGS.get("public_url") != url:
            SETTINGS["public_url"] = url
            save_settings()
    return web.FileResponse(BASE / "index.html")


async def api_candles(request):
    coin = request.query.get("coin", "xyz:MU")
    interval = request.query.get("interval", "4h")
    days = float(request.query.get("days", "90"))
    now = int(time.time() * 1000)
    body = {"type": "candleSnapshot", "req": {
        "coin": coin, "interval": interval,
        "startTime": now - int(days * 86400 * 1000), "endTime": now}}
    try:
        data = await hl_info(request.app["session"], body)
    except Exception as e:
        return web.json_response({"error": str(e)}, status=502)
    out = []
    if data:
        for c in data:
            out.append({"time": c["t"] // 1000, "open": float(c["o"]),
                        "high": float(c["h"]), "low": float(c["l"]),
                        "close": float(c["c"]), "volume": float(c["v"])})
    return web.json_response(out)


async def api_markets(request):
    """List tradable xyz: markets sorted by 24h notional volume (busiest first)."""
    try:
        m = await hl_info(request.app["session"], {"type": "metaAndAssetCtxs", "dex": "xyz"})
        uni, ctx = m[0]["universe"], m[1]
        out = []
        for i, a in enumerate(uni):
            if a.get("isDelisted"):
                continue
            try:
                vol = float(ctx[i].get("dayNtlVlm", 0))
            except Exception:
                vol = 0.0
            out.append({"coin": a["name"], "sym": a["name"].split(":", 1)[1], "vol": vol})
        out.sort(key=lambda x: -x["vol"])
        return web.json_response(out)
    except Exception as e:
        return web.json_response({"error": str(e)}, status=502)


async def api_get_levels(request):
    async with levels_lock:
        return web.json_response(LEVELS)


def _new_id():
    n, used = int(time.time() * 1000), {l["id"] for l in LEVELS}
    while str(n) in used:  # two alerts created in the same millisecond
        n += 1
    return str(n)


async def api_create_level(request):
    b = await request.json()
    kind = b.get("kind", "level")          # level (horizontal) | line (diagonal)
    p1, p2 = b.get("p1"), b.get("p2")      # each {"t": unix_seconds, "price": float}
    price = b.get("price")
    if price is None and p1:
        price = p1.get("price")
    async with levels_lock:
        lvl = {
            "id": _new_id(),
            "coin": b["coin"],
            "kind": kind,
            "price": float(price) if price is not None else 0.0,  # level/line nominal; n/a for confluence
            "p1": p1, "p2": p2,
            "type": b.get("type", "trend"),  # trend | ray | extended (display only)
            "direction": b.get("direction", "cross"),  # cross | up | down
            "repeat": b.get("repeat", "always"),  # always (every cross) | once (fire then disarm)
            "confirm": b.get("confirm", "close" if kind == "confluence" else "intrabar"),
            "timeframe": b.get("timeframe", "4h"),
            "conditions": b.get("conditions"),  # confluence/score: list of {type, op, value, tf, ...}
            "threshold": b.get("threshold"),   # score: min points to fire
            "note": b.get("note", ""),
            "alert_enabled": bool(b.get("alert_enabled", False)),
            "color": b.get("color", "#2962FF"),
            "ratios": b.get("ratios"),        # fib: list of retracement ratios
            "fib_prices": b.get("fib_prices"),  # fib: parallel list of prices
            "wall": b.get("wall"),            # order-book wall: {side, lo, hi, ntl}
            "sides": {},                       # per-target arming state
            "last_met": None,                  # confluence arming state
        }
        LEVELS.append(lvl)
        save_levels(LEVELS)
    return web.json_response(lvl)


async def api_update_level(request):
    lid = request.match_info["id"]
    b = await request.json()
    async with levels_lock:
        for l in LEVELS:
            if l["id"] == lid:
                for k in ("price", "direction", "repeat", "confirm", "timeframe",
                          "conditions", "note", "alert_enabled", "color", "threshold",
                          "kind"):  # kind: only confluence<->score via the ✎ editor
                    if k in b:
                        l[k] = b[k]
                if set(b) - {"note", "color", "repeat"}:  # re-arm after a real edit
                    l["sides"], l["hot"] = {}, {}
                    l["last_met"] = l["last_fired"] = None
                save_levels(LEVELS)
                return web.json_response(l)
    return web.json_response({"error": "not found"}, status=404)


async def api_delete_level(request):
    lid = request.match_info["id"]
    async with levels_lock:
        before = len(LEVELS)
        LEVELS[:] = [l for l in LEVELS if l["id"] != lid]
        save_levels(LEVELS)
    return web.json_response({"deleted": before - len(LEVELS)})


async def api_watchlist(request):
    """⭐ Personal watchlist (stored in settings, syncs across devices).
    GET -> {coins, rows:[{coin,px,chg,vol}]} with a live snapshot.
    PUT {coins:[...]} -> replace the list."""
    if request.method == "PUT":
        b = await request.json()
        coins = b.get("coins")
        if isinstance(coins, list):
            seen, clean = set(), []
            for c in coins:
                if isinstance(c, str) and c and c not in seen:
                    seen.add(c); clean.append(c)
            SETTINGS["watchlist"] = clean[:60]
            save_settings()
    coins = SETTINGS.get("watchlist") or []
    rows = []
    if coins:
        session = request.app["session"]
        ctxmap = {}
        for dex in sorted(set(c.split(":")[0] for c in coins if ":" in c)):
            try:
                m = await hl_info(session, {"type": "metaAndAssetCtxs", "dex": dex})
                for i, a in enumerate(m[0]["universe"]):
                    ctxmap[a["name"]] = m[1][i]
            except Exception as e:
                print("watchlist ctx error", dex, e)
        for c in coins:
            ctx = ctxmap.get(c) or {}
            px = _f(ctx.get("markPx"))
            prev = _f(ctx.get("prevDayPx"))
            chg = round((px - prev) / prev * 100, 2) if (px and prev) else None
            rows.append({"coin": c, "px": px, "chg": chg,
                         "vol": _f(ctx.get("dayNtlVlm")) or 0})
    return web.json_response({"coins": coins, "rows": rows})


async def api_mute(request):
    """GET -> current mute state; POST {muted:bool} -> set it. Muting silences
    all Telegram sends without deleting alerts; arming state keeps updating so
    you don't get a backlog when you unmute."""
    if request.method == "POST":
        b = await request.json()
        SETTINGS["muted"] = bool(b.get("muted"))
        save_settings()
    return web.json_response({"muted": muted()})


async def api_indicators(request):
    """GET -> saved chart indicators (list, or null if none saved yet);
    PUT [..] -> replace the whole list. Shared across all devices."""
    if request.method == "PUT":
        b = await request.json()
        if not isinstance(b, list):
            return web.json_response({"error": "expected a list"}, status=400)
        save_indicators(b)
        return web.json_response(b)
    return web.json_response(load_indicators())


# ---------- option data ----------
# One full chain per symbol is saved in STATE_DIR/option_chains, so expiry
# modes, alerts and restarts all reuse a single download.
CHAIN_DIR = STATE_DIR / "option_chains"
OPT_ALERT_MAX_DAYS = 7
# A US session's chain becomes "historical" (the cheap, free-plan kind) at the
# NEXT session's open, 9:30 New York = 13:30/14:30 UTC. Credits reset then too.
OPT_READY_MIN = 14 * 60 + 35  # 14:35 UTC, safe in summer and winter
_chains = {}       # sym -> saved chain
_levels_memo = {}  # sym -> {(chain date, today, mode or "gamma"): result}
_opt_locks = {}    # sym -> lock, so a double tap can't pay twice


def _utc_now():
    return dt.datetime.now(dt.timezone.utc)


def _opt_symbol(coin):
    """HL symbol (xyz:NVDA) -> option underlying (NVDA). Price scales verified
    1:1 for the two indices: xyz:SP500≈SPX, xyz:XYZ100≈NDX."""
    sym = coin.split(":")[-1].upper()
    return {"SP500": "SPX", "XYZ100": "NDX"}.get(sym, sym)


def _prev_weekday(d):
    d -= dt.timedelta(days=1)
    while d.weekday() > 4:
        d -= dt.timedelta(days=1)
    return d


def expected_chain_date(now):
    """Newest session whose chain should be available. Ignores US holidays;
    fetch_chain steps back a day when the provider has nothing."""
    last = _prev_weekday(now.date())
    opened = now.weekday() < 5 and now.hour * 60 + now.minute >= OPT_READY_MIN
    return last if opened else _prev_weekday(last)


async def load_chain(sym):
    if sym not in _chains:
        f = CHAIN_DIR / f"{sym}.json"
        if not re.fullmatch(r"[A-Z0-9.]+", sym) or not f.exists():
            return None
        try:
            _chains[sym] = json.loads(await asyncio.to_thread(f.read_text))
        except Exception as e:
            print("option chain unreadable", sym, e)
            return None
    return _chains[sym]


def _write_chain(sym, chain):
    CHAIN_DIR.mkdir(parents=True, exist_ok=True)
    tmp = CHAIN_DIR / f"{sym}.tmp"
    tmp.write_text(json.dumps(chain, separators=(",", ":")))
    tmp.replace(CHAIN_DIR / f"{sym}.json")


def _parse_chain(j):
    """Column arrays -> [[expiry, "C"/"P", strike, open interest, iv], ...]"""
    rows = []
    for exp, side, strike, oi, iv in zip(j["expiration"], j["side"], j["strike"],
                                         j["openInterest"], j["iv"]):
        if exp is None or strike is None or side not in ("call", "put"):
            continue
        day = dt.datetime.fromtimestamp(exp, dt.timezone.utc).date().isoformat()
        rows.append([day, "C" if side == "call" else "P", float(strike), oi or 0, iv or 0])
    spot = next((_f(p) for p in j["underlyingPrice"] if p), None)
    return rows, spot


async def fetch_chain(session, sym, asked):
    """Download one full chain for `asked`, or the nearest earlier session.
    Returns (chain, None) or (None, error text). Days without data are free."""
    if not MD_TOKEN:
        return None, "Option data key missing: add MARKETDATA_TOKEN in Coolify, then redeploy."
    if not re.fullmatch(r"[A-Z0-9.]+", sym):
        return None, f"No options data for {sym}."
    day = asked
    for _ in range(3):
        params = {"date": day.isoformat(), "expiration": "all",
                  "columns": "expiration,side,strike,openInterest,iv,underlyingPrice"}
        try:
            async with session.get(f"{MD_BASE}/{sym}/", params=params,
                                   headers={"Authorization": f"Bearer {MD_TOKEN}"},
                                   timeout=ClientTimeout(total=90)) as r:
                status = r.status
                body = await r.json(content_type=None) if status in (200, 203) else None
            if body is not None:
                rows, spot = await asyncio.to_thread(_parse_chain, body)
                if rows:
                    return {"sym": sym, "asked": asked.isoformat(), "date": day.isoformat(),
                            "spot": spot, "rows": rows}, None
        except Exception as e:
            print("option fetch error", sym, type(e).__name__)
            return None, "Couldn't reach the option data provider. Try again later."
        if status == 401:
            return None, "The option data key was rejected. Check MARKETDATA_TOKEN in Coolify."
        if status == 403:  # one IP address at a time; clears after 5 minutes
            return None, "The data provider blocked this connection for a few minutes. Try again in 5 minutes."
        if status == 429:
            return None, "Today's free option data limit is used up."
        if status not in (200, 203, 402, 404):
            return None, f"Option data provider error ({status}). Try again later."
        day = _prev_weekday(day)
    return None, f"No options data for {sym}."


async def get_chain(session, sym):
    """Saved chain if it is the newest available, else download it. When the
    download fails, the last saved chain is returned with the error text."""
    async with _opt_locks.setdefault(sym, asyncio.Lock()):
        asked = expected_chain_date(_utc_now())
        saved = await load_chain(sym)
        if saved and saved["asked"] >= asked.isoformat():
            return saved, None
        chain, err = await fetch_chain(session, sym, asked)
        if err:
            return saved, err
        _chains[sym] = chain
        try:
            await asyncio.to_thread(_write_chain, sym, chain)
        except Exception as e:
            print("option chain not saved", sym, e)
        return chain, None


def _bs_gamma(S, K, sigma, T):
    """Black-Scholes gamma (r=0). Same for calls and puts."""
    if S <= 0 or K <= 0 or sigma <= 0 or T <= 0:
        return 0.0
    d1 = (math.log(S / K) + 0.5 * sigma * sigma * T) / (sigma * math.sqrt(T))
    return math.exp(-0.5 * d1 * d1) / math.sqrt(2 * math.pi) / (S * sigma * math.sqrt(T))


async def compute_option_levels(session, coin, mode="near"):
    """Option levels for a symbol, downloading at most once per data day.
    Returns dict ("error" on failure; "stale" when only older data is left)."""
    chain, err = await get_chain(session, _opt_symbol(coin))
    if not chain:
        return {"error": err}
    res = await levels_from_chain(chain, mode)
    return dict(res, stale=err) if err else res


async def compute_qqq_on_ndx(session, mode="near"):
    """QQQ option levels converted to the Nasdaq-100 index scale, so they can
    be drawn on XYZ100. The ratio is NDX close / QQQ close of the SAME session;
    across different days it would include that day's market move."""
    ndx, err = await get_chain(session, "NDX")
    if not ndx:
        return {"error": f"QQQ levels need NDX data first. {err}"}
    qqq, qerr = await get_chain(session, "QQQ")
    if not qqq:
        return {"error": qerr}
    if qqq["date"] != ndx["date"] or not (ndx["spot"] and qqq["spot"]):
        return {"error": qerr or err or "QQQ and NDX data are from different days. Try again later."}
    res = await levels_from_chain(qqq, mode)
    if res.get("error"):
        return res
    ratio = ndx["spot"] / qqq["spot"]
    res = dict(res, ratio=round(ratio, 4), spot=ndx["spot"])
    for k in ("max_pain", "call_wall", "put_wall", "gamma_flip"):
        if res[k] is not None:
            res[k] = round(res[k] * ratio, 2)
    return dict(res, stale=qerr or err) if (qerr or err) else res


async def levels_from_chain(chain, mode):
    """Memoised, and computed off the event loop: an index chain has ~30,000
    contracts, which would stall alerts for seconds."""
    today = _utc_now().date()
    memo = _levels_memo.get(chain["sym"], {})
    tag = (chain["date"], today)
    gkey, key = tag + ("gamma",), tag + (mode,)
    if key not in memo:
        memo = {k: v for k, v in memo.items() if k[:2] == tag}
        if gkey not in memo:
            memo[gkey] = await asyncio.to_thread(_gamma_levels, chain, today)
        memo[key] = await asyncio.to_thread(_wall_levels, chain, mode, today)
        _levels_memo[chain["sym"]] = memo
    res = memo[key]
    return res if res.get("error") else {**res, **memo[gkey]}


def _gamma_levels(chain, today):
    """Net GEX and gamma flip across ALL expiries."""
    spot = chain["spot"]
    gex_opts = []  # (strike, sign, oi, iv, T)
    for exp, cp, strike, oi, iv in chain["rows"]:
        T = (dt.date.fromisoformat(exp) - today).days / 365.0
        if oi > 0 and iv > 0 and T > 0:
            gex_opts.append((strike, 1 if cp == "C" else -1, oi, iv, T))

    # net dealer gamma at a trial spot (calls +, puts -); sign convention where
    # below the flip = short gamma (moves amplified), above = long gamma (dampened)
    def net_gamma(S):
        return sum(sign * oi * _bs_gamma(S, K, iv, T) for (K, sign, oi, iv, T) in gex_opts)

    gamma_flip = None
    net_gex = None
    if gex_opts and spot:
        # $ GEX at spot, in millions (per 1% move)
        net_gex = sum(sign * _bs_gamma(spot, K, iv, T) * oi * 100 * spot * spot * 0.01
                      for (K, sign, oi, iv, T) in gex_opts) / 1e6
        lo, hi, steps = spot * 0.6, spot * 1.4, 240
        prev = prev_s = None
        for i in range(steps + 1):
            S = lo + (hi - lo) * i / steps
            g = net_gamma(S)
            if prev is not None and ((prev <= 0 < g) or (prev >= 0 > g)):
                gamma_flip = round(prev_s + (S - prev_s) * (0 - prev) / (g - prev), 2)
                break
            prev, prev_s = g, S

    return {"gamma_flip": gamma_flip,
            "net_gex": round(net_gex, 1) if net_gex is not None else None}


def _wall_levels(chain, mode, today):
    """Max pain + call/put walls for one expiry.
    mode: "near" = nearest expiry (for SPX/NDX that's the DAILY; for most
    stocks the Friday weekly) · "week" = next Friday · "month" = 3rd-Friday
    opex (biggest OI, most structural)."""
    sym = chain["sym"]
    byexp = {}  # exp_date -> {"C": {strike: oi}, "P": {strike: oi}}
    for exp, cp, strike, oi, _iv in chain["rows"]:
        d = byexp.setdefault(exp, {"C": {}, "P": {}})
        d[cp][strike] = d[cp].get(strike, 0) + oi
    byexp = {dt.date.fromisoformat(k): v for k, v in byexp.items()}

    future = sorted(e for e in byexp if e >= today)
    if not future:
        return {"error": f"No upcoming expiry for {sym}."}
    if mode == "month":
        # standard monthly opex = 3rd Friday; else whatever is closest to ~30d
        m3 = [e for e in future if e.weekday() == 4 and 15 <= e.day <= 21]
        exp = m3[0] if m3 else min(future, key=lambda e: abs((e - today).days - 30))
    elif mode == "week":
        # next Friday (the classic weekly) — falls back to nearest expiry
        fr = [e for e in future if e.weekday() == 4]
        exp = fr[0] if fr else future[0]
    else:
        exp = future[0]
    calls, puts = byexp[exp]["C"], byexp[exp]["P"]
    strikes = sorted(set(calls) | set(puts))
    if not strikes:
        return {"error": f"Empty option chain for {sym}."}

    def pain(S):
        tot = 0.0
        for K, oi in calls.items():
            if K < S:
                tot += oi * (S - K)
        for K, oi in puts.items():
            if K > S:
                tot += oi * (K - S)
        return tot

    return {
        "underlying": sym,
        "expiry": exp.isoformat(),
        "data_date": chain["date"],
        "spot": chain["spot"],
        "max_pain": min(strikes, key=pain),
        "call_wall": max(calls, key=lambda k: calls[k]) if calls else None,
        "put_wall": max(puts, key=lambda k: puts[k]) if puts else None,
    }


async def api_option_levels(request):
    """Live button: compute levels for a chosen expiry (?exp=near|week|month).
    Only 'near' snapshots feed the 📈 daily history (keeps the series apples-
    to-apples). ?src=qqq = QQQ levels on the Nasdaq-100 chart, not recorded."""
    coin = request.query.get("coin", "")
    mode = request.query.get("exp", "near")
    if mode not in ("near", "week", "month"):
        mode = "near"
    if request.query.get("src") == "qqq":
        if coin != "xyz:XYZ100":
            return web.json_response({"error": "QQQ levels are only for the Nasdaq-100 chart."})
        return web.json_response(await compute_qqq_on_ndx(request.app["session"], mode))
    res = await compute_option_levels(request.app["session"], coin, mode=mode)
    if mode == "near" and not res.get("stale"):
        record_opt_snapshot(coin, res)
    return web.json_response(res)


async def api_option_history(request):
    """Daily series of recorded option levels for charting the trend."""
    h = OPTHIST.get(request.query.get("coin", ""), {})
    return web.json_response([dict(date=d, **v) for d, v in sorted(h.items())])


# ---------- 📊 order book ----------
# Hyperliquid returns at most 20 price zones a side, `n_sig` significant
# figures wide. A zone's price is its FAR edge: bids are rounded down and asks
# up, so a "27900" sell zone on a 100-wide grid holds orders from 27800 to
# 27900 and price meets it at 27800. Everything below works with both edges.
_book_cache = {}  # (coin, n_sig) -> (fetched at, book)
WALL_MAX_PCT = 25.0  # orders further away than this say nothing about price


async def get_book(session, coin, n_sig, ttl=3):
    """{"bids"/"asks": [{lo, hi, ntl, n}] nearest first, "step"} or an exception."""
    ent = _book_cache.get((coin, n_sig))
    if ent and time.time() - ent[0] < ttl:
        return ent[1]
    j = await hl_info(session, {"type": "l2Book", "coin": coin, "nSigFigs": n_sig})
    levels = (j or {}).get("levels") or []
    if len(levels) < 2 or not levels[0] or not levels[1]:
        raise RuntimeError(f"no order book for {coin}")
    raw = []
    for side in levels[:2]:
        rows = [(_f(x.get("px")), _f(x.get("sz")), int(x.get("n") or 0)) for x in side]
        raw.append([r for r in rows if r[0] and r[1]])
    # grid width follows from the price; gaps between rows overstate it in thin books
    step = 10.0 ** (math.floor(math.log10(raw[0][0][0])) - n_sig + 1)
    book = {"step": step,
            "bids": [{"lo": p, "hi": p + step, "ntl": p * z, "n": n} for p, z, n in raw[0]],
            "asks": [{"lo": p - step, "hi": p, "ntl": p * z, "n": n} for p, z, n in raw[1]]}
    # zones can't start on the wrong side of the best price
    bb, ba = raw[0][0][0], raw[1][0][0]
    if n_sig >= 5:
        book["bid"], book["ask"] = bb, ba
        for z in book["bids"]:
            z["hi"] = z["lo"]
        for z in book["asks"]:
            z["lo"] = z["hi"]
    _book_cache[(coin, n_sig)] = (time.time(), book)
    return book


async def get_mid_and_book(session, coin, n_sig, ttl=3):
    """(best bid, best ask, book at n_sig) with zones clipped to the best prices."""
    top, book = await asyncio.gather(get_book(session, coin, 5, ttl),
                                     get_book(session, coin, n_sig, ttl))
    bid, ask = top["bid"], top["ask"]
    out = {"step": book["step"],
           "bids": [dict(z, hi=max(z["lo"], min(z["hi"], bid))) for z in book["bids"]],
           "asks": [dict(z, lo=min(z["hi"], max(z["lo"], ask))) for z in book["asks"]]}
    return bid, ask, out


def _median(vals):
    v = sorted(vals)
    return v[len(v) // 2] if v else 0.0


def _with_times(zones):
    """Add "times": zone size against the typical one of the 4 zones on each side
    of it. Books thin out with distance, so far zones say nothing about near ones."""
    for i, z in enumerate(zones):
        around = zones[max(0, i - 4):i] + zones[i + 1:i + 5]
        usual = _median([a["ntl"] for a in around])
        z["times"] = z["ntl"] / usual if usual and len(around) >= 4 else None
    return zones


def _narrow(zone, side, fine):
    """If most of a zone's money sits in one small part of it, return that part."""
    eps = fine["step"] * 0.01
    parts = [p for p in fine[side] if p["lo"] >= zone["lo"] - fine["step"] - eps
             and p["hi"] <= zone["hi"] + fine["step"] + eps
             and p["hi"] > zone["lo"] + eps and p["lo"] < zone["hi"] - eps]
    best = max(parts, key=lambda p: p["ntl"], default=None)
    if best and best["ntl"] >= 0.6 * zone["ntl"]:
        return best
    return None


async def compute_orderbook_walls(session, coin, min_notional=None, n_sig=3, per_side=6):
    """Heaviest resting-order zones near price. `px` is the edge price reaches
    first. `times` compares a zone with its neighbours: a deep market has $1M
    everywhere, so size alone doesn't make a wall.
    min_notional None = automatic: the biggest zone of each side, plus others at
    least twice their neighbours and not tiny next to the biggest."""
    if not coin:
        return {"error": "no coin"}
    try:
        bid, ask, book = await get_mid_and_book(session, coin, n_sig)
        fine = (await get_mid_and_book(session, coin, n_sig + 1))[2] if n_sig < 4 else None
    except Exception as e:
        return {"error": f"Order book not available right now: {e}"}
    mid = (bid + ask) / 2
    near = {s: [z for z in _with_times(book[s]) if abs((z["hi"] if s == "bids" else z["lo"]) - mid)
                / mid * 100 <= WALL_MAX_PCT] for s in ("bids", "asks")}
    out = {"coin": coin, "sym": coin.split(":")[-1], "mid": mid, "nSigFigs": n_sig}
    for side in ("bids", "asks"):
        rows = []
        top = max((z["ntl"] for z in near[side]), default=0)
        for z in near[side]:
            if (z["ntl"] < min_notional if min_notional is not None
                    else z["ntl"] < top and ((z["times"] or 0) < 2 or z["ntl"] < 0.15 * top)):
                continue
            part = _narrow(z, side, fine) if fine else None
            at = part or z
            px = at["hi"] if side == "bids" else at["lo"]
            rows.append({"px": round(px, 8), "lo": round(at["lo"], 8), "hi": round(at["hi"], 8),
                         "notional": round(at["ntl"], 2), "orders": at["n"],
                         "times": round(z["times"], 1) if z["times"] else None,
                         "dist": round((px - mid) / mid * 100, 2)})
        rows.sort(key=lambda r: -r["notional"])
        out[side] = rows[:per_side]
    return out


async def wall_size_now(session, coin, wall):
    """$ resting now in the price range of a saved wall alert, or None."""
    try:
        for ns in (4, 3, 2):
            _b, _a, book = await get_mid_and_book(session, coin, ns)
            rows = book["bids" if wall["side"] == "bid" else "asks"]
            lo, hi = float(wall["lo"]), float(wall["hi"])
            if min(z["lo"] for z in rows) <= lo and max(z["hi"] for z in rows) >= hi or ns == 2:
                eps = book["step"] * 0.01
                return sum(z["ntl"] for z in rows if z["hi"] > lo - eps and z["lo"] < hi + eps)
    except Exception as e:
        print("wall check failed", coin, e)
    return None


def _band_sum(rows, mid, pct, side):
    """$ within pct% of mid; a zone that is only partly inside counts partly."""
    tot = 0.0
    edge = mid * (1 - pct / 100) if side == "bids" else mid * (1 + pct / 100)
    for z in rows:
        w = z["hi"] - z["lo"]
        if side == "bids":
            share = 1.0 if z["lo"] >= edge else 0.0 if z["hi"] <= edge else (z["hi"] - edge) / w
        else:
            share = 1.0 if z["hi"] <= edge else 0.0 if z["lo"] >= edge else (edge - z["lo"]) / w
        tot += z["ntl"] * share
    return tot


async def api_book_dominance(request):
    """⚖️ Resting $ on each side within a user-chosen ±near% of price, from the
    finest zones that reach that far. There is no whole-book figure: far-away
    zones hold orders at half or triple the price, which say nothing."""
    coin = request.query.get("coin", "")
    try:
        near_pct = max(0.1, min(25.0, float(request.query.get("near", 2))))
    except Exception:
        near_pct = 2.0
    session = request.app["session"]
    try:
        for ns in (4, 3, 2):
            bid, ask, book = await get_mid_and_book(session, coin, ns)
            mid = (bid + ask) / 2
            reach = min((mid - book["bids"][-1]["lo"]), (book["asks"][-1]["hi"] - mid)) / mid * 100
            if reach >= near_pct:
                break
    except Exception as e:
        return web.json_response({"error": f"Order book not available right now: {e}"}, status=502)
    return web.json_response({
        "bid_near": round(_band_sum(book["bids"], mid, near_pct, "bids"), 2),
        "ask_near": round(_band_sum(book["asks"], mid, near_pct, "asks"), 2),
        "near_pct": near_pct})


async def api_orderbook_walls(request):
    """Live button. Query: coin, min ($, empty = automatic), agg (2-4)."""
    try:
        min_n = max(0.0, float(request.query["min"]))
    except Exception:
        min_n = None
    try:
        n_sig = max(2, min(4, int(float(request.query.get("agg", 3)))))
    except Exception:
        n_sig = 3
    return web.json_response(await compute_orderbook_walls(
        request.app["session"], request.query.get("coin", ""), min_n, n_sig))


# ---------- live trade stream: ⚡ fills and 🐋 whales ----------
# One WebSocket delivers every trade of every coin, day and night. Both views
# are built from it, so they are complete whether or not the page is open.
HL_WS = "wss://api.hyperliquid.xyz/ws"
WHALE_MIN_USD = float(os.environ.get("WHALE_MIN_USD", "25000"))  # recording floor
WHALE_WATCH_ENV = os.environ.get("WHALE_WATCH", "").strip()  # empty = all coins
WHALES_FILE = STATE_DIR / "whales.json"
FLOW_FILE = STATE_DIR / "fills.json"
WHALE_KEEP_DAYS = 180
WHALE_KEEP_RECENT = 1500      # newest entries of any size, per coin
WHALE_KEEP_BIG = 2500         # plus this many older ones of at least WHALE_BIG_USD
WHALE_BIG_USD = 100000.0
FLOW_BUCKET = 300             # fills are summed per 5 minutes
FLOW_KEEP = 24 * 3600
# One decision to buy usually arrives as many fills: an order sweeping several
# prices, or a big order cut into slices (Hyperliquid's own TWAP sends one every
# 30 s). Fills by the same trader on the same side join one entry while the
# pauses stay under ENTRY_GAP and the whole entry under ENTRY_MAX.
ENTRY_GAP, ENTRY_MAX = 35, 300


def load_whales():
    """Older versions saved some fills again after every reconnect: drop repeats."""
    out = {}
    for coin, lst in read_state(WHALES_FILE, dict, {}).items():
        uniq = {(w["t"], w["px"], w["sz"], w["side"]): w for w in lst}
        out[coin] = sorted(uniq.values(), key=lambda w: w["t"])
    return out


WHALES = load_whales()
# coin -> {bucket start (s): {zone price (4 sig figs): [buy $, sell $, trades]}}
FLOW = {}
_last_trade = {}   # coin -> time (ms) of the newest trade counted
_same_ms = {}      # coin -> trade ids counted at exactly that time
_entries = {}      # (coin, side, trader) -> entry still being built
_whale_watching = set()
_stream = {"since": None, "last": 0.0}  # connected since / last message
_dirty = {"whales": False, "flow": False}


def load_flow():
    d = read_state(FLOW_FILE, dict, {})
    try:
        for c, bs in (d.get("flow") or {}).items():
            FLOW[c] = {int(b): {float(p): v for p, v in z.items()} for b, z in bs.items()}
        _last_trade.update(d.get("last") or {})
        _same_ms.update({c: set(v) for c, v in (d.get("ids") or {}).items()})
    except Exception as e:
        print("fills history unreadable", e)
        FLOW.clear()


load_flow()


def _coin_parts(d):
    for coin in list(d):
        yield f"{json.dumps(coin)}:{json.dumps(d[coin], separators=(',', ':'))}"


def _flow_text(parts):
    ids = {c: list(v) for c, v in _same_ms.items()}
    return (f'{{"flow":{{{",".join(parts)}}},"last":{json.dumps(_last_trade)},'
            f'"ids":{json.dumps(ids)}}}')


def _trim_flow():
    cut = time.time() - FLOW_KEEP - FLOW_BUCKET
    for bs in FLOW.values():
        for b in [b for b in bs if b < cut]:
            del bs[b]


def save_stream_state():
    """Everything at once, on shutdown."""
    _trim_flow()
    write_text_safe(WHALES_FILE, "{" + ",".join(_coin_parts(WHALES)) + "}")
    write_text_safe(FLOW_FILE, _flow_text(list(_coin_parts(FLOW))))


async def save_stream_state_gently(flow):
    """Same files while running: one market at a time, so that several MB of
    history never hold up the alert checks."""
    async def parts(d):
        out = []
        for p in _coin_parts(d):
            out.append(p)
            await asyncio.sleep(0)
        return out
    if _dirty["whales"]:
        _dirty["whales"] = False
        text = "{" + ",".join(await parts(WHALES)) + "}"
        await asyncio.to_thread(write_text_safe, WHALES_FILE, text)
    if flow and _dirty["flow"]:
        _dirty["flow"] = False
        _trim_flow()
        # ids are taken after the last market, so a restart can only miss a
        # trade that arrived during this save, never count one twice
        text = _flow_text(await parts(FLOW))
        await asyncio.to_thread(write_text_safe, FLOW_FILE, text)


def _round_sig(px, n_sig):
    if not px or px <= 0:
        return px
    return round(px, int(n_sig) - 1 - math.floor(math.log10(abs(px))))


def _trim_whales(lst):
    cutoff = (time.time() - WHALE_KEEP_DAYS * 86400) * 1000
    lst = [w for w in lst if w["t"] >= cutoff]
    old, recent = lst[:-WHALE_KEEP_RECENT], lst[-WHALE_KEEP_RECENT:]
    return [w for w in old if w["ntl"] >= WHALE_BIG_USD][-WHALE_KEEP_BIG:] + recent


def ingest_trades(trades):
    """Count each trade exactly once. After every (re)connect Hyperliquid sends
    recent trades again, some of them days old, so anything not newer than the
    last counted trade of that coin is skipped."""
    for t in sorted(trades, key=lambda x: x.get("time") or 0):
        coin, ms = t.get("coin"), int(t.get("time") or 0)
        px, sz, tid = _f(t.get("px")), _f(t.get("sz")), t.get("tid")
        side = t.get("side")
        if not coin or not px or not sz or side not in ("A", "B"):
            continue
        last = _last_trade.get(coin, 0)
        if ms < last or (ms == last and tid in _same_ms.get(coin, ())):
            continue
        if ms > last:
            _last_trade[coin], _same_ms[coin] = ms, set()
        _same_ms[coin].add(tid)
        ntl, sec = px * sz, ms // 1000
        if sec >= time.time() - FLOW_KEEP:
            z = FLOW.setdefault(coin, {}).setdefault(sec - sec % FLOW_BUCKET, {}).setdefault(
                _round_sig(px, 4), [0.0, 0.0, 0])
            z[0 if side == "B" else 1] = round(z[0 if side == "B" else 1] + ntl, 2)
            z[2] += 1
            _dirty["flow"] = True
        users = t.get("users") or []
        who = users[0 if side == "B" else 1] if len(users) == 2 else str(t.get("hash"))
        _add_to_entry(coin, side, who, px, sz, ntl, ms)


def _add_to_entry(coin, side, who, px, sz, ntl, ms):
    """side B = the buyer crossed the spread, A = the seller did. `who` is the
    trader who did it, never the one whose resting order was hit."""
    key = (coin, side, who)
    e = _entries.get(key)
    if e and (ms - e["last"] > ENTRY_GAP * 1000 or ms - e["t"] > ENTRY_MAX * 1000):
        _finish_entry(_entries.pop(key))
        e = None
    if not e:
        e = _entries[key] = {"coin": coin, "side": side, "who": who, "t": ms, "last": ms,
                             "sz": 0.0, "ntl": 0.0, "n": 0, "rec": None, "alerted": False}
    if ms != e["last"] or not e["n"]:
        e["n"] += 1  # fills in the same millisecond are one order
    e["sz"] += sz
    e["ntl"] += ntl
    e["last"] = ms
    if e["ntl"] >= WHALE_MIN_USD:
        if e["rec"] is None:
            e["rec"] = {"t": e["t"], "side": side, "u": who[:10]}
            WHALES.setdefault(coin, []).append(e["rec"])
            WHALES[coin] = _trim_whales(WHALES[coin])
        e["rec"].update(px=float(f"{e['ntl'] / e['sz']:.7g}"), sz=float(f"{e['sz']:.7g}"),
                        ntl=round(e["ntl"], 2), n=e["n"], t2=e["last"])
        _dirty["whales"] = True


_whale_ready = {}      # coin -> finished entries waiting for the next message
_whale_alert_last = {}  # coin -> last message time


def _finish_entry(e):
    cfg = SETTINGS.get("whale_alert") or {}
    if e["alerted"] or not cfg.get("on") or muted():
        return
    e["alerted"] = True
    # never announce trades replayed after a reconnect or restart
    if e["ntl"] >= (_f(cfg.get("min")) or 1e18) and time.time() - e["last"] / 1000 < 600:
        _whale_ready.setdefault(e["coin"], []).append(e)


def _money(v):
    return f"${v / 1e6:.2f}M" if v >= 1e6 else f"${v / 1e3:.0f}k"


def whale_tick():
    """Close entries that went quiet; send at most one message a minute per coin.
    Entries that arrive in between are added to the next message, not dropped."""
    now = time.time()
    for k in [k for k, e in _entries.items()
              if now - e["last"] / 1000 > ENTRY_GAP + 5 or now - e["t"] / 1000 > ENTRY_MAX + 5]:
        _finish_entry(_entries.pop(k))
    for coin, es in list(_whale_ready.items()):
        if now - _whale_alert_last.get(coin, 0) < 60:
            continue
        _whale_alert_last[coin] = now
        del _whale_ready[coin]
        if muted():
            continue
        lines = []
        for e in sorted(es, key=lambda e: -e["ntl"])[:5]:
            word = "BUY 🟢" if e["side"] == "B" else "SELL 🔴"
            secs = round((e["last"] - e["t"]) / 1000)
            how = "one order" if e["n"] == 1 else f"{e['n']} orders in {secs}s"
            lines.append(f"{word} {_money(e['ntl'])} @ {e['ntl'] / e['sz']:.6g} · {how}")
        if len(es) > 5:
            lines.append(f"and {len(es) - 5} more")
        queue_message(f"🐋 <b>{esc(coin.split(':')[-1])}</b> whale\n" + "\n".join(lines) + chart_link(coin))


async def whale_ws_loop(app):
    """Keep the trade stream open. Reconnects for ever and every ~6h, so newly
    listed coins are picked up."""
    session = app["session"]
    while True:
        try:
            if WHALE_WATCH_ENV:
                coins = [s if ":" in s else f"xyz:{s}"
                         for s in WHALE_WATCH_ENV.replace(",", " ").split()]
            else:
                m = await hl_info(session, {"type": "meta", "dex": "xyz"})
                coins = [a["name"] for a in (m.get("universe") or []) if not a.get("isDelisted")]
            _whale_watching.clear()
            _whale_watching.update(coins)
            print(f"trade stream: {len(coins)} coins, whale floor ${WHALE_MIN_USD:,.0f}")
            started = time.time()
            async with session.ws_connect(HL_WS, heartbeat=30) as ws:
                for c in coins:
                    await ws.send_json({"method": "subscribe",
                                        "subscription": {"type": "trades", "coin": c}})
                _stream["since"] = started
                async for msg in ws:
                    if msg.type != WSMsgType.TEXT or time.time() - started > 21600:
                        break
                    _stream["last"] = time.time()
                    j = msg.json()
                    if j.get("channel") == "trades":
                        ingest_trades(j.get("data") or [])
        except Exception as e:
            print("trade stream error", type(e).__name__, e)
        _stream["since"] = None
        await asyncio.sleep(5)


async def stream_tick_loop(app):
    last_save, saves = time.time(), 0
    while True:
        try:
            whale_tick()
            if time.time() - last_save > 60:
                last_save = time.time()
                saves += 1
                await save_stream_state_gently(flow=saves % 3 == 0)
                daily_backup()
        except Exception as e:
            print("stream_tick error", e)
        await asyncio.sleep(1)


async def api_whales(request):
    """🐋 Recorded entries of a coin of at least ?min $ (newest 1000)."""
    coin = request.query.get("coin", "")
    try:
        mn = max(0.0, float(request.query.get("min", 0)))
    except Exception:
        mn = 0.0
    lst = WHALES.get(coin, [])
    fills = [w for w in lst if w["ntl"] >= mn][-1000:]
    watched = coin in _whale_watching or not _whale_watching
    return web.json_response({"coin": coin, "floor": WHALE_MIN_USD, "watched": watched,
                              "since": lst[0]["t"] if lst else None, "fills": fills})


async def api_whale_alert(request):
    """GET -> whale-alert config; POST {on, min} -> set it."""
    if request.method == "POST":
        b = await request.json()
        SETTINGS["whale_alert"] = {"on": bool(b.get("on")),
                                   "min": max(WHALE_MIN_USD, _f(b.get("min")) or 250000.0)}
        save_settings()
    cfg = SETTINGS.get("whale_alert") or {"on": False, "min": 250000.0}
    return web.json_response({**cfg, "floor": WHALE_MIN_USD})


FLOW_WIDTH = {4: 0.05, 3: 0.15, 2: 0.5}  # Tight / Medium / Wide zone, % of price


def _zone_step(px, pct):
    """Round zone width (1, 2 or 5 x 10^k) close to pct% of price, and never
    finer than the 4-significant-figure prices the fills are stored at."""
    want = px * pct / 100
    k = 10 ** math.floor(math.log10(want))
    step = min((k, 2 * k, 5 * k, 10 * k), key=lambda s: abs(math.log(s / want)))
    return max(step, 10 ** (math.floor(math.log10(px)) - 3))


async def api_filled_orders(request):
    """⚡ Where trades executed in the last ?hours (1, 4 or 24), summed per price
    zone with buyers' and sellers' share. ?min $ per zone, empty = automatic."""
    coin = request.query.get("coin", "")
    try:
        min_n = max(0.0, float(request.query["min"]))
    except Exception:
        min_n = None
    try:
        width = FLOW_WIDTH[int(request.query.get("agg", 3))]
    except Exception:
        width = FLOW_WIDTH[3]
    try:
        hours = max(1, min(24, int(request.query.get("hours", 4))))
    except Exception:
        hours = 4
    now = time.time()
    if _whale_watching and coin not in _whale_watching:
        return web.json_response({"error": "This market's trades aren't being recorded."})
    buckets = FLOW.get(coin, {})
    use = {b: z for b, z in buckets.items() if b >= now - hours * 3600}
    if not use:
        return web.json_response({"error": f"No trades recorded in the last {hours}h yet."})
    step = _zone_step(next(iter(use[max(use)])), width)
    zones = {}
    for z in use.values():
        for px, (b, s, n) in z.items():
            e = zones.setdefault(round(round(px / step) * step, 8), [0.0, 0.0, 0])
            e[0] += b; e[1] += s; e[2] += n
    totals = sorted((b + s for b, s, _ in zones.values()), reverse=True)
    # automatic: the 3 busiest zones, plus others at least twice the typical one
    floor = min(2 * _median(totals), totals[min(2, len(totals) - 1)]) if min_n is None else min_n
    rows = [{"px": p, "buy": round(b, 2), "sell": round(s, 2), "total": round(b + s, 2), "n": n}
            for p, (b, s, n) in zones.items() if b + s >= floor]
    rows.sort(key=lambda r: -r["total"])
    return web.json_response({
        "coin": coin, "hours": hours, "step": step, "min": round(floor, 2),
        "covered_min": round(min(hours * 3600, now - min(buckets)) / 60),
        "buy_total": round(sum(z[0] for z in zones.values()), 2),
        "sell_total": round(sum(z[1] for z in zones.values()), 2),
        "trades": sum(z[2] for z in zones.values()), "zones": rows[:6]})


def _rsi_close_for(closes, period, target):
    """Hypothetical next close that would put RSI exactly at `target`.
    RSI is monotonically increasing in the new close, so binary-search it."""
    if len(closes) < period + 1:
        return None
    base = closes[-1]
    lo, hi = base * 0.7, base * 1.3
    rlo, rhi = _rsi(closes + [lo], period), _rsi(closes + [hi], period)
    if rlo is None or rhi is None:
        return None
    if target <= rlo:   # even a -30% close keeps RSI above target
        return lo
    if target >= rhi:   # even a +30% close keeps RSI below target
        return hi
    for _ in range(40):
        mid = (lo + hi) / 2
        if _rsi(closes + [mid], period) < target:
            lo = mid
        else:
            hi = mid
    return round((lo + hi) / 2, 6)


def _cond_price_range(c, ctx, spot):
    """(lo, hi) price band where this condition would be met at the next close;
    None side = unbounded. Returns None for conditions price can't solve
    (trend, volume, funding, patterns...)."""
    t = c.get("type"); op = c.get("op", ">")
    w = (_f(c.get("within")) or 0.5) / 100.0

    def around(v):
        if v is None:
            return None
        if op == "near":
            return (v * (1 - w), v * (1 + w))
        return (v, None) if op == ">" else (None, v)

    try:
        if t == "price":
            return around(float(c.get("value")))
        if t == "ema":
            # next close c > EMA_new(c) simplifies to c > current EMA — exact
            return around(_ema(ctx["closes"], int(c.get("period", 45))))
        if t == "vwap":
            return around(_vwap(ctx["candles"], c.get("anchor", "week")))
        if t == "avwap":
            at = c.get("anchorT")
            if at in (None, ""):
                return None
            return around(_vwap_anchored(ctx["candles"], int(float(at))))
        if t == "opt":
            o = ctx.get("opt") or {}
            return around(_f(o.get(c.get("level", "max_pain"))))
        if t == "optroom":
            o = ctx.get("opt") or {}
            cw = _f(o.get("call_wall"))
            return (None, cw / (1 + float(c.get("value", 3)) / 100.0)) if cw else None
        if t == "rsi":
            cstar = _rsi_close_for(ctx["closes"], int(c.get("period", 14)),
                                   float(c.get("value")))
            if cstar is None:
                return None
            return (cstar, None) if op == ">" else (None, cstar)
        if t == "rsiband":
            p = int(c.get("period", 14))
            return (_rsi_close_for(ctx["closes"], p, float(c.get("lo", 40))),
                    _rsi_close_for(ctx["closes"], p, float(c.get("hi", 65))))
        if t == "buywall":
            bk = ctx.get("book") or {}
            mn = float(c.get("min", 1)) * 1e6
            pct = float(c.get("pct", 1.5)) / 100.0
            bids = [b for b in bk.get("bids") or [] if b["notional"] >= mn]
            if not bids:
                return None
            b = max(bids, key=lambda x: x["px"])  # nearest qualifying wall below
            return (b["px"], b["px"] * (1 + pct))
        if t == "nosellwall":
            bk = ctx.get("book") or {}
            mn = float(c.get("min", 3)) * 1e6
            pct = float(c.get("pct", 1.0)) / 100.0
            asks = [a for a in bk.get("asks") or [] if a["notional"] >= mn]
            if not asks:
                return None  # nothing blocking anywhere -> no price constraint
            a = min(asks, key=lambda x: x["px"])
            return (None, a["px"] / (1 + pct))
    except Exception:
        return None
    return None


async def api_score_zone(request):
    """📍 For a score/confluence alert: the approximate price band where the
    price-solvable conditions would be met, plus met/not-met state for the
    rest. Powers the on-chart 'where should price be' view."""
    lid = request.query.get("id", "")
    async with levels_lock:
        l = next((x for x in LEVELS if x["id"] == lid), None)
    if not l or l.get("kind") not in ("confluence", "score"):
        return web.json_response({"error": "not a confluence/score alert"}, status=404)
    session = request.app["session"]
    coin = l["coin"]
    cx = (await fetch_ctx(session, [coin])).get(coin) or {}
    spot = cx.get("px")
    if spot is None:
        return web.json_response({"error": "no live price"}, status=502)
    conds = l.get("conditions") or []
    tfs = {l.get("timeframe", "4h")} | {c["tf"] for c in conds if c.get("tf")}
    candle_map = {}
    for tf in tfs:
        candle_map[(coin, tf)] = await get_candles(session, coin, tf)
    opt = (await get_option_levels_cached(coin)
           if any(c.get("type") in ("opt", "optroom") for c in conds) else None)
    book = (await get_book_cached(session, coin)
            if any(c.get("type") in ("buywall", "nosellwall") for c in conds) else None)
    base_ctx = ctx_from(l, cx, candle_map)
    base_ctx["opt"], base_ctx["book"] = opt, book
    ranges, states = [], []
    lo = hi = None
    for c in conds:
        if c.get("tf") and c["tf"] != l.get("timeframe", "4h"):
            cctx = ctx_from(l, cx, candle_map, tf=c["tf"])
            cctx["opt"], cctx["book"] = opt, book
        else:
            cctx = base_ctx
        met = bool(eval_condition(c, cctx))
        rng = _cond_price_range(c, cctx, spot)
        if rng and not (rng[0] is None and rng[1] is None):
            rlo, rhi = rng
            ranges.append({"text": cond_text(c), "met": met,
                           "lo": round(rlo, 6) if rlo is not None else None,
                           "hi": round(rhi, 6) if rhi is not None else None})
            if rlo is not None:
                lo = rlo if lo is None else max(lo, rlo)
            if rhi is not None:
                hi = rhi if hi is None else min(hi, rhi)
        else:
            states.append({"text": cond_text(c), "met": met})
    zone = None
    if ranges:
        zlo = lo if lo is not None else spot * 0.9   # clamp open sides for display
        zhi = hi if hi is not None else spot * 1.1
        if zlo < zhi:
            zone = {"lo": round(zlo, 6), "hi": round(zhi, 6)}
    return web.json_response({"spot": spot, "ranges": ranges,
                              "states": states, "zone": zone})


async def api_journal(request):
    """Signal journal: recent fired alerts + per-setup outcome stats, so you
    can see which setups actually make money on your coins."""
    groups = {}
    for e in JOURNAL:
        groups.setdefault((e["coin"], e["label"]), []).append(e)
    stats = []
    for (coin_, label), es in groups.items():
        row = {"coin": coin_, "label": label, "n": len(es)}
        for h in ("1h", "4h", "1d"):
            vals = sorted(e["out"][h] for e in es if (e.get("out") or {}).get(h) is not None)
            if vals:
                row[h] = {"n": len(vals),
                          "win": round(100.0 * sum(1 for v in vals if v > 0) / len(vals)),
                          "med": round(vals[len(vals) // 2], 2)}
        stats.append(row)
    stats.sort(key=lambda r: -r["n"])
    # what the market does on its own: share of ALL its recent 4h candles that
    # rose. A setup that is green less often than this adds nothing.
    for coin_ in {r["coin"] for r in stats[:8]}:
        cs = closed_only(await get_candles(request.app["session"], coin_, "4h",
                                           live=False, background=True))
        if len(cs) >= 60:
            usual = round(100.0 * sum(1 for c in cs if c["c"] > c["o"]) / len(cs))
            for r in stats:
                if r["coin"] == coin_:
                    r["usual4h"] = usual
    return web.json_response({"entries": JOURNAL[-100:][::-1], "stats": stats})


async def api_test(request):
    """Send a one-off Telegram message so you can confirm delivery + creds."""
    if not (TG_TOKEN and TG_CHAT):
        return web.json_response({"ok": False, "detail":
            "Server has no TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID. Restart it with those env vars."})
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    text = ("✅ <b>Test alert</b> — HL Chart\n"
            "Telegram is wired up correctly. Real level/trendline/fib alerts arrive here.")
    try:
        async with request.app["session"].post(
                url, json={"chat_id": TG_CHAT, "text": text, "parse_mode": "HTML"}) as r:
            data = await r.json()
        ok = bool(data.get("ok"))
        return web.json_response({"ok": ok, "detail": "Sent — check Telegram."
                                  if ok else f"Telegram error: {data.get('description')}"})
    except Exception as e:
        return web.json_response({"ok": False, "detail": str(e)})


# ---------- alert daemon ----------
def _f(x):
    try:
        return float(x)
    except Exception:
        return None


async def fetch_ctx(session, coins):
    """Return {coin: {px, funding, oi}} for the given fully-qualified coins."""
    out = {}
    dexes = sorted(set(c.split(":")[0] for c in coins if ":" in c))
    for dex in dexes:
        try:
            m = await hl_info(session, {"type": "metaAndAssetCtxs", "dex": dex})
            names = [a["name"] for a in m[0]["universe"]]
            for i, name in enumerate(names):
                if name in coins:
                    c = m[1][i]
                    out[name] = {"px": _f(c.get("markPx")),
                                 "funding": _f(c.get("funding")) or 0.0,
                                 "oi": _f(c.get("openInterest")) or 0.0}
        except Exception as e:
            print("fetch_ctx error", dex, e)
    return out


# Candle cache. A finished candle never changes, so alerts that wait for the
# close only need one download per candle; live ones refresh every 30 s.
_candles_cache = {}  # (coin, tf) -> (fetched at, candles)
_candles_retry = {}  # (coin, tf) -> don't ask again before
_CANDLE_DAYS = {"1m": 1, "5m": 8, "1h": 20, "4h": 60, "1d": 220, "1w": 1500}
_TF_SEC = {"1m": 60, "5m": 300, "1h": 3600, "4h": 14400, "1d": 86400, "1w": 604800}


async def get_candles(session, coin, interval, live=True, background=False):
    """Candles oldest first; "done" marks the ones that had closed when they were
    downloaded. If a download fails the last good candles are returned, or []
    when there are none: an empty list means "unknown", never "false"."""
    key, now = (coin, interval), time.time()
    tf = _TF_SEC.get(interval, 14400)
    ent = _candles_cache.get(key)
    if ent:
        closed_since = now - now % tf > ent[0] - 3  # a candle closed after the download
        if not closed_since and now - ent[0] < (30 if live else 900):
            return ent[1]
    if now < _candles_retry.get(key, 0):
        return ent[1] if ent else []
    end = int(now * 1000)
    days = _CANDLE_DAYS.get(interval, 60)
    try:
        data = await hl_info(session, {"type": "candleSnapshot", "req": {
            "coin": coin, "interval": interval,
            "startTime": end - days * 86400 * 1000, "endTime": end}}, background)
        if not data:
            raise RuntimeError("no candles returned")
        candles = [{"t": c["t"], "o": float(c["o"]), "h": float(c["h"]), "l": float(c["l"]),
                    "c": float(c["c"]), "v": float(c["v"]), "done": c["t"] + tf * 1000 <= end}
                   for c in data]
    except Exception as e:
        print("get_candles error", coin, interval, e)
        _candles_retry[key] = now + 10
        return ent[1] if ent else []
    _candles_cache[key] = (now, candles)
    return candles


def closed_only(candles):
    return [c for c in candles if c.get("done")]


# --- indicator math (mirrors the front-end) ---
def _ema(vals, p):
    if len(vals) < p:
        return None
    k = 2 / (p + 1)
    e = vals[0]
    for v in vals[1:]:
        e = v * k + e * (1 - k)
    return e


def _ema_series(vals, p):
    """Full EMA series (None during warmup) — mirrors the front-end ema()."""
    k = 2 / (p + 1)
    e = None
    out = []
    for i, x in enumerate(vals):
        e = x if e is None else x * k + e * (1 - k)
        out.append(None if i < p - 1 else e)
    return out


def _rsi(vals, p=14):
    if len(vals) < p + 1:
        return None
    g = lo = 0.0
    for i in range(1, p + 1):
        ch = vals[i] - vals[i - 1]
        g += max(ch, 0); lo += max(-ch, 0)
    g /= p; lo /= p
    for i in range(p + 1, len(vals)):
        ch = vals[i] - vals[i - 1]
        g = (g * (p - 1) + max(ch, 0)) / p
        lo = (lo * (p - 1) + max(-ch, 0)) / p
    return 100.0 if lo == 0 else 100 - 100 / (1 + g / lo)


def _vwap(candles, anchor):
    import datetime as dt
    def key(t):
        d = dt.datetime.fromtimestamp(t / 1000, dt.timezone.utc)
        if anchor == "session":
            return (d.year, d.month, d.day)
        if anchor == "month":
            return (d.year, d.month)
        iso = d.isocalendar()
        return (iso[0], iso[1])
    pv = v = 0.0
    ck = None
    val = None
    for c in candles:
        k = key(c["t"])
        if k != ck:
            ck = k; pv = v = 0.0
        tp = (c["h"] + c["l"] + c["c"]) / 3
        pv += tp * c["v"]; v += c["v"]
        val = pv / v if v > 0 else c["c"]
    return val


def _vwap_anchored(candles, anchor_s):
    """VWAP accumulated from the bar at/after anchor_s (unix seconds).
    Mirrors the chart's ⚓ anchored VWAP. candle["t"] is in ms."""
    a_ms = anchor_s * 1000
    pv = v = 0.0
    val = None
    for c in candles:
        if c["t"] < a_ms:
            continue
        tp = (c["h"] + c["l"] + c["c"]) / 3
        pv += tp * c["v"]; v += c["v"]
        val = pv / v if v > 0 else c["c"]
    return val


def _yz_sigma(candles, n):
    """Yang-Zhang realized volatility over the last n bars (candles: o/h/l/c)."""
    m = len(candles)
    if m < n + 1:
        n = m - 1
    if n < 2:
        return 1e-10
    OR = []; CO = []; RS = []
    for i in range(m - n, m):
        o, h, l, c = candles[i]["o"], candles[i]["h"], candles[i]["l"], candles[i]["c"]
        pc = candles[i - 1]["c"]
        if min(o, h, l, c, pc) <= 0:
            continue
        OR.append(math.log(o / pc)); CO.append(math.log(c / o))
        RS.append(math.log(h / o) * math.log(h / c) + math.log(l / o) * math.log(l / c))
    if len(OR) < 2:
        return 1e-10
    mean = lambda a: sum(a) / len(a)
    var = lambda a: (lambda mu: sum((x - mu) ** 2 for x in a) / len(a))(mean(a))
    k = 0.34 / (1.34 + (n + 1) / max(n - 1, 1))
    sq = var(OR) + k * var(CO) + (1 - k) * mean(RS)
    return max(math.sqrt(max(sq, 0.0)), 1e-10)


def _ics_channel(candles, period, groups, sig_len, thresh):
    """Reconstructed ST-EP06 core: σ-normalized block-trend channel. Returns
    {dir, angle, upper, lower} at the last bar (fit excludes the last bar so a
    fresh breakout can be detected), or None if not enough data."""
    N = period * groups
    m = len(candles)
    if m < N + sig_len + 2:
        return None
    last = m - 1
    gm = []; cx = []
    for i in range(groups):
        end = last - i * period; start = end - period + 1
        if start < 0:
            break
        seg = candles[start:end + 1]
        hi = max(c["h"] for c in seg); lo = min(c["l"] for c in seg)
        if hi <= 0 or lo <= 0:
            continue
        gm.append(math.exp((math.log(hi) + math.log(lo)) / 2)); cx.append(end - period // 2)
    gm.reverse(); cx.reverse()
    if len(gm) < 2:
        return None
    bs = be = cs = ce = 0; cdir = 0
    for i in range(1, len(gm)):
        d = (gm[i] > gm[i - 1]) - (gm[i] < gm[i - 1])
        if d != 0 and d == cdir:
            ce = i
        else:
            cs = i - 1; ce = i; cdir = d
        if ce - cs > be - bs:
            bs, be = cs, ce
    sig = _yz_sigma(candles, sig_len)
    slope = ((math.log(gm[be]) - math.log(gm[bs])) / (cx[be] - cx[bs])
             if cx[be] != cx[bs] and gm[bs] > 0 and gm[be] > 0 else 0.0)
    angle = math.atan(slope / sig) * 180 / math.pi
    direction = 1 if angle > thresh else -1 if angle < -thresh else 0
    first = last - N + 1
    up = -1e18; lo = 1e18
    for j in range(first, last):  # exclude last bar -> lets a new bar break out
        r = j - first
        rh = math.log(candles[j]["h"]) - slope * r
        rl = math.log(candles[j]["l"]) - slope * r
        if rh > up:
            up = rh
        if rl < lo:
            lo = rl
    rl2 = last - first
    return {"dir": direction, "angle": angle,
            "upper": math.exp(slope * rl2 + up), "lower": math.exp(slope * rl2 + lo)}


def _pattern(candles, name):
    if len(candles) < 3:
        return False
    c, p, p2 = candles[-1], candles[-2], candles[-3]
    body = lambda x: abs(x["c"] - x["o"])
    rng = lambda x: max(x["h"] - x["l"], 1e-9)
    uw = lambda x: x["h"] - max(x["o"], x["c"])
    lw = lambda x: min(x["o"], x["c"]) - x["l"]
    bull = lambda x: x["c"] >= x["o"]
    if name == "bull_engulf":
        return bull(c) and not bull(p) and c["c"] >= p["o"] and c["o"] <= p["c"] and body(c) > body(p)
    if name == "bear_engulf":
        return (not bull(c)) and bull(p) and c["c"] <= p["o"] and c["o"] >= p["c"] and body(c) > body(p)
    if name == "hammer":
        return body(c) > 0 and lw(c) >= 2 * body(c) and uw(c) <= 0.5 * body(c) and bull(c)
    if name == "shooting_star":
        return body(c) > 0 and uw(c) >= 2 * body(c) and lw(c) <= 0.5 * body(c)
    if name == "doji":
        return body(c) <= 0.1 * rng(c)
    if name == "three_white_soldiers":
        return all(bull(x) for x in (c, p, p2)) and c["c"] > p["c"] > p2["c"]
    if name == "three_black_crows":
        return all(not bull(x) for x in (c, p, p2)) and c["c"] < p["c"] < p2["c"]
    return False


def ctx_from(l, cx, candle_map, tf=None):
    """Build evaluation context for a confluence/score alert from prefetched
    data. tf overrides the alert's timeframe for per-condition multi-TF."""
    tf = tf or l.get("timeframe", "4h")
    confirm = l.get("confirm", "close")
    cdata = candle_map.get((l["coin"], tf), [])
    cc = closed_only(cdata) if confirm == "close" else cdata
    mark = cx.get("px")
    if confirm == "close":
        price = cc[-1]["c"] if cc else None
    elif mark is not None:
        price = mark
    else:
        price = cc[-1]["c"] if cc else None
    return {"price": price, "mark": mark, "closes": [c["c"] for c in cc], "candles": cc,
            "funding": cx.get("funding") or 0.0, "oi": cx.get("oi") or 0.0}


# Trading-session windows (UTC minutes-of-day). Sydney wraps past midnight.
_SESSIONS = {"ny": (780, 1320), "london": (420, 960),
             "tokyo": (0, 540), "sydney": (1260, 360)}


def _last_session_range(candles, sess):
    """(high, low) of the most recently COMPLETED session in `candles`
    (the still-forming session is excluded). candles: dicts with t(ms),h,l.
    Best with an intraday timeframe (5m/15m/1h)."""
    win = _SESSIONS.get(sess, _SESSIONS["ny"])
    s, e = win

    def in_ses(ms):
        d = dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc)
        m = d.hour * 60 + d.minute
        return (s <= m < e) if s < e else (m >= s or m < e)

    ranges, cur = [], None
    for c in candles:
        if in_ses(c["t"]):
            if cur is None:
                cur = [c["h"], c["l"]]
            else:
                cur[0] = max(cur[0], c["h"]); cur[1] = min(cur[1], c["l"])
        elif cur is not None:
            ranges.append(cur); cur = None
    # cur (still forming) intentionally not appended -> last COMPLETED session
    return (ranges[-1][0], ranges[-1][1]) if ranges else (None, None)


def eval_condition(cond, ctx):
    # Must NEVER raise — an exception here aborts the whole alert loop and
    # silently blocks every alert. Missing data => condition simply not met.
    try:
        t = cond.get("type")
        op = cond.get("op", ">")
        price = ctx["price"]

        def cmp(a, b):  # null-safe: missing value => not met (no None comparison)
            if a is None or b is None:
                return False
            if op == "near":  # within ±X% of the target (location, not direction)
                # `or 0.5` also covers null/NaN from a cleared UI field —
                # otherwise the condition would be silently never-met
                return b != 0 and abs(a - b) / abs(b) * 100.0 <= float(_f(cond.get("within")) or 0.5)
            return a > b if op == ">" else a < b

        def val():
            return float(cond.get("value"))

        if price is None:
            return False
        if t == "price":
            return cmp(price, val())
        if t == "funding":
            return cmp(ctx["funding"], val())
        if t == "oi":
            return cmp(ctx["oi"], val())
        if t == "vwap":
            return cmp(price, _vwap(ctx["candles"], cond.get("anchor", "week")))
        if t == "avwap":
            at = cond.get("anchorT")
            if at in (None, ""):
                return False
            return cmp(price, _vwap_anchored(ctx["candles"], int(float(at))))
        if t == "ema":
            return cmp(price, _ema(ctx["closes"], int(cond.get("period", 45))))
        if t == "rsi":
            return cmp(_rsi(ctx["closes"], int(cond.get("period", 14))), val())
        if t == "rsiband":
            # RSI inside a sane band — e.g. 40..65 = pullback zone, not chasing
            r = _rsi(ctx["closes"], int(cond.get("period", 14)))
            return (r is not None
                    and float(cond.get("lo", 40)) <= r <= float(cond.get("hi", 65)))
        if t == "volspike":
            # last closed candle's volume >= mult × average of the prior N bars
            cc = ctx["candles"]
            p = int(cond.get("period", 20))
            if len(cc) < p + 1:
                return False
            last = cc[-1]
            avg = sum(c["v"] for c in cc[-p - 1:-1]) / p
            if avg <= 0:
                return False
            if str(cond.get("green", "1")) == "1" and last["c"] < last["o"]:
                return False  # require a green (buying) candle
            return last["v"] >= float(cond.get("mult", 1.5)) * avg
        if t == "opt":
            # price vs an option level (max pain / call wall / put wall / gamma flip)
            o = ctx.get("opt") or {}
            return cmp(price, _f(o.get(cond.get("level", "max_pain"))))
        if t == "optroom":
            # upside room to the call wall — don't buy right under the ceiling
            o = ctx.get("opt") or {}
            cw = _f(o.get("call_wall"))
            if cw is None or not price:
                return False
            return (cw - price) / price * 100.0 >= float(cond.get("value", 3))
        if t == "buywall":
            # combined buy wall of >= $minM within pct% below price (support)
            # the book is live, so compare it with the live price, not the last close
            bk = ctx.get("book") or {}
            price = ctx.get("mark") or price
            mn = float(cond.get("min", 1)) * 1e6
            pct = float(cond.get("pct", 1.5))
            return any((price - b["px"]) / price * 100.0 <= pct
                       and b["notional"] >= mn
                       for b in bk.get("bids") or [])
        if t == "nosellwall":
            # NO combined sell wall of >= $minM within pct% above (clear runway).
            # Missing book data => not met (never award the point blindly).
            bk = ctx.get("book") or {}
            if not bk or bk.get("error") or bk.get("asks") is None:
                return False
            price = ctx.get("mark") or price
            mn = float(cond.get("min", 3)) * 1e6
            pct = float(cond.get("pct", 1.0))
            return not any((a["px"] - price) / price * 100.0 <= pct
                           and a["notional"] >= mn
                           for a in bk.get("asks") or [])
        if t == "session":
            # breakout of the most recent completed session's high/low
            hi, lo = _last_session_range(ctx["candles"], cond.get("sess", "ny"))
            if hi is None or price is None:
                return False
            side = cond.get("side", "up")
            if side == "up":
                return price > hi
            if side == "down":
                return price < lo
            return price > hi or price < lo
        if t == "pattern":
            return _pattern(ctx["candles"], cond.get("name", ""))
        if t == "notrend":
            # fires when the last `bars` closed candles are ALL in the neutral
            # zone — neither >thresh% above EMA (uptrend) nor >thresh% below.
            closes = ctx["closes"]
            n = len(closes)
            bars = int(cond.get("bars", 5))
            ema_len = int(cond.get("emaLen", 50))
            lookback = int(cond.get("lookback", 50))
            th = float(cond.get("thresh", 70)) / 100
            # need full lookback windows past EMA warmup, else counts are diluted
            if n < ema_len + lookback + bars:
                return False
            ev = _ema_series(closes, ema_len)
            for i in range(n - bars, n):
                a = b = 0
                for j in range(lookback):
                    e2 = ev[i - j]
                    if e2 is None:
                        continue
                    if closes[i - j] > e2:
                        a += 1
                    elif closes[i - j] < e2:
                        b += 1
                if (a / lookback > th) or (b / lookback > th):
                    return False  # this bar is trending -> not "no-trend for N"
            return True
        if t == "trend":
            # true while the latest closed bar is in an up/down trend; edge-fires
            # exactly when the trend turns on. dir = up | down | any.
            closes = ctx["closes"]
            n = len(closes)
            ema_len = int(cond.get("emaLen", 50))
            lookback = int(cond.get("lookback", 50))
            th = float(cond.get("thresh", 70)) / 100
            if n < ema_len + lookback + 1:
                return False
            ev = _ema_series(closes, ema_len)
            i = n - 1
            a = b = 0
            for j in range(lookback):
                e2 = ev[i - j]
                if e2 is None:
                    continue
                if closes[i - j] > e2:
                    a += 1
                elif closes[i - j] < e2:
                    b += 1
            up, dn = a / lookback > th, b / lookback > th
            d = cond.get("dir", "any")
            return up if d == "up" else dn if d == "down" else (up or dn)
        if t == "ics":
            ch = _ics_channel(ctx["candles"], int(cond.get("period", 13)),
                              int(cond.get("groups", 5)), int(cond.get("sig", 20)),
                              float(cond.get("thresh", 0.5)))
            if not ch:
                return False
            up_break = price > ch["upper"]
            dn_break = price < ch["lower"]
            d = cond.get("dir", "any")
            return up_break if d == "up" else dn_break if d == "down" else (up_break or dn_break)
        return False
    except Exception as e:
        print("eval_condition error", cond, e)
        return False


_OPT_NAMES = {"max_pain": "max pain", "call_wall": "call wall",
              "put_wall": "put wall", "gamma_flip": "gamma flip"}


def cond_text(c):
    t = c.get("type"); op = c.get("op", ">")
    if op == "near":
        op = f"≈ (±{c.get('within', 0.5)}%)"
    tf = f" [{c['tf']}]" if c.get("tf") else ""
    if t == "price":
        return f"price {op} {c.get('value')}" + tf
    if t == "funding":
        return f"funding {op} {c.get('value')}" + tf
    if t == "oi":
        return f"OI {op} {c.get('value')}" + tf
    if t == "vwap":
        return f"price {op} VWAP({c.get('anchor', 'week')})" + tf
    if t == "avwap":
        return f"price {op} anchored VWAP" + tf
    if t == "ema":
        return f"price {op} EMA{c.get('period', 45)}" + tf
    if t == "rsi":
        return f"RSI {op} {c.get('value')}" + tf
    if t == "rsiband":
        return f"RSI {c.get('lo', 40)}–{c.get('hi', 65)}" + tf
    if t == "volspike":
        g = " green" if str(c.get("green", "1")) == "1" else ""
        return f"volume ≥{c.get('mult', 1.5)}× avg{g}" + tf
    if t == "opt":
        return f"price {op} {_OPT_NAMES.get(c.get('level'), c.get('level'))}"
    if t == "optroom":
        return f"room to call wall ≥{c.get('value', 3)}%"
    if t == "buywall":
        return f"buy wall ≥${c.get('min', 1)}M within {c.get('pct', 1.5)}%"
    if t == "nosellwall":
        return f"no sell wall ≥${c.get('min', 3)}M within {c.get('pct', 1.0)}%"
    if t == "session":
        nm = {"ny": "NY", "london": "LDN", "tokyo": "TYO", "sydney": "SYD"}.get(c.get("sess"), c.get("sess"))
        sd = c.get("side", "up")
        return f"{nm} session {'break low ↓' if sd == 'down' else 'break ⇅' if sd == 'either' else 'break high ↑'}" + tf
    if t == "pattern":
        return f"candle = {c.get('name')}" + tf
    if t == "notrend":
        return f"no-trend {c.get('bars', 5)} bars (vs EMA{c.get('emaLen', 50)})" + tf
    if t == "trend":
        return f"{c.get('dir', 'any')} trend (EMA{c.get('emaLen', 50)})" + tf
    if t == "ics":
        return f"ICS channel breakout ({c.get('dir', 'any')})" + tf
    return str(t)


def esc(v):
    """Telegram reads messages as HTML and refuses one with a loose < or &."""
    return html.escape(str(v), quote=False)


def chart_link(coin):
    """Link that opens this chart, once the app has learned its own address."""
    base = SETTINGS.get("public_url")
    return f'\n<a href="{html.escape(base)}/?coin={quote(coin)}">Open chart</a>' if base else ""


def _px_text(v):
    """Never let a missing price crash alert formatting — a crash there would
    re-fire every poll and silently block the whole delivery cycle."""
    return f"{v:.6g}" if isinstance(v, (int, float)) else "n/a"


def format_confluence_alert(l, ctx):
    desc = "\n".join("✔ " + esc(cond_text(c)) for c in (l.get("conditions") or []))
    extra = f"price {_px_text(ctx.get('price'))}"
    if any(c.get("type") == "funding" for c in (l.get("conditions") or [])):
        extra += f" · funding {ctx['funding'] * 100:.4f}%/hr"
    return (f"🔔🔗 <b>{esc(l['coin'].split(':')[-1])}</b> confluence met ({l.get('timeframe', '4h')}"
            f"{', close' if l.get('confirm') == 'close' else ''})\n{desc}\n{extra}"
            + (f"\n📝 {esc(l['note'])}" if l.get("note") else "") + chart_link(l["coin"]))


def format_score_alert(l, conds, results, ctx, thr):
    """Checklist message: which conditions scored and which didn't."""
    score = sum(1 for r in results if r)
    rows = "\n".join(("✔ " if r else "✘ ") + esc(cond_text(c))
                     for c, r in zip(conds, results))
    return (f"🎯 <b>{esc(l['coin'].split(':')[-1])}</b> setup score <b>{score}/{len(conds)}</b> "
            f"(need {thr}, {l.get('timeframe', '4h')}"
            f"{', close' if l.get('confirm') == 'close' else ''})\n{rows}\n"
            f"price {_px_text(ctx.get('price'))}"
            + (f"\n📝 {esc(l['note'])}" if l.get("note") else "") + chart_link(l["coin"]))


async def send_telegram(session, text):
    """(outcome, seconds to wait). "sent": Telegram confirmed it. "refused": this
    message will never be accepted. "later": network trouble or rate limit."""
    if not (TG_TOKEN and TG_CHAT):
        print("[telegram disabled] " + text)
        return "sent", 0
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    plain = html.unescape(re.sub(r"<[^>]+>", "", text))[:4000]
    body = {"chat_id": TG_CHAT, "text": text, "parse_mode": "HTML"}
    if len(text) > 4000:
        body = {"chat_id": TG_CHAT, "text": plain}
    try:
        for attempt in (1, 2):
            async with session.post(url, json=dict(body, disable_web_page_preview=True)) as r:
                data = await r.json(content_type=None)
            if data.get("ok"):
                _tg["ok"], _tg["error"] = time.time(), None
                return "sent", 0
            code, why = data.get("error_code"), str(data.get("description"))
            print("telegram not ok:", code, why)
            _tg["error"] = why
            if code == 400 and "chat not found" not in why:
                if attempt == 1 and "parse_mode" in body:
                    body = {"chat_id": TG_CHAT, "text": plain}  # deliver it unformatted
                    continue
                return "refused", 0
            return "later", int((data.get("parameters") or {}).get("retry_after") or 0)
    except Exception as e:
        print("telegram error", type(e).__name__)
        _tg["error"] = "couldn't reach Telegram"
    return "later", 0


_tg = {"ok": None, "error": None}


async def outbox_loop(app):
    """Deliver queued messages in order, apart from the alert checks so a slow
    Telegram can't hold those up. Waits longer after each failure."""
    session, wait = app["session"], 5
    while True:
        pause = 1
        try:
            if PENDING:
                m = PENDING[0]
                late = time.time() - m["t"]
                text = m["text"]
                if late > 600:
                    text = f"⏰ Delayed {_ago(late)}\n" + text
                outcome, after = await send_telegram(session, text)
                if outcome == "later":
                    pause = max(after, wait)
                    wait = min(wait * 2, 300)
                else:
                    if outcome == "refused":
                        _set_aside([m["text"]])
                    PENDING.remove(m)
                    save_outbox()
                    wait = 5
        except Exception as e:
            print("outbox_loop error", e)
            pause = 10
        await asyncio.sleep(pause)


def _ago(sec):
    return f"{sec / 3600:.0f}h" if sec >= 5400 else f"{sec / 60:.0f} min"


def format_alert(l, px, prev, side, target=None, label=None):
    arrow = "▲" if side == "above" else "▼"
    kind = l.get("kind", "level")
    if kind == "line":
        what = f"{l.get('type', 'trend')}line @ <b>{target:.6g}</b>"
    elif kind == "fib":
        what = f"fib <b>{label}</b> @ <b>{target:.6g}</b>"
    else:
        what = f"<b>{l['price']:g}</b>"
    return (f"🔔 <b>{esc(l['coin'].split(':')[-1])}</b> crossed {arrow} {what}\n"
            f"price: {px:g}  ({prev} → {side})"
            + (f"\n📝 {esc(l['note'])}" if l.get("note") else "") + chart_link(l["coin"]))


def effective_level_price(l, now_s):
    """Horizontal -> fixed price. Line -> price of the line at time `now_s`
    (linear interpolation/extrapolation through its two anchor points)."""
    if l.get("kind") == "line":
        p1, p2 = l.get("p1"), l.get("p2")
        if not p1 or not p2 or p2["t"] == p1["t"]:
            return None
        m = (p2["price"] - p1["price"]) / (p2["t"] - p1["t"])
        return p1["price"] + m * (now_s - p1["t"])
    return l["price"]


def level_targets(l, now_s):
    """One drawing can have several alertable price targets.
    horizontal -> 1, trendline -> 1 (interpolated), fib -> N."""
    kind = l.get("kind", "level")
    if kind == "line":
        tp = effective_level_price(l, now_s)
        return [] if tp is None else [(l.get("type", "trend"), tp)]
    if kind == "fib":
        rs, ps = l.get("ratios") or [], l.get("fib_prices") or []
        return [(f"{r:g}", float(p)) for r, p in zip(rs, ps)]
    return [("level", l["price"])]


def evaluate_cross(prev_side, price, level):
    """Pure crossing decision. Returns (new_side, should_fire)."""
    side = "above" if price >= level["price"] else "below"
    fire = False
    if prev_side is not None and side != prev_side:
        d = level.get("direction", "cross")
        fire = (d == "cross"
                or (d == "up" and side == "above")
                or (d == "down" and side == "below"))
    return side, fire


# After a level alert the level stays quiet until price has moved this far from
# it. Without that, a price hovering at a level sends a message every 5 seconds.
QUIET_PCT = 0.15
# A setup that switches on and off while a candle is forming repeats at most
# once per this many seconds.
SETUP_QUIET = 900


def check_target(l, label, price, target):
    """Update the arming state of one price target; True when it should alert."""
    sides, hot = l.setdefault("sides", {}), l.setdefault("hot", {})
    if hot.get(label) and l.get("confirm") != "close":
        if abs(price - target) / target * 100 < QUIET_PCT:
            return False
        # left the band on the other side than announced -> that is a new cross
        hot[label] = False
    side, fire = evaluate_cross(sides.get(label), price,
                                {"price": target, "direction": l.get("direction", "cross")})
    sides[label] = side
    if fire:
        hot[label] = True
    return fire


_JSAVE = [0.0]  # last journal save (throttle for dd/up updates)


_alert_state = {"checked": None, "waiting": {}}  # waiting: alert id -> reason


async def alert_loop(app):
    session = app["session"]
    print(f"alert daemon running (poll {POLL_SECONDS}s, "
          f"telegram {'ON' if TG_TOKEN and TG_CHAT else 'OFF'})")
    # heartbeat so you KNOW the moment a new deploy is live + how many alerts are armed
    armed = sum(1 for l in LEVELS if l.get("alert_enabled"))
    queue_message(f"✅ <b>HL Chart</b> daemon online — {armed} alert(s) armed.")
    while True:
        try:
            _alert_state["checked"] = time.time()
            async with levels_lock:
                active = [l for l in LEVELS if l.get("alert_enabled")]
            # journal entries whose +1h/+4h/+1d outcome is now measurable also
            # need a price, even if that coin has no active alert right now —
            # as do entries still inside the 24h drawdown/uprise window
            due = journal_due()
            now_ts = time.time()
            tracking = [e for e in JOURNAL if now_ts - e["ts"] <= 86400 + POLL_SECONDS]
            coins = sorted(set(l["coin"] for l in active)
                           | set(e["coin"] for e, _ in due)
                           | set(e["coin"] for e in tracking))
            ctxs = await fetch_ctx(session, coins) if coins else {}
            # running max-rise (up) / max-drawdown (dd) per young journal entry;
            # saved throttled so extremes don't hammer the disk every poll
            jdirty = False
            for e in tracking:
                px = (ctxs.get(e["coin"]) or {}).get("px")
                if px and e.get("price"):
                    ch = (px - e["price"]) / e["price"] * 100.0
                    if ch < e.get("dd", 0.0):
                        e["dd"] = round(ch, 3); jdirty = True
                    if ch > e.get("up", 0.0):
                        e["up"] = round(ch, 3); jdirty = True
            if jdirty and now_ts - _JSAVE[0] > 30:
                save_journal(); _JSAVE[0] = now_ts
            if active:
                # prefetch candles (incl. per-condition timeframes) and, where
                # conditions need them, option levels + the live order book
                tf_needs, live_tfs = set(), set()
                opt_coins, book_coins = set(), set()
                for l in active:
                    if l.get("kind") in ("confluence", "score") or l.get("confirm") == "close":
                        tf_needs.add((l["coin"], l.get("timeframe", "4h")))
                        if l.get("confirm") != "close":
                            live_tfs.add((l["coin"], l.get("timeframe", "4h")))
                    if l.get("kind") in ("confluence", "score"):
                        for c in (l.get("conditions") or []):
                            if c.get("tf"):
                                tf_needs.add((l["coin"], c["tf"]))
                                if l.get("confirm") != "close":
                                    live_tfs.add((l["coin"], c["tf"]))
                            if c.get("type") in ("opt", "optroom"):
                                opt_coins.add(l["coin"])
                            if c.get("type") in ("buywall", "nosellwall"):
                                book_coins.add(l["coin"])
                candle_map = {}
                for cn, tf in tf_needs:
                    candle_map[(cn, tf)] = await get_candles(session, cn, tf, live=(cn, tf) in live_tfs)
                opt_map = {c: await get_option_levels_cached(c) for c in opt_coins}
                book_map = {c: await get_book_cached(session, c) for c in book_coins}

                outbox, changed, waiting = [], False, {}
                for l in active:
                    cx = ctxs.get(l["coin"])
                    # Missing data means "unknown": leave the alert exactly as it
                    # was. Treating it as "not met" made alerts fire again.
                    missing = None if cx else "price"
                    if cx and (l.get("kind") in ("confluence", "score") or l.get("confirm") == "close"):
                        tfs = {l.get("timeframe", "4h")} | {
                            c["tf"] for c in (l.get("conditions") or []) if c.get("tf")}
                        if not all(candle_map.get((l["coin"], tf)) for tf in tfs):
                            missing = "candles"
                        elif (book_map.get(l["coin"]) or {}).get("error") and any(
                                c.get("type") in ("buywall", "nosellwall")
                                for c in (l.get("conditions") or [])):
                            missing = "order book"
                    if missing:
                        waiting[l["id"]] = missing
                        continue
                    # ---- confluence (ALL conditions) / score (≥ threshold points) ----
                    if l.get("kind") in ("confluence", "score"):
                        conds = l.get("conditions") or []
                        ctx = ctx_from(l, cx, candle_map)
                        ctx["opt"] = opt_map.get(l["coin"])
                        ctx["book"] = book_map.get(l["coin"])
                        results = []
                        for c in conds:
                            if c.get("tf") and c["tf"] != l.get("timeframe", "4h"):
                                cctx = ctx_from(l, cx, candle_map, tf=c["tf"])
                                cctx["opt"], cctx["book"] = ctx["opt"], ctx["book"]
                            else:
                                cctx = ctx
                            results.append(bool(eval_condition(c, cctx)))
                        if l.get("kind") == "score":
                            try:
                                thr = int(l.get("threshold") or 0)
                            except Exception:
                                thr = 0
                            thr = thr or max(1, len(conds) - 2)
                            met = bool(conds) and sum(results) >= thr
                            msg = format_score_alert(l, conds, results, ctx, thr) if met else None
                            jlabel = l.get("note") or "🎯 score"
                        else:
                            met = bool(conds) and all(results)
                            msg = format_confluence_alert(l, ctx) if met else None
                            jlabel = l.get("note") or "🔗 confluence"
                        jwhy = [("✔ " if r else "✘ ") + cond_text(c)
                                for c, r in zip(conds, results)]
                        prev = l.get("last_met")
                        if prev is None:
                            # first evaluation after create/edit: arm, and if the
                            # condition is ALREADY true, fire once now so a fresh
                            # alert confirms itself instead of sitting silent.
                            l["last_met"] = met
                            changed = True
                            if met and not muted():
                                l["last_fired"] = int(time.time())
                                outbox.append(msg)
                                journal_add(l["coin"], jlabel, ctx["price"], jwhy)
                                if l.get("repeat", "always") == "once":
                                    l["alert_enabled"] = False
                            continue
                        if met != prev:
                            l["last_met"] = met
                            changed = True
                        quiet = (l.get("confirm") != "close"
                                 and time.time() - (l.get("last_fired") or 0) < SETUP_QUIET)
                        if met and not prev and not quiet and not muted():  # just became true
                            l["last_fired"] = int(time.time())
                            outbox.append(msg)
                            journal_add(l["coin"], jlabel, ctx["price"], jwhy)
                            if l.get("repeat", "always") == "once":
                                l["alert_enabled"] = False
                        continue
                    # ---- level / line / fib (optionally candle-close confirmed) ----
                    if l.get("confirm") == "close":
                        cd = closed_only(candle_map[(l["coin"], l.get("timeframe", "4h"))])
                        px = cd[-1]["c"] if cd else None
                    else:
                        px = cx.get("px")
                    if px is None:
                        continue
                    for label, target in level_targets(l, time.time()):
                        if not target or target <= 0:
                            continue
                        before = (l.get("sides", {}).get(label), l.get("hot", {}).get(label))
                        fire = check_target(l, label, px, target)
                        prev, side = before[0], l["sides"][label]
                        if before != (side, l["hot"].get(label)):
                            changed = True
                        if fire and not muted():
                            text = format_alert(l, px, prev, side, target, label)
                            if l.get("wall"):
                                now_usd = await wall_size_now(session, l["coin"], l["wall"])
                                if now_usd is not None:
                                    text += (f"\n🧱 Orders there now: {_money(now_usd)} "
                                             f"(was {_money(l['wall']['ntl'])})")
                            outbox.append(text)
                            journal_add(l["coin"], l.get("note")
                                        or f"{'▲' if side == 'above' else '▼'} {label} {target:g}", px,
                                        await snapshot_why(session, l["coin"], cx))
                            if l.get("repeat", "always") == "once":
                                l["alert_enabled"] = False
                                changed = True
                                break
                _alert_state["waiting"] = waiting
                if changed:
                    async with levels_lock:
                        save_levels(LEVELS)
                for text in outbox:
                    queue_message(text)
            else:
                _alert_state["waiting"] = {}
            # fill in journal outcomes that just became measurable (+1h/+4h/+1d)
            if due:
                jch = False
                for e, h in due[:5]:
                    at = e["ts"] + J_HORIZONS[h]
                    if time.time() - at < 60:
                        px = (ctxs.get(e["coin"]) or {}).get("px")
                    else:  # the server was off at that moment: look the price up
                        try:
                            px = await price_at(session, e["coin"], at)
                        except Exception as err:
                            print("journal price lookup failed", err)
                            continue
                    if e.get("price"):
                        # None = no trade data for that moment; never guessed
                        e.setdefault("out", {})[h] = round(
                            (px - e["price"]) / e["price"] * 100.0, 3) if px else None
                        jch = True
                if jch:
                    save_journal()
        except Exception as e:
            print("alert_loop error", e)
        await asyncio.sleep(POLL_SECONDS)


# ---------- market scanner (📋) ----------
# On-demand trend filter across the busiest coins, via /api/scan.
async def _top_coins(session, top_n):
    """[(vol, coin, asset_ctx)] for the busiest coins, or None on failure.
    One retry after 2s — rapid scans can trip HL's rate limit briefly."""
    uni = ctxarr = None
    for attempt in (1, 2):
        try:
            m = await hl_info(session, {"type": "metaAndAssetCtxs", "dex": "xyz"}, background=True)
            uni, ctxarr = m[0]["universe"], m[1]
            break
        except Exception as e:
            print(f"_top_coins market fetch error (attempt {attempt})", e)
            if attempt == 1:
                await asyncio.sleep(2)
    if uni is None:
        return None
    rows = []
    for i, a in enumerate(uni):
        if a.get("isDelisted"):
            continue
        try:
            vol = float(ctxarr[i].get("dayNtlVlm", 0))
        except Exception:
            vol = 0.0
        rows.append((vol, a["name"], ctxarr[i]))
    rows.sort(key=lambda x: -x[0])
    return rows[:top_n]


def _trend_state(closes, ema_len=50, lookback=50, thresh=0.70):
    """('up'|'down'|'none', % distance from EMA50) — the same trend-vs-EMA
    logic as the chart indicator and alert conditions."""
    n = len(closes)
    if n < ema_len + lookback + 1:
        return None, None
    ev = _ema_series(closes, ema_len)
    i = n - 1
    a = b = 0
    for j in range(lookback):
        e = ev[i - j]
        if e is None:
            continue
        if closes[i - j] > e:
            a += 1
        elif closes[i - j] < e:
            b += 1
    state = ("up" if a / lookback > thresh
             else "down" if b / lookback > thresh else "none")
    dist = round((closes[i] - ev[i]) / ev[i] * 100.0, 2) if ev[i] else None
    return state, dist


async def scan_trend(session, top_n, tf, mode):
    """Trend-state filter scan: mode = up | down | notrend | trend (=all).
    Uses closed candles only, so states match candle-close alerts."""
    rows = await _top_coins(session, top_n)
    if rows is None:
        return None
    out = []
    for _vol, name, c in rows:
        candles = await get_candles(session, name, tf, live=False, background=True)
        closes = [x["c"] for x in closed_only(candles)]
        state, dist = _trend_state(closes)
        if state is None:
            continue
        out.append({"coin": name, "px": _f(c.get("markPx")),
                    "state": state, "vs_ema": dist})
        await asyncio.sleep(0.15)
    if mode in ("up", "down"):
        out = [r for r in out if r["state"] == mode]
    elif mode == "notrend":
        out = [r for r in out if r["state"] == "none"]
    return out


async def api_scan(request):
    """📋 on-demand scan for the UI, with a user-picked filter.
    ?n=3-25 top-volume coins · ?mode=down|up|notrend|trend · ?tf=1h|4h|1d"""
    try:
        n = max(3, min(25, int(request.query.get("n", 12))))
    except Exception:
        n = 12
    mode = request.query.get("mode", "down")
    tf = request.query.get("tf", "4h")
    if tf not in ("1h", "4h", "1d", "1w"):
        tf = "4h"
    if mode not in ("up", "down", "notrend", "trend"):
        return web.json_response({"error": f"unknown mode {mode}"}, status=400)
    results = await scan_trend(request.app["session"], n, tf, mode)
    if results is None:
        return web.json_response({"error": "market data unavailable"}, status=502)
    return web.json_response({"mode": mode, "tf": tf, "scanned": n, "results": results})


async def option_history_loop(app):
    """Load the S&P 500 and Nasdaq-100 chains once per data day and record the
    daily history. Other symbols are never loaded here (free-plan credits)."""
    session = app["session"]
    tries = {}  # (coin, data day) -> downloads attempted; a timeout may still be billed
    while True:
        try:
            asked = expected_chain_date(_utc_now()).isoformat()
            tries = {k: n for k, n in tries.items() if k[1] == asked}
            for coin in OPT_DAILY:
                saved = await load_chain(_opt_symbol(coin))
                fresh = saved and saved["asked"] >= asked
                if not fresh:
                    if not MD_TOKEN or tries.get((coin, asked), 0) >= 3:
                        continue
                    tries[(coin, asked)] = tries.get((coin, asked), 0) + 1
                res = await compute_option_levels(session, coin)
                if res.get("error") or res.get("stale"):
                    print("daily option load", coin, res.get("error") or res["stale"])
                else:
                    record_opt_snapshot(coin, res)
        except Exception as e:
            print("option_history_loop error", e)
        await asyncio.sleep(900)  # re-check every 15 min so it fires promptly


# ---------- 🧠 Brain: every tool on the chart in one reading ----------
# -100..+100: do the tools favour buying here? It follows the owner's method,
# which buys when the 4h trend turns DOWN, so a fresh 4h downtrend adds points.
# Weights are a judgement in the owner's order of importance, not a fitted or
# tested model: walls, fills and whales have no past data to test on. SPX and
# NDX readings are saved so that it can be tested later.
BRAIN_W0 = {"trend": 40, "options": 40, "walls": 10, "fills": 5, "whales": 5,
            "action": 0,  # price action is on trial: shown, saved and judged, no points yet
            "bounce": 0}  # tested on past prices; the owner decides its points


def _brain_points_ok(p):
    """Whole points per tool that add up to 100, so +100 stays the most possible."""
    return (isinstance(p, dict) and set(p) == set(BRAIN_W0)
            and all(type(v) is int and 0 <= v <= 100 for v in p.values()) and sum(p.values()) == 100)


def _brain_points_fill(p):
    """Points saved before a tool existed: the new tool gets 0, the rest stay."""
    return {**dict.fromkeys(BRAIN_W0, 0), **p} if isinstance(p, dict) else p


# The points in use: the owner's own from the Brain's Points tab, else the ones above.
_own_points = _brain_points_fill(SETTINGS.get("brain_points"))
BRAIN_W = {k: (_own_points if _brain_points_ok(_own_points) else BRAIN_W0)[k] for k in BRAIN_W0}
BRAIN_TFS = ("4h", "1h")  # timeframes the trend part can use; the first is the default
BRAIN_FRESH_DAYS = 10     # a downtrend start counts this long
BRAIN_FILE = STATE_DIR / "brain.json"
BRAIN_KEEP_DAYS = 365
BRAIN_EVERY = 300
BRAIN_FINE_DAYS = 7       # older readings are thinned to one per 15 minutes
BRAIN = read_state(BRAIN_FILE, dict, {})  # coin -> [[t, score, trend, options, walls, fills, whales, px, 1h trend,
#            4h chance, 4h target, 1h chance, 1h target, action 5m, action 1h,
#            ups 5m, downs 5m, ups 1h, downs 1h, bounce]]; score and trend are 4h. The score is
#            the number shown then; the history recounts it with the points in use (_brain_rows)
_brain_walls = {}   # coin -> (time, smoothed imbalance)
_brain_cache = {}   # coin -> (time, result)
_brain_locks = {}


def _clip(v):
    return max(-1.0, min(1.0, v))


def _down_start(candles, ema_len=50, lookback=50, thresh=0.70):
    """(state now, index of the candle where the present state began)."""
    closes = [c["c"] for c in candles]
    n = len(closes)
    if n < ema_len + lookback + 1:
        return None, None
    ev = _ema_series(closes, ema_len)
    side = [0 if e is None or c == e else 1 if c > e else -1 for c, e in zip(closes, ev)]

    def state(i):
        w = side[i - lookback + 1:i + 1]
        return ("up" if w.count(1) / lookback > thresh
                else "down" if w.count(-1) / lookback > thresh else "none")
    now, i = state(n - 1), n - 1
    while i > ema_len + lookback and state(i - 1) == now:
        i -= 1
    return now, i


def _day_range(coin, d1):
    """Average range of the last 14 finished days, in price; None if too few.
    Stocks and indexes barely move at the weekend, so those days don't count."""
    if coin.startswith("xyz:"):
        d1 = [c for c in d1 if dt.datetime.fromtimestamp(c["t"] / 1000, dt.timezone.utc).weekday() < 5]
    d1 = d1[-15:]
    if len(d1) < 15:
        return None
    return sum(max(b["h"], a["c"]) - min(b["l"], a["c"]) for a, b in zip(d1, d1[1:])) / 14


def _start_range(coin, d1, start_ms):
    """Average day's range as it was when the downtrend started, so that the
    level below the start stays where it is; today's when history is too short."""
    return _day_range(coin, [c for c in d1 if c["t"] + 86400_000 <= start_ms]) or _day_range(coin, d1)


BUY_LEVEL_DAYS = 10  # weekdays after the start in which past cases were counted


def _brain_level(coin, cs, d1, px, now=None):
    """The price one average day's range below the start of the running downtrend:
    {start, level, away, at, hit, day, days} or None. away is in % of the price, hit
    is when a candle first closed there. SPX and NDX only, like its past cases."""
    if coin not in BOUNCE_COINS:
        return None
    state, i = _down_start(cs)
    if state != "down":
        return None
    began = cs[i]["t"] + (cs[1]["t"] - cs[0]["t"])
    rng = _start_range(coin, d1, began)
    if not rng:
        return None
    level = cs[i]["c"] - rng
    hit = next((c["t"] + (cs[1]["t"] - cs[0]["t"]) for c in cs[i + 1:] if c["c"] <= level), None)
    d = dt.datetime.fromtimestamp(began / 1000, dt.timezone.utc).date()
    today = dt.datetime.fromtimestamp(now or time.time(), dt.timezone.utc).date()
    day = sum((d + dt.timedelta(days=k)).weekday() < 5 for k in range(1, (today - d).days + 1))
    return {"start": cs[i]["c"], "level": level, "away": round((px - level) / px * 100, 2),
            "at": px <= level, "hit": hit and hit // 1000, "day": day, "days": BUY_LEVEL_DAYS}


async def _brain_trend(session, coin, px, d1, tf):
    cs = closed_only(await get_candles(session, coin, tf, live=False))
    if not cs:  # unknown, not "no trend": the missing points could fire an alert
        raise RuntimeError(f"no {tf} candles")
    state, i = _down_start(cs)
    if state is None:
        return None, f"not enough {tf} candles yet"
    if state == "up":
        return 0.0, f"{tf} uptrend: no downtrend entry now"
    if state == "none":
        return 0.0, f"no {tf} trend: no downtrend entry now"
    start = cs[i]["c"]
    days = (time.time() - (cs[i]["t"] / 1000 + _TF_SEC[tf])) / 86400
    move = (px - start) / start * 100
    ago = f"{days * 24:.0f}h" if days < 2 else f"{days:.0f} days"
    txt = f"{tf} downtrend started {ago} ago at {_px_text(start)}, price {move:+.1f}% since"
    if days > BRAIN_FRESH_DAYS:
        return 0.2, txt + " (old signal)"
    rng = _start_range(coin, d1, cs[i]["t"] + _TF_SEC[tf] * 1000)
    if rng and px <= start - rng:
        return 1.0, txt + ", a full average day's range lower"
    return 0.6, txt


ACTION_HOURS = 4


def _trend_recent(cs, n, ema_len=50, lookback=50, thresh=0.70):
    """Trend Time vs EMA over the last n candles: (up trends started, down trends
    started, candles in uptrend, candles in downtrend), or None if too few."""
    if len(cs) < ema_len + lookback + n + 1:
        return None
    closes = [c["c"] for c in cs]
    side = [0 if e is None or c == e else 1 if c > e else -1
            for c, e in zip(closes, _ema_series(closes, ema_len))]
    states = []
    for i in range(len(cs) - n - 1, len(cs)):
        w = side[i - lookback + 1:i + 1]
        states.append(1 if w.count(1) / lookback > thresh else -1 if w.count(-1) / lookback > thresh else 0)
    new = list(zip(states, states[1:]))
    return (sum(b == 1 != a for a, b in new), sum(b == -1 != a for a, b in new),
            states[1:].count(1), states[1:].count(-1))


async def _brain_action(session, coin):
    """(reading, text, saved values): how the 5m and 1h trends behaved in the past
    4 hours. More downtrend counts as good for buying, as in the owner's method."""
    got, said = {}, []
    for tf in ("5m", "1h"):
        n = ACTION_HOURS * 3600 // _TF_SEC[tf]
        r = _trend_recent(closed_only(await get_candles(session, coin, tf, live=False)), n)
        if r is None:
            return None, f"not enough {tf} candles yet", [None] * 6
        got[tf] = (round((r[3] - r[2]) / n, 2), r[0], r[1])

        def hm(k):
            m = k * _TF_SEC[tf] // 60
            return f"{m // 60}h{m % 60:02d}" if m % 60 else f"{m // 60}h"
        said.append(f"{tf}: turned up {r[0]}x, down {r[1]}x, {hm(r[2])} in uptrend, {hm(r[3])} in downtrend")
    a, b = got["5m"], got["1h"]
    return (a[0] + b[0]) / 2, "past 4h · " + " · ".join(said), [a[0], b[0], *a[1:], *b[1:]]


# ---- Bounce: is price stretched down in a way that is usually followed by a rise? ----
# Eight simple readings of the 4h candles, each ranked with a fixed table and added
# with fixed weights. Both come from SPX and NDX daily prices of 1991-2018. Next-day
# result on data the weights had not seen: SPX and NDX daily 2019-2026, and 4h candles
# of ES and NQ 2024-2026, better after a high score on both. The effect is small, lasts
# about a day, and wasn't there on single stocks, so it is for SPX and NDX only.
BOUNCE_COINS = ("xyz:SP500", "xyz:XYZ100")
BOUNCE_MEAN = -0.0141
BOUNCE = {  # reading: (weight, values, their rank)
    "dd10": (-1.415, [-11.3454, -5.2642, -4.4216, -3.8219, -3.3538, -2.9453, -2.584, -2.2882, -2.0123, -1.7329, -1.4752, -1.2567, -1.0411, -0.8543, -0.6887, -0.5273, -0.3868, -0.2557, -0.1428, -0.037, 0.0],
             [0.0, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.35, 0.4, 0.45, 0.5, 0.55, 0.6, 0.65, 0.7, 0.75, 0.8, 0.85, 0.9, 0.95, 1.0]),
    "er5": (0.688, [0.0, 0.0398, 0.0812, 0.1237, 0.1641, 0.2065, 0.2493, 0.2929, 0.3409, 0.3903, 0.436, 0.485, 0.5332, 0.5866, 0.6437, 0.7035, 0.7673, 0.8381, 0.9181, 1.0],
             [0.0, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.35, 0.4, 0.45, 0.5, 0.55, 0.6, 0.65, 0.7, 0.75, 0.8, 0.85, 0.9, 0.975]),
    "accel8": (-1.02, [-0.4228, -0.0784, -0.0559, -0.0427, -0.034, -0.0272, -0.0211, -0.0159, -0.0112, -0.0067, -0.0024, 0.0023, 0.0069, 0.0118, 0.0181, 0.0255, 0.0334, 0.0436, 0.0584, 0.0848, 0.4803],
             [0.0, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.35, 0.4, 0.45, 0.5, 0.55, 0.6, 0.65, 0.7, 0.75, 0.8, 0.85, 0.9, 0.95, 1.0]),
    "er8": (1.01, [0.0, 0.0319, 0.0637, 0.0937, 0.1229, 0.1522, 0.1845, 0.2186, 0.2502, 0.2852, 0.3198, 0.3559, 0.3958, 0.4363, 0.4832, 0.5312, 0.589, 0.655, 0.7369, 0.8421, 1.0],
             [0.0, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.35, 0.4, 0.45, 0.5, 0.55, 0.6, 0.65, 0.7, 0.75, 0.8, 0.85, 0.9, 0.95, 1.0]),
    "er3": (0.907, [0.0, 0.0596, 0.1206, 0.1791, 0.2376, 0.3006, 0.363, 0.4255, 0.4868, 0.556, 0.6247, 0.6916, 0.7619, 0.8343, 0.9079, 0.9923, 1.0],
             [0.0, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.35, 0.4, 0.45, 0.5, 0.55, 0.6, 0.65, 0.7, 0.75, 0.9]),
    "updays50": (0.906, [0.3, 0.42, 0.44, 0.46, 0.48, 0.5, 0.505, 0.52, 0.54, 0.56, 0.58, 0.6, 0.62, 0.64, 0.66, 0.8],
             [0.0, 0.05, 0.1, 0.15, 0.2, 0.275, 0.35, 0.425, 0.525, 0.625, 0.725, 0.8, 0.85, 0.9, 0.95, 1.0]),
    "timeabove5": (-1.391, [0.0, 0.2, 0.4, 0.6, 0.8, 1.0],
             [0.05, 0.175, 0.325, 0.5, 0.675, 0.9]),
    "er20": (0.672, [0.0, 0.0177, 0.0366, 0.0557, 0.0739, 0.0955, 0.1145, 0.1346, 0.1549, 0.1758, 0.1976, 0.2212, 0.2448, 0.2691, 0.2979, 0.332, 0.3681, 0.4097, 0.4673, 0.5591, 0.8829],
             [0.0, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.35, 0.4, 0.45, 0.5, 0.55, 0.6, 0.65, 0.7, 0.75, 0.8, 0.85, 0.9, 0.95, 1.0]),
}


def _bounce_score(cs):
    """About -3..+3 (1 = high) from finished 4h candles without the weekend, or None."""
    if len(cs) < 60:
        return None
    c, h = [x["c"] for x in cs], [x["h"] for x in cs]
    r = [math.log(b / a) for a, b in zip(c, c[1:])]
    sd = statistics.stdev(r[-20:])
    if not sd:
        return None
    ema, above = c[0], []
    for x in c:
        ema += (x - ema) / 3
        above.append(x > ema)
    got = {"dd10": math.log(c[-1] / max(h[-10:])) / sd,
           "accel8": math.log(c[-1] / c[-9]) - math.log(c[-9] / c[-17]),
           "updays50": sum(x > 0 for x in r[-50:]) / 50, "timeabove5": sum(above[-5:]) / 5}
    for n in (3, 5, 8, 20):
        path = sum(abs(b - a) for a, b in zip(c[-n - 1:], c[-n:]))
        got[f"er{n}"] = abs(c[-1] - c[-1 - n]) / path if path else 0.0

    def rank(v, xs, ps):
        i = bisect.bisect_right(xs, v)
        if i == 0 or i == len(xs):
            return ps[0] if i == 0 else ps[-1]
        return ps[i - 1] + (ps[i] - ps[i - 1]) * (v - xs[i - 1]) / (xs[i] - xs[i - 1])
    return sum(w * (rank(got[k], xs, ps) - 0.5) for k, (w, xs, ps) in BOUNCE.items()) - BOUNCE_MEAN


def _weekday_4h(c):
    """False for candles that lie in the weekend break of the index futures."""
    t = dt.datetime.fromtimestamp(c["t"] / 1000, dt.timezone.utc)
    return not (t.weekday() == 5 or (t.weekday() == 6 and t.hour < 20) or (t.weekday() == 4 and t.hour >= 20))


# How deep past drops went in the 5 trading days after the setup below, as the
# share whose lowest price stayed above 1, 2 and 3 average day's ranges. SPX and
# NDX on daily prices: 97 setups in 2019-2026, 299 in 1999-2018.
DEPTH_SHARES = ((44, 77, 91), (50, 81, 93))
DEPTH_DAYS = 7      # calendar days = 5 trading days; the next setup counts only after that
_depth_bounce = {}  # (coin, candle time) -> Bounce at that close
_depth_low = {}     # (coin, setup time) -> lowest price seen since


def _down_flags(cs, ema_len=50, lookback=50, thresh=0.70):
    """For each candle: was the downtrend of _down_start on at its close?"""
    closes = [c["c"] for c in cs]
    below = [e is not None and c < e for c, e in zip(closes, _ema_series(closes, ema_len))]
    return [i >= ema_len + lookback and sum(below[i - lookback + 1:i + 1]) / lookback > thresh
            for i in range(len(cs))]


def _brain_depth(coin, cs, d1, px, now=None):
    """The latest setup (4h downtrend and Bounce over 1 at a 4h close) if it is at
    most 5 trading days old: {t, price, low, day, levels: [{price, away, hit}]} or
    None. low is the lowest price since; cs are finished 4h candles."""
    if coin not in BOUNCE_COINS:
        return None
    down, week, last = _down_flags(cs), [], None
    for i, c in enumerate(cs):
        if not _weekday_4h(c):
            continue
        week.append(c)
        if not down[i] or (last is not None and c["t"] - cs[last]["t"] < DEPTH_DAYS * 86400_000):
            continue
        key = (coin, c["t"])
        if key not in _depth_bounce:
            _depth_bounce[key] = _bounce_score(week[-400:])
        if (_depth_bounce[key] or 0) > 1:
            last = i
    if last is None:
        return None
    end = cs[last]["t"] // 1000 + _TF_SEC["4h"]
    now = now or time.time()
    if now - end > DEPTH_DAYS * 86400:
        return None
    rng, price = _start_range(coin, d1, end * 1000), cs[last]["c"]
    if not rng:
        return None
    # Finished candles miss a dip in the running one, so the lowest price seen is kept.
    low = min([px, _depth_low.get((coin, end), px)] + [c["l"] for c in cs[last + 1:]])
    _depth_low[(coin, end)] = low
    d, today = (dt.datetime.fromtimestamp(x, dt.timezone.utc).date() for x in (end, now))
    day = sum((d + dt.timedelta(days=k)).weekday() < 5 for k in range(1, (today - d).days + 1))
    return {"t": end, "price": price, "low": low, "day": min(day, 5), "shares": DEPTH_SHARES,
            "levels": [{"price": price - k * rng, "away": round((px - price + k * rng) / px * 100, 2),
                        "hit": low <= price - k * rng} for k in (1, 2, 3)]}


async def _brain_bounce(session, coin):
    if coin not in BOUNCE_COINS:
        return None, "works for SPX and NDX only"
    cs = [c for c in closed_only(await get_candles(session, coin, "4h", live=False)) if _weekday_4h(c)]
    s = _bounce_score(cs)
    if s is None:
        return None, "not enough 4h candles yet"
    top = max(c["h"] for c in cs[-10:])
    say = ("sharp drop: the next 24 hours were slightly better than normal on average, which can be luck" if s >= 1
           else "some drop, no clear effect on the next 24 hours" if s >= 0.4
           else "stretched up or drifting: no bounce to expect" if s <= -1 else "nothing special")
    return _clip(s / 2), (f"{say} · last 4h close {(cs[-1]['c'] / top - 1) * 100:+.1f}% from the high of the "
                          f"last 10 candles · strength {s:+.1f}, high from +1")


# --- "Fitted to the past": rules a computer picked from about 1.2 million so that 90%
# of the signals since 1999 were right. Asked for by the owner as a look at the past;
# the same method was right only 63% of the time on years it had not seen (any day: 60%).
# It gives no points and no alerts. Right = the close 5 weekdays later is higher.
FIT_RULES = (
    (("downrow", ">", 3), ("age", "<=", 2)),
    (("dd40", ">", -5.75), ("e20", "<=", -2.58)),
    (("m1", "<=", 0.71), ("e50", ">", -0.37), ("age", ">", 10)),
    (("rsi2", "<=", 5.65), ("m10", ">", -2.51), ("e9", ">", -1.69)),
    (("bounce", "<=", 1.67), ("dd40", "<=", -6.41), ("calm", "<=", 1.54)),
)
FIT_MADE = 1798243200_000  # 26 Dec 2026: days from here on are new to the rules
FIT_HOLD = 5
FIT_WARM = 80              # weekdays needed before the averages settle
FIT_FILE = STATE_DIR / "fitted.json"
FIT = read_state(FIT_FILE, dict, {})  # coin -> {"upto": ms, "sig": [[candle ms, close, close 5 weekdays later or None]]}
_fit_memo = {}


def _fit_flags(cs):
    """For each finished weekday candle: the numbers of the rules that fit (empty
    outside a downtrend), or None while there is too little history."""
    c, h, l = ([x[k] for x in cs] for k in "chl")
    n = len(c)
    ema = {}
    for span in (9, 20, 50):
        e, ema[span] = c[0], []
        for x in c:
            e += (x - e) * 2 / (span + 1)
            ema[span].append(e)
    below = [x < e for x, e in zip(c, ema[9])]
    out, up, dn, row, age = [], 0.0, 0.0, 0, 0
    for i in range(n):
        d = c[i] - c[i - 1] if i else 0.0
        r = math.log(c[i] / c[i - 1]) if i else 0.0
        if i == 1:
            up, dn = max(r, 0.0), max(-r, 0.0)
        elif i:
            up, dn = (up + max(r, 0.0)) / 2, (dn + max(-r, 0.0)) / 2
        row = row + 1 if d < 0 else 0
        down = i >= 8 and sum(below[i - 8:i + 1]) / 9 > 0.7
        age = age + 1 if down else 0
        if i < FIT_WARM:
            out.append(None)
            continue
        rng = sum(a - b for a, b in zip(h[i - 13:i + 1], l[i - 13:i + 1])) / 14
        if not down or not rng:
            out.append([])
            continue
        v = {"downrow": row, "age": age, "dd40": (c[i] - max(h[i - 39:i + 1])) / rng, "m1": d / rng,
             "m10": (c[i] - c[i - 10]) / rng, "rsi2": 100 * up / (up + dn) if up + dn else 50,
             "calm": rng / c[i] * 100, "bounce": _bounce_score(cs[:i + 1]),
             **{f"e{k}": (c[i] - ema[k][i]) / rng for k in ema}}
        out.append([k for k, rule in enumerate(FIT_RULES, 1)
                    if all(v[f] is not None and (v[f] > x if op == ">" else v[f] <= x) for f, op, x in rule)])
    return out


def _brain_fit(coin, d1):
    """{now, day, last, rules, past, new} for the panel, or None. "new" holds the signals
    since the rules were made; they are saved, so that record can't change later."""
    if coin not in BOUNCE_COINS:
        return None
    cs = [c for c in d1 if dt.datetime.fromtimestamp(c["t"] / 1000, dt.timezone.utc).weekday() < 5]
    if len(cs) <= FIT_WARM:
        return None
    if coin in _fit_memo and _fit_memo[coin][0] == cs[-1]["t"]:
        return _fit_memo[coin][1]
    flags = _fit_flags(cs)
    at = {c["t"]: i for i, c in enumerate(cs)}
    ent = FIT.get(coin) or {"upto": 0, "sig": []}
    saved = {"upto": ent["upto"], "sig": [list(x) for x in ent["sig"]]}
    past, last = [], None  # last = index of the latest signal
    for i, c in enumerate(cs):
        if c["t"] >= FIT_MADE and c["t"] <= saved["upto"]:
            if any(x[0] == c["t"] for x in saved["sig"]):
                last = i
            continue
        if flags[i] and (last is None or i - last >= FIT_HOLD):
            last = i
            (saved["sig"] if c["t"] >= FIT_MADE else past).append([c["t"], c["c"], None])
    saved["upto"] = max(saved["upto"], cs[-1]["t"])
    for x in past + saved["sig"]:
        i = at.get(x[0])
        if x[2] is None and i is not None and i + FIT_HOLD < len(cs):
            x[2] = cs[i + FIT_HOLD]["c"]
    if cs[-1]["t"] >= FIT_MADE and saved != ent:
        FIT[coin] = saved
        write_text_safe(FIT_FILE, json.dumps(FIT))
    row = lambda x: {"t": x[0] // 1000, "price": x[1], "end": x[2]}
    got = {"now": last is not None and len(cs) - 1 - last < FIT_HOLD, "day": None if last is None else len(cs) - 1 - last,
           "fits": bool(flags[-1]), "downtrend": _fit_down(cs), "past": [row(x) for x in past],
           "new": [row(x) for x in saved["sig"]], "asof": cs[-1]["t"] // 1000}
    _fit_memo[coin] = (cs[-1]["t"], got)
    return got


def _fit_down(cs):
    e, below = cs[0]["c"], []
    for x in cs:
        e += (x["c"] - e) * 2 / 10
        below.append(x["c"] < e)
    return sum(below[-9:]) / 9 > 0.7


# The owner's order: daily walls matter most, then weekly, then monthly.
BRAIN_EXPIRIES = (("near", "daily", 3), ("week", "weekly", 2), ("month", "monthly", 1))
_brain_wall_memo = {}   # symbol -> ((data date, day), {mode: walls})


def _option_day(now):
    """The day whose expiry still trades: after the New York close it's the next."""
    y = now.year  # US summer time: second Sunday of March to first of November
    mar, nov = dt.date(y, 3, 8), dt.date(y, 11, 1)
    summer = (mar + dt.timedelta(days=6 - mar.weekday()) <= now.date()
              < nov + dt.timedelta(days=6 - nov.weekday()))
    ny = now - dt.timedelta(hours=4 if summer else 5)
    return ny.date() + dt.timedelta(days=ny.hour * 60 + ny.minute >= 16 * 60 + 15)


async def _brain_walls_of(chain, day):
    tag, (old, got) = (chain["date"], day), _brain_wall_memo.get(chain["sym"], (None, None))
    if old != tag:
        def work():
            return {m: _wall_levels(chain, m, day) for m, _, _ in BRAIN_EXPIRIES}
        got = await asyncio.to_thread(work)
        _brain_wall_memo[chain["sym"]] = (tag, got)
    return got


def _wall_score(px, w, rng, k=1.0):
    """One expiry, -1..+1. Near the put wall is good for buying, near the call
    wall is bad. A wall that price has broken fades out and never turns against
    the direction. Max pain pulls a little. k converts QQQ levels to NDX."""
    def near(d):  # d = how far price is on the unbroken side
        return max(0.0, 1 - d / rng if d >= 0 else 1 + 2 * d / rng)
    put = near(px - w["put_wall"] * k) if w["put_wall"] else 0
    call = near(w["call_wall"] * k - px) if w["call_wall"] else 0
    return 0.8 * (put - call) + 0.2 * _clip((w["max_pain"] * k - px) / rng)


async def _brain_options(coin, px, rng):
    """Saved option data only, so this never spends download credits."""
    res = await get_option_levels_cached(coin)
    if res.get("error"):
        return None, "no recent option data (load 📌 Options)"
    if not rng:
        return None, "not enough daily candles yet"
    chain, day = await load_chain(_opt_symbol(coin)), _option_day(_utc_now())
    sets = [(await _brain_walls_of(chain, day), 1.0)]
    if coin == "xyz:XYZ100":
        qqq = await load_chain("QQQ")
        if qqq and qqq["date"] == chain["date"] and chain["spot"] and qqq["spot"]:
            sets.append((await _brain_walls_of(qqq, day), chain["spot"] / qqq["spot"]))
    use = []  # (name, weight, score, walls to show)
    for mode, name, weight in BRAIN_EXPIRIES:
        got = [(w[mode], k) for w, k in sets if not w[mode].get("error")]
        if got:
            use.append((name, weight, sum(_wall_score(px, w, rng, k) for w, k in got) / len(got), got[0]))
    if not use:
        return None, "no upcoming expiry in the option data"
    total = sum(u[1] for u in use)
    # x2: walls of all three expiries are rarely close together, so without it
    # most of the points could never be used
    v = _clip(2 * sum(w * x for _, w, x, _ in use) / total)

    def wall(p, k):
        return f"{_px_text(p * k)} ({(p * k - px) / px * 100:+.1f}%)" if p else "none"
    txt = " · ".join(f"{name} {round(2 * w * x / total * BRAIN_W['options']):+d}: put wall {wall(g['put_wall'], k)}, "
                     f"call wall {wall(g['call_wall'], k)}" for name, w, x, (g, k) in use)
    if len(sets) > 1:
        txt += " · QQQ walls counted half"
    flip = res.get("gamma_flip")
    if flip and px < flip:
        txt += f" · ⚠️ below the gamma flip {_px_text(flip)}: a fall can speed up"
    return v, txt


# ---- chance of getting back to the owner's target ----
# Standard barrier formula: the chance that price touches a level within T is
# 2 x N(-distance / (volatility x sqrt(T))), with the volatility that options are
# priced at. Checked for SPX and NDX only: on days since 2013 the 30-day chances
# came true about as often as stated; over 90 days they are on the cautious side.
_brain_iv_memo = {}   # symbol -> (data date, volatility)


def _atm_iv(chain):
    """Volatility of ~30-day options with strikes within 1% of price, or None."""
    spot, data_day, exps = chain["spot"], dt.date.fromisoformat(chain["date"]), {}
    if not spot:
        return None
    for exp, _, strike, _, iv in chain["rows"]:
        if iv > 0 and abs(strike / spot - 1) < 0.01:
            exps.setdefault(exp, []).append(iv)
    pts = sorted(((dt.date.fromisoformat(e) - data_day).days, statistics.median(v))
                 for e, v in exps.items() if len(v) >= 4)
    pts = [p for p in pts if 7 <= p[0] <= 120]
    below, above = [p for p in pts if p[0] <= 30], [p for p in pts if p[0] >= 30]
    if below and above:
        (d0, v0), (d1, v1) = below[-1], above[0]
        w = 0 if d0 == d1 else (30 - d0) / (d1 - d0)
        return math.sqrt((v0 * v0 * d0 * (1 - w) + v1 * v1 * d1 * w) / 30)
    return (below[-1] if below else above[0])[1] if pts else None


BRAIN_DRIFT = 0.046   # long-run rise a year, SPX and NDX 1990-2012; improved 2013-2026 too


def _touch_chance(px, level, iv, days, tilt=0.0):
    """Chance that price touches a higher level within `days`. tilt = extra move
    expected from the tools, as a fraction of price."""
    x, sd = math.log(level / px), iv * math.sqrt(days / 365)
    m = BRAIN_DRIFT * days / 365 + tilt

    def n(z):
        return 0.5 * math.erfc(-z / math.sqrt(2))
    return min(1.0, n((m - x) / sd) + math.exp(min(50, 2 * m * x / sd ** 2)) * n((-x - m) / sd))


# Which tools move the chance is measured, never assumed. On past data neither the
# 4h signal (1990-2026) nor options (2026) moved it reliably, and the other tools
# had no past data. So all start at 0 and are measured on the saved readings.
BRAIN_LEARN_DAYS = 60
_BRAIN_COL = {"trend": 2, "options": 3, "walls": 4, "fills": 5, "whales": 6, "trend1h": 8,
              "action5m": 13, "action1h": 14, "bounce": 19}
_brain_learned = {}   # tool -> {"days", "eff", "mean": {coin: its usual reading}}


def _brain_learn(history):
    """For each tool: how far price moved in the next 24 hours (in usual daily
    moves) when the reading was above or below its usual value. The markets move
    together and hours overlap, so one day counts as one case. An effect is used
    only after BRAIN_LEARN_DAYS and when luck is unlikely (2 standard errors),
    and then smaller than measured."""
    hours = {}
    for coin in OPT_DAILY:
        h = {}
        for r in history.get(coin) or []:
            h.setdefault(int(r[0] // 3600), r)
        hours[coin] = h
    out = {}
    for tool, col in _BRAIN_COL.items():
        sxx = sxy = 0.0
        days, means, used = set(), {}, 0
        for coin, h in hours.items():
            pts = [(r[col], math.log(h[t + 24][7] / r[7]), t // 24) for t, r in h.items()
                   if len(r) > col and r[col] is not None and t + 24 in h]
            days |= {d for _, _, d in pts}
            if len(pts) < 48:
                continue
            mv, my = statistics.fmean(p[0] for p in pts), statistics.fmean(p[1] for p in pts)
            sd = statistics.pstdev(p[1] for p in pts)
            if not sd:
                continue
            used += 1
            means[coin] = mv
            sxx += sum((p[0] - mv) ** 2 for p in pts)
            sxy += sum((p[0] - mv) * (p[1] - my) / sd for p in pts)
        eff, same = 0.0, 24 * used  # rows that count as one case
        if len(days) >= BRAIN_LEARN_DAYS and sxx > 1e-9 and abs(sxy) / math.sqrt(sxx * same) >= 2:
            eff = sxy / (sxx + same / 0.15 ** 2)
        out[tool] = {"days": len(days), "eff": eff, "mean": means}
    return out


def _brain_target(cs):
    """(highest price of the 10 days before the drop, True) in a downtrend, else
    (highest price of the last 10 days, False). None if unknown."""
    state, i = _down_start(cs)
    if state is None:
        return None
    end = i if state == "down" else len(cs) - 1
    since = cs[end]["t"] - 10 * 86400 * 1000
    return max(c["h"] for c in cs[:end + 1] if c["t"] >= since), state == "down"


async def _brain_odds(coin, px, target, readings):
    """{target, drop, p14, p30, p90, low, rise, tools} or None when it can't be worked
    out. rise and tools say how many points of p30 came from what."""
    if coin not in OPT_DAILY or not target or (await get_option_levels_cached(coin)).get("error"):
        return None
    sym = _opt_symbol(coin)
    chain = await load_chain(sym)
    if _brain_iv_memo.get(sym, (None,))[0] != chain["date"]:
        _brain_iv_memo[sym] = (chain["date"], await asyncio.to_thread(_atm_iv, chain))
    iv, (level, drop) = _brain_iv_memo[sym][1], target
    if not iv:
        return None
    out = {"target": level, "drop": drop, "iv": round(iv, 4),
           "low": px * math.exp(-1.2816 * iv * math.sqrt(30 / 365))}  # touched 1 time in 5
    if level <= px * 1.003:
        return out
    tilt = {}
    for tool, v in readings.items():
        got = _brain_learned.get(tool, {})
        usual = got.get("mean", {}).get(coin)
        tilt[tool] = 0.0 if v is None or usual is None else \
            got["eff"] * (v - usual) * iv * math.sqrt(1 / 365)
    total = sum(tilt.values())
    p30 = _touch_chance(px, level, iv, 30, total)
    flat = _touch_chance(px, level, iv, 30, -BRAIN_DRIFT * 30 / 365)
    return out | {
        "p14": round(_touch_chance(px, level, iv, 14, total), 3),
        "p30": round(p30, 3), "p90": round(_touch_chance(px, level, iv, 90, total), 3),
        "rise": round((_touch_chance(px, level, iv, 30) - flat) * 100, 1),
        "need": BRAIN_LEARN_DAYS,
        "tools": [{"k": "trend" if k == "trend1h" else k, "days": _brain_learned.get(k, {}).get("days", 0),
                   "on": bool(_brain_learned.get(k, {}).get("eff")),
                   "pts": round((p30 - _touch_chance(px, level, iv, 30, total - t)) * 100, 1)}
                  for k, t in tilt.items()]}


def _pct(p):
    return f"{max(5, min(95, round(p * 100)))}%"


async def _brain_book(session, coin):
    """(price, imbalance of waiting orders within 1%), smoothed over ~2 minutes
    because orders come and go every second."""
    for ns in (4, 3, 2):
        bid, ask, book = await get_mid_and_book(session, coin, ns)
        mid = (bid + ask) / 2
        if min(mid - book["bids"][-1]["lo"], book["asks"][-1]["hi"] - mid) / mid >= 0.01:
            break
    b, a = _band_sum(book["bids"], mid, 1, "bids"), _band_sum(book["asks"], mid, 1, "asks")
    if b + a <= 0:
        return mid, None, "order book is empty"
    raw, now = (b - a) / (b + a), time.time()
    t0, old = _brain_walls.get(coin, (0, raw))
    k = 1.0 if now - t0 > 600 else 1 - math.exp(-(now - t0) / 120)
    val = old + (raw - old) * k
    _brain_walls[coin] = (now, val)
    return mid, _clip(val / 0.4), f"within 1%: {_money(b)} waiting to buy, {_money(a)} to sell"


def _brain_fills(coin):
    now = time.time()
    use = [z for t, z in FLOW.get(coin, {}).items() if t >= now - 4 * 3600]
    b = sum(v[0] for z in use for v in z.values())
    s = sum(v[1] for z in use for v in z.values())
    if len(use) < 6 or b + s <= 0:
        return None, "fewer than 30 minutes of trades recorded"
    return _clip((b - s) / (b + s) / 0.25), f"last 4h: {100 * b / (b + s):.0f}% aggressive buying of {_money(b + s)}"


def _brain_whales(coin):
    since = (time.time() - 86400) * 1000
    use = [w for w in WHALES.get(coin, []) if w["t"] >= since and w["ntl"] >= WHALE_BIG_USD]
    b = sum(w["ntl"] for w in use if w["side"] == "B")
    s = sum(w["ntl"] for w in use if w["side"] == "A")
    if len(use) < 3:
        return None, "fewer than 3 whale entries in 24h"
    return _clip((b - s) / (b + s) / 0.5), f"last 24h: whales bought {_money(b)}, sold {_money(s)}"


def _brain_pts(k, v):
    """Points from the saved (2-decimal) value, so the history adds up exactly."""
    return None if v is None else round(round(v, 2) * BRAIN_W[k])


def _action_of(r):
    """The price action reading of a saved row: 5m and 1h count the same."""
    return None if len(r) < 15 or r[13] is None or r[14] is None else (r[13] + r[14]) / 2


async def compute_brain(session, coin):
    px, walls, wtxt = await _brain_book(session, coin)
    d1 = closed_only(await get_candles(session, coin, "1d", live=False))
    if not d1:  # unknown: guessing could fire an alert
        raise RuntimeError("no daily candles")
    rng = _day_range(coin, d1)
    rest = {"options": await _brain_options(coin, px, rng), "walls": (walls, wtxt),
            "fills": _brain_fills(coin), "whales": _brain_whales(coin)}
    *act, act_saved = await _brain_action(session, coin)
    rest["action"] = tuple(act)
    rest["bounce"] = await _brain_bounce(session, coin)
    trend, odds, level, depth = {}, {}, {}, None
    for tf in BRAIN_TFS:
        try:
            trend[tf] = await _brain_trend(session, coin, px, d1, tf)
            cs = closed_only(await get_candles(session, coin, tf, live=False))
            level[tf] = _brain_level(coin, cs, d1, px)
            if tf == "4h":  # a 4h setup, shown with either trend timeframe
                depth = _brain_depth(coin, cs, d1, px)
            readings = {"trend1h" if tf == "1h" else "trend": trend[tf][0],
                        **{k: v for k, (v, _) in rest.items() if k != "action"},
                        "action5m": act_saved[0], "action1h": act_saved[1]}
            odds[tf] = await _brain_odds(coin, px, _brain_target(cs), readings)
        except Exception as e:
            print("brain trend error", coin, tf, e)  # the other timeframe still works
    try:
        fit = _brain_fit(coin, d1)
    except Exception as e:  # an extra: it must never stop the number or the alerts
        print("brain fitted error", coin, type(e).__name__, e)
        fit = None
    return {"t": int(time.time()), "px": px, "trend": trend, "odds": odds, "level": level, "depth": depth, "fit": fit,
            "rest": rest, "action": act_saved}


def _bounce_of(r):
    return r[19] if len(r) > 19 else None


def _brain_label(score, setup):
    return ("Buy zone" if score >= 40 and setup else "Leans buy" if score >= 15
            else "Mixed" if score > -15 else "Leans sell" if score > -40 else "Sell pressure")


def _brain_view(coin, base, tf):
    """The reading with the trend of one timeframe; everything else is shared."""
    if tf not in base["trend"]:
        raise RuntimeError(f"no {tf} trend")
    got = {"trend": base["trend"][tf], **base["rest"]}
    parts = [{"k": k, "v": None if v is None else round(v, 2), "max": BRAIN_W[k],
              "pts": _brain_pts(k, v) or 0, "txt": txt}
             for k, (v, txt) in got.items()]
    score = sum(p["pts"] for p in parts)
    setup = (got["trend"][0] or 0) >= 0.6
    return {"coin": coin, "tf": tf, "t": base["t"], "px": base["px"], "score": score, "label": _brain_label(score, setup),
            "setup": setup, "parts": parts, "odds": base["odds"].get(tf),
            "level": base["level"].get(tf), "depth": base["depth"], "fit": base["fit"], "action": base["action"]}


async def brain_now(session, coin, max_age=5, tf=BRAIN_TFS[0]):
    """Shared by the page and the alerts, so both see the same number."""
    async with _brain_locks.setdefault(coin, asyncio.Lock()):
        ent = _brain_cache.get(coin)
        if not ent or time.time() - ent[0] > max_age:
            ent = _brain_cache[coin] = (time.time(), await compute_brain(session, coin))
        return _brain_view(coin, ent[1], tf)


def _brain_tf(v):
    return v if v in BRAIN_TFS else BRAIN_TFS[0]


async def api_brain(request):
    coin = request.query.get("coin", "")
    if not re.fullmatch(r"[\w:.-]{1,40}", coin):
        return web.json_response({"error": "unknown market"}, status=400)
    try:
        return web.json_response(await brain_now(request.app["session"], coin, tf=_brain_tf(request.query.get("tf"))))
    except Exception as e:
        print("brain error", coin, type(e).__name__, e)
        return web.json_response({"error": "Live data isn't answering right now."}, status=502)


# Telegram when the Brain number reaches a chosen value. Saved in settings.json
# as {id, coin, op: "up"/"down", value, armed, tf}; without tf it is 4h.
BRAIN_ALERT_EVERY = 30
BRAIN_REARM = 5          # points it must move back before it can fire again
BRAIN_ALERTS_MAX = 40
_brain_hits = {}         # alert id -> checks in a row at or past the value


def brain_alert_check(a, score):
    """True when the alert should fire. It needs two checks in a row, because
    waiting orders can jump for a moment, and then waits for the number to move
    back before it can fire again."""
    past = score - a["value"] if a["op"] == "up" else a["value"] - score
    if past < 0:
        _brain_hits.pop(a["id"], None)
        if past <= -BRAIN_REARM:
            a["armed"] = True
        return False
    if not a["armed"]:
        return False
    _brain_hits[a["id"]] = _brain_hits.get(a["id"], 0) + 1
    if _brain_hits[a["id"]] < 2:
        return False
    _brain_hits.pop(a["id"], None)
    a["armed"] = False
    return True


def format_brain_alert(a, r):
    rows = "\n".join(f"{'price action' if p['k'] == 'action' else p['k']} "
                     + ("no data" if p["v"] is None else f"{p['pts']:+d}" if p["max"] else "0 points")
                     + f" · {esc(p['txt'])}" for p in r["parts"])
    o = r.get("odds")
    if o and "p30" in o:
        rows += (f"\nchance to get back to {_px_text(o['target'])}: {_pct(o['p14'])} within 2 weeks, {_pct(o['p30'])} within 30 days, "
                 f"{_pct(o['p90'])} within 90 days")
    way = "rose to" if a["op"] == "up" else "fell to"
    return (f"🧠 <b>{esc(a['coin'].split(':')[-1])}</b> Brain ({r['tf']} trend) {way} <b>{r['score']:+d}</b> "
            f"({esc(r['label'])})\nyour number: {a['value']:+d} · price {_px_text(r['px'])}\n{rows}"
            + chart_link(a["coin"]))


async def brain_alert_loop(app):
    while True:
        await asyncio.sleep(BRAIN_ALERT_EVERY)
        for coin in {a["coin"] for a in SETTINGS.get("brain_alerts") or []}:
            try:
                views = {}
                for tf in {_brain_tf(a.get("tf")) for a in SETTINGS["brain_alerts"] if a["coin"] == coin}:
                    try:
                        views[tf] = await brain_now(app["session"], coin, max_age=20, tf=tf)
                    except Exception as e:  # keep checking the other timeframe
                        print("brain alert error", coin, tf, type(e).__name__, e)
                before = [a["armed"] for a in SETTINGS["brain_alerts"]]
                for a in SETTINGS["brain_alerts"]:
                    r = views.get(_brain_tf(a.get("tf"))) if a["coin"] == coin else None
                    if r and brain_alert_check(a, r["score"]) and not muted():
                        queue_message(format_brain_alert(a, r))
                        journal_add(coin, f"🧠 Brain {r['tf']} {'≥' if a['op'] == 'up' else '≤'} {a['value']:+d}", r["px"],
                                    [f"{p['k']} {p['pts']:+d}" for p in r["parts"] if p["v"] is not None and p["max"]])
                if before != [a["armed"] for a in SETTINGS["brain_alerts"]]:
                    save_settings()
            except Exception as e:
                print("brain alert error", coin, type(e).__name__, e)


async def api_brain_alerts(request):
    """GET -> all; POST {coin, op, value} -> add; DELETE ?id= -> remove."""
    rows = SETTINGS.setdefault("brain_alerts", [])
    if request.method == "DELETE":
        SETTINGS["brain_alerts"] = rows = [a for a in rows if a["id"] != request.query.get("id")]
        save_settings()
    elif request.method == "POST":
        b = await request.json()
        coin, v = str(b.get("coin") or ""), _f(b.get("value"))
        if not re.fullmatch(r"[\w:.-]{1,40}", coin) or b.get("op") not in ("up", "down") \
                or v is None or not -100 <= v <= 100:
            return web.json_response({"error": "Enter a number from -100 to 100."}, status=400)
        if len(rows) >= BRAIN_ALERTS_MAX:
            return web.json_response({"error": f"At most {BRAIN_ALERTS_MAX} Brain alerts."}, status=400)
        new = {"id": _new_id(), "coin": coin, "op": b["op"], "value": round(v), "armed": True,
               "tf": _brain_tf(b.get("tf"))}
        if not any((a["coin"], a["op"], a["value"], _brain_tf(a.get("tf"))) ==
                   (coin, new["op"], new["value"], new["tf"]) for a in rows):
            try:  # already there: wait for the next time it gets there
                score = (await brain_now(request.app["session"], coin, max_age=20, tf=new["tf"]))["score"]
                new["armed"] = not _brain_alert_past(new, score)
            except Exception:
                pass
            rows.append(new)
            save_settings()
    return web.json_response(rows)


# Telegram for the depth levels. settings.json keeps which ones are on,
# depth_alerts = {coin: ["setup", 1, 2, 3]}, and what the present setup has already
# done, depth_seen = {coin: {"t": setup time, "done": [...]}}: one message each.
DEPTH_ITEMS = ("setup", 1, 2, 3)
DEPTH_LATE = 4 * 3600  # a setup older than this is no news, for example after a restart


def _depth_new(coin, d, now=None):
    """What happened since the last look, and remember it."""
    seen = SETTINGS.setdefault("depth_seen", {})
    if not d:
        return []
    if seen.get(coin, {}).get("t") != d["t"]:
        seen[coin] = {"t": d["t"], "done": []}
    done = seen[coin]["done"]
    new = [k for k in DEPTH_ITEMS if k not in done and (k == "setup" or d["levels"][k - 1]["hit"])]
    done.extend(new)
    if "setup" in new and (now or time.time()) - d["t"] > DEPTH_LATE:
        new.remove("setup")
    return new


def format_depth_alert(coin, d, px, new):
    name, hits = esc(coin.split(":")[-1]), [k for k in new if k != "setup"]
    head = (f"🧠 <b>{name}</b> reached depth level <b>{max(hits)}</b>: {_px_text(d['levels'][max(hits) - 1]['price'])}"
            if hits else f"🧠 <b>{name}</b> new setup: 4h downtrend with Bounce above +1")
    rows = [f"level {k}: {_px_text(v['price'])} · {share}% of past drops stopped above it" + (" · reached" if v["hit"] else "")
            for k, v, share in zip((1, 2, 3), d["levels"], d["shares"][0])]
    return (f"{head}\nprice {_px_text(px)} · setup price {_px_text(d['price'])}\n" + "\n".join(rows)
            + "\nPast drops: 97 setups, 2019 to 2026, over 5 trading days. This does not call the bottom." + chart_link(coin))


async def depth_alert_loop(app):
    while True:
        await asyncio.sleep(BRAIN_ALERT_EVERY)
        for coin, on in list((SETTINGS.get("depth_alerts") or {}).items()):
            if not on:
                continue
            try:
                r = await brain_now(app["session"], coin, max_age=20)
                new = _depth_new(coin, r["depth"])
                if new:
                    save_settings()
                # looked up again: it may have been switched off while waiting
                new = [k for k in new if k in SETTINGS["depth_alerts"].get(coin, [])]
                if new and not muted():
                    queue_message(format_depth_alert(coin, r["depth"], r["px"], new))
                    journal_add(coin, "🧠 Depth: " + ", ".join("setup" if k == "setup" else f"level {k}" for k in new), r["px"], [])
            except Exception as e:
                print("depth alert error", coin, type(e).__name__, e)


async def api_depth_alerts(request):
    """GET -> {coin: [what is on]}; POST {coin, item, on} -> switch one."""
    rows = {c: list((SETTINGS.get("depth_alerts") or {}).get(c, [])) for c in BOUNCE_COINS}
    past = False
    if request.method == "POST":
        b = await request.json()
        coin, item = b.get("coin"), b.get("item")
        if coin not in BOUNCE_COINS or isinstance(item, bool) or item not in DEPTH_ITEMS or type(b.get("on")) is not bool:
            return web.json_response({"error": "Unknown alert."}, status=400)
        if b["on"]:  # what has already happened is not sent afterwards
            try:
                d = (await brain_now(request.app["session"], coin, max_age=20))["depth"]
            except Exception as e:
                print("depth alert error", coin, type(e).__name__, e)
                return web.json_response({"error": "Live data isn't answering. Try again in a moment."}, status=502)
            _depth_new(coin, d)
            past = bool(d) and item in SETTINGS["depth_seen"].get(coin, {}).get("done", [])
        now_on = SETTINGS.setdefault("depth_alerts", {})
        rows[coin] = now_on[coin] = [k for k in DEPTH_ITEMS if (b["on"] if k == item else k in now_on.get(coin, []))]
        save_settings()
    return web.json_response({"on": rows, "past": past})


def _brain_alert_past(a, score):
    return score >= a["value"] if a["op"] == "up" else score <= a["value"]


async def api_brain_points(request):
    """GET -> {points, default}; POST {points} -> use these from now on, for the
    page, the history and the Telegram alerts."""
    if request.method == "POST":
        p = _brain_points_fill((await request.json()).get("points"))
        if not _brain_points_ok(p):
            return web.json_response({"error": "The points must add up to 100."}, status=400)
        if p != BRAIN_W:
            BRAIN_W.update(p)
            SETTINGS["brain_points"] = dict(BRAIN_W)
            if BRAIN_W == BRAIN_W0:
                del SETTINGS["brain_points"]
            _brain_cache.clear()  # its texts name the old points
            # The number jumps because of the new points, not the market: an alert
            # that is past its value now waits for the next time, like a new one.
            for a in SETTINGS.get("brain_alerts") or []:
                _brain_hits.pop(a["id"], None)
                try:
                    r = await brain_now(request.app["session"], a["coin"], max_age=60, tf=_brain_tf(a.get("tf")))
                    a["armed"] = not _brain_alert_past(a, r["score"])
                except Exception as e:
                    print("brain points error", a["coin"], type(e).__name__, e)
            save_settings()
    return web.json_response({"points": BRAIN_W, "default": BRAIN_W0})


def _brain_rows(coin, tf):
    """Saved readings as (time, score, price, points per tool, chance, target,
    raw readings: one per tool, price action 5m and 1h apart, bounce last, price action counts) with the trend of `tf`. The 1h trend exists only since that choice did."""
    out = []
    for r in BRAIN.get(coin, []):
        if tf == "1h" and (len(r) < 9 or r[8] is None):
            continue
        five = [r[8] if tf == "1h" else r[2], *r[3:7]]
        pts = [_brain_pts(k, v) for k, v in zip(BRAIN_W, [*five, _action_of(r), _bounce_of(r)])]
        act = r[13:19] if len(r) > 18 else [None] * 6
        odds = (r[11:13] if tf == "1h" else r[9:11]) if len(r) > 12 else (None, None)
        out.append((r[0], sum(p or 0 for p in pts), r[7], pts, *odds, [*five, *act[:2], _bounce_of(r)], act[2:]))
    return out


def _move_after(times, rows, i, hours):
    """Price change in % from reading i to `hours` later; None when that is still
    to come or the app wasn't saving then."""
    j = bisect.bisect_left(times, times[i] + hours * 3600)
    if j == len(rows) or times[j] - times[i] - hours * 3600 > 1800:
        return None
    return (rows[j][2] / rows[i][2] - 1) * 100


def _brain_zone_marks(rows):
    """Times at which the Brain reached the Buy zone (its label, so +40 and a fresh
    downtrend). It must leave the zone clearly before it can count again, like the
    alerts. If it was already there at the first reading, nobody knows since when."""
    out, inside = [], None
    for r in rows:
        there = r[1] >= 40 and (r[6][0] or 0) >= 0.6
        if there and inside is False:
            out.append(r[0])
        if there:
            inside = True
        elif inside is None or r[1] < 40 - BRAIN_REARM or (r[6][0] or 0) < 0.6:
            inside = False
    return out


_brain_4h_memo = {}  # coin -> (first candle asked for, last finished candle, marks)


def _brain_4h_marks(coin, cs):
    """[(time, "down" | "setup", price)]: 4h downtrend starts and Bounce setups, the
    same rules as the trend reading and the depth levels. cs are finished 4h candles."""
    down, out, week, last = _down_flags(cs), [], [], None
    for i, c in enumerate(cs):
        end = c["t"] // 1000 + _TF_SEC["4h"]
        if i > 100 and down[i] and not down[i - 1]:
            out.append((end, "down", c["c"]))
        if coin not in BOUNCE_COINS or not _weekday_4h(c):
            continue
        week.append(c)
        if down[i] and (last is None or c["t"] - last >= DEPTH_DAYS * 86400_000) and (_bounce_score(week[-400:]) or 0) > 1:
            last = c["t"]
            out.append((end, "setup", c["c"]))
    return out


async def _brain_marks_4h(session, coin, since):
    """The marks above from `since` on, or None when the candles don't load."""
    sec = _TF_SEC["4h"]
    start, done = int(since // sec - 60 * 6) * sec, int(time.time() // sec - 1) * sec
    ent = _brain_4h_memo.get(coin)
    if not ent or ent[0] > start or ent[1] != done:
        try:
            data = await hl_info(session, {"type": "candleSnapshot", "req": {
                "coin": coin, "interval": "4h", "startTime": start * 1000, "endTime": int(time.time() * 1000)}})
            cs = [{"t": c["t"], "h": float(c["h"]), "l": float(c["l"]), "c": float(c["c"])}
                  for c in data or [] if c["t"] // 1000 <= done]
        except Exception as e:
            print("brain marks error", coin, type(e).__name__, e)
            return None
        if not cs:
            return None
        ent = _brain_4h_memo[coin] = (start, done, await asyncio.to_thread(_brain_4h_marks, coin, cs))
    return [m for m in ent[2] if m[0] >= since]


async def api_brain_history(request):
    """[[time, score], ...] of the saved readings, for the strip on the chart.
    With ?days=N that period in full, at most ~1,500 rows: [time, score, price,
    [points per tool or null], chance, target, % after 4 hours, % after 1 day,
    [ups 5m, downs 5m, ups 1h, downs 1h], bounce -1..1]; and marks: [time, kind,
    price, time of the first reading from then on or null] with kind down, setup or
    zone. marks_ok is false when the 4h candles behind down and setup didn't load."""
    rows = await asyncio.to_thread(_brain_rows, request.query.get("coin", ""), _brain_tf(request.query.get("tf")))
    if "days" not in request.query:
        return web.json_response([r[:2] for r in rows])
    since = time.time() - max(1, min(BRAIN_KEEP_DAYS, _f(request.query["days"]) or 1)) * 86400
    times = [r[0] for r in rows]
    use = range(bisect.bisect_left(times, since), len(rows))
    first = rows[use[0]][0] if use else since
    use = use[::-1][::max(1, math.ceil(len(use) / 1500))][::-1]  # keeps the newest
    m4 = await _brain_marks_4h(request.app["session"], request.query.get("coin", ""), first) if use else []
    marks = [(t, "zone", None) for t in _brain_zone_marks(rows) if t >= first] + (m4 or [])
    at, extra = [], set()
    for t, kind, px in sorted(marks, key=lambda m: m[:2]):
        i = bisect.bisect_left(times, t)
        ok = i < len(rows) and times[i] - t <= 1800
        if t <= times[-1]:
            at.append([t, kind, px if px is not None else rows[i][2], times[i] if ok else None])
            if ok:
                extra.add(i)  # every mark has its reading in the table
    use = sorted(extra.union(use))

    def pct(v):
        return None if v is None else round(v, 2)
    return web.json_response({"since": times[0] if rows else None, "marks": at, "marks_ok": m4 is not None, "rows": [
        [*rows[i][:6], pct(_move_after(times, rows, i, 4)), pct(_move_after(times, rows, i, 24)), rows[i][7], rows[i][6][7]] for i in use]})


BRAIN_LOG_DIR = STATE_DIR / "brain_log"   # one file per market and day: the reasons in words


def _brain_log_file(coin, t):
    day = dt.datetime.fromtimestamp(t, dt.timezone.utc).date().isoformat()
    return BRAIN_LOG_DIR / f"{coin.replace(':', '_')}-{day}.jsonl"


def _brain_log_write(coin, t, entry):
    """Append one reading. Finished days are compressed, and dropped after a year."""
    BRAIN_LOG_DIR.mkdir(parents=True, exist_ok=True)
    f = _brain_log_file(coin, t)
    fresh = not f.exists()
    with open(f, "a") as fh:
        fh.write(json.dumps({"t": t, **entry}, separators=(",", ":")) + "\n")
    if not fresh:
        return
    today, oldest = f.name[-16:-6], (dt.date.fromisoformat(f.name[-16:-6])
                                     - dt.timedelta(days=BRAIN_KEEP_DAYS)).isoformat()
    for old in BRAIN_LOG_DIR.glob("*.jsonl"):
        if old.name[-16:-6] < today:
            tmp = old.with_name(old.name + ".tmp")
            tmp.write_bytes(gzip.compress(old.read_bytes()))
            tmp.replace(old.with_name(old.name + ".gz"))
            old.unlink()
    for old in BRAIN_LOG_DIR.glob("*.jsonl.gz"):
        if old.name[-19:-9] < oldest:
            old.unlink()


def _brain_log_read(coin, t):
    f = _brain_log_file(coin, t)
    gz = f.with_name(f.name + ".gz")
    text = f.read_text() if f.exists() else gzip.decompress(gz.read_bytes()).decode() if gz.exists() else ""
    for line in text.splitlines():
        if line.startswith(f'{{"t":{t},'):
            try:
                return json.loads(line)
            except ValueError:
                return None  # cut off by a restart
    return None


async def api_brain_moment(request):
    """Everything about one saved reading (?coin&tf&t): points and reasons per
    tool, the chance and whether the target was reached, and the price after."""
    coin, tf = request.query.get("coin", ""), _brain_tf(request.query.get("tf"))
    rows = await asyncio.to_thread(_brain_rows, coin, tf) if re.fullmatch(r"[\w:.-]{1,40}", coin) else []
    times, t = [r[0] for r in rows], _f(request.query.get("t"))
    i = bisect.bisect_left(times, t) if t else len(rows)
    if i == len(rows) or times[i] != t:
        return web.json_response({"error": "That reading isn't saved."}, status=404)
    _, score, px, pts, p30, target = rows[i][:6]
    log = await asyncio.to_thread(_brain_log_read, coin, int(t)) or {}
    why = {**log.get("why", {}), "trend": (log.get("trend") or {}).get(tf)}
    week = [(r[2] / px - 1) * 100 for r in rows[i + 1:bisect.bisect_right(times, t + 7 * 86400)]]
    out = {"t": times[i], "score": score, "px": px, "label": _brain_label(score, (rows[i][6][0] or 0) >= 0.6),
           "parts": [{"k": k, "pts": p, "max": BRAIN_W[k], "txt": why.get(k)} for k, p in zip(BRAIN_W, pts)],
           "after": [[h, _move_after(times, rows, i, h), times[i] + h * 3600 > times[-1]] for h in (1, 4, 24, 72, 168)],
           "best": max(week) if week else None, "worst": min(week) if week else None}
    if p30 is not None:
        hit = next((r[0] for r in rows[i + 1:] if r[2] >= target and r[0] <= t + 30 * 86400), None)
        out["odds"] = {"p30": p30, "target": target, "hit_days": None if hit is None else (hit - t) / 86400,
                       "days": min(30, (times[-1] - t) / 86400)}
    return web.json_response(out)


BRAIN_SCORE_MIN = 20   # separate cases needed before a tool gets a verdict
BRAIN_SCORE_Z = 2.5    # strict, because a dozen verdicts are given at once


def _brain_scorecard(rows, hours):
    """How often price went the way each tool said, `hours` later, next to how
    often it goes that way anyway. One reading an hour; readings closer together
    than `hours` (and at most one a day) aren't separate cases."""
    times, seen, use = [r[0] for r in rows], set(), []
    for i, r in enumerate(rows):
        if r[0] // 3600 not in seen:
            seen.add(r[0] // 3600)
            m = _move_after(times, rows, i, hours)
            if m is not None:
                use.append((r, m))
    out = {"readings": len(use), "days": len({r[0] // 86400 for r, _ in use}), "need": BRAIN_SCORE_MIN, "tools": []}
    if not use:
        return out
    up = sum(m > 0 for _, m in use) / len(use)
    out |= {"up": up, "avg": statistics.fmean(m for _, m in use)}
    block = max(24, hours) * 3600
    tools = [k for k in BRAIN_W if k not in ("action", "bounce")] + ["action5m", "action1h", "bounce"]
    for n, k in enumerate(("brain", *tools)):
        # the Brain's own words start at 15 points; a tool's at a fifth of its scale
        limit = 15 if k == "brain" else 0.2
        sides = {}
        for side, sign in (("buy", 1), ("sell", -1)):
            got = [(r[0], m) for r, m in use
                   if (v := r[1] if k == "brain" else r[6][n - 1]) is not None and v * sign >= limit]
            if not got:
                continue
            cases = len({t // block for t, _ in got})
            right = sum(m * sign > 0 for _, m in got) / len(got)
            usual = up if sign > 0 else sum(m < 0 for _, m in use) / len(use)
            z = (right - usual) / math.sqrt(max(usual * (1 - usual), 0.01) / cases)
            sides[side] = {"cases": cases, "right": right, "usual": usual, "avg": statistics.fmean(m for _, m in got),
                           "verdict": "early" if cases < BRAIN_SCORE_MIN else
                                      "good" if z >= BRAIN_SCORE_Z else "bad" if z <= -BRAIN_SCORE_Z else "none"}
        out["tools"].append({"k": k, **sides})
    return out


async def api_brain_score(request):
    """?coin&tf&h=4|24|168: which tools were right, over all saved readings."""
    rows = await asyncio.to_thread(_brain_rows, request.query.get("coin", ""), _brain_tf(request.query.get("tf")))
    h = {"4": 4, "168": 168}.get(request.query.get("h"), 24)
    out = await asyncio.to_thread(_brain_scorecard, rows, h)
    times = [r[0] for r in rows]
    old = [r for r in rows if r[4] is not None and r[0] <= time.time() - 30 * 86400]
    if old:
        hits = 0
        for r in old[::12]:
            a, b = bisect.bisect_right(times, r[0]), bisect.bisect_right(times, r[0] + 30 * 86400)
            hits += any(q[2] >= r[5] for q in rows[a:b])
        n = len(old[::12])
        out["chance"] = {"said": statistics.fmean(r[4] for r in old[::12]), "was": hits / n,
                         "days": len({r[0] // 86400 for r in old})}
    return web.json_response(out)


def _brain_thin(rows, now):
    """Drop readings past the keep limit; one per 15 minutes once a week old."""
    keep, last = [], None
    for r in rows:
        slot = r[0] // 900
        if r[0] < now - BRAIN_KEEP_DAYS * 86400 or (r[0] < now - BRAIN_FINE_DAYS * 86400 and slot == last):
            continue
        keep.append(r)
        last = slot
    return keep


def _saved_odds(view):
    o = (view or {}).get("odds") or {}
    return [o["p30"], round(o["target"], 6)] if "p30" in o else [None, None]


async def brain_loop(app):
    """Save a reading every 5 minutes, page open or not: SPX, NDX and any
    market with a Brain alert."""
    learned_at, first = 0, True
    while True:
        if time.time() - learned_at > 6 * 3600:
            learned_at = time.time()
            try:
                _brain_learned.update(await asyncio.to_thread(_brain_learn, dict(BRAIN)))
            except Exception as e:
                print("brain learn error", type(e).__name__, e)
        await asyncio.sleep(60 if first else 0)
        first = False
        for coin in dict.fromkeys([*OPT_DAILY, *(a["coin"] for a in SETTINGS.get("brain_alerts") or [])]):
            try:
                # low priority, and outside brain_now: its lock would make the
                # page and the alerts wait too
                for tf in (*BRAIN_TFS, "1d"):
                    await get_candles(app["session"], coin, tf, live=False, background=True)
                r = await brain_now(app["session"], coin, max_age=20)
                try:
                    r1 = await brain_now(app["session"], coin, max_age=20, tf="1h")
                except Exception:
                    r1 = None
            except Exception as e:
                print("brain_loop error", coin, type(e).__name__, e)
                continue
            rows = list(BRAIN.get(coin, []))  # a copy: _brain_learn may be reading
            rows.append([r["t"], r["score"], *[p["v"] for p in r["parts"] if p["k"] not in ("action", "bounce")], round(r["px"], 6),
                         r1 and r1["parts"][0]["v"], *_saved_odds(r), *_saved_odds(r1), *r["action"],
                         next(p["v"] for p in r["parts"] if p["k"] == "bounce")])
            BRAIN[coin] = _brain_thin(rows, time.time())
            try:
                await asyncio.to_thread(_brain_log_write, coin, r["t"], {
                    "why": {p["k"]: p["txt"] for p in r["parts"][1:]},
                    "trend": {"4h": r["parts"][0]["txt"], "1h": r1 and r1["parts"][0]["txt"]}})
            except Exception as e:
                print("brain log error", coin, type(e).__name__, e)
        try:
            text = json.dumps(BRAIN, separators=(",", ":"))
            await asyncio.to_thread(write_text_safe, BRAIN_FILE, text)
        except Exception as e:
            print("brain_loop error", type(e).__name__, e)
        await asyncio.sleep(BRAIN_EVERY)


# ---------- app wiring ----------
async def api_old_messages(request):
    """Messages set aside because they couldn't be delivered in time.
    POST {"action": "send" | "delete"}: nothing happens to them until asked."""
    action = (await request.json()).get("action")
    old = read_state(OUTBOX_OLD_FILE, list, [])
    if action not in ("send", "delete"):
        return web.json_response({"error": "unknown action"}, status=400)
    if action == "send" and old:
        chunk = ""
        for m in old:
            text = esc(html.unescape(re.sub(r"</?b>", "", m)))[:1500]
            if chunk and len(chunk) + len(text) > 3000:
                queue_message("📦 <b>Old undelivered alerts</b>\n\n" + chunk)
                chunk = ""
            chunk += text + "\n\n"
        queue_message("📦 <b>Old undelivered alerts</b>\n\n" + chunk)
    write_text_safe(OUTBOX_OLD_FILE, "[]")
    return web.json_response({"done": len(old)})


async def api_health(request):
    """Is the alert engine alive? Shown at the top of the 🔔 panel."""
    now = time.time()
    age = lambda t: round(now - t) if t else None
    return web.json_response({
        "checked_s": age(_alert_state["checked"]), "waiting": _alert_state["waiting"],
        "telegram": bool(TG_TOKEN and TG_CHAT), "telegram_error": _tg["error"],
        "queued": len(PENDING), "old_unsent": len(read_state(OUTBOX_OLD_FILE, list, [])),
        "stream_s": age(_stream["last"] if _stream["since"] else None)})


async def on_startup(app):
    # A request that hangs would hold up every alert (aiohttp waits 5 minutes).
    app["session"] = ClientSession(connector=TCPConnector(ssl=_ssl_context()),
                                   timeout=ClientTimeout(total=12))
    app["alert_task"] = asyncio.create_task(alert_loop(app))
    app["opthist_task"] = asyncio.create_task(option_history_loop(app))
    app["whale_task"] = asyncio.create_task(whale_ws_loop(app))
    app["tick_task"] = asyncio.create_task(stream_tick_loop(app))
    app["outbox_task"] = asyncio.create_task(outbox_loop(app))
    app["brain_task"] = asyncio.create_task(brain_loop(app))
    app["brain_alert_task"] = asyncio.create_task(brain_alert_loop(app))
    app["depth_alert_task"] = asyncio.create_task(depth_alert_loop(app))


async def on_cleanup(app):
    app["alert_task"].cancel()
    app["opthist_task"].cancel()
    app["whale_task"].cancel()
    app["tick_task"].cancel()
    app["outbox_task"].cancel()
    app["brain_task"].cancel()
    app["brain_alert_task"].cancel()
    app["depth_alert_task"].cancel()
    save_stream_state()
    save_journal()
    await app["session"].close()


def make_app():
    app = web.Application(middlewares=[auth_mw])
    app.add_routes([
        web.get("/", index),
        web.get("/login", login_get),
        web.post("/login", login_post),
        web.get("/api/candles", api_candles),
        web.get("/api/markets", api_markets),
        web.get("/api/levels", api_get_levels),
        web.post("/api/levels", api_create_level),
        web.patch("/api/levels/{id}", api_update_level),
        web.delete("/api/levels/{id}", api_delete_level),
        web.post("/api/test", api_test),
        web.get("/api/mute", api_mute),
        web.post("/api/mute", api_mute),
        web.get("/api/watchlist", api_watchlist),
        web.put("/api/watchlist", api_watchlist),
        web.get("/api/indicators", api_indicators),
        web.put("/api/indicators", api_indicators),
        web.get("/api/optionlevels", api_option_levels),
        web.get("/api/optionhistory", api_option_history),
        web.get("/api/orderbookwalls", api_orderbook_walls),
        web.get("/api/filledorders", api_filled_orders),
        web.get("/api/whales", api_whales),
        web.get("/api/whalealert", api_whale_alert),
        web.post("/api/whalealert", api_whale_alert),
        web.get("/api/bookdominance", api_book_dominance),
        web.get("/api/journal", api_journal),
        web.get("/api/scorezone", api_score_zone),
        web.get("/api/scan", api_scan),
        web.get("/api/health", api_health),
        web.get("/api/brain", api_brain),
        web.get("/api/brainhistory", api_brain_history),
        web.get("/api/brainmoment", api_brain_moment),
        web.get("/api/brainscore", api_brain_score),
        web.get("/api/brainpoints", api_brain_points),
        web.post("/api/brainpoints", api_brain_points),
        web.get("/api/depthalerts", api_depth_alerts),
        web.post("/api/depthalerts", api_depth_alerts),
        web.get("/api/brainalerts", api_brain_alerts),
        web.post("/api/brainalerts", api_brain_alerts),
        web.delete("/api/brainalerts", api_brain_alerts),
        web.post("/api/oldmessages", api_old_messages),
    ])
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


def _lan_ip():
    import socket
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except Exception:
        return "<your-LAN-IP>"
    finally:
        s.close()


if __name__ == "__main__":
    print(f"chart-alerts:  http://127.0.0.1:{PORT}   (this Mac)")
    if HOST == "0.0.0.0":
        print(f"               http://{_lan_ip()}:{PORT}   (phone on same Wi-Fi)")
    web.run_app(make_app(), host=HOST, port=PORT)
