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
import asyncio, bisect, collections, functools, gzip, hashlib, hmac, html, json, math, os, re, shutil, ssl, statistics, tarfile, threading, time
import datetime as dt
from pathlib import Path
from urllib.parse import quote
from yarl import URL  # comes with aiohttp
from aiohttp import web, ClientError, ClientSession, TCPConnector, ClientTimeout, WSMsgType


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
# buys.json and trades.json belong to the removed My buys tab: nothing reads them
# any more, but what the owner typed in there is kept.
BACKUP_DIR = STATE_DIR / "backups"
BACKUP_FILES = ("levels.json", "settings.json", "indicators.json",
                "journal.json", "journal_old.jsonl", "option_history.json", "buys.json", "tickets.json", "sessions.json",
                "trades.json", "brain_life.json", "weekly.json", "fresh_walls.json")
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


# ---------- quiet records for later tests ----------
# Data that nobody can download again later. Nothing in the app reads it.
# STATE_DIR/record/<kind>-YYYY-MM.jsonl, one JSON object per line; finished
# months are compressed. Kinds:
#   markets  {t, m: {coin: [open positions, hourly funding, mark price, index price]}}
#   flow     {c: coin, t: start of 5 minutes, z: {price zone: [buy $, sell $, trades]}}
#   walls    {c, t, bid, ask, bids/asks: [[low, high, $], ...] biggest first}
#   whales   {c, t, side, u, px, sz, ntl, n, t2}: whale entries that left whales.json
#   candles  {c, d: UTC day, k: [[t, open, high, low, close, volume], ...]} of 5 minutes
# After a crash a line can be there twice (use the last) or be cut off (skip it).
# record/options/<symbol>-<day>.json.gz is the full option chain of one day,
# record/brain-before.json.gz the Brain readings from before this version. New
# readings are in brain_log, each with its numbers and the rules that made it.
RECORD_DIR = STATE_DIR / "record"
RECORD_FREE = 1_000_000_000  # stop recording below 1 GB free: alerts need the disk more
_record_wait = collections.deque(maxlen=5000)  # (kind, line) not on disk yet
_record_lock = threading.Lock()


def record(kind, obj):
    """Queue one line. Never raises, never touches the disk."""
    try:
        _record_wait.append((kind, json.dumps(obj, separators=(",", ":"))))
    except Exception as e:
        print("record error", kind, type(e).__name__, e)


def _record_room():
    return shutil.disk_usage(STATE_DIR).free >= RECORD_FREE


def record_flush():
    """Write what is queued. Run in a thread. Never raises; lines that couldn't
    be written stay queued for the next try."""
    with _record_lock:
        try:
            if not _record_wait or not _record_room():
                return
            RECORD_DIR.mkdir(parents=True, exist_ok=True)
            month = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m")
            groups = {}
            for _ in range(len(_record_wait)):
                kind, line = _record_wait.popleft()
                groups.setdefault(kind, []).append(line)
        except Exception as e:
            print("record error", type(e).__name__, e)
            return
        for kind, lines in groups.items():
            try:
                with open(RECORD_DIR / f"{kind}-{month}.jsonl", "ab+") as f:
                    if f.tell():
                        f.seek(-1, os.SEEK_END)
                        if f.read(1) != b"\n":  # cut off by a crash
                            f.write(b"\n")
                    f.write(("\n".join(lines) + "\n").encode())
            except Exception as e:
                print("record error", kind, type(e).__name__, e)
                _record_wait.extend((kind, x) for x in lines)
        try:
            for old in RECORD_DIR.glob("*.jsonl"):
                if old.stem[-7:] < month:
                    _record_gzip(old, old.with_name(old.name + ".gz"))
                    old.unlink()
        except Exception as e:
            print("record error", type(e).__name__, e)


def _record_gzip(src, dst):
    """Compress piece by piece, so a big month doesn't fill the memory."""
    tmp = dst.with_name(dst.name + ".tmp")
    with open(src, "rb") as a, gzip.open(tmp, "wb", 6) as b:
        shutil.copyfileobj(a, b, 1 << 16)
    os.replace(tmp, dst)


def record_file(name, make):
    """Save one compressed file if it isn't there yet. Run in a thread."""
    try:
        f = RECORD_DIR / name
        if f.exists() or not _record_room():
            return
        f.parent.mkdir(parents=True, exist_ok=True)
        tmp = f.with_name(f.name + ".tmp")
        tmp.write_bytes(gzip.compress(make().encode(), 6))
        os.replace(tmp, f)
    except Exception as e:
        print("record error", name, type(e).__name__, e)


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
OPTHIST_KEEP = 1300  # trading days per coin, about 5 years
OPTHIST_SHOW = 180   # the newest ones, shown on the page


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
    if len(h) > OPTHIST_KEEP:
        for d in sorted(h)[:-OPTHIST_KEEP]:
            h.pop(d, None)
    save_opthist()


# JOURNAL logs every fired alert with its entry price, then fills in where
# price actually went +1h/+4h/+1d later — so you can SEE which setups work
# on your coins instead of guessing. Feeds the 📒 view in the UI.
# journal.json holds the newest JOURNAL_KEEP alerts. Older ones move to journal_old.jsonl, one
# per line, and stay for good. The counts are made from all of them.
JOURNAL_FILE = STATE_DIR / "journal.json"
JOURNAL_OLD_FILE = STATE_DIR / "journal_old.jsonl"
JOURNAL_KEEP = 600
J_HORIZONS = {"1h": 3600, "4h": 14400, "1d": 86400}


def load_journal():
    return read_state(JOURNAL_FILE, list, [])


JOURNAL = load_journal()


def load_journal_old():
    """The alerts that left journal.json, oldest first. Until 29 December 2026 the app deleted
    them, so the first start takes back those that still lie in the daily backups."""
    def key(e):
        return e["id"], e["coin"], e["label"]
    have, out = {key(e) for e in JOURNAL}, []

    def take(e):
        if isinstance(e, dict) and key(e) not in have:
            have.add(key(e))
            out.append(e)
    try:
        if JOURNAL_OLD_FILE.exists():
            for line in JOURNAL_OLD_FILE.read_text().splitlines():
                try:
                    take(json.loads(line))
                except (ValueError, KeyError):
                    continue  # empty, or cut off by a crash
            return out
        for b in sorted(BACKUP_DIR.glob(f"*/{JOURNAL_FILE.name}"), reverse=True):  # the newest copy has the most results
            try:
                for e in json.loads(b.read_text()):
                    take(e)
            except (ValueError, KeyError, TypeError):
                continue
        out.sort(key=lambda e: e["ts"])
        if out:
            write_text_safe(JOURNAL_OLD_FILE, "\n".join(json.dumps(e, separators=(",", ":")) for e in out))
            print("journal: took back", len(out), "older alerts from the backups")
    except Exception as e:
        print("older journal not loaded", type(e).__name__, e)
    return out


JOURNAL_OLD = load_journal_old()


def journal_move():
    """Alerts past the newest JOURNAL_KEEP go to JOURNAL_OLD_FILE once their results are in. Each
    line starts with the line break, so one that a crash cut off doesn't spoil the next."""
    n = 0
    while n < len(JOURNAL) - JOURNAL_KEEP and len(JOURNAL[n].get("out") or {}) >= len(J_HORIZONS):
        n += 1
    if not n:
        return
    try:
        with open(JOURNAL_OLD_FILE, "a") as f:
            f.write("".join("\n" + json.dumps(e, separators=(",", ":")) for e in JOURNAL[:n]))
            f.flush()
            os.fsync(f.fileno())
    except OSError as e:
        print("older journal not saved", e)  # they stay in journal.json until it works
        return
    JOURNAL_OLD.extend(JOURNAL[:n])
    del JOURNAL[:n]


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
    journal_move()
    save_journal()


JOURNAL_WHY_OLD = ["1d trend up", "above EMA200", "above wkVWAP", "vol≥1.5× green", "RSI 40–65", "funding cool"]


async def snapshot_why(session, coin, cx, background=False):
    """What the market looked like when a level was hit, stored in the journal: ✔ fits the owner's
    way (buy low, when others sell), ✘ doesn't. Until 29 December 2026 ✔ stood for a rising
    market (JOURNAL_WHY_OLD), so those notes are shown without marks."""
    try:
        cm = {(coin, tf): await get_candles(session, coin, tf, live=False, background=background)
              for tf in ("4h", "1d")}
        if not all(cm.values()):
            return None  # no data is not "0 of 7"
        base, out = ctx_from({"coin": coin, "timeframe": "4h", "confirm": "close"}, cx, cm), []
        for tf in ("4h", "1d"):  # with the Brain's rule
            state = _down_start(closed_only(cm[coin, tf]))[0]
            if state:
                out.append(("✔ " if state == "down" else "✘ ") + tf + " downtrend")
        for c, lab in (({"type": "ema", "op": "<", "period": 200}, "below EMA200"),
                       ({"type": "vwap", "op": "<", "anchor": "week"}, "below wkVWAP"),
                       ({"type": "volspike", "mult": 1.5, "period": 20, "green": "red"}, "vol≥1.5× red"),
                       ({"type": "rsiband", "lo": 0, "hi": 40, "period": 14}, "RSI under 40"),
                       ({"type": "funding", "op": "<", "value": 0.0001}, "funding cool")):
            yes = eval_condition(c, base)
            if yes or "op" not in c or eval_condition(c | {"op": ">"}, base):  # neither below nor above: no data
                out.append(("✔ " if yes else "✘ ") + lab)
        return out
    except Exception:
        return None


def _journal_why(why):
    """The notes of an alert as the page shows them."""
    if [w[2:] for w in why or []] != JOURNAL_WHY_OLD:
        return why or []
    return [w[2:] if w[0] == "✔" else "not " + w[2:] for w in why]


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


_j_failed = {}  # (alert, horizon) -> last time its price could not be looked up


def journal_due():
    """(entry, horizon) pairs whose outcome is now measurable. Those whose price could not be
    looked up come last, so they don't hold up the others."""
    now = time.time()
    return sorted(((e, h) for e in JOURNAL for h, s in J_HORIZONS.items()
                   if h not in (e.get("out") or {}) and now >= e["ts"] + s),
                  key=lambda d: _j_failed.get((d[0]["id"], d[1]), 0))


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
# Both files belong together. With an older page the Brain stays empty, so the page says why.
PAGE_MARK = 'id="brFacts"'
PAGE_OLD = """<div style="position:fixed;left:12px;right:12px;bottom:70px;z-index:99;padding:12px 14px;border:1px solid #ffb300;border-radius:10px;\
background:#121824;color:#e8edf7;font:14px/1.45 system-ui"><b>Half of the update is missing.</b> The server is new, but this page is still the old one. \
Upload index.html too and press Redeploy.</div>"""


async def index(request):
    # learn the app's own address for chart links in Telegram; only from a
    # signed-in visit, so a stranger can't change it
    host = request.headers.get("X-Forwarded-Host") or request.host
    if APP_PASSWORD and not re.match(r"(localhost|127\.|192\.168\.|10\.)", host):
        url = f"{request.headers.get('X-Forwarded-Proto', request.scheme).split(',')[0]}://{host}"
        if re.fullmatch(r"https?://[\w.:-]+", url) and SETTINGS.get("public_url") != url:
            SETTINGS["public_url"] = url
            save_settings()
    page = BASE / "index.html"
    text = await asyncio.to_thread(page.read_text, encoding="utf-8")
    if PAGE_MARK not in text:
        return web.Response(text=text.replace("</body>", PAGE_OLD + "</body>"), content_type="text/html")
    return web.FileResponse(page)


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


def _new_york(now):
    y = now.year  # US summer time: second Sunday of March to first of November
    mar, nov = dt.date(y, 3, 8), dt.date(y, 11, 1)
    summer = (mar + dt.timedelta(days=6 - mar.weekday()) <= now.date()
              < nov + dt.timedelta(days=6 - nov.weekday()))
    return now - dt.timedelta(hours=4 if summer else 5)


AM_SETTLED = ("SPX", "NDX")  # their big monthly options end at the New York open, not at the close


def _opened_day(now):
    """Today's date in New York once the stock market has opened there, else None."""
    ny = _new_york(now)
    return ny.date() if ny.hour * 60 + ny.minute >= 9 * 60 + 30 else None


def _is_monthly(day, listed):
    """The third Friday, or the Thursday before when that Friday is a holiday."""
    fri = day + dt.timedelta(days=4 - day.weekday())
    return 15 <= fri.day <= 21 and (day == fri or (day.weekday() == 3 and fri not in listed))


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
    today, opened = _utc_now().date(), _opened_day(_utc_now())
    memo = _levels_memo.get(chain["sym"], {})
    tag = (chain["date"], today, opened)
    gkey, key = tag + ("gamma",), tag + (mode,)
    if key not in memo:
        memo = {k: v for k, v in memo.items() if k[:3] == tag}
        if gkey not in memo:
            memo[gkey] = await asyncio.to_thread(_gamma_levels, chain, today)
        memo[key] = await asyncio.to_thread(_wall_levels, chain, mode, today, opened)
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


def _wall_levels(chain, mode, today, opened=None):
    """Max pain + call/put walls for one expiry.
    mode: "near" = nearest expiry (for SPX/NDX that's the DAILY; for most
    stocks the Friday weekly) · "week" = next Friday · "month" = 3rd-Friday
    opex (biggest OI, most structural). opened = _opened_day: on the morning of the
    monthly expiry most contracts of SPX and NDX have just ended, so that date is over."""
    sym = chain["sym"]
    byexp = {}  # exp_date -> {"C": {strike: oi}, "P": {strike: oi}}
    for exp, cp, strike, oi, _iv in chain["rows"]:
        d = byexp.setdefault(exp, {"C": {}, "P": {}})
        d[cp][strike] = d[cp].get(strike, 0) + oi
    byexp = {dt.date.fromisoformat(k): v for k, v in byexp.items()}

    future = sorted(e for e in byexp if e >= today and not (
        e == opened and sym in AM_SETTLED and _is_monthly(e, byexp)))
    if not future:
        return {"error": f"No upcoming expiry for {sym}."}
    if mode == "month":
        # standard monthly opex = 3rd Friday; else whatever is closest to ~30d
        m3 = [e for e in future if _is_monthly(e, byexp)]
        exp = m3[0] if m3 else min(future, key=lambda e: abs((e - today).days - 30))
    elif mode == "week":
        # next Friday (the classic weekly) — falls back to nearest expiry
        fr = [e for e in future if e.weekday() == 4 or (e.weekday() == 3 and e + dt.timedelta(days=1) not in byexp)]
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
    return web.json_response([dict(date=d, **v) for d, v in sorted(h.items())[-OPTHIST_SHOW:]])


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
    """Drop totals older than a day; those of SPX and NDX go to the records."""
    cut = time.time() - FLOW_KEEP - FLOW_BUCKET
    for coin, bs in FLOW.items():
        for b in sorted(b for b in bs if b < cut):
            z = bs.pop(b)
            if coin in OPT_DAILY:
                record("flow", {"c": coin, "t": b, "z": z})


def save_stream_state():
    """Everything at once, on shutdown."""
    _trim_flow()
    record_flush()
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
        await asyncio.to_thread(record_flush)  # first, so a crash can't lose the dropped totals
        await asyncio.to_thread(write_text_safe, FLOW_FILE, text)


def _round_sig(px, n_sig):
    if not px or px <= 0:
        return px
    return round(px, int(n_sig) - 1 - math.floor(math.log10(abs(px))))


def _trim_whales(coin, lst):
    """Keep the list short enough for the page. What leaves it goes to the records:
    everything of SPX and NDX, elsewhere the big ones."""
    cutoff = (time.time() - WHALE_KEEP_DAYS * 86400) * 1000
    new = [w for w in lst if w["t"] >= cutoff]
    old, recent = new[:-WHALE_KEEP_RECENT], new[-WHALE_KEEP_RECENT:]
    keep = [w for w in old if w["ntl"] >= WHALE_BIG_USD][-WHALE_KEEP_BIG:] + recent
    if len(keep) < len(lst):
        kept = {id(w) for w in keep}
        for w in lst:
            if id(w) not in kept and (coin in OPT_DAILY or w["ntl"] >= WHALE_BIG_USD):
                record("whales", {"c": coin, **w})
    return keep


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
            WHALES[coin] = _trim_whales(coin, WHALES[coin])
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
    can see which setups actually make money on your coins. A day counts once, with the average
    of its alerts: twenty alerts on one good day are one case, not twenty."""
    groups, every = {}, sorted([*JOURNAL_OLD, *JOURNAL], key=lambda e: e["ts"])
    for e in every:
        groups.setdefault((e["coin"], e["label"]), []).append(e)
    stats = []
    for (coin_, label), es in groups.items():
        row = {"coin": coin_, "label": label, "n": len(es), "days": len({e["ts"] // 86400 for e in es})}
        for h in ("1h", "4h", "1d"):
            days = {}
            for e in es:
                if (e.get("out") or {}).get(h) is not None:
                    days.setdefault(e["ts"] // 86400, []).append(e["out"][h])
            vals = sorted(statistics.fmean(d) for d in days.values())
            if vals:
                row[h] = {"n": len(vals),
                          "win": round(100.0 * sum(1 for v in vals if v > 0) / len(vals)),
                          "med": round(vals[len(vals) // 2], 2)}
        stats.append(row)
    stats.sort(key=lambda r: (-r["days"], -r["n"]))
    # what the market does on its own: share of ALL its recent 4h candles that
    # rose. A setup that is green less often than this adds nothing.
    for coin_ in {r["coin"] for r in stats[:8]}:
        cs = closed_only(await get_candles(request.app["session"], coin_, "4h",
                                           live=False, background=True))
        if len(cs) >= 60:
            usual = sum(1 for c in cs if c["c"] > c["o"]) / len(cs)
            for r in stats:
                if r["coin"] == coin_:
                    r["usual4h"] = round(100.0 * usual)
                    if "4h" in r:
                        r["4h"]["verdict"] = _verdict(r["4h"]["n"], r["4h"]["win"] / 100, usual)
    return web.json_response({"entries": [e | {"why": _journal_why(e.get("why"))} for e in every[-100:][::-1]], "stats": stats,
                              "total": len(every), "since": every[0]["ts"] if every else None})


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
        print("get_candles error", coin, interval, type(e).__name__, e)
        _candles_retry[key] = now + 10
        if isinstance(e, (asyncio.TimeoutError, ClientError)):  # no answer at all: spare the others the wait
            for k in _candles_cache:
                _candles_retry[k] = max(_candles_retry.get(k, 0), time.time() + 10)
        return ent[1] if ent else []
    _candles_cache[key] = (now, candles)
    return candles


CANDLES_LATE = 600  # seconds after a close in which a new candle may still be missing


def candles_old_since(coin, interval):
    """When the newest finished candle closed, if a newer one should be there by now
    but Hyperliquid doesn't send it; None when the candles are up to date."""
    ent, now, tf = _candles_cache.get((coin, interval)), time.time(), _TF_SEC[interval]
    if not ent:
        return None
    done = closed_only(ent[1])
    if tf <= CANDLES_LATE:  # 1m and 5m: the newest one may be this much older than it should be
        end = done[-1]["t"] // 1000 + tf if done else None
        return end if end and now - end > tf + CANDLES_LATE else None
    if now % tf < CANDLES_LATE or ent[0] >= now - now % tf - 3:
        return None
    return done[-1]["t"] // 1000 + tf if done else None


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
            if cond.get("green") == "red" and last["c"] >= last["o"]:
                return False  # a red one, for the journal's notes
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
                            _j_failed[e["id"], h] = time.time()
                            if time.time() - at < 14 * 86400:
                                continue
                            px = None  # a market that is gone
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
# Weights are a judgement in the owner's order of importance, not a fitted model.
# The ones below were chosen by the owner on 27 December 2026, after every tool with
# past data was tested on SPX and NDX from 2005 on (BRAIN_PAST in index.html has the
# results): options showed no lead, Bounce a small one, sessions none before 2018.
# Later that day Bounce showed no effect on six other stock indexes (2005 to 2020), so
# the owner moved its 20 points to options. It is still shown, saved and judged.
BRAIN_W0 = {"trend": 40, "options": 45, "walls": 5, "fills": 5, "whales": 5,
            "action": 0,  # price action is on trial: shown, saved and judged, no points yet
            "bounce": 0, "sessions": 0}
# The owner buys when others sell (29 December 2026): in these tools more selling gives plus and
# more buying gives minus. To turn one back, take its name out here and correct its line under
# "How the Brain counts" in index.html. Saved readings (brain.json, brain_life.json, brain_log)
# always keep plus = buying and are turned when they are read, so the history and the learning
# follow this line for all the years.
BRAIN_TURNED = ("walls", "fills", "whales")


def _turned(k, v):
    """The reading of tool k, from saved to shown or back. 0.0 - v, because -v could be -0.0."""
    return 0.0 - v if v is not None and k in BRAIN_TURNED else v


def _brain_points_ok(p):
    """Whole points per tool that add up to 100, so +100 stays the most possible."""
    return (isinstance(p, dict) and set(p) == set(BRAIN_W0)
            and all(type(v) is int and 0 <= v <= 100 for v in p.values()) and sum(p.values()) == 100)


def _brain_points_fill(p):
    """Points saved before a tool existed: the new tool gets 0, the rest stay."""
    return {**dict.fromkeys(BRAIN_W0, 0), **p} if isinstance(p, dict) else p


# The points in use: the owner's own from the Brain's Points tab, else the ones above.
# The new points above replace saved ones once; the page offers the earlier ones back.
if SETTINGS.get("brain_points_set") != 4:
    _before = _brain_points_fill(SETTINGS.pop("brain_points", None)) or {
        "trend": 40, "walls": 5, "fills": 5, "whales": 5, "action": 0,
        # the starting points of the version that ran before
        **({"options": 25, "bounce": 20, "sessions": 0} if SETTINGS.get("brain_points_set") == 3
           else {"options": 40, "bounce": 0, "sessions": 5})}
    if _brain_points_ok(_before) and _before != BRAIN_W0:
        SETTINGS["brain_points_before"] = _before
    SETTINGS["brain_points_set"] = 4
    try:
        save_settings()
    except OSError as e:  # the app must start all the same
        print("settings not saved", e)
_own_points = _brain_points_fill(SETTINGS.get("brain_points"))
BRAIN_W = {k: (_own_points if _brain_points_ok(_own_points) else BRAIN_W0)[k] for k in BRAIN_W0}


def _brain_rules():
    """One word for the rules in use. It changes by itself when the Brain's code
    does, so readings made by different rules can be told apart."""
    try:
        code = Path(__file__).read_text(encoding="utf-8")
        a = code.index("\n# ---------- 🧠 Brain:")
        return hashlib.sha256(code[a:code.index("\n# ---------- ", a + 1)].encode()).hexdigest()[:8]
    except Exception:
        return "unknown"


BRAIN_FULL = ("4h", "1h")  # always worked out, with their own places in a saved row
# The trend follows the chart's timeframe. These are worked out when somebody asks for them, and every
# 5 minutes for the history. The goal, the chances, the tickets and the learning stay on 4h.
BRAIN_MORE = ("1m", "5m", "1d", "1w")
BRAIN_TFS = BRAIN_FULL + BRAIN_MORE  # timeframes the trend part can use; the first is the default


def _tf_word(tf):
    return {"1d": "daily", "1w": "weekly"}.get(tf, tf)


# Raised when readings change their meaning. Version 2: a downtrend counts fully as
# long as it lasts, NDX without QQQ, price action from 5m only, the target of an open
# trade stays locked. Version 3: a downtrend counts fully from its first candle, every
# downtrend has its own old high, US holidays don't count in Bounce. Version 4: a break
# under a day doesn't end a downtrend, one whale has one vote, the target is the next open
# old high. The Brain's number is judged from the present version on, each tool from its own.
BRAIN_VERSION = 4
# Raised when an update moves the number, not the market: alerts then wait for the next time.
BRAIN_ALERT_RULES = 6
# The version of each tool's reading. Raise one when that reading changes its meaning: then
# "What works" and the learning start again for this tool only. Until 28 December 2026 every
# update of the Brain wiped both for all tools.
TOOL_V = {"trend": 3, "options": 2, "walls": 2, "fills": 1, "whales": 2, "action": 2, "bounce": 3, "sessions": 1}


def _tool_times():
    """{tool: time from which its saved readings count}. settings.json keeps {tool: [version, time]}."""
    have, now = SETTINGS.setdefault("brain_tools", {}), int(time.time())
    same = SETTINGS.get("brain_rules_at", now) if SETTINGS.get("brain_rules") in (3, BRAIN_VERSION) else now
    for k, v in TOOL_V.items():
        if k not in have:  # the first time: these three never changed, and only the whales do now
            have[k] = [v, {"walls": 0, "fills": 0, "sessions": 0, "whales": now}.get(k, same)]
        elif have[k][0] != v:
            have[k] = [v, now]
    return {k: have[k][1] for k in TOOL_V}


BRAIN_FILE = STATE_DIR / "brain.json"
BRAIN_RULES = _brain_rules()  # saved with every reading
BRAIN_KEEP_DAYS = 365     # the history on the page; older ones stay, one an hour, for "What works"
BRAIN_EVERY = 300
BRAIN_FINE_DAYS = 7       # older readings are thinned to one per 15 minutes
BRAIN = read_state(BRAIN_FILE, dict, {})  # coin -> [[t, score, trend, options, walls, fills, whales, px, 1h trend,
#            4h chance, 4h target, 1h chance, 1h target, action 5m, action 1h,
#            ups 5m, downs 5m, ups 1h, downs 1h, bounce, max pain part of options, sessions, fresh walls,
#            [trend 1m, 5m, 1d, 1w], [candles under the average on each of BRAIN_TFS]]]; score and
#            trend are 4h, a trend is 1 in a downtrend, else 0, the three 1h action values are empty from version 2 on. The score is
#            the number shown then, walls, fills and whales are plus = buying (BRAIN_TURNED); the history recounts it with the points in use (_brain_rows)
TOOL_SINCE = _tool_times()
_brain_walls = {}   # coin -> (time, smoothed imbalance)
_brain_cache = {}   # coin -> (time, result)
_brain_locks = {}


def _clip(v):
    return max(-1.0, min(1.0, v))


# A break of fewer 4h candles than this (under a day) doesn't end a downtrend. Without it one
# candle over the limit made two downtrends of one, with two tickets: 7 of 399 past starts.
JOIN_BREAK = 6


def _down_start(candles, ema_len=50, lookback=50, thresh=0.70):
    """(state now, index of the candle where the present state began). A downtrend goes
    on through breaks shorter than JOIN_BREAK candles."""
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
    now, i, first = state(n - 1), n - 1, ema_len + lookback
    while i > first:
        if state(i - 1) == now:
            i -= 1
            continue
        i2 = next((j for j in range(i - 2, max(first, i - JOIN_BREAK) - 1, -1) if state(j) == "down"), None) if now == "down" else None
        if i2 is None:
            break
        i = i2
    return now, i


_us_holidays_memo = {}  # year -> its days


def _us_holidays(y):
    """Days on which the New York stock market stays closed, by its fixed rules."""
    if y not in _us_holidays_memo:
        def nth(m, wd, n):  # the n-th weekday of a month, or the last one
            d = dt.date(y, m, 1)
            d += dt.timedelta(days=(wd - d.weekday()) % 7 + 7 * (n - 1 if n else 4))
            return d if d.month == m else d - dt.timedelta(days=7)

        def near(m, d):  # on a weekend it moves to the Friday or Monday beside it
            d = dt.date(y, m, d)
            return d + dt.timedelta(days={5: -1, 6: 1}.get(d.weekday(), 0))
        a, b, c = y % 19, y // 100, y % 100  # Easter Sunday
        h = (19 * a + b - b // 4 - (b - (b + 8) // 25 + 1) // 3 + 15) % 30
        k = (32 + 2 * (b % 4) + 2 * (c // 4) - h - c % 4) % 7
        m = (a + 11 * h + 22 * k) // 451
        easter = dt.date(y, (h + k - 7 * m + 114) // 31, (h + k - 7 * m + 114) % 31 + 1)
        days = {nth(1, 0, 3), nth(2, 0, 3), easter - dt.timedelta(days=2), nth(5, 0, 0),
                near(7, 4), nth(9, 0, 1), nth(11, 3, 4), near(12, 25)}
        new_year = dt.date(y, 1, 1)
        if new_year.weekday() != 5:  # a Saturday New Year is not moved to the old year
            days.add(near(1, 1))
        if y >= 2022:
            days.add(near(6, 19))
        _us_holidays_memo[y] = frozenset(days)
    return _us_holidays_memo[y]


def _weekend_break(t):
    """The weekend break of the index futures: Friday 20:00 to Sunday 20:00 UTC."""
    now = dt.datetime.fromtimestamp(t, dt.timezone.utc)
    return now.weekday() == 5 or (now.weekday() == 6 and now.hour < 20) or (now.weekday() == 4 and now.hour >= 20)


def _holiday_break(t):
    """US holidays, New York time: from 18:00 the evening before to 18:00 on the day.
    On 24 December, 3 July and the day after Thanksgiving it closes at 13:15."""
    ny = _new_york(dt.datetime.fromtimestamp(t, dt.timezone.utc))
    d, day = ny.date(), dt.timedelta(days=1)
    if d in _us_holidays(d.year):
        return ny.hour < 18
    if (d.month, d.day) in ((12, 24), (7, 3)) or (d.month == 11 and d.weekday() == 4 and d - day in _us_holidays(d.year)):
        return ny.hour * 60 + ny.minute >= 13 * 60 + 15
    return ny.hour >= 18 and d + day in _us_holidays((d + day).year)


def _quiet_time(t):
    """True while SPX and NDX barely move because their futures market is closed."""
    return _weekend_break(t) or _holiday_break(t)


def _open_day(c):
    """False for daily candles of weekends and US holidays."""
    d = dt.datetime.fromtimestamp(c["t"] / 1000, dt.timezone.utc).date()
    return d.weekday() < 5 and d not in _us_holidays(d.year)


def _day_range(coin, d1):
    """Average range of the last 14 finished days, in price; None if too few. Stocks
    and indexes barely move at the weekend and on US holidays, so those don't count."""
    if coin.startswith("xyz:"):
        d1 = [c for c in d1 if _open_day(c)]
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


def _down_limit(lookback=50, thresh=0.70):
    """How many of the last 50 candles make a downtrend: 36."""
    return math.floor(lookback * thresh + 1e-9) + 1


def _down_count(cs, ema_len=50, lookback=50, thresh=0.70):
    """(how many of the last candles closed under the average, how many make a
    downtrend, how many it was 6 candles ago) or None: the countdown to the next
    signal of _down_start."""
    if len(cs) < ema_len + lookback + 7:
        return None
    closes = [c["c"] for c in cs]
    below = [e is not None and c < e for c, e in zip(closes, _ema_series(closes, ema_len))]
    return sum(below[-lookback:]), _down_limit(), sum(below[-lookback - 6:-6])


# The trend's points grow with the count: every candle under the average brings a downtrend one
# step closer, and at its start (36 of 50) they are full. The owner asked for that on 29 December
# 2026. It is no buy before the start: on SPX and NDX, 2005 to 2026, a downtrend followed within
# 10 days in about half of the 794 times the count rose to 30, price was then usually lower at the
# start, and the days after such early moments were no better than usual. So Buy zone, tickets,
# What works and the learning still go by the downtrend itself (1 or 0).
def _trend_part(n):
    """The part of the trend's points that `n` candles under the average give, 0..1. 1 = a downtrend."""
    return None if n is None else min(1.0, n / _down_limit())


def _under_count(cs, ema_len=50, lookback=50):
    """How many of the last candles closed under the average, None with too few candles."""
    if len(cs) < ema_len + lookback + 1:
        return None
    return len(_down_candles(cs, ema_len, lookback))


def _down_candles(cs, ema_len=50, lookback=50):
    """The candles behind the count, for "Show on the chart": the start of each of the last ones
    that closed under the average."""
    ema = _ema_series([c["c"] for c in cs], ema_len)
    return [c["t"] // 1000 for c, e in list(zip(cs, ema))[-lookback:] if e is not None and c["c"] < e]


async def _brain_trend(session, coin, px, tf):
    cs = closed_only(await get_candles(session, coin, tf, live=False))
    if not cs:  # unknown, not "no trend": the missing points could fire an alert
        raise RuntimeError(f"no {tf} candles")
    state, i = _down_start(cs)
    if state is None:
        return None, f"not enough {_tf_word(tf)} candles yet"
    if state != "down":
        now = f"{_tf_word(tf)} uptrend" if state == "up" else f"no {_tf_word(tf)} trend"
        return 0.0, f"{now}: {_under_count(cs)} of the {_down_limit()} candles that make a downtrend. Each one adds a little, all points come when it starts"
    start = cs[i]["c"]
    days = (time.time() - (cs[i]["t"] / 1000 + _TF_SEC[tf])) / 86400
    move = (px - start) / start * 100
    ago = f"{days * 1440:.0f} min" if days < 1 / 12 else f"{days * 24:.0f}h" if days < 2 else f"{days:.0f} days"
    # Full at its start: on 392 downtrends of 2005 to 2026, waiting for a price
    # one average day's range lower earned less than buying at the start.
    return 1.0, f"{_tf_word(tf)} downtrend started {ago} ago at {_px_text(start)}, price {move:+.1f}% since"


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
    """(reading, text, saved values): how the 5m trend behaved in the past 4 hours.
    More downtrend counts as good for buying, as in the owner's method."""
    n = ACTION_HOURS * 3600 // _TF_SEC["5m"]
    r = _trend_recent(closed_only(await get_candles(session, coin, "5m", live=False)), n)
    if r is None:
        return None, "not enough 5m candles yet", [None] * 6
    v = round((r[3] - r[2]) / n, 2)

    def hm(k):
        m = k * _TF_SEC["5m"] // 60
        return f"{m // 60}h{m % 60:02d}" if m % 60 else f"{m // 60}h"
    return (v, f"past 4h on 5m: turned up {r[0]}x, down {r[1]}x, {hm(r[2])} in uptrend, {hm(r[3])} in downtrend",
            [v, None, r[0], r[1], None, None])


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
    """About -3..+3 (1 = high) from finished 4h candles without weekends and holidays, or None."""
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
    """False for candles that start in the weekend break of the index futures or lie
    mostly in a US holiday."""
    return not (_weekend_break(c["t"] / 1000) or _holiday_break(c["t"] / 1000 + 7200))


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
    say = ("sharp drop: in the past the next days were slightly better than normal on average" if s >= 1
           else "some drop, no clear effect on the next 24 hours" if s >= 0.4
           else "stretched up or drifting: no bounce to expect" if s <= -1 else "nothing special")
    return _clip(s / 2), (f"{say} · last 4h close {(cs[-1]['c'] / top - 1) * 100:+.1f}% from the high of the "
                          f"last 10 candles · strength {s:+.1f}, high from +1")


# ---- Sessions: who is selling in a 4h downtrend? ----
# New York's move against the moves of Asia and London, over the last three finished
# sessions, each in its own usual size. Of six session readings tried on SPX and NDX
# (2018 to December 2026, 2,754 session ends in 4h downtrends) only this one pointed the
# same way in every period: after New York sold while the others held up, the next 5 days
# were better than after the opposite. It missed the bar set before (t 2.5, needed 2.6),
# and on SPY and QQQ 1999-2017 it did nothing. Outside downtrends it says nothing.
SESSION_USUAL = 60        # earlier sessions of the same kind that make its usual size
SESSION_USUAL_MIN = 20
SESSION_FULL = 3          # difference in usual sizes that gives all the points
SESSION_OLD = 4 * 86400   # over a weekend the last ones are 2-3 days old, never more


def _session_lead(rows, now):
    """(reading -1..1, {session: % move}) from saved session rows, or None."""
    rows = [r for r in rows if _session_end(r) <= now]
    if len(rows) < 3 or now - _session_end(rows[-1]) > SESSION_OLD or len({r[1] for r in rows[-3:]}) < 3 \
            or rows[-1][0] - rows[-3][0] > SESSION_OLD:
        return None
    moves, sizes = {}, {}
    for r in rows[-3:]:
        usual = [abs(q[5] / q[2] - 1) for q in rows if q[1] == r[1] and q[0] < r[0]][-SESSION_USUAL:]
        if len(usual) < SESSION_USUAL_MIN or not sum(usual):
            return None
        moves[r[1]] = r[5] / r[2] - 1
        sizes[r[1]] = moves[r[1]] / statistics.fmean(usual)
    return (_clip((sizes["asia"] + sizes["london"] - sizes["ny"]) / SESSION_FULL),
            {k: round(v * 100, 1) + 0.0 for k, v in moves.items()})


async def _brain_sessions(session, coin):
    if coin not in BOUNCE_COINS:
        return None, "works for SPX and NDX only"
    got = _session_lead(SESSIONS_SAVED.get(coin, []), time.time())
    if got is None:
        return None, "not enough sessions saved yet"
    state, _ = _down_start(closed_only(await get_candles(session, coin, "4h", live=False)))
    if state is None:
        return None, "not enough 4h candles yet"
    v, m = got
    txt = f"last three sessions: Asia {m['asia']:+.1f}%, London {m['london']:+.1f}%, New York {m['ny']:+.1f}%"
    if state != "down":
        return 0.0, txt + ". No 4h downtrend, so they don't count now"
    return v, txt + (". New York was weaker than Asia and London, good for buying" if v >= 0.2
                     else ". New York was stronger than Asia and London, not good for buying" if v <= -0.2
                     else ". No clear difference between them")


# The owner's order: daily walls matter most, then weekly, then monthly.
BRAIN_EXPIRIES = (("near", "daily", 3), ("week", "weekly", 2), ("month", "monthly", 1))
_brain_wall_memo = {}   # symbol -> ((data date, day, _opened_day, when it came), {mode: walls})


def _option_day(now):
    """The day whose expiry still trades: after the New York close it's the next."""
    ny = _new_york(now)
    return ny.date() + dt.timedelta(days=ny.hour * 60 + ny.minute >= 16 * 60 + 15)


async def _brain_walls_of(chain, day, opened, memo=""):
    tag, (old, got) = (chain["date"], day, opened, chain.get("got")), _brain_wall_memo.get(chain["sym"] + memo, (None, None))
    if old != tag:
        def work():
            return {m: _wall_levels(chain, m, day, opened) for m, _, _ in BRAIN_EXPIRIES}
        got = await asyncio.to_thread(work)
        _brain_wall_memo[chain["sym"] + memo] = (tag, got)
    return got


def _wall_score(px, w, rng):
    """One expiry: (walls -0.8..+0.8, max pain -0.2..+0.2). Near the put wall is good
    for buying, near the call wall is bad. A wall that price has broken fades out and
    never turns against the direction. Max pain pulls a little."""
    def near(d):  # d = how far price is on the unbroken side
        return max(0.0, 1 - d / rng if d >= 0 else 1 + 2 * d / rng)
    put = near(px - w["put_wall"]) if w["put_wall"] else 0
    call = near(w["call_wall"] - px) if w["call_wall"] else 0
    return 0.8 * (put - call), 0.2 * _clip((w["max_pain"] - px) / rng)


async def _brain_options(coin, px, rng):
    """(reading, words about the walls, the part of the reading that is max pain, words
    about it). Saved option data only, so this never spends download credits. NDX uses
    its own options only: QQQ is loaded just when somebody opens it, and the number
    must not depend on that."""
    res = await get_option_levels_cached(coin)
    if res.get("error"):
        return None, "no recent option data (load 📌 Options)", None, None
    if not rng:
        return None, "not enough daily candles yet", None, None
    chain, now = await load_chain(_opt_symbol(coin)), _utc_now()
    levels = await _brain_walls_of(chain, _option_day(now), _opened_day(now))
    use = [(name, weight, *_wall_score(px, levels[mode], rng), levels[mode])
           for mode, name, weight in BRAIN_EXPIRIES if not levels[mode].get("error")]
    if not use:
        return None, "no upcoming expiry in the option data", None, None
    # x2: walls of all three expiries are rarely close together, so without it
    # most of the points could never be used
    k = 2 / sum(u[1] for u in use)
    pain = k * sum(w * p for _, w, _, p, _ in use)
    v = _clip(k * sum(w * x for _, w, x, _, _ in use) + pain)

    def at(p):
        return f"{_px_text(p)} ({(p - px) / px * 100:+.1f}%)" if p else "none"
    return (v, " · ".join(f"{name} {round(k * w * x * BRAIN_W['options']):+d}: put wall {at(g['put_wall'])}, "
                          f"call wall {at(g['call_wall'])}" for name, w, x, _, g in use),
            pain, " · ".join(f"{name} {at(g['max_pain'])}" for name, _, _, _, g in use))


# ---------- 🌅 Fresh option walls every trading day ----------
# In the night after every US trading day the options clearing house (OCC) shows for free how many
# contracts were open that evening. The option data above has that count more than a day later. Here
# the walls of SPX and NDX are worked out from that list too, and kept for good, one row per day.
# They are on trial and give no points: walls that fresh looked better in 15 downtrends of 2026,
# which is far too few to trust. History, What works, judges them next to the others. When the
# list doesn't come, or looks different one day, the Brain says so and nothing else changes.
OCC_URL = "https://marketdata.theocc.com/series-search"
# Not SPXO, a few weekly ones that end at the open, and no FLEX contracts (1SPX, 2SPX, ...)
OCC_ROOTS = {"SPX": ("SPX", "SPXW"), "NDX": ("NDX", "NDXP")}
OCC_FROM = 20           # New York hour of the first look on a trading day, the count is made at about that time
OCC_EVERY = 2400        # seconds between two looks, until the list is there
OCC_DAYS = 62           # days ahead that are kept, enough for the monthly walls
OCC_OLD = 5             # days until a list is too old to show or to read
OCC_FILE = STATE_DIR / "fresh_walls.json"
# coin -> [[day whose evening it counts, when it came, price then, {mode: [expiry, put wall, call wall, max pain]}, the same
# from the Brain's option data at that moment], ...]
FRESH = read_state(OCC_FILE, dict, {})
_occ = {}               # symbol -> {sym, date: day whose evening it counts, got: when, sure: a second look agreed, spot: None, rows} like a chain
_occ_bad = set()        # coins whose last look gave no usable list


def _occ_parse(text, roots, today):
    """The tab-separated list -> (the day whose evening it counts, rows like _parse_chain). A line is:
    symbol, year, month, day, strike, its three decimals, "C P" (one of them alone when only that
    exists), open calls, open puts, limit. The list has no date in it. But on every trading day
    contracts end, and those of the counted day are still in it. So it is the count of the evening of
    the first day on which contracts end. Checked on 28 and 29 Dec 2026: its FLEX series had the same
    numbers as the clearing house's own report with that date. Raises when the list looks different or is old."""
    got, open_ = {}, {}
    for line in text.splitlines():
        f = [x.strip() for x in line.split("\t") if x.strip()]
        if len(f) < 9 or f[0] not in roots:
            continue
        day, strike = dt.date(int(f[1]), int(f[2]), int(f[3])), float(f"{int(f[4])}.{f[5]}")
        if day <= today + dt.timedelta(days=OCC_DAYS):
            for side, n in zip("CP", f[7:9]):
                if side in f[6]:  # on the monthly day SPX and SPXW have the same strikes
                    key, n = (day.isoformat(), side, strike), int(n.replace(",", ""))
                    got[key] = got.get(key, 0) + n
                    open_[key[0]] = open_.get(key[0], 0) + n
    total = sum(open_.values())
    first = min((d for d, n in open_.items() if n > 0.001 * total), default="")
    rows = [[*key, n, 0] for key, n in got.items() if key[0] >= first]
    if len(rows) < 1000 or total < 10000 or abs((dt.date.fromisoformat(first) - today).days) > OCC_OLD:
        raise RuntimeError(f"unexpected list, {len(rows)} usable lines, first day {first or 'unknown'}")
    return first, rows


def _occ_changed(old, rows, today):
    """Is this another list than the saved one? Then the open contracts differ in many series at once."""
    was = {(r[0], r[1], r[2]): r[3] for r in old if r[0] > today.isoformat()}
    both = [(was[k], r[3]) for r in rows if (k := (r[0], r[1], r[2])) in was]
    return not both or sum(a != b for a, b in both) > 0.01 * len(both)


async def load_fresh(sym):
    if sym not in _occ:
        f = CHAIN_DIR / f"{sym}-occ.json"
        try:
            _occ[sym] = json.loads(await asyncio.to_thread(f.read_text)) if f.exists() else None
        except Exception as e:
            print("fresh walls unreadable", sym, type(e).__name__, e)
            _occ[sym] = None
    return _occ[sym]


def _four_walls(levels):
    return {m: [levels[m][k] for k in ("expiry", "put_wall", "call_wall", "max_pain")]
            for m, _, _ in BRAIN_EXPIRIES if not levels[m].get("error")}


async def occ_step(session, coin, now=None):
    """Look for the list of the newest trading day until it's there, then once more in case only half
    of it was. True when there is something new, None when there isn't yet, False when it's all there."""
    now = now or _utc_now()
    ny, sym = _new_york(now), _opt_symbol(coin)
    want, old = (ny - dt.timedelta(hours=OCC_FROM)).date(), await load_fresh(sym)
    while want.weekday() > 4 or want in _us_holidays(want.year):
        want -= dt.timedelta(days=1)
    if old and old["sure"] and old["date"] >= want.isoformat():
        return False
    async with session.get(OCC_URL, params={"symbolType": "U", "symbol": sym}, headers={"User-Agent": "Mozilla/5.0"},
                           timeout=ClientTimeout(total=60)) as r:
        if r.status != 200:
            raise RuntimeError(f"the clearing house answered {r.status}")
        text = (await r.read()).decode("utf-8", "replace")
    day, rows = await asyncio.to_thread(_occ_parse, text, OCC_ROOTS[sym], ny.date())
    if old and (day < old["date"] or day == old["date"] and old["sure"]):
        return None
    new = not old or day > old["date"] or await asyncio.to_thread(_occ_changed, old["rows"], rows, ny.date())
    chain = _occ[sym] = {"sym": sym, "date": day, "got": int(now.timestamp()) if new else old["got"],
                         "sure": not new, "spot": None, "rows": rows}
    await asyncio.to_thread(_write_chain, f"{sym}-occ", chain)
    saved = await load_chain(sym)
    if new and not (saved and saved["date"] > day):  # else the option data already holds this count
        d, opened = _option_day(now), _opened_day(now)
        try:
            px = _last_price(coin)[0]
        except RuntimeError:
            px = None
        row = [chain["date"], chain["got"], px, _four_walls(await _brain_walls_of(chain, d, opened, "-occ")),
               saved and _four_walls(await _brain_walls_of(saved, d, opened))]
        FRESH[coin] = [r for r in FRESH.get(coin, []) if r[0] != row[0]] + [row]
        await asyncio.to_thread(write_text_safe, OCC_FILE, json.dumps(FRESH, separators=(",", ":")))
    return new


async def occ_loop(app):
    await asyncio.sleep(75)
    while True:
        for coin in reversed(OPT_DAILY):  # NDX first, its list is four times smaller
            try:
                step = await occ_step(app["session"], coin)
                _occ_bad.discard(coin)
                if step is None:
                    break  # then the big one isn't there yet either
            except Exception as e:
                _occ_bad.add(coin)
                print("fresh walls error", coin, type(e).__name__, e)
            await asyncio.sleep(5)
        await asyncio.sleep(OCC_EVERY)


async def _fresh_walls(coin, px, rng):
    """{t: when the newest list came, day: the day whose evening it counts, v: the wall reading it would
    give, days: days saved so far, walls: {mode: [expiry, put wall, call wall, max pain]}} or None.
    Never raises. The option data of a day holds the count of the evening before that day. So the
    list is the newer one until there is option data of a later day."""
    try:
        chain, now = await load_fresh(_opt_symbol(coin)) if coin in OPT_DAILY else None, _utc_now()
        if not chain or not rng or (now.date() - dt.date.fromisoformat(chain["date"])).days > OCC_OLD:
            return None
        saved = await load_chain(chain["sym"])
        if saved and saved["date"] > chain["date"]:
            return None
        levels = await _brain_walls_of(chain, _option_day(now), _opened_day(now), "-occ")
        use = [(weight, _wall_score(px, levels[mode], rng)[0]) for mode, _, weight in BRAIN_EXPIRIES if not levels[mode].get("error")]
        if not use:
            return None
        return {"t": chain["got"], "day": chain["date"], "v": round(_clip(2 / sum(w for w, _ in use) * sum(w * x for w, x in use)), 2),
                "days": len(FRESH.get(coin, [])), "walls": _four_walls(levels)}
    except Exception as e:
        print("fresh walls error", coin, type(e).__name__, e)
        return None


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


# Which tools move the chance is measured, never assumed: see _tool_learn.
_brain_learned = {}   # tool -> what _tool_learn found


@functools.lru_cache(maxsize=40000)
def _quiet_hour(h):
    return _quiet_time(h * 3600 + 1800)


def _mostly_quiet(coin, t, hours):
    """True when the market of a stock or index is open less than a quarter of the
    `hours` after t. Price hardly moves then, so nothing can be judged by it."""
    h = int(t // 3600)
    return coin.startswith("xyz:") and sum(_quiet_hour(h + k) for k in range(hours)) > hours * 0.75


def _solve(a, b):
    """x of a·x = b for a small matrix that is never singular (see _tool_learn)."""
    n, m = len(b), [[*row, v] for row, v in zip(a, b)]
    for i in range(n):
        p = max(range(i, n), key=lambda r: abs(m[r][i]))
        m[i], m[p] = m[p], m[i]
        for r in range(n):
            if r != i:
                f = m[r][i] / m[i][i]
                m[r] = [x - f * y for x, y in zip(m[r], m[i])]
    return [m[i][n] / m[i][i] for i in range(n)]


_reached = {}   # (coin, old high) -> when price was last seen there


def _brain_target(coin, cs, px=None):
    """(next old high, True): the lowest old high of the downtrends that price isn't back
    from. Each keeps its own, the highest price of the 10 days before it, also when the
    downtrend is over. When price is back at one, the next higher one takes over at once.
    Without any: (highest price of the 10 days before the running downtrend, True) or
    (highest price of the last 10 days, False). None if unknown."""
    state, i = _down_start(cs)
    if state is None:
        return None
    goals, step = [k["target"] for k in open_tickets(coin)], cs[1]["t"] - cs[0]["t"]
    # Tickets are closed when a 4h candle is finished. Until then this remembers a visit.
    for g in goals:
        if px and px >= g:
            _reached[coin, g] = time.time()
    running = (time.time() - 600) // _TF_SEC["4h"] * _TF_SEC["4h"]  # 10 minutes to close the ticket
    goals = [g for g in goals if _reached.get((coin, g), 0) < running]
    # A downtrend that has just started gets its ticket within minutes.
    new = state == "down" and step == _TF_SEC["4h"] * 1000 \
        and (cs[i]["t"] + step) // 1000 > TICKETS["seen"].get(coin, [0])[0]
    if goals and not new:
        return min(goals), True

    def high(end):
        return max(c["h"] for c in cs[:end + 1] if c["t"] >= cs[end]["t"] - 10 * 86400 * 1000)
    before = high(i) if state == "down" else 0
    if goals:
        return min([*goals, *([before] if before > cs[i]["c"] * 1.003 else [])]), True
    return (before, True) if before > (px or 0) else (high(len(cs) - 1), False)


DROP_STEP = 0.025   # the owner adds every 2.5% lower


def _drop_chance(iv, days=7, step=DROP_STEP):
    """Chance that price touches `step` lower within `days`. With VIX in place of
    option prices it said 29% and 29% happened on ES and NQ 4h candles, August
    2024 to December 2026; in downtrends of 2018 to 2024 it said 39%, 48% happened."""
    return math.erfc(-math.log(1 - step) / (iv * math.sqrt(days / 365)) / math.sqrt(2))


# Which comes first, the next old high or a price DROP_STEP lower? By distance alone the
# chance is d / (u + d), u = way up, d = way down. On 60,000 closes of 4h candles, SPX and
# NDX 2005 to 2026, the old high came first a little more often: (by distance, what happened)
RACE = ((0, 0), (0.15, 0.19), (0.28, 0.33), (0.42, 0.51), (0.57, 0.61), (0.73, 0.75), (0.85, 0.85), (1, 1))


def _race_fair(px, level):
    u, d = math.log(level / px), -math.log(1 - DROP_STEP)
    return d / (u + d)


def _race_chance(fair):
    for (a, p), (b, q) in zip(RACE, RACE[1:]):
        if fair <= b:
            return p + (q - p) * (fair - a) / (b - a)
    return 1.0


async def _brain_vol(coin, d1=None):
    """(yearly volatility, where it comes from, day of the option data) for the chances and the usual
    days: from option prices; without recent ones from the fear index; without that from the
    price swings of the last month. None when there is nothing."""
    if coin not in OPT_DAILY:
        return None
    iv = await _chain_iv(coin)
    if iv:
        return iv, "options", (await load_chain(_opt_symbol(coin)))["date"]
    fear = fear_now(coin)
    if fear:
        return fear["now"] / FEAR[coin][1], "fear", None
    c = [x["c"] for x in d1 or [] if _open_day(x)][-23:]
    if len(c) < 15:
        return None
    return statistics.stdev(math.log(b / a) for a, b in zip(c, c[1:])) * math.sqrt(252), "swings", None


async def _brain_odds(coin, px, target, readings, vol):
    """{target, drop, iv, iv_from, add, p14, p30, p90, low, race, rise, tools, older, fear} or None
    when it can't be worked out. drop: the target is the high before a drop. add is the chance
    of DROP_STEP lower within a week, race the chance that the target comes before that; rise and
    tools say how many points of p30 came from what; older = [[start, old high, p14, p30], ...]
    of the other downtrends that price isn't back from; fear = the chances with today's fear
    instead of the last option day's, only after it moved by more than FEAR_MOVE."""
    if not vol or not target:
        return None
    (iv, source, day), (level, drop) = vol, target
    out = {"target": level, "drop": drop, "iv": round(iv, 4), "iv_from": source, "add": round(_drop_chance(iv), 3),
           "low": px * math.exp(-1.2816 * iv * math.sqrt(30 / 365)),  # touched 1 time in 5
           "older": [[k["start"], k["target"], *(round(_touch_chance(px, k["target"], iv, d), 3) for d in (14, 30))]
                     for k in sorted(open_tickets(coin), key=lambda k: k["target"]) if k["target"] > max(px, level * 1.0005)]}
    if level <= px * 1.003:
        return out
    fair, tilt = _race_fair(px, level), {}
    for tool, v in readings.items():
        got = _brain_learned.get(tool, {})
        usual = got.get("mean", {}).get(coin)
        # A tool that moves the race moves price once by as much as it takes for that.
        tilt[tool] = 0.0 if v is None or usual is None else \
            got["eff"] * (v - usual) * math.sqrt(fair * (1 - fair)) * (math.log(level / px) - math.log(1 - DROP_STEP))
    total = sum(tilt.values())
    p30 = _touch_chance(px, level, iv, 30, total)
    flat = _touch_chance(px, level, iv, 30, -BRAIN_DRIFT * 30 / 365)
    moved = fear_moved(coin, day) if source == "options" else None
    if moved:
        out["fear"] = {"move": round(moved - 1, 3), "add": round(_drop_chance(iv * moved), 3),
                       "p14": round(_touch_chance(px, level, iv * moved, 14, total), 3)}
    return out | {
        "p14": round(_touch_chance(px, level, iv, 14, total), 3),
        "p30": round(p30, 3), "p90": round(_touch_chance(px, level, iv, 90, total), 3),
        "race": round(_clip(_race_chance(fair) + total / (math.log(level / px) - math.log(1 - DROP_STEP))), 3),
        "rise": round((_touch_chance(px, level, iv, 30) - flat) * 100, 1),
        "tools": [{"k": k, "on": bool(_brain_learned.get(k, {}).get("eff")),
                   "pts": round((p30 - _touch_chance(px, level, iv, 30, total - t)) * 100, 1)}
                  for k, t in tilt.items()]}


# Slow or not slow: how long trades took from the start of a 4h downtrend back to the real
# top, by the 2-week chance at the start (see PAST_TICKETS). Slow = under 25%. There were
# three words until 28 Dec 2026. The owner chose two, because quick and normal were often
# alike: on 394 downtrends since 2005 not slow took 18 days and slow 71 in the middle. Two
# words put two falls in the right order a little less often than three, 61 instead of 64 of 100.
def trade_speed(p14):
    """From the rounded chance, so the word always fits the percentage shown."""
    if p14 is None:
        return None
    return "slow" if math.floor(p14 * 100 + 0.5) < 25 else "notslow"


SPEED_WORDS = {"slow": "slow", "notslow": "not slow"}


_trips = {}  # coin -> {t, px, drop, target, p14, speed, start, said, top, ptop, add, add_px}, from the 4h trend


def _trip(coin, px, odds):
    """The word belongs to the downtrend: it is the one from its start, when known. top is the
    real top when it is above the old high, ptop the chance to get there within 2 weeks."""
    p14 = odds.get("p14") if odds["drop"] else None
    k = next((k for k in open_tickets(coin) if k["target"] == odds["target"]), None)
    said, top = k and k["p14"], k and k.get("top")
    ptop = None if p14 is None else round(_touch_chance(px, top[0], odds["iv"], 14), 3) if top else p14
    return {"t": int(time.time()), "px": px, "drop": odds["drop"], "target": odds["target"], "p14": p14,
            "speed": p14 if p14 is None else k and _ticket_speed(k) or trade_speed(ptop),
            "start": k["start"] if said is not None else None, "said": said, "top": top and top[0], "ptop": ptop,
            "add": odds["add"], "add_px": px * (1 - DROP_STEP)}


def _pct(p):
    n = math.floor(p * 100 + 0.5)
    return "under 5%" if n < 5 else "over 95%" if n > 95 else f"{n}%"


# The order book is counted over the area of the owner's levels: up to the farthest of the daily,
# weekly and monthly walls, max pain and the old highs on the chart, the same distance up and down,
# because the longer side would always look stronger. Not nearer than BOOK_NEAR and not farther than BOOK_FAR
# (in %): on SPX and NDX nearly all orders are closer (29 December 2026), what lies beyond is
# mostly very low buy orders, which would lean the reading to one side for good.
BOOK_NEAR, BOOK_FAR = 1.0, 10.0


async def _brain_area(session, coin, px):
    """(distance in %, name of the farthest level, its price)."""
    at = []
    try:  # saved option data only, like _brain_options
        if not (await get_option_levels_cached(coin)).get("error"):
            now = _utc_now()
            walls = await _brain_walls_of(await load_chain(_opt_symbol(coin)), _option_day(now), _opened_day(now))
            at = [(f"{name} {word}", walls[mode][k]) for mode, name, _ in BRAIN_EXPIRIES if not walls[mode].get("error")
                  for k, word in (("put_wall", "put wall"), ("call_wall", "call wall"), ("max_pain", "max pain")) if walls[mode][k]]
    except Exception as e:
        print("brain area error", coin, type(e).__name__, e)
    options = bool(at)
    # the same highs as on the chart: a real top can still be open when its old high is back
    at += [("old high", k["target"]) for k in open_tickets(coin)]
    at += [("real top", k["top"][0]) for k in TICKETS["list"] if k["coin"] == coin and k.get("top") and not k.get("top_end")
           and k["top"][0] > px and ("low_at" in k or not k["past"])]
    d1 = closed_only(await get_candles(session, coin, "1d", live=False))[-10:]
    if d1:
        at.append(("10-day high", max(c["h"] for c in d1)))
        if not options:  # a market without option levels: how far price went in 10 days
            at.append(("10-day low", min(c["l"] for c in d1)))
    name, level = max(at, key=lambda x: abs(x[1] / px - 1), default=("price", px))
    return abs(level / px - 1) * 100, name, level


def _book_grid(px, pct):
    """The finest zones that surely reach pct% away: Hyperliquid sends 20 a side, the first one is cut by
    the price. A coarse zone holds the same money as the fine ones inside it, so one book is enough."""
    return next((n for n in (4, 3) if 19 * 10.0 ** (math.floor(math.log10(px)) - n + 1) >= px * pct / 100), 2)


async def _book_within(session, coin, px, pct):
    """(price, $ waiting to buy, $ waiting to sell) within pct% of it."""
    bid, ask, book = await get_mid_and_book(session, coin, _book_grid(px, pct))
    mid = (bid + ask) / 2
    return mid, _band_sum(book["bids"], mid, pct, "bids"), _band_sum(book["asks"], mid, pct, "asks")


async def _brain_book(session, coin):
    """(price, imbalance of waiting orders in the area of the levels), smoothed over ~2 minutes
    because orders come and go every second."""
    top = await get_book(session, coin, 5)
    px = (top["bid"] + top["ask"]) / 2
    away, name, level = await _brain_area(session, coin, px)
    pct = max(BOOK_NEAR, min(BOOK_FAR, away))
    mid, b, a = await _book_within(session, coin, px, pct)
    if b + a <= 0:
        return mid, None, "order book is empty"
    raw, now = (b - a) / (b + a), time.time()
    t0, old = _brain_walls.get(coin, (0, raw))
    k = 1.0 if now - t0 > 600 else 1 - math.exp(-(now - t0) / 120)
    val = old + (raw - old) * k
    _brain_walls[coin] = (now, val)
    why = (f"Your farthest level, the {name} {_px_text(level)}, is {away:.1f}% away, but orders count only up to {BOOK_FAR:.0f}%" if away > BOOK_FAR
           else f"That reaches your farthest level, the {name} {_px_text(level)}" if away >= BOOK_NEAR
           else "All your levels are closer than that")
    return mid, _clip(val / 0.4), f"within {pct:.1f}% up and down: {_money(a)} waiting to sell, {_money(b)} to buy. {why}"


def _brain_fills(coin):
    now = time.time()
    use = [z for t, z in FLOW.get(coin, {}).items() if t >= now - 4 * 3600]
    b = sum(v[0] for z in use for v in z.values())
    s = sum(v[1] for z in use for v in z.values())
    if len(use) < 6 or b + s <= 0:
        return None, "fewer than 30 minutes of trades recorded"
    return _clip((b - s) / (b + s) / 0.25), f"last 4h: {100 * s / (b + s):.0f}% aggressive selling, {100 - round(100 * s / (b + s))}% buying, of {_money(b + s)}"


WHALE_SHARE = 1 / 3   # the most that one wallet may count of everything that is counted


def _whale_cap(sizes):
    """The most a wallet may count, so that none makes up more than WHALE_SHARE of the sum.
    With exactly three wallets each of them counts the same."""
    s = sorted(sizes)
    below = sum(s)
    if s[-1] <= WHALE_SHARE * below:
        return s[-1]
    for i in range(len(s) - 1, -1, -1):  # the i-th and all bigger ones are cut
        below -= s[i]
        cut = len(s) - i
        if WHALE_SHARE * cut >= 1:
            break
        cap = WHALE_SHARE * below / (1 - WHALE_SHARE * cut)
        if i == 0 or cap >= s[i - 1]:
            return cap
    return s[0]


def _brain_whales(coin):
    since = (time.time() - 86400) * 1000
    use, who = [w for w in WHALES.get(coin, []) if w["t"] >= since and w["ntl"] >= WHALE_BIG_USD], {}
    for i, w in enumerate(use):  # wallet -> [bought, sold]
        who.setdefault(w.get("u") or i, [0.0, 0.0])["BA".index(w["side"])] += w["ntl"]
    if len(who) < 3:
        return None, "fewer than 3 different whales in 24h"
    cap = _whale_cap([b + s for b, s in who.values()])
    part = [min(1.0, cap / (b + s)) for b, s in who.values()]
    b, s = (sum(v[i] * k for v, k in zip(who.values(), part)) for i in (0, 1))
    cut = sum(k < 0.999 for k in part)
    return _clip((b - s) / (b + s) / 0.5), (
        f"last 24h: {len(who)} whales, sold {_money(s)}, bought {_money(b)}"
        + (f". {cut} big one{'s' * (cut > 1)} counted only in part, so that no wallet is more than a third" if cut else ""))


def _brain_pts(k, v):
    """Points from the saved (2-decimal) value, so the history adds up exactly.
    "No bounce to expect" is no reason against buying, so Bounce never takes points."""
    if v is None:
        return None
    return round(round(max(0.0, v) if k == "bounce" else v, 2) * BRAIN_W[k])


def _action_of(r):
    """The price action reading of a saved row."""
    return r[13] if len(r) > 13 else None


_reserve = {}   # (coin, what is missing) -> since when


def _reserve_note(coin, what, missing, since=None):
    """[what, since when it is missing] while it is, else None."""
    if not missing:
        _reserve.pop((coin, what), None)
        return None
    return [what, int(_reserve.setdefault((coin, what), since or time.time()))]


def _trend_view(coin, base, tf, cs, seen):
    """Everything about the trend of one timeframe besides its reading."""
    state, i = _down_start(cs)
    down = state == "down"
    base["count"][tf] = None if down else _down_count(cs)
    base["under"][tf] = _under_count(cs)
    base["lit"][tf] = [] if state is None else _down_candles(cs)
    base["began"][tf] = cs[i]["t"] // 1000 + _TF_SEC[tf] if down else None
    base["old"][tf] = min((t for t in (seen, *(candles_old_since(coin, x) for x in {tf, "4h", "1d"})) if t), default=None)


async def _brain_more(session, coin, base, tf):
    """Add the trend of a timeframe of BRAIN_MORE to a finished reading."""
    got = await _brain_trend(session, coin, base["px"], tf)
    _trend_view(coin, base, tf, closed_only(await get_candles(session, coin, tf, live=False)), base["seen"])
    base["trend"][tf] = got


async def compute_brain(session, coin):
    """Everything about one market. A source that fails is replaced (see "reserve"), so there
    is a number, a goal and a usual time as long as there are candles, if need be saved ones."""
    seen = None   # when the price was seen, if it isn't live
    try:
        px, walls, wtxt = await _brain_book(session, coin)
    except Exception as e:
        print("brain book error", coin, type(e).__name__, e)
        await get_candles(session, coin, "5m")
        px, seen = _last_price(coin)
        walls, wtxt = None, "the order book doesn't answer"
    d1 = closed_only(await get_candles(session, coin, "1d", live=False))
    if not d1:  # unknown: guessing could fire an alert
        raise RuntimeError("no daily candles")
    rng = _day_range(coin, d1)
    v, txt, *pain = await _brain_options(coin, px, rng)
    fresh = await _fresh_walls(coin, px, rng)
    rest = {"options": (v, txt), "walls": (walls, wtxt),
            "fills": _brain_fills(coin), "whales": _brain_whales(coin)}
    rest = {k: (_turned(k, x), why) for k, (x, why) in rest.items()}
    *act, act_saved = await _brain_action(session, coin)
    rest["action"] = tuple(act)
    rest["bounce"] = await _brain_bounce(session, coin)
    rest["sessions"] = await _brain_sessions(session, coin)
    trend, odds, level, depth, by_tf = {}, {}, {}, None, {"count": {}, "under": {}, "lit": {}, "began": {}, "old": {}}
    vol, last = await _brain_vol(coin, d1), None
    if vol and vol[1] != "options":  # the day of the last option data
        chain = await load_chain(_opt_symbol(coin))
        last = chain and dt.datetime.fromisoformat(chain["date"] + "T21:00:00+00:00").timestamp()
    for tf in BRAIN_FULL:
        try:
            trend[tf] = await _brain_trend(session, coin, px, tf)
            cs = closed_only(await get_candles(session, coin, tf, live=False))
            level[tf] = _brain_level(coin, cs, d1, px)
            _trend_view(coin, by_tf, tf, cs, seen)
            if tf == "4h":  # a 4h setup, shown with either trend timeframe
                depth = _brain_depth(coin, cs, d1, px)
            readings = {k: v for k, (v, _) in rest.items()}
            if tf == "4h":  # the learning knows the 4h trend only
                readings["trend"] = trend[tf][0]
            if readings["bounce"] is not None and (trend[tf][0] or 0) < 0.6:
                readings["bounce"] = 0.0  # it was made and tested inside downtrends
            odds[tf] = await _brain_odds(coin, px, _brain_target(coin, cs, px), readings, vol)
        except Exception as e:
            print("brain trend error", coin, tf, e)  # the other timeframe still works
    if odds.get("4h"):
        _trips[coin] = _trip(coin, px, odds["4h"])
    else:
        _trips.pop(coin, None)
    return {"t": int(time.time()), "px": px, "trend": trend, "odds": odds, "level": level, "depth": depth, **by_tf, "seen": seen, "pain": pain, "fresh": fresh,
            "rest": rest, "action": act_saved,
            "reserve": [r for r in (_reserve_note(coin, "price", seen, seen),
                                    _reserve_note(coin, "options", coin in OPT_DAILY and vol and vol[1] != "options", last)) if r]}


def _bounce_of(r):
    return r[19] if len(r) > 19 else None


def _sessions_of(r):
    return r[21] if len(r) > 21 else None


_past_memo = {}   # (coin, timeframe) -> (its newest candle, [when candles closed], [candles under the average then])


def _trend_past(coin, tf):
    """How many candles were under the average at each close, for rows saved before that was saved:
    worked out from the finished candles, with the rule of _down_start."""
    ent = _candles_cache.get((coin, tf))
    cs = closed_only(ent[1]) if ent else []
    if len(cs) < 101:
        return [], []
    memo = _past_memo.get((coin, tf))
    if not memo or memo[0] != cs[-1]["t"]:
        closes = [c["c"] for c in cs]
        under = [e is not None and c < e for c, e in zip(closes, _ema_series(closes, 50))]
        ends, vals, n = [], [], sum(under[50:100])
        for i in range(100, len(cs)):
            n += under[i] - under[i - 50]
            ends.append(cs[i]["t"] // 1000 + _TF_SEC[tf])
            vals.append(n)
        memo = _past_memo[coin, tf] = (cs[-1]["t"], ends, vals)
    return memo[1:]


def _row_under(r, tf, past=None):
    """How many candles were under the average when a row was saved, None when it is unknown."""
    if len(r) > 24:
        return r[24][BRAIN_TFS.index(tf)]
    ends, vals = past or ([], [])
    i = bisect.bisect_right(ends, r[0]) - 1
    return vals[i] if i >= 0 and r[0] - ends[i] <= _TF_SEC[tf] + CANDLES_LATE else None


def _row_trend(r, tf, past=None):
    """The trend of a saved row on one timeframe, 1 in a downtrend, else 0, None when it is unknown."""
    if tf not in BRAIN_MORE:
        return r[8] if tf == "1h" and len(r) > 8 else r[2]
    if len(r) > 23:
        return r[23][BRAIN_MORE.index(tf)]
    n = _row_under(r, tf, past)
    return None if n is None else float(n >= _down_limit())


def _row_saved(r, tf, past=None):
    """The readings of a saved row as they were saved, one per tool in the order of BRAIN_W."""
    v = [_row_trend(r, tf, past), *r[3:7]]
    if (v[0] or 0) >= 0.6:  # until version 3 a downtrend had 0.6 until price was lower
        v[0] = 1.0
    return [*v, _action_of(r), _bounce_of(r), _sessions_of(r)]


def _row_readings(r, tf, past=None):
    """The same as the Brain counts them now, the trend as 1 or 0."""
    return [_turned(k, v) for k, v in zip(BRAIN_W, _row_saved(r, tf, past))]


def _row_points(got, under):
    """Points per tool from _row_readings. The trend's grow with the count; where that is unknown
    they are all or nothing, as they were."""
    part = _trend_part(under)
    return [_brain_pts(k, part if k == "trend" and v is not None and part is not None and v < 0.6 else v) for k, v in zip(BRAIN_W, got)]


def _brain_then(coin, tf, now):
    """The reading of a day ago, with the points in use now: {t, px, score, pts: {tool: points}} or None."""
    rows, at = BRAIN.get(coin, []), now - 86400
    i = bisect.bisect_left(rows, at, key=lambda r: r[0])
    r = min(rows[max(0, i - 1):i + 1], key=lambda r: abs(r[0] - at), default=None)
    if r is None or abs(r[0] - at) > 5400:
        return None
    past = _trend_past(coin, tf)
    pts = dict(zip(BRAIN_W, _row_points(_row_readings(r, tf, past), _row_under(r, tf, past))))
    return {"t": r[0], "px": r[7], "score": sum(v or 0 for v in pts.values()), "pts": pts}


def _brain_label(score, setup):
    return ("Buy zone" if score >= 40 and setup else "Leans buy" if score >= 15
            else "Mixed" if score > -15 else "Leans against" if score > -40 else "Against buying")


def _brain_view(coin, base, tf):
    """The reading with the trend of one timeframe; everything else is shared."""
    if tf not in base["trend"]:
        raise RuntimeError(f"no {tf} trend")
    state, txt = base["trend"][tf]  # 1 in a downtrend, else 0; its points grow with the count
    got = {"trend": (None if state is None else _trend_part(base["under"][tf]), txt), **base["rest"]}
    parts = [{"k": k, "v": None if v is None else round(v, 2), "max": BRAIN_W[k],
              "pts": _brain_pts(k, v) or 0, "txt": txt}
             for k, (v, txt) in got.items()]
    pain, pain_txt = base["pain"]
    at = tf if tf in BRAIN_FULL else "4h"  # the lower buy level of the others is the one of 4h
    level = base["level"].get(at)
    for p in parts:
        if p["k"] == "options" and p["v"] is not None:  # one tool, shown as two lines
            pts = round(round(pain, 2) * p["max"])
            p["split"] = {"walls": p["pts"] - pts, "pain": pts, "v": round(pain, 2), "txt": pain_txt}
        if p["k"] == "options" and coin in OPT_DAILY:  # on trial, so it changes nothing here
            f = base["fresh"]
            p["fresh"], p["fresh_bad"] = f and {**f, "pts": round(f["v"] * p["max"])}, coin in _occ_bad
    score = sum(p["pts"] for p in parts)
    setup = (state or 0) >= 0.6
    return {"coin": coin, "tf": tf, "t": base["t"], "px": base["px"], "score": score, "label": _brain_label(score, setup),
            "setup": setup, "state": state, "under": base["under"].get(tf), "parts": parts, "odds": base["odds"].get("4h") or base["odds"].get(tf),  # one goal for all timeframes
            "began": base["began"].get(tf), "level": level and {**level, "tf": at}, "depth": base["depth"], "action": base["action"],
            "count": base["count"].get(tf), "lit": base["lit"].get(tf, []),
            "old": base["old"][tf],  # set when Hyperliquid stopped sending candles or prices
            "reserve": base["reserve"], "then": _brain_then(coin, tf, base["t"]), "pilot": PILOT.get(coin), "fear": fear_now(coin),
            # SPX and NDX side by side; brain_loop refreshes both every 5 minutes
            "sessions": _session_latest(coin), "trips": {c: v for c, v in _trips.items() if v["t"] > time.time() - 900}}


async def brain_now(session, coin, max_age=5, tf=BRAIN_TFS[0]):
    """Shared by the page and the alerts, so both see the same number."""
    async with _brain_locks.setdefault(coin, asyncio.Lock()):
        ent = _brain_cache.get(coin)
        if not ent or time.time() - ent[0] > max_age:
            ent = _brain_cache[coin] = (time.time(), await compute_brain(session, coin))
        if tf in BRAIN_MORE and tf not in ent[1]["trend"]:
            await _brain_more(session, coin, ent[1], tf)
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
    lines = []
    for p in r["parts"]:
        cut = p.get("split")
        for name, pts, txt in ([("option walls", cut["walls"], p["txt"]), ("max pain", cut["pain"], cut["txt"])] if cut
                               else [("price action" if p["k"] == "action" else p["k"], p["pts"], p["txt"])]):
            lines.append(f"{name} " + ("no data" if p["v"] is None else f"{pts:+d}" if p["max"] else "0 points")
                         + f" · {esc(txt)}")
    rows = "\n".join(lines)
    o = r.get("odds")
    if o and "p30" in o:
        rows += (f"\nchance to get back to {_px_text(o['target'])}: {_pct(o['p14'])} within 2 weeks, {_pct(o['p30'])} within 30 days, "
                 f"{_pct(o['p90'])} within 90 days")
    trip = r.get("trips", {}).get(a["coin"])
    if trip:
        rows += (f"\n{SPEED_WORDS[trip['speed']]}" if trip["speed"] else "") + (
            f"\nchance of {DROP_STEP:.1%} lower ({_px_text(trip['add_px'])}) within a week: {_pct(trip['add'])}")
    way = "rose to" if a["op"] == "up" else "fell to"
    return (f"🧠 <b>{esc(a['coin'].split(':')[-1])}</b> Brain ({_tf_word(r['tf'])} trend) {way} <b>{r['score']:+d}</b> "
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
                before, fresh = [a["armed"] for a in SETTINGS["brain_alerts"]], False
                for a in SETTINGS["brain_alerts"]:
                    r = views.get(_brain_tf(a.get("tf"))) if a["coin"] == coin else None
                    if r and r["old"]:  # made with old candles: no message
                        r = None
                    if r and a.get("rules") != BRAIN_ALERT_RULES:
                        # new rules moved the number, not the market: wait for the next time
                        a["rules"], a["armed"] = BRAIN_ALERT_RULES, not _brain_alert_past(a, r["score"])
                        _brain_hits.pop(a["id"], None)
                        fresh = True
                    if r and brain_alert_check(a, r["score"]) and not muted():
                        queue_message(format_brain_alert(a, r))
                        journal_add(coin, f"🧠 Brain {_tf_word(r['tf'])} {'≥' if a['op'] == 'up' else '≤'} {a['value']:+d}", r["px"],
                                    [f"{p['k']} {p['pts']:+d}" for p in r["parts"] if p["v"] is not None and p["max"]])
                if fresh or before != [a["armed"] for a in SETTINGS["brain_alerts"]]:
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
               "tf": _brain_tf(b.get("tf")), "rules": BRAIN_ALERT_RULES}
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
                if r["old"]:
                    continue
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
    return web.json_response({"points": BRAIN_W, "default": BRAIN_W0, "before": SETTINGS.get("brain_points_before")})


async def _rows_of(request, coin, tf, days=BRAIN_KEEP_DAYS):
    """_brain_rows for a page: the candles for the older rows are loaded first."""
    if coin in BRAIN and (coin, tf) not in _candles_cache:
        await get_candles(request.app["session"], coin, tf, live=False)
    return await asyncio.to_thread(_brain_rows, coin, tf, days)


def _brain_rows(coin, tf, days=BRAIN_KEEP_DAYS):
    """Saved readings as (time, score, price, points per tool, chance, target,
    raw readings: one per tool, then the max pain and the wall part of the options, then the fresh walls, 5m turns)
    with the trend of `tf`. The 1h trend exists only since that choice did. Each other timeframe
    is saved since 29 December 2026, before that it comes from its candles (_trend_past)."""
    out, past, first = [], _trend_past(coin, tf), time.time() - days * 86400
    for r in BRAIN.get(coin, []):
        if r[0] < first:
            continue
        if tf == "1h" and (len(r) < 9 or r[8] is None):
            continue
        if tf in BRAIN_MORE and _row_trend(r, tf, past) is None:
            continue
        got = _row_readings(r, tf, past)
        pts = _row_points(got, _row_under(r, tf, past))
        pain = r[20] if len(r) > 20 else None
        walls = None if pain is None or r[3] is None else round(r[3] - pain, 2)
        odds = (r[11:13] if tf == "1h" else r[9:11]) if len(r) > 12 else (None, None)
        out.append((r[0], sum(p or 0 for p in pts), r[7], pts, *odds,
                    [*got, pain, walls, r[22] if len(r) > 22 else None], r[15:17] if len(r) > 18 else [None] * 2))
    return out


def _move_after(times, rows, i, hours):
    """Price change in % from reading i to `hours` later; None when that is still
    to come or the app wasn't saving then."""
    then = times[i] + hours * 3600
    j = bisect.bisect_left(times, then)
    if j == len(rows):
        return None
    if times[j] - then > 1800:  # after a year the readings are an hour apart: the one just before
        j -= 1
        if then - times[j] > 1800:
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
        if i > 100 and down[i] and _down_before(down, i) is None:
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
    [ups 5m, downs 5m], bounce -1..1, max pain's share of the option points]; and marks: [time, kind,
    price, time of the first reading from then on or null] with kind down, setup or
    zone. marks_ok is false when the 4h candles behind down and setup didn't load."""
    rows = await _rows_of(request, request.query.get("coin", ""), _brain_tf(request.query.get("tf")))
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
    return web.json_response({"since": times[0] if rows else None, "rules_at": SETTINGS.get("brain_rules_at"), "marks": at, "marks_ok": m4 is not None, "rows": [
        [*rows[i][:6], pct(_move_after(times, rows, i, 4)), pct(_move_after(times, rows, i, 24)), rows[i][7], rows[i][6][6],
         None if rows[i][6][8] is None else round(rows[i][6][8] * BRAIN_W["options"])] for i in use]})


BRAIN_LOG_DIR = STATE_DIR / "brain_log"   # one file per market and day: the reasons in words
BRAIN_LOG_KEEP = 5 * 365  # days; the page shows one year, later tests need more


def _brain_log_file(coin, t):
    day = dt.datetime.fromtimestamp(t, dt.timezone.utc).date().isoformat()
    return BRAIN_LOG_DIR / f"{coin.replace(':', '_')}-{day}.jsonl"


def _brain_log_write(coin, t, entry):
    """Append one reading. Finished days are compressed, and dropped after BRAIN_LOG_KEEP."""
    BRAIN_LOG_DIR.mkdir(parents=True, exist_ok=True)
    f = _brain_log_file(coin, t)
    fresh = not f.exists()
    with open(f, "a") as fh:
        fh.write(json.dumps({"t": t, **entry}, separators=(",", ":")) + "\n")
    if not fresh:
        return
    today, oldest = f.name[-16:-6], (dt.date.fromisoformat(f.name[-16:-6])
                                     - dt.timedelta(days=BRAIN_LOG_KEEP)).isoformat()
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
    rows = await _rows_of(request, coin, tf) if re.fullmatch(r"[\w:.-]{1,40}", coin) else []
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
    pain = rows[i][6][8]
    if pain is not None and pts[1] is not None:
        cut = round(pain * BRAIN_W["options"])
        out["parts"][1]["split"] = {"walls": pts[1] - cut, "pain": cut, "txt": why.get("pain")}
    if p30 is not None:
        hit = next((r[0] for r in rows[i + 1:] if r[2] >= target and r[0] <= t + 30 * 86400), None)
        out["odds"] = {"p30": p30, "target": target, "hit_days": None if hit is None else (hit - t) / 86400,
                       "days": min(30, (times[-1] - t) / 86400)}
    return web.json_response(out)


BRAIN_SCORE_MIN = 20   # separate cases needed before a tool gets a verdict
BRAIN_SCORE_Z = 2.5    # strict, because a dozen verdicts are given at once


def _verdict(cases, right, usual):
    """early = too few cases, good or bad = further from the usual than luck brings, else none."""
    z = (right - usual) / math.sqrt(max(usual * (1 - usual), 0.01) / cases)
    return ("early" if cases < BRAIN_SCORE_MIN else
            "good" if z >= BRAIN_SCORE_Z else "bad" if z <= -BRAIN_SCORE_Z else "none")


def _brain_scorecard(coin, rows, hours):
    """How often price went the way each tool said, `hours` later, next to how
    often it goes that way anyway. One reading an hour; readings closer together
    than `hours` (and at most one a day) aren't separate cases. Readings before a
    weekend or holiday, when price hardly moves, are left out. Each tool counts from its
    own last change on (TOOL_SINCE), the Brain's number from the last new version."""
    times, seen, use = [r[0] for r in rows], set(), []
    for i, r in enumerate(rows):
        if r[0] // 3600 not in seen:
            seen.add(r[0] // 3600)
            m = None if _mostly_quiet(coin, r[0], hours) else _move_after(times, rows, i, hours)
            if m is not None:
                use.append((r, m))
    out = {"readings": len(use), "days": len({r[0] // 86400 for r, _ in use}), "need": BRAIN_SCORE_MIN, "tools": []}
    if not use:
        return out
    up = sum(m > 0 for _, m in use) / len(use)
    out |= {"up": up, "avg": statistics.fmean(m for _, m in use)}
    block = max(24, hours) * 3600
    tools = [*(k if k != "action" else "action5m" for k in BRAIN_W), "pain", "optwalls", *(["fresh"] if coin in OPT_DAILY else [])]
    for n, k in enumerate(("brain", *tools)):
        # the Brain's own words start at 15 points; a tool's at a fifth of its scale
        limit = 15 if k == "brain" else 0.2
        sides, since = {}, _score_since(k)
        mine = [(r, m) for r, m in use if r[0] >= since]
        if not mine:
            out["tools"].append({"k": k, "since": since})
            continue
        up, down = (sum(m * s > 0 for _, m in mine) / len(mine) for s in (1, -1))
        for side, sign in (("buy", 1), ("sell", -1)):
            if k == "bounce" and side == "sell":
                continue  # it never speaks against buying
            got = [(r[0], m) for r, m in mine
                   if (v := r[1] if k == "brain" else r[6][n - 1]) is not None and v * sign >= limit]
            if not got:
                continue
            cases = len({t // block for t, _ in got})
            right = sum(m * sign > 0 for _, m in got) / len(got)
            usual = up if sign > 0 else down
            sides[side] = {"cases": cases, "right": right, "usual": usual, "avg": statistics.fmean(m for _, m in got),
                           "verdict": _verdict(cases, right, usual)}
        out["tools"].append({"k": k, "since": since, **sides})
    return out


def _score_since(k):
    """From when on the readings of a line in "What works" count."""
    return SETTINGS.get("brain_rules_at", 0) if k == "brain" \
        else TOOL_SINCE[{"action5m": "action", "pain": "options", "optwalls": "options", "fresh": "options"}.get(k, k)]


async def api_brain_score(request):
    """?coin&tf&h=4|24|168|race: which tools were right. race = does the old high come before a
    price DROP_STEP lower. learn = what each tool does to that, over all markets and years."""
    coin, tf = request.query.get("coin", ""), _brain_tf(request.query.get("tf"))
    rows = await _rows_of(request, coin, tf, BRAIN_LOG_KEEP)
    if request.query.get("h") == "race":
        out = await asyncio.to_thread(_race_scorecard, LIFE.get(coin) or [])
    else:
        h = {"4": 4, "168": 168}.get(request.query.get("h"), 24)
        out = await asyncio.to_thread(_brain_scorecard, coin, rows, h)
    if coin in OPT_DAILY:
        out["learn"] = {k: {f: v for f, v in d.items() if f != "mean"} for k, d in _brain_learned.items()}
    rows = [r for r in rows if r[0] >= max(SETTINGS.get("brain_rules_at", 0), time.time() - BRAIN_KEEP_DAYS * 86400)]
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
    """One per 15 minutes once a week old, one an hour once a year old, none past BRAIN_LOG_KEEP."""
    keep, last = [], None
    for r in rows:
        slot = r[0] // (3600 if r[0] < now - BRAIN_KEEP_DAYS * 86400 else 900)
        if r[0] < now - BRAIN_LOG_KEEP * 86400 or (r[0] < now - BRAIN_FINE_DAYS * 86400 and slot == last):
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
    if SETTINGS.get("brain_rules") != BRAIN_VERSION:
        SETTINGS.update(brain_rules=BRAIN_VERSION, brain_rules_at=int(time.time()))
    save_settings()  # with the times of _tool_times
    while True:
        if time.time() - learned_at > 6 * 3600:
            learned_at = time.time()
            try:
                _brain_learned.update(await asyncio.to_thread(_tool_learn, {c: list(v) for c, v in LIFE.items()}))
            except Exception as e:
                print("brain learn error", type(e).__name__, e)
        await asyncio.sleep(60 if first else 0)
        first = False
        for coin in dict.fromkeys([*OPT_DAILY, *(a["coin"] for a in SETTINGS.get("brain_alerts") or [])]):
            try:
                # low priority, and outside brain_now: its lock would make the
                # page and the alerts wait too
                for tf in BRAIN_TFS:
                    await get_candles(app["session"], coin, tf, live=False, background=True)
                r = await brain_now(app["session"], coin, max_age=20)
                if r["old"]:
                    print("brain_loop: old candles, not saved", coin)
                    continue
                try:
                    r1 = await brain_now(app["session"], coin, max_age=20, tf="1h")
                except Exception:
                    r1 = None
                more = {}
                for tf in BRAIN_MORE:  # the history of every timeframe
                    try:
                        more[tf] = await brain_now(app["session"], coin, max_age=20, tf=tf)
                    except Exception as e:
                        print("brain_loop error", coin, tf, type(e).__name__, e)
            except Exception as e:
                print("brain_loop error", coin, type(e).__name__, e)
                continue
            rows = list(BRAIN.get(coin, []))  # a copy: another thread may be reading
            rows.append([r["t"], r["score"], r["state"], *[_turned(p["k"], p["v"]) for p in r["parts"] if p["k"] not in ("trend", "action", "bounce", "sessions")], round(r["px"], 6),
                         r1 and r1["state"], *_saved_odds(r), *_saved_odds(r1), *r["action"],
                         next(p["v"] for p in r["parts"] if p["k"] == "bounce"),
                         next((p["split"]["v"] for p in r["parts"] if p.get("split")), None),
                         next(p["v"] for p in r["parts"] if p["k"] == "sessions"),
                         next((p["fresh"]["v"] for p in r["parts"] if p.get("fresh")), None),
                         [more[tf]["state"] if tf in more else None for tf in BRAIN_MORE],
                         [v["under"] if v else None for v in (r, r1, *(more.get(tf) for tf in BRAIN_MORE))]])
            BRAIN[coin] = _brain_thin(rows, time.time())
            try:
                await asyncio.to_thread(_brain_log_write, coin, r["t"], {
                    "why": {p["k"]: p["txt"] for p in r["parts"][1:]}
                    | {"pain": p["split"]["txt"] for p in r["parts"] if p.get("split")},
                    "trend": {"4h": r["parts"][0]["txt"], "1h": r1 and r1["parts"][0]["txt"], **{tf: v["parts"][0]["txt"] for tf, v in more.items()}},
                    "rules": BRAIN_RULES, "points": list(BRAIN_W.values()), "row": rows[-1]})
            except Exception as e:
                print("brain log error", coin, type(e).__name__, e)
        try:
            text = json.dumps(BRAIN, separators=(",", ":"))
            await asyncio.to_thread(write_text_safe, BRAIN_FILE, text)
        except Exception as e:
            print("brain_loop error", type(e).__name__, e)
        await life_step(app["session"])
        await asyncio.sleep(BRAIN_EVERY)


# ---------- 🎓 The Brain's memory for life ----------
# One row per finished 4h candle of SPX and NDX, for ever: [time it closed, price, highest, lowest,
# the old high to reach then, the reading of each tool in the order of BRAIN_W0 as saved (_life_v turns it), max pain, fresh walls,
# candles under the average]. The
# readings are the Brain's first ones after the close, None when the app wasn't running.
#
# The learning asks the owner's question of these rows: does the old high come first, or a
# price DROP_STEP lower? Distance alone says how often (_race_fair). A tool has an effect when
# the old high wins more often, or less often, after a high reading than after a low one. It
# starts from what the years 2005 to 2026 say (TOOL_PAST), so it isn't blind at the start.
LIFE_FILE = STATE_DIR / "brain_life.json"
LIFE = read_state(LIFE_FILE, dict, {})  # coin -> rows
LIFE_LATE = 1800          # a reading counts for a candle that closed at most this long before
# tool -> (effect, its error, years of data): what a reading 1 higher did to the race, in
# standard units (0.1 = 5 points of chance when both sides are as likely). Every 4h close of
# SPX and NDX, 2005 to 2026, options from 2008. The others have no old data.
TOOL_PAST = {"trend": (-0.027, 0.053, 21.9), "options": (-0.035, 0.039, 18.0),
             "bounce": (0.053, 0.041, 21.9), "sessions": (0.005, 0.033, 21.9)}
TOOL_BLOCK = 14 * 86400   # readings within two weeks belong together
TOOL_BLOCKS = 8           # so many two-week blocks before new readings count
TOOL_USEFUL = 0.10        # an effect smaller than this isn't worth a place in the chance
TOOL_PRIOR = 0.15         # effects are made smaller by how unsure they are


def _tool_bar(days):
    """Errors that an effect must be away from zero to count. It rises a little with the days,
    because the question is asked again and again and luck gets more tries: with this bar
    4 of 100 invented Brains with nine useless tools believed one of them within 20 years, with a
    fixed bar of 3 it was 41."""
    return math.sqrt(12.25 + math.log(max(days, 60) / 60))


def _life_rows(read, cs, since, now):
    """New rows for the finished candles after `since`."""
    out, times, sec = [], [r[0] for r in read], _TF_SEC["4h"]
    for c in cs:
        end = c["t"] // 1000 + sec
        if end <= since:
            continue
        i = bisect.bisect_left(times, end)
        r = read[i] if i < len(times) and times[i] - end <= LIFE_LATE else None
        if r is None and now - end <= LIFE_LATE:
            break  # its reading is still to come
        out.append([end, r[7] if r else c["c"], c["h"], c["l"], r[10] if r and len(r) > 10 else None,
                    *(_row_saved(r, "4h") if r else [None] * len(BRAIN_W0)), r[20] if r and len(r) > 20 else None,
                    r[22] if r and len(r) > 22 else None, _row_under(r, "4h") if r else None])
    return out


async def life_step(session):
    """Add the candles that finished since the last look, and save the candles for the reserve."""
    changed = False
    for coin in OPT_DAILY:
        try:
            rows, read = LIFE.get(coin) or [], BRAIN.get(coin) or []
            if not rows and not read:
                continue
            since = rows[-1][0] if rows else read[0][0] - _TF_SEC["4h"]
            cs = closed_only(await get_candles(session, coin, "4h", live=False, background=True))
            if cs and cs[0]["t"] // 1000 > since:  # the app was off for a long time
                cs = await _long_4h(session, coin, since)
            new = _life_rows(read, cs, since, time.time())
            if new:
                LIFE[coin], changed = rows + new, True
        except Exception as e:
            print("life error", coin, type(e).__name__, e)
    try:
        if changed:
            text = json.dumps(LIFE, separators=(",", ":"))
            await asyncio.to_thread(write_text_safe, LIFE_FILE, text)
        await candles_save()
    except Exception as e:
        print("life save error", type(e).__name__, e)


def _life_v(r, n):
    """The reading of tool n of a row. Bounce was made for downtrends: outside it counts as 0."""
    v = _turned(list(BRAIN_W0)[n], r[5 + n])
    return 0.0 if v is not None and n == list(BRAIN_W0).index("bounce") and (r[5] or 0) < 0.6 else v


def _races(rows):
    """[(row, chance by distance, old high first 1 or 0, when it was decided)]. Both in one candle:
    nobody knows which came first, so the lower price counts."""
    out = []
    for i, r in enumerate(rows):
        goal, low = r[4], r[1] * (1 - DROP_STEP)
        if not goal or goal <= r[1] * 1.003:
            continue
        for q in rows[i + 1:]:
            if q[3] <= low or q[2] >= goal:
                out.append((r, _race_fair(r[1], goal), int(q[3] > low), q[0]))
                break
    return out


def _separate(spans):
    """How many races there are when those that overlap count as one."""
    n = last = 0
    for t, end in spans:
        if t >= last:
            n, last = n + 1, end
    return n


def _tool_learn(life):
    """{tool: {state, eff, mean, past, now, all, more}}. eff = the effect used in the chances, 0
    until it is sure (_tool_bar), and then smaller than measured. state: "on" = counts, "none" =
    answered, no useful effect, "open" = not known yet, more = years until it probably is,
    "early" = too few readings. past/now/all = [effect, error, years or days, races]."""
    data, out, spread = {c: _races(life.get(c) or []) for c in OPT_DAILY}, {}, {}
    for n, tool in enumerate(BRAIN_W0):
        pts, means, cases, days = [], {}, 0, set()
        for coin, races in data.items():
            mine = [(v, (won - f) / math.sqrt(f * (1 - f)), r[0], end) for r, f, won, end in races
                    if r[0] >= TOOL_SINCE[tool] and (v := _life_v(r, n)) is not None]
            if len(mine) < 2:
                continue
            means[coin], my = statistics.fmean(m[0] for m in mine), statistics.fmean(m[1] for m in mine)
            pts += [(v - means[coin], y - my, t // TOOL_BLOCK) for v, y, t, _ in mine]
            cases += _separate((t, end) for _, _, t, end in mine)
            days |= {t // 86400 for _, _, t, _ in mine}
        now, sxx, blocks = None, sum(x * x for x, _, _ in pts), {g for _, _, g in pts}
        if len(blocks) >= TOOL_BLOCKS and sxx > 1e-6 * len(pts):
            b, sums = sum(x * y for x, y, _ in pts) / sxx, dict.fromkeys(blocks, 0.0)
            for x, y, g in pts:
                sums[g] += x * (y - b * x)
            m = len(blocks)
            # With few blocks luck looks like proof, so the error is made bigger: on real races
            # with invented readings 1 of 100 useless tools was then believed within a year.
            now = [b, math.sqrt(sum(s * s for s in sums.values()) * m / (m - 1)) / sxx * (1 + TOOL_BLOCKS / m)]
            spread[tool] = math.sqrt(sxx / len(pts))
        past = TOOL_PAST.get(tool)
        both = [x for x in (past, now) if x]
        d = out[tool] = {"state": "early", "eff": 0.0, "mean": means, "past": past, "days": len(days), "races": cases,
                         "now": now, "all": None, "more": None, "weeks": max(0, TOOL_BLOCKS - len(blocks)) * 2}
        if not both:
            continue
        weight = sum(1 / x[1] ** 2 for x in both)
        eff, err = sum(x[0] / x[1] ** 2 for x in both) / weight, weight ** -0.5
        d["all"], bar = [eff, err], _tool_bar(len(days))
        if now and abs(eff) >= bar * err:
            d["state"], d["eff"] = "on", eff * TOOL_PRIOR ** 2 / (TOOL_PRIOR ** 2 + err ** 2)
        elif abs(eff) + 2 * err <= TOOL_USEFUL:
            d["state"] = "none"
        else:
            years = (past[2] if past else 0) + (len(days) / 365 if now else 0)
            d["state"], d["more"] = "open", years * ((err / max(TOOL_USEFUL / 2 - abs(eff) / 2, abs(eff) / bar)) ** 2 - 1)
    on = [k for k, d in out.items() if d["eff"]]
    if len(on) > 1:  # tools that say the same thing share one effect instead of counting twice
        cols = {k: list(BRAIN_W0).index(k) for k in on}
        rows = [(c, [_life_v(r, n) for n in cols.values()]) for c, races in data.items() for r, *_ in races]
        rows = [[(x - out[k]["mean"][c]) / spread[k] for k, x in zip(on, v)] for c, v in rows
                if all(x is not None and c in out[k]["mean"] for k, x in zip(on, v))]
        if len(rows) > 100:
            same = [[sum(r[i] * r[j] for r in rows) / len(rows) + 0.05 * (i == j) for j in range(len(on))] for i in range(len(on))]
            for k, x in zip(on, _solve(same, [out[k]["eff"] * spread[k] for k in on])):
                out[k]["eff"] = x / spread[k]
    return out


def _race_scorecard(rows):
    """Like _brain_scorecard, for the owner's question: how often did the old high come first after
    a tool spoke for buying (or against it), next to what is usual: what the distance alone says,
    corrected by how the market itself went against it in the same time. Without that a rising
    market made useless tools look good (4 of 100 verdicts after a year, with it under 1)."""
    races, keys = _races(rows), list(BRAIN_W0)
    out = {"readings": len(races), "days": len({r[0] // 86400 for r, *_ in races}), "need": BRAIN_SCORE_MIN, "tools": []}
    if not races:
        return out
    out |= {"up": statistics.fmean(won for _, _, won, _ in races), "fair": statistics.fmean(_race_chance(f) for _, f, _, _ in races)}

    def value(r, k):
        if k == "brain":
            return sum(p or 0 for p in _row_points([_turned(t, r[5 + n]) for n, t in enumerate(keys)], r[15] if len(r) > 15 else None)) \
                if any(v is not None for v in r[5:13]) else None
        if k in ("pain", "optwalls"):
            return None if r[13] is None or r[6] is None else r[13] if k == "pain" else r[6] - r[13]
        if k == "fresh":
            return r[14] if len(r) > 14 else None
        return _turned(k, r[5 + keys.index("action" if k == "action5m" else k)])
    for k in ("brain", *(t if t != "action" else "action5m" for t in keys), "pain", "optwalls", "fresh"):
        limit, since, sides = 15 if k == "brain" else 0.2, _score_since(k), {}
        mine = [x for x in races if x[0][0] >= since]
        went = statistics.fmean(won - _race_chance(f) for _, f, won, _ in mine) if mine else 0
        for side, sign in (("buy", 1), ("sell", -1)):
            if k == "bounce" and side == "sell":
                continue
            got = [(f, won, r[0], end) for r, f, won, end in mine if (v := value(r, k)) is not None and v * sign >= limit]
            if not got:
                continue
            cases = _separate((t, end) for _, _, t, end in got)
            right = statistics.fmean(won if sign > 0 else 1 - won for _, won, _, _ in got)
            usual = min(1, max(0, statistics.fmean(_race_chance(f) for f, *_ in got) + went))
            usual = usual if sign > 0 else 1 - usual
            sides[side] = {"cases": cases, "right": right, "usual": usual, "avg": None, "verdict": _verdict(cases, right, usual)}
        out["tools"].append({"k": k, "since": since, **sides})
    return out


# ---------- 🪂 The reserve ----------
# When Hyperliquid doesn't answer after a restart, the Brain works with the candles it saved
# last, and says since when. Prices, the 4h signal, the old highs and the usual days need
# nothing else. No alert is sent and no reading is saved from it.
CANDLES_FILE = STATE_DIR / "candles.json"
CANDLES_SAVE = {"5m": 400, "1h": 1500, "4h": 400, "1d": 1000}  # how many of the newest
_candles_saved = [0.0]


def _candles_load():
    try:
        d = json.loads(CANDLES_FILE.read_text())
        for key, (t, rows) in d.items():
            coin, tf = key.split("|")
            if tf in CANDLES_SAVE and rows and time.time() - 7 * 86400 < t <= time.time():
                _candles_cache.setdefault((coin, tf), (t, [dict(zip(("t", "o", "h", "l", "c", "v", "done"), r)) for r in rows]))
    except FileNotFoundError:
        pass
    except Exception as e:  # only a reserve: the app starts all the same
        print("saved candles unreadable", type(e).__name__, e)


async def candles_save():
    """Twice an hour."""
    if time.time() - _candles_saved[0] < 1800:
        return
    _candles_saved[0] = time.time()
    d = {f"{coin}|{tf}": [ent[0], [[c[f] for f in ("t", "o", "h", "l", "c", "v", "done")] for c in ent[1][-n:]]]
         for coin in OPT_DAILY for tf, n in CANDLES_SAVE.items() if (ent := _candles_cache.get((coin, tf))) and ent[1]}
    if d:
        await asyncio.to_thread(write_text_safe, CANDLES_FILE, json.dumps(d, separators=(",", ":")))


def _last_price(coin):
    """(price, when it was seen) from the newest candle there is. Raises when there is none."""
    got = [(min(t, rows[-1]["t"] / 1000 + _TF_SEC[tf]), rows[-1]["c"])
           for (c, tf), (t, rows) in _candles_cache.items() if c == coin and tf in _TF_SEC and rows]
    if not got:
        raise RuntimeError("no price")
    t, px = max(got)
    return px, int(t)


_candles_load()


# ---------- 😨 Fear and futures from a second source ----------
# Free from Yahoo, about 15 minutes late. VIX (for SPX) and VXN (for NDX) say how nervous the
# market is today: a reserve when there is no option data, a second opinion on days when it
# moved a lot since the last option day, and a sign for falls that are open for a month. ES and
# NQ futures are the second pilot: the 4h signal counted once more from other prices.
# When Yahoo doesn't answer, these lines are missing and nothing else changes.
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/"
# index and how many times it is as high as the volatility of the options near the price, x 100
FEAR = {"xyz:SP500": ("^VIX", 122), "xyz:XYZ100": ("^VXN", 114)}
FEAR_EVERY = 900
FEAR_OLD = 5 * 86400      # older values aren't used; a long weekend has almost 4 days
FEAR_MOVE = 0.10          # so much must it have moved since the option day (as a logarithm)
FEAR_FILE = STATE_DIR / "fear.json"
FEARS = read_state(FEAR_FILE, dict, {})  # coin -> {t, now, days: [[day, close], ...]}


async def yahoo(session, symbol, span, step):
    """(what Yahoo says about it, [[time, open, high, low, close], ...]). Raises."""
    url = URL(YAHOO + quote(symbol, safe=""), encoded=True)
    async with session.get(url.update_query(range=span, interval=step), headers={"User-Agent": "Mozilla/5.0"}) as r:
        if r.status != 200:
            raise RuntimeError(f"Yahoo answered {r.status}")
        d = (await r.json(content_type=None))["chart"]["result"][0]
    q = d["indicators"]["quote"][0]
    return d["meta"], [list(x) for x in zip(d.get("timestamp") or [], q["open"], q["high"], q["low"], q["close"]) if None not in x]


async def fear_step(session, coin):
    meta, rows = await yahoo(session, FEAR[coin][0], "2y", "1d")
    now, t = _f(meta.get("regularMarketPrice")), meta.get("regularMarketTime")
    if not now or not t or not 5 <= now <= 200 or len(rows) < 100:
        raise RuntimeError("unexpected fear data")
    days = {dt.datetime.fromtimestamp(r[0] + meta.get("gmtoffset", -18000), dt.timezone.utc).date().isoformat(): round(r[4], 2) for r in rows}
    FEARS[coin] = {"t": int(t), "now": round(now, 2), "days": sorted(days.items())}


def fear_now(coin):
    """{name, now, mid: the middle of the last year, t} or None when unknown or old."""
    d = FEARS.get(coin)
    if coin not in FEAR or not d or time.time() - d["t"] > FEAR_OLD:
        return None
    return {"name": FEAR[coin][0][1:], "now": d["now"], "mid": statistics.median(v for _, v in d["days"][-252:]), "t": d["t"]}


def fear_moved(coin, day):
    """How many times as high it is now as at the close of the option day; None when it moved less
    than FEAR_MOVE. With it the chance of a lower price was a little better on such days, on
    others not."""
    d = FEARS.get(coin)
    was = dict(d["days"]).get(day) if d and fear_now(coin) else None
    if not was or dt.datetime.fromtimestamp(d["t"] - 5 * 3600, dt.timezone.utc).date().isoformat() <= day:
        return None
    return d["now"] / was if abs(math.log(d["now"] / was)) > FEAR_MOVE else None


PILOT_OF = {"xyz:SP500": "ES=F", "xyz:XYZ100": "NQ=F"}
# In 2026 both counts gave the same signal in 95 of 100 candles. They usually differ by 1, and
# where the signals differ it lasts a day or two at the edge of the limit. Only more is news.
PILOT_FAR, PILOT_LONG = 14, 12   # candles apart in the count; candles in a row
PILOT = {}   # coin -> {t, hl: count, fut: count, apart: candles in a row, warn}


def _under_counts(cs, ema_len=50, lookback=50):
    """{close time: how many of the last 50 candles closed under the average}."""
    closes, sec = [c["c"] for c in cs], _TF_SEC["4h"]
    below = [e is not None and c < e for c, e in zip(closes, _ema_series(closes, ema_len))]
    return {cs[i]["t"] // 1000 + sec: sum(below[i - lookback + 1:i + 1]) for i in range(ema_len + lookback, len(cs))}


def _pilot_candles(rows, now):
    """4h candles of UTC from hourly ones. While the futures market is closed price stands still."""
    sec, slots = _TF_SEC["4h"], {}
    for t, _, _, _, c in rows:
        slots[t // sec * sec] = c
    out, last = [], None
    for t in range(min(slots), int(now // sec) * sec, sec):
        last = slots.get(t, last)
        out.append({"t": t * 1000, "c": last})
    return out


async def pilot_step(session, coin):
    now = time.time()
    _, rows = await yahoo(session, PILOT_OF[coin], "60d", "1h")
    if not rows or now - rows[-1][0] > 5 * 3600 and not _quiet_time(now):
        raise RuntimeError("no new futures prices")
    fut = _under_counts(_pilot_candles(rows, now))
    own = _under_counts(closed_only(await get_candles(session, coin, "4h", live=False, background=True)))
    ends = sorted(set(fut) & set(own))
    if not ends or now - ends[-1] > 2 * _TF_SEC["4h"]:
        raise RuntimeError("nothing to compare")
    need = _down_limit()
    apart = next((n for n, t in enumerate(reversed(ends)) if (fut[t] >= need) == (own[t] >= need)), len(ends))
    a, b = own[ends[-1]], fut[ends[-1]]
    PILOT[coin] = {"t": ends[-1], "hl": a, "fut": b, "need": need, "apart": apart,
                   "warn": apart > 0 and (abs(a - b) >= PILOT_FAR or apart >= PILOT_LONG)}


async def second_loop(app):
    """Fear every 15 minutes (every hour while the market is closed), the second pilot 20 minutes
    after every 4h close."""
    session, done = app["session"], {}
    await asyncio.sleep(30)
    while True:
        now, saved = time.time(), False
        for coin in OPT_DAILY:
            for job, slot in ((fear_step, now // (3600 if _quiet_time(now) else FEAR_EVERY)), (pilot_step, (now - 1200) // _TF_SEC["4h"])):
                if done.get((job, coin)) == slot:
                    continue
                try:
                    await job(session, coin)
                    done[job, coin], saved = slot, saved or job is fear_step
                except Exception as e:  # again in 5 minutes
                    print("second source", job.__name__, coin, type(e).__name__, e)
                    if job is pilot_step and PILOT.get(coin) and now - PILOT[coin]["t"] > 3 * _TF_SEC["4h"]:
                        del PILOT[coin]
                await asyncio.sleep(2)
        if saved:
            try:
                await asyncio.to_thread(write_text_safe, FEAR_FILE, json.dumps(FEARS, separators=(",", ":")))
            except Exception as e:
                print("fear save error", type(e).__name__, e)
        await asyncio.sleep(300)


# ---------- 🎫 Downtrend tickets: one record per 4h downtrend ----------
# At the start of every 4h downtrend on SPX and NDX the Brain's reading is written down
# and never changed. Each has its own old high, also when it starts while price isn't back
# from an earlier one. The result is filled in as it happens: days back to the old
# high, buys with an add every DROP_STEP lower, lowest price. A ticket is
#   {id, coin, start, price, target, p14, add, buys, low, add_at, end, upto, past, hl, read,
#    iv, top, top_end, low_at, over, half, plan}
# start = close of the 4h candle that started it, price = that close, target = highest
# price of the 10 days before, p14 = chance to be back within 2 weeks, add = chance of
# DROP_STEP lower within a week, buys = with the first one, add_at/end = time of the
# first add and of the return, upto = last candle counted, hl = prices are Hyperliquid's,
# read = {t, px, score, label, parts: [[tool, reading, points, words]], split: walls and
# max pain apart, points, rules}. A break shorter than JOIN_BREAK candles neither ends a
# downtrend nor starts a new ticket.
# p14, add, iv and read are None when the app wasn't running at the start.
# The rest are the steps of the fall, times that stay None until it happened: low_at = the
# lowest price so far, over = the 4h downtrend ended, half = half of the way from the lowest
# price to the old high was done, plan = the planned profit was there (_plan_price). A new low
# undoes half, a new buy undoes plan. plan1 = the planned profit was there for the first time,
# which stays; without a lower buy it is the old high itself. top = [price, time] of the real top when it is over
# 0.3% above the old high, else None; top_end = price was back there. iv = option volatility
# at the start. The word slow or not slow is about the real top (_ticket_speed).
TICKETS_FILE = STATE_DIR / "tickets.json"
TICKET_EVERY = 300
TICKET_LATE = 4 * 3600   # later than this, the tools no longer show the start
TICKETS_V = 4
PAST_UNTIL = 1798358400   # 27 December 2026, 08:00 UTC: the past ones end here
PAST_HL = 1790812800      # from October 2026 on they are Hyperliquid's own candles
# Every 4h downtrend since 2005 with its old high and the steps of its fall, made with
# _ticket_follow and _real_top: index prices from 1-minute files to July 2024, then ES and NQ
# futures, then Hyperliquid. Volatility from VIX and VXN of the day before. PAST_GAPS are
# missing: the files begin in January 2005 and have errors from February to August 2023.
# (market, start, price, target, volatility, buys, lowest price, then days from the start to: the
# first add, the target, the lowest price, the end of the downtrend, the way half back, the
# planned profit and its first time; then the real top if it is higher, its days before the
# start, days to it)
PAST_GAPS = (("2005-01-01", "2005-01-19"), ("2023-02-10", "2023-09-01"))
PAST_TICKETS = (
    ('N', 1109160000, 1495.2, 1561.8, 0.16667, 3, 1393.3, 28.17, 98.17, 65.17, 3.67, 79.17, 79.33, 79.33, None, None, None),
    ('S', 1109160000, 1182.8, 1212.3, 0.1077, 1, 1182.6, None, 2.5, 0.17, None, 1.33, None, 2.5, None, None, None),
    ('S', 1110931200, 1197.9, 1229.3, 0.10779, 3, 1133.2, 7.0, 120.5, 33.33, 16.67, 63.67, 51.67, 51.67, None, None, None),
    ('N', 1110960000, 1507.8, 1553.9, 0.16386, 4, 1393.3, 6.67, 75.33, 44.33, 16.17, 58.33, 51.33, 51.33, None, None, None),
    ('S', 1113624000, 1141, 1192.3, 0.14541, 1, 1133.2, None, 37.5, 2.17, 7.5, 9.5, None, 37.5, 1229.3, 39.5, 89.33),
    ('N', 1113796800, 1401.8, 1505, 0.19167, 1, 1393.3, None, 30.67, 11.5, 15.67, 16.67, None, 30.67, None, None, None),
    ('N', 1118376000, 1535.3, 1575.2, 0.13395, 3, 1456.9, 17.67, 34.5, 27.33, 8.33, 28.67, 28.0, 28.0, None, None, None),
    ('N', 1120032000, 1507.2, 1550.7, 0.13018, 2, 1456.9, 8.17, 13.17, 8.17, 9.5, 8.5, 8.83, 8.83, None, None, None),
    ('S', 1120233600, 1194.4, 1221.2, 0.09869, 1, 1167.8, None, 10.0, 5.83, 4.33, 6.17, None, 10.0, None, None, None),
    ('S', 1120752000, 1191.5, 1207.6, 0.10057, 1, 1190.5, None, 1.17, 0.17, 0.67, 0.33, None, 1.17, 1221.2, 15.17, 4.0),
    ('N', 1123732800, 1592, 1629.9, 0.13746, 2, 1515, 17.83, 85.5, 63.67, 21.67, 69.83, 26.5, 26.5, None, None, None),
    ('S', 1124409600, 1220, 1243.6, 0.11, 1, 1193.2, None, 24.0, 10.0, 14.17, 12.83, None, 24.0, None, None, None),
    ('N', 1127620800, 1574.1, 1606.5, 0.13298, 1, 1561, None, 7.83, 4.5, 6.0, 4.67, None, 7.83, 1620.2, 11.5, 39.5),
    ('S', 1127707200, 1220.4, 1239.5, 0.10623, 2, 1168.3, 10.67, 52.67, 17.67, 4.83, 30.5, 37.67, 37.67, 1244.3, 14.33, 52.83),
    ('N', 1128960000, 1554, 1619.8, 0.14579, 2, 1515, 3.17, 24.0, 3.17, 10.0, 9.17, 9.17, 9.17, None, None, None),
    ('S', 1128960000, 1191.5, 1234.7, 0.11959, 1, 1168.3, None, 32.17, 3.17, 14.17, 15.0, None, 32.17, 1244.3, 28.83, 38.33),
    ('N', 1135238400, 1669.9, 1713.2, 0.12254, 1, 1633.8, None, 15.33, 12.33, 3.17, 12.5, None, 15.33, None, None, None),
    ('N', 1136217600, 1641.6, 1696.1, 0.12509, 1, 1633.8, None, 2.17, 1.0, None, 1.17, None, 2.17, 1717.7, 27.0, 4.0),
    ('S', 1136217600, 1247.2, 1275.1, 0.09893, 1, 1246.2, None, 2.17, 1.0, None, 1.17, None, 2.17, None, None, None),
    ('N', 1138017600, 1677.9, 1753.7, 0.17061, 6, 1445.5, 45.5, 288.17, 176.33, 5.83, 225.17, 220.17, 51.5, 1762.3, 11.83, 290.17),
    ('S', 1138017600, 1262.6, 1290.8, 0.11934, 1, 1253, None, 29.0, 16.0, 5.33, 17.17, None, 29.0, 1296.1, 11.83, 35.17),
    ('N', 1139328000, 1654.7, 1722, 0.15456, 1, 1617.3, None, 55.0, 30.33, 9.5, 35.17, None, 55.0, 1762.3, 27.0, 275.0),
    ('S', 1139328000, 1259.5, 1288.3, 0.10689, 1, 1253, None, 9.33, 0.83, 5.0, 2.0, None, 9.33, None, None, None),
    ('S', 1141833600, 1274.8, 1298.4, 0.10377, 1, 1268.1, None, 6.33, 0.17, 4.17, 2.17, None, 6.33, None, None, None),
    ('N', 1142006400, 1655.4, 1707.7, 0.15605, 1, 1642, None, 11.17, 0.33, 6.17, 4.17, None, 11.17, None, None, None),
    ('S', 1144944000, 1290.2, 1315.8, 0.10459, 1, 1279.9, None, 7.0, 4.17, None, 5.0, None, 7.0, None, None, None),
    ('N', 1145232000, 1712.2, 1751.5, 0.14333, 7, 1445.5, 24.67, 204.67, 92.83, 3.67, 141.67, 137.67, 137.67, None, None, None),
    ('N', 1146196800, 1709.7, 1742.2, 0.13342, 7, 1445.5, 13.5, 181.67, 81.67, 8.83, 126.5, 125.5, 125.5, 1751.5, 20.67, 193.5),
    ('N', 1147780800, 1631.2, 1720.3, 0.15825, 5, 1445.5, 2.33, 149.5, 63.33, 11.67, 93.33, 92.33, 45.17, None, None, None),
    ('S', 1147867200, 1293.4, 1326.5, 0.10943, 3, 1218.5, 1.33, 121.17, 28.17, 10.5, 43.33, 43.33, 43.33, None, None, None),
    ('N', 1150041600, 1549.7, 1632.2, 0.20368, 3, 1445.5, 3.0, 96.0, 37.17, 6.33, 66.0, 66.0, 4.17, None, None, None),
    ('S', 1150041600, 1250, 1292.4, 0.14852, 2, 1218.5, 3.0, 54.0, 3.0, 6.5, 4.17, 4.17, 4.17, None, None, None),
    ('N', 1151438400, 1526.6, 1584.8, 0.18272, 1, 1519.4, None, 2.17, 0.83, None, 1.83, None, 2.17, 1613.3, 25.0, 77.0),
    ('N', 1152619200, 1518.5, 1586.5, 0.18263, 2, 1445.5, 2.17, 51.17, 7.33, 14.33, 20.17, 35.33, 35.33, None, None, None),
    ('S', 1152907200, 1235.4, 1281.2, 0.14582, 1, 1223.9, None, 18.83, 4.0, 10.17, 4.83, None, 18.83, None, None, None),
    ('N', 1155470400, 1488.4, 1529.8, 0.17596, 1, 1488.4, None, 2.33, 0.0, None, 1.17, None, 2.33, None, None, None),
    ('S', 1155628800, 1270.6, 1283.6, 0.11689, 1, 1269.1, None, 0.5, 0.17, 0.5, 0.33, None, 0.5, 1292.4, 10.83, 1.5),
    ('S', 1158062400, 1298.1, 1315.3, 0.10648, 1, 1297.9, None, 1.17, 0.17, None, 0.33, None, 1.17, None, None, None),
    ('N', 1162656000, 1705.5, 1746.3, 0.15114, 1, 1704.7, None, 3.0, 1.33, 2.33, 2.0, None, 3.0, None, None, None),
    ('N', 1165161600, 1779.6, 1824.7, 0.14561, 1, 1767.1, None, 12.0, 5.0, 3.17, 5.17, None, 12.0, None, None, None),
    ('N', 1166976000, 1745, 1825.7, 0.15088, 1, 1731.2, None, 18.0, 10.17, 10.33, 11.0, None, 18.0, None, None, None),
    ('S', 1168056000, 1407, 1430.3, 0.09951, 1, 1403.6, None, 6.67, 4.33, 6.17, 4.83, None, 6.67, None, None, None),
    ('N', 1169568000, 1781.8, 1853.4, 0.15482, 2, 1702.4, 37.0, 87.0, 40.67, 10.33, 56.83, 57.17, 57.17, None, None, None),
    ('S', 1170144000, 1419.7, 1440.5, 0.09385, 1, 1419.7, None, 1.67, 0.0, 1.0, 1.5, None, 1.67, None, None, None),
    ('S', 1172793600, 1403.3, 1461.7, 0.12967, 2, 1363.5, 4.0, 45.67, 12.83, 8.5, 18.83, 19.5, 19.5, None, None, None),
    ('N', 1173009600, 1723.3, 1852.1, 0.20754, 1, 1702.4, None, 47.17, 0.83, 8.67, 17.0, None, 47.17, None, None, None),
    ('N', 1175544000, 1775, 1804.9, 0.16, 1, 1773.5, None, 2.0, 0.17, None, 0.83, None, 2.0, 1812.7, 11.33, 3.0),
    ('S', 1181620800, 1508.6, 1541.2, 0.12057, 1, 1479.7, None, 30.67, 15.5, 4.0, 16.67, None, 30.67, None, None, None),
    ('N', 1181664000, 1901.3, 1937.4, 0.14289, 1, 1887.7, None, 3.0, 0.83, None, 1.17, None, 3.0, None, None, None),
    ('S', 1182873600, 1505.2, 1540.4, 0.13648, 1, 1479.7, None, 16.17, 1.0, 7.17, 2.0, None, 16.17, None, None, None),
    ('N', 1182960000, 1912.7, 1950.4, 0.17184, 1, 1912.7, None, 5.0, 0.0, 1.5, 0.17, None, 5.0, None, None, None),
    ('S', 1185480000, 1484.7, 1555.7, 0.14836, 4, 1369.8, 5.33, 70.83, 21.0, 12.67, 21.83, 21.83, 13.0, None, None, None),
    ('N', 1185782400, 1961.4, 2048, 0.20333, 4, 1805.2, 2.17, 51.33, 17.5, 9.33, 23.33, 22.33, 9.33, 2060.2, 10.67, 56.33),
    ('N', 1187208000, 1866.4, 1994.7, 0.21904, 2, 1805.2, 1.0, 19.83, 1.0, 7.5, 5.83, 5.83, 5.83, 2060.2, 27.17, 39.83),
    ('S', 1187236800, 1396.1, 1503.9, 0.25139, 1, 1369.8, None, 33.67, 0.67, 3.5, 1.5, None, 33.67, 1556.2, 30.67, 50.5),
    ('S', 1192968000, 1498.3, 1578.5, 0.1882, 33, 666.3, 18.33, 1998.17, 502.5, 6.5, 793.83, 641.17, 40.17, None, None, None),
    ('S', 1194451200, 1500.7, 1552.7, 0.17533, 33, 666.3, 0.33, 1948.0, 485.33, 22.67, 740.0, 624.0, 22.5, None, None, None),
    ('N', 1194840000, 2011.5, 2224, 0.28526, 27, 1016.1, 53.83, 1126.83, 375.67, 17.5, 626.5, 539.67, 142.5, 2242.1, 11.17, 1148.5),
    ('S', 1197907200, 1462.6, 1525.7, 0.19074, 32, 666.3, 18.0, 1891.0, 445.33, 5.83, 668.17, 584.0, 39.0, None, None, None),
    ('N', 1197921600, 2026.7, 2148.6, 0.22728, 28, 1016.1, 18.0, 1050.83, 340.0, 5.33, 583.83, 499.83, 45.67, None, None, None),
    ('S', 1199304000, 1445.3, 1501.2, 0.18443, 31, 666.3, 4.83, 1849.0, 429.17, 26.33, 650.17, 567.83, 22.83, None, None, None),
    ('N', 1199361600, 2045.8, 2144.2, 0.23807, 28, 1016.1, 1.17, 1033.17, 323.33, 29.33, 567.17, 487.33, 89.33, None, None, None),
    ('N', 1202659200, 1769.4, 1866.6, 0.26386, 3, 1666.8, 22.17, 52.0, 29.33, 3.67, 33.0, 30.83, 30.83, 2144.2, 45.17, 995.0),
    ('S', 1202731200, 1325.3, 1395.1, 0.22959, 3, 1252.6, 25.17, 67.33, 34.67, 3.33, 36.33, 36.33, 36.33, None, None, None),
    ('N', 1203724800, 1776.3, 1823.4, 0.2307, 3, 1666.8, 9.33, 31.83, 17.0, 2.33, 18.0, 18.0, 18.0, 2144.2, 57.5, 982.67),
    ('S', 1204747200, 1328.9, 1387.3, 0.20918, 3, 1252.6, 1.83, 33.0, 11.33, 13.5, 13.0, 13.0, 13.0, None, None, None),
    ('N', 1204819200, 1750.9, 1807.6, 0.2414, 2, 1666.8, 0.83, 18.0, 4.33, 12.0, 5.17, 5.83, 5.83, 1981.8, 58.17, 56.5),
    ('N', 1208318400, 1814, 1887.8, 0.24088, 1, 1809.5, None, 2.5, 0.33, 1.5, 0.67, None, 2.5, None, None, None),
    ('S', 1208318400, 1341.7, 1387.5, 0.18672, 1, 1336.2, None, 2.33, 0.33, 2.17, 0.67, None, 2.33, None, None, None),
    ('N', 1211803200, 1961.7, 2051.5, 0.20491, 1, 1954.8, None, 10.33, 1.0, 3.67, 2.17, None, 10.33, None, None, None),
    ('S', 1211817600, 1374.3, 1440.1, 0.16025, 29, 666.3, 16.0, 1569.83, 284.33, 4.33, 477.0, 371.0, 77.0, None, None, None),
    ('S', 1212984000, 1362, 1410, 0.19311, 29, 666.3, 11.5, 1379.67, 270.83, 39.83, 442.5, 357.17, 63.5, 1440.1, 20.5, 1556.33),
    ('N', 1213128000, 1973.2, 2061.1, 0.23421, 27, 1016.1, 1.0, 854.83, 164.0, 9.5, 404.67, 323.0, 6.0, None, None, None),
    ('N', 1214366400, 1904.5, 1995.5, 0.24684, 25, 1016.1, 1.67, 655.83, 149.67, 19.33, 345.5, 308.5, 22.33, 2061.1, 19.0, 840.5),
    ('N', 1216166400, 1801.8, 1869.9, 0.28956, 1, 1779.4, None, 15.67, 0.5, 0.67, 0.83, None, 15.67, 2061.1, 39.83, 819.67),
    ('N', 1219795200, 1887.9, 1972.6, 0.21079, 25, 1016.1, 7.5, 575.67, 86.83, 1.67, 279.67, 240.67, 23.67, None, None, None),
    ('N', 1220169600, 1873.7, 1938.3, 0.2107, 25, 1016.1, 3.33, 563.33, 82.5, 19.0, 274.5, 229.5, 18.83, 1973, 15.83, 571.33),
    ('S', 1220644800, 1241.9, 1303.4, 0.19697, 25, 666.3, 9.33, 879.0, 182.17, 7.17, 324.5, 241.0, 13.0, 1313.2, 25.17, 884.67),
    ('N', 1222545600, 1668.9, 1791.8, 0.32325, 20, 1016.1, 1.83, 409.83, 55.0, 33.33, 214.5, 186.83, 16.0, 1973, 43.33, 543.83),
    ('S', 1222804800, 1170.7, 1245.2, 0.38295, 23, 666.3, 0.83, 803.83, 157.17, 20.0, 247.83, 211.0, 13.0, 1313.2, 50.17, 859.67),
    ('S', 1224748800, 918, 1063.7, 0.5709, 13, 666.3, 0.17, 328.5, 134.67, 7.83, 175.5, 146.5, 5.5, 1303.4, 50.83, 831.5),
    ('N', 1226491200, 1227.9, 1385.5, 0.5336, 8, 1016.1, 0.17, 168.17, 9.33, 14.5, 25.83, 12.33, 1.5, None, None, None),
    ('S', 1226491200, 900.3, 1006.6, 0.50361, 12, 666.3, 0.17, 265.33, 114.5, 14.5, 141.17, 126.33, 1.5, None, None, None),
    ('S', 1230278400, 869.3, 919.2, 0.36238, 1, 857.5, None, 7.5, 3.5, 5.83, 4.67, None, 7.5, None, None, None),
    ('N', 1230292800, 1185.6, 1245.6, 0.37991, 2, 1155.8, 3.33, 7.33, 3.33, 6.33, 4.33, 4.33, 4.33, None, None, None),
    ('S', 1231848000, 863.3, 946.5, 0.37574, 11, 666.3, 1.17, 139.33, 52.5, 15.5, 69.33, 61.83, 5.5, None, None, None),
    ('N', 1231948800, 1164.9, 1286.6, 0.37816, 5, 1040.2, 6.33, 78.0, 54.17, 13.83, 57.17, 56.0, 13.83, None, None, None),
    ('S', 1234800000, 813.4, 875.1, 0.35189, 8, 666.3, 1.0, 72.17, 18.33, 24.33, 28.0, 24.17, 24.17, None, None, None),
    ('N', 1234886400, 1195.1, 1285.8, 0.37816, 6, 1040.2, 2.33, 43.83, 20.17, 23.17, 23.17, 22.0, 22.0, None, None, None),
    ('N', 1242302400, 1350, 1438, 0.30684, 1, 1340.7, None, 15.5, 0.17, 6.0, 4.33, None, 15.5, None, None, None),
    ('S', 1242619200, 877.7, 929.8, 0.27148, 1, 877.7, None, 14.17, 0.0, 2.33, 0.67, None, 14.17, None, None, None),
    ('S', 1243512000, 893, 925, 0.26525, 1, 887.3, None, 1.5, 0.17, 1.0, 0.33, None, 1.5, 930.6, 21.0, 3.83),
    ('N', 1245326400, 1449, 1518, 0.27605, 2, 1393.5, 19.33, 28.33, 20.33, 6.17, 26.5, 26.5, 26.5, None, None, None),
    ('S', 1245528000, 921, 956.9, 0.22943, 3, 869, 1.83, 30.67, 18.0, 7.17, 24.17, 24.17, 8.83, None, None, None),
    ('S', 1247025600, 880.8, 932.6, 0.25287, 1, 869, None, 7.67, 0.67, None, 5.67, None, 7.67, None, None, None),
    ('N', 1247040000, 1410.5, 1497.1, 0.27368, 1, 1393.5, None, 7.5, 0.5, None, 5.5, None, 7.5, None, None, None),
    ('S', 1254513600, 1025.4, 1081.2, 0.23172, 1, 1024, None, 11.17, 2.17, 3.0, 3.83, None, 11.17, None, None, None),
    ('S', 1256731200, 1059.2, 1102.8, 0.20352, 2, 1028.8, 2.33, 14.0, 5.33, 10.0, 8.5, 9.0, 9.0, None, None, None),
    ('N', 1257062400, 1663.5, 1779.5, 0.26149, 1, 1651.2, None, 10.17, 1.5, 6.33, 4.33, None, 10.17, None, None, None),
    ('N', 1264219200, 1798.1, 1896.4, 0.24886, 2, 1711.5, 6.67, 45.5, 13.67, 21.33, 25.17, 26.67, 26.67, None, None, None),
    ('S', 1264248000, 1094.4, 1150.7, 0.22385, 2, 1042.8, 12.33, 47.5, 13.33, 11.83, 24.83, 27.33, 27.33, None, None, None),
    ('S', 1265817600, 1063.1, 1103.8, 0.21311, 1, 1059.3, None, 8.17, 1.0, 3.17, 1.33, None, 8.17, 1151.7, 30.33, 29.83),
    ('S', 1273017600, 1172.8, 1220, 0.19541, 7, 1006.9, 1.83, 183.83, 62.17, 8.0, 82.83, 69.67, 1.83, None, None, None),
    ('N', 1273046400, 1963.6, 2060.4, 0.22886, 6, 1698.6, 1.5, 161.33, 57.33, 7.67, 81.83, 69.67, 1.5, None, None, None),
    ('S', 1274328000, 1112.4, 1176.9, 0.28951, 4, 1006.9, 0.5, 146.33, 47.0, 11.83, 54.5, 54.33, 8.33, 1220, 24.0, 168.67),
    ('N', 1274371200, 1820, 1982.6, 0.33149, 3, 1698.6, 1.0, 123.0, 42.0, 9.17, 54.0, 53.0, 12.0, 2060.4, 24.5, 146.0),
    ('S', 1276027200, 1061.3, 1108.3, 0.29975, 1, 1051.7, None, 7.0, 1.0, 2.17, 1.83, None, 7.0, 1220, 43.67, 149.0),
    ('N', 1276128000, 1780, 1904.7, 0.30544, 1, 1776.5, None, 6.83, 0.17, 3.33, 1.67, None, 6.83, None, None, None),
    ('N', 1277712000, 1839.2, 1941.5, 0.2507, 4, 1698.6, 1.33, 79.5, 3.33, 11.5, 14.33, 9.83, 9.83, None, None, None),
    ('S', 1277740800, 1079.5, 1134.4, 0.23385, 3, 1006.9, 1.0, 80.67, 7.5, 11.17, 10.0, 10.0, 10.0, None, None, None),
    ('S', 1281945600, 1078.7, 1129.3, 0.21508, 2, 1038.4, 8.33, 31.67, 15.0, 13.83, 17.17, 17.67, 17.67, None, None, None),
    ('N', 1281960000, 1811.2, 1918.2, 0.24623, 2, 1746.1, 9.17, 28.17, 11.17, 18.17, 17.17, 17.5, 17.5, None, None, None),
    ('N', 1289937600, 2095.3, 2199.4, 0.19026, 1, 2084.6, None, 20.67, 0.17, 4.67, 1.83, None, 20.67, None, None, None),
    ('S', 1289937600, 1177.6, 1228.2, 0.16557, 1, 1173.6, None, 16.83, 0.17, 4.33, 1.83, None, 16.83, None, None, None),
    ('S', 1291104000, 1186.5, 1208.3, 0.17648, 1, 1174.5, None, 1.5, 0.33, None, 1.17, None, 1.5, 1228.3, 24.83, 3.33),
    ('N', 1298808000, 2345.4, 2400.9, 0.18105, 3, 2188.5, 11.17, 58.33, 17.33, 5.33, 25.17, 25.33, 25.33, None, None, None),
    ('S', 1298808000, 1319.7, 1344.3, 0.15754, 3, 1246.6, 11.83, 58.17, 17.5, 5.17, 22.0, 21.83, 21.83, None, None, None),
    ('N', 1299988800, 2305, 2378.8, 0.19728, 3, 2188.5, 2.0, 38.83, 3.67, 11.0, 11.33, 8.5, 8.5, 2403.2, 24.5, 44.67),
    ('S', 1300075200, 1300, 1335.3, 0.16459, 2, 1246.6, 1.0, 18.5, 2.83, 9.17, 4.5, 7.5, 7.5, 1344.3, 23.5, 43.5),
    ('N', 1302638400, 2295.5, 2351.7, 0.16746, 1, 2251.8, None, 7.83, 5.83, None, 7.0, None, 7.83, 2359.5, 11.33, 8.17),
    ('S', 1302825600, 1317.6, 1341.8, 0.13336, 1, 1294.8, None, 6.5, 3.67, 5.33, 5.0, None, 6.5, None, None, None),
    ('S', 1305000000, 1343.6, 1376.5, 0.14066, 9, 1073.1, 15.0, 295.33, 147.5, 3.0, 157.67, 112.67, 21.17, None, None, None),
    ('S', 1305691200, 1333.8, 1361.1, 0.14385, 9, 1073.1, 16.5, 275.5, 139.5, 2.17, 147.67, 91.5, 42.33, 1376.5, 16.17, 287.33),
    ('N', 1305705600, 2346.2, 2416.1, 0.16772, 3, 2177.3, 6.83, 50.5, 33.0, 11.33, 42.17, 43.33, 13.0, 2428.3, 16.33, 65.5),
    ('S', 1305964800, 1330.5, 1361.1, 0.14287, 9, 1073.1, 13.33, 272.33, 136.33, 7.83, 144.5, 86.5, 39.17, 1376.5, 19.33, 284.17),
    ('S', 1307448000, 1291.2, 1349, 0.15156, 2, 1258.1, 9.33, 30.17, 9.33, 14.17, 22.0, 22.0, 22.0, 1376.5, 36.5, 267.0),
    ('N', 1307462400, 2277.7, 2381.1, 0.17175, 2, 2177.3, 3.17, 28.5, 12.67, 16.17, 21.17, 21.83, 21.83, 2428.3, 36.67, 45.17),
    ('S', 1310846400, 1318.9, 1359.6, 0.16008, 9, 1073.1, 12.83, 213.33, 79.83, 5.33, 88.0, 86.0, 44.0, None, None, None),
    ('N', 1310904000, 2358.1, 2424.7, 0.18377, 1, 2321.2, None, 5.33, 1.17, 4.0, 2.17, None, 5.33, None, None, None),
    ('S', 1312156800, 1308, 1351.8, 0.20697, 8, 1073.1, 0.67, 192.5, 64.67, 16.17, 72.67, 14.83, 14.83, None, None, None),
    ('N', 1312344000, 2289.8, 2437.7, 0.22535, 6, 1973.5, 1.67, 169.5, 6.0, 11.83, 12.5, 8.67, 8.67, None, None, None),
    ('N', 1314100800, 2062.8, 2215.1, 0.36868, 1, 2048.8, None, 6.33, 0.17, 2.5, 1.17, None, 6.33, 2437.7, 27.83, 149.17),
    ('S', 1315684800, 1158.7, 1229.5, 0.31574, 4, 1073.1, 11.83, 36.33, 23.83, 2.17, 25.67, 24.83, 16.67, None, None, None),
    ('S', 1317297600, 1160.5, 1221.5, 0.33672, 4, 1073.1, 1.33, 15.17, 5.17, 8.33, 7.0, 6.17, 6.17, None, None, None),
    ('N', 1317312000, 2219.8, 2339, 0.35754, 4, 2040.8, 0.17, 14.33, 5.17, 8.33, 6.83, 6.17, 6.17, None, None, None),
    ('S', 1321804800, 1215.7, 1273.5, 0.2623, 3, 1149.1, 1.0, 43.83, 4.83, 10.17, 10.0, 8.83, 8.83, 1293.5, 24.0, 50.83),
    ('N', 1321891200, 2194, 2376.3, 0.27921, 2, 2137.2, 3.83, 50.0, 3.83, 9.17, 9.0, 9.0, 9.0, 2405.5, 23.83, 57.83),
    ('S', 1324195200, 1216.7, 1272.7, 0.1991, 1, 1201.9, None, 16.17, 1.67, 4.5, 2.5, None, 16.17, None, None, None),
    ('N', 1324209600, 2236.7, 2341.6, 0.20596, 1, 2208, None, 18.33, 1.5, 5.5, 2.33, None, 18.33, None, None, None),
    ('S', 1334001600, 1381.7, 1422.6, 0.13689, 4, 1262.8, 27.17, 133.83, 55.17, 9.0, 62.17, 62.17, 62.17, None, None, None),
    ('N', 1334116800, 2708.4, 2795.2, 0.18939, 5, 2434.4, 12.5, 132.5, 54.0, 8.17, 69.5, 60.83, 15.67, None, None, None),
    ('N', 1334995200, 2677.7, 2745.9, 0.17693, 1, 2627.4, None, 6.5, 3.5, 4.5, 4.17, None, 6.5, 2795.2, 17.83, 122.33),
    ('N', 1336536000, 2610.7, 2755.4, 0.18667, 3, 2434.4, 8.33, 99.5, 26.0, 16.17, 32.83, 32.83, 32.83, None, None, None),
    ('S', 1336564800, 1351.2, 1414.6, 0.15615, 3, 1262.8, 8.17, 99.33, 25.5, 16.0, 32.5, 32.5, 32.5, None, None, None),
    ('S', 1338897600, 1272, 1335.2, 0.2141, 1, 1271.4, None, 5.5, 0.17, 3.0, 1.17, None, 5.5, 1414.6, 35.0, 72.33),
    ('S', 1340870400, 1326.2, 1363.6, 0.15943, 1, 1312.6, None, 1.67, 0.5, None, 0.83, None, 1.67, None, None, None),
    ('N', 1342108800, 2540.3, 2659.8, 0.17842, 1, 2534, None, 7.17, 0.17, 7.17, 5.17, None, 7.17, None, None, None),
    ('S', 1342108800, 1332.8, 1380.4, 0.14713, 1, 1331, None, 7.17, 0.17, 3.17, 1.17, None, 7.17, None, None, None),
    ('S', 1346630400, 1402, 1417.8, 0.1432, 1, 1395.9, None, 3.67, 1.67, None, 1.83, None, 3.67, 1427, 12.5, 3.67),
    ('N', 1349006400, 2797.2, 2877.4, 0.14921, 5, 2493.9, 10.33, 212.33, 47.33, 37.0, 60.17, 59.83, 59.83, None, None, None),
    ('S', 1349035200, 1440.8, 1468.4, 0.12893, 1, 1433.3, None, 4.83, 0.33, 4.33, 0.83, None, 4.83, 1475.2, 16.33, 102.17),
    ('S', 1350259200, 1424.6, 1471.2, 0.1323, 3, 1342.6, 23.83, 88.0, 32.83, 3.17, 39.83, 39.67, 39.67, None, None, None),
    ('S', 1351166400, 1416.9, 1464, 0.15025, 3, 1342.6, 14.33, 70.33, 22.33, 11.5, 29.17, 29.17, 29.17, None, None, None),
    ('N', 1352548800, 2586.2, 2696.6, 0.17026, 2, 2493.9, 5.33, 23.17, 6.33, 11.5, 9.5, 13.17, 13.17, 2877.4, 50.0, 171.33),
    ('S', 1352563200, 1379.8, 1434.6, 0.15254, 2, 1342.6, 6.0, 31.17, 6.17, 11.17, 10.17, 10.17, 10.17, 1464, 23.0, 54.17),
    ('N', 1356566400, 2635.6, 2718.2, 0.18579, 1, 2584, None, 6.67, 4.0, None, 6.5, None, 6.67, None, None, None),
    ('S', 1356739200, 1392.8, 1452, 0.18623, 1, 1388.4, None, 4.67, 2.0, None, 4.5, None, 4.67, None, None, None),
    ('N', 1361606400, 2737.4, 2787.6, 0.13754, 1, 2690.2, None, 10.33, 3.5, 6.83, 4.5, None, 10.33, None, None, None),
    ('N', 1365451200, 2782.8, 2826.7, 0.13614, 1, 2776.4, None, 1.83, 0.83, 1.17, 1.0, None, 1.83, None, None, None),
    ('S', 1366560000, 1550.6, 1596.4, 0.1227, 1, 1545.6, None, 9.33, 1.0, 3.67, 2.0, None, 9.33, None, None, None),
    ('N', 1366588800, 2779.2, 2859.4, 0.15061, 1, 2775.6, None, 7.67, 0.67, 2.5, 1.67, None, 7.67, None, None, None),
    ('S', 1369900800, 1647.6, 1687.4, 0.12156, 3, 1558.4, 6.5, 49.33, 25.5, 1.33, 32.33, 28.33, 11.17, None, None, None),
    ('S', 1370390400, 1630.8, 1674, 0.13336, 2, 1558.4, 15.83, 36.83, 19.83, 5.0, 22.67, 30.33, 30.33, 1687.4, 13.5, 43.67),
    ('N', 1370419200, 2972.8, 3038, 0.14772, 3, 2823.1, 8.0, 36.33, 19.33, 4.5, 26.0, 22.33, 8.5, 3054.8, 13.83, 36.5),
    ('N', 1372176000, 2862.9, 3004.4, 0.17395, 1, 2851, None, 15.33, 0.5, 3.83, 5.67, None, 15.33, 3054.8, 34.17, 16.17),
    ('S', 1372176000, 1585.2, 1654.8, 0.16484, 1, 1578.4, None, 15.17, 0.5, 3.33, 2.0, None, 15.17, 1687.4, 34.17, 23.0),
    ('S', 1376308800, 1681.2, 1708, 0.10992, 2, 1626.4, 9.33, 34.5, 16.17, 13.0, 28.33, 28.83, 28.83, None, None, None),
    ('N', 1376769600, 3071.4, 3150.2, 0.12921, 1, 3054.2, None, 20.0, 10.0, 1.83, 11.83, None, 20.0, None, None, None),
    ('N', 1377057600, 3078.8, 3150.2, 0.13289, 1, 3054.2, None, 16.67, 6.67, 3.5, 8.5, None, 16.67, None, None, None),
    ('S', 1378051200, 1634.6, 1669.2, 0.13943, 1, 1632, None, 8.17, 2.17, 3.83, 3.0, None, 8.17, 1708, 30.0, 14.33),
    ('N', 1378281600, 3087.3, 3148.9, 0.15693, 1, 3084.6, None, 2.5, 0.17, 0.5, 0.33, None, 2.5, None, None, None),
    ('S', 1380441600, 1692.6, 1733.8, 0.12672, 2, 1645.4, 10.33, 18.67, 10.33, 7.0, 11.5, 11.5, 11.5, None, None, None),
    ('S', 1381406400, 1668.6, 1698, 0.16066, 1, 1666.4, None, 1.17, 0.17, 0.17, 0.33, None, 1.17, 1733.8, 21.17, 7.5),
    ('N', 1384257600, 3350.3, 3401, 0.12605, 1, 3340.7, None, 1.5, 1.17, None, 1.33, None, 1.5, None, None, None),
    ('N', 1387339200, 3471.6, 3525.4, 0.14447, 1, 3423.1, None, 2.5, 0.67, 2.17, 0.83, None, 2.5, None, None, None),
    ('S', 1387339200, 1782.4, 1812.4, 0.13287, 1, 1767.6, None, 0.83, 0.67, None, 0.83, None, 0.83, None, None, None),
    ('S', 1390694400, 1787.4, 1849.4, 0.14869, 2, 1735.2, 8.83, 29.67, 10.67, 14.17, 12.83, 13.0, 13.0, None, None, None),
    ('N', 1391054400, 3486.7, 3638.8, 0.16395, 1, 3414.8, None, 14.5, 6.5, 9.67, 8.5, None, 14.5, None, None, None),
    ('N', 1395100800, 3659.9, 3727.1, 0.15325, 3, 3409.9, 9.67, 71.33, 28.83, 0.5, 35.67, 35.83, 14.67, 3741.3, 10.5, 73.67),
    ('N', 1395921600, 3582.7, 3719.9, 0.15912, 2, 3409.9, 11.33, 61.33, 19.33, 7.17, 26.0, 28.0, 28.0, 3741.3, 20.0, 64.17),
    ('N', 1397217600, 3460.6, 3675.1, 0.18061, 1, 3409.9, None, 42.33, 4.33, 5.83, 6.33, None, 42.33, 3741.3, 35.0, 49.17),
    ('S', 1397217600, 1823.7, 1898.6, 0.13025, 1, 1808.6, None, 31.83, 2.5, 5.83, 4.83, None, 31.83, None, None, None),
    ('S', 1406851200, 1932.6, 1990.6, 0.13893, 1, 1893.8, None, 20.67, 7.33, 12.17, 10.67, None, 20.67, None, None, None),
    ('N', 1407297600, 3877.4, 3987.2, 0.1493, 1, 3829.8, None, 9.5, 2.17, 7.17, 5.5, None, 9.5, None, None, None),
    ('S', 1410753600, 1978, 2007.2, 0.1091, 1, 1977.6, None, 2.67, 0.17, None, 1.5, None, 2.67, None, None, None),
    ('N', 1410955200, 4063.6, 4111.2, 0.13088, 1, 4047.4, None, 1.5, 0.33, 0.67, 1.0, None, 1.5, None, None, None),
    ('S', 1411920000, 1983.6, 2022.8, 0.12172, 4, 1818.6, 4.0, 36.17, 17.17, 23.67, 22.83, 22.83, 22.83, None, None, None),
    ('N', 1411948800, 4046.1, 4126.6, 0.14781, 4, 3689.2, 3.67, 32.33, 17.5, 23.67, 22.5, 22.67, 4.83, None, None, None),
    ('N', 1418558400, 4192.3, 4329.7, 0.19746, 2, 4044.2, 2.5, 60.17, 32.83, 6.33, 38.17, 4.0, 4.0, 4349.8, 16.0, 60.83),
    ('S', 1418558400, 1999.2, 2080, 0.17279, 1, 1968.8, None, 4.83, 2.17, None, 3.83, None, 4.83, None, None, None),
    ('N', 1420473600, 4181.9, 4325.4, 0.16842, 2, 4044.2, 10.33, 37.83, 10.67, 17.0, 16.0, 16.0, 16.0, None, None, None),
    ('S', 1420545600, 2027.8, 2095.2, 0.16328, 2, 1975.2, 9.67, 38.5, 9.67, 16.17, 15.17, 15.17, 15.17, None, None, None),
    ('S', 1422878400, 1998.4, 2066.8, 0.17189, 1, 1977.4, None, 4.17, 0.17, 2.5, 1.0, None, 4.17, None, None, None),
    ('N', 1422907200, 4133.2, 4288.4, 0.18939, 1, 4129.4, None, 8.83, 0.17, 2.17, 0.83, None, 8.83, None, None, None),
    ('S', 1425686400, 2072, 2119.4, 0.12459, 1, 2039.2, None, 47.83, 4.83, 12.0, 9.83, None, 47.83, None, None, None),
    ('N', 1426089600, 4333.5, 4484, 0.15807, 1, 4267.7, None, 43.17, 20.5, 7.33, 27.0, None, 43.17, None, None, None),
    ('S', 1427832000, 2066.6, 2114.8, 0.11893, 1, 2040.4, None, 23.0, 0.33, 7.0, 5.83, None, 23.0, None, None, None),
    ('N', 1427889600, 4321.3, 4467.9, 0.15167, 1, 4267.8, None, 22.17, 2.17, 7.5, 6.17, None, 22.17, None, None, None),
    ('N', 1430884800, 4425.4, 4559.4, 0.14614, 1, 4335.6, None, 47.5, 1.33, 4.17, 2.5, None, 47.5, None, None, None),
    ('S', 1433188800, 2111.4, 2132.3, 0.11344, 7, 1806.2, 28.0, 405.33, 254.83, 15.33, 269.67, 269.5, 41.83, None, None, None),
    ('N', 1433606400, 4480.8, 4552.5, 0.13833, 1, 4390.8, None, 15.83, 3.0, 10.67, 4.0, None, 15.83, None, None, None),
    ('S', 1435723200, 2068.8, 2130.4, 0.14943, 1, 2041.4, None, 19.67, 4.83, 10.5, 12.33, None, 19.67, None, None, None),
    ('N', 1435780800, 4426.8, 4562.3, 0.16965, 1, 4337.5, None, 14.67, 8.17, 10.67, 11.67, None, 14.67, None, None, None),
    ('S', 1438084800, 2079.9, 2132, 0.12787, 6, 1806.2, 23.5, 348.67, 198.17, 2.17, 213.0, 212.83, 30.33, None, None, None),
    ('S', 1439193600, 2079.8, 2113.8, 0.10975, 5, 1833, 10.83, 85.5, 14.33, 4.0, 17.33, 17.5, 17.5, None, None, None),
    ('N', 1439323200, 4514.1, 4632.8, 0.13921, 6, 3905.9, 9.0, 72.67, 12.83, 3.83, 15.5, 15.5, 15.5, 4691, 22.17, 79.33),
    ('N', 1440417600, 3993.9, 4575.9, 0.26491, 1, 3905.9, None, 59.5, 0.17, 5.0, 2.67, None, 59.5, 4691, 34.83, 66.67),
    ('S', 1440489600, 1927.7, 2106.6, 0.33393, 2, 1852.4, 0.5, 70.5, 0.67, 4.67, 2.33, 2.67, 2.67, None, None, None),
    ('S', 1441512000, 1923, 1994.6, 0.22787, 1, 1918.2, None, 10.67, 0.83, 4.83, 2.17, None, 10.67, 2103.6, 19.0, 57.83),
    ('N', 1441684800, 4213.2, 4333.6, 0.25368, 1, 4209.4, None, 1.0, 0.17, 1.0, 0.33, None, 1.0, 4691, 49.5, 52.0),
    ('N', 1443153600, 4260.4, 4451.6, 0.21684, 3, 4049.2, 3.5, 24.5, 4.67, 9.0, 7.67, 6.0, 6.0, None, None, None),
    ('S', 1443168000, 1941.2, 2022, 0.19238, 2, 1869.5, 3.5, 18.33, 4.0, 8.33, 7.5, 10.0, 10.0, None, None, None),
    ('N', 1447588800, 4493.1, 4732.7, 0.18632, 1, 4458.2, None, 17.17, 0.5, 4.67, 2.33, None, 17.17, None, None, None),
    ('S', 1447588800, 2016.3, 2109.4, 0.16459, 5, 1806.2, 52.83, 157.33, 88.17, 3.67, 102.83, 75.5, 75.5, None, None, None),
    ('S', 1450008000, 2008, 2097, 0.19992, 5, 1806.2, 24.83, 127.83, 60.17, 8.5, 74.5, 47.33, 47.33, 2106.6, 11.17, 129.17),
    ('N', 1450080000, 4569.7, 4731.2, 0.21386, 7, 3864.6, 21.33, 227.67, 59.33, 7.67, 78.5, 73.83, 49.67, None, None, None),
    ('N', 1452081600, 4411.2, 4703.4, 0.18912, 6, 3864.6, 1.33, 202.67, 36.17, 18.0, 51.0, 42.33, 42.33, None, None, None),
    ('S', 1452081600, 1989.2, 2082.8, 0.15852, 4, 1806.2, 1.0, 98.33, 36.17, 17.83, 47.17, 26.33, 26.33, None, None, None),
    ('N', 1454932800, 3951, 4312.3, 0.24254, 1, 3864.6, None, 22.33, 3.17, 6.83, 7.0, None, 22.33, 4703.4, 40.67, 169.67),
    ('S', 1455019200, 1848.2, 1944.4, 0.21311, 1, 1806.2, None, 13.17, 2.17, 5.83, 5.67, None, 13.17, None, None, None),
    ('S', 1460419200, 2039.2, 2079.4, 0.13328, 1, 2038.6, None, 1.67, 0.17, None, 0.83, None, 1.67, None, None, None),
    ('N', 1461715200, 4413.4, 4590.2, 0.1514, 3, 4175, 2.67, 77.67, 61.83, 15.17, 64.0, 63.83, 27.83, None, None, None),
    ('S', 1462204800, 2069.6, 2099.9, 0.12869, 1, 2025.2, None, 25.33, 17.0, 14.0, 22.0, None, 25.33, 2111.4, 12.0, 35.17),
    ('S', 1463630400, 2040.8, 2083.8, 0.13074, 1, 2025.2, None, 6.17, 0.5, 2.67, 1.5, None, 6.17, 2111.4, 28.5, 18.67),
    ('N', 1463702400, 4318.5, 4406.1, 0.15684, 1, 4317.6, None, 4.67, 0.17, 1.33, 0.67, None, 4.67, 4590.2, 30.67, 54.67),
    ('N', 1465977600, 4431.8, 4546.6, 0.17921, 3, 4175, 8.83, 25.83, 12.5, 8.67, 14.5, 14.33, 14.33, None, None, None),
    ('S', 1466049600, 2066.8, 2120.6, 0.16508, 1, 2050.4, None, 7.83, 0.5, 6.17, 3.83, None, 7.83, None, None, None),
    ('N', 1467115200, 4230.1, 4500.8, 0.21395, 1, 4227.6, None, 10.17, 0.17, 1.83, 1.33, None, 10.17, 4546.6, 21.17, 12.67),
    ('N', 1472616000, 4775.1, 4838.2, 0.13254, 1, 4750.2, None, 7.5, 1.5, 3.67, 2.5, None, 7.5, None, None, None),
    ('S', 1472702400, 2175.2, 2193.8, 0.11, 3, 2031.4, 8.83, 81.67, 69.17, 2.0, 69.5, 69.5, 11.67, None, None, None),
    ('S', 1473912000, 2118.2, 2190.2, 0.14869, 2, 2031.4, 55.0, 67.5, 55.17, 6.83, 55.33, 55.5, 55.5, None, None, None),
    ('S', 1476288000, 2137.2, 2169.4, 0.1259, 3, 2031.4, 22.17, 28.33, 27.67, 8.17, 27.83, 27.83, 26.17, None, None, None),
    ('N', 1476475200, 4805.8, 4903.7, 0.15482, 1, 4783.4, None, 10.0, 2.67, 6.0, 3.83, None, 10.0, None, None, None),
    ('S', 1477944000, 2124.6, 2153.8, 0.1327, 2, 2033.4, 8.33, 8.33, 8.33, None, 8.33, 8.33, 8.33, None, None, None),
    ('N', 1478044800, 4757.6, 4921.7, 0.18123, 2, 4559.6, 7.17, 41.67, 7.33, 7.83, 7.67, 7.67, 7.67, None, None, None),
    ('N', 1483459200, 4895.4, 4995.5, 0.14632, 1, 4880.9, None, 3.17, 0.17, 2.5, 1.17, None, 3.17, None, None, None),
    ('S', 1483473600, 2247.8, 2273.4, 0.11508, 1, 2246.8, None, 3.0, 0.17, 0.5, 0.67, None, 3.0, None, None, None),
    ('S', 1490529600, 2345.8, 2392, 0.10623, 1, 2321.4, None, 31.17, 0.83, 4.5, 2.33, None, 31.17, None, None, None),
    ('N', 1490616000, 5333.2, 5436.5, 0.11105, 1, 5313.2, None, 2.67, 0.17, 2.5, 0.33, None, 2.67, None, None, None),
    ('S', 1491912000, 2352.4, 2378, 0.11516, 1, 2325.2, None, 13.0, 5.67, 9.33, 8.17, None, 13.0, None, None, None),
    ('N', 1492012800, 5374.9, 5485.3, 0.13272, 1, 5346.9, None, 11.33, 4.5, 7.33, 7.0, None, 11.33, None, None, None),
    ('S', 1495180800, 2365.8, 2406, 0.12016, 1, 2364.8, None, 5.83, 0.17, 1.0, 0.5, None, 5.83, None, None, None),
    ('N', 1497542400, 5664.1, 5898.4, 0.14044, 1, 5553.5, None, 33.5, 19.17, 7.0, 26.83, None, 33.5, None, None, None),
    ('S', 1498968000, 2423.6, 2449.2, 0.09164, 1, 2407.4, None, 12.5, 4.67, 1.17, 8.0, None, 12.5, None, None, None),
    ('N', 1499040000, 5657.2, 5844.4, 0.15447, 1, 5553.5, None, 14.0, 1.83, 7.0, 7.83, None, 14.0, None, None, None),
    ('S', 1499227200, 2427, 2449.2, 0.09197, 1, 2407.4, None, 9.5, 1.67, 0.67, 5.0, None, 9.5, None, None, None),
    ('S', 1499385600, 2411.4, 2446.6, 0.10279, 1, 2409.6, None, 6.5, 0.33, 4.0, 3.17, None, 6.5, None, None, None),
    ('N', 1501819200, 5883.6, 5989.3, 0.12886, 1, 5751.3, None, 27.67, 17.5, 3.67, 18.67, None, 27.67, None, None, None),
    ('N', 1506384000, 5867.4, 6010.8, 0.13728, 1, 5855.9, None, 9.5, 0.17, 4.5, 1.83, None, 9.5, None, None, None),
    ('S', 1510819200, 2573, 2595.6, 0.10762, 1, 2568.2, None, 5.33, 3.83, 4.83, 4.33, None, 5.33, None, None, None),
    ('N', 1512532800, 6256.9, 6428.3, 0.15018, 1, 6231.3, None, 9.5, 0.33, 3.33, 1.5, None, 9.5, None, None, None),
    ('N', 1514764800, 6366.5, 6489.6, 0.13754, 1, 6366.5, None, 1.83, 0.0, None, 1.67, None, 1.83, 6527.6, 12.67, 2.67),
    ('S', 1517788800, 2740.75, 2878.25, 0.14189, 4, 2529, 1.0, 203.0, 1.33, 11.17, 2.67, 1.67, 1.67, None, None, None),
    ('N', 1517889600, 6317, 7046.85, 0.28965, 1, 6164.25, None, 31.5, 3.67, 9.33, 8.5, None, 31.5, None, None, None),
    ('S', 1521576000, 2720, 2802, 0.1559, 3, 2552, 2.0, 114.17, 13.0, 19.67, 23.83, 23.83, 23.83, None, None, None),
    ('N', 1521892800, 6548, 7097.5, 0.24868, 2, 6306.48, 9.17, 71.67, 11.0, 17.17, 20.17, 23.83, 23.83, 7187.98, 11.0, 73.67),
    ('N', 1524844800, 6654.73, 6866.35, 0.1786, 1, 6537.98, None, 12.17, 6.0, 1.33, 7.0, None, 12.17, None, None, None),
    ('S', 1529884800, 2757.5, 2789, 0.11287, 1, 2693, None, 15.0, 3.67, 11.83, 4.67, None, 15.0, None, None, None),
    ('N', 1530072000, 7096.48, 7357.25, 0.17991, 1, 6956, None, 15.5, 1.5, 9.83, 6.33, None, 15.5, None, None, None),
    ('N', 1533211200, 7221.23, 7529, 0.16219, 1, 7214, None, 25.0, 0.17, 2.5, 0.33, None, 25.0, None, None, None),
    ('N', 1534824000, 7389, 7478.73, 0.14289, 1, 7351.75, None, 3.5, 0.83, 0.33, 1.5, None, 3.5, 7505.23, 11.5, 5.83),
    ('N', 1534939200, 7394.73, 7478.73, 0.14228, 1, 7378.73, None, 2.17, 0.17, 1.33, 0.33, None, 2.17, 7505.23, 12.83, 4.5),
    ('S', 1536566400, 2881.25, 2912.25, 0.12197, 1, 2867.25, None, 4.0, 1.33, 3.5, 1.5, None, 4.0, None, None, None),
    ('N', 1536609600, 7454.98, 7693.23, 0.17333, 1, 7394, None, 20.17, 7.17, 4.0, 9.83, None, 20.17, None, None, None),
    ('N', 1539115200, 7394.5, 7728.25, 0.19465, 10, 5801.96, 0.83, 195.5, 77.17, 24.17, 100.83, 92.0, 7.17, None, None, None),
    ('S', 1539115200, 2885.88, 2944.38, 0.12861, 9, 2314.77, 1.0, 201.83, 77.17, 23.67, 100.0, 98.0, 23.5, None, None, None),
    ('N', 1542326400, 6870.5, 7230.6, 0.22851, 7, 5801.96, 3.83, 117.67, 40.0, 12.83, 52.83, 49.83, 12.83, None, None, None),
    ('S', 1542715200, 2680.75, 2795, 0.16475, 1, 2626, None, 12.5, 3.17, 8.33, 8.33, None, 12.5, 2817.75, 12.5, 103.5),
    ('N', 1544457600, 6583.25, 7138.48, 0.24588, 5, 5801.96, 7.33, 77.0, 15.33, 3.33, 27.5, 17.83, 17.83, None, None, None),
    ('S', 1544457600, 2601.38, 2813.5, 0.19041, 5, 2314.77, 7.33, 83.33, 15.33, 19.17, 28.17, 17.83, 17.83, None, None, None),
    ('N', 1545249600, 6375.56, 6871.48, 0.25711, 4, 5801.96, 1.0, 42.33, 6.17, 9.5, 8.67, 7.17, 7.17, 7138.48, 16.5, 67.83),
    ('S', 1552233600, 2747.17, 2819.07, 0.13156, 1, 2736.67, None, 3.17, 0.5, None, 1.17, None, 3.17, None, None, None),
    ('N', 1557619200, 7597.66, 7851.77, 0.16754, 4, 6936.17, 1.67, 52.83, 22.83, 26.17, 26.67, 26.67, 4.83, None, None, None),
    ('S', 1557619200, 2885.17, 2947.47, 0.13148, 3, 2728.67, 1.67, 39.5, 22.83, 26.0, 25.83, 25.33, 4.67, 2958.67, 11.0, 40.67),
    ('N', 1565078400, 7415.16, 8016.57, 0.24175, 1, 7349.96, None, 80.33, 19.67, 4.83, 23.17, None, 80.33, None, None, None),
    ('S', 1565092800, 2858.37, 3025.77, 0.20156, 1, 2810.47, None, 80.17, 19.5, 4.67, 23.0, None, 80.17, None, None, None),
    ('N', 1569571200, 7767.97, 7949.87, 0.17026, 2, 7460.56, 5.33, 18.5, 6.33, 8.83, 7.33, 10.33, 10.33, 7976.06, 14.83, 20.17),
    ('S', 1569628800, 2962.47, 3021.97, 0.14115, 2, 2855.07, 4.67, 27.67, 5.67, 8.17, 6.67, 9.67, 9.67, None, None, None),
    ('S', 1580414400, 3265.66, 3337.55, 0.13434, 1, 3213.95, None, 6.17, 1.17, 5.67, 4.67, None, 6.17, None, None, None),
    ('N', 1580572800, 9010.41, 9276.69, 0.18711, 1, 8972.85, None, 3.0, 1.33, 2.17, 2.0, None, 3.0, None, None, None),
    ('S', 1582689600, 3152.74, 3396.86, 0.22828, 15, 2184.24, 1.0, 175.0, 26.0, 29.83, 43.5, 29.83, 5.83, None, None, None),
    ('N', 1582704000, 8908.86, 9751.57, 0.27219, 12, 6635.8, 1.33, 100.33, 25.83, 29.0, 41.0, 29.5, 5.67, None, None, None),
    ('N', 1599652800, 11238.79, 12465, 0.35982, 3, 10678.92, 2.33, 83.33, 12.17, 17.83, 22.0, 19.0, 19.0, None, None, None),
    ('S', 1599652800, 3363.34, 3587.65, 0.25787, 2, 3209.14, 12.0, 61.0, 15.17, 7.5, 26.17, 27.33, 27.33, None, None, None),
    ('S', 1600790400, 3287.45, 3428.9, 0.2277, 1, 3209.14, None, 14.17, 2.0, 5.5, 5.67, None, 14.17, 3587.65, 20.0, 47.83),
    ('N', 1603425600, 11681.02, 12255.32, 0.3007, 3, 10956.02, 3.67, 16.83, 10.67, 13.83, 12.0, 12.0, 12.0, None, None, None),
    ('S', 1604160000, 3279.75, 3470, 0.31164, 1, 3251.44, None, 4.0, 1.33, None, 3.0, None, 4.0, 3549.8, 19.0, 8.33),
    ('N', 1611014400, 12838.46, 13127.09, 0.25588, 1, 12837.86, None, 1.67, 0.17, 1.17, 0.83, None, 1.67, None, None, None),
    ('N', 1614052800, 13300.66, 13904.9, 0.27211, 4, 12213.37, 0.33, 49.5, 10.67, 16.83, 16.67, 15.5, 15.5, None, None, None),
    ('S', 1614110400, 3873.15, 3963.6, 0.19221, 2, 3722.73, 9.0, 20.0, 9.0, 7.33, 10.17, 12.83, 12.83, None, None, None),
    ('S', 1614945600, 3771.64, 3937.35, 0.23418, 1, 3730.73, None, 6.17, 0.33, 0.83, 0.5, None, 6.17, 3963.6, 17.33, 10.33),
    ('N', 1620201600, 13579.44, 14076.2, 0.22544, 2, 12922.02, 5.83, 40.5, 8.17, 4.83, 15.33, 19.33, 19.33, None, None, None),
    ('S', 1631534400, 4484.23, 4550.8, 0.17172, 2, 4270.43, 7.0, 38.33, 17.83, 12.17, 24.17, 10.33, 10.33, None, None, None),
    ('N', 1631678400, 15403.24, 15707.09, 0.19018, 3, 14380.82, 5.5, 41.5, 19.67, 11.0, 29.67, 30.17, 12.0, None, None, None),
    ('N', 1633248000, 14778.58, 15412.38, 0.21816, 2, 14380.82, 1.33, 16.5, 1.5, 5.83, 3.83, 4.0, 4.0, 15707.09, 27.17, 23.33),
    ('S', 1633320000, 4340.44, 4482.65, 0.17295, 1, 4278.35, None, 14.5, 0.5, 4.83, 2.83, None, 14.5, 4550.8, 30.67, 17.67),
    ('S', 1638273600, 4607.15, 4743.75, 0.1882, 1, 4493.93, None, 16.0, 3.5, 8.33, 6.83, None, 16.0, None, None, None),
    ('N', 1638288000, 16145.19, 16768.8, 0.21605, 18, 10431.57, 3.0, 749.0, 317.0, 1.0, 533.17, 477.17, 7.0, None, None, None),
    ('N', 1638547200, 15685.86, 16457.82, 0.26123, 1, 15499.66, None, 24.0, 17.17, 5.33, 18.17, None, 24.0, 16768.8, 11.17, 746.0),
    ('N', 1639972800, 15604.6, 16457.42, 0.23289, 1, 15499.66, None, 7.5, 0.67, 3.33, 1.67, None, 7.5, None, None, None),
    ('S', 1640030400, 4555.04, 4751.74, 0.1768, 1, 4553.14, None, 6.83, 0.17, 2.5, 1.67, None, 6.83, None, None, None),
    ('N', 1641628800, 15595.87, 16569.15, 0.225, 16, 10431.57, 2.33, 704.5, 278.33, 25.17, 494.5, 390.5, 4.0, 16660.79, 10.83, 704.83),
    ('S', 1641916800, 4651.15, 4817, 0.15902, 12, 3489.69, 8.33, 738.17, 275.0, 19.67, 387.0, 316.83, 20.33, None, None, None),
    ('S', 1645171200, 4401.95, 4590.4, 0.23041, 3, 4106.54, 3.5, 39.0, 6.0, 10.33, 7.5, 7.5, 7.5, None, None, None),
    ('N', 1645200000, 14059.14, 15070.12, 0.29132, 4, 12945.22, 3.33, 38.83, 24.83, 10.0, 26.67, 26.0, 7.0, 16660.79, 52.17, 663.5),
    ('N', 1646798400, 13255.25, 14394, 0.33351, 1, 12945.22, None, 9.67, 6.33, 8.17, 7.33, None, 9.67, 16018.58, 55.67, 621.67),
    ('S', 1646798400, 4170.7, 4421.3, 0.28795, 1, 4138.03, None, 9.5, 6.33, 8.83, 7.17, None, 9.5, 4590.4, 27.33, 20.17),
    ('S', 1649390400, 4501.45, 4636.85, 0.17664, 11, 3489.69, 4.17, 613.5, 188.5, 49.0, 236.83, 216.83, 13.5, None, None, None),
    ('N', 1649448000, 14333.49, 15265.04, 0.24982, 13, 10431.57, 3.17, 433.83, 187.83, 49.83, 300.0, 299.0, 104.83, None, None, None),
    ('S', 1654977600, 3909.6, 4189.9, 0.22746, 3, 3635.55, 1.67, 59.83, 5.83, 13.0, 13.0, 13.0, 13.0, None, None, None),
    ('N', 1655236800, 11319.29, 12807.6, 0.35404, 2, 11036.23, 2.0, 44.17, 2.0, 9.67, 9.83, 9.83, 9.83, 12941.71, 12.0, 45.0),
    ('N', 1656936000, 11534.52, 12226.1, 0.30061, 1, 11357.33, None, 15.33, 1.17, 3.5, 1.5, None, 15.33, None, None, None),
    ('N', 1661342400, 12906.14, 13723.79, 0.26044, 9, 10431.57, 4.5, 267.17, 50.17, 16.67, 83.17, 78.83, 18.5, None, None, None),
    ('S', 1661414400, 4181.94, 4325.7, 0.18705, 8, 3489.69, 1.5, 291.5, 49.33, 15.83, 68.17, 61.33, 19.0, None, None, None),
    ('N', 1663588800, 11732.37, 12867.19, 0.28798, 5, 10431.57, 3.83, 136.33, 24.17, 16.17, 36.17, 29.17, 15.17, 13723.79, 33.83, 241.17),
    ('S', 1663588800, 3834.04, 4154.94, 0.21557, 4, 3489.69, 3.83, 136.17, 24.17, 16.67, 36.17, 34.5, 34.5, 4325.7, 33.83, 266.33),
    ('N', 1665662400, 10860.64, 11667.99, 0.34658, 2, 10431.57, 0.17, 12.33, 0.17, 6.0, 0.33, 0.67, 0.67, 13723.79, 57.83, 217.17),
    ('S', 1665662400, 3611.06, 3807.01, 0.27516, 2, 3489.69, 0.17, 11.33, 0.17, 5.17, 0.33, 0.33, 0.33, 4325.7, 57.83, 242.33),
    ('N', 1667808000, 10783.82, 11578.8, 0.2707, 1, 10776.6, None, 3.67, 0.17, None, 1.5, None, 3.67, 11684.89, 12.5, 4.0),
    ('S', 1668081600, 3759.38, 3917.24, 0.21385, 1, 3754.2, None, 0.33, 0.17, None, 0.33, None, 0.33, None, None, None),
    ('S', 1670760000, 3934.85, 4099.68, 0.18713, 1, 3923.28, None, 2.17, 0.67, None, 2.0, None, 2.17, None, None, None),
    ('N', 1670774400, 11561.4, 12115.61, 0.24509, 1, 11514.14, None, 2.0, 0.5, None, 2.0, None, 2.0, None, None, None),
    ('S', 1671595200, 3841.03, 4136.19, 0.17607, 1, 3763.64, None, 42.83, 1.67, 10.83, 19.67, None, 42.83, None, None, None),
    ('S', 1694592000, 4462.83, 4525.88, 0.11664, 4, 4103.23, 8.5, 68.33, 44.5, 1.5, 50.5, 50.5, 27.33, 4540.45, 11.83, 68.5),
    ('S', 1695196800, 4445.5, 4516.38, 0.11566, 4, 4103.23, 1.5, 56.33, 37.5, 18.33, 43.5, 43.33, 20.33, 4540.45, 18.83, 61.5),
    ('N', 1695211200, 15217.51, 15520.79, 0.16851, 4, 14053.89, 1.0, 51.5, 36.33, 14.67, 43.0, 42.67, 16.33, 15628.65, 19.0, 55.17),
    ('N', 1697904000, 14546.22, 15338.29, 0.22202, 2, 14053.89, 4.67, 18.0, 5.17, 12.67, 11.33, 11.83, 11.83, None, None, None),
    ('S', 1698148800, 4241.79, 4393.53, 0.16697, 2, 4103.23, 2.33, 16.0, 3.33, 9.33, 8.67, 9.0, 9.0, None, None, None),
    ('N', 1704686400, 16281.39, 16943.01, 0.15026, 1, 16218.75, None, 10.5, 0.33, 2.83, 0.67, None, 10.5, None, None, None),
    ('S', 1704700800, 4691.24, 4795.07, 0.10943, 1, 4676.37, None, 3.0, 0.17, 2.67, 0.83, None, 3.0, None, None, None),
    ('N', 1708473600, 17508.49, 18043.32, 0.17351, 1, 17313.76, None, 2.67, 0.83, 1.83, 1.17, None, 2.67, None, None, None),
    ('N', 1710590400, 17826.47, 18418.09, 0.16886, 1, 17806.08, None, 4.83, 3.17, 3.5, 4.33, None, 4.83, None, None, None),
    ('S', 1712520000, 5200.08, 5274.82, 0.13139, 3, 4926.63, 8.0, 37.83, 11.33, 18.33, 18.17, 18.17, 18.17, None, None, None),
    ('N', 1712592000, 18107.59, 18391.88, 0.16868, 3, 16969.61, 7.5, 37.0, 11.17, 18.17, 17.33, 18.0, 18.0, None, None, None),
    ('N', 1717516800, 18536.79, 18911.36, 0.14816, 1, 18521.53, None, 1.0, 0.17, None, 0.5, None, 1.0, None, None, None),
    ('N', 1721404800, 19637.42, 20757.35, 0.18649, 6, 17234.8, 5.17, 110.17, 16.67, 22.5, 25.17, 24.0, 12.33, None, None, None),
    ('S', 1721808000, 5515.81, 5669.82, 0.12066, 4, 5089.61, 9.17, 55.33, 12.33, 17.83, 20.33, 16.17, 16.17, None, None, None),
    ('N', 1725868800, 18620.25, 19644.5, 0.22491, 1, 18497.25, None, 9.5, 0.33, 4.17, 2.5, None, 9.5, 19846.25, 14.0, 10.33),
    ('S', 1725868800, 5454, 5666.25, 0.18344, 1, 5412, None, 8.33, 2.33, 4.17, 2.5, None, 8.33, None, None, None),
    ('S', 1730592000, 5759.25, 5900.75, 0.17934, 1, 5724.25, None, 3.33, 1.83, None, 3.0, None, 3.33, 5927.25, 16.5, 3.33),
    ('N', 1730808000, 20154.75, 20788.5, 0.20947, 1, 20107.5, None, 1.17, 0.17, None, 0.67, None, 1.17, None, None, None),
    ('N', 1732204800, 20708.5, 21340.75, 0.18289, 1, 20675.25, None, 12.5, 6.17, 1.67, 8.17, None, 12.5, None, None, None),
    ('S', 1734451200, 6050.5, 6105.5, 0.12041, 2, 5800.75, 1.33, 9.17, 3.0, 1.0, 3.33, 5.33, 5.33, None, None, None),
    ('S', 1734652800, 5869.75, 6102.5, 0.19746, 1, 5800.75, None, 6.33, 0.67, 2.17, 1.0, None, 6.33, None, None, None),
    ('N', 1735819200, 21467.75, 22098, 0.17474, 2, 20696.25, 8.17, 42.5, 11.0, 3.67, 13.17, 13.83, 13.83, None, None, None),
    ('S', 1735819200, 5989.25, 6107.5, 0.14221, 2, 5809, 10.67, 20.0, 11.0, 3.67, 13.17, 13.17, 13.17, None, None, None),
    ('N', 1736784000, 20798.25, 21896.75, 0.19061, 1, 20718.25, None, 8.83, 0.17, 4.33, 2.0, None, 8.83, 22152.5, 27.83, 31.67),
    ('S', 1736784000, 5839, 6068.25, 0.16016, 1, 5816.5, None, 8.0, 0.17, 4.17, 2.0, None, 8.0, 6107.5, 18.0, 8.83),
    ('N', 1738612800, 21485.5, 22035.75, 0.1764, 1, 21242.5, None, 9.83, 0.5, 1.0, 0.83, None, 9.83, None, None, None),
    ('S', 1739044800, 6050, 6147.75, 0.13557, 1, 6014, None, 9.5, 1.17, 1.5, 1.83, None, 9.5, None, None, None),
    ('N', 1740628800, 21161.75, 22319.75, 0.19246, 10, 16460, 0.83, 117.17, 38.83, 23.5, 56.83, 41.67, 41.67, None, None, None),
    ('S', 1740643200, 5994.25, 6166.5, 0.15656, 9, 4832, 4.67, 119.0, 38.67, 21.83, 41.5, 41.5, 25.33, None, None, None),
    ('N', 1743580800, 19535.5, 20536.75, 0.21754, 7, 16460, 0.67, 39.83, 4.67, 9.83, 7.5, 5.33, 5.33, None, None, None),
    ('S', 1743710400, 5436.25, 5837.25, 0.17631, 5, 4832, 0.67, 38.5, 3.17, 8.5, 6.0, 3.83, 3.83, None, None, None),
    ('N', 1745308800, 18086, 19256, 0.32342, 1, 18043.75, None, 2.5, 0.17, None, 0.67, None, 2.5, None, None, None),
    ('S', 1762732800, 6785.25, 6918.5, 0.15639, 2, 6525, 8.67, 32.0, 11.5, 2.5, 14.83, 10.67, 10.67, 6953.75, 11.0, 43.83),
    ('N', 1762747200, 25461, 26274, 0.21561, 3, 23904.5, 4.33, 79.17, 11.33, 2.33, 15.83, 15.83, 15.83, 26399, 11.17, 156.83),
    ('N', 1763553600, 24693, 25830, 0.26763, 2, 23904.5, 1.5, 16.17, 2.0, 6.67, 5.33, 5.33, 5.33, 26399, 20.5, 147.5),
    ('S', 1763568000, 6664.75, 6900.5, 0.20238, 1, 6525, None, 16.0, 1.83, 6.83, 5.17, None, 16.0, 6953.75, 20.67, 34.17),
    ('S', 1765987200, 6810, 6928.75, 0.13508, 1, 6741.25, None, 5.17, 0.17, 2.0, 1.0, None, 5.17, None, None, None),
    ('N', 1766016000, 24932, 25870.75, 0.19105, 1, 24901.25, None, 6.83, 0.17, 2.83, 0.67, None, 6.83, None, None, None),
    ('N', 1767542400, 25385.25, 25935.25, 0.17325, 1, 25385.25, None, 3.17, 0.0, 3.0, 1.0, None, 3.17, None, None, None),
    ('S', 1767585600, 6907.5, 6994, 0.11893, 1, 6906, None, 2.5, 0.17, 2.17, 0.5, None, 2.5, None, None, None),
    ('N', 1768968000, 25197.5, 26045.5, 0.21281, 1, 25025, None, 6.5, 0.5, 2.17, 0.67, None, 6.5, None, None, None),
    ('S', 1769011200, 6904.75, 7036.25, 0.16467, 1, 6837.25, None, 6.67, 0.17, 5.5, 0.33, None, 6.67, None, None, None),
    ('N', 1770292800, 25028.25, 26349, 0.22816, 4, 22961.5, 0.5, 69.33, 53.67, 16.5, 61.5, 60.17, 4.33, None, None, None),
    ('S', 1770321600, 6834.5, 7043, 0.15279, 3, 6353.25, 31.17, 69.0, 53.33, 0.17, 61.17, 45.67, 33.0, None, None, None),
    ('S', 1771444800, 6879.25, 7011.5, 0.16631, 4, 6353.25, 18.17, 55.17, 40.33, 2.83, 48.17, 42.0, 42.0, None, None, None),
    ('S', 1772524800, 6814, 6983.75, 0.17574, 3, 6353.25, 5.67, 42.33, 27.83, 1.33, 35.67, 35.67, 6.5, 7027.25, 28.0, 43.33),
    ('S', 1772740800, 6791.75, 6983.75, 0.17336, 3, 6353.25, 3.17, 39.83, 25.33, 11.83, 33.17, 33.17, 4.0, 7027.25, 30.5, 40.83),
    ('N', 1772812800, 24858.5, 25494.75, 0.22807, 4, 22961.5, 2.33, 38.17, 24.5, 3.67, 26.0, 25.67, 3.17, 26349, 37.5, 40.17),
    ('S', 1773921600, 6660, 6852, 0.20566, 2, 6353.25, 3.83, 21.17, 11.67, 4.5, 12.83, 4.0, 4.0, 7027.25, 44.17, 27.17),
    ('N', 1774036800, 24113, 25217.5, 0.23596, 2, 22961.5, 6.83, 18.67, 10.33, 3.17, 11.5, 16.67, 16.67, 26349, 51.67, 26.0),
    ('N', 1774411200, 24376.5, 25210.5, 0.25211, 3, 22961.5, 1.83, 14.33, 6.0, 9.17, 7.17, 6.83, 6.83, 26349, 56.0, 21.67),
    ('S', 1774540800, 6587.75, 6814, 0.20762, 2, 6353.25, 1.17, 12.33, 4.5, 6.33, 5.33, 5.67, 5.67, 7027.25, 51.33, 20.0),
    ('S', 1781049600, 7378.75, 7632.25, 0.16287, 1, 7232.25, None, 5.67, 1.0, 4.83, 2.5, None, 5.67, None, None, None),
    ('N', 1781121600, 28527.25, 30807.75, 0.26123, 1, 28265.75, None, 4.83, 0.17, 3.17, 1.0, None, 4.83, None, None, None),
    ('S', 1782676800, 7401.75, 7599.25, 0.1509, 1, 7401.75, None, 8.0, 0.0, 1.5, 1.0, None, 8.0, None, None, None),
    ('N', 1782705600, 29594.25, 30968, 0.27035, 4, 27201.5, 18.17, 85.5, 30.83, 2.67, 36.17, 35.5, 35.5, None, None, None),
    ('N', 1783569600, 29505.75, 30599.75, 0.24439, 4, 27201.5, 8.33, 74.5, 20.83, 1.5, 25.67, 22.5, 22.5, 30968, 16.67, 75.5),
    ('N', 1784505600, 28868.25, 30077.75, 0.25465, 3, 27201.5, 7.67, 24.67, 10.0, 13.33, 11.5, 11.17, 11.17, 30968, 27.5, 64.67),
    ('S', 1784822400, 7438.25, 7632, 0.13639, 1, 7324, None, 11.17, 6.33, 8.17, 7.17, None, 11.17, None, None, None),
    ('S', 1787500800, 7691.25, 7838.5, 0.12402, 1, 7575, None, 29.17, 24.17, 5.67, 25.0, None, 29.17, None, None, None),
    ('N', 1787529600, 29467.75, 30343, 0.19281, 1, 28816.25, None, 28.67, 21.5, 5.33, 21.83, None, 28.67, None, None, None),
    ('S', 1789358400, 7622.25, 7764.5, 0.12984, 1, 7575, None, 7.33, 2.67, 3.83, 3.0, None, 7.33, 7838.5, 31.67, 7.67),
    ('N', 1789531200, 29331.25, 29764.75, 0.19526, 1, 29053, None, 1.67, 0.67, 1.67, 0.83, None, 1.67, 30343, 29.83, 5.5),
    ('N', 1792252800, 29146, 31222, 0.23798, 7, 24926, 13.17, None, 34.33, 11.0, 68.0, 44.5, 24.5, 31366, 11.17, None),
    ('S', 1792656000, 7676.7, 7836.6, 0.13672, 5, 6856.8, 12.83, None, 54.83, 4.83, 60.33, 36.17, 13.33, None, None, None),
    ('N', 1793822400, 28468, 30021, 0.26781, 6, 24926, 0.83, None, 16.17, 7.17, 27.0, 18.83, 4.83, 31366, 29.33, None),
    ('S', 1793923200, 7326.9, 7784, 0.23098, 3, 6856.8, 14.33, None, 40.17, 5.0, 43.17, 17.67, 17.67, 7836.6, 24.83, None),
    ('N', 1795147200, 26448, 28586, 0.32, 3, 24926, 0.5, None, 0.83, 8.5, 3.5, 3.5, 3.5, 31366, 44.67, None),
    ('S', 1795161600, 7155.1, 7649.8, 0.23311, 2, 6856.8, 0.5, None, 25.83, 7.17, 28.33, 7.0, 7.0, 7836.6, 39.17, None),
    ('S', 1796932800, 7062.4, 7425.3, 0.16992, 2, 6856.8, 5.17, 13.83, 5.33, 9.17, 7.0, 7.0, 7.0, None, None, None),
    ('N', 1796961600, 25830, 27776, 0.29947, 1, 25534, None, 7.67, 5.0, None, 6.33, None, 7.67, None, None, None),
)


def _tickets_seed():
    out = []
    for m, start, price, target, iv, buys, low, add_d, days, low_d, over_d, half_d, plan_d, first_d, top, age, top_d in PAST_TICKETS:
        coin = {"S": "xyz:SP500", "N": "xyz:XYZ100"}[m]

        def at(d):
            return None if d is None else start + round(d * 24) * 3600
        out.append({"id": f"{coin}-{start}", "coin": coin, "start": start, "price": price, "target": target,
                    "p14": round(_touch_chance(price, target, iv, 14), 3), "add": round(_drop_chance(iv), 3),
                    "buys": buys, "low": low, "add_at": at(add_d), "end": at(days), "upto": PAST_UNTIL, "past": True,
                    "hl": start >= PAST_HL, "read": None, "iv": iv, "top": top and [top, at(-age)], "top_end": at(top_d),
                    "low_at": at(low_d), "over": at(over_d), "half": at(half_d), "plan": at(plan_d), "plan1": at(first_d)})
    return {"v": TICKETS_V, "since": PAST_UNTIL, "seen": {c: [PAST_UNTIL, None] for c in ("xyz:SP500", "xyz:XYZ100")}, "list": out}


def _tickets_load(d):
    """The saved tickets. Up to version 3 a break of one candle ended a downtrend and made a
    second ticket. The past ones are replaced by the table above. Its own new ones stay with
    everything noted at their start, except those that only went on after such a break."""
    new = _tickets_seed()
    if not d:
        return new
    if d.get("v") == TICKETS_V:
        return d
    write_text_safe(TICKETS_FILE.with_name("tickets-before.json"), json.dumps(d))
    rows = d.get("list", [])
    for t in rows:
        if t["past"] or t["start"] <= PAST_UNTIL:
            continue
        gap = (t["start"] - k["over"] for k in rows if k["coin"] == t["coin"] and k.get("over"))
        if any(0 < g < JOIN_BREAK * _TF_SEC["4h"] for g in gap):
            continue
        # without low_at its steps are counted once more from the candles
        new["list"].append({k: v for k, v in t.items() if k not in ("more", "low_at")})
    if d.get("v") == 3:
        new["seen"].update(d.get("seen") or {})
    return new


TICKETS = _tickets_load(read_state(TICKETS_FILE, dict, None))


def open_tickets(coin):
    """All downtrends that price isn't back from, newest first."""
    return sorted((k for k in TICKETS["list"] if k["coin"] == coin and not k["end"]), key=lambda k: -k["start"])


def _plan_price(k):
    """The planned profit: the price at which the first buy and one more every DROP_STEP lower,
    each for the same money, have earned together what the first one alone earns at the old
    high. Without a lower buy that is the old high itself."""
    n, p = k["buys"], k["price"]
    return (n - 1 + k["target"] / p) / sum(1 / (p * (1 - DROP_STEP) ** i) for i in range(n))


def _ticket_open(k):
    """Still something to follow: the old high or the real top isn't back."""
    return not k["end"] or bool(k.get("top")) and not k.get("top_end")


def _ticket_follow(k, cs, down=None):
    """Count finished 4h candles that weren't counted yet. True when it changed.
    down = _down_flags(cs), for the end of the 4h downtrend."""
    was, top = k["upto"], k.get("top")
    for i, c in enumerate(cs):
        end = c["t"] // 1000 + _TF_SEC["4h"]
        if end <= k["upto"]:
            continue
        if not _ticket_open(k):
            break
        k["upto"] = end
        if top and not k["top_end"] and c["h"] >= top[0]:
            k["top_end"] = end
        if k["end"]:
            continue
        lower, buys = c["l"] < k["low"], k["buys"]
        if lower:
            k["low"], k["low_at"], k["half"] = c["l"], end, None
        # Both in one candle: nobody knows which came first, so the add counts.
        while k["low"] <= k["price"] * (1 - DROP_STEP) ** k["buys"]:
            k["buys"] += 1
            k["add_at"] = k["add_at"] or end
        added = k["buys"] > buys
        if added:
            k["plan"] = None
        if down and i > 100:  # the first 100 are unknown
            if not k["over"] and not down[i]:
                k["over"] = end
            elif k["over"] and down[i] and not down[i - 1]:
                last = _down_before(down, i)
                if last and k["over"] == cs[last + 1]["t"] // 1000 + _TF_SEC["4h"]:
                    k["over"] = None  # it only took a short break
        if not k["half"] and not lower and c["h"] >= (k["low"] + k["target"]) / 2:
            k["half"] = end
        if k["buys"] > 1 and not k["plan"] and c["h"] >= _plan_price(k) and not (added and c["c"] < _plan_price(k)):
            k["plan"], k["plan1"] = end, k.get("plan1") or end
        if c["h"] >= k["target"]:
            k["end"], k["half"] = end, k["half"] or end
            k["plan"], k["plan1"] = k["plan"] or (end if k["buys"] > 1 else None), k.get("plan1") or end
    return k["upto"] != was


def _down_before(down, i):
    """Index of the last candle in a downtrend before candle i if the break between them is
    shorter than JOIN_BREAK candles, else None."""
    return next((j for j in range(i - 1, max(100, i - JOIN_BREAK) - 1, -1) if down[j]), None)


TOP_DAYS = 60  # the real top is looked for at most this far back


def _real_top(cs, i, target):
    """[price, time] of the highest price since the last 4h uptrend began, at most TOP_DAYS
    before candle i, when it is over 0.3% above `target`; else None. In 31% of 394 past
    downtrends it was, typically 1.5% higher and 24 days old."""
    up, first = _down_flags([{"c": -c["c"]} for c in cs[:i + 1]]), max(0, i - TOP_DAYS * 6)  # mirrored prices: up is down
    j = i
    while j > first and not up[j]:
        j -= 1
    while j > first and up[j] and up[j - 1]:
        j -= 1
    best = max(cs[min(j, max(0, i - 60)):i + 1], key=lambda c: c["h"])
    return [best["h"], best["t"] // 1000] if best["h"] > target * 1.003 else None


def _ticket_new(coin, start, price, target, iv):
    """A ticket at its start, nothing followed yet."""
    return {"id": f"{coin}-{start}", "coin": coin, "start": start, "price": price, "target": target,
            "p14": round(_touch_chance(price, target, iv, 14), 3) if iv else None, "add": round(_drop_chance(iv), 3) if iv else None,
            "buys": 1, "low": price, "add_at": None, "end": None, "upto": start, "past": False, "hl": True, "read": None,
            "iv": iv, "top": None, "top_end": None, "low_at": start, "over": None, "half": None, "plan": None, "plan1": None}


def _ticket_speed(k):
    """Slow or not slow at the start, by the chance to be back at the real top within 2 weeks."""
    top, iv = k.get("top"), k.get("iv")
    return trade_speed(_touch_chance(k["price"], top[0], iv, 14) if top and iv else k["p14"])


def _ticket_starts(cs, seen, known=()):
    """[(start, price, target)] of the downtrends that began after seen = [last candle
    looked at, was it down there]. Each candle is judged only once: the average
    depends a little on where the 60 loaded days begin, so looked at again weeks
    later an old start can move by some candles and would be counted twice.
    known = [(start, target)] of the tickets there are. When a downtrend goes on after a
    short break and its ticket is still waiting for the old high, there is no new one."""
    down, out, was = _down_flags(cs), [], seen[1]
    for i in range(101, len(cs)):
        end = cs[i]["t"] // 1000 + _TF_SEC["4h"]
        if end <= seen[0]:
            continue
        before, was = down[i - 1] if was is None else was, down[i]
        if down[i] and not before:
            first = i
            while first > 101 and (j := _down_before(down, first)):
                first = j
            since = cs[first]["t"] // 1000 + _TF_SEC["4h"] - 86400  # a day more, as starts can move
            if first < i and any(since <= s < end and not any(c["h"] >= t for c in cs[first - 6:i + 1] if c["t"] // 1000 >= s)
                                 for s, t in [*known, *((s, t) for s, _, t in out)]):
                continue
            target = max(c["h"] for c in cs[:i + 1] if c["t"] >= cs[i]["t"] - 10 * 86400_000)
            if target > cs[i]["c"] * 1.003:  # else price is already there
                out.append((end, cs[i]["c"], target))
    if cs and cs[-1]["t"] // 1000 + _TF_SEC["4h"] > seen[0] and len(cs) > 101:
        seen[:] = [cs[-1]["t"] // 1000 + _TF_SEC["4h"], was]
    return out


async def _long_4h(session, coin, since):
    """Finished 4h candles from `since` on, for what lies before the usual 60 days. Raises."""
    now = time.time()
    data = await hl_info(session, {"type": "candleSnapshot", "req": {
        "coin": coin, "interval": "4h", "startTime": int(since) * 1000, "endTime": int(now * 1000)}}, background=True)
    return [{"t": c["t"], "o": float(c["o"]), "h": float(c["h"]), "l": float(c["l"]), "c": float(c["c"])}
            for c in data or [] if c["t"] // 1000 + _TF_SEC["4h"] <= now]


_TICKET_STEPS = ("iv", "top", "top_end", "low_at", "over", "half", "plan", "plan1")


async def _ticket_steps(session, k):
    """Fill in what a ticket lacks: the real top, and every step when it was saved by the
    version before. Counted on a copy, so a failed download changes nothing."""
    # 101 candles more, so that the trend is known from the first one used
    cs = await _long_4h(session, k["coin"], k["start"] - (TOP_DAYS + 17) * 86400)
    i = next((i for i, c in enumerate(cs) if c["t"] // 1000 + _TF_SEC["4h"] == k["start"]), None)
    if i is None:  # Hyperliquid doesn't go back that far any more
        for f in _TICKET_STEPS:
            k.setdefault(f, None)
        k["low_at"] = k["low_at"] or k["start"]
        return
    iv = k.get("iv")
    if iv is None and k["add"]:  # the chance of a lower price was worked out from it
        iv = round(-math.log(1 - DROP_STEP) / (math.sqrt(7 / 365) * statistics.NormalDist().inv_cdf(1 - k["add"] / 2)), 4)
    n = _ticket_new(k["coin"], k["start"], k["price"], k["target"], iv)
    n["top"] = _real_top(cs, i, k["target"])
    _ticket_follow(n, cs, _down_flags(cs))
    k.update({f: n[f] for f in (*_TICKET_STEPS, "buys", "low", "add_at", "end", "upto")})


async def ticket_check(session, coin, now=None):
    """Follow the open tickets of one market and write new ones. True when changed."""
    now = now or time.time()
    cs = closed_only(await get_candles(session, coin, "4h", live=False, background=True))
    if not cs:
        return False
    changed, down = False, _down_flags(cs)
    todo = [k for k in TICKETS["list"] if k["coin"] == coin and (_ticket_open(k) or "low_at" not in k)]
    for k in todo:
        if "low_at" not in k:
            try:
                await _ticket_steps(session, k)
                changed = True
            except Exception as e:  # again in 5 minutes
                print("ticket steps error", coin, type(e).__name__, e)
    todo = [k for k in todo if "low_at" in k and _ticket_open(k)]
    first = min((k["upto"] for k in todo), default=now)
    use, flags = cs, down
    if cs[0]["t"] // 1000 > first:  # the app was off for a long time
        use = await _long_4h(session, coin, first - 17 * 86400)
        flags = _down_flags(use)
    for k in todo:
        changed |= _ticket_follow(k, use, flags)
    seen = TICKETS["seen"].setdefault(coin, [PAST_UNTIL, None])
    look = list(seen)   # taken over at the end, when every new downtrend has its ticket
    for start, price, target in _ticket_starts(cs, look, [(k["start"], k["target"]) for k in TICKETS["list"] if k["coin"] == coin]):
        late = now - start > TICKET_LATE
        # found again later, a start can lie some candles beside the saved one
        if any(k["coin"] == coin and abs(k["start"] - start) <= (86400 if late else 0) for k in TICKETS["list"]):
            continue
        r = o = None
        if not late:
            try:
                r = await brain_now(session, coin, max_age=20)
            except Exception as e:
                print("ticket reading error", coin, type(e).__name__, e)
            if r and r["old"]:
                r = None
            o = r and r["odds"]
            if not o and now - start < TICKET_LATE - 2 * TICKET_EVERY:
                look = [start - _TF_SEC["4h"], False]  # the data may still come: again in 5 minutes
                break
        k = _ticket_new(coin, start, price, target, o["iv"] if o else None)
        k["read"] = r and {"t": r["t"], "px": r["px"], "score": r["score"], "label": r["label"],
                           "parts": [[p["k"], p["v"], p["pts"], p["txt"]] for p in r["parts"]],
                           "split": next((p["split"] for p in r["parts"] if p.get("split")), None),
                           "points": dict(BRAIN_W), "rules": BRAIN_RULES, "turned": list(BRAIN_TURNED)}
        try:
            await _ticket_steps(session, k)
        except Exception as e:  # the ticket counts all the same, its real top comes with the next check
            print("ticket steps error", coin, type(e).__name__, e)
            _ticket_follow(k, cs, down)
            for f in ("low_at", "top"):
                del k[f]
        TICKETS["list"].append(k)
        changed = True
        if r and await _photo_take(coin, k, r, cs):
            k["photo"] = True
    changed |= look != seen
    seen[:] = look
    return changed


async def ticket_loop(app):
    await asyncio.sleep(90)  # the option data and the first Brain reading come first
    save = read_state(TICKETS_FILE, dict, {}).get("v") != TICKETS_V  # new or from before an update
    while True:
        for coin in BOUNCE_COINS:
            try:
                save |= await ticket_check(app["session"], coin)
            except Exception as e:
                print("ticket error", coin, type(e).__name__, e)
        if save:
            try:
                text = json.dumps(TICKETS, separators=(",", ":"))
                await asyncio.to_thread(write_text_safe, TICKETS_FILE, text)
                save = False
            except Exception as e:
                print("ticket save error", type(e).__name__, e)
        await asyncio.sleep(TICKET_EVERY)


def _ticket_table(rows, now):
    """Per speed: trades, how many are back at the real top, typical days, how many took over
    60 days (of those that started longer ago); then what the two chances said and what
    happened, and how many came back sooner than the usual time said at the start."""
    out = {"speeds": {}, "said": {}}

    def back(k):
        return k.get("top_end") if k.get("top") else k["end"]
    for s in SPEED_WORDS:
        g = [k for k in rows if _ticket_speed(k) == s]
        days = sorted(back(k) - k["start"] if back(k) else math.inf for k in g)
        mid = (days[(len(days) - 1) // 2] + days[len(days) // 2]) / 2 if days else math.inf
        known = [k for k in g if now - k["start"] > 60 * 86400]
        long = sum(not back(k) or back(k) - k["start"] > 60 * 86400 for k in known)
        out["speeds"][s] = {"n": len(g), "back": sum(bool(back(k)) for k in g), "days": None if mid == math.inf else mid / 86400,
                            "known": len(known), "long": long}
    for name, said, at, limit in (("old", "p14", "end", 14 * 86400), ("add", "add", "add_at", 7 * 86400)):
        # only once the time is over, or the quick successes would count first
        g = [k for k in rows if k[said] is not None and now - k["start"] > limit]
        out["said"][name] = {"n": len(g), "said": statistics.fmean(k[said] for k in g) if g else None,
                             "was": sum(bool(k[at]) and k[at] - k["start"] <= limit for k in g) / len(g) if g else None}
    g = [(k, _usual_days(k["price"], k["target"], k["iv"]) * 86400) for k in rows if k.get("iv")]
    g = [k["end"] is not None and k["end"] - k["start"] <= u for k, u in g if now - k["start"] > u]
    out["said"]["usual"] = {"n": len(g), "said": 0.5, "was": sum(g) / len(g) if g else None}
    return out


async def api_tickets(request):
    """All tickets, newest first, with the table for the past ones and the new ones."""
    now, rows, chain = time.time(), sorted(TICKETS["list"], key=lambda k: -k["start"]), _ticket_chains(TICKETS["list"])
    res = web.json_response({
        "since": TICKETS["since"], "past": _ticket_table([k for k in rows if k["past"]], now),
        "new": _ticket_table([k for k in rows if not k["past"]], now), "usual": USUAL, "gaps": PAST_GAPS,
        "rows": [{**k, "speed": _ticket_speed(k), "goal": _plan_price(k), "chain": chain[k["id"]]} for k in rows]})
    res.enable_compression()  # 400 rows since 2005
    return res


# ---- A photo at every signal ----
# What the chart and the Brain showed when a 4h downtrend started, saved with its ticket for
# good: photos/<market>-<start>.json.gz with the last 4h candles, the option walls, the other
# old highs, the whole reading and the fear of that hour.
PHOTO_DIR = STATE_DIR / "photos"
PHOTO_CANDLES = 150


def _photo_file(id_):
    return PHOTO_DIR / (re.sub(r"[^\w.-]", "_", id_) + ".json.gz")


async def _photo_take(coin, k, r, cs):
    """Save it. True when that worked."""
    try:
        walls = await _falls_walls(coin)
        d = {"id": k["id"], "t": r["t"], "candles": [[c["t"] // 1000, c["o"], c["h"], c["l"], c["c"]] for c in cs[-PHOTO_CANDLES:]],
             "walls": walls and {m: walls[m] for m in ("date", "near", "week", "month") if m in walls},
             "older": [[t["start"], t["target"]] for t in open_tickets(coin)], "brain": {f: v for f, v in r.items() if f != "trips"}}

        def save():
            PHOTO_DIR.mkdir(parents=True, exist_ok=True)
            tmp = _photo_file(k["id"]).with_suffix(".tmp")
            tmp.write_bytes(gzip.compress(json.dumps(d, separators=(",", ":")).encode()))
            tmp.replace(_photo_file(k["id"]))
        await asyncio.to_thread(save)
        return True
    except Exception as e:
        print("photo error", coin, type(e).__name__, e)
        return False


async def api_photo(request):
    """?id= -> the photo of a ticket."""
    id_ = request.query.get("id", "")
    f = _photo_file(id_)
    if not any(k["id"] == id_ for k in TICKETS["list"]) or not f.exists():
        return web.json_response({"error": "There is no photo of this signal."}, status=404)
    return web.Response(body=await asyncio.to_thread(f.read_bytes), content_type="application/json", headers={"Content-Encoding": "gzip"})


def _ticket_chains(rows):
    """{ticket id: [id of the first ticket of its chain, its number in it]}. Downtrends that start
    while price isn't back at an earlier old high belong to one chain: one long fall."""
    out, first, n, end, coin = {}, None, 0, 0, None
    for k in sorted(rows, key=lambda k: (k["coin"], k["start"])):
        if k["coin"] != coin or k["start"] >= end:
            coin, first, n, end = k["coin"], k["id"], 0, 0
        n, end = n + 1, max(end, k["end"] or math.inf)
        out[k["id"]] = [first, n]
    return out


# ---- Usual time back up to a price ----
# USUAL[0] x N ^ USUAL[1] days, N = how far away the price is in normal daily moves (option
# volatility / square root of 252). Made on the 256 downtrends of 2005 to 2017 and checked
# on 2018 to 2026: half of them were back sooner and half later, at the start as well as on
# every later day of a fall, and it fits the real top, the way half back and the planned
# profit too. The numbers here are from all years; the earlier ones were 3.49 and 1.67.
USUAL = (3.42, 1.70)


def _usual_days(px, level, iv):
    return USUAL[0] * (math.log(level / px) / (iv / math.sqrt(252))) ** USUAL[1] if level > px else 0.0


# ---- The open falls of one market, for the ladder, the steps and the chart ----
WALL_DAYS = 56           # option walls are shown this far ahead
FALLS_DAYS = 400         # finished falls stay on the chart this long
_walls_ahead_memo = {}   # symbol -> ((data date, day, _opened_day), rows)


def _walls_ahead(chain, day, opened):
    """[[expiry, call wall, its open contracts, put wall, its open contracts, ends at the New
    York open?], ...] for every expiry of the next WALL_DAYS. Same rules as _wall_levels."""
    first, last, byexp = day.isoformat(), (day + dt.timedelta(days=WALL_DAYS)).isoformat(), {}
    for exp, cp, strike, oi, _ in chain["rows"]:
        if first <= exp <= last:
            d = byexp.setdefault(exp, {"C": {}, "P": {}})
            d[cp][strike] = d[cp].get(strike, 0) + oi
    days, out = {dt.date.fromisoformat(e) for e in byexp}, []
    for exp in sorted(byexp):
        e = dt.date.fromisoformat(exp)
        am = chain["sym"] in AM_SETTLED and _is_monthly(e, days)
        if am and e == opened:
            continue
        row = [exp]
        for side in "CP":
            k = max(byexp[exp][side], key=byexp[exp][side].get, default=None)
            n = byexp[exp][side].get(k, 0)
            row += [k if n else None, n]
        out.append(row + [am])
    return out


async def _falls_walls(coin):
    """{date, spot, rows: _walls_ahead, near/week/month: walls and max pain} from saved option
    data only, or None when there is none that is recent."""
    chain = await load_chain(_opt_symbol(coin))
    now = _utc_now()
    if not chain or (now.date() - dt.date.fromisoformat(chain["date"])).days > OPT_ALERT_MAX_DAYS:
        return None
    day, opened = _option_day(now), _opened_day(now)
    tag, (old, rows) = (chain["date"], day, opened), _walls_ahead_memo.get(chain["sym"], (None, None))
    if old != tag:
        rows = await asyncio.to_thread(_walls_ahead, chain, day, opened)
        _walls_ahead_memo[chain["sym"]] = (tag, rows)
    levels = await _brain_walls_of(chain, day, opened)
    return {"date": chain["date"], "spot": chain["spot"], "rows": rows,
            **{m: {k: levels[m][k] for k in ("expiry", "call_wall", "put_wall", "max_pain")}
               for m, _, _ in BRAIN_EXPIRIES if not levels[m].get("error")}}


async def _chain_iv(coin):
    """The volatility options are priced at, from recent saved data, or None."""
    chain = await load_chain(_opt_symbol(coin))
    if coin not in OPT_DAILY or not chain or (_utc_now().date() - dt.date.fromisoformat(chain["date"])).days > OPT_ALERT_MAX_DAYS:
        return None
    if _brain_iv_memo.get(chain["sym"], (None,))[0] != chain["date"]:
        _brain_iv_memo[chain["sym"]] = (chain["date"], await asyncio.to_thread(_atm_iv, chain))
    return _brain_iv_memo[chain["sym"]][1]


def _worth():
    """How many days of waiting 1% more profit is worth to the owner."""
    v = _f(SETTINGS.get("percent_days"))
    return v if v and 0.5 <= v <= 1000 else 20.0  # 20 is what the owner said on 28 Dec 2026


async def api_falls(request):
    """GET ?coin= -> the falls of a market that are open or began in the last FALLS_DAYS, newest
    first, with option volatility, usual time and walls. POST {days} -> what 1% more is worth."""
    if request.method == "POST":
        v = _f((await request.json()).get("days"))
        if v is None or not 0.5 <= v <= 1000:
            return web.json_response({"error": "Enter a number of days from 0.5 to 1000."}, status=400)
        SETTINGS["percent_days"] = v
        save_settings()
        return web.json_response({"worth": _worth()})
    coin = request.query.get("coin", "")
    if not re.fullmatch(r"[\w:.-]{1,40}", coin):
        return web.json_response({"error": "unknown market"}, status=400)
    since, chain = time.time() - FALLS_DAYS * 86400, _ticket_chains(TICKETS["list"])
    vol = await _brain_vol(coin, _candles_cache.get((coin, "1d"), (0, []))[1])
    # a new one counts at once, even while its longer history can't be loaded
    rows = sorted(({**dict.fromkeys(_TICKET_STEPS), "low_at": k["start"], **k} for k in TICKETS["list"]
                   if k["coin"] == coin and ("low_at" in k or not k["past"]) and (_ticket_open(k) or k["start"] > since)),
                  key=lambda k: -k["start"])
    return web.json_response({
        "coin": coin, "t": int(time.time()), "iv": vol and vol[0], "usual": USUAL, "worth": _worth(), "step": DROP_STEP, "fear": fear_now(coin),
        "falls": [{**{f: v for f, v in k.items() if f != "read"}, "speed": _ticket_speed(k), "goal": _plan_price(k), "chain": chain[k["id"]],
                   "parts": [x[:3] for x in k["read"]["parts"]] if k["read"] else None} for k in rows],
        "walls": await _falls_walls(coin)})


# ---------- 🕒 Sessions: who moved the market, and with or against the trend ----------
# Every weekday is cut into three parts that don't overlap, so each move belongs to one
# session: it counts from its open until the next one opens (UTC, the same opening
# hours as the session ranges on the chart; Asia is Sydney and Tokyo together).
# sessions.json keeps every finished one of SPX and NDX for good:
#   {coin: [[start, session, open, high, low, close, 4h trend at the start (1 up, -1 down,
#            0 none), resistance, support], ...]}
# resistance/support = highest/lowest price of the three sessions before, weekend included.
# Everything else is worked out from that, so other rules can be tried on it later.
# Breaking a level, or going with or against the trend, failed as buy signals on past
# prices. What the Brain uses is in _session_lead.
SESSIONS_FILE = STATE_DIR / "sessions.json"
SESSION_PARTS = (("asia", 22, 9), ("london", 7, 6), ("ny", 13, 9))  # opens at, hours
SESSION_EVERY = 300
SESSION_QUIET = 0.1      # % from open to close; less than that supports nobody
# the same table on 2018 to May 2026: index prices, from August 2024 on futures; quiet
# weekends filled in for the 4h trend. Made with _session_build and _session_table.
SESSIONS_PAST = {
    "xyz:SP500": {
        "asia": {"n": 2106, "best": [4.208, 1583791200], "days": 1977, "rise": 491, "drop": 449, "bear": [422, 136, 209], "bull": [1053, 361, 304], "up": [559, 330], "down": [412, 220], "next": [1957, 1069], "nextUp": [310, 153], "nextDown": [208, 115]},
        "london": {"n": 2125, "best": [5.953, 1584946800], "days": 1976, "rise": 492, "drop": 476, "bear": [414, 162, 183], "bull": [1072, 410, 288], "up": [601, 315], "down": [417, 206], "next": [1973, 1079], "nextUp": [294, 162], "nextDown": [188, 104]},
        "ny": {"n": 2015, "best": [11.103, 1744203600], "days": 1976, "rise": 799, "drop": 708, "bear": [413, 187, 205], "bull": [1023, 453, 390], "up": [980, 552], "down": [767, 371], "next": [1932, 1065], "nextUp": [523, 298], "nextDown": [363, 200]},
    },
    "xyz:XYZ100": {
        "asia": {"n": 2105, "best": [4.62, 1583791200], "days": 1972, "rise": 490, "drop": 429, "bear": [448, 153, 213], "bull": [1003, 399, 322], "up": [582, 336], "down": [399, 219], "next": [1951, 1071], "nextUp": [321, 157], "nextDown": [205, 118]},
        "london": {"n": 2124, "best": [5.715, 1584946800], "days": 1971, "rise": 477, "drop": 489, "bear": [449, 179, 192], "bull": [1012, 408, 322], "up": [562, 288], "down": [396, 194], "next": [1967, 1081], "nextUp": [271, 148], "nextDown": [182, 109]},
        "ny": {"n": 2009, "best": [12.992, 1744203600], "days": 1971, "rise": 821, "drop": 729, "bear": [446, 190, 236], "bull": [967, 457, 402], "up": [969, 556], "down": [756, 386], "next": [1928, 1066], "nextUp": [536, 289], "nextDown": [372, 212]},
    },
}
SESSIONS_SAVED = read_state(SESSIONS_FILE, dict, {})
_session_live = {}       # coin -> the running one, same shape


def _session_parts(first, last):
    """[(start, end, name)] of the weekday sessions that touch first..last."""
    out, day = [], int(first // 86400) - 1
    while day * 86400 <= last:
        if (day + 3) % 7 < 5:  # 1 Jan 1970 was a Thursday; Monday = 0
            for name, h, n in SESSION_PARTS:
                start = (day * 24 + h - (24 if name == "asia" else 0)) * 3600
                if start <= last and start + n * 3600 > first:
                    out.append((start, start + n * 3600, name))
        day += 1
    return out


def _session_build(h1, h4):
    """The sessions in 1h candles as saved rows; the last one may still be running."""
    if not h1:
        return []
    ts = [c["t"] // 1000 for c in h1]
    down = _down_flags(h4)
    up = _down_flags([{"c": -c["c"]} for c in h4])  # mirrored prices: up is down
    ends = [c["t"] // 1000 + _TF_SEC["4h"] for c in h4]
    parts, out = _session_parts(ts[0], ts[-1]), []
    for k, (start, end, name) in enumerate(parts):
        a, b = bisect.bisect_left(ts, start), bisect.bisect_left(ts, end)
        if k < 3 or b - a < (1 if end > ts[-1] else (end - start) / 7200):
            continue  # nothing before it to compare with, or too many hours missing
        i = bisect.bisect_right(ends, start) - 1
        if i < 100:
            continue
        before = h1[bisect.bisect_left(ts, parts[k - 3][0]):a]
        if not before:
            continue
        cs = h1[a:b]
        out.append([start, name, cs[0]["o"], max(c["h"] for c in cs), min(c["l"] for c in cs), cs[-1]["c"],
                    1 if up[i] else -1 if down[i] else 0, max(c["h"] for c in before), min(c["l"] for c in before)])
    return out


def _session_end(r):
    return r[0] + next(n for name, _, n in SESSION_PARTS if name == r[1]) * 3600


def _session_view(rows, now):
    """Saved rows with the answers: side = with or against the 4h trend, up/down =
    resistance/support broken and held at the close, or failed; rise/drop = biggest of
    its day (None until the day is complete); later = % move until the close three sessions later (about a day)."""
    out = []
    for i, (start, name, o, h, l, c, trend, res, sup) in enumerate(rows):
        end, mv = _session_end(rows[i]), (c / o - 1) * 100
        after = rows[i + 3] if i + 3 < len(rows) and rows[i + 3][1] == name and _session_end(rows[i + 3]) <= now else None
        out.append({"t": start, "end": end, "k": name, "o": o, "h": h, "l": l, "c": c, "trend": trend, "res": res, "sup": sup,
                    "mv": round(mv, 3), "live": end > now, "rise": None, "drop": None,
                    "side": None if not trend else "quiet" if abs(mv) < SESSION_QUIET else "with" if mv * trend > 0 else "against",
                    "up": None if h <= res else "held" if c > res else "failed",
                    "down": None if l >= sup else "held" if c < sup else "failed",
                    "later": after and round((after[5] / c - 1) * 100, 3)})
    days = {}
    for r in out:
        days.setdefault(r["end"] // 86400, []).append(r)
    for g in days.values():
        if len(g) == 3 and not any(r["live"] for r in g):
            top, low = max(g, key=lambda r: r["mv"]), min(g, key=lambda r: r["mv"])
            for r in g:
                r["rise"], r["drop"] = r is top and r["mv"] > 0, r is low and r["mv"] < 0
    return out


def _session_table(view):
    """Per session: how often it went with the trend, what it broke, its biggest moves."""
    out = {}
    for name, _, _ in SESSION_PARTS:
        g = [r for r in view if r["k"] == name and not r["live"]]
        top = max(g, key=lambda r: r["mv"], default=None)
        t = {"n": len(g), "best": top and [top["mv"], top["t"]], "days": sum(r["rise"] is not None for r in g),
             "rise": sum(r["rise"] is True for r in g), "drop": sum(r["drop"] is True for r in g)}
        for word, sign in (("bear", -1), ("bull", 1)):
            x = [r["side"] for r in g if r["trend"] == sign]
            t[word] = [len(x), x.count("with"), x.count("against")]
        for side in ("up", "down"):
            t[side] = [sum(r[side] is not None for r in g), sum(r[side] == "held" for r in g)]
        # [how many, higher a day later]: after any session, and after a break that held
        for word, x in (("next", g), ("nextUp", [r for r in g if r["up"] == "held"]), ("nextDown", [r for r in g if r["down"] == "held"])):
            x = [r["later"] for r in x if r["later"] is not None]
            t[word] = [len(x), sum(v > 0 for v in x)]
        out[name] = t
    return out


def _session_merge(coin, rows, now):
    """Save the finished sessions that aren't saved yet. True when there were any."""
    have = SESSIONS_SAVED.setdefault(coin, [])
    last = have[-1][0] if have else 0
    new = [r for r in rows if r[0] > last and _session_end(r) <= now]
    have.extend(new)
    _session_live[coin] = rows[-1] if rows and _session_end(rows[-1]) > now else None
    return bool(new)


async def session_check(session, coin, now=None):
    now = now or time.time()
    have = SESSIONS_SAVED.get(coin)
    if have and now - have[-1][0] < 12 * 86400:
        h1 = await get_candles(session, coin, "1h", background=True)
        h4 = closed_only(await get_candles(session, coin, "4h", live=False, background=True))
    else:  # first start, or a long pause: everything Hyperliquid still has
        got = []
        for tf in ("1h", "4h"):
            data = await hl_info(session, {"type": "candleSnapshot", "req": {
                "coin": coin, "interval": tf, "startTime": int((now - 4900 * _TF_SEC[tf]) * 1000), "endTime": int(now * 1000)}}, True)
            got.append([{"t": c["t"], "o": float(c["o"]), "h": float(c["h"]), "l": float(c["l"]), "c": float(c["c"])} for c in data or []])
        h1, h4 = got[0], [c for c in got[1] if c["t"] // 1000 + _TF_SEC["4h"] <= now]
    if not h1 or not h4 or now - h1[-1]["t"] / 1000 > 7200:
        return False  # old candles: a session would be saved without its end
    # saved once a candle after its end is there, so its last hour is complete
    return _session_merge(coin, await asyncio.to_thread(_session_build, h1, h4), h1[-1]["t"] / 1000)


async def session_loop(app):
    await asyncio.sleep(45)
    save = False
    while True:
        for coin in BOUNCE_COINS:
            try:
                save |= await session_check(app["session"], coin)
            except Exception as e:
                print("session error", coin, type(e).__name__, e)
        if save:
            try:
                text = json.dumps(SESSIONS_SAVED, separators=(",", ":"))
                await asyncio.to_thread(write_text_safe, SESSIONS_FILE, text)
                save = False
            except Exception as e:
                print("session save error", type(e).__name__, e)
        await asyncio.sleep(SESSION_EVERY)


def _session_rows(coin, now):
    """Everything saved plus the running session."""
    rows, live = SESSIONS_SAVED.get(coin, []), _session_live.get(coin)
    return rows + [live] if live and now - _session_end(live) < 1800 else rows


def _session_latest(coin):
    """The last three sessions, for the Brain's Now tab."""
    now = time.time()
    return _session_view(_session_rows(coin, now)[-9:], now)[-3:]


async def api_sessions(request):
    """?coin&days -> {rows: oldest first, table: over those days, past: the same table
    on older prices, since, hours: {session: [opens, closes] in UTC}}."""
    coin, now = request.query.get("coin", ""), time.time()
    if coin not in BOUNCE_COINS:
        return web.json_response({"error": "Sessions are tracked for SPX and NDX."}, status=404)
    rows = _session_rows(coin, now)
    days = max(1, min(3650, _f(request.query.get("days")) or 30))
    view = [r for r in _session_view(rows, now) if r["t"] >= now - days * 86400]
    return web.json_response({"rows": view[-1200:], "table": _session_table(view), "past": SESSIONS_PAST[coin],
                              "since": rows[0][0] if rows else None,
                              "hours": {n: [h, (h + k) % 24] for n, h, k in SESSION_PARTS}})


# ---------- 📰 The Sunday edition ----------
# Once a week, Sunday 17:00 UTC, the whole week of SPX and NDX is written down: price, signals,
# old highs, what each tool said, and the dates of the week to come. Nothing is sent. The first
# one is made right after this version starts.
WEEKLY_FILE = STATE_DIR / "weekly.json"
WEEKLY = read_state(WEEKLY_FILE, list, [])  # newest last
WEEKLY_KEEP = 260         # five years
WEEKLY_AT = 3 * 86400 + 17 * 3600  # Sunday 17:00 UTC, counted from Thursday 1 January 1970
# Days that often move the market, New York time: the Fed's decision at 14:00 (the second day of
# its meeting), consumer prices and the jobs report at 8:30. From federalreserve.gov and bls.gov,
# December 2026. After a shutdown of the US government the last two can move.
DATES = {
    "fed": "2027-01-27 2027-03-17 2027-04-28 2027-06-09 2027-07-28 2027-09-15 2027-10-27 2027-11-17",
    "cpi": "2027-01-13 2027-02-11 2027-03-10 2027-04-13 2027-05-12 2027-06-10 2027-07-14 2027-08-11 2027-09-14 2027-10-14 "
           "2027-11-10 2027-12-10",
    "jobs": "2027-01-08 2027-02-05 2027-03-05 2027-04-02 2027-05-07 2027-06-04 2027-07-02 2027-08-06 2027-09-03 2027-10-08 "
            "2027-11-05 2027-12-03"}
DATES_END = "2027-12-31"


def _week_dates(day, days=7):
    """[[day, kind], ...] of the `days` after a day: fed, cpi, jobs, expiry (the big monthly option
    day), holiday (New York closed) and half (closes at 13:00)."""
    out, known = [], {d: k for k, v in DATES.items() for d in v.split()}
    for n in range(1, days + 1):
        d = day + dt.timedelta(days=n)
        off = _us_holidays(d.year)
        if d.isoformat() in known:
            out.append([d.isoformat(), known[d.isoformat()]])
        if d in off:
            out.append([d.isoformat(), "holiday"])
        elif d.weekday() < 5 and ((d.month, d.day) in ((12, 24), (7, 3)) or d.weekday() == 4 and d - dt.timedelta(days=1) in off and d.month == 11):
            out.append([d.isoformat(), "half"])
        fri = d + dt.timedelta(days=1) if d.weekday() == 3 else d  # on the Thursday when Friday is a holiday
        if fri.weekday() == 4 and 15 <= fri.day <= 21 and (d == fri) != (fri in off):
            out.append([d.isoformat(), "expiry"])
    return out


def _week_of(coin, cs, start, end):
    """What one market did from start to end, from finished 4h candles and saved readings."""
    sec = _TF_SEC["4h"]
    k = [c for c in cs if start < c["t"] // 1000 + sec <= end]
    if not k:
        return None
    out = {"k": [[c["t"] // 1000, c["o"], c["h"], c["l"], c["c"]] for c in k], "open": k[0]["o"], "close": k[-1]["c"],
           "high": max(c["h"] for c in k), "low": min(c["l"] for c in k)}
    rows = [r for r in _brain_rows(coin, "4h") if start < r[0] <= end]
    if rows:
        out["brain"] = [[r[0], r[1]] for r in rows[::max(1, len(rows) // 84)]]
        out["score"] = {"first": rows[0][1], "last": rows[-1][1], "min": min(r[1] for r in rows), "max": max(r[1] for r in rows),
                        "mean": round(statistics.fmean(r[1] for r in rows))}
        out["tools"] = {}
        for n, t in enumerate(BRAIN_W):
            v = [r[3][n] for r in rows if r[3][n] is not None]
            if v and BRAIN_W[t]:
                out["tools"][t] = [v[0], v[-1], round(statistics.fmean(v), 1)]
    mine = [t for t in TICKETS["list"] if t["coin"] == coin]
    out["signals"] = [[t["start"], t["price"], t["target"], t["id"]] for t in mine if start < t["start"] <= end]
    out["reached"] = [[t["end"], t["target"], t["start"], t["buys"], t["id"]] for t in mine if t["end"] and start < t["end"] <= end]
    out["waiting"] = sorted([t["target"], t["start"], t["low"], t["id"]] for t in mine if t["start"] <= end and (not t["end"] or t["end"] > end))
    moves = {}
    for r in SESSIONS_SAVED.get(coin, []):
        if start <= r[0] < end:
            moves[r[1]] = round(moves.get(r[1], 0) + (r[5] / r[2] - 1) * 100, 2)
    out["sessions"] = moves
    fear = [v for d, v in FEARS.get(coin, {}).get("days", []) if d <= dt.datetime.fromtimestamp(end, dt.timezone.utc).date().isoformat()][-6:]
    out["fear"] = [FEAR[coin][0][1:], fear[0], fear[-1]] if len(fear) == 6 else None
    return out


def _weekly_due(now):
    """(start, end) of the edition that is missing, else None."""
    end = int((now - WEEKLY_AT) // (7 * 86400) * 7 * 86400 + WEEKLY_AT)
    if not WEEKLY:
        return int(now) - 7 * 86400, int(now)
    return (end - 7 * 86400, end) if WEEKLY[-1]["to"] < end else None


async def weekly_step(session):
    due = _weekly_due(time.time())
    if not due:
        return
    start, end = due
    coins = {}
    for coin in OPT_DAILY:
        cs = await _long_4h(session, coin, start - 86400)
        got = await asyncio.to_thread(_week_of, coin, cs, start, end)
        if not got:
            raise RuntimeError("no candles for the week")
        coins[coin] = got
    day = dt.datetime.fromtimestamp(end, dt.timezone.utc).date()
    WEEKLY.append({"from": start, "to": end, "coins": coins, "dates": _week_dates(day), "dates_ok": (day + dt.timedelta(days=7)).isoformat() <= DATES_END})
    del WEEKLY[:-WEEKLY_KEEP]
    await asyncio.to_thread(write_text_safe, WEEKLY_FILE, json.dumps(WEEKLY, separators=(",", ":")))


async def weekly_loop(app):
    await asyncio.sleep(420)  # tickets, fear and the first readings come first
    while True:
        try:
            await weekly_step(app["session"])
        except Exception as e:
            print("weekly error", type(e).__name__, e)
        await asyncio.sleep(600)


async def api_weekly(request):
    """GET -> {n, i, edition, ahead}; ?i=0 is the oldest, without it the newest. ahead = the dates of
    the next 60 days, for the first screen."""
    n = len(WEEKLY)
    i = _f(request.query.get("i"))
    i = n - 1 if i is None else int(max(0, min(n - 1, i)))
    return web.json_response({"n": n, "i": i, "edition": WEEKLY[i] if n else None,
                              "ahead": _week_dates(_utc_now().date() - dt.timedelta(days=1), 60)})


# ---------- download of the saved data ----------
def _records_list():
    """[(path, name in the archive, bytes)]: market data, Brain readings and the journal, never
    settings or saved levels."""
    files = [f for d in (RECORD_DIR, BRAIN_LOG_DIR, PHOTO_DIR) if d.exists() for f in sorted(d.rglob("*")) if f.is_file()]
    files += [f for f in (BRAIN_FILE, LIFE_FILE, OPTHIST_FILE, TICKETS_FILE, SESSIONS_FILE, WHALES_FILE, FEAR_FILE, WEEKLY_FILE, OCC_FILE,
                          JOURNAL_FILE, JOURNAL_OLD_FILE) if f.exists()]
    out = []
    for f in files:
        try:
            if f.suffix != ".tmp":
                out.append((f, str(f.relative_to(STATE_DIR)), f.stat().st_size))
        except OSError:
            continue  # compressed or replaced just now
    return out


async def api_records(request):
    """GET ?info=1 -> {files, bytes}; without it all of them as one .tar file,
    sent piece by piece so that it needs neither memory nor disk space."""
    await asyncio.to_thread(record_flush)
    files = await asyncio.to_thread(_records_list)
    if request.query.get("info"):
        return web.json_response({"files": len(files), "bytes": sum(n for _, _, n in files)})
    name = f"brain-data-{_utc_now().date().isoformat()}.tar"
    resp = web.StreamResponse(headers={"Content-Type": "application/x-tar",
                                       "Content-Disposition": f'attachment; filename="{name}"'})
    await resp.prepare(request)
    for path, arc, _ in files:
        try:
            fh = await asyncio.to_thread(open, path, "rb")
        except OSError:
            continue
        with fh:
            info = tarfile.TarInfo("brain-data/" + arc)
            st = os.fstat(fh.fileno())
            info.size, info.mtime, left = st.st_size, int(st.st_mtime), st.st_size
            await resp.write(info.tobuf())
            while left:  # exactly the announced size, also if the file grows meanwhile
                chunk = await asyncio.to_thread(fh.read, min(left, 1 << 18))
                if not chunk:
                    raise RuntimeError(f"{arc} got shorter while it was sent")
                left -= len(chunk)
                await resp.write(chunk)
            await resp.write(b"\0" * (-info.size % 512))
    await resp.write(b"\0" * 1024)
    await resp.write_eof()
    return resp


# ---------- the loop behind the quiet records ----------
RECORD_EVERY = 300          # open positions of SPX and NDX
RECORD_ALL_EVERY = 3600     # the same for every other market
RECORD_WALLS_EVERY = 900
_record_days = {}           # coin -> newest day of candles saved


def _record_known_days():
    """Days of candles already saved, so that a restart doesn't save them again."""
    for f in sorted(RECORD_DIR.glob("candles-*.jsonl*"))[-2:]:
        if f.suffix == ".tmp":
            continue
        with (gzip.open if f.suffix == ".gz" else open)(f, "rt") as fh:
            for line in fh:
                try:
                    x = json.loads(line)
                    _record_days[x["c"]] = max(_record_days.get(x["c"], ""), x["d"])
                except Exception:
                    continue


async def _record_markets(session, everything):
    m = await hl_info(session, {"type": "metaAndAssetCtxs", "dex": "xyz"}, background=True)
    out = {a["name"]: [_f(c.get(k)) for k in ("openInterest", "funding", "markPx", "oraclePx")]
           for a, c in zip(m[0]["universe"], m[1])
           if (everything and not a.get("isDelisted")) or a["name"] in OPT_DAILY}
    if out:
        record("markets", {"t": int(time.time()), "m": out})


async def _record_walls(session, coin):
    bid, ask, book = await get_mid_and_book(session, coin, 3, ttl=30)
    big = {s: [[round(z["lo"], 6), round(z["hi"], 6), round(z["ntl"])]
               for z in sorted(book[s], key=lambda z: -z["ntl"])[:8]] for s in ("bids", "asks")}
    record("walls", {"c": coin, "t": int(time.time()), "bid": bid, "ask": ask, **big})


async def _record_candles(session, coin):
    """Finished days of 5-minute candles, from the ones the Brain already loads."""
    today = _utc_now().date().isoformat()
    if _record_days.get(coin, "") >= (_utc_now().date() - dt.timedelta(days=1)).isoformat():
        return
    days = {}
    for c in closed_only(await get_candles(session, coin, "5m", live=False, background=True)):
        day = dt.datetime.fromtimestamp(c["t"] / 1000, dt.timezone.utc).date().isoformat()
        days.setdefault(day, []).append([c["t"] // 1000, c["o"], c["h"], c["l"], c["c"], c["v"]])
    for day in sorted(days)[1:]:  # the first day is usually cut off
        if _record_days.get(coin, "") < day < today:
            record("candles", {"c": coin, "d": day, "k": days[day]})
            _record_days[coin] = day


async def _record_chain(coin):
    """The saved option chain, once per day it describes. Never downloads one."""
    sym = _opt_symbol(coin)
    chain = await load_chain(sym)
    if chain and re.fullmatch(r"\d{4}-\d\d-\d\d", str(chain.get("date"))):
        await asyncio.to_thread(record_file, f"options/{sym}-{chain['date']}.json.gz",
                                lambda: json.dumps(chain, separators=(",", ":")))


async def record_loop(app):
    """Keep what can't be downloaded later. Its own task: if anything here fails
    or is slow, the chart, the Brain and the alerts don't notice."""
    session, last = app["session"], {}

    async def step(name, every, job):
        slot = int(time.time() // every)
        if last.get(name) == slot:
            return
        try:
            await asyncio.wait_for(job(), 60)
            last[name] = slot
        except Exception as e:
            print("record error", name, type(e).__name__, e)

    async def markets():
        slot = int(time.time() // RECORD_ALL_EVERY)
        await _record_markets(session, last.get("all") != slot)
        last["all"] = slot

    try:
        if BRAIN_FILE.exists():
            await asyncio.to_thread(record_file, "brain-before.json.gz", BRAIN_FILE.read_text)
        await asyncio.to_thread(_record_known_days)
    except Exception as e:
        print("record error", type(e).__name__, e)
    await asyncio.sleep(45)  # let the chart, the alerts and the Brain start first
    while True:
        await step("markets", RECORD_EVERY, markets)
        for coin in OPT_DAILY:
            await step("walls " + coin, RECORD_WALLS_EVERY, lambda: _record_walls(session, coin))
            await step("candles " + coin, 3600, lambda: _record_candles(session, coin))
            await step("chain " + coin, RECORD_WALLS_EVERY, lambda: _record_chain(coin))
        await asyncio.to_thread(record_flush)
        await asyncio.sleep(30)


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
    app["record_task"] = asyncio.create_task(record_loop(app))
    app["ticket_task"] = asyncio.create_task(ticket_loop(app))
    app["session_task"] = asyncio.create_task(session_loop(app))
    app["second_task"] = asyncio.create_task(second_loop(app))
    app["weekly_task"] = asyncio.create_task(weekly_loop(app))
    app["occ_task"] = asyncio.create_task(occ_loop(app))


async def on_cleanup(app):
    app["alert_task"].cancel()
    app["opthist_task"].cancel()
    app["whale_task"].cancel()
    app["tick_task"].cancel()
    app["outbox_task"].cancel()
    app["brain_task"].cancel()
    app["brain_alert_task"].cancel()
    app["depth_alert_task"].cancel()
    app["record_task"].cancel()
    app["ticket_task"].cancel()
    app["session_task"].cancel()
    app["second_task"].cancel()
    app["weekly_task"].cancel()
    app["occ_task"].cancel()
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
        web.get("/api/records", api_records),
        web.get("/api/brainmoment", api_brain_moment),
        web.get("/api/tickets", api_tickets),
        web.get("/api/photo", api_photo),
        web.get("/api/weekly", api_weekly),
        web.get("/api/falls", api_falls),
        web.post("/api/falls", api_falls),
        web.get("/api/sessions", api_sessions),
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
